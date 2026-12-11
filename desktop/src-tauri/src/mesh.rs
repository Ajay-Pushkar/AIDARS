use std::collections::HashMap;
use std::net::{IpAddr, Ipv4Addr, SocketAddr, UdpSocket};
use std::sync::atomic::{AtomicBool, AtomicU16, AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use base64::Engine as _;
use futures_util::{SinkExt, StreamExt};
use quinn::crypto::rustls::{QuicClientConfig, QuicServerConfig};
use quinn::{ClientConfig, Connection, Endpoint, ServerConfig};
use rcgen::{CertificateParams, KeyPair, PKCS_ED25519};
use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer, ServerName, UnixTime};
use rustls::{CertificateError, DigitallySignedStruct, SignatureScheme};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tokio_tungstenite::tungstenite::Message;

pub const AIDAR_MESH_ALPN: &[u8] = b"aidar/mesh/v1";
pub const INVITE_PREFIX: &str = "aidar://pair/";
const DEFAULT_INVITE_TTL_SECONDS: u64 = 300;
const CLOCK_SKEW_GRACE_SECONDS: u64 = 60;
const DIRECT_QUIC_TIMEOUT_MS: u64 = 2500;
const RELAY_CONNECT_TIMEOUT_SECS: u64 = 10;
const MESH_SNI_HOST: &str = "aidar.mesh.local";

const MUX_OP_OPEN: u8 = 1;
const MUX_OP_DATA: u8 = 2;
const MUX_OP_CLOSE: u8 = 3;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct MeshInviteTicket {
    pub v: u8,
    pub node_id: String,
    pub relay_url: Option<String>,
    #[serde(default)]
    pub channel_id: Option<String>,
    pub direct_addrs: Vec<String>,
    pub code: String,
    pub expires_at: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MeshStatusResponse {
    pub enabled: bool,
    pub node_id: Option<String>,
    pub relay_connected: bool,
    pub relay_url: Option<String>,
    pub active_tunnels: usize,
    pub transport_mode: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MeshInviteResponse {
    pub invite_ticket: String,
    pub short_code: String,
    pub node_id: String,
    pub relay_url: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MeshConnectResponse {
    pub local_proxy_url: String,
    pub peer_node_id: String,
    pub pairing_code: String,
    pub transport_mode: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MeshDisconnectResponse {
    pub disconnected: bool,
}

pub fn now_unix_seconds() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

fn hex_encode(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        use std::fmt::Write;
        let _ = write!(&mut out, "{b:02x}");
    }
    out
}

fn generate_random_channel_id() -> Result<String, String> {
    let mut raw = [0u8; 16];
    getrandom::getrandom(&mut raw).map_err(|e| format!("Failed generating relay channel ID: {e}"))?;
    Ok(hex_encode(&raw))
}

fn decode_hex_32(hex: &str) -> Option<[u8; 32]> {
    let trimmed = hex.trim();
    if trimmed.len() != 64 {
        return None;
    }
    let mut out = [0u8; 32];
    for (idx, chunk) in trimmed.as_bytes().chunks_exact(2).enumerate() {
        let s = std::str::from_utf8(chunk).ok()?;
        out[idx] = u8::from_str_radix(s, 16).ok()?;
    }
    Some(out)
}

pub fn to_ws_relay_endpoint(base_url: &str, channel_id: &str, role: &str) -> Result<String, String> {
    let trimmed = base_url.trim().trim_end_matches('/');
    let ws_base = if trimmed.starts_with("https://") {
        format!("wss://{}", &trimmed["https://".len()..])
    } else if trimmed.starts_with("http://") {
        format!("ws://{}", &trimmed["http://".len()..])
    } else if trimmed.starts_with("wss://") || trimmed.starts_with("ws://") {
        trimmed.to_string()
    } else {
        return Err("Relay URL must start with wss://, ws://, https://, or http://.".to_string());
    };
    Ok(format!("{ws_base}/v1/relay/{channel_id}/{role}"))
}

pub fn encode_invite_ticket(ticket: &MeshInviteTicket) -> Result<String, String> {
    let json =
        serde_json::to_vec(ticket).map_err(|e| format!("Failed to serialize mesh invite: {e}"))?;
    let encoded = URL_SAFE_NO_PAD.encode(json);
    Ok(format!("{INVITE_PREFIX}{encoded}"))
}

pub fn decode_and_validate_invite_ticket(raw: &str, now_unix: u64) -> Result<MeshInviteTicket, String> {
    let trimmed = raw.trim();
    let payload_b64 = trimmed
        .strip_prefix(INVITE_PREFIX)
        .ok_or_else(|| "Invite link must start with aidar://pair/.".to_string())?;
    if payload_b64.is_empty() {
        return Err("Invite link is incomplete.".to_string());
    }
    let decoded = URL_SAFE_NO_PAD
        .decode(payload_b64)
        .map_err(|_| "Invite link is malformed or corrupted.".to_string())?;
    let ticket: MeshInviteTicket =
        serde_json::from_slice(&decoded).map_err(|_| "Invite link payload is invalid.".to_string())?;

    if ticket.v != 1 {
        return Err(format!("Unsupported invite version: {}.", ticket.v));
    }
    if decode_hex_32(&ticket.node_id).is_none() {
        return Err("Invite link contains an invalid host Node ID.".to_string());
    }
    if ticket.code.len() != 6 || !ticket.code.chars().all(|c| c.is_ascii_digit()) {
        return Err("Invite link does not contain a valid 6-digit pairing code.".to_string());
    }
    if ticket.expires_at.saturating_add(CLOCK_SKEW_GRACE_SECONDS) <= now_unix {
        return Err("This remote invite link has expired. Ask the host for a new one.".to_string());
    }
    Ok(ticket)
}

/// Abstract mesh transport trait isolating QUIC/TLS P2P and relay details.
pub trait MeshTransport: Send + Sync {
    fn node_id(&self) -> String;
    fn relay_url(&self) -> Option<String>;
    fn direct_addrs(&self) -> Vec<String>;
    fn classify_connected_addr(&self, remote: SocketAddr) -> String;
}

#[derive(Debug)]
struct PinnedNodeCertVerifier {
    expected_cert_sha256: [u8; 32],
    provider: Arc<rustls::crypto::CryptoProvider>,
}

impl ServerCertVerifier for PinnedNodeCertVerifier {
    fn verify_server_cert(
        &self,
        end_entity: &CertificateDer<'_>,
        _intermediates: &[CertificateDer<'_>],
        _server_name: &ServerName<'_>,
        _ocsp_response: &[u8],
        _now: UnixTime,
    ) -> Result<ServerCertVerified, rustls::Error> {
        let digest = Sha256::digest(end_entity.as_ref());
        if digest.as_slice() == self.expected_cert_sha256 {
            Ok(ServerCertVerified::assertion())
        } else {
            Err(rustls::Error::InvalidCertificate(
                CertificateError::ApplicationVerificationFailure,
            ))
        }
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls12_signature(
            message,
            cert,
            dss,
            &self.provider.signature_verification_algorithms,
        )
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls13_signature(
            message,
            cert,
            dss,
            &self.provider.signature_verification_algorithms,
        )
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.provider
            .signature_verification_algorithms
            .supported_schemes()
    }
}

struct QuinnMeshTransport {
    server_endpoint: Endpoint,
    client_endpoint: Endpoint,
    node_id: String,
    relay_url: Mutex<Option<String>>,
    provider: Arc<rustls::crypto::CryptoProvider>,
}

impl QuinnMeshTransport {
    #[allow(deprecated)]
    fn create(bind_addr: SocketAddr, relay_url: Option<String>) -> Result<Self, String> {
        let provider = Arc::new(rustls::crypto::ring::default_provider());
        let key_pair = KeyPair::generate_for(&PKCS_ED25519)
            .map_err(|e| format!("Failed generating Ed25519 mesh identity: {e}"))?;
        let params = CertificateParams::new(vec![MESH_SNI_HOST.to_string()])
            .map_err(|e| format!("Failed creating mesh cert params: {e}"))?;
        let cert = params
            .self_signed(&key_pair)
            .map_err(|e| format!("Failed signing mesh identity cert: {e}"))?;

        let cert_der = cert.der().clone();
        let cert_digest = Sha256::digest(cert_der.as_ref());
        let node_id = hex_encode(cert_digest.as_slice());

        let key_der = PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(key_pair.serialize_der()));
        let mut server_crypto = rustls::ServerConfig::builder_with_provider(Arc::clone(&provider))
            .with_protocol_versions(&[&rustls::version::TLS13])
            .map_err(|e| format!("Failed configuring TLS 1.3 mesh server: {e}"))?
            .with_no_client_auth()
            .with_single_cert(vec![cert_der], key_der)
            .map_err(|e| format!("Failed loading mesh server certificate: {e}"))?;
        server_crypto.alpn_protocols = vec![AIDAR_MESH_ALPN.to_vec()];

        let quic_server = QuicServerConfig::try_from(server_crypto)
            .map_err(|e| format!("Failed creating QUIC server config: {e}"))?;
        let server_config = ServerConfig::with_crypto(Arc::new(quic_server));
        let server_endpoint = Endpoint::server(server_config, bind_addr)
            .map_err(|e| format!("Failed binding QUIC mesh server endpoint on {bind_addr}: {e}"))?;

        let client_bind = SocketAddr::new(IpAddr::V4(Ipv4Addr::UNSPECIFIED), 0);
        let client_endpoint = Endpoint::client(client_bind)
            .map_err(|e| format!("Failed binding QUIC mesh client endpoint on {client_bind}: {e}"))?;

        Ok(Self {
            server_endpoint,
            client_endpoint,
            node_id,
            relay_url: Mutex::new(relay_url),
            provider,
        })
    }

    fn set_relay_url(&self, next: Option<String>) {
        if let Ok(mut g) = self.relay_url.lock() {
            *g = next;
        }
    }

    fn build_pinned_client_config(&self, expected_node_id: &str) -> Result<ClientConfig, String> {
        let expected_sha = decode_hex_32(expected_node_id)
            .ok_or_else(|| "Invalid peer Node ID in invite link.".to_string())?;
        let verifier = Arc::new(PinnedNodeCertVerifier {
            expected_cert_sha256: expected_sha,
            provider: Arc::clone(&self.provider),
        });
        let mut client_crypto =
            rustls::ClientConfig::builder_with_provider(Arc::clone(&self.provider))
                .with_protocol_versions(&[&rustls::version::TLS13])
                .map_err(|e| format!("Failed configuring TLS 1.3 mesh client: {e}"))?
                .dangerous()
                .with_custom_certificate_verifier(verifier)
                .with_no_client_auth();
        client_crypto.alpn_protocols = vec![AIDAR_MESH_ALPN.to_vec()];

        let quic_client = QuicClientConfig::try_from(client_crypto)
            .map_err(|e| format!("Failed creating QUIC client config: {e}"))?;
        Ok(ClientConfig::new(Arc::new(quic_client)))
    }
}

fn discover_non_loopback_ips() -> Vec<IpAddr> {
    let mut found = Vec::new();
    let probe_targets = [
        "192.0.2.1:80",
        "8.8.8.8:80",
        "1.1.1.1:80",
        "192.168.1.1:80",
        "10.0.0.1:80",
        "172.16.0.1:80",
    ];
    for target in probe_targets {
        let Ok(sock) = UdpSocket::bind("0.0.0.0:0") else {
            continue;
        };
        // UDP connect queries OS routing table for active local interface without sending packets.
        if sock.connect(target).is_ok() {
            if let Ok(local) = sock.local_addr() {
                let ip = local.ip();
                let is_link_local = matches!(ip, IpAddr::V4(v4) if v4.is_link_local());
                if !ip.is_unspecified() && !ip.is_loopback() && !is_link_local && !found.contains(&ip) {
                    found.push(ip);
                }
            }
        }
    }
    found
}

impl MeshTransport for QuinnMeshTransport {
    fn node_id(&self) -> String {
        self.node_id.clone()
    }

    fn relay_url(&self) -> Option<String> {
        self.relay_url.lock().ok().and_then(|g| g.clone())
    }

    fn direct_addrs(&self) -> Vec<String> {
        let port = match self.server_endpoint.local_addr() {
            Ok(addr) => addr.port(),
            Err(_) => return Vec::new(),
        };
        let mut addrs: Vec<String> = discover_non_loopback_ips()
            .into_iter()
            .map(|ip| SocketAddr::new(ip, port).to_string())
            .collect();
        let loopback = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), port).to_string();
        if !addrs.contains(&loopback) {
            addrs.push(loopback);
        }
        addrs
    }

    fn classify_connected_addr(&self, remote: SocketAddr) -> String {
        match remote.ip() {
            IpAddr::V4(v4) if v4.is_loopback() => "lan".to_string(),
            IpAddr::V6(v6) if v6.is_loopback() => "lan".to_string(),
            _ => "direct".to_string(),
        }
    }
}

fn encode_mux_frame(stream_id: u32, op: u8, payload: &[u8]) -> Vec<u8> {
    let mut buf = Vec::with_capacity(5 + payload.len());
    buf.extend_from_slice(&stream_id.to_be_bytes());
    buf.push(op);
    buf.extend_from_slice(payload);
    buf
}

fn decode_mux_frame(frame: &[u8]) -> Option<(u32, u8, &[u8])> {
    if frame.len() < 5 {
        return None;
    }
    let stream_id = u32::from_be_bytes([frame[0], frame[1], frame[2], frame[3]]);
    let op = frame[4];
    Some((stream_id, op, &frame[5..]))
}

type WsStream =
    tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<TcpStream>>;

fn pump_tcp_to_ws_writer(
    stream_id: u32,
    mut tcp_stream: TcpStream,
    mut rx_from_ws: mpsc::Receiver<Vec<u8>>,
    tx_to_ws: mpsc::Sender<Vec<u8>>,
) {
    tokio::spawn(async move {
        let (mut tcp_r, mut tcp_w) = tcp_stream.split();
        let read_to_ws = async {
            let mut buf = vec![0u8; 32 * 1024];
            loop {
                match tcp_r.read(&mut buf).await {
                    Ok(0) | Err(_) => break,
                    Ok(n) => {
                        if tx_to_ws
                            .send(encode_mux_frame(stream_id, MUX_OP_DATA, &buf[..n]))
                            .await
                            .is_err()
                        {
                            break;
                        }
                    }
                }
            }
            let _ = tx_to_ws
                .send(encode_mux_frame(stream_id, MUX_OP_CLOSE, &[]))
                .await;
        };
        let write_from_ws = async {
            while let Some(chunk) = rx_from_ws.recv().await {
                if tcp_w.write_all(&chunk).await.is_err() {
                    break;
                }
            }
            let _ = tcp_w.shutdown().await;
        };
        let _ = tokio::join!(read_to_ws, write_from_ws);
    });
}

fn spawn_host_relay_bridge(
    runtime: &tokio::runtime::Runtime,
    ws_url: String,
    target_port: Arc<AtomicU16>,
    relay_connected: Arc<AtomicBool>,
) -> JoinHandle<()> {
    runtime.spawn(async move {
        let Ok((ws_stream, _)) = tokio_tungstenite::connect_async(&ws_url).await else {
            relay_connected.store(false, Ordering::Release);
            return;
        };
        relay_connected.store(true, Ordering::Release);
        let (mut ws_sink, mut ws_recv) = ws_stream.split();
        let (tx_out, mut rx_out) = mpsc::channel::<Vec<u8>>(256);
        let streams: Arc<Mutex<HashMap<u32, mpsc::Sender<Vec<u8>>>>> =
            Arc::new(Mutex::new(HashMap::new()));

        let writer_task = tokio::spawn(async move {
            while let Some(frame) = rx_out.recv().await {
                if ws_sink.send(Message::Binary(frame.into())).await.is_err() {
                    break;
                }
            }
        });

        while let Some(msg_res) = ws_recv.next().await {
            let Ok(msg) = msg_res else {
                break;
            };
            let Message::Binary(bytes) = msg else {
                continue;
            };
            let Some((stream_id, op, payload)) = decode_mux_frame(&bytes) else {
                continue;
            };

            if op == MUX_OP_OPEN {
                let port = target_port.load(Ordering::Acquire);
                if port == 0 {
                    let _ = tx_out
                        .send(encode_mux_frame(stream_id, MUX_OP_CLOSE, &[]))
                        .await;
                    continue;
                }
                let (st_tx, st_rx) = mpsc::channel::<Vec<u8>>(64);
                if let Ok(mut map) = streams.lock() {
                    map.insert(stream_id, st_tx);
                }
                let tx_clone = tx_out.clone();
                let streams_ref = Arc::clone(&streams);
                tokio::spawn(async move {
                    match TcpStream::connect(("127.0.0.1", port)).await {
                        Ok(tcp) => {
                            pump_tcp_to_ws_writer(stream_id, tcp, st_rx, tx_clone);
                        }
                        Err(_) => {
                            if let Ok(mut map) = streams_ref.lock() {
                                map.remove(&stream_id);
                            }
                            let _ = tx_clone
                                .send(encode_mux_frame(stream_id, MUX_OP_CLOSE, &[]))
                                .await;
                        }
                    }
                });
            } else if op == MUX_OP_DATA {
                let target_tx = streams
                    .lock()
                    .ok()
                    .and_then(|map| map.get(&stream_id).cloned());
                if let Some(ch) = target_tx {
                    if ch.send(payload.to_vec()).await.is_err() {
                        if let Ok(mut map) = streams.lock() {
                            map.remove(&stream_id);
                        }
                    }
                }
            } else if op == MUX_OP_CLOSE {
                if let Ok(mut map) = streams.lock() {
                    map.remove(&stream_id);
                }
            }
        }

        relay_connected.store(false, Ordering::Release);
        writer_task.abort();
    })
}

fn spawn_worker_relay_proxy(
    runtime: &tokio::runtime::Runtime,
    ws_stream: WsStream,
    listener: TcpListener,
) -> JoinHandle<()> {
    runtime.spawn(async move {
        let (mut ws_sink, mut ws_recv) = ws_stream.split();
        let (tx_out, mut rx_out) = mpsc::channel::<Vec<u8>>(256);
        let streams: Arc<Mutex<HashMap<u32, mpsc::Sender<Vec<u8>>>>> =
            Arc::new(Mutex::new(HashMap::new()));
        let next_id = Arc::new(AtomicU32::new(1));

        let writer_task = tokio::spawn(async move {
            while let Some(frame) = rx_out.recv().await {
                if ws_sink.send(Message::Binary(frame.into())).await.is_err() {
                    break;
                }
            }
        });

        let streams_for_reader = Arc::clone(&streams);
        let reader_task = tokio::spawn(async move {
            while let Some(msg_res) = ws_recv.next().await {
                let Ok(msg) = msg_res else {
                    break;
                };
                let Message::Binary(bytes) = msg else {
                    continue;
                };
                let Some((stream_id, op, payload)) = decode_mux_frame(&bytes) else {
                    continue;
                };
                if op == MUX_OP_DATA {
                    let target_tx = streams_for_reader
                        .lock()
                        .ok()
                        .and_then(|map| map.get(&stream_id).cloned());
                    if let Some(ch) = target_tx {
                        let _ = ch.send(payload.to_vec()).await;
                    }
                } else if op == MUX_OP_CLOSE {
                    if let Ok(mut map) = streams_for_reader.lock() {
                        map.remove(&stream_id);
                    }
                }
            }
            if let Ok(mut map) = streams_for_reader.lock() {
                map.clear();
            }
        });

        loop {
            let Ok((tcp, _peer)) = listener.accept().await else {
                break;
            };
            let stream_id = next_id.fetch_add(1, Ordering::Relaxed);
            let (st_tx, st_rx) = mpsc::channel::<Vec<u8>>(64);
            if let Ok(mut map) = streams.lock() {
                map.insert(stream_id, st_tx);
            }
            if tx_out
                .send(encode_mux_frame(stream_id, MUX_OP_OPEN, &[]))
                .await
                .is_err()
            {
                break;
            }
            pump_tcp_to_ws_writer(stream_id, tcp, st_rx, tx_out.clone());
        }

        writer_task.abort();
        reader_task.abort();
    })
}

enum TunnelHandle {
    Quic(Connection),
    Relay,
}

struct ActiveTunnel {
    peer_node_id: String,
    local_port: u16,
    transport_mode: String,
    handle: TunnelHandle,
    proxy_task: JoinHandle<()>,
}

struct MeshManagerInner {
    transport: Option<Arc<QuinnMeshTransport>>,
    host_target_port: Arc<AtomicU16>,
    shutting_down: Arc<AtomicBool>,
    relay_connected: Arc<AtomicBool>,
    accept_task: Option<JoinHandle<()>>,
    host_relay_tasks: Vec<JoinHandle<()>>,
    tunnels: HashMap<String, ActiveTunnel>,
}

impl Default for MeshManagerInner {
    fn default() -> Self {
        Self {
            transport: None,
            host_target_port: Arc::new(AtomicU16::new(0)),
            shutting_down: Arc::new(AtomicBool::new(false)),
            relay_connected: Arc::new(AtomicBool::new(false)),
            accept_task: None,
            host_relay_tasks: Vec::new(),
            tunnels: HashMap::new(),
        }
    }
}

pub struct MeshState {
    runtime: tokio::runtime::Runtime,
    inner: Mutex<MeshManagerInner>,
}

impl Default for MeshState {
    fn default() -> Self {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .thread_name("aidar-mesh")
            .enable_all()
            .build()
            .expect("Failed to initialize Tokio runtime for AIDAR mesh");
        Self {
            runtime,
            inner: Mutex::new(MeshManagerInner::default()),
        }
    }
}

async fn bridge_tcp_and_quic(
    mut tcp_stream: TcpStream,
    mut send: quinn::SendStream,
    mut recv: quinn::RecvStream,
) {
    let (mut tcp_r, mut tcp_w) = tcp_stream.split();
    let client_to_mesh = async {
        let res = tokio::io::copy(&mut tcp_r, &mut send).await;
        let _ = send.finish();
        res
    };
    let mesh_to_client = async {
        let res = tokio::io::copy(&mut recv, &mut tcp_w).await;
        let _ = tcp_w.shutdown().await;
        res
    };
    let _ = tokio::join!(client_to_mesh, mesh_to_client);
}

fn spawn_accept_loop(
    runtime: &tokio::runtime::Runtime,
    endpoint: Endpoint,
    target_port: Arc<AtomicU16>,
    shutting_down: Arc<AtomicBool>,
) -> JoinHandle<()> {
    runtime.spawn(async move {
        while !shutting_down.load(Ordering::Acquire) {
            let Some(incoming) = endpoint.accept().await else {
                break;
            };
            let port_ref = Arc::clone(&target_port);
            let shutdown_ref = Arc::clone(&shutting_down);
            tokio::spawn(async move {
                let Ok(conn) = incoming.await else {
                    return;
                };
                while !shutdown_ref.load(Ordering::Acquire) {
                    let Ok((send, recv)) = conn.accept_bi().await else {
                        break;
                    };
                    let port = port_ref.load(Ordering::Acquire);
                    if port == 0 {
                        continue;
                    }
                    tokio::spawn(async move {
                        if let Ok(tcp) = TcpStream::connect(("127.0.0.1", port)).await {
                            bridge_tcp_and_quic(tcp, send, recv).await;
                        }
                    });
                }
            });
        }
    })
}

impl MeshState {
    fn ensure_transport_locked(
        &self,
        guard: &mut MeshManagerInner,
        relay_override: Option<String>,
    ) -> Result<Arc<QuinnMeshTransport>, String> {
        let env_relay = std::env::var("AIDAR_RELAY_URL")
            .ok()
            .or_else(|| std::env::var("AIDAR_MESH_RELAY_URL").ok())
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty());
        let resolved_relay = relay_override
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .or(env_relay);

        if let Some(tr) = &guard.transport {
            if resolved_relay.is_some() {
                tr.set_relay_url(resolved_relay);
            }
            return Ok(Arc::clone(tr));
        }

        guard.shutting_down.store(false, Ordering::Release);
        let transport = self.runtime.block_on(async {
            let bind_addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::UNSPECIFIED), 0);
            QuinnMeshTransport::create(bind_addr, resolved_relay)
        })?;
        let arc_tr = Arc::new(transport);
        let accept_task = spawn_accept_loop(
            &self.runtime,
            arc_tr.server_endpoint.clone(),
            Arc::clone(&guard.host_target_port),
            Arc::clone(&guard.shutting_down),
        );
        guard.transport = Some(Arc::clone(&arc_tr));
        guard.accept_task = Some(accept_task);
        Ok(arc_tr)
    }

    pub fn status(&self) -> Result<MeshStatusResponse, String> {
        let guard = self
            .inner
            .lock()
            .map_err(|_| "Mesh state lock poisoned".to_string())?;

        if let Some(tr) = &guard.transport {
            let relay_url = tr.relay_url();
            let active_tunnels = guard.tunnels.len();
            let has_relay_tunnel = guard
                .tunnels
                .values()
                .any(|t| t.transport_mode == "relay");
            let relay_connected = guard.relay_connected.load(Ordering::Acquire) || has_relay_tunnel;
            let transport_mode = if let Some(first) = guard.tunnels.values().next() {
                first.transport_mode.clone()
            } else if relay_connected {
                "relay".to_string()
            } else {
                "lan".to_string()
            };
            Ok(MeshStatusResponse {
                enabled: true,
                node_id: Some(tr.node_id()),
                relay_connected,
                relay_url,
                active_tunnels,
                transport_mode,
            })
        } else {
            Ok(MeshStatusResponse {
                enabled: false,
                node_id: None,
                relay_connected: false,
                relay_url: None,
                active_tunnels: 0,
                transport_mode: "lan".to_string(),
            })
        }
    }

    #[allow(dead_code)]
    pub fn create_invite(&self, pairing_code: String, target_port: u16) -> Result<MeshInviteResponse, String> {
        self.create_invite_with_relay(pairing_code, target_port, None)
    }

    pub fn create_invite_with_relay(
        &self,
        pairing_code: String,
        target_port: u16,
        relay_url_override: Option<String>,
    ) -> Result<MeshInviteResponse, String> {
        let trimmed_code = pairing_code.trim().to_string();
        if trimmed_code.len() != 6 || !trimmed_code.chars().all(|c| c.is_ascii_digit()) {
            return Err("Pairing code must be exactly 6 digits.".to_string());
        }
        if target_port == 0 {
            return Err("Target local port must be greater than 0.".to_string());
        }

        let mut guard = self
            .inner
            .lock()
            .map_err(|_| "Mesh state lock poisoned".to_string())?;
        guard.host_target_port.store(target_port, Ordering::Release);
        let transport = self.ensure_transport_locked(&mut guard, relay_url_override)?;

        let node_id = transport.node_id();
        let relay_url = transport.relay_url();
        let direct_addrs = transport.direct_addrs();
        let expires_at = now_unix_seconds() + DEFAULT_INVITE_TTL_SECONDS;

        let channel_id = if let Some(ref r_url) = relay_url {
            let cid = generate_random_channel_id()?;
            let ws_url = to_ws_relay_endpoint(r_url, &cid, "host")?;
            let host_relay_task = spawn_host_relay_bridge(
                &self.runtime,
                ws_url,
                Arc::clone(&guard.host_target_port),
                Arc::clone(&guard.relay_connected),
            );
            guard.host_relay_tasks.push(host_relay_task);
            Some(cid)
        } else {
            None
        };

        let ticket = MeshInviteTicket {
            v: 1,
            node_id: node_id.clone(),
            relay_url: relay_url.clone(),
            channel_id,
            direct_addrs,
            code: trimmed_code.clone(),
            expires_at,
        };
        let invite_ticket = encode_invite_ticket(&ticket)?;
        Ok(MeshInviteResponse {
            invite_ticket,
            short_code: trimmed_code,
            node_id,
            relay_url,
        })
    }

    pub fn connect_invite(&self, invite_ticket: String) -> Result<MeshConnectResponse, String> {
        let ticket = decode_and_validate_invite_ticket(&invite_ticket, now_unix_seconds())?;

        let mut guard = self
            .inner
            .lock()
            .map_err(|_| "Mesh state lock poisoned".to_string())?;

        if let Some(existing) = guard.tunnels.get(&ticket.node_id) {
            let alive = !existing.proxy_task.is_finished()
                && match &existing.handle {
                    TunnelHandle::Quic(conn) => conn.close_reason().is_none(),
                    TunnelHandle::Relay => true,
                };
            if alive {
                return Ok(MeshConnectResponse {
                    local_proxy_url: format!("http://127.0.0.1:{}", existing.local_port),
                    peer_node_id: existing.peer_node_id.clone(),
                    pairing_code: ticket.code,
                    transport_mode: existing.transport_mode.clone(),
                });
            }
            if let Some(stale) = guard.tunnels.remove(&ticket.node_id) {
                stale.proxy_task.abort();
            }
        }

        let transport = self.ensure_transport_locked(&mut guard, None)?;
        let client_cfg = transport.build_pinned_client_config(&ticket.node_id)?;

        let candidate_addrs: Vec<SocketAddr> = ticket
            .direct_addrs
            .iter()
            .filter_map(|raw| raw.trim().parse::<SocketAddr>().ok())
            .collect();

        // Step 1: Direct QUIC fast-path (2.5s timeout per direct address).
        let direct_attempt: Result<(Connection, SocketAddr, TcpListener, u16), String> =
            if candidate_addrs.is_empty() {
                Err("No direct addresses listed in invite.".to_string())
            } else {
                self.runtime.block_on(async {
                    let mut attempt_errors: Vec<String> = Vec::new();
                    let mut established: Option<(Connection, SocketAddr)> = None;

                    for addr in candidate_addrs {
                        let connecting = match transport.client_endpoint.connect_with(
                            client_cfg.clone(),
                            addr,
                            MESH_SNI_HOST,
                        ) {
                            Ok(c) => c,
                            Err(e) => {
                                let msg = format!("{addr}: connect_with error: {e}");
                                eprintln!("[aidar-mesh] {msg}");
                                attempt_errors.push(msg);
                                continue;
                            }
                        };
                        match tokio::time::timeout(
                            Duration::from_millis(DIRECT_QUIC_TIMEOUT_MS),
                            connecting,
                        )
                        .await
                        {
                            Ok(Ok(conn)) => {
                                eprintln!("[aidar-mesh] Direct QUIC connected to {addr}");
                                established = Some((conn, addr));
                                break;
                            }
                            Ok(Err(e)) => {
                                let msg = format!("{addr}: QUIC handshake failed: {e}");
                                eprintln!("[aidar-mesh] {msg}");
                                attempt_errors.push(msg);
                            }
                            Err(_) => {
                                let msg = format!(
                                    "{addr}: timed out after {DIRECT_QUIC_TIMEOUT_MS}ms waiting for QUIC handshake"
                                );
                                eprintln!("[aidar-mesh] {msg}");
                                attempt_errors.push(msg);
                            }
                        }
                    }

                    let (conn, connected_addr) = established.ok_or_else(|| {
                        if attempt_errors.is_empty() {
                            "Direct QUIC connection failed across all candidate addresses.".to_string()
                        } else {
                            attempt_errors.join("; ")
                        }
                    })?;

                    let listener = TcpListener::bind("127.0.0.1:0")
                        .await
                        .map_err(|e| format!("Failed to bind local mesh proxy port: {e}"))?;
                    let local_port = listener
                        .local_addr()
                        .map_err(|e| format!("Failed to resolve local mesh proxy port: {e}"))?
                        .port();
                    Ok((conn, connected_addr, listener, local_port))
                })
            };

        if let Ok((conn, connected_addr, listener, local_port)) = direct_attempt {
            let transport_mode = transport.classify_connected_addr(connected_addr);
            let conn_for_task = conn.clone();
            let proxy_task = self.runtime.spawn(async move {
                loop {
                    let Ok((tcp, _peer)) = listener.accept().await else {
                        break;
                    };
                    let c = conn_for_task.clone();
                    tokio::spawn(async move {
                        if let Ok((send, recv)) = c.open_bi().await {
                            bridge_tcp_and_quic(tcp, send, recv).await;
                        }
                    });
                }
            });

            guard.tunnels.insert(
                ticket.node_id.clone(),
                ActiveTunnel {
                    peer_node_id: ticket.node_id.clone(),
                    local_port,
                    transport_mode: transport_mode.clone(),
                    handle: TunnelHandle::Quic(conn),
                    proxy_task,
                },
            );

            return Ok(MeshConnectResponse {
                local_proxy_url: format!("http://127.0.0.1:{local_port}"),
                peer_node_id: ticket.node_id,
                pairing_code: ticket.code,
                transport_mode,
            });
        }

        // Step 2: Automatic Cross-ISP Relay Fallback when direct QUIC cannot traverse CGNAT/firewall.
        let direct_err = direct_attempt
            .err()
            .unwrap_or_else(|| "Direct connection unavailable.".to_string());
        let (relay_url, channel_id) = match (ticket.relay_url.as_ref(), ticket.channel_id.as_ref()) {
            (Some(r), Some(c)) if !r.trim().is_empty() && !c.trim().is_empty() => (r.trim(), c.trim()),
            _ => {
                return Err(format!(
                    "Couldn't reach host PC directly ({direct_err}) and no relay fallback was included in this invite."
                ));
            }
        };

        let ws_endpoint = to_ws_relay_endpoint(relay_url, channel_id, "worker")?;
        let (ws_stream, listener, local_port) = self.runtime.block_on(async {
            let (ws_stream, _) = tokio::time::timeout(
                Duration::from_secs(RELAY_CONNECT_TIMEOUT_SECS),
                tokio_tungstenite::connect_async(&ws_endpoint),
            )
            .await
            .map_err(|_| "Timed out connecting to AIDAR relay server.".to_string())?
            .map_err(|e| format!("Failed connecting to AIDAR relay server: {e}"))?;

            let listener = TcpListener::bind("127.0.0.1:0")
                .await
                .map_err(|e| format!("Failed to bind local relay proxy port: {e}"))?;
            let local_port = listener
                .local_addr()
                .map_err(|e| format!("Failed to resolve local relay proxy port: {e}"))?
                .port();
            Ok::<(WsStream, TcpListener, u16), String>((ws_stream, listener, local_port))
        })?;

        let proxy_task = spawn_worker_relay_proxy(&self.runtime, ws_stream, listener);
        let transport_mode = "relay".to_string();

        guard.tunnels.insert(
            ticket.node_id.clone(),
            ActiveTunnel {
                peer_node_id: ticket.node_id.clone(),
                local_port,
                transport_mode: transport_mode.clone(),
                handle: TunnelHandle::Relay,
                proxy_task,
            },
        );

        Ok(MeshConnectResponse {
            local_proxy_url: format!("http://127.0.0.1:{local_port}"),
            peer_node_id: ticket.node_id,
            pairing_code: ticket.code,
            transport_mode,
        })
    }

    pub fn disconnect_tunnel(&self, peer_node_id: String) -> Result<MeshDisconnectResponse, String> {
        let mut guard = self
            .inner
            .lock()
            .map_err(|_| "Mesh state lock poisoned".to_string())?;
        if let Some(tunnel) = guard.tunnels.remove(peer_node_id.trim()) {
            tunnel.proxy_task.abort();
            if let TunnelHandle::Quic(conn) = tunnel.handle {
                conn.close(0u32.into(), b"aidar disconnect");
            }
            Ok(MeshDisconnectResponse { disconnected: true })
        } else {
            Ok(MeshDisconnectResponse { disconnected: false })
        }
    }

    pub fn shutdown(&self) {
        let mut guard = match self.inner.lock() {
            Ok(g) => g,
            Err(poisoned) => poisoned.into_inner(),
        };
        guard.shutting_down.store(true, Ordering::Release);
        guard.relay_connected.store(false, Ordering::Release);
        for (_, tunnel) in guard.tunnels.drain() {
            tunnel.proxy_task.abort();
            if let TunnelHandle::Quic(conn) = tunnel.handle {
                conn.close(0u32.into(), b"aidar shutdown");
            }
        }
        for task in guard.host_relay_tasks.drain(..) {
            task.abort();
        }
        if let Some(task) = guard.accept_task.take() {
            task.abort();
        }
        if let Some(transport) = guard.transport.take() {
            let server_endpoint = transport.server_endpoint.clone();
            let client_endpoint = transport.client_endpoint.clone();
            self.runtime.block_on(async move {
                server_endpoint.close(0u32.into(), b"aidar shutdown");
                client_endpoint.close(0u32.into(), b"aidar shutdown");
                let _ = tokio::time::timeout(Duration::from_secs(2), server_endpoint.wait_idle()).await;
                let _ = tokio::time::timeout(Duration::from_secs(2), client_endpoint.wait_idle()).await;
            });
        }
    }
}

pub fn shutdown_mesh(state: &MeshState) {
    state.shutdown();
}

#[tauri::command]
pub fn get_mesh_status(state: tauri::State<'_, MeshState>) -> Result<MeshStatusResponse, String> {
    state.status()
}

#[tauri::command]
pub fn create_mesh_invite(
    state: tauri::State<'_, MeshState>,
    pairing_code: String,
    target_port: u16,
    relay_url: Option<String>,
) -> Result<MeshInviteResponse, String> {
    state.create_invite_with_relay(pairing_code, target_port, relay_url)
}

#[tauri::command]
pub fn connect_mesh_invite(
    state: tauri::State<'_, MeshState>,
    invite_ticket: String,
) -> Result<MeshConnectResponse, String> {
    state.connect_invite(invite_ticket)
}

#[tauri::command]
pub fn disconnect_mesh_tunnel(
    state: tauri::State<'_, MeshState>,
    peer_node_id: String,
) -> Result<MeshDisconnectResponse, String> {
    state.disconnect_tunnel(peer_node_id)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{Read, Write};

    fn sample_node_id() -> String {
        hex_encode(&[0xAB; 32])
    }

    #[test]
    fn invite_ticket_roundtrip_and_validation() {
        let now = now_unix_seconds();
        let ticket = MeshInviteTicket {
            v: 1,
            node_id: sample_node_id(),
            relay_url: Some("https://relay.example.invalid/".to_string()),
            channel_id: Some("0123456789abcdef0123456789abcdef".to_string()),
            direct_addrs: vec!["127.0.0.1:45123".to_string()],
            code: "042819".to_string(),
            expires_at: now + 300,
        };
        let encoded = encode_invite_ticket(&ticket).expect("encode ticket");
        assert!(encoded.starts_with(INVITE_PREFIX));

        let decoded = decode_and_validate_invite_ticket(&encoded, now).expect("decode ticket");
        assert_eq!(decoded, ticket);

        // Phase 3 backward-compatible ticket without channel_id
        let legacy_json = serde_json::json!({
            "v": 1,
            "node_id": sample_node_id(),
            "relay_url": null,
            "direct_addrs": ["127.0.0.1:45123"],
            "code": "042819",
            "expires_at": now + 300
        });
        let legacy_ticket_str = format!(
            "{INVITE_PREFIX}{}",
            URL_SAFE_NO_PAD.encode(serde_json::to_vec(&legacy_json).unwrap())
        );
        let decoded_legacy =
            decode_and_validate_invite_ticket(&legacy_ticket_str, now).expect("decode legacy");
        assert_eq!(decoded_legacy.channel_id, None);

        assert!(decode_and_validate_invite_ticket("https://bad.example/123", now).is_err());
        assert!(decode_and_validate_invite_ticket("aidar://pair/!!!not-base64!!!", now).is_err());

        let bad_ver = MeshInviteTicket {
            v: 2,
            ..ticket.clone()
        };
        assert!(decode_and_validate_invite_ticket(&encode_invite_ticket(&bad_ver).unwrap(), now).is_err());

        let bad_id = MeshInviteTicket {
            node_id: "too-short".to_string(),
            ..ticket.clone()
        };
        assert!(decode_and_validate_invite_ticket(&encode_invite_ticket(&bad_id).unwrap(), now).is_err());

        let bad_code = MeshInviteTicket {
            code: "abc".to_string(),
            ..ticket.clone()
        };
        assert!(decode_and_validate_invite_ticket(&encode_invite_ticket(&bad_code).unwrap(), now).is_err());

        // Within 60s clock-skew grace window stays valid; past grace window is rejected
        assert!(decode_and_validate_invite_ticket(&encoded, now + 301).is_ok());
        assert!(decode_and_validate_invite_ticket(&encoded, now + 300 + CLOCK_SKEW_GRACE_SECONDS).is_err());
    }

    #[test]
    fn non_loopback_lan_quic_tunnel_proxies_tcp_bytes_end_to_end() {
        let lan_ips = discover_non_loopback_ips();
        if lan_ips.is_empty() {
            // Skip gracefully on isolated loopback-only CI hosts
            return;
        }

        let mock_server = std::net::TcpListener::bind("127.0.0.1:0").expect("bind mock target");
        let target_port = mock_server.local_addr().unwrap().port();
        let server_thread = std::thread::spawn(move || {
            if let Ok((mut stream, _)) = mock_server.accept() {
                let mut buf = [0u8; 64];
                if let Ok(n) = stream.read(&mut buf) {
                    let _ = stream.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 13\r\n\r\nPONG:");
                    let _ = stream.write_all(&buf[..n]);
                    let _ = stream.flush();
                }
            }
        });

        let host_mesh = MeshState::default();
        let worker_mesh = MeshState::default();

        let invite = host_mesh
            .create_invite("135790".to_string(), target_port)
            .expect("host create invite");

        // Verify both server and client endpoints bound 0.0.0.0:0 (not 127.0.0.1:0)
        {
            let guard = host_mesh.inner.lock().unwrap();
            let tr = guard.transport.as_ref().unwrap();
            assert_eq!(
                tr.server_endpoint.local_addr().unwrap().ip(),
                IpAddr::V4(Ipv4Addr::UNSPECIFIED)
            );
            assert_eq!(
                tr.client_endpoint.local_addr().unwrap().ip(),
                IpAddr::V4(Ipv4Addr::UNSPECIFIED)
            );
        }

        // Strip loopback 127.0.0.1 so Worker is forced to dial the non-loopback LAN IPv4 address
        let mut parsed =
            decode_and_validate_invite_ticket(&invite.invite_ticket, now_unix_seconds()).unwrap();
        parsed.direct_addrs.retain(|a| !a.starts_with("127.0.0.1:"));
        assert!(
            !parsed.direct_addrs.is_empty(),
            "expected at least one non-loopback LAN direct_addr"
        );
        let lan_only_ticket = encode_invite_ticket(&parsed).unwrap();

        let conn_info = worker_mesh
            .connect_invite(lan_only_ticket)
            .expect("worker connect over non-loopback LAN IPv4");
        assert_eq!(conn_info.transport_mode, "direct");
        assert_eq!(conn_info.pairing_code, "135790");

        let proxy_addr = conn_info
            .local_proxy_url
            .trim_start_matches("http://")
            .to_string();
        let mut client_tcp =
            std::net::TcpStream::connect(&proxy_addr).expect("connect to local mesh proxy");
        client_tcp
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        client_tcp.write_all(b"LAN_PING").unwrap();
        client_tcp.flush().unwrap();

        let mut resp = [0u8; 64];
        let n = client_tcp.read(&mut resp).expect("read proxied response");
        let text = String::from_utf8_lossy(&resp[..n]);
        assert!(text.contains("PONG:LAN_PING"), "unexpected LAN QUIC response: {text}");

        worker_mesh.shutdown();
        host_mesh.shutdown();
        let _ = server_thread.join();
    }

    #[test]
    fn local_quic_mesh_tunnel_proxies_tcp_bytes_end_to_end() {
        let mock_server = std::net::TcpListener::bind("127.0.0.1:0").expect("bind mock server");
        let target_port = mock_server.local_addr().unwrap().port();
        let server_thread = std::thread::spawn(move || {
            if let Ok((mut stream, _)) = mock_server.accept() {
                let mut buf = [0u8; 64];
                if let Ok(n) = stream.read(&mut buf) {
                    let _ = stream.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 8\r\n\r\nPONG");
                    let _ = stream.write_all(&buf[..n]);
                    let _ = stream.flush();
                }
            }
        });

        let host_mesh = MeshState::default();
        let worker_mesh = MeshState::default();

        let invite = host_mesh
            .create_invite("654321".to_string(), target_port)
            .expect("host create mesh invite");
        assert!(invite.invite_ticket.starts_with(INVITE_PREFIX));
        assert_eq!(invite.short_code, "654321");

        let conn_info = worker_mesh
            .connect_invite(invite.invite_ticket)
            .expect("worker connect via mesh invite");
        assert!(conn_info.local_proxy_url.starts_with("http://127.0.0.1:"));
        assert_eq!(conn_info.pairing_code, "654321");

        let proxy_addr = conn_info
            .local_proxy_url
            .trim_start_matches("http://")
            .to_string();
        let mut client_tcp =
            std::net::TcpStream::connect(&proxy_addr).expect("connect to local mesh proxy");
        client_tcp
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        client_tcp.write_all(b"PING").unwrap();
        client_tcp.flush().unwrap();

        let mut resp = [0u8; 64];
        let n = client_tcp.read(&mut resp).expect("read proxied response");
        let text = String::from_utf8_lossy(&resp[..n]);
        assert!(text.contains("PONGPING"), "unexpected response: {text}");

        let disconn = worker_mesh
            .disconnect_tunnel(conn_info.peer_node_id)
            .expect("disconnect tunnel");
        assert!(disconn.disconnected);

        worker_mesh.shutdown();
        host_mesh.shutdown();
        let _ = server_thread.join();
    }

    #[test]
    fn relay_fallback_proxies_tcp_bytes_when_direct_quic_fails() {
        // 1. Target local TCP echo/HTTP server simulating host AIDAR Coordinator
        let mock_target = std::net::TcpListener::bind("127.0.0.1:0").expect("bind target");
        let target_port = mock_target.local_addr().unwrap().port();
        let target_thread = std::thread::spawn(move || {
            if let Ok((mut stream, _)) = mock_target.accept() {
                let mut buf = [0u8; 64];
                if let Ok(n) = stream.read(&mut buf) {
                    let _ = stream.write_all(b"RELAY_OK:");
                    let _ = stream.write_all(&buf[..n]);
                    let _ = stream.flush();
                }
            }
        });

        // 2. Bind an unused local port that immediately refuses/times out direct QUIC
        let closed_udp = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
        let unreachable_port = closed_udp.local_addr().unwrap().port();
        drop(closed_udp);

        // 3. Spin up an in-process minimal WebSocket binary relay pairing host & worker
        let relay_rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        let (relay_port, relay_task) = relay_rt.block_on(async {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let port = listener.local_addr().unwrap().port();
            let task = tokio::spawn(async move {
                let (s1, _) = listener.accept().await.unwrap();
                let (s2, _) = listener.accept().await.unwrap();
                let ws1 = tokio_tungstenite::accept_async(s1).await.unwrap();
                let ws2 = tokio_tungstenite::accept_async(s2).await.unwrap();
                let (mut tx1, mut rx1) = ws1.split();
                let (mut tx2, mut rx2) = ws2.split();
                let a = async {
                    while let Some(Ok(msg)) = rx1.next().await {
                        if let Message::Binary(b) = msg {
                            let _ = tx2.send(Message::Binary(b)).await;
                        }
                    }
                };
                let b = async {
                    while let Some(Ok(msg)) = rx2.next().await {
                        if let Message::Binary(b) = msg {
                            let _ = tx1.send(Message::Binary(b)).await;
                        }
                    }
                };
                let _ = tokio::join!(a, b);
            });
            (port, task)
        });

        let host_mesh = MeshState::default();
        let worker_mesh = MeshState::default();

        let invite = host_mesh
            .create_invite_with_relay(
                "778899".to_string(),
                target_port,
                Some(format!("ws://127.0.0.1:{relay_port}")),
            )
            .expect("host create relay invite");

        // Wait briefly so host outbound WS connects to mock relay before worker dials
        std::thread::sleep(Duration::from_millis(120));

        // Rewrite ticket direct_addrs to unreachable port so Step 1 (Direct QUIC) fails and Step 2 (Relay Fallback) runs
        let mut parsed_ticket =
            decode_and_validate_invite_ticket(&invite.invite_ticket, now_unix_seconds()).unwrap();
        parsed_ticket.direct_addrs = vec![format!("127.0.0.1:{unreachable_port}")];
        let cgnat_ticket = encode_invite_ticket(&parsed_ticket).unwrap();

        let conn_info = worker_mesh
            .connect_invite(cgnat_ticket)
            .expect("worker connect via automatic relay fallback");
        assert_eq!(conn_info.transport_mode, "relay");
        assert!(conn_info.local_proxy_url.starts_with("http://127.0.0.1:"));
        assert_eq!(conn_info.pairing_code, "778899");

        let proxy_addr = conn_info
            .local_proxy_url
            .trim_start_matches("http://")
            .to_string();
        let mut client_tcp =
            std::net::TcpStream::connect(&proxy_addr).expect("connect to local relay proxy");
        client_tcp
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        client_tcp.write_all(b"HELLO_RELAY").unwrap();
        client_tcp.flush().unwrap();

        let mut resp = [0u8; 64];
        let n = client_tcp.read(&mut resp).expect("read relayed response");
        let text = String::from_utf8_lossy(&resp[..n]);
        assert!(text.contains("RELAY_OK:HELLO_RELAY"), "unexpected relay response: {text}");

        worker_mesh.shutdown();
        host_mesh.shutdown();
        relay_task.abort();
        let _ = target_thread.join();
    }
}
