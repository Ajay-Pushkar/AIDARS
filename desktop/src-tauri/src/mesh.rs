use std::collections::HashMap;
use std::net::{IpAddr, Ipv4Addr, SocketAddr, UdpSocket};
use std::sync::atomic::{AtomicBool, AtomicU16, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use base64::Engine as _;
use quinn::crypto::rustls::{QuicClientConfig, QuicServerConfig};
use quinn::{ClientConfig, Connection, Endpoint, ServerConfig};
use rcgen::{CertificateParams, KeyPair, PKCS_ED25519};
use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer, ServerName, UnixTime};
use rustls::{CertificateError, DigitallySignedStruct, SignatureScheme};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use tokio::net::{TcpListener, TcpStream};
use tokio::task::JoinHandle;

pub const AIDAR_MESH_ALPN: &[u8] = b"aidar/mesh/v1";
pub const INVITE_PREFIX: &str = "aidar://pair/";
const DEFAULT_INVITE_TTL_SECONDS: u64 = 300;
const CONNECT_TIMEOUT_SECS: u64 = 10;
const MESH_SNI_HOST: &str = "aidar.mesh.local";

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct MeshInviteTicket {
    pub v: u8,
    pub node_id: String,
    pub relay_url: Option<String>,
    pub direct_addrs: Vec<String>,
    pub code: String,
    pub expires_at: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MeshStatusResponse {
    pub enabled: bool,
    pub node_id: Option<String>,
    pub relay_connected: bool,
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
    if ticket.expires_at <= now_unix {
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
    endpoint: Endpoint,
    node_id: String,
    relay_url: Option<String>,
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
        let endpoint = Endpoint::server(server_config, bind_addr)
            .map_err(|e| format!("Failed binding QUIC mesh endpoint: {e}"))?;

        Ok(Self {
            endpoint,
            node_id,
            relay_url,
            provider,
        })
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

fn discover_outbound_ip() -> Option<IpAddr> {
    let sock = UdpSocket::bind("0.0.0.0:0").ok()?;
    // UDP connect sets routing interface without transmitting packets.
    if sock.connect("192.0.2.1:80").is_ok() {
        let ip = sock.local_addr().ok()?.ip();
        if !ip.is_unspecified() && !ip.is_loopback() {
            return Some(ip);
        }
    }
    None
}

impl MeshTransport for QuinnMeshTransport {
    fn node_id(&self) -> String {
        self.node_id.clone()
    }

    fn relay_url(&self) -> Option<String> {
        self.relay_url.clone()
    }

    fn direct_addrs(&self) -> Vec<String> {
        let port = match self.endpoint.local_addr() {
            Ok(addr) => addr.port(),
            Err(_) => return Vec::new(),
        };
        let mut addrs = Vec::new();
        if let Some(ip) = discover_outbound_ip() {
            addrs.push(SocketAddr::new(ip, port).to_string());
        }
        addrs.push(SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), port).to_string());
        addrs
    }

    fn classify_connected_addr(&self, remote: SocketAddr) -> String {
        match remote.ip() {
            IpAddr::V4(v4) if v4.is_loopback() || v4.is_private() || v4.is_link_local() => {
                if v4.is_loopback() {
                    "lan".to_string()
                } else {
                    "direct".to_string()
                }
            }
            IpAddr::V6(v6) if v6.is_loopback() => "lan".to_string(),
            _ => "direct".to_string(),
        }
    }
}

struct ActiveTunnel {
    peer_node_id: String,
    local_port: u16,
    transport_mode: String,
    conn: Connection,
    proxy_task: JoinHandle<()>,
}

struct MeshManagerInner {
    transport: Option<Arc<QuinnMeshTransport>>,
    host_target_port: Arc<AtomicU16>,
    shutting_down: Arc<AtomicBool>,
    accept_task: Option<JoinHandle<()>>,
    tunnels: HashMap<String, ActiveTunnel>,
}

impl Default for MeshManagerInner {
    fn default() -> Self {
        Self {
            transport: None,
            host_target_port: Arc::new(AtomicU16::new(0)),
            shutting_down: Arc::new(AtomicBool::new(false)),
            accept_task: None,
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
    let mesh_to_client = async { tokio::io::copy(&mut recv, &mut tcp_w).await };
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
    ) -> Result<Arc<QuinnMeshTransport>, String> {
        if let Some(tr) = &guard.transport {
            return Ok(Arc::clone(tr));
        }

        guard.shutting_down.store(false, Ordering::Release);
        let relay_url = std::env::var("AIDAR_MESH_RELAY_URL")
            .ok()
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty());

        let transport = self.runtime.block_on(async {
            let bind_addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::UNSPECIFIED), 0);
            QuinnMeshTransport::create(bind_addr, relay_url)
        })?;
        let arc_tr = Arc::new(transport);
        let accept_task = spawn_accept_loop(
            &self.runtime,
            arc_tr.endpoint.clone(),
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
            let relay_connected = tr.relay_url().is_some();
            let active_tunnels = guard.tunnels.len();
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
                active_tunnels,
                transport_mode,
            })
        } else {
            Ok(MeshStatusResponse {
                enabled: false,
                node_id: None,
                relay_connected: false,
                active_tunnels: 0,
                transport_mode: "lan".to_string(),
            })
        }
    }

    pub fn create_invite(&self, pairing_code: String, target_port: u16) -> Result<MeshInviteResponse, String> {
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
        let transport = self.ensure_transport_locked(&mut guard)?;

        let node_id = transport.node_id();
        let relay_url = transport.relay_url();
        let direct_addrs = transport.direct_addrs();
        let expires_at = now_unix_seconds() + DEFAULT_INVITE_TTL_SECONDS;

        let ticket = MeshInviteTicket {
            v: 1,
            node_id: node_id.clone(),
            relay_url: relay_url.clone(),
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
            return Ok(MeshConnectResponse {
                local_proxy_url: format!("http://127.0.0.1:{}", existing.local_port),
                peer_node_id: existing.peer_node_id.clone(),
                pairing_code: ticket.code,
                transport_mode: existing.transport_mode.clone(),
            });
        }

        let transport = self.ensure_transport_locked(&mut guard)?;
        let client_cfg = transport.build_pinned_client_config(&ticket.node_id)?;

        let mut candidate_addrs: Vec<SocketAddr> = ticket
            .direct_addrs
            .iter()
            .filter_map(|raw| raw.trim().parse::<SocketAddr>().ok())
            .collect();

        let mut dialed_via_relay = false;
        if candidate_addrs.is_empty() {
            if let Some(ref relay_raw) = ticket.relay_url {
                if let Ok(relay_sock) = relay_raw.trim().parse::<SocketAddr>() {
                    candidate_addrs.push(relay_sock);
                    dialed_via_relay = true;
                }
            }
        }
        if candidate_addrs.is_empty() {
            return Err("Invite link contains no reachable endpoint addresses.".to_string());
        }

        let (conn, connected_addr, listener, local_port) = self.runtime.block_on(async {
            let mut last_err: Option<String> = None;
            let mut established: Option<(Connection, SocketAddr)> = None;

            for addr in candidate_addrs {
                let connecting = match transport.endpoint.connect_with(client_cfg.clone(), addr, MESH_SNI_HOST) {
                    Ok(c) => c,
                    Err(e) => {
                        last_err = Some(e.to_string());
                        continue;
                    }
                };
                match tokio::time::timeout(Duration::from_secs(CONNECT_TIMEOUT_SECS), connecting).await {
                    Ok(Ok(conn)) => {
                        established = Some((conn, addr));
                        break;
                    }
                    Ok(Err(e)) => {
                        last_err = Some(e.to_string());
                    }
                    Err(_) => {
                        last_err = Some(format!("Timed out dialing {addr}"));
                    }
                }
            }

            let (conn, connected_addr) = established.ok_or_else(|| {
                last_err.unwrap_or_else(|| {
                    "Couldn't reach host PC via remote mesh invite.".to_string()
                })
            })?;

            let listener = TcpListener::bind("127.0.0.1:0")
                .await
                .map_err(|e| format!("Failed to bind local mesh proxy port: {e}"))?;
            let local_port = listener
                .local_addr()
                .map_err(|e| format!("Failed to resolve local mesh proxy port: {e}"))?
                .port();
            Ok::<(Connection, SocketAddr, TcpListener, u16), String>((
                conn,
                connected_addr,
                listener,
                local_port,
            ))
        })?;

        let transport_mode = if dialed_via_relay {
            "relay".to_string()
        } else {
            transport.classify_connected_addr(connected_addr)
        };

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
                conn,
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
            tunnel.conn.close(0u32.into(), b"aidar disconnect");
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
        for (_, tunnel) in guard.tunnels.drain() {
            tunnel.proxy_task.abort();
            tunnel.conn.close(0u32.into(), b"aidar shutdown");
        }
        if let Some(task) = guard.accept_task.take() {
            task.abort();
        }
        if let Some(transport) = guard.transport.take() {
            let endpoint = transport.endpoint.clone();
            self.runtime.block_on(async move {
                endpoint.close(0u32.into(), b"aidar shutdown");
                let _ = tokio::time::timeout(Duration::from_secs(2), endpoint.wait_idle()).await;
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
) -> Result<MeshInviteResponse, String> {
    state.create_invite(pairing_code, target_port)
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
            direct_addrs: vec!["127.0.0.1:45123".to_string()],
            code: "042819".to_string(),
            expires_at: now + 300,
        };
        let encoded = encode_invite_ticket(&ticket).expect("encode ticket");
        assert!(encoded.starts_with(INVITE_PREFIX));

        let decoded = decode_and_validate_invite_ticket(&encoded, now).expect("decode ticket");
        assert_eq!(decoded, ticket);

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

        assert!(decode_and_validate_invite_ticket(&encoded, now + 301).is_err());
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
}
