use std::io::{BufRead, BufReader, Write};
use std::net::{SocketAddr, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::{mpsc, Mutex};
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};
use tauri::Manager;

#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq)]
pub struct SidecarHandshake {
    pub ready: bool,
    pub host: String,
    pub port: u16,
    pub mode: String,
    pub openapi_url: String,
    pub ws_url: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct SidecarConnectionInfo {
    pub base_url: String,
    pub ws_url: String,
    pub token: String,
}

pub struct SidecarProcess {
    pub base_url: String,
    pub ws_url: String,
    pub token: String,
    pub host: String,
    pub port: u16,
    pub child: Child,
}

pub struct SidecarState {
    pub inner: Mutex<Option<SidecarProcess>>,
}

impl Default for SidecarState {
    fn default() -> Self {
        Self {
            inner: Mutex::new(None),
        }
    }
}

pub fn generate_session_token() -> Result<String, String> {
    let mut bytes = [0u8; 32];
    getrandom::getrandom(&mut bytes).map_err(|e| format!("Failed to generate CSPRNG token: {e}"))?;
    let mut hex = String::with_capacity(64);
    for b in bytes {
        use std::fmt::Write;
        let _ = write!(&mut hex, "{b:02x}");
    }
    Ok(hex)
}

pub fn parse_handshake_line(line: &str) -> Result<SidecarHandshake, String> {
    let trimmed = line.trim();
    if trimmed.is_empty() {
        return Err("Empty handshake line".to_string());
    }
    let parsed: SidecarHandshake =
        serde_json::from_str(trimmed).map_err(|e| format!("Invalid handshake JSON: {e}"))?;
    if !parsed.ready {
        return Err("Sidecar reported ready=false".to_string());
    }
    if parsed.port == 0 {
        return Err("Sidecar reported invalid port 0".to_string());
    }
    if parsed.host.trim().is_empty() || parsed.ws_url.trim().is_empty() {
        return Err("Sidecar handshake missing host or ws_url".to_string());
    }
    Ok(parsed)
}

pub fn build_shutdown_http_request(host: &str, port: u16, token: &str) -> String {
    format!(
        "POST /api/v1/ui/shutdown HTTP/1.1\r\nHost: {host}:{port}\r\nAuthorization: Bearer {token}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
    )
}

fn find_python_src_dir() -> Option<PathBuf> {
    if let Ok(cwd) = std::env::current_dir() {
        for ancestor in cwd.ancestors() {
            let candidate = ancestor.join("src").join("aidars").join("ui_api");
            if candidate.is_dir() {
                return Some(ancestor.join("src"));
            }
        }
    }
    None
}

fn resolve_bundled_sidecar_exe(app: &tauri::AppHandle) -> Result<PathBuf, String> {
    let exe_name = if cfg!(windows) {
        "aidar-engine.exe"
    } else {
        "aidar-engine"
    };
    let rel = Path::new("resources")
        .join("sidecar")
        .join("aidar-engine")
        .join(exe_name);

    if let Ok(res_dir) = app.path().resource_dir() {
        let p = res_dir.join(&rel);
        if p.is_file() {
            return Ok(p);
        }
        let alt = res_dir.join("sidecar").join("aidar-engine").join(exe_name);
        if alt.is_file() {
            return Ok(alt);
        }
    }
    if let Ok(cur_exe) = std::env::current_exe() {
        if let Some(dir) = cur_exe.parent() {
            let p = dir.join(&rel);
            if p.is_file() {
                return Ok(p);
            }
        }
    }
    Err(format!(
        "Bundled AIDAR sidecar executable was not found at {}",
        rel.display()
    ))
}

pub fn spawn_sidecar(app: &tauri::AppHandle) -> Result<SidecarProcess, String> {
    let token = generate_session_token()?;

    let mut cmd = if cfg!(debug_assertions) {
        let python_bin = std::env::var("AIDAR_PYTHON_EXE")
            .ok()
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(|| "python".to_string());
        let mut c = Command::new(python_bin);
        c.args([
            "-m",
            "aidars.ui_api.sidecar",
            "--ui-port",
            "0",
            "--ui-mode",
            "desktop",
        ]);
        if let Some(src_dir) = find_python_src_dir() {
            let existing = std::env::var("PYTHONPATH").unwrap_or_default();
            let sep = if cfg!(windows) { ";" } else { ":" };
            let combined = if existing.trim().is_empty() {
                src_dir.to_string_lossy().into_owned()
            } else {
                format!("{}{}{}", src_dir.to_string_lossy(), sep, existing)
            };
            c.env("PYTHONPATH", combined);
        }
        c
    } else {
        let exe = resolve_bundled_sidecar_exe(app)?;
        let mut c = Command::new(exe);
        c.args(["--ui-port", "0", "--ui-mode", "desktop"]);
        c
    };

    cmd.env("AIDAR_UI_SESSION_TOKEN", &token);
    cmd.stdout(Stdio::piped());
    cmd.stderr(Stdio::piped());

    #[cfg(windows)]
    {
        use std::os::windows::process::CommandExt;
        const CREATE_NO_WINDOW: u32 = 0x08000000;
        cmd.creation_flags(CREATE_NO_WINDOW);
    }

    let mut child = cmd
        .spawn()
        .map_err(|e| format!("Failed to spawn AIDAR sidecar process: {e}"))?;

    if let Some(stderr) = child.stderr.take() {
        std::thread::spawn(move || {
            let reader = BufReader::new(stderr);
            for line in reader.lines().map_while(Result::ok) {
                eprintln!("[aidar-sidecar] {line}");
            }
        });
    }

    let stdout = child
        .stdout
        .take()
        .ok_or_else(|| "Failed to attach to sidecar stdout".to_string())?;

    let (tx, rx) = mpsc::channel::<Result<SidecarHandshake, String>>();
    std::thread::spawn(move || {
        let reader = BufReader::new(stdout);
        for line in reader.lines().map_while(Result::ok) {
            if let Ok(hs) = parse_handshake_line(&line) {
                let _ = tx.send(Ok(hs));
                return;
            }
        }
        let _ = tx.send(Err("Sidecar stdout closed before emitting readiness handshake".to_string()));
    });

    let handshake = match rx.recv_timeout(Duration::from_secs(20)) {
        Ok(Ok(hs)) => hs,
        Ok(Err(err_msg)) => {
            let _ = child.kill();
            let _ = child.wait();
            return Err(err_msg);
        }
        Err(_) => {
            let _ = child.kill();
            let _ = child.wait();
            return Err("Timed out after 20s waiting for AIDAR sidecar readiness".to_string());
        }
    };

    let base_url = format!("http://{}:{}", handshake.host, handshake.port);
    Ok(SidecarProcess {
        base_url,
        ws_url: handshake.ws_url,
        token,
        host: handshake.host,
        port: handshake.port,
        child,
    })
}

pub fn shutdown_sidecar(state: &SidecarState) {
    let process = {
        let mut guard = match state.inner.lock() {
            Ok(g) => g,
            Err(poisoned) => poisoned.into_inner(),
        };
        guard.take()
    };

    let Some(mut proc) = process else {
        return;
    };

    let addr_str = format!("{}:{}", proc.host, proc.port);
    if let Ok(addr) = addr_str.parse::<SocketAddr>() {
        if let Ok(mut stream) = TcpStream::connect_timeout(&addr, Duration::from_secs(3)) {
            let _ = stream.set_write_timeout(Some(Duration::from_secs(3)));
            let _ = stream.set_read_timeout(Some(Duration::from_secs(3)));
            let req = build_shutdown_http_request(&proc.host, proc.port, &proc.token);
            let _ = stream.write_all(req.as_bytes());
            let _ = stream.flush();
        }
    }

    let deadline = Instant::now() + Duration::from_millis(2500);
    loop {
        match proc.child.try_wait() {
            Ok(Some(_)) => return,
            Ok(None) => {
                if Instant::now() >= deadline {
                    break;
                }
                std::thread::sleep(Duration::from_millis(50));
            }
            Err(_) => break,
        }
    }

    let _ = proc.child.kill();
    let _ = proc.child.wait();
}

#[tauri::command]
pub fn get_sidecar_connection(state: tauri::State<'_, SidecarState>) -> Result<SidecarConnectionInfo, String> {
    let guard = state
        .inner
        .lock()
        .map_err(|_| "Sidecar state lock poisoned".to_string())?;
    let proc = guard
        .as_ref()
        .ok_or_else(|| "AIDAR local engine is not running".to_string())?;
    Ok(SidecarConnectionInfo {
        base_url: proc.base_url.clone(),
        ws_url: proc.ws_url.clone(),
        token: proc.token.clone(),
    })
}

fn send_loopback_http(
    host: &str,
    port: u16,
    method: &str,
    path: &str,
    token: &str,
    body: Option<&str>,
) -> Result<String, String> {
    use std::io::Read;

    let addr_str = format!("{host}:{port}");
    let addr: SocketAddr = addr_str
        .parse()
        .map_err(|e| format!("Invalid sidecar address {addr_str}: {e}"))?;
    let mut stream = TcpStream::connect_timeout(&addr, Duration::from_secs(3))
        .map_err(|e| format!("Failed connecting to sidecar: {e}"))?;
    let _ = stream.set_read_timeout(Some(Duration::from_secs(3)));
    let _ = stream.set_write_timeout(Some(Duration::from_secs(3)));

    let payload = body.unwrap_or("");
    let req = if body.is_some() {
        format!(
            "{method} {path} HTTP/1.1\r\nHost: {host}:{port}\r\nAuthorization: Bearer {token}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{payload}",
            payload.len()
        )
    } else {
        format!(
            "{method} {path} HTTP/1.1\r\nHost: {host}:{port}\r\nAuthorization: Bearer {token}\r\nConnection: close\r\n\r\n"
        )
    };
    stream
        .write_all(req.as_bytes())
        .map_err(|e| format!("Failed writing sidecar HTTP request: {e}"))?;
    let _ = stream.flush();

    let mut raw = String::new();
    stream
        .read_to_string(&mut raw)
        .map_err(|e| format!("Failed reading sidecar HTTP response: {e}"))?;
    let body_part = raw
        .split_once("\r\n\r\n")
        .map(|(_, b)| b)
        .unwrap_or(&raw)
        .trim()
        .to_string();
    Ok(body_part)
}

pub fn toggle_worker_pause_http(state: &SidecarState) -> Result<bool, String> {
    let (host, port, token) = {
        let guard = state
            .inner
            .lock()
            .map_err(|_| "Sidecar state lock poisoned".to_string())?;
        let proc = guard
            .as_ref()
            .ok_or_else(|| "AIDAR local engine is not running".to_string())?;
        (proc.host.clone(), proc.port, proc.token.clone())
    };

    let current_body = send_loopback_http(
        &host,
        port,
        "GET",
        "/api/v1/ui/settings/guardrails",
        &token,
        None,
    )?;
    let parsed: serde_json::Value = serde_json::from_str(&current_body)
        .map_err(|e| format!("Invalid guardrails JSON from sidecar: {e}"))?;
    let mut guardrails = parsed
        .get("guardrails")
        .cloned()
        .unwrap_or_else(|| serde_json::json!({}));

    let current_paused = guardrails
        .get("paused_manually")
        .and_then(|v| v.as_bool())
        .unwrap_or(false);
    let next_paused = !current_paused;
    if let Some(obj) = guardrails.as_object_mut() {
        obj.insert("paused_manually".to_string(), serde_json::Value::Bool(next_paused));
    }

    let post_payload = serde_json::to_string(&guardrails)
        .map_err(|e| format!("Failed to encode guardrails update: {e}"))?;
    let updated_body = send_loopback_http(
        &host,
        port,
        "POST",
        "/api/v1/ui/settings/guardrails",
        &token,
        Some(&post_payload),
    )?;
    let updated_json: serde_json::Value =
        serde_json::from_str(&updated_body).unwrap_or_else(|_| serde_json::json!({}));
    Ok(updated_json
        .get("guardrails")
        .and_then(|g| g.get("paused_manually"))
        .and_then(|v| v.as_bool())
        .unwrap_or(next_paused))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_generate_session_token_is_64_hex_and_unique() {
        let t1 = generate_session_token().expect("token1");
        let t2 = generate_session_token().expect("token2");
        assert_eq!(t1.len(), 64);
        assert_eq!(t2.len(), 64);
        assert!(t1.chars().all(|c| c.is_ascii_hexdigit()));
        assert_ne!(t1, t2);
    }

    #[test]
    fn test_parse_handshake_line_valid_and_invalid() {
        let valid = r#"{"ready": true, "host": "127.0.0.1", "port": 54321, "mode": "desktop", "openapi_url": "http://127.0.0.1:54321/openapi.json", "ws_url": "ws://127.0.0.1:54321/api/v1/ui/events"}"#;
        let parsed = parse_handshake_line(valid).expect("valid handshake must parse");
        assert!(parsed.ready);
        assert_eq!(parsed.host, "127.0.0.1");
        assert_eq!(parsed.port, 54321);
        assert_eq!(parsed.ws_url, "ws://127.0.0.1:54321/api/v1/ui/events");

        let not_ready = r#"{"ready": false, "host": "127.0.0.1", "port": 54321, "mode": "desktop", "openapi_url": "http://127.0.0.1:54321/openapi.json", "ws_url": "ws://127.0.0.1:54321/api/v1/ui/events"}"#;
        assert!(parse_handshake_line(not_ready).is_err());
        assert!(parse_handshake_line("not json at all").is_err());
        assert!(parse_handshake_line("").is_err());
    }

    #[test]
    fn test_build_shutdown_http_request_contains_bearer_auth() {
        let req = build_shutdown_http_request("127.0.0.1", 54321, "abc123token");
        assert!(req.starts_with("POST /api/v1/ui/shutdown HTTP/1.1\r\n"));
        assert!(req.contains("Host: 127.0.0.1:54321\r\n"));
        assert!(req.contains("Authorization: Bearer abc123token\r\n"));
    }
}
