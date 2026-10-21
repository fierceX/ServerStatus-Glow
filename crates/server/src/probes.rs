//! 外部主动探测（设计 §7.6，M4）：TCP / HTTP(S) / DNS / SSL(TLS 握手) 独立调度。
//!
//! - 每个探测按自身 `interval_secs` 到期执行（进程内 last-run 表）；
//! - 结果写 `probe_results`（`(probe_id, ts)` 幂等）并可在 `/api/v1/probes` 查看；
//! - SSL 探测完成 TLS 握手并验证证书链；**证书剩余天数解析未启用**（需额外 ASN.1 依赖，
//!   离线依赖不可得），detail 中明确标注，后续里程碑可补。

use glow_server_core::storage::{Ack, SqliteStore, WriteQueue};
use glow_server_core::{Result, ServiceError};
use std::collections::HashMap;
use std::net::ToSocketAddrs;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

#[derive(Debug, Clone)]
pub struct ProbeSpec {
    pub id: String,
    pub kind: String,
    pub target: String,
    pub interval_secs: i64,
    pub timeout_ms: i64,
}

pub struct ProbeRunner {
    store: Arc<SqliteStore>,
    queue: WriteQueue,
    last_run: Arc<Mutex<HashMap<String, Instant>>>,
}

impl ProbeRunner {
    pub fn new(store: Arc<SqliteStore>, queue: WriteQueue) -> ProbeRunner {
        ProbeRunner {
            store,
            queue,
            last_run: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    pub async fn tick(&self) -> Result<usize> {
        let store = self.store.clone();
        let specs = tokio::task::spawn_blocking(move || {
            let conn = store.read()?;
            let mut stmt =
                conn.prepare("SELECT id, kind, target, interval_secs, timeout_ms FROM probes WHERE enabled=1")?;
            let rows = stmt
                .query_map([], |r| {
                    Ok(ProbeSpec {
                        id: r.get(0)?,
                        kind: r.get(1)?,
                        target: r.get(2)?,
                        interval_secs: r.get(3)?,
                        timeout_ms: r.get(4)?,
                    })
                })?
                .collect::<std::result::Result<Vec<_>, _>>()?;
            Ok::<_, ServiceError>(rows)
        })
        .await
        .map_err(|e| ServiceError::internal(format!("probe read panic: {e}")))??;

        let mut ran = 0;
        for spec in specs {
            if !self.due(&spec) {
                continue;
            }
            let outcome = execute(&spec).await;
            let now = glow_server_core::time::now_seconds();
            let id = spec.id.clone();
            let queue = self.queue.clone();
            queue
                .submit_low_ack(move |conn| {
                    let tx = conn.transaction()?;
                    tx.execute(
                        "INSERT INTO probe_results(probe_id, ts, ok, latency_ms, status_code, detail_json)
                         VALUES(?1,?2,?3,?4,?5,?6)
                         ON CONFLICT(probe_id, ts) DO UPDATE SET
                            ok=excluded.ok, latency_ms=excluded.latency_ms,
                            status_code=excluded.status_code, detail_json=excluded.detail_json",
                        rusqlite::params![
                            id,
                            now,
                            outcome.ok as i64,
                            outcome.latency_ms,
                            outcome.status_code,
                            outcome.detail.to_string()
                        ],
                    )?;
                    tx.commit()?;
                    Ok(Ack::Ok)
                })
                .await?;
            ran += 1;
        }
        Ok(ran)
    }

    fn due(&self, spec: &ProbeSpec) -> bool {
        let mut last = self.last_run.lock().expect("probe map poisoned");
        let interval = Duration::from_secs(spec.interval_secs.clamp(5, 86_400) as u64);
        match last.get(&spec.id) {
            Some(t) if t.elapsed() < interval => false,
            _ => {
                last.insert(spec.id.clone(), Instant::now());
                true
            }
        }
    }
}

#[derive(Debug, Default, Clone)]
struct Outcome {
    ok: bool,
    latency_ms: Option<f64>,
    status_code: Option<i64>,
    detail: serde_json::Value,
}

async fn execute(spec: &ProbeSpec) -> Outcome {
    let timeout = Duration::from_millis(spec.timeout_ms.clamp(100, 60_000) as u64);
    match spec.kind.as_str() {
        "tcp" => tcp_probe(&spec.target, timeout).await,
        "http" | "https" => http_probe(&spec.target, timeout).await,
        "dns" => dns_probe(&spec.target).await,
        "ssl" => ssl_probe(&spec.target, timeout).await,
        other => Outcome {
            ok: false,
            detail: serde_json::json!({"error": format!("unsupported kind {other}")}),
            ..Default::default()
        },
    }
}

fn split_target(target: &str, default_port: u16) -> (String, u16) {
    // [::1]:443 形式
    if let Some(rest) = target.strip_prefix('[') {
        if let Some((host, port)) = rest.split_once("]:") {
            if let Ok(port) = port.parse::<u16>() {
                return (host.to_string(), port);
            }
        }
    }
    // 仅当恰好一个冒号时按 host:port 解析（裸 IPv6 无端口）
    if target.matches(':').count() == 1 {
        if let Some((host, port)) = target.rsplit_once(':') {
            if let Ok(port) = port.parse::<u16>() {
                return (host.to_string(), port);
            }
        }
    }
    (target.to_string(), default_port)
}

async fn resolve(host: &str, port: u16) -> std::result::Result<Vec<std::net::SocketAddr>, String> {
    let host = host.to_string();
    tokio::task::spawn_blocking(move || {
        (host.as_str(), port)
            .to_socket_addrs()
            .map(|it| it.collect::<Vec<_>>())
            .map_err(|e| e.to_string())
    })
    .await
    .map_err(|e| e.to_string())?
}

async fn tcp_probe(target: &str, timeout: Duration) -> Outcome {
    let (host, port) = split_target(target, 80);
    let started = Instant::now();
    let addrs = match resolve(&host, port).await {
        Ok(v) if !v.is_empty() => v,
        Ok(_) => {
            return Outcome {
                ok: false,
                detail: serde_json::json!({"error": "no addresses"}),
                ..Default::default()
            }
        }
        Err(e) => {
            return Outcome {
                ok: false,
                detail: serde_json::json!({"error": e}),
                ..Default::default()
            }
        }
    };
    for addr in addrs {
        match tokio::time::timeout(timeout, tokio::net::TcpStream::connect(addr)).await {
            Ok(Ok(_)) => {
                return Outcome {
                    ok: true,
                    latency_ms: Some(started.elapsed().as_secs_f64() * 1000.0),
                    detail: serde_json::json!({"addr": addr.to_string()}),
                    ..Default::default()
                }
            }
            Ok(Err(e)) => {
                return Outcome {
                    ok: false,
                    latency_ms: Some(started.elapsed().as_secs_f64() * 1000.0),
                    detail: serde_json::json!({"error": e.to_string()}),
                    ..Default::default()
                }
            }
            Err(_) => continue,
        }
    }
    Outcome {
        ok: false,
        detail: serde_json::json!({"error": "timeout"}),
        ..Default::default()
    }
}

async fn http_probe(target: &str, timeout: Duration) -> Outcome {
    let client = match reqwest::Client::builder().timeout(timeout).build() {
        Ok(c) => c,
        Err(e) => {
            return Outcome {
                ok: false,
                detail: serde_json::json!({"error": e.to_string()}),
                ..Default::default()
            }
        }
    };
    let started = Instant::now();
    match client.get(target).send().await {
        Ok(resp) => {
            let status = resp.status();
            let latency = started.elapsed().as_secs_f64() * 1000.0;
            let len = resp.content_length();
            Outcome {
                ok: status.is_success(),
                latency_ms: Some(latency),
                status_code: Some(status.as_u16() as i64),
                detail: serde_json::json!({"content_length": len}),
            }
        }
        Err(e) => Outcome {
            ok: false,
            latency_ms: Some(started.elapsed().as_secs_f64() * 1000.0),
            detail: serde_json::json!({"error": e.to_string()}),
            ..Default::default()
        },
    }
}

async fn dns_probe(target: &str) -> Outcome {
    let (host, _) = split_target(target, 0);
    let started = Instant::now();
    match resolve(&host, 80).await {
        Ok(v) => Outcome {
            ok: !v.is_empty(),
            latency_ms: Some(started.elapsed().as_secs_f64() * 1000.0),
            detail: serde_json::json!({"addrs": v.len(), "first": v.first().map(|a| a.to_string())}),
            ..Default::default()
        },
        Err(e) => Outcome {
            ok: false,
            latency_ms: Some(started.elapsed().as_secs_f64() * 1000.0),
            detail: serde_json::json!({"error": e}),
            ..Default::default()
        },
    }
}

async fn ssl_probe(target: &str, timeout: Duration) -> Outcome {
    use rustls::pki_types::ServerName;
    use tokio_rustls::TlsConnector;

    let (host, port) = split_target(target, 443);
    let _ = rustls::crypto::ring::default_provider().install_default();
    let mut roots = rustls::RootCertStore::empty();
    roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
    let cfg = rustls::ClientConfig::builder()
        .with_root_certificates(roots)
        .with_no_client_auth();
    let connector = TlsConnector::from(Arc::new(cfg));
    let server_name = match ServerName::try_from(host.clone()) {
        Ok(n) => n,
        Err(e) => {
            return Outcome {
                ok: false,
                detail: serde_json::json!({"error": format!("bad server name: {e}")}),
                ..Default::default()
            }
        }
    };
    let addrs = match resolve(&host, port).await {
        Ok(v) if !v.is_empty() => v,
        Ok(_) => {
            return Outcome {
                ok: false,
                detail: serde_json::json!({"error": "no addresses"}),
                ..Default::default()
            }
        }
        Err(e) => {
            return Outcome {
                ok: false,
                detail: serde_json::json!({"error": e}),
                ..Default::default()
            }
        }
    };
    let started = Instant::now();
    let stream = match tokio::time::timeout(timeout, tokio::net::TcpStream::connect(addrs[0])).await {
        Ok(Ok(s)) => s,
        Ok(Err(e)) => {
            return Outcome {
                ok: false,
                detail: serde_json::json!({"error": e.to_string()}),
                ..Default::default()
            }
        }
        Err(_) => {
            return Outcome {
                ok: false,
                detail: serde_json::json!({"error": "tcp timeout"}),
                ..Default::default()
            }
        }
    };
    match tokio::time::timeout(timeout, connector.connect(server_name, stream)).await {
        Ok(Ok(_)) => Outcome {
            ok: true,
            latency_ms: Some(started.elapsed().as_secs_f64() * 1000.0),
            detail: serde_json::json!({
                "tls": "handshake ok",
                "certificate_expiry": "not parsed (x509 parser not enabled)"
            }),
            ..Default::default()
        },
        Ok(Err(e)) => Outcome {
            ok: false,
            latency_ms: Some(started.elapsed().as_secs_f64() * 1000.0),
            detail: serde_json::json!({"error": e.to_string()}),
            ..Default::default()
        },
        Err(_) => Outcome {
            ok: false,
            detail: serde_json::json!({"error": "tls timeout"}),
            ..Default::default()
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn split_target_handles_ports_and_defaults() {
        assert_eq!(split_target("example.com:8443", 80), ("example.com".to_string(), 8443));
        assert_eq!(split_target("example.com", 443), ("example.com".to_string(), 443));
        assert_eq!(split_target("::1", 80), ("::1".to_string(), 80));
        assert_eq!(split_target("[::1]:443", 80), ("::1".to_string(), 443));
    }

    #[tokio::test]
    async fn tcp_probe_local_closed_port_fails_fast() {
        let out = tcp_probe("127.0.0.1:1", Duration::from_millis(300)).await;
        assert!(!out.ok);
    }

    #[tokio::test]
    async fn dns_probe_localhost_ok() {
        let out = dns_probe("localhost").await;
        assert!(out.ok, "{:?}", out.detail);
    }
}
