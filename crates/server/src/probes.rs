//! 外部主动探测（设计 §7.6，M4）：TCP / HTTP(S) / DNS / SSL(TLS 握手) 独立调度。
//!
//! - 每个探测按自身 `interval_secs` 到期执行（进程内 last-run 表）；
//! - 结果写 `probe_results`（`(probe_id, ts)` 幂等）并可在 `/api/v1/probes` 查看；
//! - 复用全局 `reqwest::Client`；并发上限 8；HTTP 响应体最多读取 4KiB；
//! - 安全提示：探测目标由 admin 配置（非公开输入）；若管理面暴露给不可信用户，
//!   应通过容器/主机网络出口策略限制可探测网段（SSRF 防护）。

use std::collections::HashMap;
use std::net::ToSocketAddrs;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use futures_util::StreamExt;
use glow_server_core::storage::{Ack, SqliteStore, WriteQueue};
use glow_server_core::{Result, ServiceError};

/// 单轮 probe tick 的最大并发探测数。
const MAX_PROBE_CONCURRENCY: usize = 8;
/// HTTP 探测最多读取的响应体字节数（限制资源消耗）。
const MAX_HTTP_BODY_BYTES: usize = 4096;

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
    /// 全局复用 HTTP 客户端（连接池复用；每请求单独设 timeout）
    client: reqwest::Client,
}

impl ProbeRunner {
    pub fn new(store: Arc<SqliteStore>, queue: WriteQueue) -> ProbeRunner {
        let client = reqwest::Client::builder()
            .connect_timeout(Duration::from_secs(5))
            .redirect(reqwest::redirect::Policy::limited(3))
            .user_agent(format!("glow-probe/{}", env!("CARGO_PKG_VERSION")))
            .build()
            .unwrap_or_else(|_| reqwest::Client::new());
        ProbeRunner {
            store,
            queue,
            last_run: Arc::new(Mutex::new(HashMap::new())),
            client,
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

        let mut due_specs = Vec::new();
        for spec in specs {
            if self.due(&spec) {
                due_specs.push(spec);
            }
        }
        let client = self.client.clone();
        let outcomes: Vec<(ProbeSpec, Outcome)> = futures_util::stream::iter(due_specs)
            .map(|spec| {
                let client = client.clone();
                async move {
                    let outcome = execute(&client, &spec).await;
                    (spec, outcome)
                }
            })
            .buffer_unordered(MAX_PROBE_CONCURRENCY)
            .collect()
            .await;

        let mut ran = 0;
        for (spec, outcome) in outcomes {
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

async fn execute(client: &reqwest::Client, spec: &ProbeSpec) -> Outcome {
    let timeout = Duration::from_millis(spec.timeout_ms.clamp(100, 60_000) as u64);
    match spec.kind.as_str() {
        "tcp" => tcp_probe(&spec.target, timeout).await,
        "http" | "https" => http_probe(client, &spec.target, timeout).await,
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

async fn http_probe(client: &reqwest::Client, target: &str, timeout: Duration) -> Outcome {
    let started = Instant::now();
    let deadline = tokio::time::Instant::now() + timeout;
    match client.get(target).timeout(timeout).send().await {
        Ok(mut resp) => {
            let status = resp.status();
            let latency = started.elapsed().as_secs_f64() * 1000.0;
            let len = resp.content_length();
            // 限制读取字节数，避免大响应体/慢流占用内存与连接
            let mut body_bytes = 0usize;
            while body_bytes < MAX_HTTP_BODY_BYTES {
                match tokio::time::timeout_at(deadline, resp.chunk()).await {
                    Ok(Ok(Some(chunk))) => {
                        body_bytes += chunk.len();
                        if body_bytes >= MAX_HTTP_BODY_BYTES {
                            body_bytes = MAX_HTTP_BODY_BYTES;
                            break;
                        }
                    }
                    Ok(Ok(None)) => break,
                    _ => break,
                }
            }
            Outcome {
                ok: status.is_success(),
                latency_ms: Some(latency),
                status_code: Some(status.as_u16() as i64),
                detail: serde_json::json!({
                    "content_length": len,
                    "body_bytes_read": body_bytes,
                }),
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
        Ok(Ok(tls)) => {
            let now = glow_server_core::time::now_seconds();
            let not_after = tls
                .get_ref()
                .1
                .peer_certificates()
                .and_then(|certs| certs.first())
                .and_then(|cert| parse_cert_not_after(cert.as_ref()));
            let mut detail = serde_json::json!({"tls": "handshake ok"});
            match not_after {
                Some(ts) => {
                    let days_left = ((ts - now) as f64 / 86400.0).floor();
                    detail["cert_not_after"] = serde_json::json!(ts);
                    detail["cert_days_left"] = serde_json::json!(days_left);
                }
                None => detail["certificate_expiry"] = serde_json::json!("not parsed"),
            }
            Outcome {
                ok: true,
                latency_ms: Some(started.elapsed().as_secs_f64() * 1000.0),
                detail,
                ..Default::default()
            }
        }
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

/// 读取一个 DER TLV：返回 (tag, value, 剩余切片)。
fn der_tlv(input: &[u8]) -> Option<(u8, &[u8], &[u8])> {
    let (&tag, rest) = input.split_first()?;
    let (&first_len, rest) = rest.split_first()?;
    let (len, rest) = if first_len & 0x80 == 0 {
        (first_len as usize, rest)
    } else {
        let n = (first_len & 0x7f) as usize;
        if n == 0 || n > 4 || rest.len() < n {
            return None;
        }
        let mut len = 0usize;
        for &b in &rest[..n] {
            len = (len << 8) | b as usize;
        }
        (len, &rest[n..])
    };
    if rest.len() < len {
        return None;
    }
    Some((tag, &rest[..len], &rest[len..]))
}

/// 从 X.509 证书 DER 中解析 notAfter（UTC 秒）。仅实现有效期所需的最小 DER 路径：
/// Certificate → TBSCertificate → (version?) serialNumber signature issuer validity → notAfter。
pub(crate) fn parse_cert_not_after(der: &[u8]) -> Option<i64> {
    let (tag, cert_body, _) = der_tlv(der)?;
    if tag != 0x30 {
        return None;
    }
    let (tag, tbs, _) = der_tlv(cert_body)?;
    if tag != 0x30 {
        return None;
    }
    let mut cur = tbs;
    let (tag, _, rest) = der_tlv(cur)?;
    if tag == 0xA0 {
        cur = rest;
    }
    // serialNumber / signature / issuer
    for _ in 0..3 {
        let (_, _, rest) = der_tlv(cur)?;
        cur = rest;
    }
    let (tag, validity, _) = der_tlv(cur)?;
    if tag != 0x30 {
        return None;
    }
    // Validity ::= SEQUENCE { notBefore Time, notAfter Time }
    let (_, _, rest) = der_tlv(validity)?;
    let (tag, time_bytes, _) = der_tlv(rest)?;
    parse_x509_time(tag, time_bytes)
}

fn parse_x509_time(tag: u8, bytes: &[u8]) -> Option<i64> {
    let s = std::str::from_utf8(bytes).ok()?;
    let (year, rest) = match tag {
        0x17 => {
            // UTCTime: YYMMDDHHMMSSZ
            if s.len() < 13 {
                return None;
            }
            let yy: i64 = s.get(0..2)?.parse().ok()?;
            (if yy >= 50 { 1900 + yy } else { 2000 + yy }, &s[2..])
        }
        0x18 => {
            // GeneralizedTime: YYYYMMDDHHMMSSZ
            if s.len() < 15 {
                return None;
            }
            let yyyy: i64 = s.get(0..4)?.parse().ok()?;
            (yyyy, &s[4..])
        }
        _ => return None,
    };
    let rest = rest.strip_suffix('Z')?;
    if rest.len() < 10 {
        return None;
    }
    let month: i64 = rest.get(0..2)?.parse().ok()?;
    let day: i64 = rest.get(2..4)?.parse().ok()?;
    let hour: i64 = rest.get(4..6)?.parse().ok()?;
    let min: i64 = rest.get(6..8)?.parse().ok()?;
    let sec: i64 = rest.get(8..10)?.parse().ok()?;
    if !(1..=12).contains(&month) || !(1..=31).contains(&day) || hour > 23 || min > 59 || sec > 60 {
        return None;
    }
    Some(days_from_civil(year, month, day) * 86400 + hour * 3600 + min * 60 + sec)
}

/// Howard Hinnant days_from_civil（1970-01-01 为 0）。
fn days_from_civil(y: i64, m: i64, d: i64) -> i64 {
    let y = y - if m <= 2 { 1 } else { 0 };
    let era = if y >= 0 { y } else { y - 399 } / 400;
    let yoe = y - era * 400;
    let doy = (153 * (m + if m > 2 { -3 } else { 9 }) + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146097 + doe - 719468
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

    fn tlv(tag: u8, value: &[u8]) -> Vec<u8> {
        let mut out = vec![tag];
        assert!(value.len() < 128, "test DER length must fit one byte");
        out.push(value.len() as u8);
        out.extend_from_slice(value);
        out
    }

    fn cert_with_validity(not_before: &[u8], not_after: &[u8], with_version: bool) -> Vec<u8> {
        let validity = tlv(0x30, &[tlv(0x17, not_before), tlv(0x17, not_after)].concat());
        let mut tbs_children = Vec::new();
        if with_version {
            tbs_children.extend(tlv(0xA0, &tlv(0x02, &[2])));
        }
        tbs_children.extend(tlv(0x02, &[1])); // serialNumber
        tbs_children.extend(tlv(0x30, &[])); // signature
        tbs_children.extend(tlv(0x30, &[])); // issuer
        tbs_children.extend(validity);
        let tbs = tlv(0x30, &tbs_children);
        tlv(0x30, &[tbs, tlv(0x30, &[]), tlv(0x03, &[0])].concat())
    }

    #[test]
    fn parses_cert_not_after_utc_and_generalized_time() {
        let cert = cert_with_validity(b"240101000000Z", b"250101000000Z", true);
        assert_eq!(parse_cert_not_after(&cert), Some(1_735_689_600));

        // 不带 [0] version + GeneralizedTime（2050 年）
        let mut validity = tlv(
            0x30,
            &[tlv(0x17, b"240101000000Z"), tlv(0x18, b"20500101000000Z")].concat(),
        );
        let cert_two = {
            let mut tbs_children = Vec::new();
            tbs_children.extend(tlv(0x02, &[7]));
            tbs_children.extend(tlv(0x30, &[]));
            tbs_children.extend(tlv(0x30, &[]));
            tbs_children.append(&mut validity);
            let tbs = tlv(0x30, &tbs_children);
            tlv(0x30, &[tbs, tlv(0x30, &[]), tlv(0x03, &[0])].concat())
        };
        assert_eq!(parse_cert_not_after(&cert_two), Some(2_524_608_000));
        assert_eq!(parse_cert_not_after(b"not der"), None);
    }
}
