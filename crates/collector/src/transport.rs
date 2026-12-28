//! 传输（设计 §10/§7.1）：唯一 HTTP application/x-protobuf + HMAC；seq 本地持久化；
//! 严格单在途（循环天然顺序）；失败退避 + jitter。

use anyhow::{anyhow, bail, Context, Result};
use glow_protocol::hmac;
use glow_protocol::pb::ReportRequest;
use prost::Message;
use std::path::{Path, PathBuf};
use std::time::Duration;

const HDR_CONTENT_TYPE: &str = "content-type";
const PROTOBUF_CT: &str = "application/x-protobuf";

/// 上报结果分类：401 终止重试；Deferred 可重试；Sent 已确认。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SendOutcome {
    Sent,
    Deferred,
    Unauthorized,
}

pub struct Transport {
    client: reqwest::Client,
    addr: String,
    host_id: String,
    key_id: String,
    secret_hex: String,
    state_path: PathBuf,
    /// 下一次上报携带 seq_reset=true（缺口后显式重同步）
    reset_next: bool,
}

/// 序号持久化文件：{ "seq": N }
#[derive(Debug, Default, serde::Serialize, serde::Deserialize)]
struct SeqState {
    seq: u64,
}

impl Transport {
    pub fn new(
        addr: &str,
        host_id: &str,
        key_id: &str,
        secret_hex: &str,
        state_path: &Path,
        debug: bool,
    ) -> Result<Transport> {
        let client = reqwest::Client::builder()
            .pool_max_idle_per_host(1)
            .connect_timeout(Duration::from_secs(5))
            .timeout(Duration::from_secs(10))
            .user_agent(format!("glow-collector/{}", env!("CARGO_PKG_VERSION")))
            .build()?;
        if debug {
            tracing::debug!(addr, host_id, key_id, "transport ready");
        }
        Ok(Transport {
            client,
            addr: addr.to_string(),
            host_id: host_id.to_string(),
            key_id: key_id.to_string(),
            secret_hex: secret_hex.to_string(),
            state_path: state_path.to_path_buf(),
            reset_next: false,
        })
    }

    pub fn load_seq(&self) -> u64 {
        std::fs::read_to_string(&self.state_path)
            .ok()
            .and_then(|s| serde_json::from_str::<SeqState>(&s).ok())
            .map(|s| s.seq)
            .unwrap_or(0)
    }

    fn save_seq(&self, seq: u64) {
        if let Some(parent) = self.state_path.parent() {
            let _ = std::fs::create_dir_all(parent);
        }
        let _ = std::fs::write(
            &self.state_path,
            serde_json::to_string(&SeqState { seq }).unwrap_or_default(),
        );
    }

    /// 注册（一次性注册码）→ 返回 (host_id, key_id, secret)；成功后可写回 client.toml。
    pub async fn register(
        client: &reqwest::Client,
        register_addr: &str,
        code: &str,
        name: Option<&str>,
    ) -> Result<(String, String, String)> {
        let body = serde_json::json!({ "code": code, "name": name });
        let resp = client
            .post(register_addr)
            .json(&body)
            .send()
            .await
            .context("register request failed")?;
        let status = resp.status();
        let text = resp.text().await.unwrap_or_default();
        if !status.is_success() {
            bail!("register failed: {status} {text}");
        }
        let v: serde_json::Value = serde_json::from_str(&text)?;
        if v["host_id"].is_null() {
            bail!("register response missing host_id: {text}");
        }
        Ok((
            v["host_id"].as_str().unwrap_or_default().to_string(),
            v["key_id"].as_str().unwrap_or_default().to_string(),
            v["secret"].as_str().unwrap_or_default().to_string(),
        ))
    }

    /// 上报一个样本。
    /// - 204 → Sent（本地 seq 按响应头 `X-Seq-Last` 同步；状态丢失时 O(1) 追平）
    /// - 400 缺口 → 下一次重试携带 `seq_reset=true`（带签名）请求服务端显式重同步
    /// - 401 → Unauthorized（调用方停止无效重试）
    /// - 429/网络/5xx → Deferred（由调用方非阻塞退避）
    pub async fn send(&mut self, mut req: ReportRequest, rng: &mut u64) -> Result<SendOutcome> {
        let seq = self.load_seq().saturating_add(1);
        req.seq = seq;
        req.ts = crate::probe::now_secs();
        req.seq_reset = self.reset_next || seq == 1;

        let body = req.encode_to_vec();
        let canonical = hmac::canonical_for_body(&self.host_id, &self.key_id, req.ts as i64, seq, &body);
        let secret = hmac::hex_to_bytes(&self.secret_hex).ok_or_else(|| anyhow!("secret must be hex"))?;
        let sig = hmac::sign_hex(&secret, &canonical);

        let resp = self
            .client
            .post(&self.addr)
            .header(HDR_CONTENT_TYPE, PROTOBUF_CT)
            .header(hmac::HDR_HOST_ID, &self.host_id)
            .header(hmac::HDR_KEY_ID, &self.key_id)
            .header(hmac::HDR_TIMESTAMP, req.ts.to_string())
            .header(hmac::HDR_SEQ, seq.to_string())
            .header(hmac::HDR_SIGNATURE, sig)
            .body(body)
            .send()
            .await;

        match resp {
            Ok(r) if r.status().as_u16() == 204 => {
                self.reset_next = false;
                let mut next_seq = seq;
                if let Some(server_last) = r
                    .headers()
                    .get("x-seq-last")
                    .and_then(|v| v.to_str().ok())
                    .and_then(|v| v.parse::<u64>().ok())
                {
                    if server_last > next_seq {
                        tracing::warn!(
                            local_seq = seq,
                            server_seq_last = server_last,
                            "syncing local seq from X-Seq-Last"
                        );
                        next_seq = server_last;
                    }
                }
                self.save_seq(next_seq);
                Ok(SendOutcome::Sent)
            }
            Ok(r) if r.status().as_u16() == 400 => {
                let text = r.text().await.unwrap_or_default();
                if text.contains("sequence gap") {
                    self.reset_next = true;
                    tracing::warn!(
                        status = 400,
                        seq,
                        "sequence gap; next attempt requests signed seq resync"
                    );
                } else {
                    tracing::warn!(status = 400, seq, "bad request; will retry same seq");
                }
                Ok(SendOutcome::Deferred)
            }
            Ok(r) if r.status().as_u16() == 401 => {
                let _ = r.text().await;
                Ok(SendOutcome::Unauthorized)
            }
            Ok(r) if r.status().as_u16() == 429 => {
                let retry = r
                    .headers()
                    .get("retry-after")
                    .and_then(|v| v.to_str().ok())
                    .and_then(|v| v.parse::<u64>().ok())
                    .unwrap_or(1);
                tracing::warn!(status = 429, "queue full, backing off {retry}s");
                Ok(SendOutcome::Deferred)
            }
            Ok(r) => {
                tracing::warn!(status = %r.status(), "unexpected response; will retry");
                Ok(SendOutcome::Deferred)
            }
            Err(e) => {
                // 不在此处阻塞 sleep（async 上下文）：由调用方按 Deferred 做非阻塞退避
                *rng = rng.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
                let jitter_ms = 500 + (*rng % 1500);
                tracing::warn!(error = %e, jitter_ms, "send failed; jitter backoff");
                Ok(SendOutcome::Deferred)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn seq_persistence_roundtrip() {
        let dir = std::env::temp_dir().join(format!("glow-col-{}", uuid_unused()));
        std::fs::create_dir_all(&dir).unwrap();
        let sp = dir.join("client.state");
        {
            let t = Transport::new("http://x/report", "h", "k", "ab", &sp, false).unwrap();
            assert_eq!(t.load_seq(), 0);
            t.save_seq(7);
        }
        {
            let t = Transport::new("http://x/report", "h", "k", "ab", &sp, false).unwrap();
            assert_eq!(t.load_seq(), 7);
        }
    }

    #[test]
    fn client_signature_matches_server_verify() {
        // 客户端签名与协议层校验互通（HMAC 规范化串一致）
        let body = b"hello glow";
        let canonical = hmac::canonical_for_body("h1", "k-01", 1_700_000_000, 42, body);
        let secret = hmac::hex_to_bytes("7375706572736563726574").unwrap(); // "supersecret"
        let sig = hmac::sign_hex(&secret, &canonical);
        assert!(hmac::verify(&secret, &canonical, &sig));
        assert!(!hmac::verify(b"bad", &canonical, &sig));
    }

    fn uuid_unused() -> String {
        use std::time::{SystemTime, UNIX_EPOCH};
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos()
            .to_string()
    }
}
