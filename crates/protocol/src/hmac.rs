//! M0 定义的 HMAC 鉴权协议（docs/REFACTOR_DESIGN.md §7.1）。
//!
//! 规范签名串（UTF-8，固定字段顺序，禁止裸拼接/换行歧义）：
//!
//! ```text
//! POST\n/report\n{host_id}\n{key_id}\n{ts}\n{seq}\n{sha256(body)}
//! ```
//!
//! 其中 `ts` 为 UTC 秒（`X-Timestamp`），`seq` 为报文序号（`X-Seq`），
//! `sha256(body)` 为请求体字节的 SHA-256 小写十六进制。

use hmac::{Hmac, Mac};
use sha2::{Digest, Sha256};

pub const HDR_HOST_ID: &str = "x-host-id";
pub const HDR_KEY_ID: &str = "x-key-id";
pub const HDR_TIMESTAMP: &str = "x-timestamp";
pub const HDR_SEQ: &str = "x-seq";
pub const HDR_SIGNATURE: &str = "x-signature";

/// 允许的时间窗（秒）：`X-Timestamp` 与服务器当前时间的偏差上限。
pub const TS_WINDOW_SECS: i64 = 300;

/// SHA-256 小写十六进制。
pub fn sha256_hex(data: &[u8]) -> String {
    let mut h = Sha256::new();
    h.update(data);
    hex_encode(&h.finalize())
}

/// 规范化签名串。
pub fn canonical(host_id: &str, key_id: &str, ts: i64, seq: u64, body_sha256: &str) -> String {
    format!("POST\n/report\n{host_id}\n{key_id}\n{ts}\n{seq}\n{body_sha256}")
}

/// 直接由报文体生成规范化签名串。
pub fn canonical_for_body(host_id: &str, key_id: &str, ts: i64, seq: u64, body: &[u8]) -> String {
    canonical(host_id, key_id, ts, seq, &sha256_hex(body))
}

/// HMAC-SHA256 签名，返回原始字节。
pub fn sign(secret: &[u8], canonical: &str) -> Vec<u8> {
    let mut mac = Hmac::<Sha256>::new_from_slice(secret).expect("HMAC accepts any key length");
    mac.update(canonical.as_bytes());
    mac.finalize().into_bytes().to_vec()
}

/// HMAC-SHA256 签名，小写十六进制（放入 `X-Signature` 头）。
pub fn sign_hex(secret: &[u8], canonical: &str) -> String {
    hex_encode(&sign(secret, canonical))
}

/// 常量时间校验：`sig_hex` 是否为 `secret` 对 `canonical` 的正确 HMAC。
pub fn verify(secret: &[u8], canonical: &str, sig_hex: &str) -> bool {
    let expected = sign(secret, canonical);
    let provided = match hex_decode(sig_hex) {
        Some(v) => v,
        None => return false,
    };
    if expected.len() != provided.len() {
        return false;
    }
    use subtle::ConstantTimeEq;
    expected.ct_eq(&provided).into()
}

/// `ts`（UTC 秒）是否落在 `now` 的 ±`TS_WINDOW_SECS` 内。
pub fn ts_within_window(ts: i64, now: i64) -> bool {
    (now - ts).abs() <= TS_WINDOW_SECS
}

fn hex_encode(bytes: &[u8]) -> String {
    let mut s = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        s.push_str(&format!("{b:02x}"));
    }
    s
}

fn hex_decode(s: &str) -> Option<Vec<u8>> {
    if !s.len().is_multiple_of(2) {
        return None;
    }
    (0..s.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&s[i..i + 2], 16).ok())
        .collect()
}

/// 十六进制字符串 → 原始字节（注册返回的 secret 为 hex 编码）。
pub fn hex_to_bytes(s: &str) -> Option<Vec<u8>> {
    hex_decode(s)
}

#[cfg(test)]
mod tests {
    use super::*;

    // 已知向量（Python hmac 交叉验证）：
    // canonical = POST\n/report\nh1\nk-01\n1700000000\n42\nsha256("hello glow")
    #[test]
    fn known_vector_sign_and_verify() {
        let body = b"hello glow";
        let c = canonical_for_body("h1", "k-01", 1_700_000_000, 42, body);
        assert_eq!(
            c,
            "POST\n/report\nh1\nk-01\n1700000000\n42\nd9e2f66ae10511fd451360bd472986f3e2aa3af877ea87ce23c28bc14e6b18d2"
        );
        let sig = sign_hex(b"supersecret", &c);
        assert_eq!(sig, "0c8ae028fb33a2720714bde63b6c142b3862ebfe1c4df8d2a64f56248a457fdc");
        assert!(verify(b"supersecret", &c, &sig));
        assert!(!verify(b"wrong-secret", &c, &sig));
        assert!(!verify(b"supersecret", &c, "deadbeef"));
        assert!(!verify(b"supersecret", &c, "zz"));
    }

    #[test]
    fn known_vector_empty_body() {
        let c = canonical_for_body("host-x", "key-y", 1_750_000_000, 1, b"");
        assert_eq!(
            c,
            "POST\n/report\nhost-x\nkey-y\n1750000000\n1\ne3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
        );
        let sig = sign_hex(b"key", &c);
        assert_eq!(sig, "b12086a150e7d617181c4064bee05e062eaadfd390677e0e059066bac93e9d47");
        assert!(verify(b"key", &c, &sig));
    }

    #[test]
    fn sha256_hex_known() {
        assert_eq!(
            sha256_hex(b"hello glow"),
            "d9e2f66ae10511fd451360bd472986f3e2aa3af877ea87ce23c28bc14e6b18d2"
        );
        assert_eq!(
            sha256_hex(b""),
            "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
        );
    }

    #[test]
    fn timestamp_window() {
        let now = 1_700_000_000;
        assert!(ts_within_window(now, now));
        assert!(ts_within_window(now - 300, now));
        assert!(ts_within_window(now + 300, now));
        assert!(!ts_within_window(now - 301, now));
        assert!(!ts_within_window(now + 301, now));
    }

    #[test]
    fn canonical_ordering_is_stable() {
        // 字段顺序固定：host_id/key_id 位置交换必须改变签名串。
        let a = canonical("h1", "k1", 100, 1, "aa");
        let b = canonical("k1", "h1", 100, 1, "aa");
        assert_ne!(a, b);
    }
}
