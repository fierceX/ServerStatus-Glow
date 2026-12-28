//! 通知渠道适配器（M3 outbox 消费端）：`log` 与通用 `webhook`。
//! webhook 约定：POST JSON `{ idempotency, channel, event, payload }`；
//! 配置 secret 时附加 `X-Glow-Signature: sha256=<hex(HMAC-SHA256(secret, body))>`。

use glow_server_core::alert::outbox::{ChannelRegistry, Notifier, NotifierFuture, NotifyEvent};
use glow_server_core::config::ChannelConfig;
use glow_server_core::{Result, ServiceError};
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

/// 仅写日志（开发/测试渠道，也适合无外部依赖的本地留痕）。
pub struct LogNotifier;

impl Notifier for LogNotifier {
    fn send<'a>(&'a self, event: &'a NotifyEvent) -> NotifierFuture<'a> {
        Box::pin(async move {
            tracing::info!(
                channel = %event.channel,
                event = %event.event,
                idempotency = %event.idempotency,
                payload = %event.payload,
                "notification"
            );
            Ok(())
        })
    }
}

/// 通用 webhook 通知。
pub struct WebhookNotifier {
    client: reqwest::Client,
    url: String,
    secret: Option<Vec<u8>>,
}

impl WebhookNotifier {
    pub fn new(url: &str, secret: &str, timeout_ms: u64) -> Result<WebhookNotifier> {
        let client = reqwest::Client::builder()
            .timeout(Duration::from_millis(timeout_ms.clamp(100, 60_000)))
            .build()
            .map_err(|e| ServiceError::invalid(format!("webhook client: {e}")))?;
        let secret = if secret.is_empty() {
            None
        } else {
            Some(secret.as_bytes().to_vec())
        };
        Ok(WebhookNotifier {
            client,
            url: url.to_string(),
            secret,
        })
    }
}

impl Notifier for WebhookNotifier {
    fn send<'a>(&'a self, event: &'a NotifyEvent) -> NotifierFuture<'a> {
        Box::pin(async move {
            let body = serde_json::json!({
                "idempotency": event.idempotency,
                "channel": event.channel,
                "event": event.event,
                "payload": event.payload,
            })
            .to_string();
            let mut req = self
                .client
                .post(&self.url)
                .header("content-type", "application/json")
                .body(body.clone());
            if let Some(secret) = &self.secret {
                req = req.header("x-glow-signature", webhook_signature(secret, &body));
            }
            let resp = req
                .send()
                .await
                .map_err(|e| ServiceError::internal(format!("webhook send: {e}")))?;
            if !resp.status().is_success() {
                return Err(ServiceError::internal(format!("webhook status {}", resp.status())));
            }
            Ok(())
        })
    }
}

/// 接收端/测试复用的签名格式：`sha256=<hex>`。
pub fn webhook_signature(secret: &[u8], body: &str) -> String {
    format!("sha256={}", glow_protocol::hmac::sign_hex(secret, body))
}

/// 从配置构建渠道注册表；未知类型/缺失 url 直接报错（与 TypedConfig 校验一致）。
pub fn build_registry(channels: &BTreeMap<String, ChannelConfig>) -> Result<ChannelRegistry> {
    let mut registry = ChannelRegistry::new();
    for (name, ch) in channels {
        match ch.kind.as_str() {
            "log" => {
                registry = registry.with(name, Arc::new(LogNotifier));
            }
            "webhook" => {
                if ch.url.trim().is_empty() {
                    return Err(ServiceError::invalid(format!(
                        "alerts.channels.{name}: webhook url is required"
                    )));
                }
                let n = WebhookNotifier::new(&ch.url, &ch.secret, ch.timeout_ms)?;
                registry = registry.with(name, Arc::new(n));
            }
            other => {
                return Err(ServiceError::invalid(format!(
                    "alerts.channels.{name}: unsupported type {other} (webhook|log)"
                )));
            }
        }
    }
    Ok(registry)
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::extract::State;
    use axum::http::{HeaderMap, StatusCode};
    use axum::routing::post;
    use axum::Router;
    use std::sync::{Arc, Mutex};

    type Captured = Arc<Mutex<Option<(String, Option<String>)>>>;

    async fn start_server() -> (String, Captured, tokio::task::JoinHandle<()>) {
        let captured: Captured = Arc::new(Mutex::new(None));
        let state = captured.clone();
        let app = Router::new()
            .route(
                "/hook",
                post(
                    |State(cap): State<Captured>, headers: HeaderMap, body: String| async move {
                        let sig = headers
                            .get("x-glow-signature")
                            .and_then(|v| v.to_str().ok())
                            .map(|s| s.to_string());
                        *cap.lock().unwrap() = Some((body, sig));
                        StatusCode::NO_CONTENT
                    },
                ),
            )
            .route("/fail", post(|| async { StatusCode::INTERNAL_SERVER_ERROR }))
            .with_state(state);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let handle = tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        (format!("http://{addr}"), captured, handle)
    }

    fn event() -> NotifyEvent {
        NotifyEvent {
            idempotency: "alert:1:1:1700000000".into(),
            channel: "hook".into(),
            event: "AlertTriggered".into(),
            payload: serde_json::json!({"host":"h1","value":95.0}),
        }
    }

    #[tokio::test]
    async fn webhook_posts_json_with_hmac_signature() {
        let (base, captured, handle) = start_server().await;
        let notifier = WebhookNotifier::new(&format!("{base}/hook"), "s3cret", 2000).unwrap();
        notifier.send(&event()).await.unwrap();

        let (body, sig) = captured.lock().unwrap().clone().expect("webhook not received");
        let v: serde_json::Value = serde_json::from_str(&body).unwrap();
        assert_eq!(v["event"], "AlertTriggered");
        assert_eq!(v["idempotency"], "alert:1:1:1700000000");
        assert_eq!(v["payload"]["host"], "h1");
        assert_eq!(sig.as_deref(), Some(webhook_signature(b"s3cret", &body).as_str()));
        handle.abort();
    }

    #[tokio::test]
    async fn webhook_non_2xx_is_error() {
        let (base, _captured, handle) = start_server().await;
        let notifier = WebhookNotifier::new(&format!("{base}/fail"), "", 2000).unwrap();
        let err = notifier.send(&event()).await.unwrap_err();
        assert!(err.to_string().contains("500"), "{err}");
        handle.abort();
    }

    #[test]
    fn registry_builds_log_and_rejects_unknown() {
        let mut map = BTreeMap::new();
        map.insert(
            "log".to_string(),
            ChannelConfig {
                kind: "log".into(),
                url: String::new(),
                secret: String::new(),
                timeout_ms: 5000,
            },
        );
        let reg = build_registry(&map).unwrap();
        assert!(reg.get("log").is_some());

        let mut bad = BTreeMap::new();
        bad.insert(
            "x".to_string(),
            ChannelConfig {
                kind: "unknown".into(),
                url: String::new(),
                secret: String::new(),
                timeout_ms: 5000,
            },
        );
        assert!(build_registry(&bad).is_err());
    }
}
