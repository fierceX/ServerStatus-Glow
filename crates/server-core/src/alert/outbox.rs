//! 通知 outbox（设计 §7.1/§3.9）：
//! - 告警/恢复在同一写事务里写 `notification_outbox`（`(idempotency, channel)` 唯一）；
//! - 本模块负责**消费**：幂等键去重、指数退避、attempts 上限、最终状态、`notification_log`；
//! - 内置 `log` / `webhook`（可选 HMAC-SHA256 签名）渠道适配器由 server 启动时注入 registry；
//!   规则 `notify_channels=[]` 不产生行；未配置/未注册的渠道行会标记 failed 并记录原因，不会静默丢任务。

use crate::alert::engine::NowFn;
use crate::error::{Result, ServiceError};
use crate::storage::{Ack, SqliteStore, WriteQueue};
use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

#[derive(Debug, Clone)]
pub struct NotifyEvent {
    pub idempotency: String,
    pub channel: String,
    pub event: String,
    pub payload: serde_json::Value,
}

/// 异步通知发送 future（避免在 async 运行时里做阻塞 I/O）。
pub type NotifierFuture<'a> = Pin<Box<dyn Future<Output = Result<()>> + Send + 'a>>;

pub trait Notifier: Send + Sync {
    fn send<'a>(&'a self, event: &'a NotifyEvent) -> NotifierFuture<'a>;
}

/// 渠道注册表（空 = 所有渠道未配置）。
#[derive(Default)]
pub struct ChannelRegistry {
    channels: HashMap<String, Arc<dyn Notifier>>,
}

impl ChannelRegistry {
    pub fn new() -> ChannelRegistry {
        ChannelRegistry::default()
    }

    pub fn with(mut self, name: &str, notifier: Arc<dyn Notifier>) -> ChannelRegistry {
        self.channels.insert(name.to_string(), notifier);
        self
    }

    pub fn get(&self, name: &str) -> Option<Arc<dyn Notifier>> {
        self.channels.get(name).cloned()
    }
}

#[derive(Debug, Default, Clone, Copy)]
pub struct DeliveryReport {
    pub delivered: usize,
    pub failed: usize,
    pub retried: usize,
}

pub struct OutboxWorker {
    store: Arc<SqliteStore>,
    queue: WriteQueue,
    registry: Arc<ChannelRegistry>,
    now: NowFn,
    max_attempts: i64,
}

impl OutboxWorker {
    pub fn new(
        store: Arc<SqliteStore>,
        queue: WriteQueue,
        registry: Arc<ChannelRegistry>,
        now: NowFn,
        max_attempts: i64,
    ) -> OutboxWorker {
        OutboxWorker {
            store,
            queue,
            registry,
            now,
            max_attempts: max_attempts.max(1),
        }
    }

    pub async fn tick(&self, batch: usize) -> Result<DeliveryReport> {
        let now = (self.now)();
        let store = self.store.clone();
        let rows = tokio::task::spawn_blocking(move || {
            let conn = store.read()?;
            let mut stmt = conn.prepare(
                "SELECT id, idempotency, channel, event, payload_json, attempts
                 FROM notification_outbox
                 WHERE status='pending' AND next_attempt_at<=?1
                 ORDER BY id LIMIT ?2",
            )?;
            let rows = stmt
                .query_map(rusqlite::params![now, batch as i64], |r| {
                    Ok(PendingRow {
                        id: r.get(0)?,
                        idempotency: r.get(1)?,
                        channel: r.get(2)?,
                        event: r.get(3)?,
                        payload: r.get(4)?,
                        attempts: r.get(5)?,
                    })
                })?
                .collect::<std::result::Result<Vec<_>, _>>()?;
            Ok::<_, ServiceError>(rows)
        })
        .await
        .map_err(|e| ServiceError::internal(format!("outbox read panic: {e}")))??;

        let mut report = DeliveryReport::default();
        for row in rows {
            let payload: serde_json::Value = serde_json::from_str(&row.payload).unwrap_or(serde_json::Value::Null);
            let event = NotifyEvent {
                idempotency: row.idempotency.clone(),
                channel: row.channel.clone(),
                event: row.event.clone(),
                payload,
            };
            let outcome = match self.registry.get(&row.channel) {
                None => Err(format!("channel not configured: {}", row.channel)),
                Some(notifier) => notifier.send(&event).await.map_err(|e| e.to_string()),
            };
            let attempts = row.attempts + 1;
            let final_failure = outcome.is_err() && attempts >= self.max_attempts;
            match &outcome {
                Ok(()) => report.delivered += 1,
                Err(_) if final_failure => report.failed += 1,
                Err(_) => report.retried += 1,
            }
            let queue = self.queue.clone();
            let channel = row.channel.clone();
            let ev = row.event.clone();
            let error = outcome.err();
            let id = row.id;
            queue
                .submit_low_ack(move |conn| {
                    let tx = conn.transaction()?;
                    if let Some(err) = &error {
                        if final_failure {
                            tx.execute(
                                "UPDATE notification_outbox SET status='failed', attempts=?2,
                                    completed_at=?3 WHERE id=?1",
                                rusqlite::params![id, attempts, now],
                            )?;
                        } else {
                            let backoff = backoff_secs(attempts);
                            tx.execute(
                                "UPDATE notification_outbox SET attempts=?2, next_attempt_at=?3 WHERE id=?1",
                                rusqlite::params![id, attempts, now + backoff],
                            )?;
                        }
                        tx.execute(
                            "INSERT INTO notification_log(channel, event, host_id, ts, success, error)
                             VALUES(?1,?2,NULL,?3,0,?4)",
                            rusqlite::params![channel, ev, now, err],
                        )?;
                    } else {
                        tx.execute(
                            "UPDATE notification_outbox SET status='ok', attempts=?2,
                                completed_at=?3 WHERE id=?1",
                            rusqlite::params![id, attempts, now],
                        )?;
                        tx.execute(
                            "INSERT INTO notification_log(channel, event, host_id, ts, success, error)
                             VALUES(?1,?2,NULL,?3,1,NULL)",
                            rusqlite::params![channel, ev, now],
                        )?;
                    }
                    tx.commit()?;
                    Ok(Ack::Ok)
                })
                .await?;
        }
        Ok(report)
    }
}

struct PendingRow {
    id: i64,
    idempotency: String,
    channel: String,
    event: String,
    payload: String,
    attempts: i64,
}

/// 指数退避：2^(attempts-1) * 30s，封顶 1h。
pub fn backoff_secs(attempts: i64) -> i64 {
    let exp = (attempts - 1).clamp(0, 7) as u32;
    (30_i64 << exp).min(3600)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::SqliteStore;
    use std::sync::atomic::{AtomicUsize, Ordering};

    struct CountingNotifier {
        calls: Arc<AtomicUsize>,
        fail: bool,
    }

    impl Notifier for CountingNotifier {
        fn send<'a>(&'a self, _event: &'a NotifyEvent) -> NotifierFuture<'a> {
            let calls = self.calls.clone();
            let fail = self.fail;
            Box::pin(async move {
                calls.fetch_add(1, Ordering::SeqCst);
                if fail {
                    Err(ServiceError::internal("boom"))
                } else {
                    Ok(())
                }
            })
        }
    }

    fn seeded_store() -> (Arc<SqliteStore>, WriteQueue, tokio::task::JoinHandle<()>) {
        let store = Arc::new(SqliteStore::open_ephemeral().unwrap());
        let writer = store.open_writer().unwrap();
        let (q, h) = WriteQueue::spawn(writer, 64, 64);
        (store, q, h)
    }

    fn enqueue(store: &SqliteStore, idem: &str, channel: &str) {
        let conn = store.open_writer().unwrap();
        conn.execute(
            "INSERT INTO notification_outbox(idempotency, channel, event, payload_json, status,
                attempts, next_attempt_at, created_at)
             VALUES(?1,?2,'AlertTriggered','{}','pending',0,0,0)",
            rusqlite::params![idem, channel],
        )
        .unwrap();
    }

    #[tokio::test]
    async fn delivers_and_logs() {
        let (store, q, h) = seeded_store();
        enqueue(&store, "idem-1", "test");
        let calls = Arc::new(AtomicUsize::new(0));
        let registry = Arc::new(ChannelRegistry::new().with(
            "test",
            Arc::new(CountingNotifier {
                calls: calls.clone(),
                fail: false,
            }),
        ));
        let worker = OutboxWorker::new(store.clone(), q.clone(), registry, Arc::new(|| 1_000), 3);
        let r = worker.tick(10).await.unwrap();
        assert_eq!(r.delivered, 1);
        assert_eq!(calls.load(Ordering::SeqCst), 1);

        let conn = store.read().unwrap();
        let (status, attempts): (String, i64) = conn
            .query_row(
                "SELECT status, attempts FROM notification_outbox WHERE idempotency='idem-1'",
                [],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .unwrap();
        assert_eq!((status.as_str(), attempts), ("ok", 1));
        let logs: i64 = conn
            .query_row("SELECT COUNT(*) FROM notification_log WHERE success=1", [], |r| {
                r.get(0)
            })
            .unwrap();
        assert_eq!(logs, 1);
        drop(conn);
        h.abort();
    }

    #[tokio::test]
    async fn retries_then_fails_without_channel() {
        let (store, q, h) = seeded_store();
        enqueue(&store, "idem-2", "missing");
        let worker = OutboxWorker::new(
            store.clone(),
            q.clone(),
            Arc::new(ChannelRegistry::new()),
            Arc::new(|| 1_000),
            2,
        );
        let r1 = worker.tick(10).await.unwrap();
        assert_eq!(r1.retried, 1, "{r1:?}");

        // next_attempt_at 已推后：同一时刻不再消费
        let r2 = worker.tick(10).await.unwrap();
        assert_eq!(r2.retried + r2.failed + r2.delivered, 0);

        // 到点后第二次失败 → 终态 failed
        let later = Arc::new(|| 1_000 + 3_600);
        let worker2 = OutboxWorker::new(store.clone(), q.clone(), Arc::new(ChannelRegistry::new()), later, 2);
        let r3 = worker2.tick(10).await.unwrap();
        assert_eq!(r3.failed, 1, "{r3:?}");
        let conn = store.read().unwrap();
        let status: String = conn
            .query_row(
                "SELECT status FROM notification_outbox WHERE idempotency='idem-2'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(status, "failed");
        drop(conn);
        h.abort();
    }
}
