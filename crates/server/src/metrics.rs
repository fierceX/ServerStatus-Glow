//! 进程指标（设计 §3.9 `/metrics`）：零依赖的 Prometheus 文本输出。
//!
//! 覆盖：ingest/告警/outbox/probe 计数、队列深度与容量、写延迟直方图（可算分位数）、
//! 429/丢弃计数、outbox 积压、聚合滞后/清理心跳、DB 大小。

use glow_server_core::storage::WRITE_LATENCY_BUCKETS_MS;
use glow_server_core::{Health, WriteQueue};
use std::path::Path;
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};

#[derive(Debug)]
pub struct Metrics {
    started_at: i64,
    pub ingest_ok: AtomicU64,
    pub ingest_err: AtomicU64,
    /// HTTP 429 响应次数（登录/注册限速、写队列满等）
    pub http_429: AtomicU64,
    pub alert_actions: AtomicU64,
    pub outbox_ok: AtomicU64,
    pub outbox_failed: AtomicU64,
    pub outbox_retried: AtomicU64,
    pub probes_run: AtomicU64,
    agg_last: AtomicI64,
}

impl Default for Metrics {
    fn default() -> Self {
        Metrics {
            started_at: glow_server_core::time::now_seconds(),
            ingest_ok: AtomicU64::new(0),
            ingest_err: AtomicU64::new(0),
            http_429: AtomicU64::new(0),
            alert_actions: AtomicU64::new(0),
            outbox_ok: AtomicU64::new(0),
            outbox_failed: AtomicU64::new(0),
            outbox_retried: AtomicU64::new(0),
            probes_run: AtomicU64::new(0),
            agg_last: AtomicI64::new(0),
        }
    }
}

impl Metrics {
    pub fn new() -> Metrics {
        Metrics::default()
    }

    pub fn mark_agg(&self, ts: i64) {
        self.agg_last.store(ts, Ordering::Relaxed);
    }

    pub fn count_429(&self) {
        self.http_429.fetch_add(1, Ordering::Relaxed);
    }

    /// Prometheus 文本（text/plain; version=0.0.4）。
    pub fn render(
        &self,
        health: &Health,
        db_path: Option<&Path>,
        queue: &WriteQueue,
        outbox_pending: Option<i64>,
    ) -> String {
        let now = glow_server_core::time::now_seconds();
        let mut out = String::with_capacity(4096);
        push_counter(
            &mut out,
            "glow_ingest_total",
            "accepted report requests",
            self.ingest_ok.load(Ordering::Relaxed),
        );
        push_counter(
            &mut out,
            "glow_ingest_errors_total",
            "rejected report requests",
            self.ingest_err.load(Ordering::Relaxed),
        );
        push_counter(
            &mut out,
            "glow_http_429_total",
            "HTTP 429 responses (rate limited or queue full)",
            self.http_429.load(Ordering::Relaxed),
        );
        push_counter(
            &mut out,
            "glow_alert_actions_total",
            "alert state transitions applied",
            self.alert_actions.load(Ordering::Relaxed),
        );
        push_counter(
            &mut out,
            "glow_outbox_delivered_total",
            "notifications delivered",
            self.outbox_ok.load(Ordering::Relaxed),
        );
        push_counter(
            &mut out,
            "glow_outbox_failed_total",
            "notifications failed permanently",
            self.outbox_failed.load(Ordering::Relaxed),
        );
        push_counter(
            &mut out,
            "glow_outbox_retried_total",
            "notifications scheduled for retry",
            self.outbox_retried.load(Ordering::Relaxed),
        );
        push_counter(
            &mut out,
            "glow_probes_total",
            "external probe executions",
            self.probes_run.load(Ordering::Relaxed),
        );

        // ---- 写队列：深度/容量/延迟直方图/错误 ----
        let wm = queue.metrics();
        let high_depth = queue.high_depth();
        let low_depth = queue.low_depth();
        out.push_str(&format!(
            "# HELP glow_queue_depth queued write jobs by priority\n# TYPE glow_queue_depth gauge\n\
             glow_queue_depth{{priority=\"high\"}} {high_depth}\nglow_queue_depth{{priority=\"low\"}} {low_depth}\n"
        ));
        out.push_str(&format!(
            "# HELP glow_queue_capacity write queue capacity by priority\n# TYPE glow_queue_capacity gauge\n\
             glow_queue_capacity{{priority=\"high\"}} {}\nglow_queue_capacity{{priority=\"low\"}} {}\n",
            queue.high_capacity(),
            queue.low_capacity()
        ));
        let write_count = wm.latency_count.load(Ordering::Relaxed);
        let buckets = wm.bucket_counts();
        out.push_str(
            "# HELP glow_write_duration_seconds SQLite write job duration\n\
             # TYPE glow_write_duration_seconds histogram\n",
        );
        for (i, bound_ms) in WRITE_LATENCY_BUCKETS_MS.iter().enumerate() {
            out.push_str(&format!(
                "glow_write_duration_seconds_bucket{{le=\"{}\"}} {}\n",
                *bound_ms as f64 / 1000.0,
                buckets[i]
            ));
        }
        out.push_str(&format!(
            "glow_write_duration_seconds_bucket{{le=\"+Inf\"}} {write_count}\n\
             glow_write_duration_seconds_sum {:.6}\n\
             glow_write_duration_seconds_count {write_count}\n",
            wm.sum_seconds()
        ));
        push_counter(
            &mut out,
            "glow_write_errors_total",
            "failed write jobs",
            wm.errors.load(Ordering::Relaxed),
        );

        // ---- gauge ----
        out.push_str(&format!(
            "# HELP glow_uptime_seconds process uptime\n# TYPE glow_uptime_seconds gauge\nglow_uptime_seconds {}\n",
            (now - self.started_at).max(0)
        ));
        let agg_last = self.agg_last.load(Ordering::Relaxed);
        let agg_lag = if agg_last > 0 { (now - agg_last).max(0) } else { 0 };
        out.push_str(&format!(
            "# HELP glow_aggregation_last_ok_seconds last successful aggregation tick\n\
             # TYPE glow_aggregation_last_ok_seconds gauge\n\
             glow_aggregation_last_ok_seconds {agg_last}\n\
             # HELP glow_aggregation_lag_seconds seconds since last aggregation tick\n\
             # TYPE glow_aggregation_lag_seconds gauge\n\
             glow_aggregation_lag_seconds {agg_lag}\n"
        ));
        out.push_str(&format!(
            "# HELP glow_cleanup_last_ok_seconds last successful cleanup tick\n\
             # TYPE glow_cleanup_last_ok_seconds gauge\n\
             glow_cleanup_last_ok_seconds {}\n",
            health.last_cleanup_ok().unwrap_or(0)
        ));
        out.push_str(&format!(
            "# HELP glow_ingest_last_ok_seconds last accepted report\n# TYPE glow_ingest_last_ok_seconds gauge\nglow_ingest_last_ok_seconds {}\n",
            health.last_ingest_ok().unwrap_or(0)
        ));
        if let Some(pending) = outbox_pending {
            out.push_str(&format!(
                "# HELP glow_outbox_pending pending notification outbox rows\n\
                 # TYPE glow_outbox_pending gauge\n\
                 glow_outbox_pending {pending}\n"
            ));
        }
        if let Some(path) = db_path {
            let size = std::fs::metadata(path).map(|m| m.len()).unwrap_or(0);
            out.push_str(&format!(
                "# HELP glow_db_size_bytes sqlite database file size\n# TYPE glow_db_size_bytes gauge\nglow_db_size_bytes {size}\n"
            ));
        }
        out
    }
}

fn push_counter(out: &mut String, name: &str, help: &str, value: u64) {
    out.push_str(&format!(
        "# HELP {name} {help}\n# TYPE {name} counter\n{name} {value}\n"
    ));
}

#[cfg(test)]
mod tests {
    use super::*;
    use glow_server_core::storage::{Ack, SqliteStore};
    use std::sync::Arc;

    #[tokio::test]
    async fn metrics_render_includes_queue_latency_and_gauges() {
        let store = SqliteStore::open_ephemeral().unwrap();
        let writer = store.open_writer().unwrap();
        let (queue, handle) = WriteQueue::spawn(writer, 8, 8);
        queue.submit_high_ack(|_conn| Ok(Ack::Ok)).await.unwrap();
        let health = Health::new();
        health.mark_cleanup(100);
        let m = Metrics::new();
        m.count_429();
        m.mark_agg(glow_server_core::time::now_seconds());
        let text = m.render(&health, None, &queue, Some(3));
        assert!(text.contains("glow_http_429_total 1"));
        assert!(text.contains("glow_queue_depth{priority=\"high\"}"));
        assert!(text.contains("glow_write_duration_seconds_bucket{le=\"+Inf\"} 1"));
        assert!(text.contains("glow_write_duration_seconds_count 1"));
        assert!(text.contains("glow_outbox_pending 3"));
        assert!(text.contains("glow_cleanup_last_ok_seconds 100"));
        assert!(text.contains("glow_aggregation_lag_seconds"));
        let _ = Arc::new(store);
        handle.abort();
    }
}
