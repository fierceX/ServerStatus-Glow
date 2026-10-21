//! 进程指标（设计 §3.9 `/metrics`）：零依赖的 Prometheus 文本输出。

use glow_server_core::Health;
use std::path::Path;
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};

#[derive(Debug)]
pub struct Metrics {
    started_at: i64,
    pub ingest_ok: AtomicU64,
    pub ingest_err: AtomicU64,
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

    /// Prometheus 文本（text/plain; version=0.0.4）。
    pub fn render(&self, health: &Health, db_path: Option<&Path>) -> String {
        let now = glow_server_core::time::now_seconds();
        let mut out = String::with_capacity(1024);
        let mut counter = |name: &str, help: &str, value: u64| {
            out.push_str(&format!(
                "# HELP {name} {help}\n# TYPE {name} counter\n{name} {value}\n"
            ));
        };
        counter(
            "glow_ingest_total",
            "accepted report requests",
            self.ingest_ok.load(Ordering::Relaxed),
        );
        counter(
            "glow_ingest_errors_total",
            "rejected report requests",
            self.ingest_err.load(Ordering::Relaxed),
        );
        counter(
            "glow_alert_actions_total",
            "alert state transitions applied",
            self.alert_actions.load(Ordering::Relaxed),
        );
        counter(
            "glow_outbox_delivered_total",
            "notifications delivered",
            self.outbox_ok.load(Ordering::Relaxed),
        );
        counter(
            "glow_outbox_failed_total",
            "notifications failed permanently",
            self.outbox_failed.load(Ordering::Relaxed),
        );
        counter(
            "glow_outbox_retried_total",
            "notifications scheduled for retry",
            self.outbox_retried.load(Ordering::Relaxed),
        );
        counter(
            "glow_probes_total",
            "external probe executions",
            self.probes_run.load(Ordering::Relaxed),
        );
        out.push_str(&format!(
            "# HELP glow_uptime_seconds process uptime\n# TYPE glow_uptime_seconds gauge\nglow_uptime_seconds {}\n",
            (now - self.started_at).max(0)
        ));
        out.push_str(&format!(
            "# HELP glow_aggregation_last_ok_seconds last successful aggregation tick\n# TYPE glow_aggregation_last_ok_seconds gauge\nglow_aggregation_last_ok_seconds {}\n",
            self.agg_last.load(Ordering::Relaxed)
        ));
        out.push_str(&format!(
            "# HELP glow_ingest_last_ok_seconds last accepted report\n# TYPE glow_ingest_last_ok_seconds gauge\nglow_ingest_last_ok_seconds {}\n",
            health.last_ingest_ok().unwrap_or(0)
        ));
        if let Some(path) = db_path {
            let size = std::fs::metadata(path).map(|m| m.len()).unwrap_or(0);
            out.push_str(&format!(
                "# HELP glow_db_size_bytes sqlite database file size\n# TYPE glow_db_size_bytes gauge\nglow_db_size_bytes {size}\n"
            ));
        }
        out
    }
}
