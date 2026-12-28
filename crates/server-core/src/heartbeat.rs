//! 运行期心跳（供 `/healthz`、`/metrics`）。
//!
//! 只记录“最后一次成功的后台任务时间”，不参与业务逻辑；用原子变量避免额外锁。

use std::sync::atomic::{AtomicI64, Ordering};

#[derive(Debug, Default)]
pub struct Health {
    last_agg_ok: AtomicI64,
    last_cleanup_ok: AtomicI64,
    last_ingest_ok: AtomicI64,
}

impl Health {
    pub fn new() -> Health {
        Health::default()
    }

    pub fn mark_agg(&self, ts: i64) {
        self.last_agg_ok.store(ts, Ordering::Relaxed);
    }

    pub fn mark_cleanup(&self, ts: i64) {
        self.last_cleanup_ok.store(ts, Ordering::Relaxed);
    }

    pub fn mark_ingest(&self, ts: i64) {
        self.last_ingest_ok.store(ts, Ordering::Relaxed);
    }

    pub fn last_agg_ok(&self) -> Option<i64> {
        non_zero(self.last_agg_ok.load(Ordering::Relaxed))
    }

    pub fn last_cleanup_ok(&self) -> Option<i64> {
        non_zero(self.last_cleanup_ok.load(Ordering::Relaxed))
    }

    pub fn last_ingest_ok(&self) -> Option<i64> {
        non_zero(self.last_ingest_ok.load(Ordering::Relaxed))
    }

    /// 聚合心跳是否新鲜（`None` = 从未运行，视为未知/不判失败）。
    pub fn agg_fresh(&self, now: i64, max_age_secs: i64) -> bool {
        self.last_agg_ok().is_none_or(|ts| now - ts <= max_age_secs)
    }

    /// 清理心跳是否新鲜（`None` = 尚未运行，视为未知/不判失败）。
    pub fn cleanup_fresh(&self, now: i64, max_age_secs: i64) -> bool {
        self.last_cleanup_ok().is_none_or(|ts| now - ts <= max_age_secs)
    }
}

fn non_zero(v: i64) -> Option<i64> {
    if v > 0 {
        Some(v)
    } else {
        None
    }
}
