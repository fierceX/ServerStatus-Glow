//! 告警引擎任务：读快照 → 纯函数评估 → 单事务落库（设计 §3.2 / §7.1）。

use super::store::{self, ApplyCfg, ApplyReport};
use super::*;
use crate::error::{Result, ServiceError};
use crate::service::{QueryService, SqlQueryService};
use crate::storage::{Ack, SqliteStore, WriteQueue};
use std::sync::{Arc, Mutex};

pub type NowFn = Arc<dyn Fn() -> i64 + Send + Sync>;

#[derive(Debug, Clone, Copy)]
pub struct EngineConfig {
    pub offline_secs: i64,
    pub cooldown_secs: i64,
    pub flapping_window_secs: i64,
    pub flapping_threshold: i64,
}

#[derive(Debug, Default, Clone, Copy)]
pub struct EngineReport {
    pub hosts: usize,
    pub rules: usize,
    pub actions: usize,
    pub apply: ApplyReport,
}

pub struct AlertEngine {
    store: Arc<SqliteStore>,
    queue: WriteQueue,
    query: SqlQueryService,
    now: NowFn,
    cfg: EngineConfig,
}

impl AlertEngine {
    pub fn new(store: Arc<SqliteStore>, queue: WriteQueue, cfg: EngineConfig, now: NowFn) -> AlertEngine {
        let query = SqlQueryService::new(store.clone(), cfg.offline_secs);
        AlertEngine {
            store,
            queue,
            query,
            now,
            cfg,
        }
    }

    /// 单轮评估（不等待定时器；测试直接调用）。
    pub async fn tick(&self) -> Result<EngineReport> {
        let now = (self.now)();
        let snapshots = self.query.current_snapshot().await?;
        let hosts: Vec<HostView> = snapshots.iter().map(HostView::from_snapshot).collect();

        let store = self.store.clone();
        let window = self.cfg.flapping_window_secs;
        let (rules, snap, probes): (Vec<Rule>, store::Snapshot, Vec<ProbeView>) =
            tokio::task::spawn_blocking(move || {
                let conn = store.read()?;
                let rules = store::list_rules(&conn, true)?;
                let snap = store::load_snapshot(&conn, now, window)?;
                let probes = store::load_probes(&conn)?;
                Ok::<_, ServiceError>((rules, snap, probes))
            })
            .await
            .map_err(|e| ServiceError::internal(format!("alert read panic: {e}")))??;

        let ctx = TickCtx {
            now,
            offline_secs: self.cfg.offline_secs,
            flapping_threshold: self.cfg.flapping_threshold,
            rules: &rules,
            hosts: &hosts,
            states: &snap.states,
            transitions: &snap.transitions,
            probes: &probes,
            probe_states: &snap.probe_states,
            probe_transitions: &snap.probe_transitions,
            open_alert_hosts: &snap.open_alert_hosts,
            open_down_hosts: &snap.open_down_hosts,
            silences: &snap.silences,
            maintenance: &snap.maintenance,
        };
        let actions = evaluate(&ctx);
        let mut report = EngineReport {
            hosts: hosts.len(),
            rules: rules.len(),
            actions: actions.len(),
            apply: ApplyReport::default(),
        };
        if actions.is_empty() {
            return Ok(report);
        }

        let sink = Arc::new(Mutex::new(None));
        let sink2 = sink.clone();
        let apply_cfg = ApplyCfg {
            cooldown_secs: self.cfg.cooldown_secs,
            flapping_window_secs: self.cfg.flapping_window_secs,
        };
        self.queue
            .submit_high_ack(move |conn| {
                let applied = store::apply_tick(conn, now, &actions, &apply_cfg)?;
                *sink2.lock().expect("apply sink") = Some(applied);
                Ok(Ack::Ok)
            })
            .await?;
        if let Some(applied) = *sink.lock().expect("apply sink") {
            report.apply = applied;
        }
        Ok(report)
    }
}
