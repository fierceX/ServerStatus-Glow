//! 告警存储层：规则/状态/转换/Incident/告警/outbox/静默/维护窗口 的读写（短事务，供 writer 队列执行）。

use super::*;
use crate::error::{Result, ServiceError};
use rusqlite::{params, Connection, OptionalExtension};

/// 创建/更新规则的输入（API 与测试共用）。
#[derive(Debug, Clone)]
pub struct RuleInput {
    pub name: String,
    pub metric: String,
    pub op: String,
    pub threshold: f64,
    pub duration_secs: i64,
    pub severity: String,
    pub enabled: bool,
    pub host_scope: String,
    pub channels: Vec<String>,
}

impl RuleInput {
    pub fn validate(&self) -> Result<()> {
        if self.name.trim().is_empty() {
            return Err(ServiceError::invalid("rule name must not be empty"));
        }
        if !matches!(
            self.metric.as_str(),
            "cpu"
                | "memory_usage"
                | "swap_usage"
                | "disk_usage"
                | "network_speed"
                | "ping_latency"
                | "ping_loss"
                | "online"
                | "probe_ok"
                | "probe_latency_ms"
                | "probe_cert_days"
        ) {
            return Err(ServiceError::invalid(format!("unsupported metric {}", self.metric)));
        }
        if compare(0.0, &self.op, 0.0).is_none() {
            return Err(ServiceError::invalid(format!("unsupported operator {}", self.op)));
        }
        if !matches!(self.severity.as_str(), "info" | "warning" | "critical") {
            return Err(ServiceError::invalid(format!("unsupported severity {}", self.severity)));
        }
        if self.duration_secs < 0 {
            return Err(ServiceError::invalid("duration_secs must be >= 0"));
        }
        if self.host_scope.trim().is_empty() {
            return Err(ServiceError::invalid("host_scope must not be empty"));
        }
        Ok(())
    }
}

fn rule_from_row(r: &rusqlite::Row<'_>) -> rusqlite::Result<Rule> {
    let channels: String = r.get(9)?;
    Ok(Rule {
        id: r.get(0)?,
        name: r.get(1)?,
        metric: r.get(2)?,
        op: r.get(3)?,
        threshold: r.get(4)?,
        duration_secs: r.get(5)?,
        severity: r.get(6)?,
        enabled: r.get::<_, i64>(7)? != 0,
        host_scope: r.get(8)?,
        channels: serde_json::from_str(&channels).unwrap_or_default(),
        updated_at: r.get(10)?,
    })
}

const RULE_COLS: &str =
    "id, name, metric, op, threshold, duration_secs, severity, enabled, host_scope, notify_channels, updated_at";

pub fn list_rules(conn: &Connection, enabled_only: bool) -> Result<Vec<Rule>> {
    let sql = format!(
        "SELECT {RULE_COLS} FROM alert_rules {} ORDER BY id",
        if enabled_only { "WHERE enabled=1" } else { "" }
    );
    let mut stmt = conn.prepare(&sql)?;
    let rows = stmt
        .query_map([], rule_from_row)?
        .collect::<std::result::Result<Vec<_>, _>>()?;
    Ok(rows)
}

pub fn get_rule(conn: &Connection, id: i64) -> Result<Option<Rule>> {
    let sql = format!("SELECT {RULE_COLS} FROM alert_rules WHERE id=?1");
    Ok(conn.query_row(&sql, [id], rule_from_row).optional()?)
}

pub fn insert_rule(conn: &mut Connection, input: &RuleInput, now: i64) -> Result<i64> {
    input.validate()?;
    let channels = serde_json::to_string(&input.channels).unwrap_or_else(|_| "[]".into());
    conn.execute(
        "INSERT INTO alert_rules(name, metric, op, threshold, duration_secs, severity, enabled, host_scope, notify_channels, updated_at)
         VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10)",
        params![
            input.name,
            input.metric,
            input.op,
            input.threshold,
            input.duration_secs,
            input.severity,
            input.enabled as i64,
            input.host_scope,
            channels,
            now
        ],
    )?;
    Ok(conn.last_insert_rowid())
}

pub fn update_rule(conn: &mut Connection, id: i64, input: &RuleInput, now: i64) -> Result<bool> {
    input.validate()?;
    let channels = serde_json::to_string(&input.channels).unwrap_or_else(|_| "[]".into());
    let n = conn.execute(
        "UPDATE alert_rules SET name=?2, metric=?3, op=?4, threshold=?5, duration_secs=?6,
            severity=?7, enabled=?8, host_scope=?9, notify_channels=?10, updated_at=?11
         WHERE id=?1",
        params![
            id,
            input.name,
            input.metric,
            input.op,
            input.threshold,
            input.duration_secs,
            input.severity,
            input.enabled as i64,
            input.host_scope,
            channels,
            now
        ],
    )?;
    Ok(n > 0)
}

pub fn delete_rule(conn: &mut Connection, id: i64) -> Result<bool> {
    Ok(conn.execute("DELETE FROM alert_rules WHERE id=?1", [id])? > 0)
}

/// 引擎一次读取：状态、滑动窗口转换次数、未关闭 Incident。
pub struct Snapshot {
    pub states: HashMap<(i64, i64), StateRow>,
    pub transitions: HashMap<(i64, i64), i64>,
    pub probe_states: HashMap<(i64, String), StateRow>,
    pub probe_transitions: HashMap<(i64, String), i64>,
    pub open_alert_hosts: HashSet<(i64, i64)>,
    pub open_down_hosts: HashSet<i64>,
    pub silences: Vec<WindowScope>,
    pub maintenance: Vec<WindowScope>,
}

pub fn load_snapshot(conn: &Connection, now: i64, flapping_window_secs: i64) -> Result<Snapshot> {
    let mut states = HashMap::new();
    {
        let mut stmt = conn.prepare(
            "SELECT rule_id, host_id, phase, condition_since, fired_at, last_transition_at,
                    last_notified_at, cooldown_until, flapping_count
             FROM alert_state",
        )?;
        let rows = stmt.query_map([], |r| {
            Ok((
                (r.get::<_, i64>(0)?, r.get::<_, i64>(1)?),
                StateRow {
                    phase: Phase::parse(&r.get::<_, String>(2)?),
                    condition_since: r.get(3)?,
                    fired_at: r.get(4)?,
                    last_transition_at: r.get(5)?,
                    last_notified_at: r.get(6)?,
                    cooldown_until: r.get(7)?,
                    flapping_count: r.get(8)?,
                },
            ))
        })?;
        for row in rows {
            let (k, v) = row?;
            states.insert(k, v);
        }
    }

    let mut transitions = HashMap::new();
    {
        let since = now - flapping_window_secs.max(1);
        let mut stmt = conn.prepare(
            "SELECT rule_id, host_id, COUNT(*) FROM alert_transitions WHERE ts>=?1 GROUP BY rule_id, host_id",
        )?;
        let rows = stmt.query_map([since], |r| {
            Ok(((r.get::<_, i64>(0)?, r.get::<_, i64>(1)?), r.get::<_, i64>(2)?))
        })?;
        for row in rows {
            let (k, v) = row?;
            transitions.insert(k, v);
        }
    }

    let mut probe_states = HashMap::new();
    {
        let mut stmt = conn.prepare(
            "SELECT rule_id, probe_id, phase, condition_since, fired_at, last_transition_at,
                    last_notified_at, cooldown_until, flapping_count
             FROM probe_alert_state",
        )?;
        let rows = stmt.query_map([], |r| {
            Ok((
                (r.get::<_, i64>(0)?, r.get::<_, String>(1)?),
                StateRow {
                    phase: Phase::parse(&r.get::<_, String>(2)?),
                    condition_since: r.get(3)?,
                    fired_at: r.get(4)?,
                    last_transition_at: r.get(5)?,
                    last_notified_at: r.get(6)?,
                    cooldown_until: r.get(7)?,
                    flapping_count: r.get(8)?,
                },
            ))
        })?;
        for row in rows {
            let (k, v) = row?;
            probe_states.insert(k, v);
        }
    }

    let mut probe_transitions = HashMap::new();
    {
        let since = now - flapping_window_secs.max(1);
        let mut stmt = conn.prepare(
            "SELECT rule_id, probe_id, COUNT(*) FROM probe_alert_transitions WHERE ts>=?1 GROUP BY rule_id, probe_id",
        )?;
        let rows = stmt.query_map([since], |r| {
            Ok(((r.get::<_, i64>(0)?, r.get::<_, String>(1)?), r.get::<_, i64>(2)?))
        })?;
        for row in rows {
            let (k, v) = row?;
            probe_transitions.insert(k, v);
        }
    }

    let mut open_alert_hosts = HashSet::new();
    {
        let mut stmt =
            conn.prepare("SELECT rule_id, host_id FROM incidents WHERE ended_at IS NULL AND kind='Alert'")?;
        let rows = stmt.query_map([], |r| Ok((r.get::<_, Option<i64>>(0)?, r.get::<_, Option<i64>>(1)?)))?;
        for row in rows {
            let (rule, host) = row?;
            // 探测类 Alert incident 的 host_id 为 NULL（host_name=probe_id），不进入主机集合。
            if let (Some(rule), Some(host)) = (rule, host) {
                open_alert_hosts.insert((rule, host));
            }
        }
    }

    let mut open_down_hosts = HashSet::new();
    {
        let mut stmt = conn.prepare("SELECT host_id FROM incidents WHERE ended_at IS NULL AND kind='NodeDown'")?;
        let rows = stmt.query_map([], |r| r.get::<_, Option<i64>>(0))?;
        for row in rows {
            if let Some(h) = row? {
                open_down_hosts.insert(h);
            }
        }
    }

    let silences = load_windows(
        conn,
        "SELECT scope, starts_at, ends_at FROM silences WHERE starts_at<=?1 AND ends_at>?1",
        now,
    )?;
    let maintenance = load_windows(
        conn,
        "SELECT scope, starts_at, ends_at FROM maintenance_windows WHERE starts_at<=?1 AND ends_at>?1",
        now,
    )?;

    Ok(Snapshot {
        states,
        transitions,
        probe_states,
        probe_transitions,
        open_alert_hosts,
        open_down_hosts,
        silences,
        maintenance,
    })
}

/// 取每个启用探测的最新一行结果（无结果的探测不参与评估）。
pub fn load_probes(conn: &Connection) -> Result<Vec<ProbeView>> {
    let mut stmt = conn.prepare(
        "SELECT p.id, p.kind, p.target, r.ts, r.ok, r.latency_ms, r.detail_json
         FROM probes p
         JOIN probe_results r ON r.probe_id = p.id
            AND r.ts = (SELECT MAX(ts) FROM probe_results WHERE probe_id = p.id)
         WHERE p.enabled = 1
         ORDER BY p.id",
    )?;
    let rows = stmt
        .query_map([], |r| {
            let detail: Option<String> = r.get(6)?;
            let cert_days_left = detail
                .as_deref()
                .and_then(|s| serde_json::from_str::<serde_json::Value>(s).ok())
                .and_then(|v| v.get("cert_days_left").and_then(|x| x.as_f64()));
            Ok(ProbeView {
                id: r.get(0)?,
                kind: r.get(1)?,
                target: r.get(2)?,
                ts: r.get(3)?,
                ok: r.get::<_, Option<i64>>(4)?.map(|v| v != 0),
                latency_ms: r.get(5)?,
                cert_days_left,
            })
        })?
        .collect::<std::result::Result<Vec<_>, _>>()?;
    Ok(rows)
}

pub fn load_windows(conn: &Connection, sql: &str, now: i64) -> Result<Vec<WindowScope>> {
    let mut stmt = conn.prepare(sql)?;
    let rows = stmt
        .query_map([now], |r| {
            Ok(WindowScope {
                scope: r.get(0)?,
                starts_at: r.get(1)?,
                ends_at: r.get(2)?,
            })
        })?
        .collect::<std::result::Result<Vec<_>, _>>()?;
    Ok(rows)
}

pub type WindowRow = (i64, String, i64, i64, String, String);

pub fn load_window_rows(conn: &Connection, table: &str) -> Result<Vec<WindowRow>> {
    let sql = format!("SELECT id, scope, starts_at, ends_at, reason, created_by FROM {table} ORDER BY id DESC");
    let mut stmt = conn.prepare(&sql)?;
    let rows = stmt
        .query_map([], |r| {
            Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?, r.get(5)?))
        })?
        .collect::<std::result::Result<Vec<_>, _>>()?;
    Ok(rows)
}

pub fn insert_window(
    conn: &mut Connection,
    table: &str,
    scope: &str,
    starts_at: i64,
    ends_at: i64,
    reason: &str,
    created_by: &str,
) -> Result<i64> {
    if scope.trim().is_empty() {
        return Err(ServiceError::invalid("scope must not be empty"));
    }
    if ends_at <= starts_at {
        return Err(ServiceError::invalid("ends_at must be after starts_at"));
    }
    let sql = format!("INSERT INTO {table}(scope, starts_at, ends_at, reason, created_by) VALUES(?1,?2,?3,?4,?5)");
    conn.execute(&sql, params![scope, starts_at, ends_at, reason, created_by])?;
    Ok(conn.last_insert_rowid())
}

pub fn delete_window(conn: &mut Connection, table: &str, id: i64) -> Result<bool> {
    let sql = format!("DELETE FROM {table} WHERE id=?1");
    Ok(conn.execute(&sql, [id])? > 0)
}

#[derive(Debug, Clone, Copy, Default)]
pub struct ApplyReport {
    pub transitions: usize,
    pub incidents_opened: usize,
    pub incidents_closed: usize,
    pub outbox_enqueued: usize,
}

pub struct ApplyCfg {
    pub cooldown_secs: i64,
    pub flapping_window_secs: i64,
}

/// 把一轮评估结果写入 DB（调用方保证在 writer 事务内）。
pub fn apply_tick(conn: &mut Connection, now: i64, actions: &[Action], cfg: &ApplyCfg) -> Result<ApplyReport> {
    let tx = conn.transaction()?;
    let mut report = ApplyReport::default();
    for action in actions {
        match action {
            Action::Pending {
                rule_id,
                host_id,
                value,
                ..
            } => {
                upsert_state(
                    &tx,
                    *rule_id,
                    *host_id,
                    Some(Phase::Pending),
                    Some(now),
                    None,
                    Some(*value),
                    now,
                    None,
                )?;
                insert_transition(&tx, *rule_id, *host_id, now, "inactive", "pending", "pending", "")?;
                report.transitions += 1;
            }
            Action::Fire {
                rule_id,
                rule_name,
                severity,
                host_id,
                host_name,
                value,
                channels,
            } => {
                let flapping = transition_count(&tx, *rule_id, *host_id, now - cfg.flapping_window_secs)?;
                upsert_state(
                    &tx,
                    *rule_id,
                    *host_id,
                    Some(Phase::Firing),
                    None,
                    Some(now),
                    Some(*value),
                    now,
                    Some(flapping),
                )?;
                insert_transition(&tx, *rule_id, *host_id, now, "pending", "firing", "fired", "")?;
                report.transitions += 1;
                let detail = serde_json::json!({
                    "rule_id": rule_id,
                    "rule_name": rule_name,
                    "value": value,
                    "severity": severity,
                });
                tx.execute(
                    "INSERT INTO alerts(host_id, kind, ts, detail_json) VALUES(?1, 'Alert', ?2, ?3)",
                    params![host_id, now, detail.to_string()],
                )?;
                if open_incident(&tx, *host_id, Some(*rule_id), "Alert")?.is_none() {
                    let meta = host_meta(&tx, *host_id)?;
                    tx.execute(
                        "INSERT INTO incidents(host_id, host_name, host_meta_json, kind, severity, started_at, rule_id, detail_json)
                         VALUES(?1,?2,?3,'Alert',?4,?5,?6,?7)",
        params![host_id, host_name, meta.to_string(), severity, now, rule_id, detail.to_string()],
                    )?;
                    report.incidents_opened += 1;
                }
                let payload = serde_json::json!({
                    "host": host_name,
                    "rule": rule_name,
                    "rule_id": rule_id,
                    "value": value,
                    "severity": severity,
                    "event": "AlertTriggered",
                    "ts": now,
                });
                let enqueued = enqueue_outbox(
                    &tx,
                    &format!("alert:{rule_id}:{host_id}:{now}"),
                    channels,
                    "AlertTriggered",
                    &payload,
                    now,
                )?;
                if enqueued > 0 {
                    tx.execute(
                        "UPDATE alert_state SET last_notified_at=?3 WHERE rule_id=?1 AND host_id=?2",
                        params![rule_id, host_id, now],
                    )?;
                }
                report.outbox_enqueued += enqueued;
            }
            Action::Recover {
                rule_id,
                rule_name,
                severity,
                host_id,
                host_name,
                value,
                channels,
            } => {
                upsert_state_cooldown(&tx, *rule_id, *host_id, Some(*value), now, now + cfg.cooldown_secs)?;
                insert_transition(&tx, *rule_id, *host_id, now, "firing", "inactive", "recovered", "")?;
                report.transitions += 1;
                report.incidents_closed += close_incidents(&tx, *host_id, Some(*rule_id), "Alert", now)?;
                tx.execute(
                    "INSERT INTO alerts(host_id, kind, ts, detail_json) VALUES(?1, 'AlertRecovered', ?2, ?3)",
                    params![
                        host_id,
                        now,
                        serde_json::json!({"rule_id": rule_id, "rule_name": rule_name, "value": value}).to_string()
                    ],
                )?;
                let payload = serde_json::json!({
                    "host": host_name,
                    "rule": rule_name,
                    "rule_id": rule_id,
                    "value": value,
                    "severity": severity,
                    "event": "AlertRecovered",
                    "ts": now,
                });
                let enqueued = enqueue_outbox(
                    &tx,
                    &format!("alert-recover:{rule_id}:{host_id}:{now}"),
                    channels,
                    "AlertRecovered",
                    &payload,
                    now,
                )?;
                if enqueued > 0 {
                    tx.execute(
                        "UPDATE alert_state SET last_notified_at=?3 WHERE rule_id=?1 AND host_id=?2",
                        params![rule_id, host_id, now],
                    )?;
                }
                report.outbox_enqueued += enqueued;
            }
            Action::CancelPending { rule_id, host_id } => {
                upsert_state_inactive(&tx, *rule_id, *host_id, now)?;
                insert_transition(
                    &tx,
                    *rule_id,
                    *host_id,
                    now,
                    "pending",
                    "inactive",
                    "pending_cancelled",
                    "",
                )?;
                report.transitions += 1;
            }
            Action::ProbePending {
                rule_id,
                probe_id,
                value,
                ..
            } => {
                upsert_probe_state(
                    &tx,
                    *rule_id,
                    probe_id,
                    Some(Phase::Pending),
                    Some(now),
                    None,
                    Some(*value),
                    now,
                    None,
                )?;
                insert_probe_transition(&tx, *rule_id, probe_id, now, "inactive", "pending", "pending", "")?;
                report.transitions += 1;
            }
            Action::ProbeFire {
                rule_id,
                rule_name,
                severity,
                probe_id,
                value,
                channels,
            } => {
                let flapping = probe_transition_count(&tx, *rule_id, probe_id, now - cfg.flapping_window_secs)?;
                upsert_probe_state(
                    &tx,
                    *rule_id,
                    probe_id,
                    Some(Phase::Firing),
                    None,
                    Some(now),
                    Some(*value),
                    now,
                    Some(flapping),
                )?;
                insert_probe_transition(&tx, *rule_id, probe_id, now, "pending", "firing", "fired", "")?;
                report.transitions += 1;
                let detail = serde_json::json!({
                    "rule_id": rule_id,
                    "rule_name": rule_name,
                    "value": value,
                    "severity": severity,
                    "probe_id": probe_id,
                });
                tx.execute(
                    "INSERT INTO alerts(host_id, kind, ts, detail_json) VALUES(NULL, 'Alert', ?1, ?2)",
                    params![now, detail.to_string()],
                )?;
                if open_probe_incident(&tx, *rule_id, probe_id)?.is_none() {
                    let meta: Option<(String, String)> = tx
                        .query_row("SELECT kind, target FROM probes WHERE id=?1", [probe_id], |r| {
                            Ok((r.get(0)?, r.get(1)?))
                        })
                        .optional()?;
                    let meta_json = match meta {
                        Some((kind, target)) => {
                            serde_json::json!({"probe_id": probe_id, "kind": kind, "target": target})
                        }
                        None => serde_json::json!({"probe_id": probe_id}),
                    };
                    tx.execute(
                        "INSERT INTO incidents(host_id, host_name, host_meta_json, kind, severity, started_at, rule_id, detail_json)
                         VALUES(NULL, ?1, ?2, 'Alert', ?3, ?4, ?5, ?6)",
                        params![
                            probe_id,
                            meta_json.to_string(),
                            severity,
                            now,
                            rule_id,
                            detail.to_string()
                        ],
                    )?;
                    report.incidents_opened += 1;
                }
                let payload = serde_json::json!({
                    "probe": probe_id,
                    "rule": rule_name,
                    "rule_id": rule_id,
                    "value": value,
                    "severity": severity,
                    "event": "AlertTriggered",
                    "ts": now,
                });
                let enqueued = enqueue_outbox(
                    &tx,
                    &format!("probe-alert:{rule_id}:{probe_id}:{now}"),
                    channels,
                    "AlertTriggered",
                    &payload,
                    now,
                )?;
                if enqueued > 0 {
                    tx.execute(
                        "UPDATE probe_alert_state SET last_notified_at=?3 WHERE rule_id=?1 AND probe_id=?2",
                        params![rule_id, probe_id, now],
                    )?;
                }
                report.outbox_enqueued += enqueued;
            }
            Action::ProbeRecover {
                rule_id,
                rule_name,
                severity,
                probe_id,
                value,
                channels,
            } => {
                upsert_probe_state_cooldown(&tx, *rule_id, probe_id, Some(*value), now, now + cfg.cooldown_secs)?;
                insert_probe_transition(&tx, *rule_id, probe_id, now, "firing", "inactive", "recovered", "")?;
                report.transitions += 1;
                report.incidents_closed += close_probe_incidents(&tx, *rule_id, probe_id, now)?;
                tx.execute(
                    "INSERT INTO alerts(host_id, kind, ts, detail_json) VALUES(NULL, 'AlertRecovered', ?1, ?2)",
                    params![
                        now,
                        serde_json::json!({
                            "rule_id": rule_id,
                            "rule_name": rule_name,
                            "probe_id": probe_id,
                            "value": value
                        })
                        .to_string()
                    ],
                )?;
                let payload = serde_json::json!({
                    "probe": probe_id,
                    "rule": rule_name,
                    "rule_id": rule_id,
                    "value": value,
                    "severity": severity,
                    "event": "AlertRecovered",
                    "ts": now,
                });
                let enqueued = enqueue_outbox(
                    &tx,
                    &format!("probe-alert-recover:{rule_id}:{probe_id}:{now}"),
                    channels,
                    "AlertRecovered",
                    &payload,
                    now,
                )?;
                if enqueued > 0 {
                    tx.execute(
                        "UPDATE probe_alert_state SET last_notified_at=?3 WHERE rule_id=?1 AND probe_id=?2",
                        params![rule_id, probe_id, now],
                    )?;
                }
                report.outbox_enqueued += enqueued;
            }
            Action::ProbeCancelPending { rule_id, probe_id } => {
                upsert_probe_state_inactive(&tx, *rule_id, probe_id, now)?;
                insert_probe_transition(
                    &tx,
                    *rule_id,
                    probe_id,
                    now,
                    "pending",
                    "inactive",
                    "pending_cancelled",
                    "",
                )?;
                report.transitions += 1;
            }
            Action::Down {
                host_id,
                host_name,
                last_seen,
            } => {
                tx.execute(
                    "INSERT INTO alerts(host_id, kind, ts, detail_json) VALUES(?1, 'NodeDown', ?2, ?3)",
                    params![host_id, now, serde_json::json!({"last_seen": last_seen}).to_string()],
                )?;
                if open_incident(&tx, *host_id, None, "NodeDown")?.is_none() {
                    let meta = host_meta(&tx, *host_id)?;
                    tx.execute(
                        "INSERT INTO incidents(host_id, host_name, host_meta_json, kind, severity, started_at, detail_json)
                         VALUES(?1,?2,?3,'NodeDown','critical',?4,?5)",
                        params![
                            host_id,
                            host_name,
                            meta.to_string(),
                            now,
                            serde_json::json!({"last_seen": last_seen}).to_string()
                        ],
                    )?;
                    report.incidents_opened += 1;
                }
            }
            Action::Up { host_id, host_name } => {
                let closed = tx.execute(
                    "UPDATE incidents SET ended_at=?2 WHERE host_id=?1 AND kind='NodeDown' AND ended_at IS NULL",
                    params![host_id, now],
                )?;
                if closed > 0 {
                    report.incidents_closed += closed;
                    tx.execute(
                        "INSERT INTO alerts(host_id, kind, ts, detail_json) VALUES(?1, 'NodeUp', ?2, ?3)",
                        params![host_id, now, serde_json::json!({"host": host_name}).to_string()],
                    )?;
                }
            }
        }
    }
    tx.commit()?;
    Ok(report)
}

fn open_probe_incident(conn: &Connection, rule_id: i64, probe_id: &str) -> Result<Option<i64>> {
    Ok(conn
        .query_row(
            "SELECT id FROM incidents WHERE host_id IS NULL AND host_name=?1 AND rule_id=?2 \
             AND kind='Alert' AND ended_at IS NULL LIMIT 1",
            params![probe_id, rule_id],
            |r| r.get(0),
        )
        .optional()?)
}

fn close_probe_incidents(conn: &Connection, rule_id: i64, probe_id: &str, now: i64) -> Result<usize> {
    Ok(conn.execute(
        "UPDATE incidents SET ended_at=?3 WHERE host_id IS NULL AND host_name=?1 AND rule_id=?2 \
         AND kind='Alert' AND ended_at IS NULL",
        params![probe_id, rule_id, now],
    )?)
}

fn probe_transition_count(conn: &Connection, rule_id: i64, probe_id: &str, since: i64) -> Result<i64> {
    Ok(conn.query_row(
        "SELECT COUNT(*) FROM probe_alert_transitions WHERE rule_id=?1 AND probe_id=?2 AND ts>=?3",
        params![rule_id, probe_id, since],
        |r| r.get(0),
    )?)
}

#[allow(clippy::too_many_arguments)]
fn insert_probe_transition(
    conn: &Connection,
    rule_id: i64,
    probe_id: &str,
    ts: i64,
    from: &str,
    to: &str,
    event: &str,
    reason: &str,
) -> Result<()> {
    conn.execute(
        "INSERT INTO probe_alert_transitions(rule_id, probe_id, ts, from_phase, to_phase, event, reason)
         VALUES(?1,?2,?3,?4,?5,?6,?7)",
        params![rule_id, probe_id, ts, from, to, event, reason],
    )?;
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn upsert_probe_state(
    conn: &Connection,
    rule_id: i64,
    probe_id: &str,
    phase: Option<Phase>,
    condition_since: Option<i64>,
    fired_at: Option<i64>,
    last_value: Option<f64>,
    now: i64,
    flapping_count: Option<i64>,
) -> Result<()> {
    conn.execute(
        "INSERT INTO probe_alert_state(rule_id, probe_id, phase, condition_since, fired_at, last_transition_at,
            last_notified_at, cooldown_until, flapping_count, last_value, last_eval_ts)
         VALUES(?1,?2,?3,?4,?5,?6,NULL,NULL,?7,?8,?9)
         ON CONFLICT(rule_id, probe_id) DO UPDATE SET
            phase=excluded.phase,
            condition_since=excluded.condition_since,
            fired_at=COALESCE(excluded.fired_at, probe_alert_state.fired_at),
            last_transition_at=excluded.last_transition_at,
            flapping_count=COALESCE(excluded.flapping_count, probe_alert_state.flapping_count),
            last_value=excluded.last_value,
            last_eval_ts=excluded.last_eval_ts",
        params![
            rule_id,
            probe_id,
            phase.map(|p| p.as_str()).unwrap_or("inactive"),
            condition_since,
            fired_at,
            now,
            flapping_count,
            last_value,
            now
        ],
    )?;
    Ok(())
}

fn upsert_probe_state_cooldown(
    conn: &Connection,
    rule_id: i64,
    probe_id: &str,
    last_value: Option<f64>,
    now: i64,
    cooldown_until: i64,
) -> Result<()> {
    conn.execute(
        "INSERT INTO probe_alert_state(rule_id, probe_id, phase, condition_since, fired_at, last_transition_at,
            last_notified_at, cooldown_until, flapping_count, last_value, last_eval_ts)
         VALUES(?1,?2,'inactive',NULL,NULL,?3,NULL,?4,0,?5,?3)
         ON CONFLICT(rule_id, probe_id) DO UPDATE SET
            phase='inactive',
            condition_since=NULL,
            fired_at=NULL,
            last_transition_at=excluded.last_transition_at,
            cooldown_until=excluded.cooldown_until,
            last_value=excluded.last_value,
            last_eval_ts=excluded.last_eval_ts",
        params![rule_id, probe_id, now, cooldown_until, last_value],
    )?;
    Ok(())
}

fn upsert_probe_state_inactive(conn: &Connection, rule_id: i64, probe_id: &str, now: i64) -> Result<()> {
    conn.execute(
        "INSERT INTO probe_alert_state(rule_id, probe_id, phase, condition_since, last_transition_at, last_eval_ts)
         VALUES(?1,?2,'inactive',NULL,?3,?3)
         ON CONFLICT(rule_id, probe_id) DO UPDATE SET
            phase='inactive', condition_since=NULL, last_transition_at=excluded.last_transition_at,
            last_eval_ts=excluded.last_eval_ts",
        params![rule_id, probe_id, now],
    )?;
    Ok(())
}

fn host_meta(conn: &Connection, host_id: i64) -> Result<serde_json::Value> {
    let meta: Option<String> = conn
        .query_row("SELECT meta_json FROM hosts WHERE id=?1", [host_id], |r| r.get(0))
        .optional()?;
    Ok(meta
        .and_then(|s| serde_json::from_str(&s).ok())
        .unwrap_or(serde_json::Value::Null))
}

fn open_incident(conn: &Connection, host_id: i64, rule_id: Option<i64>, kind: &str) -> Result<Option<i64>> {
    let id = match rule_id {
        Some(rule) => conn
            .query_row(
                "SELECT id FROM incidents WHERE host_id=?1 AND rule_id=?2 AND kind=?3 AND ended_at IS NULL LIMIT 1",
                params![host_id, rule, kind],
                |r| r.get(0),
            )
            .optional()?,
        None => conn
            .query_row(
                "SELECT id FROM incidents WHERE host_id=?1 AND kind=?2 AND ended_at IS NULL LIMIT 1",
                params![host_id, kind],
                |r| r.get(0),
            )
            .optional()?,
    };
    Ok(id)
}

fn close_incidents(conn: &Connection, host_id: i64, rule_id: Option<i64>, kind: &str, now: i64) -> Result<usize> {
    let n = match rule_id {
        Some(rule) => conn.execute(
            "UPDATE incidents SET ended_at=?3 WHERE host_id=?1 AND rule_id=?2 AND kind=?4 AND ended_at IS NULL",
            params![host_id, rule, now, kind],
        )?,
        None => conn.execute(
            "UPDATE incidents SET ended_at=?2 WHERE host_id=?1 AND kind=?3 AND ended_at IS NULL",
            params![host_id, now, kind],
        )?,
    };
    Ok(n)
}

fn transition_count(conn: &Connection, rule_id: i64, host_id: i64, since: i64) -> Result<i64> {
    Ok(conn.query_row(
        "SELECT COUNT(*) FROM alert_transitions WHERE rule_id=?1 AND host_id=?2 AND ts>=?3",
        params![rule_id, host_id, since],
        |r| r.get(0),
    )?)
}

#[allow(clippy::too_many_arguments)]
fn insert_transition(
    conn: &Connection,
    rule_id: i64,
    host_id: i64,
    ts: i64,
    from: &str,
    to: &str,
    event: &str,
    reason: &str,
) -> Result<()> {
    conn.execute(
        "INSERT INTO alert_transitions(rule_id, host_id, ts, from_phase, to_phase, event, reason)
         VALUES(?1,?2,?3,?4,?5,?6,?7)",
        params![rule_id, host_id, ts, from, to, event, reason],
    )?;
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn upsert_state(
    conn: &Connection,
    rule_id: i64,
    host_id: i64,
    phase: Option<Phase>,
    condition_since: Option<i64>,
    fired_at: Option<i64>,
    last_value: Option<f64>,
    now: i64,
    flapping_count: Option<i64>,
) -> Result<()> {
    conn.execute(
        "INSERT INTO alert_state(rule_id, host_id, phase, condition_since, fired_at, last_transition_at,
            last_notified_at, cooldown_until, flapping_count, last_value, last_eval_ts)
         VALUES(?1,?2,?3,?4,?5,?6,NULL,NULL,?7,?8,?9)
         ON CONFLICT(rule_id, host_id) DO UPDATE SET
            phase=excluded.phase,
            condition_since=excluded.condition_since,
            fired_at=COALESCE(excluded.fired_at, alert_state.fired_at),
            last_transition_at=excluded.last_transition_at,
            flapping_count=COALESCE(excluded.flapping_count, alert_state.flapping_count),
            last_value=excluded.last_value,
            last_eval_ts=excluded.last_eval_ts",
        params![
            rule_id,
            host_id,
            phase.map(|p| p.as_str()).unwrap_or("inactive"),
            condition_since,
            fired_at,
            now,
            flapping_count,
            last_value,
            now
        ],
    )?;
    Ok(())
}

fn upsert_state_cooldown(
    conn: &Connection,
    rule_id: i64,
    host_id: i64,
    last_value: Option<f64>,
    now: i64,
    cooldown_until: i64,
) -> Result<()> {
    conn.execute(
        "INSERT INTO alert_state(rule_id, host_id, phase, condition_since, fired_at, last_transition_at,
            last_notified_at, cooldown_until, flapping_count, last_value, last_eval_ts)
         VALUES(?1,?2,'inactive',NULL,NULL,?3,NULL,?4,0,?5,?3)
         ON CONFLICT(rule_id, host_id) DO UPDATE SET
            phase='inactive',
            condition_since=NULL,
            fired_at=NULL,
            last_transition_at=excluded.last_transition_at,
            cooldown_until=excluded.cooldown_until,
            last_value=excluded.last_value,
            last_eval_ts=excluded.last_eval_ts",
        params![rule_id, host_id, now, cooldown_until, last_value],
    )?;
    Ok(())
}

fn upsert_state_inactive(conn: &Connection, rule_id: i64, host_id: i64, now: i64) -> Result<()> {
    conn.execute(
        "INSERT INTO alert_state(rule_id, host_id, phase, condition_since, last_transition_at, last_eval_ts)
         VALUES(?1,?2,'inactive',NULL,?3,?3)
         ON CONFLICT(rule_id, host_id) DO UPDATE SET
            phase='inactive', condition_since=NULL, last_transition_at=excluded.last_transition_at,
            last_eval_ts=excluded.last_eval_ts",
        params![rule_id, host_id, now],
    )?;
    Ok(())
}

pub fn enqueue_outbox(
    conn: &Connection,
    idempotency: &str,
    channels: &[String],
    event: &str,
    payload: &serde_json::Value,
    now: i64,
) -> Result<usize> {
    let mut n = 0;
    for ch in channels {
        n += conn.execute(
            "INSERT INTO notification_outbox(idempotency, channel, event, payload_json, status,
                attempts, next_attempt_at, created_at)
             VALUES(?1,?2,?3,?4,'pending',0,?5,?5)
             ON CONFLICT(idempotency, channel) DO NOTHING",
            params![idempotency, ch, event, payload.to_string(), now],
        )?;
    }
    Ok(n)
}
