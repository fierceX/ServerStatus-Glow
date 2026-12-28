-- 迁移 v4 → v5：外部探测告警状态（探测无 host_id，独立于主机 alert_state）
-- 规则 metric=probe_ok|probe_latency_ms，host_scope 使用 probe:<id> 或 *；
-- 状态机字段与 alert_state 对齐（pending/firing/cooldown/flapping）。

CREATE TABLE probe_alert_state (
  rule_id INTEGER NOT NULL REFERENCES alert_rules(id) ON DELETE CASCADE,
  probe_id TEXT NOT NULL REFERENCES probes(id) ON DELETE CASCADE,
  phase TEXT NOT NULL DEFAULT 'inactive',
  condition_since INTEGER,
  fired_at INTEGER,
  last_transition_at INTEGER,
  last_notified_at INTEGER,
  cooldown_until INTEGER,
  flapping_count INTEGER NOT NULL DEFAULT 0,
  last_value REAL,
  last_eval_ts INTEGER,
  PRIMARY KEY (rule_id, probe_id)
) WITHOUT ROWID;

CREATE TABLE probe_alert_transitions (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  rule_id INTEGER NOT NULL REFERENCES alert_rules(id) ON DELETE CASCADE,
  probe_id TEXT NOT NULL REFERENCES probes(id) ON DELETE CASCADE,
  ts INTEGER NOT NULL,
  from_phase TEXT NOT NULL,
  to_phase TEXT NOT NULL,
  event TEXT NOT NULL DEFAULT '',
  reason TEXT NOT NULL DEFAULT ''
);

CREATE INDEX idx_probe_alert_transitions_time ON probe_alert_transitions(probe_id, ts);

PRAGMA user_version = 5;
