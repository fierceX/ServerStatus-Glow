-- 迁移 v2 → v3：修复 alert_transitions 主键
-- v1 把 alert_transitions 定义为 WITHOUT ROWID + `id INTEGER PRIMARY KEY`，
-- 这种组合不会自增，任何 INSERT 都会因 id NOT NULL 失败（M3 引擎实测发现）。
-- 修复方式：重建为普通 rowid 表（id INTEGER PRIMARY KEY AUTOINCREMENT），保留原有索引。

CREATE TABLE alert_transitions_new (
  id         INTEGER PRIMARY KEY AUTOINCREMENT,
  rule_id    INTEGER NOT NULL REFERENCES alert_rules(id) ON DELETE CASCADE,
  host_id    INTEGER NOT NULL REFERENCES hosts(id) ON DELETE CASCADE,
  ts         INTEGER NOT NULL,
  from_phase TEXT NOT NULL,
  to_phase   TEXT NOT NULL,
  event      TEXT NOT NULL DEFAULT '',
  reason     TEXT NOT NULL DEFAULT ''
);

INSERT INTO alert_transitions_new (id, rule_id, host_id, ts, from_phase, to_phase, event, reason)
  SELECT id, rule_id, host_id, ts, from_phase, to_phase, event, reason FROM alert_transitions;

DROP TABLE alert_transitions;
ALTER TABLE alert_transitions_new RENAME TO alert_transitions;
CREATE INDEX idx_alert_transitions_time ON alert_transitions(host_id, ts);

PRAGMA user_version = 3;
