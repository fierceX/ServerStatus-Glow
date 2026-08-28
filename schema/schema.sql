-- ServerStatus-Glow 初始 Schema v1
-- 依据 docs/REFACTOR_DESIGN.md §5.2（可执行草案，逐字执行）
-- 所有时间为 UTC 秒；每个连接初始化执行 PRAGMA (见 server-core storage)。

CREATE TABLE hosts (
  id         INTEGER PRIMARY KEY,
  name       TEXT NOT NULL UNIQUE,
  alias      TEXT NOT NULL DEFAULT '',
  group_id   TEXT NOT NULL DEFAULT '',
  meta_json  TEXT NOT NULL DEFAULT '{}',      -- labels/location/type/weight/notify
  created_at INTEGER NOT NULL,
  updated_at INTEGER NOT NULL
);

CREATE TABLE host_credentials (
  id               INTEGER PRIMARY KEY,   -- 独立凭证 ID：一个主机可同时有旧/新 key（轮换窗口）
  host_id          INTEGER NOT NULL REFERENCES hosts(id) ON DELETE CASCADE,
  key_id           TEXT NOT NULL,         -- 签名头携带；轮换时新增一条，旧 key 保留至 expires_at
  secret_ciphertext BLOB,                 -- 方案A：secrets 文件 master key 加密的密钥（AES-GCM）
  -- 方案B（不存实际密钥）：secret_ciphertext 置空，运行期由 master_key + host_id/key_id 确定性派生
  seq_last         INTEGER NOT NULL DEFAULT 0,  -- 防重放：**该凭证**已接受的最大 sample_seq
  created_at       INTEGER NOT NULL,
  expires_at       INTEGER,               -- 轮换窗口内新旧 key 同时有效
  revoked_at       INTEGER,
  UNIQUE(host_id, key_id)
);

CREATE TABLE stats_raw (
  host_id        INTEGER NOT NULL REFERENCES hosts(id) ON DELETE CASCADE,
  ts             INTEGER NOT NULL,             -- UTC 秒
  seq            INTEGER NOT NULL CHECK(seq > 0),  -- 客户端单调序号（防重放/去重），必须 >0
  cpu            REAL,
  load_1         REAL,
  load_5         REAL,
  load_15        REAL,
  memory_total   INTEGER, memory_used INTEGER,
  swap_total     INTEGER, swap_used INTEGER,
  network_in     INTEGER, network_out INTEGER,
  network_rx     INTEGER, network_tx INTEGER,  -- 瞬时速度 B/s
  online4        INTEGER, online6 INTEGER,
  tcp_estab      INTEGER, udp INTEGER, process INTEGER, thread INTEGER,
  PRIMARY KEY (host_id, ts)
) WITHOUT ROWID;

CREATE TABLE disk_snapshots (
  host_id    INTEGER NOT NULL REFERENCES hosts(id) ON DELETE CASCADE,
  ts         INTEGER NOT NULL,
  mount      TEXT NOT NULL,
  fs         TEXT NOT NULL,
  total      INTEGER, used INTEGER, free INTEGER,
  PRIMARY KEY (host_id, ts, mount)
) WITHOUT ROWID;

CREATE TABLE net_quality (
  host_id   INTEGER NOT NULL REFERENCES hosts(id) ON DELETE CASCADE,
  ts        INTEGER NOT NULL,
  carrier   TEXT NOT NULL,      -- 'cu' | 'ct' | 'cm'
  latency_ms REAL, loss_rate REAL,
  PRIMARY KEY (host_id, ts, carrier)
) WITHOUT ROWID;

CREATE TABLE agg_stats (
  host_id INTEGER NOT NULL REFERENCES hosts(id) ON DELETE CASCADE,
  bucket_ts INTEGER NOT NULL,
  granularity INTEGER NOT NULL, -- 60/300/1800/3600/86400
  cpu_avg REAL, cpu_max REAL,
  mem_avg INTEGER, mem_max INTEGER,
  net_in_avg REAL, net_in_max REAL, net_out_avg REAL, net_out_max REAL,
  net_in_delta REAL, net_out_delta REAL,   -- 周期流量差值（聚合新增）
  online_ratio REAL,
  PRIMARY KEY (host_id, bucket_ts, granularity)
) WITHOUT ROWID;

CREATE TABLE alerts (
  id INTEGER PRIMARY KEY,
  host_id INTEGER REFERENCES hosts(id) ON DELETE SET NULL, kind TEXT NOT NULL,   -- NodeUp/NodeDown/Custom
  ts INTEGER NOT NULL,
  detail_json TEXT NOT NULL DEFAULT '{}',
  ai_summary TEXT                        -- 可选：glow-ai 生成
);

CREATE TABLE alert_rules (
  id INTEGER PRIMARY KEY,
  name TEXT NOT NULL UNIQUE,
  metric TEXT NOT NULL,               -- cpu/memory/swap/disk/network_speed/ping_loss/online/probe/custom:*
  op TEXT NOT NULL,                   -- > >= < <= ==
  threshold REAL NOT NULL,
  duration_secs INTEGER NOT NULL DEFAULT 0,
  severity TEXT NOT NULL DEFAULT 'warning',  -- info/warning/critical
  enabled INTEGER NOT NULL DEFAULT 1,
  host_scope TEXT NOT NULL DEFAULT '*',      -- '*' 或 host name / 标签表达式
  notify_channels TEXT NOT NULL DEFAULT '{}',
  updated_at INTEGER NOT NULL
);

CREATE TABLE silences (
  id INTEGER PRIMARY KEY,
  scope TEXT NOT NULL,                -- host:<name> | rule:<id> | label:<k=v> | all
  starts_at INTEGER NOT NULL,
  ends_at INTEGER NOT NULL,
  reason TEXT NOT NULL DEFAULT '',
  created_by TEXT NOT NULL DEFAULT ''
);

CREATE TABLE alert_state (
  rule_id INTEGER NOT NULL REFERENCES alert_rules(id) ON DELETE CASCADE,
  host_id INTEGER NOT NULL REFERENCES hosts(id) ON DELETE CASCADE,
  phase          TEXT NOT NULL DEFAULT 'inactive',  -- inactive/pending/firing（持续稳定态）
  condition_since INTEGER,               -- 条件满足起始；重启后可恢复“已持续 4 分钟”
  fired_at       INTEGER,
  last_transition_at INTEGER,
  last_notified_at INTEGER,              -- 冷却/去重依据
  cooldown_until  INTEGER,
  flapping_count INTEGER NOT NULL DEFAULT 0,  -- 滑动窗口内转换次数
  last_value REAL, last_eval_ts INTEGER,
  PRIMARY KEY (rule_id, host_id)
) WITHOUT ROWID;

CREATE TABLE alert_transitions (
  id INTEGER PRIMARY KEY,
  rule_id INTEGER NOT NULL REFERENCES alert_rules(id) ON DELETE CASCADE,
  host_id INTEGER NOT NULL REFERENCES hosts(id) ON DELETE CASCADE,
  ts INTEGER NOT NULL,
  from_phase TEXT NOT NULL,
  to_phase TEXT NOT NULL,                 -- 例: firing → inactive（恢复时）
  event TEXT NOT NULL DEFAULT '',         -- 'fired'/'recovered'/'pending'，语义明确
  reason TEXT NOT NULL DEFAULT ''
) WITHOUT ROWID;

CREATE TABLE incidents (
  id INTEGER PRIMARY KEY,
  host_id INTEGER REFERENCES hosts(id) ON DELETE SET NULL,
  host_name      TEXT NOT NULL DEFAULT '',     -- 审计快照：删除主机后仍可读
  host_meta_json TEXT NOT NULL DEFAULT '{}',   -- alias/labels/location 快照
  kind TEXT NOT NULL,                 -- NodeDown/Alert/Maintenance
  severity TEXT NOT NULL DEFAULT 'warning',
  started_at INTEGER NOT NULL,
  ended_at INTEGER,
  rule_id INTEGER REFERENCES alert_rules(id) ON DELETE SET NULL,
  detail_json TEXT NOT NULL DEFAULT '{}',
  ai_summary TEXT
);

CREATE TABLE maintenance_windows (
  id INTEGER PRIMARY KEY,
  scope TEXT NOT NULL,                -- host:<name> | group:<gid> | all
  starts_at INTEGER NOT NULL,
  ends_at INTEGER NOT NULL,
  reason TEXT NOT NULL DEFAULT '',
  created_by TEXT NOT NULL DEFAULT ''
);

CREATE TABLE probes (
  id           TEXT PRIMARY KEY,       -- 稳定标识，如 tcp-h1-ssh
  kind         TEXT NOT NULL,          -- tcp/http/ssl/dns/custom
  target       TEXT NOT NULL,          -- host:port / url / domain
  interval_secs INTEGER NOT NULL DEFAULT 60,
  timeout_ms   INTEGER NOT NULL DEFAULT 5000,
  enabled      INTEGER NOT NULL DEFAULT 1,
  labels       TEXT NOT NULL DEFAULT '',
  rule_binding TEXT NOT NULL DEFAULT '',  -- 关联告警规则表达式
  updated_at   INTEGER NOT NULL
);

CREATE TABLE probe_results (
  id INTEGER PRIMARY KEY,
  probe_id TEXT NOT NULL REFERENCES probes(id) ON DELETE CASCADE,
  ts INTEGER NOT NULL,
  ok INTEGER NOT NULL,
  latency_ms REAL,
  status_code INTEGER,
  detail_json TEXT NOT NULL DEFAULT '{}',
  UNIQUE(probe_id, ts)
);

CREATE TABLE notification_outbox (
  id           INTEGER PRIMARY KEY,
  idempotency  TEXT NOT NULL,          -- 如 alert:<rule>:<host>:<fired_at>
  channel      TEXT NOT NULL,
  event        TEXT NOT NULL,         -- NodeUp/NodeDown/AlertTriggered/AlertRecovered
  payload_json TEXT NOT NULL DEFAULT '{}',
  status       TEXT NOT NULL DEFAULT 'pending',  -- pending/ok/failed
  attempts     INTEGER NOT NULL DEFAULT 0,
  next_attempt_at INTEGER NOT NULL DEFAULT 0,
  created_at   INTEGER NOT NULL,
  completed_at INTEGER,
  UNIQUE(idempotency, channel)        -- 同一事件多渠道各自成行，不冲突
);

CREATE TABLE agg_disk_stats (
  host_id     INTEGER NOT NULL REFERENCES hosts(id) ON DELETE CASCADE,
  bucket_ts   INTEGER NOT NULL,
  granularity INTEGER NOT NULL,
  mount       TEXT NOT NULL,
  total_avg   INTEGER, used_avg INTEGER,
  PRIMARY KEY (host_id, bucket_ts, granularity, mount)
) WITHOUT ROWID;

CREATE TABLE agg_net_quality (
  host_id     INTEGER NOT NULL REFERENCES hosts(id) ON DELETE CASCADE,
  bucket_ts   INTEGER NOT NULL,
  granularity INTEGER NOT NULL,
  carrier     TEXT NOT NULL,
  latency_avg REAL, latency_max REAL, loss_avg REAL,
  PRIMARY KEY (host_id, bucket_ts, granularity, carrier)
) WITHOUT ROWID;

CREATE TABLE custom_metrics_raw (
  host_id INTEGER NOT NULL REFERENCES hosts(id) ON DELETE CASCADE,
  ts      INTEGER NOT NULL,
  key     TEXT NOT NULL,
  value   REAL,
  PRIMARY KEY (host_id, ts, key)
) WITHOUT ROWID;

CREATE TABLE agg_custom_metrics (
  host_id     INTEGER NOT NULL REFERENCES hosts(id) ON DELETE CASCADE,
  bucket_ts   INTEGER NOT NULL,
  granularity INTEGER NOT NULL,
  key         TEXT NOT NULL,
  avg_value   REAL, max_value REAL,
  PRIMARY KEY (host_id, bucket_ts, granularity, key)
) WITHOUT ROWID;

CREATE TABLE notification_log (
  id INTEGER PRIMARY KEY,
  channel TEXT NOT NULL,
  event TEXT NOT NULL,
  host_id INTEGER,
  ts INTEGER NOT NULL,
  success INTEGER NOT NULL,
  error TEXT
);

CREATE TABLE users (
  id INTEGER PRIMARY KEY,
  username TEXT NOT NULL UNIQUE,
  password_hash TEXT NOT NULL,
  role TEXT NOT NULL DEFAULT 'admin', -- admin/viewer
  api_key_hash TEXT,
  group_scope TEXT NOT NULL DEFAULT '',
  created_at INTEGER NOT NULL
);

CREATE TABLE audit_log (
  id INTEGER PRIMARY KEY,
  actor TEXT NOT NULL,
  action TEXT NOT NULL,
  target TEXT NOT NULL DEFAULT '',
  detail_json TEXT NOT NULL DEFAULT '{}',
  ts INTEGER NOT NULL
);

-- 查询/清理/消费索引（Schema 承诺，必须存在）
CREATE UNIQUE INDEX uq_stats_raw_host_seq ON stats_raw(host_id, seq);
CREATE INDEX idx_stats_raw_ts ON stats_raw(ts);
CREATE INDEX idx_disk_snapshots_host_ts ON disk_snapshots(host_id, ts);
CREATE INDEX idx_disk_snapshots_ts ON disk_snapshots(ts);
CREATE INDEX idx_net_quality_host_ts ON net_quality(host_id, ts);
CREATE INDEX idx_probe_results_ts ON probe_results(ts);
CREATE INDEX idx_agg_stats_bucket ON agg_stats(bucket_ts, granularity);
CREATE INDEX idx_agg_disk_bucket ON agg_disk_stats(bucket_ts, granularity);
CREATE INDEX idx_agg_net_bucket ON agg_net_quality(bucket_ts, granularity);
CREATE INDEX idx_custom_raw_host_ts ON custom_metrics_raw(host_id, ts);
CREATE INDEX idx_custom_raw_ts ON custom_metrics_raw(ts);
CREATE INDEX idx_custom_agg_bucket ON agg_custom_metrics(bucket_ts, granularity);
CREATE INDEX idx_outbox_consume ON notification_outbox(status, next_attempt_at);
CREATE INDEX idx_incidents_host_time ON incidents(host_id, started_at);
CREATE INDEX idx_alerts_host_time ON alerts(host_id, ts);
CREATE INDEX idx_alert_transitions_time ON alert_transitions(host_id, ts);
CREATE INDEX idx_notification_log_time ON notification_log(ts);
CREATE INDEX idx_audit_log_time ON audit_log(ts);

PRAGMA user_version = 1;  -- 初始 schema 版本；后续演进用 user_version 迁移

-- 级联策略：stats_raw/disk_snapshots/net_quality/agg_*/custom_metrics 随 hosts 删除级联；
-- alerts/incidents 保留审计（host_id SET NULL + incidents 保留 host_name/host_meta_json 快照）；
-- outbox 独立于业务表，按 (idempotency, channel) 消费；至少一次投递语义，允许极端情况下重复。
