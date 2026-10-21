-- 迁移 v3 → v4：vnStat 月度流量（可选模式）
-- 设计要点：
-- * 月流量由客户端 vnStat 提供，服务端**不**再对 `network_in/out`（自开机累计）做 MAX/SUM 派生展示值；
-- * 按 (host, month, iface) 幂等 upsert，避免在每个 raw 行重复存大字段；
-- * 表随 hosts 删除级联；不参与 raw/agg 保留期清理（按月保留，数据量极小）。

CREATE TABLE vnstat_monthly (
  host_id    INTEGER NOT NULL REFERENCES hosts(id) ON DELETE CASCADE,
  month      TEXT NOT NULL,              -- "YYYY-MM"
  iface      TEXT NOT NULL DEFAULT 'all',
  rx_bytes   INTEGER NOT NULL DEFAULT 0,  -- 当月累计下行
  tx_bytes   INTEGER NOT NULL DEFAULT 0,  -- 当月累计上行
  collected_at INTEGER NOT NULL,          -- 客户端取值时间（UTC 秒）
  updated_at INTEGER NOT NULL,
  PRIMARY KEY (host_id, month, iface)
) WITHOUT ROWID;

CREATE INDEX idx_vnstat_monthly_host_updated ON vnstat_monthly(host_id, updated_at);

PRAGMA user_version = 4;
