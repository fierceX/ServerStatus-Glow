//! 保留期清理（设计 §5.3）：**清理必须分批**，禁止在 writer 内做大范围扫描。
//!
//! 每批最多删除 `batch` 行/表，调用方按批循环直到返回 0；因此每次 writer 持有写锁的时间
//! 有上界（约 8 表 × batch 行），不会阻塞 `/report` 的长事务。
//!
//! 表均为 `WITHOUT ROWID`，因此用**主键 row-value 子查询 + LIMIT** 分页（SQLite ≥ 3.15）。

use crate::error::Result;

/// 单表单批默认删除行数。
pub const BATCH_ROWS: usize = 1000;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct CleanupReport {
    pub raw_rows: usize,
    pub agg_rows: usize,
}

impl CleanupReport {
    pub fn total(&self) -> usize {
        self.raw_rows + self.agg_rows
    }
}

/// 删除一批过期数据（raw 四表 + agg 四表），返回实际删除行数。
pub fn cleanup_batch(
    conn: &rusqlite::Connection,
    raw_cutoff: i64,
    agg_cutoff: i64,
    batch: usize,
) -> Result<CleanupReport> {
    let limit = batch.max(1) as i64;
    let mut report = CleanupReport::default();

    // ---- raw ----
    report.raw_rows += conn.execute(
        "DELETE FROM stats_raw WHERE (host_id, ts) IN \
            (SELECT host_id, ts FROM stats_raw WHERE ts < ?1 ORDER BY ts LIMIT ?2)",
        rusqlite::params![raw_cutoff, limit],
    )?;
    report.raw_rows += conn.execute(
        "DELETE FROM disk_snapshots WHERE (host_id, ts, mount) IN \
            (SELECT host_id, ts, mount FROM disk_snapshots WHERE ts < ?1 ORDER BY ts LIMIT ?2)",
        rusqlite::params![raw_cutoff, limit],
    )?;
    report.raw_rows += conn.execute(
        "DELETE FROM net_quality WHERE (host_id, ts, carrier) IN \
            (SELECT host_id, ts, carrier FROM net_quality WHERE ts < ?1 ORDER BY ts LIMIT ?2)",
        rusqlite::params![raw_cutoff, limit],
    )?;
    report.raw_rows += conn.execute(
        "DELETE FROM custom_metrics_raw WHERE (host_id, ts, key) IN \
            (SELECT host_id, ts, key FROM custom_metrics_raw WHERE ts < ?1 ORDER BY ts LIMIT ?2)",
        rusqlite::params![raw_cutoff, limit],
    )?;

    // ---- agg ----
    report.agg_rows += conn.execute(
        "DELETE FROM agg_stats WHERE (host_id, bucket_ts, granularity) IN \
            (SELECT host_id, bucket_ts, granularity FROM agg_stats WHERE bucket_ts < ?1 ORDER BY bucket_ts LIMIT ?2)",
        rusqlite::params![agg_cutoff, limit],
    )?;
    report.agg_rows += conn.execute(
        "DELETE FROM agg_disk_stats WHERE (host_id, bucket_ts, granularity, mount) IN \
            (SELECT host_id, bucket_ts, granularity, mount FROM agg_disk_stats \
              WHERE bucket_ts < ?1 ORDER BY bucket_ts LIMIT ?2)",
        rusqlite::params![agg_cutoff, limit],
    )?;
    report.agg_rows += conn.execute(
        "DELETE FROM agg_net_quality WHERE (host_id, bucket_ts, granularity, carrier) IN \
            (SELECT host_id, bucket_ts, granularity, carrier FROM agg_net_quality \
              WHERE bucket_ts < ?1 ORDER BY bucket_ts LIMIT ?2)",
        rusqlite::params![agg_cutoff, limit],
    )?;
    report.agg_rows += conn.execute(
        "DELETE FROM agg_custom_metrics WHERE (host_id, bucket_ts, granularity, key) IN \
            (SELECT host_id, bucket_ts, granularity, key FROM agg_custom_metrics \
              WHERE bucket_ts < ?1 ORDER BY bucket_ts LIMIT ?2)",
        rusqlite::params![agg_cutoff, limit],
    )?;

    Ok(report)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::SqliteStore;

    #[tokio::test]
    async fn cleanup_is_batched_and_stops_at_zero() {
        let store = SqliteStore::open_ephemeral().unwrap();
        let conn = store.open_writer().unwrap();
        conn.execute(
            "INSERT INTO hosts(id, name, alias, group_id, meta_json, created_at, updated_at)
             VALUES(1, 'h1', '', '', '{}', 0, 0)",
            [],
        )
        .unwrap();
        // 2500 行过期 raw（ts=100），1 行未过期（ts=9999）
        let mut stmt = conn
            .prepare("INSERT INTO stats_raw(host_id, ts, seq) VALUES(1, ?1, ?2)")
            .unwrap();
        for i in 0..2500_i64 {
            stmt.execute(rusqlite::params![100 + i, i + 1]).unwrap();
        }
        stmt.execute(rusqlite::params![9999_i64, 3000_i64]).unwrap();
        drop(stmt);

        let mut rounds = 0;
        let mut deleted = 0;
        loop {
            let r = cleanup_batch(&conn, 5000, 5000, 1000).unwrap();
            rounds += 1;
            deleted += r.total();
            if r.total() == 0 {
                break;
            }
            assert!(r.total() <= 1000, "single batch must be bounded");
        }
        assert_eq!(deleted, 2500);
        assert_eq!(rounds, 4); // 1000 + 1000 + 500 + 0

        let left: i64 = conn
            .query_row("SELECT COUNT(*) FROM stats_raw", [], |r| r.get(0))
            .unwrap();
        assert_eq!(left, 1, "non-expired row must survive");
    }
}
