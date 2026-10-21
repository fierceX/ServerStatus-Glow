//! 级联聚合（设计 §5.3）：raw → 1m(60) → 5m(300) → 30m(1800) → 1h(3600) → 1d(86400)。
//! - 独立任务先用**读连接**计算已关闭 bucket（不含写），再把有限大小批次投递到 low queue；
//! - 每批携带 oneshot：上一级提交成功后才推进后继 bucket/粒度；
//! - 缺口通过查询**已提交**的聚合表识别（不引入 aggregation_progress 表）；
//! - 虚拟时间注入（`now: Arc<dyn Fn() -> i64 + Send + Sync>`），fixture 驱动，不等真实时钟。

use super::{Ack, WriteQueue};
use crate::domain::Granularity;
use crate::error::{Result, ServiceError};
use crate::storage::SqliteStore;
use std::sync::Arc;

pub type NowFn = Arc<dyn Fn() -> i64 + Send + Sync>;

pub const CASCADE: [Granularity; 5] = [
    Granularity::Minute,
    Granularity::FiveMin,
    Granularity::HalfHour,
    Granularity::Hour,
    Granularity::Day,
];

pub struct Aggregator {
    store: SqliteStore,
    queue: WriteQueue,
    now: NowFn,
    batch_buckets: usize,
    /// 最多扫描到此（秒）；0 = 推到当前时间（`aggregation.max_lookback_secs`）。
    max_lookback_secs: i64,
}

impl Aggregator {
    pub fn new(
        store: SqliteStore,
        queue: WriteQueue,
        now: NowFn,
        batch_buckets: usize,
        max_lookback_secs: u64,
    ) -> Aggregator {
        Aggregator {
            store,
            queue,
            now,
            batch_buckets,
            max_lookback_secs: max_lookback_secs as i64,
        }
    }

    /// 单个粒度一轮：返回本次 upsert 的 bucket 数量。
    pub async fn run(&self, gran: Granularity) -> Result<usize> {
        let conn = self.store.read()?;
        let host_ids: Vec<i64> = tokio::task::spawn_blocking(move || {
            let mut stmt = conn.prepare("SELECT DISTINCT host_id FROM stats_raw")?;
            let rows = stmt
                .query_map([], |r| r.get::<_, i64>(0))?
                .collect::<rusqlite::Result<Vec<i64>>>()?;
            Ok::<_, rusqlite::Error>(rows)
        })
        .await
        .map_err(|e| ServiceError::internal(format!("agg task panic: {e}")))??;

        let mut total = 0;
        for host_id in host_ids {
            total += self.run_host(gran, host_id).await?;
        }
        Ok(total)
    }

    async fn run_host(&self, gran: Granularity, host_id: i64) -> Result<usize> {
        let g = gran.as_secs();
        let now = (self.now)();

        // 起始：已提交聚合表的最大 bucket 之后（断点续跑），否则从最早 raw 起
        let conn = self.store.read()?;
        let (last_bucket, min_raw): (Option<i64>, Option<i64>) = tokio::task::spawn_blocking(move || {
            let lb = conn
                .query_row(
                    "SELECT MAX(bucket_ts) FROM agg_stats WHERE host_id=?1 AND granularity=?2",
                    [host_id, g],
                    |r| r.get(0),
                )
                .ok();
            let mr = conn
                .query_row("SELECT MIN(ts) FROM stats_raw WHERE host_id=?1", [host_id], |r| {
                    r.get(0)
                })
                .ok();
            Ok::<_, rusqlite::Error>((lb, mr))
        })
        .await
        .map_err(|e| ServiceError::internal(format!("agg read panic: {e}")))??;

        let start = match (last_bucket, min_raw) {
            (Some(lb), _) => lb + g,
            (None, Some(mr)) => mr - (mr % g),
            (None, None) => return Ok(0),
        };

        // 最后一个“已关闭”bucket：bucket_ts + g <= bound
        let bound = if self.max_lookback_secs > 0 {
            (now - self.max_lookback_secs).max(0)
        } else {
            now
        };
        let closed = bound - (bound % g) - g;
        if start > closed {
            return Ok(0);
        }

        let mut buckets: Vec<i64> = Vec::new();
        let mut b = start;
        while b <= closed && buckets.len() < self.batch_buckets {
            // 上游覆盖检查：上一级必须有完整覆盖 [b, b+g)
            if gran != Granularity::Minute {
                let prev = prev_gran(gran).unwrap_or(Granularity::Day).as_secs();
                let expect = g / prev;
                let count = self.count_upstream(host_id, prev, b, b + g).await?;
                if count < expect {
                    // 缺口：跳过该 bucket（gap detected from committed agg tables）
                    b += g;
                    continue;
                }
            }
            buckets.push(b);
            b += g;
        }

        let mut written = 0;
        for bucket_ts in buckets {
            let row = self.compute(host_id, gran, bucket_ts).await?;
            let Some(row) = row else { continue };
            // 单 bucket = 单短事务；等待确认后才推进（设计：每批 low 携带 oneshot）
            self.queue.submit_low_ack(move |conn| upsert_bucket(conn, &row)).await?;
            written += 1;
        }
        Ok(written)
    }

    async fn count_upstream(&self, host_id: i64, prev: i64, start: i64, end: i64) -> Result<i64> {
        let conn = self.store.read()?;
        tokio::task::spawn_blocking(move || {
            let n: i64 = conn.query_row(
                "SELECT COUNT(*) FROM agg_stats \
                 WHERE host_id=?1 AND granularity=?2 AND bucket_ts>=?3 AND bucket_ts<?4",
                [host_id, prev, start, end],
                |r| r.get(0),
            )?;
            Ok(n)
        })
        .await
        .map_err(|e| ServiceError::internal(format!("agg count panic: {e}")))?
    }

    /// 计算一个 bucket 的聚合行（读连接；不含写）。
    async fn compute(&self, host_id: i64, gran: Granularity, bucket_ts: i64) -> Result<Option<AggRow>> {
        let g = gran.as_secs();
        let conn = self.store.read()?;
        let host_id2 = host_id;
        tokio::task::spawn_blocking(move || {
            if gran == Granularity::Minute {
                compute_from_raw(&conn, host_id2, bucket_ts, g)
            } else {
                compute_from_agg(&conn, host_id2, gran, bucket_ts, g)
            }
        })
        .await
        .map_err(|e| ServiceError::internal(format!("agg compute panic: {e}")))?
    }
}

fn prev_gran(gran: Granularity) -> Option<Granularity> {
    match gran {
        Granularity::Minute => None,
        Granularity::FiveMin => Some(Granularity::Minute),
        Granularity::HalfHour => Some(Granularity::FiveMin),
        Granularity::Hour => Some(Granularity::HalfHour),
        Granularity::Day => Some(Granularity::Hour),
        Granularity::Raw => None,
    }
}

#[derive(Debug, Clone, Default)]
pub struct AggRow {
    pub host_id: i64,
    pub bucket_ts: i64,
    pub granularity: i64,
    pub cpu_avg: Option<f64>,
    pub cpu_max: Option<f64>,
    pub mem_avg: Option<i64>,
    pub mem_max: Option<i64>,
    pub net_in_avg: Option<f64>,
    pub net_in_max: Option<f64>,
    pub net_out_avg: Option<f64>,
    pub net_out_max: Option<f64>,
    pub net_in_delta: Option<f64>,
    pub net_out_delta: Option<f64>,
    pub online_ratio: Option<f64>,
    pub disks: Vec<crate::domain::DiskSample>,
    pub net_quality: Vec<crate::domain::NetQualitySample>,
    pub custom: Vec<crate::domain::CustomSample>,
}

fn compute_from_raw(conn: &rusqlite::Connection, host_id: i64, bucket_ts: i64, g: i64) -> Result<Option<AggRow>> {
    let mut stmt = conn.prepare(
        "SELECT COUNT(*), AVG(cpu), MAX(cpu), AVG(memory_used), MAX(memory_used),
                AVG(network_rx), MAX(network_rx), AVG(network_tx), MAX(network_tx),
                MIN(network_in), MAX(network_in), MIN(network_out), MAX(network_out),
                AVG(CASE WHEN online4=1 OR online6=1 THEN 1.0 ELSE 0.0 END)
         FROM stats_raw WHERE host_id=?1 AND ts>=?2 AND ts<?3",
    )?;
    let (
        count,
        cpu_avg,
        cpu_max,
        mem_avg_v,
        mem_max_v,
        net_rx_avg,
        net_rx_max,
        net_tx_avg,
        net_tx_max,
        net_in_min,
        net_in_max,
        net_out_min,
        net_out_max,
        online_ratio,
    ) = stmt.query_row([host_id, bucket_ts, bucket_ts + g], |r| {
        Ok((
            r.get::<_, i64>(0)?,
            r.get::<_, Option<f64>>(1)?,
            r.get::<_, Option<f64>>(2)?,
            r.get::<_, Option<f64>>(3)?,
            r.get::<_, Option<i64>>(4)?,
            r.get::<_, Option<f64>>(5)?,
            r.get::<_, Option<f64>>(6)?,
            r.get::<_, Option<f64>>(7)?,
            r.get::<_, Option<f64>>(8)?,
            r.get::<_, Option<i64>>(9)?,
            r.get::<_, Option<i64>>(10)?,
            r.get::<_, Option<i64>>(11)?,
            r.get::<_, Option<i64>>(12)?,
            r.get::<_, Option<f64>>(13)?,
        ))
    })?;
    if count == 0 {
        return Ok(None);
    }

    let net_in_delta = match (net_in_max, net_in_min) {
        (Some(hi), Some(lo)) => Some((hi - lo) as f64),
        _ => None,
    };
    let net_out_delta = match (net_out_max, net_out_min) {
        (Some(hi), Some(lo)) => Some((hi - lo) as f64),
        _ => None,
    };
    let disks = disks_agg(conn, host_id, bucket_ts, bucket_ts + g)?;
    let net_quality = net_quality_agg(conn, host_id, bucket_ts, bucket_ts + g)?;
    let custom = custom_agg(conn, host_id, bucket_ts, bucket_ts + g)?;

    Ok(Some(AggRow {
        host_id,
        bucket_ts,
        granularity: g,
        cpu_avg,
        cpu_max,
        mem_avg: mem_avg_v.map(|v| v as i64),
        mem_max: mem_max_v,
        net_in_avg: net_rx_avg,
        net_in_max: net_rx_max,
        net_out_avg: net_tx_avg,
        net_out_max: net_tx_max,
        net_in_delta,
        net_out_delta,
        online_ratio,
        disks,
        net_quality,
        custom,
    }))
}

fn compute_from_agg(
    conn: &rusqlite::Connection,
    host_id: i64,
    gran: Granularity,
    bucket_ts: i64,
    g: i64,
) -> Result<Option<AggRow>> {
    let prev = prev_gran(gran).expect("prev exists");
    let pg = prev.as_secs();
    let mut stmt = conn.prepare(
        "SELECT COUNT(*), AVG(cpu_avg), MAX(cpu_max), AVG(mem_avg), MAX(mem_max),
                AVG(net_in_avg), MAX(net_in_max), AVG(net_out_avg), MAX(net_out_max),
                SUM(net_in_delta), SUM(net_out_delta), AVG(online_ratio)
         FROM agg_stats WHERE host_id=?1 AND granularity=?2 AND bucket_ts>=?3 AND bucket_ts<?4",
    )?;
    let (count, cpu_avg, cpu_max, mem_avg_f, mem_max, ni_avg, ni_max, no_avg, no_max, ni_d, no_d, ratio) = stmt
        .query_row([host_id, pg, bucket_ts, bucket_ts + g], |r| {
            Ok((
                r.get::<_, i64>(0)?,
                r.get::<_, Option<f64>>(1)?,
                r.get::<_, Option<f64>>(2)?,
                r.get::<_, Option<f64>>(3)?,
                r.get::<_, Option<i64>>(4)?,
                r.get::<_, Option<f64>>(5)?,
                r.get::<_, Option<f64>>(6)?,
                r.get::<_, Option<f64>>(7)?,
                r.get::<_, Option<f64>>(8)?,
                r.get::<_, Option<f64>>(9)?,
                r.get::<_, Option<f64>>(10)?,
                r.get::<_, Option<f64>>(11)?,
            ))
        })?;
    if count == 0 {
        return Ok(None);
    }
    let disks = disks_agg(conn, host_id, bucket_ts, bucket_ts + g)?;
    let disks = if disks.is_empty() {
        // 从上级 agg_disk_stats 汇总
        disks_agg_upper(conn, host_id, pg, bucket_ts, bucket_ts + g)?
    } else {
        disks
    };
    let net_quality = net_quality_agg_upper(conn, host_id, pg, bucket_ts, bucket_ts + g)?;
    let custom = custom_agg_upper(conn, host_id, pg, bucket_ts, bucket_ts + g)?;

    Ok(Some(AggRow {
        host_id,
        bucket_ts,
        granularity: g,
        cpu_avg,
        cpu_max,
        mem_avg: mem_avg_f.map(|v| v as i64),
        mem_max,
        net_in_avg: ni_avg,
        net_in_max: ni_max,
        net_out_avg: no_avg,
        net_out_max: no_max,
        net_in_delta: ni_d,
        net_out_delta: no_d,
        online_ratio: ratio,
        disks,
        net_quality,
        custom,
    }))
}

fn disks_agg(
    conn: &rusqlite::Connection,
    host_id: i64,
    start: i64,
    end: i64,
) -> Result<Vec<crate::domain::DiskSample>> {
    let mut stmt = conn.prepare(
        "SELECT mount, fs, AVG(total), AVG(used), AVG(free) FROM disk_snapshots \
         WHERE host_id=?1 AND ts>=?2 AND ts<?3 GROUP BY mount, fs",
    )?;
    let rows = stmt
        .query_map([host_id, start, end], |r| {
            Ok(crate::domain::DiskSample {
                mount: r.get(0)?,
                fs: r.get(1)?,
                total: r.get::<_, Option<f64>>(2)?.unwrap_or(0.0) as i64,
                used: r.get::<_, Option<f64>>(3)?.unwrap_or(0.0) as i64,
                free: r.get::<_, Option<f64>>(4)?.unwrap_or(0.0) as i64,
            })
        })?
        .collect::<std::result::Result<Vec<_>, _>>()?;
    Ok(rows)
}

fn disks_agg_upper(
    conn: &rusqlite::Connection,
    host_id: i64,
    pg: i64,
    start: i64,
    end: i64,
) -> Result<Vec<crate::domain::DiskSample>> {
    let mut stmt = conn.prepare(
        "SELECT mount, AVG(total_avg), AVG(used_avg) FROM agg_disk_stats \
         WHERE host_id=?1 AND granularity=?2 AND bucket_ts>=?3 AND bucket_ts<?4 GROUP BY mount",
    )?;
    let rows = stmt
        .query_map([host_id, pg, start, end], |r| {
            Ok(crate::domain::DiskSample {
                mount: r.get(0)?,
                fs: String::new(),
                total: r.get::<_, Option<f64>>(1)?.unwrap_or(0.0) as i64,
                used: r.get::<_, Option<f64>>(2)?.unwrap_or(0.0) as i64,
                free: 0,
            })
        })?
        .collect::<std::result::Result<Vec<_>, _>>()?;
    Ok(rows)
}

fn net_quality_agg(
    conn: &rusqlite::Connection,
    host_id: i64,
    start: i64,
    end: i64,
) -> Result<Vec<crate::domain::NetQualitySample>> {
    net_quality_agg_sql(conn, host_id, start, end, "net_quality", "latency_ms", "loss_rate")
}

fn net_quality_agg_upper(
    conn: &rusqlite::Connection,
    host_id: i64,
    pg: i64,
    start: i64,
    end: i64,
) -> Result<Vec<crate::domain::NetQualitySample>> {
    let mut stmt = conn.prepare(
        "SELECT carrier, AVG(latency_avg), AVG(loss_avg) FROM agg_net_quality \
         WHERE host_id=?1 AND granularity=?2 AND bucket_ts>=?3 AND bucket_ts<?4 GROUP BY carrier",
    )?;
    let rows = stmt
        .query_map([host_id, pg, start, end], |r| {
            Ok(crate::domain::NetQualitySample {
                carrier: r.get(0)?,
                latency_ms: r.get(1)?,
                loss_rate: r.get(2)?,
            })
        })?
        .collect::<std::result::Result<Vec<_>, _>>()?;
    Ok(rows)
}

fn net_quality_agg_sql(
    conn: &rusqlite::Connection,
    host_id: i64,
    start: i64,
    end: i64,
    table: &str,
    lat: &str,
    loss: &str,
) -> Result<Vec<crate::domain::NetQualitySample>> {
    let sql = format!(
        "SELECT carrier, AVG({lat}), MAX({lat}), AVG({loss}) FROM {table} \
         WHERE host_id=?1 AND ts>=?2 AND ts<?3 GROUP BY carrier"
    );
    let mut stmt = conn.prepare(&sql)?;
    let rows = stmt
        .query_map([host_id, start, end], |r| {
            Ok::<_, rusqlite::Error>(crate::domain::NetQualitySample {
                carrier: r.get(0)?,
                latency_ms: r.get(1)?,
                loss_rate: r.get(3)?,
            })
        })?
        .collect::<std::result::Result<Vec<_>, _>>()?;
    Ok(rows)
}

fn custom_agg(
    conn: &rusqlite::Connection,
    host_id: i64,
    start: i64,
    end: i64,
) -> Result<Vec<crate::domain::CustomSample>> {
    let mut stmt = conn.prepare(
        "SELECT key, AVG(value), MAX(value) FROM custom_metrics_raw \
         WHERE host_id=?1 AND ts>=?2 AND ts<?3 GROUP BY key",
    )?;
    let rows = stmt
        .query_map([host_id, start, end], |r| {
            Ok(crate::domain::CustomSample {
                key: r.get(0)?,
                value: r.get(1)?,
            })
        })?
        .collect::<std::result::Result<Vec<_>, _>>()?;
    Ok(rows)
}

fn custom_agg_upper(
    conn: &rusqlite::Connection,
    host_id: i64,
    pg: i64,
    start: i64,
    end: i64,
) -> Result<Vec<crate::domain::CustomSample>> {
    let mut stmt = conn.prepare(
        "SELECT key, AVG(avg_value) FROM agg_custom_metrics \
         WHERE host_id=?1 AND granularity=?2 AND bucket_ts>=?3 AND bucket_ts<?4 GROUP BY key",
    )?;
    let rows = stmt
        .query_map([host_id, pg, start, end], |r| {
            Ok(crate::domain::CustomSample {
                key: r.get(0)?,
                value: r.get(1)?,
            })
        })?
        .collect::<std::result::Result<Vec<_>, _>>()?;
    Ok(rows)
}

fn upsert_bucket(conn: &mut rusqlite::Connection, row: &AggRow) -> Result<Ack> {
    let tx = conn.transaction()?;
    tx.execute(
        "INSERT INTO agg_stats(host_id, bucket_ts, granularity, cpu_avg, cpu_max, mem_avg, mem_max,
            net_in_avg, net_in_max, net_out_avg, net_out_max, net_in_delta, net_out_delta, online_ratio)
         VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14)
         ON CONFLICT(host_id, bucket_ts, granularity) DO UPDATE SET
            cpu_avg=excluded.cpu_avg, cpu_max=excluded.cpu_max, mem_avg=excluded.mem_avg,
            mem_max=excluded.mem_max, net_in_avg=excluded.net_in_avg, net_in_max=excluded.net_in_max,
            net_out_avg=excluded.net_out_avg, net_out_max=excluded.net_out_max,
            net_in_delta=excluded.net_in_delta, net_out_delta=excluded.net_out_delta,
            online_ratio=excluded.online_ratio",
        rusqlite::params![
            row.host_id,
            row.bucket_ts,
            row.granularity,
            row.cpu_avg,
            row.cpu_max,
            row.mem_avg,
            row.mem_max,
            row.net_in_avg,
            row.net_in_max,
            row.net_out_avg,
            row.net_out_max,
            row.net_in_delta,
            row.net_out_delta,
            row.online_ratio
        ],
    )?;
    for d in &row.disks {
        tx.execute(
            "INSERT INTO agg_disk_stats(host_id, bucket_ts, granularity, mount, total_avg, used_avg)
             VALUES(?1,?2,?3,?4,?5,?6)
             ON CONFLICT(host_id, bucket_ts, granularity, mount) DO UPDATE SET
                total_avg=excluded.total_avg, used_avg=excluded.used_avg",
            rusqlite::params![row.host_id, row.bucket_ts, row.granularity, d.mount, d.total, d.used],
        )?;
    }
    for n in &row.net_quality {
        tx.execute(
            "INSERT INTO agg_net_quality(host_id, bucket_ts, granularity, carrier, latency_avg, latency_max, loss_avg)
             VALUES(?1,?2,?3,?4,?5,?5,?6)
             ON CONFLICT(host_id, bucket_ts, granularity, carrier) DO UPDATE SET
                latency_avg=excluded.latency_avg, latency_max=excluded.latency_max, loss_avg=excluded.loss_avg",
            rusqlite::params![
                row.host_id,
                row.bucket_ts,
                row.granularity,
                n.carrier,
                n.latency_ms,
                n.loss_rate
            ],
        )?;
    }
    for c in &row.custom {
        tx.execute(
            "INSERT INTO agg_custom_metrics(host_id, bucket_ts, granularity, key, avg_value, max_value)
             VALUES(?1,?2,?3,?4,?5,?5)
             ON CONFLICT(host_id, bucket_ts, granularity, key) DO UPDATE SET
                avg_value=excluded.avg_value, max_value=excluded.max_value",
            rusqlite::params![row.host_id, row.bucket_ts, row.granularity, c.key, c.value],
        )?;
    }
    tx.commit()?;
    Ok(Ack::Ok)
}
