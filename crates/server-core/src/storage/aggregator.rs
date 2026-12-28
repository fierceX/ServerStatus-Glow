//! 级联聚合（设计 §5.3）：raw → 1m(60) → 5m(300) → 30m(1800) → 1h(3600) → 1d(86400)。
//! - 独立任务先用**读连接**计算已关闭 bucket（不含写），再把有限大小批次投递到 low queue；
//! - 每批携带 oneshot：上一级提交成功后才推进后继 bucket/粒度；
//! - 缺口通过查询**已提交**的聚合表识别（不引入 aggregation_progress 表）；
//! - 虚拟时间注入（`now: Arc<dyn Fn() -> i64 + Send + Sync>`），fixture 驱动，不等真实时钟。

use super::{Ack, WriteQueue};
use crate::domain::Granularity;
use crate::error::{Result, ServiceError};
use crate::storage::SqliteStore;
use std::collections::HashMap;
use std::sync::Arc;

pub type NowFn = Arc<dyn Fn() -> i64 + Send + Sync>;

/// 尾部回看窗口（bucket 数）：用于重试窗口内缺口与迟到数据重聚合。
const RETRY_WINDOW_BUCKETS: i64 = 6;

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

        let floor = min_raw.map(|mr| mr - mr.rem_euclid(g)).unwrap_or(0).max(0);

        // 最后一个“已关闭”bucket：bucket_ts + g <= bound
        let bound = if self.max_lookback_secs > 0 {
            (now - self.max_lookback_secs).max(0)
        } else {
            now
        };
        let closed = bound - bound.rem_euclid(g) - g;
        if closed < floor {
            return Ok(0);
        }

        let mut written = 0usize;

        // 1) 尾部回看：窗口内已存在/缺口 bucket 重新计算；内容未变不写（幂等）。
        //    既捕捉迟到数据，也让窗口内曾跳过的缺口在后续 tick 得以重试。
        if let Some(lb) = last_bucket {
            let retry_from = (lb - (RETRY_WINDOW_BUCKETS - 1) * g).max(floor).max(0);
            let retry_to = lb.min(closed);
            let mut b = retry_from;
            while b <= retry_to {
                if gran != Granularity::Minute {
                    let prev = prev_gran(gran).unwrap_or(Granularity::Day).as_secs();
                    let expect = g / prev;
                    if self.count_upstream(host_id, prev, b, b + g).await? < expect {
                        b += g;
                        continue;
                    }
                }
                if let Some(row) = self.compute(host_id, gran, b).await? {
                    if !self.is_unchanged(&row).await? {
                        self.queue.submit_low_ack(move |conn| upsert_bucket(conn, &row)).await?;
                        written += 1;
                    }
                }
                b += g;
            }
        }

        // 2) 新增 bucket：从 last_bucket+g 开始（或最早 raw），批量上限 batch_buckets。
        let new_start = last_bucket.map(|lb| lb + g).unwrap_or(floor);
        let buckets: Vec<i64> = if gran == Granularity::Minute {
            // 直接列出 raw 中实际存在的 minute bucket：跳过空桶（raw 缺口），
            // 避免缺口 > batch_buckets 时反复扫描同一批空桶导致游标永不推进。
            self.raw_buckets(host_id, new_start, closed + g, g, self.batch_buckets)
                .await?
        } else {
            let mut buckets = Vec::new();
            let mut b = new_start;
            while b <= closed && buckets.len() < self.batch_buckets {
                // 上游覆盖检查：上一级必须有完整覆盖 [b, b+g)
                let prev = prev_gran(gran).unwrap_or(Granularity::Day).as_secs();
                let expect = g / prev;
                let count = self.count_upstream(host_id, prev, b, b + g).await?;
                if count < expect {
                    // 缺口：本轮跳过，若仍在尾部窗口内后续 tick 会重试
                    b += g;
                    continue;
                }
                buckets.push(b);
                b += g;
            }
            buckets
        };

        for bucket_ts in buckets {
            let row = self.compute(host_id, gran, bucket_ts).await?;
            let Some(row) = row else { continue };
            // 单 bucket = 单短事务；等待确认后才推进（设计：每批 low 携带 oneshot）
            self.queue.submit_low_ack(move |conn| upsert_bucket(conn, &row)).await?;
            written += 1;
        }
        Ok(written)
    }

    async fn is_unchanged(&self, row: &AggRow) -> Result<bool> {
        let conn = self.store.read()?;
        let row = row.clone();
        tokio::task::spawn_blocking(move || agg_row_unchanged(&conn, &row))
            .await
            .map_err(|e| ServiceError::internal(format!("agg compare panic: {e}")))?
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

    /// 列出 [start, end) 内实际存在 raw 数据的 bucket_ts（按 g 对齐、升序、最多 limit 个）。
    async fn raw_buckets(&self, host_id: i64, start: i64, end: i64, g: i64, limit: usize) -> Result<Vec<i64>> {
        let conn = self.store.read()?;
        let lim = limit.max(1) as i64;
        tokio::task::spawn_blocking(move || {
            let mut stmt = conn.prepare(
                "SELECT DISTINCT ts - (ts % ?1) AS b FROM stats_raw \
                 WHERE host_id=?2 AND ts>=?3 AND ts<?4 \
                 ORDER BY b ASC LIMIT ?5",
            )?;
            let rows = stmt
                .query_map(rusqlite::params![g, host_id, start, end, lim], |r| r.get::<_, i64>(0))?
                .collect::<rusqlite::Result<Vec<i64>>>()?;
            Ok::<_, ServiceError>(rows)
        })
        .await
        .map_err(|e| ServiceError::internal(format!("agg raw buckets panic: {e}")))?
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
    pub net_quality: Vec<AggNetQuality>,
    pub custom: Vec<AggCustomMetric>,
}

/// 聚合行里的网络质量（avg 与 max 必须分别来自原始/上层聚合，不能混用）。
#[derive(Debug, Clone, Default)]
pub struct AggNetQuality {
    pub carrier: String,
    pub latency_avg: Option<f64>,
    pub latency_max: Option<f64>,
    pub loss_avg: Option<f64>,
}

/// 聚合行里的自定义指标（保留 avg 与 max 两种口径）。
#[derive(Debug, Clone, Default)]
pub struct AggCustomMetric {
    pub key: String,
    pub avg_value: Option<f64>,
    pub max_value: Option<f64>,
}

fn compute_from_raw(conn: &rusqlite::Connection, host_id: i64, bucket_ts: i64, g: i64) -> Result<Option<AggRow>> {
    let mut stmt = conn.prepare(
        "SELECT COUNT(*), AVG(cpu), MAX(cpu), AVG(memory_used), MAX(memory_used),
                AVG(network_rx), MAX(network_rx), AVG(network_tx), MAX(network_tx),
                MIN(network_in), MAX(network_in), MIN(network_out), MAX(network_out),
                -- 在线率按“有上报即在线”计（缺失 bucket 不写入，由 uptime 分母计入不可用）；
                -- online4/online6 仅表示 IPv4/IPv6 连通性，不作为主机可用性口径
                1.0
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
    let disks = disks_agg_upper(conn, host_id, pg, bucket_ts, bucket_ts + g)?;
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
            let total = r.get::<_, Option<f64>>(1)?.unwrap_or(0.0) as i64;
            let used = r.get::<_, Option<f64>>(2)?.unwrap_or(0.0) as i64;
            Ok(crate::domain::DiskSample {
                mount: r.get(0)?,
                fs: String::new(),
                total,
                used,
                free: (total - used).max(0),
            })
        })?
        .collect::<std::result::Result<Vec<_>, _>>()?;
    Ok(rows)
}

fn net_quality_agg(conn: &rusqlite::Connection, host_id: i64, start: i64, end: i64) -> Result<Vec<AggNetQuality>> {
    let mut stmt = conn.prepare(
        "SELECT carrier, AVG(latency_ms), MAX(latency_ms), AVG(loss_rate) FROM net_quality \
         WHERE host_id=?1 AND ts>=?2 AND ts<?3 GROUP BY carrier",
    )?;
    let rows = stmt
        .query_map([host_id, start, end], |r| {
            Ok(AggNetQuality {
                carrier: r.get(0)?,
                latency_avg: r.get(1)?,
                latency_max: r.get(2)?,
                loss_avg: r.get(3)?,
            })
        })?
        .collect::<std::result::Result<Vec<_>, _>>()?;
    Ok(rows)
}

fn net_quality_agg_upper(
    conn: &rusqlite::Connection,
    host_id: i64,
    pg: i64,
    start: i64,
    end: i64,
) -> Result<Vec<AggNetQuality>> {
    let mut stmt = conn.prepare(
        "SELECT carrier, AVG(latency_avg), MAX(latency_max), AVG(loss_avg) FROM agg_net_quality \
         WHERE host_id=?1 AND granularity=?2 AND bucket_ts>=?3 AND bucket_ts<?4 GROUP BY carrier",
    )?;
    let rows = stmt
        .query_map([host_id, pg, start, end], |r| {
            Ok(AggNetQuality {
                carrier: r.get(0)?,
                latency_avg: r.get(1)?,
                latency_max: r.get(2)?,
                loss_avg: r.get(3)?,
            })
        })?
        .collect::<std::result::Result<Vec<_>, _>>()?;
    Ok(rows)
}

fn custom_agg(conn: &rusqlite::Connection, host_id: i64, start: i64, end: i64) -> Result<Vec<AggCustomMetric>> {
    let mut stmt = conn.prepare(
        "SELECT key, AVG(value), MAX(value) FROM custom_metrics_raw \
         WHERE host_id=?1 AND ts>=?2 AND ts<?3 GROUP BY key",
    )?;
    let rows = stmt
        .query_map([host_id, start, end], |r| {
            Ok(AggCustomMetric {
                key: r.get(0)?,
                avg_value: r.get(1)?,
                max_value: r.get(2)?,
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
) -> Result<Vec<AggCustomMetric>> {
    let mut stmt = conn.prepare(
        "SELECT key, AVG(avg_value), MAX(max_value) FROM agg_custom_metrics \
         WHERE host_id=?1 AND granularity=?2 AND bucket_ts>=?3 AND bucket_ts<?4 GROUP BY key",
    )?;
    let rows = stmt
        .query_map([host_id, pg, start, end], |r| {
            Ok(AggCustomMetric {
                key: r.get(0)?,
                avg_value: r.get(1)?,
                max_value: r.get(2)?,
            })
        })?
        .collect::<std::result::Result<Vec<_>, _>>()?;
    Ok(rows)
}

fn f64_close(a: Option<f64>, b: Option<f64>) -> bool {
    match (a, b) {
        (None, None) => true,
        (Some(x), Some(y)) => {
            if x == y {
                true
            } else {
                let scale = x.abs().max(y.abs()).max(1.0);
                (x - y).abs() <= 1e-9 * scale
            }
        }
        _ => false,
    }
}

/// 判断待写聚合行与已提交内容是否一致（用于尾部回看重聚合的幂等跳过）。
fn agg_row_unchanged(conn: &rusqlite::Connection, row: &AggRow) -> Result<bool> {
    use rusqlite::OptionalExtension;
    let existing = conn
        .query_row(
            "SELECT cpu_avg, cpu_max, mem_avg, mem_max, net_in_avg, net_in_max, net_out_avg, net_out_max,
                    net_in_delta, net_out_delta, online_ratio
             FROM agg_stats WHERE host_id=?1 AND bucket_ts=?2 AND granularity=?3",
            [row.host_id, row.bucket_ts, row.granularity],
            |r| {
                Ok((
                    r.get::<_, Option<f64>>(0)?,
                    r.get::<_, Option<f64>>(1)?,
                    r.get::<_, Option<i64>>(2)?,
                    r.get::<_, Option<i64>>(3)?,
                    r.get::<_, Option<f64>>(4)?,
                    r.get::<_, Option<f64>>(5)?,
                    r.get::<_, Option<f64>>(6)?,
                    r.get::<_, Option<f64>>(7)?,
                    r.get::<_, Option<f64>>(8)?,
                    r.get::<_, Option<f64>>(9)?,
                    r.get::<_, Option<f64>>(10)?,
                ))
            },
        )
        .optional()?;
    let Some(e) = existing else {
        return Ok(false);
    };
    if !f64_close(e.0, row.cpu_avg)
        || !f64_close(e.1, row.cpu_max)
        || e.2 != row.mem_avg
        || e.3 != row.mem_max
        || !f64_close(e.4, row.net_in_avg)
        || !f64_close(e.5, row.net_in_max)
        || !f64_close(e.6, row.net_out_avg)
        || !f64_close(e.7, row.net_out_max)
        || !f64_close(e.8, row.net_in_delta)
        || !f64_close(e.9, row.net_out_delta)
        || !f64_close(e.10, row.online_ratio)
    {
        return Ok(false);
    }

    // 磁盘
    let mut disks: HashMap<String, (i64, i64)> = HashMap::new();
    {
        let mut stmt = conn.prepare(
            "SELECT mount, total_avg, used_avg FROM agg_disk_stats
             WHERE host_id=?1 AND bucket_ts=?2 AND granularity=?3",
        )?;
        let rows = stmt.query_map([row.host_id, row.bucket_ts, row.granularity], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, Option<i64>>(1)?.unwrap_or(0),
                r.get::<_, Option<i64>>(2)?.unwrap_or(0),
            ))
        })?;
        for item in rows {
            let (m, t, u) = item?;
            disks.insert(m, (t, u));
        }
    }
    if disks.len() != row.disks.len() {
        return Ok(false);
    }
    for d in &row.disks {
        if disks.get(&d.mount) != Some(&(d.total, d.used)) {
            return Ok(false);
        }
    }

    // 网络质量
    type NetQualityAgg = (Option<f64>, Option<f64>, Option<f64>);
    let mut nqs: HashMap<String, NetQualityAgg> = HashMap::new();
    {
        let mut stmt = conn.prepare(
            "SELECT carrier, latency_avg, latency_max, loss_avg FROM agg_net_quality
             WHERE host_id=?1 AND bucket_ts=?2 AND granularity=?3",
        )?;
        let rows = stmt.query_map([row.host_id, row.bucket_ts, row.granularity], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, Option<f64>>(1)?,
                r.get::<_, Option<f64>>(2)?,
                r.get::<_, Option<f64>>(3)?,
            ))
        })?;
        for item in rows {
            let (c, a, m, l) = item?;
            nqs.insert(c, (a, m, l));
        }
    }
    if nqs.len() != row.net_quality.len() {
        return Ok(false);
    }
    for n in &row.net_quality {
        let Some((la, lm, lo)) = nqs.get(&n.carrier) else {
            return Ok(false);
        };
        if !f64_close(*la, n.latency_avg) || !f64_close(*lm, n.latency_max) || !f64_close(*lo, n.loss_avg) {
            return Ok(false);
        }
    }

    // 自定义指标
    let mut customs: HashMap<String, (Option<f64>, Option<f64>)> = HashMap::new();
    {
        let mut stmt = conn.prepare(
            "SELECT key, avg_value, max_value FROM agg_custom_metrics
             WHERE host_id=?1 AND bucket_ts=?2 AND granularity=?3",
        )?;
        let rows = stmt.query_map([row.host_id, row.bucket_ts, row.granularity], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, Option<f64>>(1)?,
                r.get::<_, Option<f64>>(2)?,
            ))
        })?;
        for item in rows {
            let (k, a, m) = item?;
            customs.insert(k, (a, m));
        }
    }
    if customs.len() != row.custom.len() {
        return Ok(false);
    }
    for c in &row.custom {
        let Some((a, m)) = customs.get(&c.key) else {
            return Ok(false);
        };
        if !f64_close(*a, c.avg_value) || !f64_close(*m, c.max_value) {
            return Ok(false);
        }
    }
    Ok(true)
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
             VALUES(?1,?2,?3,?4,?5,?6,?7)
             ON CONFLICT(host_id, bucket_ts, granularity, carrier) DO UPDATE SET
                latency_avg=excluded.latency_avg, latency_max=excluded.latency_max, loss_avg=excluded.loss_avg",
            rusqlite::params![
                row.host_id,
                row.bucket_ts,
                row.granularity,
                n.carrier,
                n.latency_avg,
                n.latency_max,
                n.loss_avg
            ],
        )?;
    }
    for c in &row.custom {
        tx.execute(
            "INSERT INTO agg_custom_metrics(host_id, bucket_ts, granularity, key, avg_value, max_value)
             VALUES(?1,?2,?3,?4,?5,?6)
             ON CONFLICT(host_id, bucket_ts, granularity, key) DO UPDATE SET
                avg_value=excluded.avg_value, max_value=excluded.max_value",
            rusqlite::params![
                row.host_id,
                row.bucket_ts,
                row.granularity,
                c.key,
                c.avg_value,
                c.max_value
            ],
        )?;
    }
    tx.commit()?;
    Ok(Ack::Ok)
}
