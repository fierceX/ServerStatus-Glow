//! QueryService（设计 §7.5）：只读查询；SqlQueryService 基于只读连接池；
//! InMemoryQueryService 供测试/小规模内存模式。glow-ai 不依赖本 trait（走 /internal API）。

use crate::domain::*;
use crate::error::{Result, ServiceError};
use crate::storage::SqliteStore;
use bytes::Bytes;
use futures_util::{stream, Stream};
use std::collections::BTreeMap;
use std::pin::Pin;
use std::sync::Arc;

pub type ByteStream = Pin<Box<dyn Stream<Item = std::result::Result<Bytes, ServiceError>> + Send>>;
pub type BoxFuture<'a, T> = Pin<Box<dyn std::future::Future<Output = T> + Send + 'a>>;

#[derive(Debug, Clone, Default)]
pub struct AlertQuery {
    pub host: Option<String>,
    pub limit: u32,
}

#[derive(Debug, Clone, Default)]
pub struct IncidentQuery {
    pub host: Option<String>,
    pub limit: u32,
    pub offset: u32,
}

pub trait QueryService: Send + Sync {
    fn current_snapshot(&self) -> BoxFuture<'_, Result<Vec<HostSnapshot>>>;
    fn hosts_meta(&self, filter: &HostFilter) -> BoxFuture<'_, Result<Vec<HostMeta>>>;
    fn history(&self, q: HistoryQuery) -> BoxFuture<'_, Result<HistoryWindow>>;
    fn list_alerts(&self, q: &AlertQuery) -> BoxFuture<'_, Result<Vec<AlertState>>>;
    fn list_incidents(&self, q: &IncidentQuery) -> BoxFuture<'_, Result<Vec<Incident>>>;
    fn uptime(&self, q: UptimeQuery) -> BoxFuture<'_, Result<UptimeReport>>;
    fn export_csv(&self, q: HistoryQuery) -> BoxFuture<'_, Result<ByteStream>>;
}

pub struct SqlQueryService {
    store: Arc<SqliteStore>,
    offline_secs: i64,
}

impl SqlQueryService {
    pub fn new(store: Arc<SqliteStore>, offline_secs: i64) -> SqlQueryService {
        SqlQueryService { store, offline_secs }
    }

    fn auto_granularity(&self, start: i64, end: i64) -> Granularity {
        let range = (end - start).max(1);
        if range <= 1800 {
            Granularity::Raw
        } else if range <= 7200 {
            Granularity::FiveMin
        } else if range <= 43200 {
            Granularity::HalfHour
        } else if range <= 259200 {
            Granularity::Hour
        } else {
            Granularity::Day
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn history_points_raw(
    conn: &rusqlite::Connection,
    host_name: &str,
    host_id: i64,
    start: i64,
    end: i64,
    cursor: Option<i64>,
    limit: u32,
    with_disks: bool,
) -> Result<(Vec<HistoryPoint>, Option<i64>)> {
    let from = cursor.map(|c| c + 1).unwrap_or(start);
    let lim = limit.clamp(1, 2000) as i64;
    let mut stmt = conn.prepare(
        "SELECT ts, cpu, memory_used, network_in, network_out, network_rx, network_tx,
                online4, online6
         FROM stats_raw WHERE host_id=?1 AND ts>=?2 AND ts<=?3
         ORDER BY ts ASC LIMIT ?4",
    )?;
    let rows: Vec<HistoryPoint> = stmt
        .query_map([host_id, from, end, lim + 1], |r| {
            Ok(HistoryPoint {
                host: host_name.to_string(),
                ts: r.get(0)?,
                cpu_avg: r.get(1)?,
                cpu_max: None,
                mem_avg: r.get::<_, Option<i64>>(2)?,
                mem_max: None,
                net_in_delta: None,
                net_out_delta: None,
                net_rx_avg: r.get::<_, Option<f64>>(5)?,
                net_tx_avg: r.get::<_, Option<f64>>(6)?,
                online_ratio: None,
                disks: vec![],
                net_quality: vec![],
            })
        })?
        .collect::<std::result::Result<Vec<_>, _>>()?;

    let (points, next) = if rows.len() as i64 > lim {
        (rows[..lim as usize].to_vec(), rows[lim as usize - 1].ts.into())
    } else {
        (rows, None)
    };

    let mut points = points;
    if with_disks && !points.is_empty() {
        let ts_min = points.first().map(|p| p.ts).unwrap_or(0);
        let ts_max = points.last().map(|p| p.ts).unwrap_or(0);
        if ts_max >= ts_min {
            let mut disk_map: BTreeMap<i64, Vec<DiskSample>> = BTreeMap::new();
            let mut ds = conn.prepare(
                "SELECT ts, mount, fs, total, used, free FROM disk_snapshots \
                 WHERE host_id=?1 AND ts>=?2 AND ts<=?3",
            )?;
            let disks = ds.query_map([host_id, ts_min, ts_max], |r| {
                let ts: i64 = r.get(0)?;
                let d = DiskSample {
                    mount: r.get(1)?,
                    fs: r.get(2)?,
                    total: r.get(3)?,
                    used: r.get(4)?,
                    free: r.get(5)?,
                };
                Ok((ts, d))
            })?;
            for (ts, d) in disks.flatten() {
                disk_map.entry(ts).or_default().push(d);
            }
            for p in &mut points {
                p.disks = disk_map.remove(&p.ts).unwrap_or_default();
            }
            // 网络质量
            let mut nq_map: BTreeMap<i64, Vec<NetQualitySample>> = BTreeMap::new();
            let mut ns = conn.prepare(
                "SELECT ts, carrier, latency_ms, loss_rate FROM net_quality \
                 WHERE host_id=?1 AND ts>=?2 AND ts<=?3",
            )?;
            let nqs = ns.query_map([host_id, ts_min, ts_max], |r| {
                let ts: i64 = r.get(0)?;
                let n = NetQualitySample {
                    carrier: r.get(1)?,
                    latency_ms: r.get(2)?,
                    loss_rate: r.get(3)?,
                };
                Ok((ts, n))
            })?;
            for (ts, n) in nqs.flatten() {
                nq_map.entry(ts).or_default().push(n);
            }
            for p in &mut points {
                p.net_quality = nq_map.remove(&p.ts).unwrap_or_default();
            }
        }
    }
    Ok((points, next))
}

#[allow(clippy::too_many_arguments)]
fn history_points_agg(
    conn: &rusqlite::Connection,
    host_name: &str,
    host_id: i64,
    start: i64,
    end: i64,
    gran: Granularity,
    cursor: Option<i64>,
    limit: u32,
    with_disks: bool,
) -> Result<(Vec<HistoryPoint>, Option<i64>)> {
    let g = gran.as_secs();
    let from = cursor.map(|c| c + 1).unwrap_or(start);
    let lim = limit.clamp(1, 2000) as i64;
    let mut stmt = conn.prepare(
        "SELECT bucket_ts, cpu_avg, cpu_max, mem_avg, mem_max, net_in_delta, net_out_delta,
                net_in_avg, net_out_avg, online_ratio
         FROM agg_stats WHERE host_id=?1 AND granularity=?2 AND bucket_ts>=?3 AND bucket_ts<=?4
         ORDER BY bucket_ts ASC LIMIT ?5",
    )?;
    let rows: Vec<HistoryPoint> = stmt
        .query_map([host_id, g, from, end, lim + 1], |r| {
            Ok(HistoryPoint {
                host: host_name.to_string(),
                ts: r.get(0)?,
                cpu_avg: r.get(1)?,
                cpu_max: r.get(2)?,
                mem_avg: r.get(3)?,
                mem_max: r.get(4)?,
                net_in_delta: r.get(5)?,
                net_out_delta: r.get(6)?,
                net_rx_avg: r.get(7)?,
                net_tx_avg: r.get(8)?,
                online_ratio: r.get(9)?,
                disks: vec![],
                net_quality: vec![],
            })
        })?
        .collect::<std::result::Result<Vec<_>, _>>()?;

    let (mut points, next) = if rows.len() as i64 > lim {
        (rows[..lim as usize].to_vec(), rows[lim as usize - 1].ts.into())
    } else {
        (rows, None)
    };

    if with_disks && !points.is_empty() {
        let ts_min = points.first().map(|p| p.ts).unwrap_or(0);
        let ts_max = points.last().map(|p| p.ts).unwrap_or(0);
        let mut ds = conn.prepare(
            "SELECT bucket_ts, mount, total_avg, used_avg FROM agg_disk_stats \
             WHERE host_id=?1 AND granularity=?2 AND bucket_ts>=?3 AND bucket_ts<=?4",
        )?;
        let mut map: BTreeMap<i64, Vec<DiskSample>> = BTreeMap::new();
        let rows_d = ds.query_map([host_id, g, ts_min, ts_max], |r| {
            let ts: i64 = r.get(0)?;
            Ok((
                ts,
                DiskSample {
                    mount: r.get(1)?,
                    fs: String::new(),
                    total: r.get::<_, Option<i64>>(2)?.unwrap_or(0),
                    used: r.get::<_, Option<i64>>(3)?.unwrap_or(0),
                    free: 0,
                },
            ))
        })?;
        for item in rows_d.flatten() {
            map.entry(item.0).or_default().push(item.1);
        }
        for p in &mut points {
            if let Some(d) = map.remove(&p.ts) {
                p.disks = d;
            }
        }
        let mut ns = conn.prepare(
            "SELECT bucket_ts, carrier, latency_avg, loss_avg FROM agg_net_quality \
             WHERE host_id=?1 AND granularity=?2 AND bucket_ts>=?3 AND bucket_ts<=?4",
        )?;
        let mut nq_map: BTreeMap<i64, Vec<NetQualitySample>> = BTreeMap::new();
        let rows_n = ns.query_map([host_id, g, ts_min, ts_max], |r| {
            let ts: i64 = r.get(0)?;
            Ok((
                ts,
                NetQualitySample {
                    carrier: r.get(1)?,
                    latency_ms: r.get(2)?,
                    loss_rate: r.get(3)?,
                },
            ))
        })?;
        for item in rows_n.flatten() {
            nq_map.entry(item.0).or_default().push(item.1);
        }
        for p in &mut points {
            if let Some(n) = nq_map.remove(&p.ts) {
                p.net_quality = n;
            }
        }
    }
    Ok((points, next))
}

impl QueryService for SqlQueryService {
    fn current_snapshot(&self) -> BoxFuture<'_, Result<Vec<HostSnapshot>>> {
        let store = self.store.clone();
        let offline = self.offline_secs;
        Box::pin(async move {
            let now = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_secs() as i64)
                .unwrap_or(0);
            let conn = tokio::task::spawn_blocking(move || store.read())
                .await
                .map_err(|e| ServiceError::internal(format!("snapshot read panic: {e}")))??;
            let conn = conn;
            tokio::task::spawn_blocking(move || -> Result<Vec<HostSnapshot>> {
                let mut stmt = conn.prepare(
                    "SELECT h.id, h.name, h.alias, h.group_id, h.meta_json, h.created_at, h.updated_at,\n\
                        s.ts, s.cpu, s.load_1, s.load_5, s.load_15, s.memory_total, s.memory_used,\n\
                        s.swap_total, s.swap_used, s.network_in, s.network_out, s.network_rx,\n\
                        s.network_tx, s.online4, s.online6, s.tcp_estab, s.udp, s.process, s.thread\n\
                     FROM hosts h\n\
                     LEFT JOIN stats_raw s ON s.host_id = h.id\n\
                        AND s.ts = (SELECT MAX(ts) FROM stats_raw WHERE host_id = h.id)\n\
                     ORDER BY h.name",
                )?;
                let rows = stmt
                    .query_map([], |r| {
                        let ts: Option<i64> = r.get(7)?;
                        let meta_str: String = r.get(4)?;
                        let meta: serde_json::Value = meta_str.parse().unwrap_or(serde_json::Value::Null);
                        // sys_info 从 hosts.meta_json($.sys_info) 恢复（上报侧持久化）
                        let sys_info = meta
                            .get("sys_info")
                            .and_then(|v| serde_json::from_value::<SysInfoSample>(v.clone()).ok());
                        Ok((
                            HostSnapshot {
                                host_id: r.get(0)?,
                                name: r.get(1)?,
                                alias: r.get(2)?,
                                group_id: r.get(3)?,
                                meta,
                                online: false,
                                last_seen_ts: ts,
                                ts,
                                cpu: r.get(8)?,
                                load_1: r.get(9)?,
                                load_5: r.get(10)?,
                                load_15: r.get(11)?,
                                memory_total: r.get(12)?,
                                memory_used: r.get(13)?,
                                swap_total: r.get(14)?,
                                swap_used: r.get(15)?,
                                network_in: r.get(16)?,
                                network_out: r.get(17)?,
                                network_rx: r.get(18)?,
                                network_tx: r.get(19)?,
                                online4: r.get::<_, Option<i64>>(20)?.map(|c| c != 0),
                                online6: r.get::<_, Option<i64>>(21)?.map(|c| c != 0),
                                tcp: r.get(22)?,
                                udp: r.get(23)?,
                                process: r.get(24)?,
                                thread: r.get(25)?,
                                disks: vec![],
                                net_quality: vec![],
                                custom: vec![],
                                sys_info,
                                vnstat: None,
                                updated: 0,
                            },
                            ts,
                            r.get::<_, i64>(5)?,
                        ))
                    })?
                    .collect::<std::result::Result<Vec<_>, _>>()?;
                let mut out: Vec<HostSnapshot> = Vec::new();
                for (mut snap, ts, created) in rows {
                    let _ = created;
                    if let Some(ts) = ts {
                        snap.online = now - ts <= offline;
                        // 磁盘/网络质量：取该 ts 快照
                        let mut ds = conn.prepare(
                            "SELECT mount, fs, total, used, free FROM disk_snapshots \
                             WHERE host_id=?1 AND ts=?2",
                        )?;
                        let disks = ds
                            .query_map([snap.host_id, ts], |r| {
                                Ok(DiskSample {
                                    mount: r.get(0)?,
                                    fs: r.get(1)?,
                                    total: r.get(2)?,
                                    used: r.get(3)?,
                                    free: r.get(4)?,
                                })
                            })?
                            .collect::<std::result::Result<Vec<_>, _>>()?;
                        snap.disks = disks;
                        let mut ns = conn.prepare(
                            "SELECT carrier, latency_ms, loss_rate FROM net_quality \
                             WHERE host_id=?1 AND ts=?2",
                        )?;
                        let nqs = ns
                            .query_map([snap.host_id, ts], |r| {
                                Ok(NetQualitySample {
                                    carrier: r.get(0)?,
                                    latency_ms: r.get(1)?,
                                    loss_rate: r.get(2)?,
                                })
                            })?
                            .collect::<std::result::Result<Vec<_>, _>>()?;
                        snap.net_quality = nqs;

                        // vnStat 月流量（唯一事实源；与 network_in/out 的自开机累计无关）
                        use rusqlite::OptionalExtension;
                        snap.vnstat = conn
                            .query_row(
                                "SELECT month, rx_bytes, tx_bytes, iface, collected_at
                                 FROM vnstat_monthly WHERE host_id=?1
                                 ORDER BY month DESC, updated_at DESC LIMIT 1",
                                [snap.host_id],
                                |r| {
                                    Ok(VnstatSample {
                                        month: r.get(0)?,
                                        rx_bytes: r.get(1)?,
                                        tx_bytes: r.get(2)?,
                                        iface: r.get(3)?,
                                        collected_at: r.get(4)?,
                                    })
                                },
                            )
                            .optional()?;
                    }
                    out.push(snap);
                }
                Ok(out)
            })
            .await
            .map_err(|e| ServiceError::internal(format!("snapshot task panic: {e}")))?
        })
    }

    fn hosts_meta(&self, filter: &HostFilter) -> BoxFuture<'_, Result<Vec<HostMeta>>> {
        let store = self.store.clone();
        let filter = filter.clone();
        Box::pin(async move {
            let conn = tokio::task::spawn_blocking(move || store.read())
                .await
                .map_err(|e| ServiceError::internal(format!("hosts read panic: {e}")))??;
            tokio::task::spawn_blocking(move || -> Result<Vec<HostMeta>> {
                let mut sql = String::from(
                    "SELECT id, name, alias, group_id, meta_json, created_at, updated_at FROM hosts
                     WHERE (?1 IS NULL OR name = ?1) AND (?2 IS NULL OR group_id = ?2)",
                );
                sql.push_str(" ORDER BY name");
                let mut stmt = conn.prepare(&sql)?;
                let rows = stmt
                    .query_map((filter.name.as_deref(), filter.group.as_deref()), |r| {
                        Ok(HostMeta {
                            id: r.get(0)?,
                            name: r.get(1)?,
                            alias: r.get(2)?,
                            group_id: r.get(3)?,
                            meta_json: r.get::<_, String>(4)?.parse().unwrap_or(serde_json::Value::Null),
                            created_at: r.get(5)?,
                            updated_at: r.get(6)?,
                        })
                    })?
                    .collect::<std::result::Result<Vec<_>, _>>()?;
                Ok(rows)
            })
            .await
            .map_err(|e| ServiceError::internal(format!("hosts task panic: {e}")))?
        })
    }

    fn history(&self, q: HistoryQuery) -> BoxFuture<'_, Result<HistoryWindow>> {
        let store = self.store.clone();
        Box::pin(async move {
            let host_name = match &q.host {
                Some(h) if !h.is_empty() => h.clone(),
                _ => {
                    // 无 host：返回全部主机（按 name 排序，逐主机拼装，截断到 limit）
                    let metas = self.hosts_meta(&HostFilter::default()).await?;
                    let mut all_points = Vec::new();
                    let mut next: Option<i64> = None;
                    for m in metas {
                        if all_points.len() as u32 >= q.limit {
                            break;
                        }
                        let mut sub = q.clone();
                        sub.host = Some(m.name.clone());
                        let w = self.history(sub).await?;
                        all_points.extend(w.points);
                        next = w.next_cursor;
                    }
                    let gran = q.granularity.unwrap_or_else(|| self.auto_granularity(q.start, q.end));
                    return Ok(HistoryWindow {
                        host: None,
                        granularity: gran.as_secs(),
                        points: all_points,
                        next_cursor: next,
                    });
                }
            };

            let conn = tokio::task::spawn_blocking(move || store.read())
                .await
                .map_err(|e| ServiceError::internal(format!("history read panic: {e}")))??;
            tokio::task::spawn_blocking(move || -> Result<HistoryWindow> {
                // host name → id
                let host_id: Option<i64> = conn
                    .query_row("SELECT id FROM hosts WHERE name=?1", [&host_name], |r| r.get(0))
                    .ok();
                let Some(host_id) = host_id else {
                    return Err(ServiceError::NotFound(format!("host {host_name}")));
                };
                let gran = q.granularity.unwrap_or_else(|| {
                    let range = (q.end - q.start).max(1);
                    if range <= 1800 {
                        Granularity::Raw
                    } else if range <= 7200 {
                        Granularity::FiveMin
                    } else if range <= 43200 {
                        Granularity::HalfHour
                    } else if range <= 259200 {
                        Granularity::Hour
                    } else {
                        Granularity::Day
                    }
                });
                let (points, next) = match gran {
                    Granularity::Raw => {
                        history_points_raw(&conn, &host_name, host_id, q.start, q.end, q.cursor, q.limit, q.disks)?
                    }
                    _ => history_points_agg(
                        &conn, &host_name, host_id, q.start, q.end, gran, q.cursor, q.limit, q.disks,
                    )?,
                };
                Ok(HistoryWindow {
                    host: Some(host_name),
                    granularity: gran.as_secs(),
                    points,
                    next_cursor: next,
                })
            })
            .await
            .map_err(|e| ServiceError::internal(format!("history task panic: {e}")))?
        })
    }

    fn list_alerts(&self, q: &AlertQuery) -> BoxFuture<'_, Result<Vec<AlertState>>> {
        let store = self.store.clone();
        let q = q.clone();
        Box::pin(async move {
            let conn = tokio::task::spawn_blocking(move || store.read())
                .await
                .map_err(|e| ServiceError::internal(format!("alerts read panic: {e}")))??;
            tokio::task::spawn_blocking(move || -> Result<Vec<AlertState>> {
                let mut sql = String::from(
                    "SELECT st.rule_id, r.name, st.host_id, h.name, st.phase, st.condition_since,\n\
                        st.fired_at, st.last_transition_at, st.last_notified_at, st.cooldown_until,\n\
                        st.flapping_count, st.last_value, st.last_eval_ts\n\
                     FROM alert_state st \
                     JOIN alert_rules r ON r.id = st.rule_id \
                     JOIN hosts h ON h.id = st.host_id \
                     WHERE st.phase = 'firing' AND (?1 IS NULL OR h.name = ?1)",
                );
                let lim = if q.limit == 0 { 100 } else { q.limit.clamp(1, 1000) } as i64;
                sql.push_str(" ORDER BY st.fired_at LIMIT ");
                sql.push_str(&lim.to_string());
                let mut stmt = conn.prepare(&sql)?;
                let rows = stmt
                    .query_map(rusqlite::params![q.host.as_deref()], |r| {
                        Ok(AlertState {
                            rule_id: r.get(0)?,
                            rule_name: r.get(1)?,
                            host_id: r.get(2)?,
                            host_name: r.get(3)?,
                            phase: r.get(4)?,
                            condition_since: r.get(5)?,
                            fired_at: r.get(6)?,
                            last_transition_at: r.get(7)?,
                            last_notified_at: r.get(8)?,
                            cooldown_until: r.get(9)?,
                            flapping_count: r.get(10)?,
                            last_value: r.get(11)?,
                            last_eval_ts: r.get(12)?,
                        })
                    })?
                    .collect::<std::result::Result<Vec<_>, _>>()?;
                Ok(rows)
            })
            .await
            .map_err(|e| ServiceError::internal(format!("alerts task panic: {e}")))?
        })
    }

    fn list_incidents(&self, q: &IncidentQuery) -> BoxFuture<'_, Result<Vec<Incident>>> {
        let store = self.store.clone();
        let q = q.clone();
        Box::pin(async move {
            let conn = tokio::task::spawn_blocking(move || store.read())
                .await
                .map_err(|e| ServiceError::internal(format!("incidents read panic: {e}")))??;
            tokio::task::spawn_blocking(move || -> Result<Vec<Incident>> {
                let mut sql = String::from(
                    "SELECT id, host_id, host_name, host_meta_json, kind, severity, started_at,\
                        ended_at, rule_id, detail_json, ai_summary FROM incidents \
                     WHERE (?1 IS NULL OR host_name = ?1)",
                );
                let lim = if q.limit == 0 { 100 } else { q.limit.clamp(1, 1000) } as i64;
                sql.push_str(" ORDER BY started_at DESC LIMIT ");
                sql.push_str(&lim.to_string());
                sql.push_str(" OFFSET ");
                sql.push_str(&q.offset.to_string());
                let mut stmt = conn.prepare(&sql)?;
                let rows = stmt
                    .query_map(rusqlite::params![q.host.as_deref()], |r| {
                        Ok(Incident {
                            id: r.get(0)?,
                            host_id: r.get(1)?,
                            host_name: r.get(2)?,
                            host_meta_json: r.get::<_, String>(3)?.parse().unwrap_or(serde_json::Value::Null),
                            kind: r.get(4)?,
                            severity: r.get(5)?,
                            started_at: r.get(6)?,
                            ended_at: r.get(7)?,
                            rule_id: r.get(8)?,
                            detail_json: r.get::<_, String>(9)?.parse().unwrap_or(serde_json::Value::Null),
                            ai_summary: r.get(10)?,
                        })
                    })?
                    .collect::<std::result::Result<Vec<_>, _>>()?;
                Ok(rows)
            })
            .await
            .map_err(|e| ServiceError::internal(format!("incidents task panic: {e}")))?
        })
    }

    fn uptime(&self, q: UptimeQuery) -> BoxFuture<'_, Result<UptimeReport>> {
        let store = self.store.clone();
        Box::pin(async move {
            let (start, gran) = match q.range {
                UptimeRange::Day => (now_ts() - 86400, Granularity::Minute),
                UptimeRange::Month => (now_ts() - 86400 * 30, Granularity::Hour),
                UptimeRange::Year => (now_ts() - 86400 * 365, Granularity::Day),
            };
            let conn = tokio::task::spawn_blocking(move || store.read())
                .await
                .map_err(|e| ServiceError::internal(format!("uptime read panic: {e}")))??;
            tokio::task::spawn_blocking(move || -> Result<UptimeReport> {
                let host_id: Option<i64> = conn
                    .query_row("SELECT id FROM hosts WHERE name=?1", [&q.host], |r| r.get(0))
                    .ok();
                let Some(host_id) = host_id else {
                    return Err(ServiceError::NotFound(format!("host {}", q.host)));
                };
                let (up_sum, expected): (f64, i64) = conn.query_row(
                    "SELECT COALESCE(SUM(online_ratio), 0), 0 FROM agg_stats \
                     WHERE host_id=?1 AND granularity=?2 AND bucket_ts>=?3",
                    [host_id, gran.as_secs(), start],
                    |r| Ok((r.get(0)?, r.get(1)?)),
                )?;
                // 缺失 bucket 计入不可用：分母 = 窗口内应有点数
                let expected = expected.max(((now_ts() - start) / gran.as_secs()).max(1));
                let ratio = (up_sum / expected as f64).clamp(0.0, 1.0);
                let (incident_count, downtime): (i64, i64) = conn.query_row(
                    "SELECT COUNT(*), COALESCE(SUM(COALESCE(ended_at, ?4) - started_at), 0) \
                     FROM incidents WHERE host_id=?1 AND kind='NodeDown' AND started_at>=?3",
                    rusqlite::params![host_id, gran.as_secs(), start, now_ts()],
                    |r| Ok((r.get(0)?, r.get(1)?)),
                )?;
                let window = (now_ts() - start).max(1);
                let (mttr_secs, mtbf_secs) = if incident_count > 0 {
                    (
                        Some(downtime as f64 / incident_count as f64),
                        Some(((window - downtime).max(0)) as f64 / incident_count as f64),
                    )
                } else {
                    (None, None)
                };
                Ok(UptimeReport {
                    host: q.host,
                    range: q.range,
                    granularity: gran.as_secs(),
                    total_buckets: expected,
                    up_buckets: up_sum.round() as i64,
                    ratio,
                    mttr_secs,
                    mtbf_secs,
                    downtime_secs: downtime,
                    incident_count,
                })
            })
            .await
            .map_err(|e| ServiceError::internal(format!("uptime task panic: {e}")))?
        })
    }

    fn export_csv(&self, q: HistoryQuery) -> BoxFuture<'_, Result<ByteStream>> {
        let svc = SqlQueryService {
            store: self.store.clone(),
            offline_secs: self.offline_secs,
        };
        Box::pin(async move {
            let stream = stream::unfold((svc, q, false, true), |(svc, q, done, first)| async move {
                if done {
                    return None;
                }
                let mut qq = q.clone();
                qq.cursor = None;
                match svc.history(qq).await {
                    Ok(win) => {
                        let more = win.next_cursor.is_some();
                        let mut out = String::new();
                        if first {
                            out.push_str("host,ts,cpu_avg,cpu_max,mem_avg,mem_max,net_in_delta,net_out_delta,net_rx_avg,net_tx_avg,online_ratio\n");
                        }
                        for p in &win.points {
                            out.push_str(&format!(
                                "{},{},{},{},{},{},{},{},{},{},{}\n",
                                escape_csv(&p.host),
                                p.ts,
                                fmt_opt(p.cpu_avg),
                                fmt_opt(p.cpu_max),
                                p.mem_avg.map(|v| v.to_string()).unwrap_or_default(),
                                p.mem_max.map(|v| v.to_string()).unwrap_or_default(),
                                fmt_opt(p.net_in_delta),
                                fmt_opt(p.net_out_delta),
                                fmt_opt(p.net_rx_avg),
                                fmt_opt(p.net_tx_avg),
                                fmt_opt(p.online_ratio),
                            ));
                        }
                        let chunk = Bytes::from(out);
                        if more {
                            let mut next = q.clone();
                            next.cursor = win.next_cursor;
                            Some((Ok(chunk), (svc, next, false, false)))
                        } else {
                            Some((Ok(chunk), (svc, q, true, false)))
                        }
                    }
                    Err(e) => Some((Err(e), (svc, q, true, false))),
                }
            });
            Ok(Box::pin(stream) as ByteStream)
        })
    }
}

fn now_ts() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}

fn fmt_opt(v: Option<f64>) -> String {
    v.map(|x| format!("{x:.3}")).unwrap_or_default()
}

fn escape_csv(s: &str) -> String {
    if s.contains([',', '"', '\n']) {
        format!("\"{}\"", s.replace('"', "\"\""))
    } else {
        s.to_string()
    }
}

/// 内存实现（测试用）。
pub struct InMemoryQueryService {
    snapshots: Vec<HostSnapshot>,
    metas: Vec<HostMeta>,
}

impl InMemoryQueryService {
    pub fn new(snapshots: Vec<HostSnapshot>, metas: Vec<HostMeta>) -> InMemoryQueryService {
        InMemoryQueryService { snapshots, metas }
    }
}

impl QueryService for InMemoryQueryService {
    fn current_snapshot(&self) -> BoxFuture<'_, Result<Vec<HostSnapshot>>> {
        let v = self.snapshots.clone();
        Box::pin(async move { Ok(v) })
    }
    fn hosts_meta(&self, filter: &HostFilter) -> BoxFuture<'_, Result<Vec<HostMeta>>> {
        let v = self
            .metas
            .iter()
            .filter(|m| filter.name.as_deref().map(|n| m.name == n).unwrap_or(true))
            .cloned()
            .collect();
        Box::pin(async move { Ok(v) })
    }
    fn history(&self, _q: HistoryQuery) -> BoxFuture<'_, Result<HistoryWindow>> {
        Box::pin(async move { Ok(HistoryWindow::default()) })
    }
    fn list_alerts(&self, _q: &AlertQuery) -> BoxFuture<'_, Result<Vec<AlertState>>> {
        Box::pin(async move { Ok(vec![]) })
    }
    fn list_incidents(&self, _q: &IncidentQuery) -> BoxFuture<'_, Result<Vec<Incident>>> {
        Box::pin(async move { Ok(vec![]) })
    }
    fn uptime(&self, _q: UptimeQuery) -> BoxFuture<'_, Result<UptimeReport>> {
        Box::pin(async move { Ok(UptimeReport::default()) })
    }
    fn export_csv(&self, _q: HistoryQuery) -> BoxFuture<'_, Result<ByteStream>> {
        Box::pin(
            async move { Ok(Box::pin(stream::once(async { Ok(Bytes::from_static(b"host,ts\n")) })) as ByteStream) },
        )
    }
}

impl SqlQueryService {
    /// 导出 CSV（设计 §3.8）：`history`（默认）/`disks`/`net_quality`/`custom`。
    ///
    /// disks/net_quality/custom 需要 `host`；单次最多 5000 行（v1 够用，后续可改游标流）。
    pub fn export_kind(&self, q: HistoryQuery, kind: &str) -> BoxFuture<'_, Result<ByteStream>> {
        let kind = kind.to_string();
        let store = self.store.clone();
        Box::pin(async move {
            match kind.as_str() {
                "history" | "" => self.export_csv(q).await,
                "disks" | "net_quality" | "custom" => {
                    let Some(host) = q.host.clone().filter(|h| !h.is_empty()) else {
                        return Err(ServiceError::invalid("host is required for this export kind"));
                    };
                    let (start, end) = (q.start, q.end);
                    let kind2 = kind.clone();
                    let csv = tokio::task::spawn_blocking(move || -> Result<String> {
                        let conn = store.read()?;
                        let mut out = String::new();
                        match kind2.as_str() {
                            "disks" => {
                                out.push_str("host,ts,mount,fs,total,used,free\n");
                                let mut stmt = conn.prepare(
                                    "SELECT h.name, d.ts, d.mount, d.fs, d.total, d.used, d.free
                                     FROM disk_snapshots d JOIN hosts h ON h.id=d.host_id
                                     WHERE h.name=?1 AND d.ts>=?2 AND d.ts<=?3
                                     ORDER BY d.ts LIMIT 5000",
                                )?;
                                let rows = stmt.query_map(rusqlite::params![host.as_str(), start, end], |r| {
                                    Ok((
                                        r.get::<_, String>(0)?,
                                        r.get::<_, i64>(1)?,
                                        r.get::<_, String>(2)?,
                                        r.get::<_, String>(3)?,
                                        r.get::<_, Option<i64>>(4)?,
                                        r.get::<_, Option<i64>>(5)?,
                                        r.get::<_, Option<i64>>(6)?,
                                    ))
                                })?;
                                for row in rows {
                                    let (h, ts, mount, fs, total, used, free) = row?;
                                    out.push_str(&format!(
                                        "{},{ts},{},{},{},{},{}\n",
                                        escape_csv(&h),
                                        escape_csv(&mount),
                                        escape_csv(&fs),
                                        opt_i(total),
                                        opt_i(used),
                                        opt_i(free)
                                    ));
                                }
                            }
                            "net_quality" => {
                                out.push_str("host,ts,carrier,latency_ms,loss_rate\n");
                                let mut stmt = conn.prepare(
                                    "SELECT h.name, n.ts, n.carrier, n.latency_ms, n.loss_rate
                                     FROM net_quality n JOIN hosts h ON h.id=n.host_id
                                     WHERE h.name=?1 AND n.ts>=?2 AND n.ts<=?3
                                     ORDER BY n.ts LIMIT 5000",
                                )?;
                                let rows = stmt.query_map(rusqlite::params![host.as_str(), start, end], |r| {
                                    Ok((
                                        r.get::<_, String>(0)?,
                                        r.get::<_, i64>(1)?,
                                        r.get::<_, String>(2)?,
                                        r.get::<_, Option<f64>>(3)?,
                                        r.get::<_, Option<f64>>(4)?,
                                    ))
                                })?;
                                for row in rows {
                                    let (h, ts, carrier, lat, loss) = row?;
                                    out.push_str(&format!(
                                        "{},{ts},{},{},{}\n",
                                        escape_csv(&h),
                                        escape_csv(&carrier),
                                        fmt_opt(lat),
                                        fmt_opt(loss)
                                    ));
                                }
                            }
                            _ => {
                                out.push_str("host,ts,key,value\n");
                                let mut stmt = conn.prepare(
                                    "SELECT h.name, c.ts, c.key, c.value
                                     FROM custom_metrics_raw c JOIN hosts h ON h.id=c.host_id
                                     WHERE h.name=?1 AND c.ts>=?2 AND c.ts<=?3
                                     ORDER BY c.ts LIMIT 5000",
                                )?;
                                let rows = stmt.query_map(rusqlite::params![host.as_str(), start, end], |r| {
                                    Ok((
                                        r.get::<_, String>(0)?,
                                        r.get::<_, i64>(1)?,
                                        r.get::<_, String>(2)?,
                                        r.get::<_, Option<f64>>(3)?,
                                    ))
                                })?;
                                for row in rows {
                                    let (h, ts, key, value) = row?;
                                    out.push_str(&format!(
                                        "{},{ts},{},{}\n",
                                        escape_csv(&h),
                                        escape_csv(&key),
                                        fmt_opt(value)
                                    ));
                                }
                            }
                        }
                        Ok(out)
                    })
                    .await
                    .map_err(|e| ServiceError::internal(format!("export panic: {e}")))??;
                    let stream = stream::once(async move { Ok(Bytes::from(csv)) });
                    Ok(Box::pin(stream) as ByteStream)
                }
                other => Err(ServiceError::invalid(format!(
                    "unsupported export kind {other} (history|disks|net_quality|custom)"
                ))),
            }
        })
    }
}

fn opt_i(v: Option<i64>) -> String {
    v.map(|x| x.to_string()).unwrap_or_default()
}
