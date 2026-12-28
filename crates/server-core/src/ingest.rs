//! 上报摄入（设计 §7.1）：解码+校验 → HMAC 鉴权 → 序号策略 → 单事务落库（seq_last 推进与插入同事务）。

use crate::domain::StatSample;
use crate::error::{Result, ServiceError};
use crate::storage::{derive_credential_secret, Ack, IngestVerdict, SqliteStore, WriteQueue};
use glow_protocol::hmac;
use glow_protocol::policy::{check_seq, SeqVerdict};
use prost::Message;
use std::sync::Arc;

/// /report 头字段集合（HMAC 规范签名串输入；必须与报文体一致）。
#[derive(Debug, Clone, Default)]
pub struct IngestHeaders {
    pub host_id: String,
    pub key_id: String,
    pub ts: i64,
    pub seq: u64,
    pub signature: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IngestOutcome {
    /// 新样本已提交（seq_last 已推进，同一事务）
    Accepted { seq_last: u64 },
    /// seq <= seq_last：幂等确认（不写库）；响应头 X-Seq-Last 告知服务端已用最大序号
    Replayed { seq_last: u64 },
}

impl IngestOutcome {
    pub fn seq_last(&self) -> u64 {
        match self {
            IngestOutcome::Accepted { seq_last } | IngestOutcome::Replayed { seq_last } => *seq_last,
        }
    }
}

pub struct IngestService {
    store: Arc<SqliteStore>,
    queue: WriteQueue,
    master_key: Vec<u8>,
}

impl IngestService {
    pub fn new(store: Arc<SqliteStore>, queue: WriteQueue, master_key: &[u8]) -> IngestService {
        IngestService {
            store,
            queue,
            master_key: master_key.to_vec(),
        }
    }

    /// 完整摄入流程。成功 = Accepted/Replayed（204）；缺口/过期/鉴权失败返回 Err（400/401）。
    pub async fn ingest(&self, body: &[u8], h: &IngestHeaders) -> Result<IngestOutcome> {
        // 1) 解码 + 基础校验
        let pb = glow_protocol::pb::ReportRequest::decode(body)
            .map_err(|e| ServiceError::invalid(format!("protobuf decode: {e}")))?;
        let sample = StatSample::try_from_pb(pb)?;

        // 2) 头字段必须与报文体一致（规范化签名串的输入）
        if h.host_id != sample.host_id || h.key_id != sample.key_id {
            return Err(ServiceError::Unauthorized("header/body identity mismatch".into()));
        }
        if h.ts != sample.ts || h.seq != sample.seq {
            return Err(ServiceError::invalid("header/body ts or seq mismatch"));
        }

        // 3) 时间窗 ±300s
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_secs() as i64)
            .unwrap_or(0);
        if !hmac::ts_within_window(h.ts, now) {
            return Err(ServiceError::invalid(format!(
                "timestamp {} outside ±{}s window",
                h.ts,
                hmac::TS_WINDOW_SECS
            )));
        }

        // 4) 凭证查找 + 密钥派生 + 签名校验
        let (cred_id, seq_last) = self.lookup_credential(&sample.host_id, &sample.key_id, now).await?;
        let secret = derive_credential_secret(&self.master_key, &sample.host_id, &sample.key_id);
        let canonical = hmac::canonical_for_body(&h.host_id, &h.key_id, h.ts, h.seq, body);
        if !hmac::verify(&secret, &canonical, &h.signature) {
            return Err(ServiceError::Unauthorized("hmac signature mismatch".into()));
        }

        // 5) 初始序号判定（Replay 提前 ack，不投队列；显式 reset 需进事务同步 seq_last）
        let verdict = check_seq(h.seq, seq_last);
        if verdict == SeqVerdict::Replay && !sample.seq_reset {
            return Ok(IngestOutcome::Replayed { seq_last });
        }

        // 6) 单事务提交（短事务；seq_last 推进 + 数据插入同一事务）
        let host_id = sample.host_id.clone();
        let key_id = sample.key_id.clone();
        let sample2 = sample.clone();
        let reset = sample.seq_reset;
        let ack = self
            .queue
            .submit_high_ack(move |conn| ingest_tx(conn, &sample2, &host_id, &key_id, cred_id, reset))
            .await?;
        match ack {
            Ack::Ingest(IngestVerdict::Accept) => Ok(IngestOutcome::Accepted { seq_last: sample.seq }),
            Ack::Ingest(IngestVerdict::Replay) => {
                // 重放/碰撞路径可能在事务内向前同步了 seq_last，回读真实值返回给客户端
                let seq_last = self.read_seq_last(cred_id).await?;
                Ok(IngestOutcome::Replayed { seq_last })
            }
            Ack::Ingest(IngestVerdict::Gap) => Err(ServiceError::invalid("sequence gap: resend from seq_last+1")),
            Ack::Ok => Err(ServiceError::internal("unexpected ack")),
        }
    }

    async fn read_seq_last(&self, cred_id: i64) -> Result<u64> {
        let conn = self.store.read()?;
        tokio::task::spawn_blocking(move || {
            conn.query_row("SELECT seq_last FROM host_credentials WHERE id=?1", [cred_id], |r| {
                Ok::<_, rusqlite::Error>(r.get::<_, i64>(0)? as u64)
            })
            .map_err(ServiceError::Db)
        })
        .await
        .map_err(|e| ServiceError::internal(format!("seq_last read panic: {e}")))?
    }

    async fn lookup_credential(&self, host_name: &str, key_id: &str, now: i64) -> Result<(i64, u64)> {
        let conn = self.store.read()?;
        let host_name = host_name.to_string();
        let key_id = key_id.to_string();
        tokio::task::spawn_blocking(move || {
            conn.query_row(
                "SELECT c.id, c.seq_last FROM host_credentials c \
                 JOIN hosts h ON h.id = c.host_id \
                 WHERE h.name = ?1 AND c.key_id = ?2 \
                   AND c.revoked_at IS NULL \
                   AND (c.expires_at IS NULL OR c.expires_at > ?3)",
                rusqlite::params![host_name, key_id, now],
                |r| Ok((r.get::<_, i64>(0)?, r.get::<_, i64>(1)? as u64)),
            )
            .map_err(|e| match e {
                rusqlite::Error::QueryReturnedNoRows => {
                    ServiceError::Unauthorized(format!("unknown credential {host_name}/{key_id}"))
                }
                other => ServiceError::Db(other),
            })
        })
        .await
        .map_err(|e| ServiceError::internal(format!("credential read panic: {e}")))?
    }
}

fn ingest_tx(
    conn: &mut rusqlite::Connection,
    sample: &StatSample,
    host_name: &str,
    _key_id: &str,
    cred_id: i64,
    seq_reset: bool,
) -> Result<Ack> {
    let tx = conn.transaction()?;

    // 事务内重查 seq_last（单 writer 串行，实际不会变化；防御性检查）
    let mut cur: u64 = tx.query_row("SELECT seq_last FROM host_credentials WHERE id=?1", [cred_id], |r| {
        Ok::<_, rusqlite::Error>(r.get::<_, i64>(0)? as u64)
    })?;
    let verdict = check_seq(sample.seq, cur);
    match verdict {
        SeqVerdict::Accept => {}
        SeqVerdict::Replay => {
            // 显式带签名的重同步：仅向前把本凭证 seq_last 同步到主机已用最大 seq（绝不回退）
            if seq_reset {
                let host_id: i64 = tx.query_row("SELECT id FROM hosts WHERE name=?1", [host_name], |r| r.get(0))?;
                let host_max: i64 = tx.query_row(
                    "SELECT COALESCE(MAX(seq), 0) FROM stats_raw WHERE host_id=?1",
                    [host_id],
                    |r| r.get(0),
                )?;
                let target = cur.max(host_max as u64);
                if target > cur {
                    tx.execute(
                        "UPDATE host_credentials SET seq_last=?1 WHERE id=?2",
                        rusqlite::params![target as i64, cred_id],
                    )?;
                }
            }
            tx.commit()?;
            return Ok(Ack::Ingest(IngestVerdict::Replay));
        }
        SeqVerdict::Gap => {
            if seq_reset {
                // 显式带签名的跳号/重同步：向前推进到 seq-1 并接受本样本（仅前跳，不回退）
                cur = sample.seq - 1;
                tx.execute(
                    "UPDATE host_credentials SET seq_last=?1 WHERE id=?2",
                    rusqlite::params![cur as i64, cred_id],
                )?;
            } else {
                tx.commit()?;
                return Ok(Ack::Ingest(IngestVerdict::Gap));
            }
        }
    }

    // host_id: name → hosts.id（FK 依赖）
    let host_id: i64 = tx.query_row("SELECT id FROM hosts WHERE name=?1", [host_name], |r| r.get(0))?;

    // 唯一索引 (host_id, seq) 是**主机级**的（Schema v1 契约），而 seq_last 按**凭证**记录：
    // 同一主机轮换 key 后从 1 重发时可能撞上旧 key 已占用序号（不同 ts）。
    // 单 writer 串行下：若序号已被占用，按幂等（Replay）确认，并把当前凭证 seq_last 推进到该序号，
    // 客户端继续 seq+1 直到追上旧 key 的最大序号（收敛，不 500）。
    let seq_occupied: Option<i64> = tx
        .query_row(
            "SELECT 1 FROM stats_raw WHERE host_id=?1 AND seq=?2",
            rusqlite::params![host_id, sample.seq as i64],
            |r| r.get::<_, i64>(0),
        )
        .ok();
    if seq_occupied.is_some() {
        // 直接跳到主机已占用的最大序号（轮换收敛，客户端仅需 1-2 轮追补）
        tx.execute(
            "UPDATE host_credentials SET seq_last = \
             (SELECT COALESCE(MAX(seq), 0) FROM stats_raw WHERE host_id=?1) \
             WHERE id=?2",
            rusqlite::params![host_id, cred_id],
        )?;
        tx.commit()?;
        return Ok(Ack::Ingest(IngestVerdict::Replay));
    }

    tx.execute(
        "INSERT INTO stats_raw(host_id, ts, seq, cpu, load_1, load_5, load_15,
             memory_total, memory_used, swap_total, swap_used,
             network_in, network_out, network_rx, network_tx,
             online4, online6, tcp_estab, udp, process, thread)
         VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14,?15,?16,?17,?18,?19,?20,?21)
         ON CONFLICT(host_id, ts) DO UPDATE SET
            seq=excluded.seq, cpu=excluded.cpu, load_1=excluded.load_1, load_5=excluded.load_5,
            load_15=excluded.load_15, memory_total=excluded.memory_total, memory_used=excluded.memory_used,
            swap_total=excluded.swap_total, swap_used=excluded.swap_used,
            network_in=excluded.network_in, network_out=excluded.network_out,
            network_rx=excluded.network_rx, network_tx=excluded.network_tx,
            online4=excluded.online4, online6=excluded.online6,
            tcp_estab=excluded.tcp_estab, udp=excluded.udp, process=excluded.process, thread=excluded.thread",
        rusqlite::params![
            host_id,
            sample.ts,
            sample.seq as i64,
            sample.cpu,
            sample.load_1,
            sample.load_5,
            sample.load_15,
            sample.memory_total,
            sample.memory_used,
            sample.swap_total,
            sample.swap_used,
            sample.network_in,
            sample.network_out,
            sample.network_rx,
            sample.network_tx,
            sample.online4.map(|b| b as i64),
            sample.online6.map(|b| b as i64),
            sample.tcp_estab,
            sample.udp,
            sample.process,
            sample.thread
        ],
    )?;

    for d in &sample.disks {
        tx.execute(
            "INSERT INTO disk_snapshots(host_id, ts, mount, fs, total, used, free)
             VALUES(?1,?2,?3,?4,?5,?6,?7)
             ON CONFLICT(host_id, ts, mount) DO UPDATE SET
                fs=excluded.fs, total=excluded.total, used=excluded.used, free=excluded.free",
            rusqlite::params![host_id, sample.ts, d.mount, d.fs, d.total, d.used, d.free],
        )?;
    }
    for n in &sample.net_quality {
        tx.execute(
            "INSERT INTO net_quality(host_id, ts, carrier, latency_ms, loss_rate)
             VALUES(?1,?2,?3,?4,?5)
             ON CONFLICT(host_id, ts, carrier) DO UPDATE SET
                latency_ms=excluded.latency_ms, loss_rate=excluded.loss_rate",
            rusqlite::params![host_id, sample.ts, n.carrier, n.latency_ms, n.loss_rate],
        )?;
    }
    for c in &sample.custom {
        tx.execute(
            "INSERT INTO custom_metrics_raw(host_id, ts, key, value)
             VALUES(?1,?2,?3,?4)
             ON CONFLICT(host_id, ts, key) DO UPDATE SET value=excluded.value",
            rusqlite::params![host_id, sample.ts, c.key, c.value],
        )?;
    }

    // sys_info 不落 stats_raw（Schema v1 无列）：随上报持久化到 hosts.meta_json($.sys_info)，
    // 快照/运行时长由此恢复；json_set 只写 $.sys_info，不覆盖 labels/location 等。
    if let Some(si) = &sample.sys_info {
        let json = serde_json::to_string(si).map_err(|e| ServiceError::internal(format!("sys_info json: {e}")))?;
        tx.execute(
            "UPDATE hosts SET meta_json = json_set(COALESCE(meta_json, '{}'), '$.sys_info', json(?1)) \
             WHERE id = ?2",
            rusqlite::params![json, host_id],
        )?;
    }

    // vnStat 月流量（可选）：按 (host, month, iface) 幂等 upsert。
    // 这是“月流量”的唯一事实源；不参与 stats_raw/agg 的 MAX/SUM 派生。
    if let Some(v) = &sample.vnstat {
        tx.execute(
            "INSERT INTO vnstat_monthly(host_id, month, iface, rx_bytes, tx_bytes, collected_at, updated_at)
             VALUES(?1,?2,?3,?4,?5,?6,?7)
             ON CONFLICT(host_id, month, iface) DO UPDATE SET
                rx_bytes=excluded.rx_bytes,
                tx_bytes=excluded.tx_bytes,
                collected_at=excluded.collected_at,
                updated_at=excluded.updated_at",
            rusqlite::params![
                host_id,
                v.month,
                v.iface,
                v.rx_bytes,
                v.tx_bytes,
                if v.collected_at > 0 { v.collected_at } else { sample.ts },
                sample.ts
            ],
        )?;
    }

    // 条件写：仅当未被并发推进——单 writer 下恒成立
    let updated = tx.execute(
        "UPDATE host_credentials SET seq_last=?1 WHERE id=?2 AND seq_last=?3",
        rusqlite::params![sample.seq as i64, cred_id, cur as i64],
    )?;
    if updated == 0 {
        tx.commit()?;
        return Ok(Ack::Ingest(IngestVerdict::Replay));
    }

    tx.commit()?;
    Ok(Ack::Ingest(IngestVerdict::Accept))
}
