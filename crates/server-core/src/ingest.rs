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
    Accepted,
    /// seq <= seq_last：幂等确认（不写库）
    Replayed,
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

        // 5) 初始序号判定（Replay 提前 ack，不投队列）
        if check_seq(h.seq, seq_last) == SeqVerdict::Replay {
            return Ok(IngestOutcome::Replayed);
        }

        // 6) 单事务提交（短事务；seq_last 推进 + 数据插入同一事务）
        let host_id = sample.host_id.clone();
        let key_id = sample.key_id.clone();
        let sample2 = sample.clone();
        let ack = self
            .queue
            .submit_high_ack(move |conn| ingest_tx(conn, &sample2, &host_id, &key_id, cred_id, seq_last))
            .await?;
        match ack {
            Ack::Ingest(IngestVerdict::Accept) => Ok(IngestOutcome::Accepted),
            Ack::Ingest(IngestVerdict::Replay) => Ok(IngestOutcome::Replayed),
            Ack::Ingest(IngestVerdict::Gap) => Err(ServiceError::invalid("sequence gap: resend from seq_last+1")),
            Ack::Ok => Err(ServiceError::internal("unexpected ack")),
        }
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
    seq_last: u64,
) -> Result<Ack> {
    let tx = conn.transaction()?;

    // 事务内重查 seq_last（单 writer 串行，实际不会变化；防御性检查）
    let cur: u64 = tx.query_row("SELECT seq_last FROM host_credentials WHERE id=?1", [cred_id], |r| {
        Ok::<_, rusqlite::Error>(r.get::<_, i64>(0)? as u64)
    })?;
    let verdict = check_seq(sample.seq, cur);
    let (verdict, cur) = match verdict {
        SeqVerdict::Accept => (IngestVerdict::Accept, cur),
        SeqVerdict::Replay => {
            tx.commit()?;
            return Ok(Ack::Ingest(IngestVerdict::Replay));
        }
        SeqVerdict::Gap => {
            tx.commit()?;
            return Ok(Ack::Ingest(IngestVerdict::Gap));
        }
    };
    let _ = seq_last;

    // host_id: name → hosts.id（FK 依赖）
    let host_id: i64 = tx.query_row("SELECT id FROM hosts WHERE name=?1", [host_name], |r| r.get(0))?;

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

    // seq_last 推进（条件写：仅当未被并发推进——单 writer 下恒成立）
    let updated = tx.execute(
        "UPDATE host_credentials SET seq_last=?1 WHERE id=?2 AND seq_last=?3",
        rusqlite::params![sample.seq as i64, cred_id, cur as i64],
    )?;
    if updated == 0 {
        tx.commit()?;
        return Ok(Ack::Ingest(IngestVerdict::Replay));
    }

    tx.commit()?;
    Ok(Ack::Ingest(verdict))
}
