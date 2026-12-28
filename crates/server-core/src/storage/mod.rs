//! 存储层（设计 §5.3）：双优先级队列 + dispatcher(biased) → 单一串行短事务 writer + oneshot 确认；
//! 只读连接池；SqliteStore（WAL / PRAGMAs / user_version）；测试用临时文件 MemStore。

pub mod aggregator;
pub mod cleanup;

pub use cleanup::{cleanup_batch, CleanupReport, BATCH_ROWS};

use crate::error::{Result, ServiceError};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Instant;
use tokio::sync::{mpsc, oneshot};

/// 写延迟直方图分桶（毫秒）：用于 Prometheus histogram（可计算分位数）。
pub const WRITE_LATENCY_BUCKETS_MS: [u64; 10] = [1, 5, 10, 25, 50, 100, 250, 500, 1000, 5000];

/// 写队列运行指标（dispatcher 更新；零锁原子变量）。
#[derive(Debug, Default)]
pub struct WriteMetrics {
    pub jobs: AtomicU64,
    pub errors: AtomicU64,
    pub latency_count: AtomicU64,
    pub latency_sum_us: AtomicU64,
    buckets: [AtomicU64; 10],
}

impl WriteMetrics {
    pub fn observe(&self, elapsed: std::time::Duration, ok: bool) {
        self.jobs.fetch_add(1, Ordering::Relaxed);
        if !ok {
            self.errors.fetch_add(1, Ordering::Relaxed);
        }
        let us = elapsed.as_micros().min(u64::MAX as u128) as u64;
        self.latency_count.fetch_add(1, Ordering::Relaxed);
        self.latency_sum_us.fetch_add(us, Ordering::Relaxed);
        let ms = elapsed.as_millis() as u64;
        for (i, bound) in WRITE_LATENCY_BUCKETS_MS.iter().enumerate() {
            if ms <= *bound {
                self.buckets[i].fetch_add(1, Ordering::Relaxed);
            }
        }
    }

    pub fn bucket_counts(&self) -> Vec<u64> {
        self.buckets.iter().map(|b| b.load(Ordering::Relaxed)).collect()
    }

    pub fn sum_seconds(&self) -> f64 {
        self.latency_sum_us.load(Ordering::Relaxed) as f64 / 1_000_000.0
    }
}

/// 写任务执行结果（ingest 需要三态；其余任务只关心 Ok/Err）。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Ack {
    Ok,
    Ingest(IngestVerdict),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IngestVerdict {
    Accept,
    /// seq <= seq_last：已确认，幂等 ack
    Replay,
    /// seq > seq_last + 1：缺口，服务端 400
    Gap,
}

/// 短事务写任务：持有一个即将执行的闭包；闭包内禁止大范围扫描（设计约束）。
pub type WriteFn = Box<dyn FnOnce(&mut rusqlite::Connection) -> Result<Ack> + Send>;

pub struct WriteJob {
    run: WriteFn,
    ack: Option<oneshot::Sender<Result<Ack>>>,
}

/// 双优先级队列：high（ingest/alert/credential）优先于 low（aggregation/cleanup）。
#[derive(Clone)]
pub struct WriteQueue {
    high_tx: mpsc::Sender<WriteJob>,
    low_tx: mpsc::Sender<WriteJob>,
    high_cap: usize,
    low_cap: usize,
    metrics: Arc<WriteMetrics>,
}

impl WriteQueue {
    /// 接收一个已初始化连接的写队列，返回 (队列, dispatcher JoinHandle)。
    /// dispatcher 使用 `tokio::select! { biased; high → ...; low → ... }`，
    /// 执行体在 spawn_blocking 中串行运行 —— 同一时刻只有一个短事务在写。
    pub fn spawn(
        conn: rusqlite::Connection,
        high_cap: usize,
        low_cap: usize,
    ) -> (WriteQueue, tokio::task::JoinHandle<()>) {
        let (high_tx, high_rx) = mpsc::channel::<WriteJob>(high_cap);
        let (low_tx, low_rx) = mpsc::channel::<WriteJob>(low_cap);
        let metrics = Arc::new(WriteMetrics::default());
        let handle = tokio::spawn(dispatcher(high_rx, low_rx, Arc::new(Mutex::new(conn)), metrics.clone()));
        (
            WriteQueue {
                high_tx,
                low_tx,
                high_cap,
                low_cap,
                metrics,
            },
            handle,
        )
    }

    pub fn metrics(&self) -> Arc<WriteMetrics> {
        self.metrics.clone()
    }

    /// 当前排队深度（已入队未消费）。
    pub fn high_depth(&self) -> usize {
        self.high_cap.saturating_sub(self.high_tx.capacity())
    }

    pub fn low_depth(&self) -> usize {
        self.low_cap.saturating_sub(self.low_tx.capacity())
    }

    pub fn high_capacity(&self) -> usize {
        self.high_cap
    }
    pub fn low_capacity(&self) -> usize {
        self.low_cap
    }

    /// high 队列入队（无确认，可丢）；满 → QueueFull。
    pub fn submit_high(&self, f: impl FnOnce(&mut rusqlite::Connection) -> Result<Ack> + Send + 'static) -> Result<()> {
        self.try_send(&self.high_tx, f)
    }

    pub fn submit_low(&self, f: impl FnOnce(&mut rusqlite::Connection) -> Result<Ack> + Send + 'static) -> Result<()> {
        self.try_send(&self.low_tx, f)
    }

    /// high + oneshot 确认（/report 线程等待提交后 204）。
    pub async fn submit_high_ack(
        &self,
        f: impl FnOnce(&mut rusqlite::Connection) -> Result<Ack> + Send + 'static,
    ) -> Result<Ack> {
        self.submit_ack(&self.high_tx, f).await
    }

    /// low + oneshot 确认（聚合/清理每批携带确认：上一级提交成功后才推进后继）。
    pub async fn submit_low_ack(
        &self,
        f: impl FnOnce(&mut rusqlite::Connection) -> Result<Ack> + Send + 'static,
    ) -> Result<Ack> {
        self.submit_ack(&self.low_tx, f).await
    }

    fn try_send(
        &self,
        tx: &mpsc::Sender<WriteJob>,
        f: impl FnOnce(&mut rusqlite::Connection) -> Result<Ack> + Send + 'static,
    ) -> Result<()> {
        let job = WriteJob {
            run: Box::new(f),
            ack: None,
        };
        tx.try_send(job).map_err(|_| ServiceError::QueueFull)
    }

    async fn submit_ack(
        &self,
        tx: &mpsc::Sender<WriteJob>,
        f: impl FnOnce(&mut rusqlite::Connection) -> Result<Ack> + Send + 'static,
    ) -> Result<Ack> {
        let (ack_tx, ack_rx) = oneshot::channel();
        let job = WriteJob {
            run: Box::new(f),
            ack: Some(ack_tx),
        };
        if tx.try_send(job).is_err() {
            return Err(ServiceError::QueueFull);
        }
        ack_rx
            .await
            .map_err(|_| ServiceError::internal("writer dropped before ack"))?
    }
}

async fn dispatcher(
    mut high_rx: mpsc::Receiver<WriteJob>,
    mut low_rx: mpsc::Receiver<WriteJob>,
    conn: Arc<Mutex<rusqlite::Connection>>,
    metrics: Arc<WriteMetrics>,
) {
    loop {
        let job = tokio::select! {
            biased;
            j = high_rx.recv() => j,
            j = low_rx.recv() => j,
        };
        let Some(job) = job else { break };
        let conn2 = conn.clone();
        let started = Instant::now();
        let res = tokio::task::spawn_blocking(move || {
            let mut c = conn2.lock().expect("writer lock poisoned");
            (job.run)(&mut c)
        })
        .await;
        let ack_res = match res {
            Ok(r) => r,
            Err(e) => Err(ServiceError::internal(format!("writer panicked: {e}"))),
        };
        metrics.observe(started.elapsed(), ack_res.is_ok());
        if let Some(tx) = job.ack {
            let _ = tx.send(ack_res);
        }
    }
}

/// 凭证密钥派生（方案B：DB 不存密钥；HKDF-lite = HMAC(master_key, domain || host_id || key_id)）。
pub fn derive_credential_secret(master_key: &[u8], host_id: &str, key_id: &str) -> Vec<u8> {
    use hmac::{Hmac, Mac};
    use sha2::Sha256;
    let mut mac = Hmac::<Sha256>::new_from_slice(master_key).expect("hmac accepts any key");
    mac.update(b"glow-cred-v1\0");
    mac.update(host_id.as_bytes());
    mac.update(b"\0");
    mac.update(key_id.as_bytes());
    mac.finalize().into_bytes().to_vec()
}

/// SQLite 存储：schema 初始化 + PRAGMA 契约 + 只读连接池。
#[derive(Clone)]
pub struct SqliteStore {
    db_path: Option<PathBuf>,
    read_pool: ReadPool,
}

impl SqliteStore {
    /// 打开（或初始化）数据库文件；空库执行 schema 并迁移到最新版本。
    pub fn open(path: &Path) -> Result<SqliteStore> {
        Self::open_with_pool(path, 4)
    }

    /// 打开并指定只读连接池上限（`config.read_pool_size`）。
    pub fn open_with_pool(path: &Path, read_pool_size: u32) -> Result<SqliteStore> {
        if let Some(parent) = path.parent() {
            if !parent.as_os_str().is_empty() {
                std::fs::create_dir_all(parent)?;
            }
        }
        let conn = rusqlite::Connection::open(path)?;
        configure_write(&conn)?;
        check_migrate(&conn)?;
        Ok(SqliteStore {
            db_path: Some(path.to_path_buf()),
            read_pool: ReadPool::new(read_pool_size as usize),
        })
    }

    /// 临时文件（测试用 MemStore）：目录随机，读连接与写连接同库。
    pub fn open_ephemeral() -> Result<SqliteStore> {
        let dir = std::env::temp_dir().join(format!("glow-mem-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir)?;
        Self::open(&dir.join("mem.db"))
    }

    /// 仅读写连接共存的内存库（不可读场景由测试自行规避）。
    #[cfg(test)]
    pub fn open_in_memory() -> Result<SqliteStore> {
        let conn = rusqlite::Connection::open_in_memory()?;
        configure_write(&conn)?;
        check_migrate(&conn)?;
        Ok(SqliteStore {
            db_path: None,
            read_pool: ReadPool::new(4),
        })
    }

    /// 为 writer 打开一个写连接（完整 PRAGMA；schema 已就绪）。
    pub fn open_writer(&self) -> Result<rusqlite::Connection> {
        let conn = match &self.db_path {
            Some(p) => rusqlite::Connection::open(p)?,
            None => rusqlite::Connection::open_in_memory()?,
        };
        configure_write(&conn)?;
        Ok(conn)
    }

    /// 只读连接（借出后 `Deref` 为 `Connection`，Drop 时归还池）。
    pub fn read(&self) -> Result<ReadConn> {
        self.read_pool.get(&self.db_path)
    }

    pub fn read_pool(&self) -> &ReadPool {
        &self.read_pool
    }

    pub fn db_path(&self) -> Option<&Path> {
        self.db_path.as_deref()
    }
}

fn configure_write(conn: &rusqlite::Connection) -> Result<()> {
    conn.pragma_update(None, "journal_mode", "WAL")?;
    conn.pragma_update(None, "synchronous", "NORMAL")?;
    // 每个连接初始化执行（设计 §5.2 关键约束）
    conn.pragma_update(None, "foreign_keys", "ON")?;
    conn.pragma_update(None, "busy_timeout", 5000)?;
    Ok(())
}

fn check_migrate(conn: &rusqlite::Connection) -> Result<()> {
    let mut version: i64 = conn.query_row("PRAGMA user_version", [], |r| r.get(0))?;
    if version == 0 {
        conn.execute_batch(SCHEMA_SQL)?;
        version = conn.query_row("PRAGMA user_version", [], |r| r.get(0))?;
        if version != 1 {
            return Err(ServiceError::internal(format!(
                "schema init left user_version={version}"
            )));
        }
    }
    if version == 1 {
        conn.execute_batch(SCHEMA_V2_SQL)?;
        version = conn.query_row("PRAGMA user_version", [], |r| r.get(0))?;
        if version != 2 {
            return Err(ServiceError::internal(format!(
                "migration v2 left user_version={version}"
            )));
        }
    }
    if version == 2 {
        // v1 的 alert_transitions 是 WITHOUT ROWID + INTEGER PRIMARY KEY → 不会自增，
        // 任何 INSERT 都失败；v3 重建为 rowid 表（M3 引擎实测发现）。
        conn.execute_batch(SCHEMA_V3_SQL)?;
        version = conn.query_row("PRAGMA user_version", [], |r| r.get(0))?;
        if version != 3 {
            return Err(ServiceError::internal(format!(
                "migration v3 left user_version={version}"
            )));
        }
    }
    if version == 3 {
        conn.execute_batch(SCHEMA_V4_SQL)?;
        version = conn.query_row("PRAGMA user_version", [], |r| r.get(0))?;
        if version != 4 {
            return Err(ServiceError::internal(format!(
                "migration v4 left user_version={version}"
            )));
        }
    }
    if version == 4 {
        conn.execute_batch(SCHEMA_V5_SQL)?;
        version = conn.query_row("PRAGMA user_version", [], |r| r.get(0))?;
        if version != 5 {
            return Err(ServiceError::internal(format!(
                "migration v5 left user_version={version}"
            )));
        }
    }
    if version != 5 {
        return Err(ServiceError::invalid(format!(
            "unsupported schema user_version={version} (expected 5)"
        )));
    }
    Ok(())
}

pub const SCHEMA_SQL: &str = include_str!(concat!(env!("CARGO_MANIFEST_DIR"), "/../../schema/schema.sql"));

/// v1 → v2：一次性注册码落库（重启不复活）
pub const SCHEMA_V2_SQL: &str = include_str!(concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../../schema/migrations/002_registration_codes.sql"
));

/// v2 → v3：修复 `alert_transitions` 自增主键（WITHOUT ROWID + INTEGER PRIMARY KEY 不会自增）
pub const SCHEMA_V3_SQL: &str = include_str!(concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../../schema/migrations/003_alert_transitions_autoid.sql"
));

/// v3 → v4：vnStat 月度流量表（月流量唯一事实源；不参与 raw/agg 派生）
pub const SCHEMA_V4_SQL: &str = include_str!(concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../../schema/migrations/004_vnstat_monthly.sql"
));

/// v4 → v5：外部探测告警状态表（probe_alert_state / probe_alert_transitions）。
pub const SCHEMA_V5_SQL: &str = include_str!(concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../../schema/migrations/005_probe_alert_state.sql"
));

/// 当前 schema 版本（= 最后一个迁移文件的编号）。
pub const SCHEMA_VERSION: i64 = 5;

/// 极简只读连接池：上限 = `read_pool_size`；借出时 `Deref`，Drop 时自动归还。
/// 超过上限时阻塞等待（调用方均在 `spawn_blocking` 中），不会无界开连接。
pub struct ReadPool {
    shared: Arc<PoolShared>,
}

struct PoolShared {
    state: Mutex<PoolState>,
    cv: std::sync::Condvar,
    max: usize,
}

struct PoolState {
    idle: Vec<rusqlite::Connection>,
    live: usize,
}

impl Clone for ReadPool {
    fn clone(&self) -> Self {
        ReadPool {
            shared: self.shared.clone(),
        }
    }
}

/// 借出的只读连接（Drop 时归还池中；池满则关闭）。
pub struct ReadConn {
    conn: Option<rusqlite::Connection>,
    shared: Arc<PoolShared>,
}

impl std::ops::Deref for ReadConn {
    type Target = rusqlite::Connection;
    fn deref(&self) -> &Self::Target {
        self.conn.as_ref().expect("read conn already released")
    }
}

impl Drop for ReadConn {
    fn drop(&mut self) {
        let Some(conn) = self.conn.take() else { return };
        let mut st = self.shared.state.lock().expect("read pool poisoned");
        if st.idle.len() < self.shared.max {
            st.idle.push(conn);
        } else {
            st.live = st.live.saturating_sub(1);
        }
        drop(st);
        self.shared.cv.notify_one();
    }
}

impl ReadPool {
    fn new(max: usize) -> ReadPool {
        ReadPool {
            shared: Arc::new(PoolShared {
                state: Mutex::new(PoolState {
                    idle: Vec::new(),
                    live: 0,
                }),
                cv: std::sync::Condvar::new(),
                max: max.max(1),
            }),
        }
    }

    /// 取连接：池中有则复用；未达上限则新开；否则等待归还（有上限 → 不会无界开连接）。
    pub fn get(&self, db_path: &Option<PathBuf>) -> Result<ReadConn> {
        let mut st = self.shared.state.lock().expect("read pool poisoned");
        loop {
            if let Some(conn) = st.idle.pop() {
                return Ok(ReadConn {
                    conn: Some(conn),
                    shared: self.shared.clone(),
                });
            }
            if st.live < self.shared.max {
                st.live += 1;
                drop(st);
                let opened = match db_path {
                    Some(p) => open_read_conn(p),
                    None => Err(ServiceError::internal("in-memory DB has no readable connections")),
                };
                return match opened {
                    Ok(conn) => Ok(ReadConn {
                        conn: Some(conn),
                        shared: self.shared.clone(),
                    }),
                    Err(e) => {
                        let mut st = self.shared.state.lock().expect("read pool poisoned");
                        st.live = st.live.saturating_sub(1);
                        drop(st);
                        self.shared.cv.notify_one();
                        Err(e)
                    }
                };
            }
            st = self
                .shared
                .cv
                .wait(st)
                .map_err(|_| ServiceError::internal("read pool poisoned"))?;
        }
    }
}

fn open_read_conn(path: &Path) -> Result<rusqlite::Connection> {
    let c = rusqlite::Connection::open(path)?;
    c.pragma_update(None, "query_only", "ON")?;
    c.pragma_update(None, "foreign_keys", "ON")?;
    c.pragma_update(None, "busy_timeout", 5000)?;
    Ok(c)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn writer_priority_high_before_low() {
        let store = SqliteStore::open_ephemeral().unwrap();
        let writer = store.open_writer().unwrap();
        let (q, handle) = WriteQueue::spawn(writer, 8, 8);
        let order = Arc::new(Mutex::new(Vec::<&'static str>::new()));

        // a：占用 writer 的低优慢任务（阻塞直到释放）
        let (tx_a, rx_a) = std::sync::mpsc::channel::<()>();
        q.submit_low(move |_| {
            rx_a.recv().unwrap();
            Ok(Ack::Ok)
        })
        .unwrap();
        // 等 dispatcher 取走 a 并进入 spawn_blocking
        tokio::time::sleep(std::time::Duration::from_millis(80)).await;

        // b（low）与 c（high）同时排队 → biased select 必须先消费 c
        let o_b = order.clone();
        let q_b = q.clone();
        let h_b = tokio::spawn(async move {
            q_b.submit_low_ack(move |_| {
                o_b.lock().unwrap().push("low");
                Ok(Ack::Ok)
            })
            .await
        });
        let o_c = order.clone();
        let q_c = q.clone();
        let h_c = tokio::spawn(async move {
            q_c.submit_high_ack(move |_| {
                o_c.lock().unwrap().push("high");
                Ok(Ack::Ok)
            })
            .await
        });
        // 释放 a，让 dispatcher 在 b/c 排队状态下做 biased 选择
        tx_a.send(()).unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        // b/c 的 ack 必须已到达（c 先于 b 完成）
        h_b.await.unwrap().unwrap();
        h_c.await.unwrap().unwrap();

        let order = order.lock().unwrap();
        assert_eq!(
            *order,
            vec!["high", "low"],
            "dispatcher must prefer high queue (biased select)"
        );
        handle.abort();
    }

    #[tokio::test]
    async fn queue_full_returns_error() {
        let store = SqliteStore::open_ephemeral().unwrap();
        let writer = store.open_writer().unwrap();
        let (q, handle) = WriteQueue::spawn(writer, 1, 1);
        // 占住唯一槽位（慢任务）
        let (tx_a, rx_a) = std::sync::mpsc::channel::<()>();
        q.submit_low(move |_| {
            rx_a.recv().unwrap();
            Ok(Ack::Ok)
        })
        .unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(80)).await;
        // 第二个任务填满槽位
        assert!(q.submit_high(|_| Ok(Ack::Ok)).is_ok());
        // 第三个必然被 try_send 拒绝（QueueFull → 429）
        let res = q.submit_high(|_| Ok(Ack::Ok));
        assert!(matches!(res, Err(ServiceError::QueueFull)));
        tx_a.send(()).unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        handle.abort();
    }

    #[tokio::test]
    async fn short_transaction_roundtrip() {
        let store = SqliteStore::open_ephemeral().unwrap();
        let writer = store.open_writer().unwrap();
        let (q, handle) = WriteQueue::spawn(writer, 8, 8);
        q.submit_high_ack(|conn| {
            let tx = conn.transaction()?;
            tx.execute_batch(
                "INSERT INTO hosts(name, alias, group_id, meta_json, created_at, updated_at) \
                 VALUES('h1','','', '{}', 1, 1)",
            )?;
            tx.commit()?;
            Ok(Ack::Ok)
        })
        .await
        .unwrap();
        drop(q);
        handle.abort();
        // 用独立连接验证已提交
        let conn = rusqlite::Connection::open(store.db_path().unwrap()).unwrap();
        let n: i64 = conn.query_row("SELECT COUNT(*) FROM hosts", [], |r| r.get(0)).unwrap();
        assert_eq!(n, 1);
    }
}
