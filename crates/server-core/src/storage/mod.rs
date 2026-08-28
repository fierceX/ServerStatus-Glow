//! 存储层（设计 §5.3）：双优先级队列 + dispatcher(biased) → 单一串行短事务 writer + oneshot 确认；
//! 只读连接池；SqliteStore（WAL / PRAGMAs / user_version）；测试用临时文件 MemStore。

pub mod aggregator;

use crate::error::{Result, ServiceError};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use tokio::sync::{mpsc, oneshot};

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
        let handle = tokio::spawn(dispatcher(high_rx, low_rx, Arc::new(Mutex::new(conn))));
        (
            WriteQueue {
                high_tx,
                low_tx,
                high_cap,
                low_cap,
            },
            handle,
        )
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
) {
    loop {
        let job = tokio::select! {
            biased;
            j = high_rx.recv() => j,
            j = low_rx.recv() => j,
        };
        let Some(job) = job else { break };
        let conn2 = conn.clone();
        let res = tokio::task::spawn_blocking(move || {
            let mut c = conn2.lock().expect("writer lock poisoned");
            (job.run)(&mut c)
        })
        .await;
        let ack_res = match res {
            Ok(r) => r,
            Err(e) => Err(ServiceError::internal(format!("writer panicked: {e}"))),
        };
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
    /// 打开（或初始化）数据库文件；空库执行 schema/schema.sql，`user_version` 校验。
    pub fn open(path: &Path) -> Result<SqliteStore> {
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
            read_pool: ReadPool::new(),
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
            read_pool: ReadPool::new(),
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

    /// 只读连接池取连接（query_only=ON）。
    pub fn read(&self) -> Result<rusqlite::Connection> {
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
    let version: i64 = conn.query_row("PRAGMA user_version", [], |r| r.get(0))?;
    match version {
        0 => {
            conn.execute_batch(SCHEMA_SQL)?;
            let v: i64 = conn.query_row("PRAGMA user_version", [], |r| r.get(0))?;
            if v != 1 {
                return Err(ServiceError::internal(format!("schema init left user_version={v}")));
            }
            Ok(())
        }
        1 => Ok(()),
        other => Err(ServiceError::invalid(format!(
            "unsupported schema user_version={other} (expected 1)"
        ))),
    }
}

pub const SCHEMA_SQL: &str = include_str!(concat!(env!("CARGO_MANIFEST_DIR"), "/../../schema/schema.sql"));

/// 极简只读连接池：借用-归还；每次归还后复用，读连接互不阻塞。
pub struct ReadPool {
    conns: Arc<Mutex<Vec<rusqlite::Connection>>>,
}

impl Clone for ReadPool {
    fn clone(&self) -> Self {
        ReadPool {
            conns: self.conns.clone(),
        }
    }
}

impl ReadPool {
    fn new() -> ReadPool {
        ReadPool {
            conns: Arc::new(Mutex::new(Vec::new())),
        }
    }

    /// 取连接：池中有则复用，否则新开（query_only=ON）。
    pub fn get(&self, db_path: &Option<PathBuf>) -> Result<rusqlite::Connection> {
        let mut conns = self.conns.lock().expect("read pool poisoned");
        if let Some(c) = conns.pop() {
            return Ok(c);
        }
        let c = match db_path {
            Some(p) => rusqlite::Connection::open(p)?,
            None => {
                drop(conns);
                return Err(ServiceError::internal("in-memory DB has no readable connections"));
            }
        };
        c.pragma_update(None, "query_only", "ON")?;
        c.pragma_update(None, "foreign_keys", "ON")?;
        c.pragma_update(None, "busy_timeout", 5000)?;
        Ok(c)
    }

    pub fn release(&self, conn: rusqlite::Connection) {
        self.conns.lock().expect("read pool poisoned").push(conn);
    }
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
