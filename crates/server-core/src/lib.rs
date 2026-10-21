//! server-core：无 HTTP 依赖的核心库（设计 §2.3 领域纯净）。
//! 模块：domain / config / storage（双队列 writer + 只读池 + 聚合）/ service / ingest / register。

pub mod admin;
pub mod alert;
pub mod config;
pub mod domain;
pub mod error;
pub mod heartbeat;
pub mod ingest;
pub mod register;
pub mod service;
pub mod storage;

pub use admin::{hash_password, verify_password};
pub use alert::engine::{AlertEngine, EngineConfig};
pub use alert::outbox::{ChannelRegistry, Notifier, NotifyEvent, OutboxWorker};
pub use alert::store::RuleInput;
pub use alert::{Action, Phase, Rule, WindowScope};
pub use config::TypedConfig;
pub use domain::*;
pub use error::{Result, ServiceError};
pub use heartbeat::Health;
pub use ingest::{IngestHeaders, IngestOutcome, IngestService};
pub use register::{Registered, Registry};
pub use service::{AlertQuery, IncidentQuery, QueryService, SqlQueryService};
pub use storage::{cleanup_batch, Ack, CleanupReport, IngestVerdict, SqliteStore, WriteQueue, BATCH_ROWS};

pub mod time {
    /// UTC 秒（统一时间源；测试可用虚拟时钟替代）。
    pub fn now_seconds() -> i64 {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_secs() as i64)
            .unwrap_or(0)
    }
}
