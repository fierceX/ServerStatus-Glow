//! 主机注册/预置凭证（设计 §7.1）：一次性注册码 → 发放 `host_id/key_id/secret`（secret 不落库，
//! 运行期由 master_key 派生校验；DB 仅存凭证行 + seq_last）。

use crate::error::{Result, ServiceError};
use crate::storage::{Ack, WriteQueue};
use serde::Serialize;
use std::collections::HashSet;
use std::sync::Mutex;

#[derive(Debug, Clone, Serialize)]
pub struct Registered {
    pub host_id: String,
    pub key_id: String,
    pub secret: String,
}

pub struct Registry {
    queue: WriteQueue,
    codes: Mutex<HashSet<String>>,
    rng_seed: u64,
    master_key: Vec<u8>,
}

impl Registry {
    pub fn new(queue: WriteQueue, seed_codes: Vec<String>, master_key: &[u8]) -> Registry {
        Registry {
            queue,
            codes: Mutex::new(seed_codes.into_iter().collect()),
            rng_seed: 0x9E37_79B9_7F4A_7C15,
            master_key: master_key.to_vec(),
        }
    }

    /// 用一次性注册码注册。`name` 为空时生成 `host-<hex12>`。
    pub async fn register(&self, code: &str, name: Option<&str>) -> Result<Registered> {
        {
            let mut codes = self.codes.lock().expect("registry poisoned");
            if !codes.remove(code) {
                return Err(ServiceError::Unauthorized(
                    "invalid or already used registration code".into(),
                ));
            }
        }
        let host_name = match name {
            Some(n) if !n.trim().is_empty() => n.trim().to_string(),
            _ => {
                let mut rng = self.rng_seed;
                rng ^= rng << 13;
                rng ^= rng >> 7;
                rng ^= rng << 17;
                format!("host-{:012x}", rng & 0xFFFF_FFFF_FFFF)
            }
        };
        let key_id = format!("k-{}", uuid::Uuid::new_v4().simple());
        // 方案B：密钥不落库，注册即返回 master_key 派生的确定性 secret（与校验一致）
        let secret = hex(&crate::storage::derive_credential_secret(
            &self.master_key,
            &host_name,
            &key_id,
        ));
        // 凭证写入（host 不存在则创建 —— 注册即托管）
        let host2 = host_name.clone();
        let key2 = key_id.clone();
        let now = crate::time::now_seconds();
        self.queue
            .submit_high_ack(move |conn| {
                let tx = conn.transaction()?;
                tx.execute(
                    "INSERT INTO hosts(name, alias, group_id, meta_json, created_at, updated_at)
                     VALUES(?1, '', '', '{}', ?2, ?2)
                     ON CONFLICT(name) DO UPDATE SET updated_at=excluded.updated_at",
                    rusqlite::params![host2, now],
                )?;
                let host_id: i64 = tx.query_row("SELECT id FROM hosts WHERE name=?1", [&host2], |r| r.get(0))?;
                tx.execute(
                    "INSERT INTO host_credentials(host_id, key_id, seq_last, created_at)
                     VALUES(?1, ?2, 0, ?3)",
                    rusqlite::params![host_id, key2, now],
                )?;
                tx.commit()?;
                Ok(Ack::Ok)
            })
            .await
            .map_err(map_queue_err)?;
        Ok(Registered {
            host_id: host_name,
            key_id,
            secret,
        })
    }
}

fn map_queue_err(e: crate::error::ServiceError) -> crate::error::ServiceError {
    if matches!(e, crate::error::ServiceError::QueueFull) {
        ServiceError::QueueFull
    } else {
        e
    }
}

fn hex(b: &[u8]) -> String {
    b.iter().map(|x| format!("{x:02x}")).collect()
}
