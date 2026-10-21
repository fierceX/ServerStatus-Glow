//! 主机注册/凭证发放（设计 §7.1）：
//! 一次性注册码 **落库消费**（`registration_codes`，v2 迁移）→ 发放 `host_id/key_id/secret`；
//! secret 不落库，运行期由 master_key 确定性派生校验（DB 仅存凭证行 + seq_last）。
//!
//! 语义要点：
//! - 注册码“一次性”跨进程重启成立：启动时只 `INSERT ... ON CONFLICT DO NOTHING` 回填 TOML 种子，
//!   已消费行的 `used_at` 不会被覆盖（旧实现是内存 HashSet，重启即复活）。
//! - 码消费与 hosts/host_credentials 写入在**同一事务**，失败一起回滚。
//! - 匿名注册使用 UUID 派生主机名（旧实现固定 xorshift seed，永远生成同一个名字）。

use crate::error::{Result, ServiceError};
use crate::storage::{derive_credential_secret, Ack, WriteQueue};
use serde::Serialize;
use uuid::Uuid;

#[derive(Debug, Clone, Serialize)]
pub struct Registered {
    /// 主机名（协议 `ReportRequest.host_id` 语义 = hosts.name）
    pub host_id: String,
    pub key_id: String,
    /// hex(HMAC(master_key, domain||name||key_id))，不落库
    pub secret: String,
}

pub struct Registry {
    queue: WriteQueue,
    master_key: Vec<u8>,
}

impl Registry {
    pub fn new(queue: WriteQueue, master_key: &[u8]) -> Registry {
        Registry {
            queue,
            master_key: master_key.to_vec(),
        }
    }

    /// 把 TOML 种子注册码写入 DB（幂等）。已消费的码保持不变，避免重启后复活。
    pub async fn seed_codes(&self, codes: &[String]) -> Result<()> {
        if codes.is_empty() {
            return Ok(());
        }
        let codes = codes.to_vec();
        let now = crate::time::now_seconds();
        self.queue
            .submit_high_ack(move |conn| {
                let tx = conn.transaction()?;
                for code in &codes {
                    tx.execute(
                        "INSERT INTO registration_codes(code, created_at) VALUES(?1, ?2) \
                         ON CONFLICT(code) DO NOTHING",
                        rusqlite::params![code, now],
                    )?;
                }
                tx.commit()?;
                Ok(Ack::Ok)
            })
            .await?;
        Ok(())
    }

    /// 用一次性注册码注册。`name` 为空时生成 `host-<uuid12>`。
    pub async fn register(&self, code: &str, name: Option<&str>) -> Result<Registered> {
        let host_name = match name {
            Some(n) if !n.trim().is_empty() => n.trim().to_string(),
            _ => anonymous_host_name(),
        };
        let key_id = format!("k-{}", Uuid::new_v4().simple());
        // 方案B：密钥不落库，注册即返回 master_key 派生的确定性 secret（与校验一致）
        let secret = hex(&derive_credential_secret(&self.master_key, &host_name, &key_id));

        let code = code.to_string();
        let host2 = host_name.clone();
        let key2 = key_id.clone();
        let now = crate::time::now_seconds();
        self.queue
            .submit_high_ack(move |conn| {
                let tx = conn.transaction()?;
                // 码消费：条件更新保证并发/重放下只有一次成功
                let consumed = tx.execute(
                    "UPDATE registration_codes SET used_at=?1, used_by=?2 \
                     WHERE code=?3 AND used_at IS NULL",
                    rusqlite::params![now, host2, code],
                )?;
                if consumed == 0 {
                    return Err(ServiceError::Unauthorized(
                        "invalid or already used registration code".into(),
                    ));
                }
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
            .await?;
        Ok(Registered {
            host_id: host_name,
            key_id,
            secret,
        })
    }
}

/// 匿名主机名：UUID 前 12 位十六进制（跨注册唯一）。
fn anonymous_host_name() -> String {
    let id = Uuid::new_v4().simple().to_string();
    format!("host-{}", &id[..12])
}

fn hex(b: &[u8]) -> String {
    b.iter().map(|x| format!("{x:02x}")).collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::SqliteStore;
    use std::sync::Arc;

    fn queue_for(store: &Arc<SqliteStore>) -> (WriteQueue, tokio::task::JoinHandle<()>) {
        let writer = store.open_writer().unwrap();
        WriteQueue::spawn(writer, 64, 64)
    }

    #[tokio::test]
    async fn registration_code_is_single_use_across_restart() {
        let store = Arc::new(SqliteStore::open_ephemeral().unwrap());
        let (queue, handle) = queue_for(&store);

        let r1 = Registry::new(queue.clone(), b"mk");
        r1.seed_codes(&["code-1".into()]).await.unwrap();
        let first = r1.register("code-1", Some("h1")).await.unwrap();
        assert_eq!(first.host_id, "h1");

        // 模拟进程重启：新 Registry 仍从 TOML 拿到同一码，但 DB 已记录 used_at → 不得复活
        let r2 = Registry::new(queue.clone(), b"mk");
        r2.seed_codes(&["code-1".into()]).await.unwrap();
        let err = r2.register("code-1", Some("h2")).await.unwrap_err();
        assert!(matches!(err, ServiceError::Unauthorized(_)), "{err}");

        // 未知码同样拒绝
        assert!(matches!(
            r2.register("nope", Some("h3")).await.unwrap_err(),
            ServiceError::Unauthorized(_)
        ));
        handle.abort();
    }

    #[tokio::test]
    async fn anonymous_host_names_are_unique() {
        let store = Arc::new(SqliteStore::open_ephemeral().unwrap());
        let (queue, handle) = queue_for(&store);
        let reg = Registry::new(queue, b"mk");
        reg.seed_codes(&["c1".into(), "c2".into()]).await.unwrap();
        let a = reg.register("c1", None).await.unwrap();
        let b = reg.register("c2", None).await.unwrap();
        assert!(a.host_id.starts_with("host-"));
        assert_ne!(a.host_id, b.host_id, "anonymous registrations must not collide");
        handle.abort();
    }
}
