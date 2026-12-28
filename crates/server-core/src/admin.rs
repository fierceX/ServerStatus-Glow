//! 管理域支撑（M4）：审计日志 + 用户/API key（argon2 哈希）。
//!
//! 领域纯净：不依赖 axum；HTTP 层（`crates/server`）只做 DTO 与鉴权中间件。

use crate::error::{Result, ServiceError};
use argon2::password_hash::{PasswordHash, PasswordHasher, PasswordVerifier, SaltString};
use argon2::Argon2;
use rusqlite::{params, Connection, OptionalExtension};
use sha2::{Digest, Sha256};

#[derive(Debug, Clone)]
pub struct UserRow {
    pub id: i64,
    pub username: String,
    pub role: String,
    pub group_scope: String,
    pub created_at: i64,
}

#[derive(Debug, Clone)]
pub struct UserAuth {
    pub id: i64,
    pub username: String,
    pub role: String,
    pub group_scope: String,
    pub password_hash: String,
}

pub fn hash_password(password: &str) -> Result<String> {
    // 用 UUIDv4 字节作为盐（16B，唯一；避免引入 rand_core/getrandom 特性依赖）
    let salt = SaltString::encode_b64(uuid::Uuid::new_v4().as_bytes())
        .map_err(|e| ServiceError::internal(format!("salt: {e}")))?;
    Argon2::default()
        .hash_password(password.as_bytes(), &salt)
        .map(|h| h.to_string())
        .map_err(|e| ServiceError::internal(format!("password hash: {e}")))
}

pub fn verify_password(password: &str, hash: &str) -> bool {
    PasswordHash::new(hash)
        .map(|parsed| Argon2::default().verify_password(password.as_bytes(), &parsed).is_ok())
        .unwrap_or(false)
}

pub fn sha256_hex(s: &str) -> String {
    let mut h = Sha256::new();
    h.update(s.as_bytes());
    h.finalize().iter().map(|b| format!("{b:02x}")).collect()
}

pub fn list_users(conn: &Connection) -> Result<Vec<UserRow>> {
    let mut stmt = conn.prepare("SELECT id, username, role, group_scope, created_at FROM users ORDER BY id")?;
    let rows = stmt
        .query_map([], |r| {
            Ok(UserRow {
                id: r.get(0)?,
                username: r.get(1)?,
                role: r.get(2)?,
                group_scope: r.get(3)?,
                created_at: r.get(4)?,
            })
        })?
        .collect::<std::result::Result<Vec<_>, _>>()?;
    Ok(rows)
}

pub fn find_user(conn: &Connection, username: &str) -> Result<Option<UserAuth>> {
    Ok(conn
        .query_row(
            "SELECT id, username, password_hash, role, group_scope FROM users WHERE username=?1",
            [username],
            |r| {
                Ok(UserAuth {
                    id: r.get(0)?,
                    username: r.get(1)?,
                    password_hash: r.get(2)?,
                    role: r.get(3)?,
                    group_scope: r.get(4)?,
                })
            },
        )
        .optional()?)
}

pub fn create_user(conn: &Connection, username: &str, password: &str, role: &str, group_scope: &str) -> Result<i64> {
    if username.trim().is_empty() || password.len() < 6 {
        return Err(ServiceError::invalid("username required and password >= 6 chars"));
    }
    if !matches!(role, "admin" | "viewer") {
        return Err(ServiceError::invalid("role must be admin|viewer"));
    }
    let hash = hash_password(password)?;
    let now = crate::time::now_seconds();
    conn.execute(
        "INSERT INTO users(username, password_hash, role, group_scope, created_at)
         VALUES(?1,?2,?3,?4,?5)",
        params![username.trim(), hash, role, group_scope, now],
    )
    .map_err(|e| match e {
        rusqlite::Error::SqliteFailure(err, _) if err.code == rusqlite::ErrorCode::ConstraintViolation => {
            ServiceError::invalid(format!("user {username} already exists"))
        }
        other => ServiceError::Db(other),
    })?;
    Ok(conn.last_insert_rowid())
}

pub fn delete_user(conn: &Connection, id: i64) -> Result<bool> {
    Ok(conn.execute("DELETE FROM users WHERE id=?1", [id])? > 0)
}

/// 生成并保存 API key（返回明文一次；DB 只存 sha256）。
pub fn issue_api_key(conn: &Connection, user_id: i64) -> Result<Option<String>> {
    let exists: Option<i64> = conn
        .query_row("SELECT id FROM users WHERE id=?1", [user_id], |r| r.get(0))
        .optional()?;
    if exists.is_none() {
        return Ok(None);
    }
    let key = format!("glow_{}", uuid::Uuid::new_v4().simple());
    let hash = sha256_hex(&key);
    conn.execute("UPDATE users SET api_key_hash=?2 WHERE id=?1", params![user_id, hash])?;
    Ok(Some(key))
}

pub fn find_by_api_key(conn: &Connection, api_key: &str) -> Result<Option<(String, String, String)>> {
    let hash = sha256_hex(api_key);
    Ok(conn
        .query_row(
            "SELECT username, role, group_scope FROM users WHERE api_key_hash=?1",
            [hash],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .optional()?)
}

pub fn audit(conn: &Connection, actor: &str, action: &str, target: &str, detail: &serde_json::Value) -> Result<()> {
    conn.execute(
        "INSERT INTO audit_log(actor, action, target, detail_json, ts) VALUES(?1,?2,?3,?4,?5)",
        params![actor, action, target, detail.to_string(), crate::time::now_seconds()],
    )?;
    Ok(())
}

pub type AuditRow = (i64, String, String, String, i64);

pub fn list_audit(conn: &Connection, limit: i64) -> Result<Vec<AuditRow>> {
    let mut stmt = conn.prepare("SELECT id, actor, action, target, ts FROM audit_log ORDER BY id DESC LIMIT ?1")?;
    let rows = stmt
        .query_map([limit.clamp(1, 500)], |r| {
            Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?))
        })?
        .collect::<std::result::Result<Vec<_>, _>>()?;
    Ok(rows)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::SqliteStore;

    #[test]
    fn password_hash_roundtrip_and_api_key() {
        let store = SqliteStore::open_ephemeral().unwrap();
        let conn = store.open_writer().unwrap();
        let id = create_user(&conn, "alice", "secret123", "admin", "").unwrap();
        let u = find_user(&conn, "alice").unwrap().unwrap();
        assert_eq!(u.role, "admin");
        assert!(verify_password("secret123", &u.password_hash));
        assert!(!verify_password("wrong", &u.password_hash));
        assert_eq!(u.id, id);

        // 重复用户名拒绝
        assert!(create_user(&conn, "alice", "another1", "viewer", "").is_err());

        let key = issue_api_key(&conn, id).unwrap().unwrap();
        let found = find_by_api_key(&conn, &key).unwrap().unwrap();
        assert_eq!(found.0, "alice");
        assert_eq!(found.1, "admin");
        assert_eq!(found.2, "");
        assert!(find_by_api_key(&conn, "glow_wrong").unwrap().is_none());

        audit(
            &conn,
            "tester",
            "user.create",
            "alice",
            &serde_json::json!({"role":"admin"}),
        )
        .unwrap();
        assert_eq!(list_audit(&conn, 10).unwrap().len(), 1);
        assert!(delete_user(&conn, id).unwrap());
    }
}
