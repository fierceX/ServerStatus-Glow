//! TypedConfig（设计 §7.3）：严格解析 + 校验 + 分层覆盖。
//! 分层：`config.toml` → `SSR_*` 环境变量 → `secrets.toml`（最高优先）。
//! 生产默认：`admin_pass`/`jwt_secret` 为空则 fail-fast；仅 `--dev-insecure` 可放行。

use crate::error::{Result, ServiceError};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashSet};
use std::path::{Path, PathBuf};

pub const DEV_PASS: &str = "dev-insecure-pass";
pub const DEV_JWT_SECRET: &str = "dev-insecure-jwt-secret";

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct ConfigFile {
    /// 如 "0.0.0.0:8080"
    pub http_addr: String,
    /// SQLite 文件路径
    pub db_path: String,
    /// 主机离线判定阈值（秒）
    pub offline_secs: u64,
    /// 只读连接池大小
    pub read_pool_size: u32,
    /// 双优先级队列容量（high: ingest/alert/credential; low: aggregation/cleanup）
    pub queue_high_cap: usize,
    pub queue_low_cap: usize,
    pub admin_user: String,
    pub admin_pass: String,
    pub jwt_secret: String,
    /// /internal/* 服务凭证（glow-ai 侧），可为空（禁用内部 API）
    pub internal_token: String,
    /// 受信反向代理 IP/CIDR 列表；仅当直连 peer 命中时信任 X-Forwarded-For
    pub trusted_proxies: Vec<String>,
    /// 一次性注册码（consumed on use）
    pub registration_codes: Vec<String>,
    /// 凭证密钥派生 master key（secrets.toml 或 env 提供）
    pub master_key: String,
    /// TOML 启动种子主机（元数据落库；仅种子，运行期以 DB 为准）
    pub seed_hosts: Vec<SeedHost>,
    pub retention_raw_days: u64,
    pub retention_agg_days: u64,
    pub aggregation: AggregationConfig,
    pub alerts: AlertsConfig,
    /// `off` | `tls` | `mtls`（设计 §17.3）
    pub http_tls: String,
    pub tls_cert: String,
    pub tls_key: String,
    pub tls_client_ca: String,
    /// SQLite 备份（VACUUM INTO），保留份数
    pub backup_enabled: bool,
    pub backup_keep: u32,
    pub static_spa: bool,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct SeedHost {
    pub name: String,
    #[serde(default)]
    pub alias: String,
    #[serde(default)]
    pub group_id: String,
    #[serde(default)]
    pub meta_json: serde_json::Value,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct AggregationConfig {
    /// 级联聚合开关
    pub enabled: bool,
    /// 每粒度扫描间隔（秒；错峰由任务自行 stagger）
    pub tick_secs: u64,
    /// 单批写入 bucket 数上限（设计：≤1000 行/批）
    pub batch_buckets: usize,
    /// 最多扫描到此（秒）；0 = 推到当前时间
    pub max_lookback_secs: u64,
}

/// 通知渠道配置（`[alerts.channels.<name>]`）。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ChannelConfig {
    /// `webhook` | `log`
    #[serde(rename = "type")]
    pub kind: String,
    #[serde(default)]
    pub url: String,
    /// 可选：webhook 请求体 HMAC-SHA256 密钥
    #[serde(default)]
    pub secret: String,
    #[serde(default = "default_channel_timeout_ms")]
    pub timeout_ms: u64,
}

fn default_channel_timeout_ms() -> u64 {
    5000
}

/// 告警引擎（设计 §3.2）：
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct AlertsConfig {
    pub enabled: bool,
    /// 评估间隔（秒）
    pub tick_secs: u64,
    /// 恢复后的冷却时间（秒）：冷却期内不重复通知（状态仍照常评估）
    pub cooldown_secs: i64,
    /// flapping 滑动窗口（秒）与转换次数阈值
    pub flapping_window_secs: i64,
    pub flapping_threshold: i64,
    /// outbox 每轮最多消费行数与最大尝试次数
    pub outbox_batch: usize,
    pub outbox_max_attempts: i64,
    /// 通知渠道（名称 → 配置）；空 = 告警只落库不发送
    pub channels: BTreeMap<String, ChannelConfig>,
}

impl Default for AlertsConfig {
    fn default() -> Self {
        AlertsConfig {
            enabled: true,
            tick_secs: 30,
            cooldown_secs: 300,
            flapping_window_secs: 3600,
            flapping_threshold: 6,
            outbox_batch: 20,
            outbox_max_attempts: 5,
            channels: BTreeMap::new(),
        }
    }
}

impl Default for ConfigFile {
    fn default() -> Self {
        ConfigFile {
            http_addr: "0.0.0.0:8080".into(),
            db_path: "stats.db".into(),
            offline_secs: 60,
            read_pool_size: 4,
            queue_high_cap: 4096,
            queue_low_cap: 4096,
            admin_user: "admin".into(),
            admin_pass: String::new(),
            jwt_secret: String::new(),
            internal_token: String::new(),
            trusted_proxies: vec![],
            registration_codes: vec![],
            master_key: String::new(),
            seed_hosts: vec![],
            retention_raw_days: 7,
            retention_agg_days: 365,
            aggregation: AggregationConfig::default(),
            alerts: AlertsConfig::default(),
            http_tls: "off".into(),
            tls_cert: "certs/server.pem".into(),
            tls_key: "certs/server.key".into(),
            tls_client_ca: "certs/ca.pem".into(),
            backup_enabled: true,
            backup_keep: 7,
            static_spa: true,
        }
    }
}

impl Default for AggregationConfig {
    fn default() -> Self {
        AggregationConfig {
            enabled: true,
            tick_secs: 60,
            batch_buckets: 1000,
            max_lookback_secs: 0,
        }
    }
}

/// 校验后的运行期配置。
#[derive(Debug, Clone)]
pub struct TypedConfig {
    pub file: ConfigFile,
    pub dev_insecure: bool,
    pub config_path: PathBuf,
    pub secrets_path: Option<PathBuf>,
}

impl TypedConfig {
    /// 加载 + 分层 + 校验；`dev_insecure` 仅影响空口令策略。
    /// secrets 文件（可选）：`<config_dir>/secrets.toml`，键：admin_pass/jwt_secret/master_key。
    pub fn load(config_path: &Path, dev_insecure: bool) -> Result<TypedConfig> {
        let text = std::fs::read_to_string(config_path)
            .map_err(|e| ServiceError::invalid(format!("read config {}: {e}", config_path.display())))?;
        let mut cfg: ConfigFile =
            toml::from_str(&text).map_err(|e| ServiceError::invalid(format!("parse config: {e}")))?;

        // 分层 2：SSR_* 环境变量
        apply_env(&mut cfg);

        // 分层 3：secrets.toml（与配置文件同目录）
        let secrets_path = config_path
            .parent()
            .map(|p| p.join("secrets.toml"))
            .filter(|p| p.exists());
        if let Some(sp) = &secrets_path {
            let stext = std::fs::read_to_string(sp)
                .map_err(|e| ServiceError::invalid(format!("read secrets {}: {e}", sp.display())))?;
            let sec: SecretsFile =
                toml::from_str(&stext).map_err(|e| ServiceError::invalid(format!("parse secrets: {e}")))?;
            if !sec.admin_pass.is_empty() {
                cfg.admin_pass = sec.admin_pass;
            }
            if !sec.jwt_secret.is_empty() {
                cfg.jwt_secret = sec.jwt_secret;
            }
            if !sec.master_key.is_empty() {
                cfg.master_key = sec.master_key;
            }
        }

        // --dev-insecure：显式填充开发默认口令（不得留空 → 否则等于空口令可登录）
        if dev_insecure {
            if cfg.admin_pass.is_empty() {
                cfg.admin_pass = DEV_PASS.to_string();
            }
            if cfg.jwt_secret.is_empty() {
                cfg.jwt_secret = DEV_JWT_SECRET.to_string();
            }
        }

        validate(&cfg, dev_insecure)?;
        Ok(TypedConfig {
            file: cfg,
            dev_insecure,
            config_path: config_path.to_path_buf(),
            secrets_path,
        })
    }

    /// `--config-test` 报告（2.4/7.3：覆盖全部规则，输出校验报告）。
    pub fn report(&self) -> String {
        let mut r = String::new();
        r.push_str(&format!("config: {}\n", self.config_path.display()));
        if let Some(sp) = &self.secrets_path {
            r.push_str(&format!("secrets: {}\n", sp.display()));
        }
        r.push_str(&format!("http_addr: {}\n", self.file.http_addr));
        r.push_str(&format!("db_path: {}\n", self.file.db_path));
        r.push_str(&format!("admin_user: {}\n", self.file.admin_user));
        r.push_str(&format!(
            "admin_pass: {}\n",
            if self.dev_insecure && self.file.admin_pass == DEV_PASS {
                "(dev-insecure)"
            } else {
                "set"
            }
        ));
        r.push_str(&format!(
            "jwt_secret: {}\n",
            if self.file.jwt_secret.is_empty() {
                "EMPTY"
            } else {
                "set"
            }
        ));
        r.push_str(&format!(
            "master_key: {}\n",
            if self.file.master_key.is_empty() {
                "EMPTY"
            } else {
                "set"
            }
        ));
        r.push_str(&format!(
            "internal_token: {}\n",
            if self.file.internal_token.is_empty() {
                "(disabled)"
            } else {
                "set"
            }
        ));
        r.push_str(&format!(
            "trusted_proxies: {}\n",
            if self.file.trusted_proxies.is_empty() {
                "(none)".to_string()
            } else {
                self.file.trusted_proxies.join(",")
            }
        ));
        r.push_str(&format!("registration_codes: {}\n", self.file.registration_codes.len()));
        r.push_str(&format!("seed_hosts: {}\n", self.file.seed_hosts.len()));
        r.push_str(&format!("aggregation: enabled={}\n", self.file.aggregation.enabled));
        r.push_str(&format!(
            "alerts: enabled={} tick={}s\n",
            self.file.alerts.enabled, self.file.alerts.tick_secs
        ));
        r.push_str(&format!(
            "alerts.channels: {}\n",
            if self.file.alerts.channels.is_empty() {
                "(none)".to_string()
            } else {
                self.file.alerts.channels.keys().cloned().collect::<Vec<_>>().join(",")
            }
        ));
        r.push_str(&format!(
            "tls: {} cert={} key={}\n",
            self.file.http_tls, self.file.tls_cert, self.file.tls_key
        ));
        r.push_str(&format!(
            "backup: enabled={} keep={}\n",
            self.file.backup_enabled, self.file.backup_keep
        ));
        r.push_str("VALID\n");
        r
    }
}

fn validate(cfg: &ConfigFile, dev_insecure: bool) -> Result<()> {
    let mut errs: Vec<String> = Vec::new();

    if cfg.admin_user.trim().is_empty() {
        errs.push("admin_user must not be empty".into());
    }
    if cfg.admin_pass.is_empty() && !dev_insecure {
        errs.push("admin_pass must be set (or use --dev-insecure)".into());
    }
    if cfg.jwt_secret.is_empty() && !dev_insecure {
        errs.push("jwt_secret must be set (or use --dev-insecure)".into());
    }
    if cfg.master_key.is_empty() {
        errs.push("master_key must be set (credentials are HKDF-derived)".into());
    }
    if cfg.http_addr.trim().is_empty() {
        errs.push("http_addr must not be empty".into());
    }
    if cfg.offline_secs == 0 {
        errs.push("offline_secs must be > 0".into());
    }
    if cfg.read_pool_size == 0 || cfg.read_pool_size > 32 {
        errs.push("read_pool_size must be in 1..=32".into());
    }
    if cfg.queue_high_cap == 0 || cfg.queue_low_cap == 0 {
        errs.push("queue capacities must be > 0".into());
    }
    if cfg.aggregation.batch_buckets == 0 || cfg.aggregation.batch_buckets > 1000 {
        errs.push("aggregation.batch_buckets must be in 1..=1000".into());
    }
    if cfg.alerts.tick_secs == 0 {
        errs.push("alerts.tick_secs must be > 0".into());
    }
    if cfg.alerts.cooldown_secs < 0 {
        errs.push("alerts.cooldown_secs must be >= 0".into());
    }
    if cfg.alerts.flapping_window_secs < 60 {
        errs.push("alerts.flapping_window_secs must be >= 60".into());
    }
    if cfg.alerts.flapping_threshold < 1 {
        errs.push("alerts.flapping_threshold must be >= 1".into());
    }
    if cfg.alerts.outbox_batch == 0 || cfg.alerts.outbox_batch > 1000 {
        errs.push("alerts.outbox_batch must be in 1..=1000".into());
    }
    if cfg.alerts.outbox_max_attempts < 1 {
        errs.push("alerts.outbox_max_attempts must be >= 1".into());
    }
    for (name, ch) in &cfg.alerts.channels {
        if name.trim().is_empty() {
            errs.push("alerts.channels name must not be empty".into());
            continue;
        }
        match ch.kind.as_str() {
            "log" => {}
            "webhook" => {
                if !(ch.url.starts_with("http://") || ch.url.starts_with("https://")) {
                    errs.push(format!(
                        "alerts.channels.{name}: webhook url must start with http:// or https://"
                    ));
                }
                if !(100..=60_000).contains(&ch.timeout_ms) {
                    errs.push(format!("alerts.channels.{name}: timeout_ms must be in 100..=60000"));
                }
            }
            other => errs.push(format!(
                "alerts.channels.{name}: unsupported type {other} (webhook|log)"
            )),
        }
    }
    for entry in &cfg.trusted_proxies {
        if !valid_trusted_proxy_entry(entry) {
            errs.push(format!(
                "trusted_proxies entry {entry:?} must be an IP or CIDR (e.g. 127.0.0.1 or 10.0.0.0/8)"
            ));
        }
    }
    if !matches!(cfg.http_tls.as_str(), "off" | "tls" | "mtls") {
        errs.push("http_tls must be off|tls|mtls".into());
    }
    if cfg.http_tls != "off" {
        if cfg.tls_cert.trim().is_empty() || cfg.tls_key.trim().is_empty() {
            errs.push("http_tls requires tls_cert/tls_key".into());
        }
        if cfg.http_tls == "mtls" && cfg.tls_client_ca.trim().is_empty() {
            errs.push("http_tls=mtls requires tls_client_ca".into());
        }
    }
    if cfg.backup_keep == 0 || cfg.backup_keep > 365 {
        errs.push("backup_keep must be in 1..=365".into());
    }

    // 重复主机名（种子）fail-fast
    let mut seen: HashSet<&str> = HashSet::new();
    for h in &cfg.seed_hosts {
        if h.name.trim().is_empty() {
            errs.push("seed host name must not be empty".into());
            continue;
        }
        if !seen.insert(h.name.as_str()) {
            errs.push(format!("duplicate seed host name: {}", h.name));
        }
    }
    // 重复注册码 fail-fast
    let mut codes: HashSet<&str> = HashSet::new();
    for c in &cfg.registration_codes {
        if c.trim().is_empty() {
            errs.push("registration code must not be empty".into());
            continue;
        }
        if !codes.insert(c.as_str()) {
            errs.push(format!("duplicate registration code: {c}"));
        }
    }

    if !errs.is_empty() {
        return Err(ServiceError::invalid(format!(
            "config validation failed:\n  {}",
            errs.join("\n  ")
        )));
    }
    Ok(())
}

#[derive(Debug, Default, Deserialize)]
struct SecretsFile {
    #[serde(default)]
    admin_pass: String,
    #[serde(default)]
    jwt_secret: String,
    #[serde(default)]
    master_key: String,
}

/// 校验单条受信代理解析项：IP 或 `IP/prefix`。
pub fn valid_trusted_proxy_entry(entry: &str) -> bool {
    let entry = entry.trim();
    if entry.is_empty() {
        return false;
    }
    let (addr_str, prefix) = match entry.split_once('/') {
        Some((a, p)) => (a, Some(p)),
        None => (entry, None),
    };
    let Ok(addr) = addr_str.trim().parse::<std::net::IpAddr>() else {
        return false;
    };
    match prefix {
        None => true,
        Some(p) => p
            .trim()
            .parse::<u8>()
            .map(|bits| bits <= if addr.is_ipv4() { 32 } else { 128 })
            .unwrap_or(false),
    }
}

/// 判断 IP 是否命中某条受信代理配置（IP 或 CIDR）；非法条目返回 false。
pub fn ip_matches_trusted_entry(ip: std::net::IpAddr, entry: &str) -> bool {
    let entry = entry.trim();
    if entry.is_empty() {
        return false;
    }
    let (addr_str, prefix) = match entry.split_once('/') {
        Some((a, p)) => (a, Some(p)),
        None => (entry, None),
    };
    let Ok(net) = addr_str.trim().parse::<std::net::IpAddr>() else {
        return false;
    };
    let same_family = ip.is_ipv4() == net.is_ipv4();
    if !same_family {
        return false;
    }
    let total: u32 = if ip.is_ipv4() { 32 } else { 128 };
    let bits: u32 = match prefix {
        Some(p) => match p.trim().parse::<u32>() {
            Ok(b) if b <= total => b,
            _ => return false,
        },
        None => total,
    };
    let to_u128 = |a: std::net::IpAddr| -> u128 {
        match a {
            std::net::IpAddr::V4(v4) => u32::from(v4) as u128,
            std::net::IpAddr::V6(v6) => u128::from(v6),
        }
    };
    if bits == 0 {
        return true;
    }
    let shift = total - bits;
    (to_u128(ip) >> shift) == (to_u128(net) >> shift)
}

fn apply_env(cfg: &mut ConfigFile) {
    let get = |k: &str| std::env::var(k).ok().filter(|v| !v.is_empty());
    if let Some(v) = get("SSR_ADDR") {
        cfg.http_addr = v;
    }
    if let Some(v) = get("SSR_DB_PATH") {
        cfg.db_path = v;
    }
    if let Some(v) = get("SSR_ADMIN_USER") {
        cfg.admin_user = v;
    }
    if let Some(v) = get("SSR_ADMIN_PASS") {
        cfg.admin_pass = v;
    }
    if let Some(v) = get("SSR_JWT_SECRET") {
        cfg.jwt_secret = v;
    }
    if let Some(v) = get("SSR_INTERNAL_TOKEN") {
        cfg.internal_token = v;
    }
    if let Some(v) = get("SSR_MASTER_KEY") {
        cfg.master_key = v;
    }
    if let Some(v) = get("SSR_OFFLINE_SECS") {
        if let Ok(n) = v.parse() {
            cfg.offline_secs = n;
        }
    }
    if let Some(v) = get("SSR_READ_POOL_SIZE") {
        if let Ok(n) = v.parse() {
            cfg.read_pool_size = n;
        }
    }
    if let Some(v) = get("SSR_REGISTER_CODE") {
        if !cfg.registration_codes.contains(&v) {
            cfg.registration_codes.push(v);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;
    use std::sync::Mutex;

    /// 环境变量是进程级全局状态：涉及 SSR_* 的用例必须串行。
    static ENV_LOCK: Mutex<()> = Mutex::new(());

    fn write_cfg(dir: &Path, content: &str) -> PathBuf {
        let p = dir.join("config.toml");
        let mut f = std::fs::File::create(&p).unwrap();
        f.write_all(content.as_bytes()).unwrap();
        p
    }

    #[test]
    fn empty_admin_pass_fails_without_dev_insecure() {
        let dir = std::env::temp_dir().join(format!("glow-cfg-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let p = write_cfg(
            &dir,
            "master_key = \"mk\"\nadmin_user=\"admin\"\nadmin_pass=\"\"\njwt_secret=\"\"\n",
        );
        assert!(TypedConfig::load(&p, false).is_err());
        assert!(TypedConfig::load(&p, true).is_ok());
    }

    #[test]
    fn dev_insecure_fills_default_credentials() {
        let _guard = ENV_LOCK.lock().unwrap();
        std::env::remove_var("SSR_ADMIN_PASS");
        std::env::remove_var("SSR_JWT_SECRET");
        let dir = std::env::temp_dir().join(format!("glow-cfg-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let p = write_cfg(&dir, "master_key=\"mk\"\nadmin_pass=\"\"\njwt_secret=\"\"\n");
        let cfg = TypedConfig::load(&p, true).unwrap();
        assert_eq!(cfg.file.admin_pass, DEV_PASS);
        assert_eq!(cfg.file.jwt_secret, DEV_JWT_SECRET);
        // 非 dev 模式仍必须显式配置
        assert!(TypedConfig::load(&p, false).is_err());
    }

    #[test]
    fn duplicate_seed_hosts_fail() {
        let dir = std::env::temp_dir().join(format!("glow-cfg-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let p = write_cfg(
            &dir,
            "master_key=\"mk\"\nadmin_pass=\"x\"\njwt_secret=\"y\"\nseed_hosts=[{name=\"h1\"},{name=\"h1\"}]\n",
        );
        let err = TypedConfig::load(&p, false).unwrap_err();
        assert!(err.to_string().contains("duplicate seed host name: h1"));
    }

    #[test]
    fn duplicate_registration_codes_fail() {
        let dir = std::env::temp_dir().join(format!("glow-cfg-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let p = write_cfg(
            &dir,
            "master_key=\"mk\"\nadmin_pass=\"x\"\njwt_secret=\"y\"\nregistration_codes=[\"a\",\"a\"]\n",
        );
        let err = TypedConfig::load(&p, false).unwrap_err();
        assert!(err.to_string().contains("duplicate registration code: a"));
    }

    #[test]
    fn secrets_file_overrides() {
        let dir = std::env::temp_dir().join(format!("glow-cfg-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let p = write_cfg(&dir, "master_key=\"mk\"\nadmin_pass=\"x\"\njwt_secret=\"y\"\n");
        std::fs::write(dir.join("secrets.toml"), "admin_pass=\"from-secrets\"\n").unwrap();
        let cfg = TypedConfig::load(&p, false).unwrap();
        assert_eq!(cfg.file.admin_pass, "from-secrets");
        assert_eq!(cfg.file.jwt_secret, "y");
    }

    #[test]
    fn env_override() {
        let _guard = ENV_LOCK.lock().unwrap();
        std::env::set_var("SSR_ADMIN_PASS", "envpass");
        let dir = std::env::temp_dir().join(format!("glow-cfg-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let p = write_cfg(&dir, "master_key=\"mk\"\nadmin_pass=\"x\"\njwt_secret=\"y\"\n");
        let cfg = TypedConfig::load(&p, false).unwrap();
        std::env::remove_var("SSR_ADMIN_PASS");
        assert_eq!(cfg.file.admin_pass, "envpass");
    }

    #[test]
    fn channels_parse_and_validate() {
        let dir = std::env::temp_dir().join(format!("glow-cfg-{}", uuid::Uuid::new_v4()));
        let ok_dir = dir.join("ok");
        std::fs::create_dir_all(&ok_dir).unwrap();
        let ok = write_cfg(
            &ok_dir,
            "master_key=\"mk\"\nadmin_pass=\"x\"\njwt_secret=\"y\"\n\
             [alerts.channels.log]\ntype=\"log\"\n\
             [alerts.channels.hook]\ntype=\"webhook\"\nurl=\"https://example.com/hook\"\nsecret=\"s\"\n",
        );
        let cfg = TypedConfig::load(&ok, false).unwrap();
        assert_eq!(cfg.file.alerts.channels.len(), 2);
        assert_eq!(cfg.file.alerts.channels["hook"].kind, "webhook");
        assert_eq!(cfg.file.alerts.channels["hook"].timeout_ms, 5000);

        let bad_dir = dir.join("bad");
        std::fs::create_dir_all(&bad_dir).unwrap();
        let bad = write_cfg(
            &bad_dir,
            "master_key=\"mk\"\nadmin_pass=\"x\"\njwt_secret=\"y\"\n\
             [alerts.channels.hook]\ntype=\"webhook\"\nurl=\"ftp://example.com\"\n",
        );
        let err = TypedConfig::load(&bad, false).unwrap_err();
        assert!(err.to_string().contains("webhook url must start with"), "{err}");
    }

    #[test]
    fn trusted_proxy_entries_validate_and_match() {
        use std::net::IpAddr;
        assert!(valid_trusted_proxy_entry("127.0.0.1"));
        assert!(valid_trusted_proxy_entry("10.0.0.0/8"));
        assert!(valid_trusted_proxy_entry("::1"));
        assert!(valid_trusted_proxy_entry("2001:db8::/32"));
        assert!(!valid_trusted_proxy_entry("10.0.0.0/33"));
        assert!(!valid_trusted_proxy_entry("not-an-ip"));
        let ip: IpAddr = "10.1.2.3".parse().unwrap();
        assert!(ip_matches_trusted_entry(ip, "10.0.0.0/8"));
        assert!(!ip_matches_trusted_entry(ip, "10.0.0.0/16"));
        assert!(ip_matches_trusted_entry(ip, "10.1.2.3"));
        assert!(!ip_matches_trusted_entry(ip, "2001:db8::/32"));
        assert!(ip_matches_trusted_entry(
            "2001:db8::1".parse().unwrap(),
            "2001:db8::/32"
        ));

        let dir = std::env::temp_dir().join(format!("glow-cfg-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let ok = write_cfg(
            &dir,
            "master_key=\"mk\"\nadmin_pass=\"x\"\njwt_secret=\"y\"\ntrusted_proxies=[\"127.0.0.1\",\"10.0.0.0/8\"]\n",
        );
        assert!(TypedConfig::load(&ok, false).is_ok());
        let bad_dir = dir.join("bad");
        std::fs::create_dir_all(&bad_dir).unwrap();
        let bad = write_cfg(
            &bad_dir,
            "master_key=\"mk\"\nadmin_pass=\"x\"\njwt_secret=\"y\"\ntrusted_proxies=[\"bad\"]\n",
        );
        let err = TypedConfig::load(&bad, false).unwrap_err();
        assert!(err.to_string().contains("trusted_proxies"), "{err}");
    }
}
