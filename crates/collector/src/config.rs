//! 客户端配置（设计 §17.2）：`client.toml` + 约 8 个覆盖 flag
//! (addr/token/interval/iface/exclude-iface/online/lite/debug) + `--register-code` 引导注册。

use anyhow::{bail, Result};
use serde::{Deserialize, Serialize};
use std::path::{Path, PathBuf};

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct ClientConfig {
    /// http://host:port/report
    pub addr: String,
    /// 注册接口发放（host_id）
    pub host_id: String,
    /// 凭证 key_id
    pub key_id: String,
    /// 凭证 secret（hex；HMAC 用）
    pub secret: String,
    /// 上报间隔（秒）
    pub interval: u64,
    pub iface: Vec<String>,
    pub exclude_iface: Vec<String>,
    /// 0=自动探测, 1=ipv4, 2=ipv6, 3=both
    pub online: u8,
    /// 精简模式：静态信息仅每分钟上报一次（客户端固定带上 sys_info 频率控制）
    pub lite: bool,
    pub debug: bool,
    /// 注册码（一次性；注册成功后应写回 host_id/key_id/secret）
    pub register_code: Option<String>,
    /// 注册服务地址（默认 = addr 的 origin）
    pub register_addr: Option<String>,
    /// vnStat 月流量模式（默认关闭）。开启后上报 `vnstat_month_*`；
    /// `network_in/out` 仍是“自开机累计”，二者语义不同。
    pub vnstat: bool,
    /// 网络质量探测（默认关闭）。开启后周期性向 cu/ct/cm 三个目标发 TCP 握手；
    /// 关闭时不上报 `net_quality`，不会发起任何探测外连。
    pub net_quality: bool,
    /// vnStat 可执行文件（空 = 自动探测：PATH → 平台默认路径）
    pub vnstat_cmd: String,
    /// 只统计指定接口（空 = 同一目标月份的所有接口求和）
    pub vnstat_iface: String,
    /// vnStat 采样缓存（秒；vnStat 自身按分钟级更新）
    pub vnstat_cache_secs: u64,
}

impl Default for ClientConfig {
    fn default() -> Self {
        ClientConfig {
            addr: "http://127.0.0.1:8080/report".into(),
            host_id: String::new(),
            key_id: String::new(),
            secret: String::new(),
            interval: 5,
            iface: vec![],
            exclude_iface: vec!["lo", "docker", "vnet", "veth", "vmbr", "kube", "br-"]
                .into_iter()
                .map(|s| s.to_string())
                .collect(),
            online: 0,
            lite: false,
            debug: false,
            register_code: None,
            register_addr: None,
            vnstat: false,
            net_quality: false,
            vnstat_cmd: String::new(),
            vnstat_iface: String::new(),
            vnstat_cache_secs: 60,
        }
    }
}

impl ClientConfig {
    pub fn load(path: &Path) -> Result<ClientConfig> {
        if !path.exists() {
            return Ok(ClientConfig::default());
        }
        let text = std::fs::read_to_string(path)?;
        Ok(toml::from_str(&text)?)
    }

    pub fn save(&self, path: &Path) -> Result<()> {
        let text = toml::to_string_pretty(self)?;
        std::fs::write(path, text)?;
        Ok(())
    }

    /// 应用 CLI 覆盖（仅可覆盖项）。`register_code` 来自 CLI（可无）：
    /// 已提供注册码时允许暂时缺少凭证（注册成功后写回 client.toml）。
    #[allow(clippy::too_many_arguments)]
    pub fn apply_overrides(
        &mut self,
        addr: Option<&str>,
        token: Option<&str>,
        interval: Option<u64>,
        iface: Option<&[String]>,
        exclude_iface: Option<&[String]>,
        online: Option<u8>,
        lite: bool,
        debug: bool,
        register_code: Option<&str>,
        vnstat: bool,
        vnstat_iface: Option<&str>,
        vnstat_cmd: Option<&str>,
        net_quality: bool,
        config_path: &Path,
    ) -> Result<()> {
        if let Some(a) = addr {
            self.addr = a.to_string();
        }
        if let Some(t) = token {
            let parts: Vec<&str> = t.split(':').collect();
            if parts.len() != 3 {
                bail!("--token must be host_id:key_id:secret");
            }
            self.host_id = parts[0].to_string();
            self.key_id = parts[1].to_string();
            self.secret = parts[2].to_string();
        }
        if let Some(i) = interval {
            self.interval = i.max(1);
        }
        if let Some(v) = iface {
            self.iface = v.to_vec();
        }
        if let Some(v) = exclude_iface {
            self.exclude_iface = v.to_vec();
        }
        if let Some(o) = online {
            self.online = o;
        }
        self.lite = lite;
        self.debug = debug;
        if vnstat {
            self.vnstat = true;
        }
        if let Some(v) = vnstat_iface {
            self.vnstat_iface = v.to_string();
        }
        if let Some(v) = vnstat_cmd {
            self.vnstat_cmd = v.to_string();
        }
        if net_quality {
            self.net_quality = true;
        }
        if (self.host_id.is_empty() || self.key_id.is_empty() || self.secret.is_empty())
            && register_code.is_none()
            && self.register_code.is_none()
        {
            // 未配置凭证且无注册码：打印示例配置后退出
            let default_path = config_path
                .parent()
                .filter(|p| !p.as_os_str().is_empty())
                .unwrap_or(Path::new("."))
                .join("client.toml.example");
            let _ = std::fs::write(&default_path, toml::to_string_pretty(&ClientConfig::default())?);
            bail!(
                "credentials missing: pass --token host_id:key_id:secret, or use --register-code (see {})",
                default_path.display()
            );
        }
        Ok(())
    }

    /// seq 状态文件按 host 隔离（多主机同目录不互相踩踏）。
    pub fn state_path(&self, host_id: &str, config_path: &Path) -> PathBuf {
        let dir = config_path
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or(Path::new("."))
            .join("client_state");
        let stem = config_path.file_stem().and_then(|s| s.to_str()).unwrap_or("client");
        dir.join(format!("{host_id}_{stem}.state"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn net_quality_defaults_off_and_can_be_enabled() {
        let cfg = ClientConfig::default();
        assert!(!cfg.net_quality);
        let parsed: ClientConfig = toml::from_str("net_quality = true").unwrap();
        assert!(parsed.net_quality);
    }

    #[test]
    fn packaged_client_toml_example_parses() {
        let parsed: ClientConfig = toml::from_str(include_str!("../../../packaging/client.toml.example")).unwrap();
        assert_eq!(parsed.addr, "http://127.0.0.1:8080/report");
        assert_eq!(parsed.interval, 5);
        assert!(!parsed.vnstat);
        assert!(!parsed.net_quality);
        assert!(parsed.exclude_iface.iter().any(|x| x == "docker"));
    }
}
