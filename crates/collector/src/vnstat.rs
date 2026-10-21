//! vnStat 月度流量采集（可选模式）。
//!
//! 目标：为“月流量”提供**唯一事实源**（与 `network_in/out` 的“自开机累计”严格区分）。
//!
//! 平台与实现逻辑：
//! - **Linux**：发行版包通常是 `/usr/bin/vnstat`，数据库 `/var/lib/vnstat/vnstat.db`（vnStat 2.x, SQLite）；
//!   读取数据库需要 root 或 `vnstat` 组权限；本模块只调用 CLI，避免直接依赖 DB 格式。
//! - **FreeBSD**：pkg 安装到 `/usr/local/bin/vnstat`，数据库 `/var/db/vnstat/vnstat.db`；同样只走 CLI。
//! - **macOS**：Homebrew 安装（`brew install vnstat && brew services start vnstat`），
//!   路径通常是 `/opt/homebrew/bin/vnstat`（Apple Silicon）或 `/usr/local/bin/vnstat`（Intel）。
//! - 通用：优先 `vnstat --json m`（2.x 稳定格式，避免 locale/表格解析），失败则退回 `vnstat -m`
//!   文本输出（`LC_ALL=C` 固定格式，支持 `no data available`/`estimated` 行）。
//! - 多接口：未指定 `vnstat_iface` 时对**同一目标月份**的所有接口求和（目标月份 = 各接口最新月份的最大值）；
//!   指定接口时只取该接口，避免 vnStat 自身接口集合与采集器 `exclude_iface` 口径混用。
//! - 失败降级：命令缺失/权限不足/解析失败 → 本周期不上报 vnstat 字段（不阻塞主链路），后台日志告警一次。
//! - 采样缓存：vnStat 本身按分钟级更新，默认 60s 刷新一次，避免每个上报周期 fork 进程。

use serde::Deserialize;
use std::path::Path;
use std::process::Command;
use std::sync::{Arc, Mutex};
use std::time::Duration;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VnstatMonth {
    /// "YYYY-MM"
    pub month: String,
    pub rx_bytes: u64,
    pub tx_bytes: u64,
    /// "all" 或多接口逗号列表 / 单接口名
    pub iface: String,
    pub collected_at: i64,
    /// `json` | `text`
    pub source: &'static str,
}

/// 后台刷新器：线程内按 `cache_secs` 刷新，主循环只读缓存。
pub struct VnstatSampler {
    cache: Arc<Mutex<Option<VnstatMonth>>>,
}

impl VnstatSampler {
    /// 启动采样线程；返回 `None` 表示未启用。命令不存在时仍会启动线程，
    /// 但缓存为空并打一次 warn（运行期安装 vnstat 后无需重启采集器即可生效）。
    pub fn start(cmd: String, iface: String, cache_secs: u64) -> VnstatSampler {
        let cache = Arc::new(Mutex::new(None));
        let sink = cache.clone();
        let cache_secs = cache_secs.clamp(10, 3600);
        std::thread::Builder::new()
            .name("vnstat-sampler".into())
            .spawn(move || {
                let mut warned = false;
                loop {
                    match query(&cmd, &iface) {
                        Ok(v) => {
                            *sink.lock().expect("vnstat cache poisoned") = Some(v);
                            warned = false;
                        }
                        Err(e) => {
                            if !warned {
                                tracing::warn!(error = %e, cmd = %cmd, "vnstat unavailable; month traffic disabled until it works");
                                warned = true;
                            }
                        }
                    }
                    std::thread::sleep(Duration::from_secs(cache_secs));
                }
            })
            .ok();
        VnstatSampler { cache }
    }

    pub fn sample(&self) -> Option<VnstatMonth> {
        self.cache.lock().expect("vnstat cache poisoned").clone()
    }
}

/// 解析命令：显式配置 > 平台默认路径 > PATH。
pub fn resolve_cmd(configured: &str) -> Option<String> {
    if !configured.trim().is_empty() {
        return Some(configured.trim().to_string());
    }
    let mut candidates: Vec<&str> = vec!["vnstat"];
    candidates.extend(platform_candidates());
    for c in candidates {
        if c == "vnstat" {
            if Command::new("vnstat").arg("--version").output().is_ok() {
                return Some("vnstat".to_string());
            }
        } else if Path::new(c).is_file() {
            return Some(c.to_string());
        }
    }
    None
}

fn platform_candidates() -> Vec<&'static str> {
    if cfg!(target_os = "macos") {
        vec!["/opt/homebrew/bin/vnstat", "/usr/local/bin/vnstat"]
    } else if cfg!(target_os = "freebsd") {
        vec!["/usr/local/bin/vnstat", "/usr/local/sbin/vnstat"]
    } else {
        vec!["/usr/bin/vnstat", "/usr/local/bin/vnstat", "/bin/vnstat"]
    }
}

fn query(configured_cmd: &str, iface: &str) -> std::result::Result<VnstatMonth, String> {
    let cmd =
        resolve_cmd(configured_cmd).ok_or_else(|| "vnstat not found (install vnstat or set vnstat_cmd)".to_string())?;
    // 1) JSON（vnStat >= 2.0）
    if let Ok(out) = Command::new(&cmd).args(["--json", "m"]).env("LC_ALL", "C").output() {
        if out.status.success() {
            if let Some(v) = parse_json(&out.stdout, iface)? {
                return Ok(v);
            }
        }
    }
    // 2) 文本回退（旧版 vnStat 或 JSON 不支持）
    let out = Command::new(&cmd)
        .arg("-m")
        .env("LC_ALL", "C")
        .output()
        .map_err(|e| format!("run {cmd} -m: {e}"))?;
    if !out.status.success() {
        return Err(format!("{cmd} failed: {}", String::from_utf8_lossy(&out.stderr).trim()));
    }
    parse_text(&out.stdout, iface)
}

// ---------------- JSON ----------------

#[derive(Debug, Deserialize)]
struct JsonRoot {
    /// vnStat 1.x 输出 "1"；2.x 输出 "2"
    #[serde(default)]
    jsonversion: String,
    #[serde(default)]
    interfaces: Vec<JsonInterface>,
}
#[derive(Debug, Deserialize)]
struct JsonInterface {
    /// vnStat 2.x
    #[serde(default)]
    name: String,
    /// vnStat 1.x
    #[serde(default)]
    id: String,
    #[serde(default)]
    traffic: JsonTraffic,
}
#[derive(Debug, Default, Deserialize)]
struct JsonTraffic {
    /// vnStat 2.x（`--json m`）
    #[serde(default)]
    month: Vec<JsonMonth>,
    /// vnStat 1.x
    #[serde(default)]
    months: Vec<JsonMonth>,
}
#[derive(Debug, Deserialize)]
struct JsonDate {
    year: i32,
    month: u32,
}
#[derive(Debug, Deserialize)]
struct JsonMonth {
    /// vnStat 的 `id` 只是序号（1..N），**不是** "YYYY-MM"
    #[serde(default)]
    id: serde_json::Value,
    #[serde(default)]
    date: Option<JsonDate>,
    #[serde(default)]
    rx: u64,
    #[serde(default)]
    tx: u64,
}

/// 解析 `vnstat --json m` 输出。返回 `None` 表示 JSON 合法但无月度数据。
///
/// **单位**：vnStat 1.x（jsonversion="1"）的 rx/tx 是 **KiB**，必须 ×1024；
/// vnStat 2.x 已经是 **bytes**。旧版客户端也是这样处理的。
pub fn parse_json(bytes: &[u8], iface_filter: &str) -> std::result::Result<Option<VnstatMonth>, String> {
    let root: JsonRoot = match serde_json::from_slice(bytes) {
        Ok(v) => v,
        Err(_) => return Ok(None), // 非 JSON（旧版/错误输出）→ 交给文本回退
    };
    let factor: u64 = if root.jsonversion == "1" { 1024 } else { 1 };

    // 选定目标月份：所有（或指定）接口最新月份的最大值（按 date，而不是 id）
    let mut target: Option<String> = None;
    for itf in &root.interfaces {
        let name = itf_name(itf);
        if !iface_selected(name, iface_filter) {
            continue;
        }
        if let Some(m) = months_of(itf).iter().filter_map(month_key).max() {
            if target.as_deref().is_none_or(|t| m.as_str() > t) {
                target = Some(m);
            }
        }
    }
    let Some(target) = target else {
        return Ok(None);
    };
    let mut rx = 0_u64;
    let mut tx = 0_u64;
    let mut used: Vec<String> = Vec::new();
    for itf in &root.interfaces {
        let name = itf_name(itf);
        if !iface_selected(name, iface_filter) {
            continue;
        }
        if let Some(m) = months_of(itf)
            .iter()
            .find(|m| month_key(m).as_deref() == Some(target.as_str()))
        {
            rx = rx.saturating_add(m.rx.saturating_mul(factor));
            tx = tx.saturating_add(m.tx.saturating_mul(factor));
            used.push(name.to_string());
        }
    }
    if used.is_empty() {
        return Ok(None);
    }
    let iface = if iface_filter.trim().is_empty() {
        if used.len() == 1 {
            used[0].clone()
        } else {
            used.join(",")
        }
    } else {
        used.join(",")
    };
    Ok(Some(VnstatMonth {
        month: target,
        rx_bytes: rx,
        tx_bytes: tx,
        iface,
        collected_at: now_secs(),
        source: "json",
    }))
}

fn months_of(itf: &JsonInterface) -> &[JsonMonth] {
    if !itf.traffic.month.is_empty() {
        &itf.traffic.month
    } else {
        &itf.traffic.months
    }
}

fn itf_name(itf: &JsonInterface) -> &str {
    if !itf.name.is_empty() {
        &itf.name
    } else {
        &itf.id
    }
}

/// 真实 vnStat JSON 的月份来自 `date{year,month}`；只有在缺少 date 时才退回字符串 id
/// （形如 "2026-10" 的伪 JSON/测试数据）。
fn month_key(m: &JsonMonth) -> Option<String> {
    if let Some(d) = &m.date {
        return Some(format!("{:04}-{:02}", d.year, d.month));
    }
    match &m.id {
        serde_json::Value::String(s) if s.len() >= 7 => {
            let mut it = s.split('-');
            match (it.next(), it.next()) {
                (Some(y), Some(mo)) => Some(format!("{y}-{mo}")),
                _ => None,
            }
        }
        _ => None,
    }
}

fn iface_selected(name: &str, filter: &str) -> bool {
    let f = filter.trim();
    if f.is_empty() || f == "all" || f == "*" {
        return true;
    }
    f.split(',').map(|s| s.trim()).any(|s| s == name)
}

// ---------------- 文本回退 ----------------

/// 解析 `vnstat -m` 文本（`LC_ALL=C`）。
///
/// 形如：
/// ```text
/// eth0 / monthly
///
///         month        rx      |     tx      |    total
///     ------------------------+-------------+-------------
///     2026-10     12.34 GiB   |  5.67 GiB   |  18.01 GiB
///     ------------------------+-------------+-------------
///      estimated    20 GiB     |   9 GiB     |    29 GiB
/// ```
pub fn parse_text(bytes: &[u8], iface_filter: &str) -> std::result::Result<VnstatMonth, String> {
    let text = String::from_utf8_lossy(bytes);
    let mut current_iface = String::new();
    let mut best: Option<(String, u64, u64)> = None;
    let mut used: Vec<String> = Vec::new();

    for line in text.lines() {
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        // 接口小节头：`eth0 / monthly` 或 `eth0 / monthly (estimated ...)`
        if trimmed.contains('/') && !trimmed.contains('|') && !trimmed.starts_with('-') {
            let head = trimmed.split('/').next().unwrap_or("").trim();
            if !head.is_empty() && head.split_whitespace().count() == 1 {
                current_iface = head.to_string();
            }
            continue;
        }
        let mut it = trimmed.split_whitespace();
        let Some(first) = it.next() else { continue };
        if !is_month(first) {
            continue; // 表头 / estimated / 空行
        }
        // month rx unit? | tx unit? | total unit?
        let rest: Vec<&str> = trimmed.split('|').collect();
        if rest.len() < 3 {
            continue;
        }
        // 第一列形如 "2026-10  12.34 GiB"：去掉月份后再解析数值
        let rx_cell = rest[0].trim();
        let rx_cell = rx_cell.strip_prefix(first).unwrap_or(rx_cell).trim();
        let rx = parse_cell(rx_cell);
        let tx = parse_cell(rest[1].trim());
        let (Some(rx), Some(tx)) = (rx, tx) else { continue };
        let month = first.to_string();

        let matches_filter = iface_selected(&current_iface, iface_filter);
        if !matches_filter {
            continue;
        }
        match &mut best {
            Some((m, _, _)) if *m > month => {
                // 更旧的月份，跳过
            }
            Some((m, r, t)) if *m == month => {
                *r = r.saturating_add(rx);
                *t = t.saturating_add(tx);
                if !used.contains(&current_iface) {
                    used.push(current_iface.clone());
                }
            }
            _ => {
                best = Some((month, rx, tx));
                used = vec![current_iface.clone()];
            }
        }
    }

    let Some((month, rx, tx)) = best else {
        return Err("vnstat -m: no monthly data (run vnstat daemon / check permissions)".into());
    };
    let iface = if iface_filter.trim().is_empty() {
        if used.len() == 1 {
            used[0].clone()
        } else {
            used.join(",")
        }
    } else {
        used.join(",")
    };
    Ok(VnstatMonth {
        month,
        rx_bytes: rx,
        tx_bytes: tx,
        iface,
        collected_at: now_secs(),
        source: "text",
    })
}

fn is_month(s: &str) -> bool {
    let b = s.as_bytes();
    b.len() == 7
        && b[4] == b'-'
        && b[..4].iter().all(|c| c.is_ascii_digit())
        && b[5..].iter().all(|c| c.is_ascii_digit())
}

/// `12.34 GiB` / `5 GiB` / `1234 B` → bytes（vnstat 默认二进制前缀；KB/MB/GB 也按 1024 处理）。
fn parse_cell(cell: &str) -> Option<u64> {
    let mut it = cell.split_whitespace();
    let value: f64 = it.next()?.replace(',', "").parse().ok()?;
    let unit = it.next().unwrap_or("B");
    let mult = match unit {
        "B" | "bytes" => 1_f64,
        "KiB" | "KB" => 1024_f64,
        "MiB" | "MB" => 1024_f64.powi(2),
        "GiB" | "GB" => 1024_f64.powi(3),
        "TiB" | "TB" => 1024_f64.powi(4),
        "PiB" | "PB" => 1024_f64.powi(5),
        _ => return None,
    };
    Some((value * mult) as u64)
}

fn now_secs() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;

    const JSON_V2_TWO_IFACES: &str = r#"{
      "vnstatversion":"2.12",
      "jsonversion":"2",
      "interfaces":[
        {"name":"eth0","traffic":{"month":[
           {"id":5,"date":{"year":2026,"month":9},"rx":100,"tx":200},
           {"id":6,"date":{"year":2026,"month":10},"rx":1000,"tx":2000}
        ]}},
        {"name":"eth1","traffic":{"month":[
           {"id":3,"date":{"year":2026,"month":10},"rx":300,"tx":400}
        ]}}
      ]}"#;

    const JSON_V1_TWO_IFACES: &str = r#"{
      "vnstatversion":"1.18",
      "jsonversion":"1",
      "interfaces":[
        {"id":"eth0","traffic":{"months":[
           {"id":0,"date":{"year":2026,"month":10},"rx":100,"tx":200}
        ]}},
        {"id":"eth1","traffic":{"months":[
           {"id":0,"date":{"year":2026,"month":10},"rx":1,"tx":2}
        ]}}
      ]}"#;

    #[test]
    fn json_v2_sums_all_ifaces_for_latest_month() {
        let v = parse_json(JSON_V2_TWO_IFACES.as_bytes(), "").unwrap().unwrap();
        assert_eq!(v.month, "2026-10");
        assert_eq!(v.rx_bytes, 1300);
        assert_eq!(v.tx_bytes, 2400);
        assert_eq!(v.iface, "eth0,eth1");
        assert_eq!(v.source, "json");
    }

    #[test]
    fn json_v2_filters_single_iface() {
        let v = parse_json(JSON_V2_TWO_IFACES.as_bytes(), "eth1").unwrap().unwrap();
        assert_eq!(v.rx_bytes, 300);
        assert_eq!(v.tx_bytes, 400);
        assert_eq!(v.iface, "eth1");
    }

    /// vnStat 1.x 的 rx/tx 单位是 KiB；必须 ×1024 才是 bytes
    #[test]
    fn json_v1_is_converted_from_kib_to_bytes() {
        let v = parse_json(JSON_V1_TWO_IFACES.as_bytes(), "").unwrap().unwrap();
        assert_eq!(v.month, "2026-10");
        assert_eq!(v.rx_bytes, (100 + 1) * 1024);
        assert_eq!(v.tx_bytes, (200 + 2) * 1024);
        assert_eq!(v.iface, "eth0,eth1");
    }

    #[test]
    fn json_without_months_returns_none() {
        let empty = r#"{"interfaces":[{"name":"eth0","traffic":{"months":[]}}]}"#;
        assert!(parse_json(empty.as_bytes(), "").unwrap().is_none());
        // 非 JSON（旧版输出）→ None，让调用方回退文本解析
        assert!(parse_json(b"eth0 / monthly\n no data available", "").unwrap().is_none());
    }

    #[test]
    fn text_parses_units_and_latest_month() {
        let text = br#"
eth0 / monthly

        month        rx      |     tx      |    total
    ------------------------+-------------+-------------
    2026-09     1.00 GiB    |  2.00 GiB   |  3.00 GiB
    2026-10     12.34 MiB   |  5.67 MiB   | 18.01 MiB
    ------------------------+-------------+-------------
     estimated    20 MiB     |   9 MiB     |    29 MiB
"#;
        let v = parse_text(text, "").unwrap();
        assert_eq!(v.month, "2026-10");
        assert_eq!(v.rx_bytes, (12.34 * 1024.0 * 1024.0) as u64);
        assert_eq!(v.tx_bytes, (5.67 * 1024.0 * 1024.0) as u64);
        assert_eq!(v.iface, "eth0");
        assert_eq!(v.source, "text");
    }

    #[test]
    fn text_skips_estimated_and_other_ifaces() {
        let text = br#"
eth0 / monthly
    2026-10     1.00 GiB    |  1.00 GiB   |  2.00 GiB
     estimated    2.00 GiB   |  2.00 GiB   |  4.00 GiB

eth1 / monthly
    2026-10     3.00 GiB    |  3.00 GiB   |  6.00 GiB
"#;
        let all = parse_text(text, "").unwrap();
        assert_eq!(all.rx_bytes, 4 * 1024u64.pow(3));
        let eth1 = parse_text(text, "eth1").unwrap();
        assert_eq!(eth1.rx_bytes, 3 * 1024u64.pow(3));
        assert_eq!(eth1.iface, "eth1");
    }

    #[test]
    fn text_no_data_is_error() {
        assert!(parse_text(b"eth0 / monthly\n no data available\n", "").is_err());
    }

    #[test]
    fn resolve_explicit_cmd_wins() {
        assert_eq!(resolve_cmd("/tmp/my-vnstat").as_deref(), Some("/tmp/my-vnstat"));
    }

    #[test]
    fn month_validation() {
        assert!(is_month("2026-10"));
        assert!(!is_month("2026-1"));
        assert!(!is_month("estimated"));
    }
}
