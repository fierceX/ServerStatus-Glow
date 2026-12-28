//! 领域模型（设计 §6）：上报解码结果、内存快照、持久化行、API 输出。
//! 本模块不依赖 axum/rusqlite 之外的存储细节。

use crate::error::{Result, ServiceError};
use serde::{Deserialize, Serialize};
use std::fmt;

/// 聚合粒度（秒）。`Raw` 表示直接查 raw 表。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Granularity {
    Raw = 1,
    Minute = 60,
    FiveMin = 300,
    HalfHour = 1800,
    Hour = 3600,
    Day = 86400,
}

impl Granularity {
    /// 从秒数解析；未命中时降级：<300→Minute，<1800→FiveMin，<3600→HalfHour，<86400→Hour，否则 Day。
    pub fn from_secs(secs: i64) -> Granularity {
        match secs {
            1 => Granularity::Raw,
            60 => Granularity::Minute,
            300 => Granularity::FiveMin,
            1800 => Granularity::HalfHour,
            3600 => Granularity::Hour,
            86400 => Granularity::Day,
            _ => {
                if secs < 300 {
                    Granularity::Minute
                } else if secs < 1800 {
                    Granularity::FiveMin
                } else if secs < 3600 {
                    Granularity::HalfHour
                } else if secs < 86400 {
                    Granularity::Hour
                } else {
                    Granularity::Day
                }
            }
        }
    }

    pub fn as_secs(&self) -> i64 {
        *self as i64
    }
}

impl fmt::Display for Granularity {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.as_secs())
    }
}

/// 上报报文解码结果（设计 §6 `StatSample`）。
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct StatSample {
    pub host_id: String,
    pub key_id: String,
    pub seq: u64,
    /// 客户端显式声明序号重同步（签名覆盖 body，因此该标志已认证）
    pub seq_reset: bool,
    pub ts: i64,
    pub cpu: Option<f64>,
    pub load_1: Option<f64>,
    pub load_5: Option<f64>,
    pub load_15: Option<f64>,
    pub memory_total: Option<i64>,
    pub memory_used: Option<i64>,
    pub swap_total: Option<i64>,
    pub swap_used: Option<i64>,
    /// 累计计数
    pub network_in: Option<i64>,
    pub network_out: Option<i64>,
    /// 速率 B/s
    pub network_rx: Option<i64>,
    pub network_tx: Option<i64>,
    pub online4: Option<bool>,
    pub online6: Option<bool>,
    pub tcp_estab: Option<i32>,
    pub udp: Option<i32>,
    pub process: Option<i32>,
    pub thread: Option<i32>,
    pub disks: Vec<DiskSample>,
    pub net_quality: Vec<NetQualitySample>,
    pub custom: Vec<CustomSample>,
    pub sys_info: Option<SysInfoSample>,
    pub vnstat: Option<VnstatSample>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct DiskSample {
    pub mount: String,
    pub fs: String,
    pub total: i64,
    pub used: i64,
    pub free: i64,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct NetQualitySample {
    pub carrier: String,
    pub latency_ms: Option<f64>,
    pub loss_rate: Option<f64>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct CustomSample {
    pub key: String,
    pub value: Option<f64>,
}

/// vnStat 月度流量（可选）：与 `network_in/out`（自开机累计）语义不同，
/// 服务端把它作为“月流量”的唯一事实源。
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct VnstatSample {
    /// "YYYY-MM"
    pub month: String,
    pub rx_bytes: i64,
    pub tx_bytes: i64,
    /// "all" 或接口名/逗号列表
    pub iface: String,
    pub collected_at: i64,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct SysInfoSample {
    pub host_name: String,
    pub os_name: String,
    /// 发行版 ID（debian/ubuntu/…；非 Linux 为 macos/freebsd/windows）
    pub os_distro: String,
    pub os_arch: String,
    pub os_release: String,
    pub kernel_version: String,
    pub cpu_num: u32,
    pub cpu_brand: String,
    pub cpu_vendor_id: String,
    pub boot_time: u64,
    pub client_version: String,
}

/// 主机持久化元数据 + 内存状态字段（设计 §3.4 / §6）。
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct HostMeta {
    pub id: i64,
    pub name: String,
    pub alias: String,
    pub group_id: String,
    /// meta_json 原始 JSON（labels/location/type/weight/notify）
    pub meta_json: serde_json::Value,
    pub created_at: i64,
    pub updated_at: i64,
}

/// `/api/v1/status` 快照：最新 raw 行 + 主机元数据。
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct HostSnapshot {
    pub host_id: i64,
    pub name: String,
    pub alias: String,
    pub group_id: String,
    pub meta: serde_json::Value,
    pub online: bool,
    pub last_seen_ts: Option<i64>,
    pub ts: Option<i64>,
    pub cpu: Option<f64>,
    pub load_1: Option<f64>,
    pub load_5: Option<f64>,
    pub load_15: Option<f64>,
    pub memory_total: Option<i64>,
    pub memory_used: Option<i64>,
    pub swap_total: Option<i64>,
    pub swap_used: Option<i64>,
    pub network_in: Option<i64>,
    pub network_out: Option<i64>,
    pub network_rx: Option<i64>,
    pub network_tx: Option<i64>,
    pub online4: Option<bool>,
    pub online6: Option<bool>,
    pub tcp: Option<i32>,
    pub udp: Option<i32>,
    pub process: Option<i32>,
    pub thread: Option<i32>,
    pub disks: Vec<DiskSample>,
    pub net_quality: Vec<NetQualitySample>,
    pub custom: Vec<CustomSample>,
    pub sys_info: Option<SysInfoSample>,
    pub vnstat: Option<VnstatSample>,
    pub updated: i64,
}

/// 当前 firing 的告警状态（M3 起由规则引擎写入；M1/M2 返回空列表）。
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct AlertState {
    pub rule_id: i64,
    pub rule_name: String,
    pub host_id: i64,
    pub host_name: String,
    pub phase: String,
    pub condition_since: Option<i64>,
    pub fired_at: Option<i64>,
    pub last_transition_at: Option<i64>,
    pub last_notified_at: Option<i64>,
    pub cooldown_until: Option<i64>,
    pub flapping_count: i64,
    pub last_value: Option<f64>,
    pub last_eval_ts: Option<i64>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct Incident {
    pub id: i64,
    pub host_id: Option<i64>,
    pub host_name: String,
    pub host_meta_json: serde_json::Value,
    pub kind: String,
    pub severity: String,
    pub started_at: i64,
    pub ended_at: Option<i64>,
    pub rule_id: Option<i64>,
    pub detail_json: serde_json::Value,
    pub ai_summary: Option<String>,
}

/// 历史查询（设计 §6）。
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct HistoryQuery {
    /// 主机名；空 = 全部主机逐个出点（M1 支持单主机优先）
    pub host: Option<String>,
    pub start: i64,
    pub end: i64,
    /// None = 按 range 自动降采样（默认）
    pub granularity: Option<Granularity>,
    pub disks: bool,
    pub cursor: Option<i64>,
    /// 默认 500，上限 2000
    pub limit: u32,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct HistoryPoint {
    pub host: String,
    pub ts: i64,
    pub cpu_avg: Option<f64>,
    pub cpu_max: Option<f64>,
    pub mem_avg: Option<i64>,
    pub mem_max: Option<i64>,
    pub net_in_delta: Option<f64>,
    pub net_out_delta: Option<f64>,
    pub net_rx_avg: Option<f64>,
    pub net_tx_avg: Option<f64>,
    pub online_ratio: Option<f64>,
    pub disks: Vec<DiskSample>,
    pub net_quality: Vec<NetQualitySample>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct HistoryWindow {
    pub host: Option<String>,
    pub granularity: i64,
    pub points: Vec<HistoryPoint>,
    pub next_cursor: Option<i64>,
}

/// 主机过滤（M4 会扩展为标签查询）。
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct HostFilter {
    pub group: Option<String>,
    pub name: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum UptimeRange {
    #[default]
    Day,
    Month,
    Year,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct UptimeQuery {
    pub host: String,
    pub range: UptimeRange,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct UptimeReport {
    pub host: String,
    pub range: UptimeRange,
    pub granularity: i64,
    /// 窗口内应有的 bucket 数（缺失 bucket 计入不可用，修正旧实现只统计已有 bucket 导致的虚高）
    pub total_buckets: i64,
    pub up_buckets: i64,
    pub ratio: f64,
    /// 平均恢复时间（秒，仅 NodeDown 已关闭事故）
    pub mttr_secs: Option<f64>,
    /// 平均无故障时间（秒）
    pub mtbf_secs: Option<f64>,
    pub downtime_secs: i64,
    pub incident_count: i64,
}

impl StatSample {
    /// 从 protobuf 报文构造 + 基本校验（seq>0、ts>0、host_id/key_id 非空）。
    pub fn try_from_pb(pb: glow_protocol::pb::ReportRequest) -> Result<StatSample> {
        if pb.host_id.is_empty() || pb.key_id.is_empty() {
            return Err(ServiceError::invalid("host_id/key_id must not be empty"));
        }
        if pb.seq == 0 {
            return Err(ServiceError::invalid("seq must be > 0"));
        }
        if pb.ts == 0 {
            return Err(ServiceError::invalid("ts must be > 0"));
        }
        let sys_info = pb.sys_info.as_ref().map(|s| SysInfoSample {
            host_name: s.host_name.clone(),
            os_name: s.os_name.clone(),
            os_distro: s.os_distro.clone(),
            os_arch: s.os_arch.clone(),
            os_release: s.os_release.clone(),
            kernel_version: s.kernel_version.clone(),
            cpu_num: s.cpu_num,
            cpu_brand: s.cpu_brand.clone(),
            cpu_vendor_id: s.cpu_vendor_id.clone(),
            boot_time: s.boot_time,
            client_version: s.client_version.clone(),
        });
        Ok(StatSample {
            host_id: pb.host_id,
            key_id: pb.key_id,
            seq: pb.seq,
            seq_reset: pb.seq_reset,
            ts: pb.ts as i64,
            cpu: none_if_nan(pb.cpu),
            load_1: none_if_nan(pb.load_1),
            load_5: none_if_nan(pb.load_5),
            load_15: none_if_nan(pb.load_15),
            memory_total: opt_u64(pb.memory_total),
            memory_used: opt_u64(pb.memory_used),
            swap_total: opt_u64(pb.swap_total),
            swap_used: opt_u64(pb.swap_used),
            network_in: opt_u64(pb.network_in),
            network_out: opt_u64(pb.network_out),
            network_rx: opt_u64(pb.network_rx),
            network_tx: opt_u64(pb.network_tx),
            online4: Some(pb.online4),
            online6: Some(pb.online6),
            tcp_estab: opt_u32(pb.tcp_estab),
            udp: opt_u32(pb.udp),
            process: opt_u32(pb.process),
            thread: opt_u32(pb.thread),
            disks: pb
                .disks
                .into_iter()
                .map(|d| DiskSample {
                    mount: d.mount,
                    fs: d.fs,
                    total: d.total as i64,
                    used: d.used as i64,
                    free: d.free as i64,
                })
                .collect(),
            net_quality: pb
                .net_quality
                .into_iter()
                .map(|n| NetQualitySample {
                    carrier: n.carrier,
                    latency_ms: none_if_nan(n.latency_ms),
                    loss_rate: none_if_nan(n.loss_rate),
                })
                .collect(),
            custom: pb
                .custom
                .into_iter()
                .map(|c| CustomSample {
                    key: c.key,
                    value: none_if_nan(c.value),
                })
                .collect(),
            sys_info,
            vnstat: if pb.vnstat_month.is_empty() || (pb.vnstat_month_in == 0 && pb.vnstat_month_out == 0) {
                None
            } else {
                Some(VnstatSample {
                    month: pb.vnstat_month,
                    rx_bytes: opt_u64(pb.vnstat_month_in).unwrap_or(0),
                    tx_bytes: opt_u64(pb.vnstat_month_out).unwrap_or(0),
                    iface: if pb.vnstat_iface.is_empty() {
                        "all".to_string()
                    } else {
                        pb.vnstat_iface
                    },
                    collected_at: opt_u64(pb.vnstat_collected_at).unwrap_or(0),
                })
            },
        })
    }
}

fn none_if_nan(v: f64) -> Option<f64> {
    if v.is_nan() {
        None
    } else {
        Some(v)
    }
}

fn opt_u64(v: u64) -> Option<i64> {
    if v > i64::MAX as u64 {
        None
    } else {
        Some(v as i64)
    }
}

fn opt_u32(v: u32) -> Option<i32> {
    if v > i32::MAX as u32 {
        None
    } else {
        Some(v as i32)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sample_from_pb_roundtrip() {
        let pb = glow_protocol::pb::ReportRequest {
            host_id: "h1".into(),
            key_id: "k1".into(),
            seq: 1,
            ts: 1_700_000_000,
            cpu: 42.5,
            online4: true,
            ..Default::default()
        };
        let s = StatSample::try_from_pb(pb).unwrap();
        assert_eq!(s.host_id, "h1");
        assert_eq!(s.seq, 1);
        assert_eq!(s.cpu, Some(42.5));
        assert!(s.online4 == Some(true));
    }

    #[test]
    fn sample_rejects_bad_fields() {
        let pb = glow_protocol::pb::ReportRequest {
            host_id: "".into(),
            key_id: "k1".into(),
            seq: 1,
            ts: 1,
            ..Default::default()
        };
        assert!(StatSample::try_from_pb(pb).is_err());
    }

    #[test]
    fn granularity_fallback() {
        assert_eq!(Granularity::from_secs(60), Granularity::Minute);
        assert_eq!(Granularity::from_secs(120), Granularity::Minute);
        assert_eq!(Granularity::from_secs(86400), Granularity::Day);
        assert_eq!(Granularity::from_secs(200_000), Granularity::Day);
    }
}
