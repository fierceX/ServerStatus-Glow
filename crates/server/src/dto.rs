//! API DTO（设计 §7.4/§11）：`utoipa` 为唯一 REST 契约源。
//!
//! 领域类型来自 `glow-server-core`（不依赖 utoipa），本模块只做「领域 → HTTP 契约」映射，
//! 保证 OpenAPI 声明与实际响应体一致（此前 paths 只有状态码、无 body schema，前端手写类型）。

use glow_server_core::domain::*;
use serde::{Deserialize, Serialize};
use utoipa::ToSchema;

#[derive(Debug, Serialize, ToSchema)]
pub struct DiskDto {
    pub mount: String,
    pub fs: String,
    pub total: i64,
    pub used: i64,
    pub free: i64,
}

impl From<&DiskSample> for DiskDto {
    fn from(d: &DiskSample) -> Self {
        DiskDto {
            mount: d.mount.clone(),
            fs: d.fs.clone(),
            total: d.total,
            used: d.used,
            free: d.free,
        }
    }
}

#[derive(Debug, Serialize, ToSchema)]
pub struct NetQualityDto {
    pub carrier: String,
    pub latency_ms: Option<f64>,
    pub loss_rate: Option<f64>,
}

impl From<&NetQualitySample> for NetQualityDto {
    fn from(n: &NetQualitySample) -> Self {
        NetQualityDto {
            carrier: n.carrier.clone(),
            latency_ms: n.latency_ms,
            loss_rate: n.loss_rate,
        }
    }
}

#[derive(Debug, Serialize, ToSchema)]
pub struct CustomMetricDto {
    pub key: String,
    pub value: Option<f64>,
}

impl From<&CustomSample> for CustomMetricDto {
    fn from(c: &CustomSample) -> Self {
        CustomMetricDto {
            key: c.key.clone(),
            value: c.value,
        }
    }
}

#[derive(Debug, Serialize, ToSchema)]
pub struct SysInfoDto {
    pub host_name: String,
    pub os_name: String,
    /// 发行版 ID（debian/ubuntu/…）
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

impl From<&SysInfoSample> for SysInfoDto {
    fn from(s: &SysInfoSample) -> Self {
        SysInfoDto {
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
        }
    }
}

/// `GET /api/v1/status` 的单主机快照。
#[derive(Debug, Serialize, ToSchema)]
pub struct VnstatDto {
    /// "YYYY-MM"
    pub month: String,
    /// 当月累计下行字节（vnStat rx）
    pub rx_bytes: i64,
    /// 当月累计上行字节（vnStat tx）
    pub tx_bytes: i64,
    pub iface: String,
    /// 客户端取值时间（UTC 秒）
    pub collected_at: i64,
}

impl From<&VnstatSample> for VnstatDto {
    fn from(v: &VnstatSample) -> Self {
        VnstatDto {
            month: v.month.clone(),
            rx_bytes: v.rx_bytes,
            tx_bytes: v.tx_bytes,
            iface: v.iface.clone(),
            collected_at: v.collected_at,
        }
    }
}

#[derive(Debug, Serialize, ToSchema)]
pub struct HostSnapshotDto {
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
    pub disks: Vec<DiskDto>,
    pub net_quality: Vec<NetQualityDto>,
    pub custom: Vec<CustomMetricDto>,
    pub sys_info: Option<SysInfoDto>,
    /// vnStat 月流量（启用且可用时存在；与 network_in/out 的自开机累计不同）
    pub vnstat: Option<VnstatDto>,
    pub updated: i64,
}

impl From<&HostSnapshot> for HostSnapshotDto {
    fn from(s: &HostSnapshot) -> Self {
        HostSnapshotDto {
            host_id: s.host_id,
            name: s.name.clone(),
            alias: s.alias.clone(),
            group_id: s.group_id.clone(),
            meta: s.meta.clone(),
            online: s.online,
            last_seen_ts: s.last_seen_ts,
            ts: s.ts,
            cpu: s.cpu,
            load_1: s.load_1,
            load_5: s.load_5,
            load_15: s.load_15,
            memory_total: s.memory_total,
            memory_used: s.memory_used,
            swap_total: s.swap_total,
            swap_used: s.swap_used,
            network_in: s.network_in,
            network_out: s.network_out,
            network_rx: s.network_rx,
            network_tx: s.network_tx,
            online4: s.online4,
            online6: s.online6,
            tcp: s.tcp,
            udp: s.udp,
            process: s.process,
            thread: s.thread,
            disks: s.disks.iter().map(DiskDto::from).collect(),
            net_quality: s.net_quality.iter().map(NetQualityDto::from).collect(),
            custom: s.custom.iter().map(CustomMetricDto::from).collect(),
            sys_info: s.sys_info.as_ref().map(SysInfoDto::from),
            vnstat: s.vnstat.as_ref().map(VnstatDto::from),
            updated: s.updated,
        }
    }
}

#[derive(Debug, Serialize, ToSchema)]
pub struct StatusResponse {
    pub updated: i64,
    pub servers: Vec<HostSnapshotDto>,
}

#[derive(Debug, Serialize, ToSchema)]
pub struct HostMetaDto {
    pub id: i64,
    pub name: String,
    pub alias: String,
    pub group_id: String,
    pub meta_json: serde_json::Value,
    pub created_at: i64,
    pub updated_at: i64,
}

impl From<&HostMeta> for HostMetaDto {
    fn from(m: &HostMeta) -> Self {
        HostMetaDto {
            id: m.id,
            name: m.name.clone(),
            alias: m.alias.clone(),
            group_id: m.group_id.clone(),
            meta_json: m.meta_json.clone(),
            created_at: m.created_at,
            updated_at: m.updated_at,
        }
    }
}

#[derive(Debug, Serialize, ToSchema)]
pub struct HistoryPointDto {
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
    pub disks: Vec<DiskDto>,
    pub net_quality: Vec<NetQualityDto>,
}

impl From<&HistoryPoint> for HistoryPointDto {
    fn from(p: &HistoryPoint) -> Self {
        HistoryPointDto {
            host: p.host.clone(),
            ts: p.ts,
            cpu_avg: p.cpu_avg,
            cpu_max: p.cpu_max,
            mem_avg: p.mem_avg,
            mem_max: p.mem_max,
            net_in_delta: p.net_in_delta,
            net_out_delta: p.net_out_delta,
            net_rx_avg: p.net_rx_avg,
            net_tx_avg: p.net_tx_avg,
            online_ratio: p.online_ratio,
            disks: p.disks.iter().map(DiskDto::from).collect(),
            net_quality: p.net_quality.iter().map(NetQualityDto::from).collect(),
        }
    }
}

#[derive(Debug, Serialize, ToSchema)]
pub struct HistoryWindowDto {
    pub host: Option<String>,
    pub granularity: i64,
    pub points: Vec<HistoryPointDto>,
    pub next_cursor: Option<i64>,
}

impl From<&HistoryWindow> for HistoryWindowDto {
    fn from(w: &HistoryWindow) -> Self {
        HistoryWindowDto {
            host: w.host.clone(),
            granularity: w.granularity,
            points: w.points.iter().map(HistoryPointDto::from).collect(),
            next_cursor: w.next_cursor,
        }
    }
}

#[derive(Debug, Serialize, ToSchema)]
pub struct AlertStateDto {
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

impl From<&AlertState> for AlertStateDto {
    fn from(a: &AlertState) -> Self {
        AlertStateDto {
            rule_id: a.rule_id,
            rule_name: a.rule_name.clone(),
            host_id: a.host_id,
            host_name: a.host_name.clone(),
            phase: a.phase.clone(),
            condition_since: a.condition_since,
            fired_at: a.fired_at,
            last_transition_at: a.last_transition_at,
            last_notified_at: a.last_notified_at,
            cooldown_until: a.cooldown_until,
            flapping_count: a.flapping_count,
            last_value: a.last_value,
            last_eval_ts: a.last_eval_ts,
        }
    }
}

#[derive(Debug, Serialize, ToSchema)]
pub struct IncidentDto {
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

impl From<&Incident> for IncidentDto {
    fn from(i: &Incident) -> Self {
        IncidentDto {
            id: i.id,
            host_id: i.host_id,
            host_name: i.host_name.clone(),
            host_meta_json: i.host_meta_json.clone(),
            kind: i.kind.clone(),
            severity: i.severity.clone(),
            started_at: i.started_at,
            ended_at: i.ended_at,
            rule_id: i.rule_id,
            detail_json: i.detail_json.clone(),
            ai_summary: i.ai_summary.clone(),
        }
    }
}

#[derive(Debug, Serialize, ToSchema)]
pub struct UptimeReportDto {
    pub host: String,
    pub range: String,
    pub granularity: i64,
    pub total_buckets: i64,
    pub up_buckets: i64,
    pub ratio: f64,
    pub mttr_secs: Option<f64>,
    pub mtbf_secs: Option<f64>,
    pub downtime_secs: i64,
    pub incident_count: i64,
}

impl From<&UptimeReport> for UptimeReportDto {
    fn from(u: &UptimeReport) -> Self {
        let range = match u.range {
            UptimeRange::Day => "day",
            UptimeRange::Month => "month",
            UptimeRange::Year => "year",
        };
        UptimeReportDto {
            host: u.host.clone(),
            range: range.to_string(),
            granularity: u.granularity,
            total_buckets: u.total_buckets,
            up_buckets: u.up_buckets,
            ratio: u.ratio,
            mttr_secs: u.mttr_secs,
            mtbf_secs: u.mtbf_secs,
            downtime_secs: u.downtime_secs,
            incident_count: u.incident_count,
        }
    }
}

// ---------- M3：告警规则 / 静默 / 维护窗口 ----------

#[derive(Debug, Serialize, ToSchema)]
pub struct RuleDto {
    pub id: i64,
    pub name: String,
    pub metric: String,
    pub op: String,
    pub threshold: f64,
    pub duration_secs: i64,
    pub severity: String,
    pub enabled: bool,
    pub host_scope: String,
    pub channels: Vec<String>,
    pub updated_at: i64,
}

impl From<&glow_server_core::Rule> for RuleDto {
    fn from(r: &glow_server_core::Rule) -> Self {
        RuleDto {
            id: r.id,
            name: r.name.clone(),
            metric: r.metric.clone(),
            op: r.op.clone(),
            threshold: r.threshold,
            duration_secs: r.duration_secs,
            severity: r.severity.clone(),
            enabled: r.enabled,
            host_scope: r.host_scope.clone(),
            channels: r.channels.clone(),
            updated_at: r.updated_at,
        }
    }
}

#[derive(Debug, Deserialize, ToSchema)]
pub struct RuleReq {
    pub name: String,
    pub metric: String,
    pub op: String,
    pub threshold: f64,
    #[serde(default)]
    pub duration_secs: i64,
    #[serde(default = "default_severity")]
    pub severity: String,
    #[serde(default = "default_enabled")]
    pub enabled: bool,
    #[serde(default = "default_scope")]
    pub host_scope: String,
    #[serde(default)]
    pub channels: Vec<String>,
}

fn default_severity() -> String {
    "warning".into()
}

fn default_enabled() -> bool {
    true
}

fn default_scope() -> String {
    "*".into()
}

impl RuleReq {
    pub fn into_input(self) -> glow_server_core::RuleInput {
        glow_server_core::RuleInput {
            name: self.name,
            metric: self.metric,
            op: self.op,
            threshold: self.threshold,
            duration_secs: self.duration_secs,
            severity: self.severity,
            enabled: self.enabled,
            host_scope: self.host_scope,
            channels: self.channels,
        }
    }
}

#[derive(Debug, Serialize, ToSchema)]
pub struct DryRunHostDto {
    pub host: String,
    pub value: Option<f64>,
    pub satisfied: Option<bool>,
    pub phase: String,
}

#[derive(Debug, Serialize, ToSchema)]
pub struct DryRunDto {
    pub rule_id: i64,
    pub rule_name: String,
    pub hosts: Vec<DryRunHostDto>,
}

#[derive(Debug, Serialize, ToSchema)]
pub struct WindowDto {
    pub id: i64,
    pub scope: String,
    pub starts_at: i64,
    pub ends_at: i64,
    pub reason: String,
    pub created_by: String,
}

impl From<&glow_server_core::alert::store::WindowRow> for WindowDto {
    fn from(w: &glow_server_core::alert::store::WindowRow) -> Self {
        WindowDto {
            id: w.0,
            scope: w.1.clone(),
            starts_at: w.2,
            ends_at: w.3,
            reason: w.4.clone(),
            created_by: w.5.clone(),
        }
    }
}

#[derive(Debug, Deserialize, ToSchema)]
pub struct WindowReq {
    pub scope: String,
    pub starts_at: i64,
    pub ends_at: i64,
    #[serde(default)]
    pub reason: String,
    #[serde(default)]
    pub created_by: String,
}

// ---------- M4：主机元数据 / 用户 / 探测 ----------

#[derive(Debug, Deserialize, ToSchema)]
pub struct HostCreateReq {
    pub name: String,
    #[serde(default)]
    pub alias: String,
    #[serde(default)]
    pub group_id: String,
    #[serde(default)]
    pub meta_json: Option<serde_json::Value>,
}

#[derive(Debug, Deserialize, ToSchema)]
pub struct HostUpdateReq {
    #[serde(default)]
    pub alias: Option<String>,
    #[serde(default)]
    pub group_id: Option<String>,
    #[serde(default)]
    pub meta_json: Option<serde_json::Value>,
}

#[derive(Debug, Deserialize, ToSchema)]
pub struct UserCreateReq {
    pub username: String,
    pub password: String,
    #[serde(default = "default_role_name")]
    pub role: String,
    #[serde(default)]
    pub group_scope: String,
}

fn default_role_name() -> String {
    "viewer".into()
}

#[derive(Debug, Serialize, ToSchema)]
pub struct UserDto {
    pub id: i64,
    pub username: String,
    pub role: String,
    pub group_scope: String,
    pub created_at: i64,
}

impl From<&glow_server_core::admin::UserRow> for UserDto {
    fn from(u: &glow_server_core::admin::UserRow) -> Self {
        UserDto {
            id: u.id,
            username: u.username.clone(),
            role: u.role.clone(),
            group_scope: u.group_scope.clone(),
            created_at: u.created_at,
        }
    }
}

#[derive(Debug, Serialize, ToSchema)]
pub struct ApiKeyDto {
    pub user_id: i64,
    /// 明文只返回一次（DB 只存 sha256）
    pub api_key: String,
}

#[derive(Debug, Serialize, ToSchema)]
pub struct ChannelInfoDto {
    pub name: String,
    pub kind: String,
}

#[derive(Debug, Serialize, ToSchema)]
pub struct AuditDto {
    pub id: i64,
    pub actor: String,
    pub action: String,
    pub target: String,
    pub ts: i64,
}

#[derive(Debug, Deserialize, ToSchema)]
pub struct ProbeReq {
    pub id: String,
    pub kind: String,
    pub target: String,
    #[serde(default = "default_probe_interval")]
    pub interval_secs: i64,
    #[serde(default = "default_probe_timeout")]
    pub timeout_ms: i64,
    #[serde(default = "default_enabled")]
    pub enabled: bool,
    #[serde(default)]
    pub labels: String,
    #[serde(default)]
    pub rule_binding: String,
}

fn default_probe_interval() -> i64 {
    60
}

fn default_probe_timeout() -> i64 {
    5000
}

#[derive(Debug, Serialize, ToSchema)]
pub struct ProbeDto {
    pub id: String,
    pub kind: String,
    pub target: String,
    pub interval_secs: i64,
    pub timeout_ms: i64,
    pub enabled: bool,
    pub labels: String,
    pub rule_binding: String,
    pub updated_at: i64,
}

#[derive(Debug, Serialize, ToSchema)]
pub struct ProbeLatestDto {
    pub id: String,
    pub kind: String,
    pub target: String,
    pub enabled: bool,
    pub ts: Option<i64>,
    pub ok: Option<bool>,
    pub latency_ms: Option<f64>,
    pub status_code: Option<i64>,
    pub detail_json: Option<serde_json::Value>,
}

#[derive(Debug, Serialize, ToSchema)]
pub struct ProbeResultDto {
    pub id: i64,
    pub probe_id: String,
    pub ts: i64,
    pub ok: bool,
    pub latency_ms: Option<f64>,
    pub status_code: Option<i64>,
    pub detail_json: serde_json::Value,
}
