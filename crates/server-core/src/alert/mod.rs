//! 规则化告警（设计 §3.2）：领域模型 + **纯评估函数**（虚拟时钟可测）+ 存储/引擎/outbox 子模块。
//!
//! 设计约束：
//! - 状态机 `inactive → pending(condition_since) → firing(duration) → recovered`；
//! - 阈值/持续/冷却/flapping/silence/maintenance 全部在纯函数里决策，DB 只做持久化；
//! - 通知渠道由 server 注入的 `ChannelRegistry`（内置 log/webhook）交付；`channels` 为空时不写 outbox。

pub mod engine;
pub mod outbox;
pub mod store;

use crate::domain::HostSnapshot;
use std::collections::{HashMap, HashSet};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Phase {
    #[default]
    Inactive,
    Pending,
    Firing,
}

impl Phase {
    pub fn as_str(&self) -> &'static str {
        match self {
            Phase::Inactive => "inactive",
            Phase::Pending => "pending",
            Phase::Firing => "firing",
        }
    }

    pub fn parse(s: &str) -> Phase {
        match s {
            "pending" => Phase::Pending,
            "firing" => Phase::Firing,
            _ => Phase::Inactive,
        }
    }
}

#[derive(Debug, Clone, Default)]
pub struct StateRow {
    pub phase: Phase,
    pub condition_since: Option<i64>,
    pub fired_at: Option<i64>,
    pub last_transition_at: Option<i64>,
    pub last_notified_at: Option<i64>,
    pub cooldown_until: Option<i64>,
    pub flapping_count: i64,
}

#[derive(Debug, Clone)]
pub struct Rule {
    pub id: i64,
    pub name: String,
    pub metric: String,
    pub op: String,
    pub threshold: f64,
    pub duration_secs: i64,
    pub severity: String,
    pub enabled: bool,
    pub host_scope: String,
    /// 通知渠道名（空 = 不通知；本期无渠道适配器）
    pub channels: Vec<String>,
    pub updated_at: i64,
}

/// 评估用的主机视图（由 `HostSnapshot` 派生，避免引擎依赖存储细节）。
#[derive(Debug, Clone)]
pub struct HostView {
    pub id: i64,
    pub name: String,
    pub group_id: String,
    pub labels: HashMap<String, String>,
    pub online: bool,
    pub last_seen_ts: Option<i64>,
    pub cpu: Option<f64>,
    pub memory_usage: Option<f64>,
    pub swap_usage: Option<f64>,
    pub disk_usage: Option<f64>,
    pub network_speed: Option<f64>,
    pub ping_latency: Option<f64>,
    pub ping_loss: Option<f64>,
}

impl HostView {
    pub fn from_snapshot(s: &HostSnapshot) -> HostView {
        let labels = s
            .meta
            .get("labels")
            .and_then(|v| v.as_object())
            .map(|o| {
                o.iter()
                    .map(|(k, v)| {
                        (
                            k.clone(),
                            v.as_str().map(|x| x.to_string()).unwrap_or_else(|| v.to_string()),
                        )
                    })
                    .collect()
            })
            .unwrap_or_default();
        let usage = |used: Option<i64>, total: Option<i64>| -> Option<f64> {
            match (used, total) {
                (Some(u), Some(t)) if t > 0 => Some(u as f64 / t as f64 * 100.0),
                _ => None,
            }
        };
        let disk_usage = s
            .disks
            .iter()
            .filter(|d| d.total > 0)
            .map(|d| d.used as f64 / d.total as f64 * 100.0)
            .fold(None, |acc: Option<f64>, v| Some(acc.map_or(v, |a| a.max(v))));
        let network_speed = match (s.network_rx, s.network_tx) {
            (Some(a), Some(b)) => Some((a as f64) + (b as f64)),
            (Some(a), None) => Some(a as f64),
            (None, Some(b)) => Some(b as f64),
            _ => None,
        };
        let latencies: Vec<f64> = s.net_quality.iter().filter_map(|n| n.latency_ms).collect();
        let losses: Vec<f64> = s.net_quality.iter().filter_map(|n| n.loss_rate).collect();
        HostView {
            id: s.host_id,
            name: s.name.clone(),
            group_id: s.group_id.clone(),
            labels,
            online: s.online,
            last_seen_ts: s.last_seen_ts,
            cpu: s.cpu,
            memory_usage: usage(s.memory_used, s.memory_total),
            swap_usage: usage(s.swap_used, s.swap_total),
            disk_usage,
            network_speed,
            ping_latency: if latencies.is_empty() {
                None
            } else {
                Some(latencies.iter().sum::<f64>() / latencies.len() as f64)
            },
            ping_loss: if losses.is_empty() {
                None
            } else {
                Some(losses.iter().sum::<f64>() / losses.len() as f64)
            },
        }
    }
}

/// 探测评估视图（取每个启用探测的最新结果）。
#[derive(Debug, Clone, Default)]
pub struct ProbeView {
    pub id: String,
    pub kind: String,
    pub target: String,
    pub ts: Option<i64>,
    pub ok: Option<bool>,
    pub latency_ms: Option<f64>,
    /// SSL 探测解析出的证书剩余天数（仅 ssl 探测且解析成功时）
    pub cert_days_left: Option<f64>,
}

pub fn is_probe_metric(metric: &str) -> bool {
    matches!(metric, "probe_ok" | "probe_latency_ms" | "probe_cert_days")
}

pub fn probe_value(p: &ProbeView, metric: &str) -> Option<f64> {
    match metric {
        "probe_ok" => p.ok.map(|ok| if ok { 1.0 } else { 0.0 }),
        "probe_latency_ms" => p.latency_ms,
        "probe_cert_days" => p.cert_days_left,
        _ => None,
    }
}

/// 探测规则的 `host_scope`：`*`（全部启用探测）或 `probe:<id>`（逗号分隔为 OR）。
pub fn probe_scope_matches(scope: &str, probe_id: &str) -> bool {
    let scope = scope.trim();
    if scope.is_empty() || scope == "*" {
        return true;
    }
    scope.split(',').any(|part| {
        let p = part.trim();
        p == "*" || p.strip_prefix("probe:").is_some_and(|id| id.trim() == probe_id)
    })
}

/// 静默/维护窗口（`scope` 语法见 `scope_covers`）。
#[derive(Debug, Clone)]
pub struct WindowScope {
    pub scope: String,
    pub starts_at: i64,
    pub ends_at: i64,
}

impl WindowScope {
    pub fn active(&self, now: i64) -> bool {
        self.starts_at <= now && now < self.ends_at
    }
}

#[derive(Debug, Clone, PartialEq)]
pub enum Action {
    Pending {
        rule_id: i64,
        rule_name: String,
        severity: String,
        host_id: i64,
        host_name: String,
        value: f64,
        channels: Vec<String>,
    },
    Fire {
        rule_id: i64,
        rule_name: String,
        severity: String,
        host_id: i64,
        host_name: String,
        value: f64,
        channels: Vec<String>,
    },
    Recover {
        rule_id: i64,
        rule_name: String,
        severity: String,
        host_id: i64,
        host_name: String,
        value: f64,
        channels: Vec<String>,
    },
    CancelPending {
        rule_id: i64,
        host_id: i64,
    },
    /// 探测类规则（metric = probe_ok / probe_latency_ms）。
    ProbePending {
        rule_id: i64,
        rule_name: String,
        severity: String,
        probe_id: String,
        value: f64,
        channels: Vec<String>,
    },
    ProbeFire {
        rule_id: i64,
        rule_name: String,
        severity: String,
        probe_id: String,
        value: f64,
        channels: Vec<String>,
    },
    ProbeRecover {
        rule_id: i64,
        rule_name: String,
        severity: String,
        probe_id: String,
        value: f64,
        channels: Vec<String>,
    },
    ProbeCancelPending {
        rule_id: i64,
        probe_id: String,
    },
    Down {
        host_id: i64,
        host_name: String,
        last_seen: Option<i64>,
    },
    Up {
        host_id: i64,
        host_name: String,
    },
}

pub struct TickCtx<'a> {
    pub now: i64,
    pub offline_secs: i64,
    pub flapping_threshold: i64,
    pub rules: &'a [Rule],
    pub hosts: &'a [HostView],
    pub states: &'a HashMap<(i64, i64), StateRow>,
    /// 滑动窗口内 (rule,host) 的转换次数
    pub transitions: &'a HashMap<(i64, i64), i64>,
    /// 探测类规则状态：滑动窗口内 (rule,probe_id) 的转换次数
    pub probes: &'a [ProbeView],
    pub probe_states: &'a HashMap<(i64, String), StateRow>,
    pub probe_transitions: &'a HashMap<(i64, String), i64>,
    pub open_alert_hosts: &'a HashSet<(i64, i64)>,
    pub open_down_hosts: &'a HashSet<i64>,
    pub silences: &'a [WindowScope],
    pub maintenance: &'a [WindowScope],
}

/// 单轮评估（纯函数）：返回需要落库的动作。
pub fn evaluate(ctx: &TickCtx) -> Vec<Action> {
    let mut out = Vec::new();
    for host in ctx.hosts {
        if ctx
            .maintenance
            .iter()
            .any(|w| w.active(ctx.now) && scope_covers(&w.scope, host, None, &host.group_id))
        {
            continue;
        }

        // NodeDown / NodeUp
        let down = host
            .last_seen_ts
            .map(|ts| ctx.now - ts > ctx.offline_secs)
            .unwrap_or(false);
        if down && !ctx.open_down_hosts.contains(&host.id) {
            out.push(Action::Down {
                host_id: host.id,
                host_name: host.name.clone(),
                last_seen: host.last_seen_ts,
            });
        } else if !down && ctx.open_down_hosts.contains(&host.id) {
            out.push(Action::Up {
                host_id: host.id,
                host_name: host.name.clone(),
            });
        }

        for rule in ctx.rules.iter().filter(|r| r.enabled && !is_probe_metric(&r.metric)) {
            if !scope_matches(&rule.host_scope, host) {
                continue;
            }
            let Some(value) = metric_value(host, &rule.metric) else {
                continue;
            };
            let satisfied = compare(value, &rule.op, rule.threshold).unwrap_or(false);
            let state = ctx.states.get(&(rule.id, host.id)).cloned().unwrap_or_default();
            let silenced = ctx
                .silences
                .iter()
                .any(|w| w.active(ctx.now) && scope_covers(&w.scope, host, Some(rule), &host.group_id));
            let flapping = ctx.transitions.get(&(rule.id, host.id)).copied().unwrap_or(0) >= ctx.flapping_threshold;
            // 冷却期（恢复后 cooldown_until 之前）：状态照常评估，但不再发送通知。
            let cooling = state.cooldown_until.is_some_and(|until| ctx.now < until);
            let channels = if silenced || flapping || cooling {
                Vec::new()
            } else {
                rule.channels.clone()
            };

            match state.phase {
                Phase::Inactive => {
                    if satisfied {
                        if rule.duration_secs <= 0 {
                            out.push(Action::Fire {
                                rule_id: rule.id,
                                rule_name: rule.name.clone(),
                                severity: rule.severity.clone(),
                                host_id: host.id,
                                host_name: host.name.clone(),
                                value,
                                channels,
                            });
                        } else {
                            out.push(Action::Pending {
                                rule_id: rule.id,
                                rule_name: rule.name.clone(),
                                severity: rule.severity.clone(),
                                host_id: host.id,
                                host_name: host.name.clone(),
                                value,
                                channels,
                            });
                        }
                    }
                }
                Phase::Pending => {
                    if satisfied {
                        let since = state.condition_since.unwrap_or(ctx.now);
                        if ctx.now - since >= rule.duration_secs {
                            out.push(Action::Fire {
                                rule_id: rule.id,
                                rule_name: rule.name.clone(),
                                severity: rule.severity.clone(),
                                host_id: host.id,
                                host_name: host.name.clone(),
                                value,
                                channels,
                            });
                        }
                    } else {
                        out.push(Action::CancelPending {
                            rule_id: rule.id,
                            host_id: host.id,
                        });
                    }
                }
                Phase::Firing => {
                    if !satisfied {
                        out.push(Action::Recover {
                            rule_id: rule.id,
                            rule_name: rule.name.clone(),
                            severity: rule.severity.clone(),
                            host_id: host.id,
                            host_name: host.name.clone(),
                            value,
                            channels,
                        });
                    }
                }
            }
        }
    }

    // 探测类规则：每个启用探测（有最新结果）分别评估，状态机与主机规则一致。
    for rule in ctx.rules.iter().filter(|r| r.enabled && is_probe_metric(&r.metric)) {
        for probe in ctx.probes {
            if !probe_scope_matches(&rule.host_scope, &probe.id) {
                continue;
            }
            let Some(value) = probe_value(probe, &rule.metric) else {
                continue;
            };
            if ctx
                .maintenance
                .iter()
                .any(|w| w.active(ctx.now) && scope_covers_probe(&w.scope, probe, Some(rule)))
            {
                continue;
            }
            let satisfied = compare(value, &rule.op, rule.threshold).unwrap_or(false);
            let key = (rule.id, probe.id.clone());
            let state = ctx.probe_states.get(&key).cloned().unwrap_or_default();
            let silenced = ctx
                .silences
                .iter()
                .any(|w| w.active(ctx.now) && scope_covers_probe(&w.scope, probe, Some(rule)));
            let flapping = ctx.probe_transitions.get(&key).copied().unwrap_or(0) >= ctx.flapping_threshold;
            let cooling = state.cooldown_until.is_some_and(|until| ctx.now < until);
            let channels = if silenced || flapping || cooling {
                Vec::new()
            } else {
                rule.channels.clone()
            };
            match state.phase {
                Phase::Inactive => {
                    if satisfied {
                        if rule.duration_secs <= 0 {
                            out.push(Action::ProbeFire {
                                rule_id: rule.id,
                                rule_name: rule.name.clone(),
                                severity: rule.severity.clone(),
                                probe_id: probe.id.clone(),
                                value,
                                channels,
                            });
                        } else {
                            out.push(Action::ProbePending {
                                rule_id: rule.id,
                                rule_name: rule.name.clone(),
                                severity: rule.severity.clone(),
                                probe_id: probe.id.clone(),
                                value,
                                channels,
                            });
                        }
                    }
                }
                Phase::Pending => {
                    if satisfied {
                        let since = state.condition_since.unwrap_or(ctx.now);
                        if ctx.now - since >= rule.duration_secs {
                            out.push(Action::ProbeFire {
                                rule_id: rule.id,
                                rule_name: rule.name.clone(),
                                severity: rule.severity.clone(),
                                probe_id: probe.id.clone(),
                                value,
                                channels,
                            });
                        }
                    } else {
                        out.push(Action::ProbeCancelPending {
                            rule_id: rule.id,
                            probe_id: probe.id.clone(),
                        });
                    }
                }
                Phase::Firing => {
                    if !satisfied {
                        out.push(Action::ProbeRecover {
                            rule_id: rule.id,
                            rule_name: rule.name.clone(),
                            severity: rule.severity.clone(),
                            probe_id: probe.id.clone(),
                            value,
                            channels,
                        });
                    }
                }
            }
        }
    }
    out
}

/// 指标取值（`None` = 该主机/规则无数据，跳过评估）。
pub fn metric_value(h: &HostView, metric: &str) -> Option<f64> {
    match metric {
        "cpu" => h.cpu,
        "memory_usage" | "memory" => h.memory_usage,
        "swap_usage" | "swap" => h.swap_usage,
        "disk_usage" | "disk" => h.disk_usage,
        "network_speed" | "network" => h.network_speed,
        "ping_latency" => h.ping_latency,
        "ping_loss" => h.ping_loss,
        "online" => Some(if h.online { 1.0 } else { 0.0 }),
        _ => None,
    }
}

pub fn compare(value: f64, op: &str, threshold: f64) -> Option<bool> {
    Some(match op {
        ">" => value > threshold,
        ">=" => value >= threshold,
        "<" => value < threshold,
        "<=" => value <= threshold,
        "==" => (value - threshold).abs() < f64::EPSILON,
        "!=" => (value - threshold).abs() >= f64::EPSILON,
        _ => return None,
    })
}

/// `host_scope`：`*` / `name:<host>` / `group:<gid>` / `label:k=v[,...]`（全部逗号分隔项为 AND）。
pub fn scope_matches(scope: &str, host: &HostView) -> bool {
    scope_covers(scope, host, None, &host.group_id)
}

/// 静默/维护窗口对探测的覆盖：`*`、`probe:<id>`、`rule:<id>`（逗号分隔 AND）。
fn scope_covers_probe(scope: &str, probe: &ProbeView, rule: Option<&Rule>) -> bool {
    let scope = scope.trim();
    if scope.is_empty() || scope == "*" {
        return true;
    }
    for part in scope.split(',') {
        let p = part.trim();
        if p.is_empty() || p == "*" {
            continue;
        }
        if let Some(rest) = p.strip_prefix("probe:") {
            if probe.id != rest {
                return false;
            }
        } else if let Some(rest) = p.strip_prefix("rule:") {
            match rule {
                Some(r) if r.id.to_string() == rest => {}
                _ => return false,
            }
        } else {
            return false;
        }
    }
    true
}

fn scope_covers(scope: &str, host: &HostView, rule: Option<&Rule>, group_id: &str) -> bool {
    let scope = scope.trim();
    if scope.is_empty() || scope == "*" {
        return true;
    }
    for part in scope.split(',') {
        let p = part.trim();
        if p.is_empty() || p == "*" {
            continue;
        }
        if let Some(rest) = p.strip_prefix("name:") {
            if host.name != rest {
                return false;
            }
        } else if let Some(rest) = p.strip_prefix("group:") {
            if group_id != rest {
                return false;
            }
        } else if let Some(rest) = p.strip_prefix("label:") {
            let Some((k, v)) = rest.split_once('=') else {
                return false;
            };
            if host.labels.get(k.trim()).map(|x| x == v.trim()) != Some(true) {
                return false;
            }
        } else if let Some(rest) = p.strip_prefix("rule:") {
            match rule {
                Some(r) if r.id.to_string() == rest => {}
                _ => return false,
            }
        } else if let Some(rest) = p.strip_prefix("host:") {
            if host.name != rest {
                return false;
            }
        } else {
            return false;
        }
    }
    true
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::LazyLock;

    static EMPTY_PROBE_STATES: LazyLock<HashMap<(i64, String), StateRow>> = LazyLock::new(HashMap::new);
    static EMPTY_PROBE_TRANSITIONS: LazyLock<HashMap<(i64, String), i64>> = LazyLock::new(HashMap::new);

    fn host(id: i64, name: &str, cpu: f64, online: bool) -> HostView {
        HostView {
            id,
            name: name.into(),
            group_id: "g1".into(),
            labels: HashMap::from([("os".to_string(), "ubuntu".to_string())]),
            online,
            last_seen_ts: Some(1_000),
            cpu: Some(cpu),
            memory_usage: Some(50.0),
            swap_usage: None,
            disk_usage: Some(20.0),
            network_speed: Some(1024.0),
            ping_latency: Some(30.0),
            ping_loss: Some(0.0),
        }
    }

    fn rule(id: i64, op: &str, threshold: f64, duration: i64, channels: &[&str]) -> Rule {
        Rule {
            id,
            name: format!("r{id}"),
            metric: "cpu".into(),
            op: op.into(),
            threshold,
            duration_secs: duration,
            severity: "warning".into(),
            enabled: true,
            host_scope: "*".into(),
            channels: channels.iter().map(|s| s.to_string()).collect(),
            updated_at: 0,
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn ctx<'a>(
        now: i64,
        rules: &'a [Rule],
        hosts: &'a [HostView],
        states: &'a HashMap<(i64, i64), StateRow>,
        transitions: &'a HashMap<(i64, i64), i64>,
        open_alert_hosts: &'a HashSet<(i64, i64)>,
        open_down_hosts: &'a HashSet<i64>,
        silences: &'a [WindowScope],
        maintenance: &'a [WindowScope],
    ) -> TickCtx<'a> {
        TickCtx {
            now,
            offline_secs: 60,
            flapping_threshold: 6,
            rules,
            hosts,
            states,
            transitions,
            probes: &[],
            probe_states: LazyLock::force(&EMPTY_PROBE_STATES),
            probe_transitions: LazyLock::force(&EMPTY_PROBE_TRANSITIONS),
            open_alert_hosts,
            open_down_hosts,
            silences,
            maintenance,
        }
    }

    #[test]
    fn duration_zero_fires_immediately() {
        let rules = [rule(1, ">=", 90.0, 0, &["log"])];
        let hosts = [host(1, "h1", 95.0, true)];
        let states: HashMap<(i64, i64), StateRow> = HashMap::new();
        let tr: HashMap<(i64, i64), i64> = HashMap::new();
        let oa: HashSet<(i64, i64)> = HashSet::new();
        let od: HashSet<i64> = HashSet::new();
        let actions = evaluate(&ctx(1_000, &rules, &hosts, &states, &tr, &oa, &od, &[], &[]));
        let fires: Vec<_> = actions.iter().filter(|a| matches!(a, Action::Fire { .. })).collect();
        assert_eq!(fires.len(), 1);
        if let Action::Fire { channels, value, .. } = fires[0] {
            assert_eq!(channels, &vec!["log".to_string()]);
            assert!((*value - 95.0).abs() < 1e-6);
        }
    }

    #[test]
    fn pending_then_fire_after_duration() {
        let rules = [rule(1, ">=", 90.0, 60, &[])];
        let hosts = [host(1, "h1", 95.0, true)];
        let mut states = HashMap::new();
        let tr = HashMap::new();
        let oa = HashSet::new();
        let od = HashSet::new();

        // 第一次：pending
        let a1 = evaluate(&ctx(1_000, &rules, &hosts, &states, &tr, &oa, &od, &[], &[]));
        assert!(matches!(a1.as_slice(), [Action::Pending { .. }]));

        // 已 pending 30s：仍不 fire
        states.insert(
            (1, 1),
            StateRow {
                phase: Phase::Pending,
                condition_since: Some(1_000),
                ..Default::default()
            },
        );
        let a2 = evaluate(&ctx(1_030, &rules, &hosts, &states, &tr, &oa, &od, &[], &[]));
        assert!(a2.is_empty(), "{a2:?}");

        // 持续 60s：fire
        let a3 = evaluate(&ctx(1_060, &rules, &hosts, &states, &tr, &oa, &od, &[], &[]));
        assert!(matches!(a3.as_slice(), [Action::Fire { .. }]), "{a3:?}");
    }

    #[test]
    fn pending_cancelled_when_recovered() {
        let rules = [rule(1, ">=", 90.0, 60, &[])];
        let hosts = [host(1, "h1", 10.0, true)];
        let mut states = HashMap::new();
        states.insert(
            (1, 1),
            StateRow {
                phase: Phase::Pending,
                condition_since: Some(900),
                ..Default::default()
            },
        );
        let actions = evaluate(&ctx(
            1_000,
            &rules,
            &hosts,
            &states,
            &HashMap::new(),
            &HashSet::new(),
            &HashSet::new(),
            &[],
            &[],
        ));
        assert!(matches!(actions.as_slice(), [Action::CancelPending { .. }]));
    }

    #[test]
    fn firing_recovers() {
        let rules = [rule(1, ">=", 90.0, 0, &[])];
        let hosts = [host(1, "h1", 10.0, true)];
        let mut states = HashMap::new();
        states.insert(
            (1, 1),
            StateRow {
                phase: Phase::Firing,
                fired_at: Some(900),
                ..Default::default()
            },
        );
        let actions = evaluate(&ctx(
            1_000,
            &rules,
            &hosts,
            &states,
            &HashMap::new(),
            &HashSet::new(),
            &HashSet::new(),
            &[],
            &[],
        ));
        assert!(matches!(actions.as_slice(), [Action::Recover { .. }]));
    }

    #[test]
    fn node_down_and_up_detected() {
        let rules: [Rule; 0] = [];
        let mut h = host(1, "h1", 10.0, false);
        h.last_seen_ts = Some(1_000 - 120);
        let hosts = [h];
        let actions = evaluate(&ctx(
            1_000,
            &rules,
            &hosts,
            &HashMap::new(),
            &HashMap::new(),
            &HashSet::new(),
            &HashSet::new(),
            &[],
            &[],
        ));
        assert!(matches!(actions.as_slice(), [Action::Down { .. }]));

        let hosts = [host(1, "h1", 10.0, true)];
        let mut open = HashSet::new();
        open.insert(1);
        let actions = evaluate(&ctx(
            1_000,
            &rules,
            &hosts,
            &HashMap::new(),
            &HashMap::new(),
            &HashSet::new(),
            &open,
            &[],
            &[],
        ));
        assert!(matches!(actions.as_slice(), [Action::Up { .. }]));
    }

    #[test]
    fn maintenance_and_silence_suppress() {
        let rules = [rule(1, ">=", 0.0, 0, &["log"])];
        let hosts = [host(1, "h1", 50.0, true)];
        let silences = [WindowScope {
            scope: "host:h1".into(),
            starts_at: 0,
            ends_at: 2_000,
        }];
        let actions = evaluate(&ctx(
            1_000,
            &rules,
            &hosts,
            &HashMap::new(),
            &HashMap::new(),
            &HashSet::new(),
            &HashSet::new(),
            &silences,
            &[],
        ));
        assert!(matches!(&actions[0], Action::Fire { channels, .. } if channels.is_empty()));

        let maintenance = [WindowScope {
            scope: "group:g1".into(),
            starts_at: 0,
            ends_at: 2_000,
        }];
        let actions = evaluate(&ctx(
            1_000,
            &rules,
            &hosts,
            &HashMap::new(),
            &HashMap::new(),
            &HashSet::new(),
            &HashSet::new(),
            &[],
            &maintenance,
        ));
        assert!(actions.is_empty(), "maintenance must suppress all alerts");
    }

    #[test]
    fn scope_matching() {
        let h = host(1, "h1", 10.0, true);
        assert!(scope_matches("*", &h));
        assert!(scope_matches("name:h1", &h));
        assert!(!scope_matches("name:h2", &h));
        assert!(scope_matches("label:os=ubuntu", &h));
        assert!(!scope_matches("label:os=debian", &h));
        assert!(scope_matches("group:g1", &h));
        assert!(scope_matches("label:os=ubuntu,name:h1", &h));
    }

    #[test]
    fn probe_scope_and_value() {
        let p = ProbeView {
            id: "p1".into(),
            ok: Some(false),
            latency_ms: Some(120.0),
            cert_days_left: Some(7.5),
            ..Default::default()
        };
        assert_eq!(probe_value(&p, "probe_ok"), Some(0.0));
        assert_eq!(probe_value(&p, "probe_latency_ms"), Some(120.0));
        assert_eq!(probe_value(&p, "probe_cert_days"), Some(7.5));
        assert_eq!(probe_value(&p, "cpu"), None);
        assert!(probe_scope_matches("*", "p1"));
        assert!(probe_scope_matches("probe:p1", "p1"));
        assert!(!probe_scope_matches("probe:p2", "p1"));
        assert!(probe_scope_matches("probe:p2,probe:p1", "p1"));
    }

    #[test]
    fn flapping_suppresses_channels() {
        let rules = [rule(1, ">=", 0.0, 0, &["log"])];
        let hosts = [host(1, "h1", 50.0, true)];
        let mut tr = HashMap::new();
        tr.insert((1, 1), 10);
        let states = HashMap::new();
        let actions = evaluate(&ctx(
            1_000,
            &rules,
            &hosts,
            &states,
            &tr,
            &HashSet::new(),
            &HashSet::new(),
            &[],
            &[],
        ));
        assert!(matches!(&actions[0], Action::Fire { channels, .. } if channels.is_empty()));
    }
}
