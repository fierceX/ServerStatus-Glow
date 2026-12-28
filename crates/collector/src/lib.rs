//! 采集（设计 §10）：Collector trait + 平台实现（sysinfo 跨平台 + /proc|netstat TUPD），
//! 网络质量探测（cu/ct/cm，可选）、可注册的插件采集器（PluginCollector）、
//! 传输（HTTP application/x-protobuf + HMAC、严格单在途、退避+jitter）。

pub mod config;
pub mod platform;
#[cfg(target_os = "freebsd")]
mod platform_freebsd;
pub mod probe;
pub mod transport;
pub mod vnstat;

pub use config::ClientConfig;
pub use platform::{Collector, SysSample};
pub use probe::{net_quality_probes, NetQualityProbe, OnlineProbe};
pub use transport::Transport;
pub use vnstat::{VnstatMonth, VnstatSampler};

/// 插件采集器注册表（设计 §10）：配置声明自定义键值指标；值以 f64 上报。
#[derive(Default, Clone)]
pub struct PluginCollector {
    pub declared: Vec<DeclaredCollector>,
}

#[derive(Clone)]
pub struct DeclaredCollector {
    pub key: String,
    pub get_value: std::sync::Arc<dyn Fn() -> f64 + Send + Sync>,
}
impl PluginCollector {
    pub fn new() -> PluginCollector {
        PluginCollector::default()
    }

    /// 注册一个自定义采集器（如 shell 输出键值 → 由上层解析后调用）。
    pub fn declare(&mut self, key: impl Into<String>, get_value: impl Fn() -> f64 + Send + Sync + 'static) {
        self.declared.push(DeclaredCollector {
            key: key.into(),
            get_value: std::sync::Arc::new(get_value),
        });
    }

    /// 采集全部自定义指标。
    pub fn sample(&self) -> Vec<glow_protocol::pb::CustomMetric> {
        self.declared
            .iter()
            .map(|d| glow_protocol::pb::CustomMetric {
                key: d.key.clone(),
                value: (d.get_value)(),
            })
            .collect()
    }
}
