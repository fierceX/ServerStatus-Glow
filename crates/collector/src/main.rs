//! glow-collector：采集 → 上报循环（设计 §10）。
//! 8 个覆盖 flag：--addr/--token/--interval/--iface/--exclude-iface/--online/--lite/--debug。

use anyhow::Result;
use clap::Parser;
use glow_collector::config::ClientConfig;
use glow_collector::platform::Collector;
use glow_collector::probe::OnlineProbe;
use glow_collector::transport::{SendOutcome, Transport};
use glow_collector::PluginCollector;
use std::path::PathBuf;
use std::time::Duration;

#[derive(Parser, Debug)]
#[command(author, version, about = "ServerStatus-Glow collector")]
struct Cli {
    #[arg(short, long, default_value = "client.toml")]
    config: PathBuf,
    #[arg(long)]
    addr: Option<String>,
    #[arg(long, help = "host_id:key_id:secret")]
    token: Option<String>,
    #[arg(long)]
    interval: Option<u64>,
    #[arg(long, value_delimiter = ',')]
    iface: Option<Vec<String>>,
    #[arg(long, value_delimiter = ',')]
    exclude_iface: Option<Vec<String>>,
    #[arg(long)]
    online: Option<u8>,
    #[arg(long)]
    lite: bool,
    #[arg(long)]
    debug: bool,
    #[arg(long)]
    register_code: Option<String>,
    /// 启用 vnStat 月流量上报（见 README：Linux/FreeBSD/macOS 安装与权限）
    #[arg(long)]
    vnstat: bool,
    /// 只统计指定接口（默认汇总 vnStat 中同月所有接口）
    #[arg(long)]
    vnstat_iface: Option<String>,
    /// vnStat 可执行文件路径（默认自动探测）
    #[arg(long)]
    vnstat_cmd: Option<String>,
    /// 启用网络质量探测（cu/ct/cm 三个目标 TCP 握手；默认关闭，不产生外连）
    #[arg(long)]
    net_quality: bool,
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| {
                if std::env::args().any(|a| a == "--debug") {
                    "debug".into()
                } else {
                    "info".into()
                }
            }),
        )
        .init();

    let cli = Cli::parse();
    let mut cfg = ClientConfig::load(&cli.config)?;
    cfg.apply_overrides(
        cli.addr.as_deref(),
        cli.token.as_deref(),
        cli.interval,
        cli.iface.as_deref(),
        cli.exclude_iface.as_deref(),
        cli.online,
        cli.lite,
        cli.debug,
        cli.register_code.as_deref(),
        cli.vnstat,
        cli.vnstat_iface.as_deref(),
        cli.vnstat_cmd.as_deref(),
        cli.net_quality,
        &cli.config,
    )?;

    // 注册引导：--register-code（一次性）→ 写回 client.toml
    if let Some(code) = cli.register_code.or(cfg.register_code.clone()) {
        let register_addr = cfg
            .register_addr
            .clone()
            .unwrap_or_else(|| cfg.addr.replace("/report", "/api/v1/register"));
        tracing::info!("registering with one-time code via {register_addr}");
        let client = reqwest::Client::new();
        let (host_id, key_id, secret) = Transport::register(&client, &register_addr, &code, None).await?;
        tracing::info!("registered: {host_id} / {key_id}");
        cfg.host_id = host_id;
        cfg.key_id = key_id;
        cfg.secret = secret;
        // 注册码已消费：不再持久化，避免下次启动重复注册（401）
        cfg.register_code = None;
        cfg.save(&cli.config)?;
    }

    let mut transport = Transport::new(
        &cfg.addr,
        &cfg.host_id,
        &cfg.key_id,
        &cfg.secret,
        &cfg.state_path(&cfg.host_id, &cli.config),
        cfg.debug,
    )?;

    // 平台采集器
    let mut collector = Collector::new(cfg.iface.clone(), cfg.exclude_iface.clone());

    // vnStat 月流量（可选；后台线程缓存，避免每 tick fork）
    let vnstat = if cfg.vnstat {
        tracing::info!(
            cmd = %cfg.vnstat_cmd,
            iface = %cfg.vnstat_iface,
            cache_secs = cfg.vnstat_cache_secs,
            "vnstat month-traffic mode enabled"
        );
        Some(glow_collector::vnstat::VnstatSampler::start(
            cfg.vnstat_cmd.clone(),
            cfg.vnstat_iface.clone(),
            cfg.vnstat_cache_secs,
        ))
    } else {
        None
    };

    // 网络质量探测（可选；默认关闭，不创建线程、不向 cu/ct/cm 发探测）
    let probes = glow_collector::probe::net_quality_probes(cfg.net_quality);
    if cfg.net_quality {
        tracing::info!(targets = probes.len(), "network quality probes enabled (cu/ct/cm)");
    }
    for p in &probes {
        p.start();
    }

    // 在线探测（启动一次 + 每5分钟刷新）
    let online_probe = OnlineProbe::new(cfg.online);
    let (mut o4, mut o6) = online_probe.check();

    // 插件采集器（默认空；用户可在配置中声明 —— M2 提供注册机制）
    let plugins = PluginCollector::new();

    let mut tick_count: u64 = 0;
    let mut rng: u64 = 0x1234_5678_9ABC_DEF0;
    let target = Duration::from_secs(cfg.interval);
    loop {
        let started = std::time::Instant::now();
        tick_count += 1;
        let with_sys = !cfg.lite || tick_count % 60 == 1;

        let mut req = collector.collect(with_sys);
        req.online4 = o4;
        req.online6 = o6;
        req.net_quality = probes
            .iter()
            .map(|p| glow_protocol::pb::NetQuality {
                carrier: p.carrier.to_string(),
                latency_ms: p.quality().latency_ms as f64,
                loss_rate: p.quality().loss_rate as f64,
            })
            .collect();
        req.custom = plugins.sample();
        if let Some(v) = vnstat.as_ref().and_then(|s| s.sample()) {
            req.vnstat_month_in = v.rx_bytes;
            req.vnstat_month_out = v.tx_bytes;
            req.vnstat_month = v.month;
            req.vnstat_iface = v.iface;
            req.vnstat_collected_at = v.collected_at as u64;
        }

        if req.host_id.is_empty() {
            req.host_id = cfg.host_id.clone();
        }
        if req.key_id.is_empty() {
            req.key_id = cfg.key_id.clone();
        }

        match transport.send(req, &mut rng).await {
            Ok(SendOutcome::Sent) => {
                if cfg.debug {
                    tracing::debug!("report ok (seq advanced)");
                }
            }
            Ok(SendOutcome::Deferred) => {
                tracing::warn!("report deferred (gap/429/network); keeping seq");
                // 非阻塞抖动退避（避免 async 中阻塞/紧循环）
                rng = rng.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
                let jitter_ms = 500 + (rng % 1500);
                tokio::time::sleep(Duration::from_millis(jitter_ms)).await;
            }
            Ok(SendOutcome::Unauthorized) => {
                tracing::error!("credential rejected (401): stopping retries");
                anyhow::bail!(
                    "credential rejected (401): re-register with --register-code and update host_id/key_id/secret in client.toml"
                );
            }
            Err(e) => {
                tracing::error!("report failed: {e}");
            }
        }

        if tick_count.is_multiple_of(300) {
            let (v4, v6) = online_probe.check();
            o4 = v4;
            o6 = v6;
        }
        // 目标周期补偿：采集/上报耗时不叠加在 interval 上（保证稳定节拍）
        let elapsed = started.elapsed();
        if elapsed < target {
            tokio::time::sleep(target - elapsed).await;
        }
    }
}
