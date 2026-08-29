//! glow-collector：采集 → 上报循环（设计 §10）。
//! 8 个覆盖 flag：--addr/--token/--interval/--iface/--exclude-iface/--online/--lite/--debug。

use anyhow::Result;
use clap::Parser;
use glow_collector::config::ClientConfig;
use glow_collector::platform::Collector;
use glow_collector::probe::{NetQualityProbe, OnlineProbe};
use glow_collector::transport::Transport;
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

    // 网络质量探测（cu/ct/cm；独立线程）
    let probes = [
        NetQualityProbe::new("cu", "cu.tz.cloudcpp.com:80"),
        NetQualityProbe::new("ct", "ct.tz.cloudcpp.com:80"),
        NetQualityProbe::new("cm", "cm.tz.cloudcpp.com:80"),
    ];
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

        if req.host_id.is_empty() {
            req.host_id = cfg.host_id.clone();
        }
        if req.key_id.is_empty() {
            req.key_id = cfg.key_id.clone();
        }

        match transport.send(req, &mut rng).await {
            Ok(true) => {
                if cfg.debug {
                    tracing::debug!("report ok (seq advanced)");
                }
            }
            Ok(false) => {
                tracing::warn!("report deferred (gap/429/network); keeping seq");
            }
            Err(e) => {
                tracing::error!("report terminal: {e}");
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
