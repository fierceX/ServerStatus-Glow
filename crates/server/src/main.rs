//! glow-server：axum 装配（设计 §7.4）。
//! `--config-test` 只输出配置校验报告；`--dev-insecure` 允许空 admin_pass/jwt_secret。

use clap::Parser;
use glow_server_core::domain::Granularity;
use glow_server_core::storage::aggregator::{Aggregator, NowFn};
use glow_server_core::*;
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

mod api;
mod dto;
mod probes;

#[derive(Parser, Debug)]
#[command(author, version, about = "ServerStatus-Glow server")]
struct Cli {
    /// 配置文件路径（config.toml）
    #[arg(short, long, default_value = "config.toml")]
    config: PathBuf,
    /// 只校验配置并输出报告后退出
    #[arg(long)]
    config_test: bool,
    /// 输出 OpenAPI JSON 后退出（CI 生成前端类型契约）
    #[arg(long)]
    openapi: bool,
    /// 开发模式：允许空 admin_pass/jwt_secret
    #[arg(long)]
    dev_insecure: bool,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()))
        .init();

    let cli = Cli::parse();
    if cli.openapi {
        println!("{}", api::openapi_json());
        return Ok(());
    }
    let cfg = match TypedConfig::load(&cli.config, cli.dev_insecure) {
        Ok(c) => c,
        Err(e) => {
            tracing::error!("config error: {e}");
            std::process::exit(2);
        }
    };

    if cli.config_test {
        print!("{}", cfg.report());
        return Ok(());
    }

    let store = Arc::new(SqliteStore::open_with_pool(
        std::path::Path::new(&cfg.file.db_path),
        cfg.file.read_pool_size,
    )?);
    let health = Arc::new(Health::new());
    // TOML 启动种子：主机元数据落库（以 DB 为准）
    seed_hosts(&store, &cfg).await?;

    let writer = store.open_writer()?;
    let (queue, writer_task) = WriteQueue::spawn(writer, cfg.file.queue_high_cap, cfg.file.queue_low_cap);
    tokio::spawn(async move {
        let _ = writer_task.await;
        tracing::warn!("db writer task exited");
    });

    let ingest = IngestService::new(store.clone(), queue.clone(), cfg.file.master_key.as_bytes());
    let registry = Registry::new(queue.clone(), cfg.file.master_key.as_bytes());
    // TOML 种子注册码落库（已消费的保持 used_at，重启不复活）
    registry.seed_codes(&cfg.file.registration_codes).await?;
    let query = SqlQueryService::new(store.clone(), cfg.file.offline_secs as i64);

    // 聚合任务：独立 tokio 任务按粒度错峰 + 批内 oneshot already in Aggregator
    let agg_store = store.clone();
    let agg_queue = queue.clone();
    let agg_health = health.clone();
    let tick_secs = cfg.file.aggregation.tick_secs.max(5);
    let agg_cfg = cfg.file.aggregation.clone();
    tokio::spawn(async move {
        if !agg_cfg.enabled {
            tracing::info!("aggregation disabled");
            return;
        }
        let now: NowFn = Arc::new(glow_server_core::time::now_seconds);
        let agg = Aggregator::new(
            (*agg_store).clone(),
            agg_queue,
            now,
            agg_cfg.batch_buckets,
            agg_cfg.max_lookback_secs,
        );
        let mut tick = tokio::time::interval(std::time::Duration::from_secs(tick_secs));
        loop {
            tick.tick().await;
            for gran in [
                Granularity::Minute,
                Granularity::FiveMin,
                Granularity::HalfHour,
                Granularity::Hour,
                Granularity::Day,
            ] {
                match agg.run(gran).await {
                    Ok(n) if n > 0 => tracing::debug!(gran = gran.as_secs(), buckets = n, "agg advanced"),
                    Ok(_) => {}
                    Err(e) => tracing::warn!(gran = gran.as_secs(), error = %e, "agg run failed"),
                }
            }
            agg_health.mark_agg(glow_server_core::time::now_seconds());
        }
    });

    // 清理任务：raw/agg 保留期（每批 ≤1000 行/表，按批循环 → 短事务，不阻塞 ingest）
    let cleanup_queue = queue.clone();
    let cleanup_health = health.clone();
    let raw_days = cfg.file.retention_raw_days;
    let agg_days = cfg.file.retention_agg_days;
    tokio::spawn(async move {
        const MAX_BATCHES_PER_ROUND: usize = 20;
        let mut hour = tokio::time::interval(std::time::Duration::from_secs(3600));
        loop {
            hour.tick().await;
            let now = glow_server_core::time::now_seconds();
            let raw_cutoff = now - (raw_days as i64) * 86400;
            let agg_cutoff = now - (agg_days as i64) * 86400;
            for _ in 0..MAX_BATCHES_PER_ROUND {
                let deleted = Arc::new(AtomicUsize::new(0));
                let sink = deleted.clone();
                let res = cleanup_queue
                    .submit_low_ack(move |conn| {
                        let report = cleanup_batch(conn, raw_cutoff, agg_cutoff, BATCH_ROWS)?;
                        sink.store(report.total(), Ordering::SeqCst);
                        Ok(Ack::Ok)
                    })
                    .await;
                match res {
                    Ok(_) => {
                        let n = deleted.load(Ordering::SeqCst);
                        if n == 0 {
                            break;
                        }
                        cleanup_health.mark_cleanup(glow_server_core::time::now_seconds());
                        tracing::debug!(rows = n, "cleanup batch deleted");
                    }
                    Err(e) => {
                        tracing::warn!(error = %e, "cleanup batch failed (will retry next hour)");
                        break;
                    }
                }
            }
        }
    });

    // M3：告警引擎 + outbox（通知渠道本期未启用：registry 为空）
    if cfg.file.alerts.enabled {
        let alerts_cfg = cfg.file.alerts.clone();
        let engine = AlertEngine::new(
            store.clone(),
            queue.clone(),
            EngineConfig {
                offline_secs: cfg.file.offline_secs as i64,
                cooldown_secs: alerts_cfg.cooldown_secs,
                flapping_window_secs: alerts_cfg.flapping_window_secs,
                flapping_threshold: alerts_cfg.flapping_threshold,
            },
            Arc::new(glow_server_core::time::now_seconds),
        );
        let tick_secs = alerts_cfg.tick_secs.max(1);
        tokio::spawn(async move {
            let mut tick = tokio::time::interval(std::time::Duration::from_secs(tick_secs));
            loop {
                tick.tick().await;
                match engine.tick().await {
                    Ok(r) if r.actions > 0 => {
                        tracing::debug!(actions = r.actions, hosts = r.hosts, "alert tick")
                    }
                    Ok(_) => {}
                    Err(e) => tracing::warn!(error = %e, "alert tick failed"),
                }
            }
        });

        let outbox = OutboxWorker::new(
            store.clone(),
            queue.clone(),
            Arc::new(ChannelRegistry::new()),
            Arc::new(glow_server_core::time::now_seconds),
            alerts_cfg.outbox_max_attempts,
        );
        let batch = alerts_cfg.outbox_batch;
        tokio::spawn(async move {
            let mut tick = tokio::time::interval(std::time::Duration::from_secs(5));
            loop {
                tick.tick().await;
                match outbox.tick(batch).await {
                    Ok(r) if r.delivered + r.failed + r.retried > 0 => tracing::debug!(
                        delivered = r.delivered,
                        retried = r.retried,
                        failed = r.failed,
                        "outbox tick"
                    ),
                    Ok(_) => {}
                    Err(e) => tracing::warn!(error = %e, "outbox tick failed"),
                }
            }
        });
    }

    // M4：外部探测 runner（每 5s 检查到期探测）
    let probe_runner = probes::ProbeRunner::new(store.clone(), queue.clone());
    tokio::spawn(async move {
        let mut tick = tokio::time::interval(std::time::Duration::from_secs(5));
        loop {
            tick.tick().await;
            match probe_runner.tick().await {
                Ok(n) if n > 0 => tracing::debug!(probes = n, "probe tick"),
                Ok(_) => {}
                Err(e) => tracing::warn!(error = %e, "probe tick failed"),
            }
        }
    });

    let state: api::AppState = Arc::new(api::AppInner {
        ingest,
        registry,
        query,
        store: store.clone(),
        queue: queue.clone(),
        health: health.clone(),
        jwt_secret: cfg.file.jwt_secret.as_bytes().to_vec(),
        admin_user: cfg.file.admin_user.clone(),
        admin_pass: cfg.file.admin_pass.clone(),
        internal_token: cfg.file.internal_token.clone(),
        static_spa: cfg.file.static_spa,
        register_rate: api::RateLimiter::new(5, 60),
    });

    let app = api::router(state).layer(tower_http::trace::TraceLayer::new_for_http());

    let addr_str = cfg.file.http_addr.clone();
    let listener = tokio::net::TcpListener::bind(&addr_str).await?;
    tracing::info!(addr = %addr_str, "glow-server listening");
    axum::serve(
        listener,
        app.into_make_service_with_connect_info::<std::net::SocketAddr>(),
    )
    .with_graceful_shutdown(shutdown_signal())
    .await?;
    Ok(())
}

async fn seed_hosts(store: &SqliteStore, cfg: &TypedConfig) -> Result<()> {
    if cfg.file.seed_hosts.is_empty() {
        return Ok(());
    }
    let queue = {
        let writer = store.open_writer()?;
        let (q, handle) = WriteQueue::spawn(writer, 8, 8);
        std::mem::drop(handle);
        q
    };
    let hosts = cfg.file.seed_hosts.clone();
    let now = glow_server_core::time::now_seconds();
    queue
        .submit_high_ack(move |conn| {
            let tx = conn.transaction()?;
            for h in &hosts {
                tx.execute(
                    "INSERT INTO hosts(name, alias, group_id, meta_json, created_at, updated_at)
                     VALUES(?1, ?2, ?3, ?4, ?5, ?5)
                     ON CONFLICT(name) DO NOTHING",
                    rusqlite::params![h.name, h.alias, h.group_id, h.meta_json.to_string(), now],
                )?;
            }
            tx.commit()?;
            Ok(Ack::Ok)
        })
        .await?;
    Ok(())
}

async fn shutdown_signal() {
    let ctrl_c = async {
        tokio::signal::ctrl_c().await.expect("ctrl_c handler");
    };
    #[cfg(unix)]
    let terminate = async {
        tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
            .expect("sigterm handler")
            .recv()
            .await;
    };
    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        _ = ctrl_c => {},
        _ = terminate => {},
    }
    tracing::info!("shutdown signal received");
}
