//! glow-server：axum 装配（设计 §7.4）。
//! `--config-test` 只输出配置校验报告；`--dev-insecure` 允许空 admin_pass/jwt_secret。

use clap::Parser;
use glow_server_core::domain::Granularity;
use glow_server_core::storage::aggregator::{Aggregator, NowFn};
use glow_server_core::*;
use std::path::PathBuf;
use std::sync::Arc;

mod api;

#[derive(Parser, Debug)]
#[command(author, version, about = "ServerStatus-Glow server")]
struct Cli {
    /// 配置文件路径（config.toml）
    #[arg(short, long, default_value = "config.toml")]
    config: PathBuf,
    /// 只校验配置并输出报告后退出
    #[arg(long)]
    config_test: bool,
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

    let store = Arc::new(SqliteStore::open(std::path::Path::new(&cfg.file.db_path))?);
    // TOML 启动种子：主机元数据落库（以 DB 为准）
    seed_hosts(&store, &cfg).await?;

    let writer = store.open_writer()?;
    let (queue, writer_task) = WriteQueue::spawn(writer, cfg.file.queue_high_cap, cfg.file.queue_low_cap);
    tokio::spawn(async move {
        let _ = writer_task.await;
        tracing::warn!("db writer task exited");
    });

    let ingest = IngestService::new(store.clone(), queue.clone(), cfg.file.master_key.as_bytes());
    let registry = Registry::new(
        queue.clone(),
        cfg.file.registration_codes.clone(),
        cfg.file.master_key.as_bytes(),
    );
    let query = SqlQueryService::new(store.clone(), cfg.file.offline_secs as i64);

    // 聚合任务：独立 tokio 任务按粒度错峰 + 批内 oneshot already in Aggregator
    let agg_store = store.clone();
    let agg_queue = queue.clone();
    let tick_secs = cfg.file.aggregation.tick_secs.max(5);
    let agg_cfg = cfg.file.aggregation.clone();
    tokio::spawn(async move {
        if !agg_cfg.enabled {
            tracing::info!("aggregation disabled");
            return;
        }
        let now: NowFn = Arc::new(glow_server_core::time::now_seconds);
        let agg = Aggregator::new((*agg_store).clone(), agg_queue, now, agg_cfg.batch_buckets);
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
        }
    });

    // 清理任务：raw 保留期 / agg 保留期（分批删除，低优先级）
    let cleanup_queue = queue.clone();
    let cleanup_store = store.clone();
    let raw_days = cfg.file.retention_raw_days;
    let agg_days = cfg.file.retention_agg_days;
    tokio::spawn(async move {
        let mut hour = tokio::time::interval(std::time::Duration::from_secs(3600));
        loop {
            hour.tick().await;
            let cutoff = glow_server_core::time::now_seconds() - (raw_days as i64) * 86400;
            let cutoff_agg = glow_server_core::time::now_seconds() - (agg_days as i64) * 86400;
            let _ = cleanup_queue.submit_low(move |conn| {
                conn.execute(
                    "DELETE FROM stats_raw WHERE ts < ?1 AND host_id IN \
                         (SELECT host_id FROM stats_raw GROUP BY host_id LIMIT 100)",
                    [cutoff],
                )?;
                let _ = conn.execute("DELETE FROM disk_snapshots WHERE ts < ?1", [cutoff])?;
                let _ = conn.execute("DELETE FROM net_quality WHERE ts < ?1", [cutoff])?;
                let _ = conn.execute("DELETE FROM custom_metrics_raw WHERE ts < ?1", [cutoff])?;
                let _ = conn.execute("DELETE FROM agg_stats WHERE bucket_ts < ?1", [cutoff_agg])?;
                Ok(Ack::Ok)
            });
            let _ = cleanup_store;
        }
    });

    let state: api::AppState = Arc::new(api::AppInner {
        ingest,
        registry,
        query,
        store: store.clone(),
        jwt_secret: cfg.file.jwt_secret.as_bytes().to_vec(),
        admin_user: cfg.file.admin_user.clone(),
        admin_pass: cfg.file.admin_pass.clone(),
        internal_token: cfg.file.internal_token.clone(),
    });

    let app = api::router(state).layer(tower_http::trace::TraceLayer::new_for_http());

    let addr_str = cfg.file.http_addr.clone();
    let listener = tokio::net::TcpListener::bind(&addr_str).await?;
    tracing::info!(addr = %addr_str, "glow-server listening");
    axum::serve(listener, app)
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
                     ON CONFLICT(name) DO UPDATE SET
                        alias=excluded.alias, group_id=excluded.group_id,
                        meta_json=excluded.meta_json, updated_at=excluded.updated_at",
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
