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
mod metrics;
mod notify;
mod probes;
mod tls;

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
    let metrics = Arc::new(metrics::Metrics::new());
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
    let agg_metrics = metrics.clone();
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
            let now = glow_server_core::time::now_seconds();
            agg_health.mark_agg(now);
            agg_metrics.mark_agg(now);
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
                        // 成功执行即更新清理心跳（即使本轮 0 行待清理）
                        cleanup_health.mark_cleanup(glow_server_core::time::now_seconds());
                        if n == 0 {
                            break;
                        }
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

    // SQLite 备份（设计 §3.8）：每 24h VACUUM INTO，保留 backup_keep 份
    if cfg.file.backup_enabled {
        let backup_queue = queue.clone();
        let db_path = cfg.file.db_path.clone();
        let keep = cfg.file.backup_keep as usize;
        tokio::spawn(async move {
            let mut day = tokio::time::interval(std::time::Duration::from_secs(86_400));
            loop {
                day.tick().await;
                let ts = glow_server_core::time::now_seconds();
                let target = format!("{db_path}.bak-{ts}");
                let t = target.clone();
                let res = backup_queue
                    .submit_low_ack(move |conn| {
                        conn.execute("VACUUM INTO ?1", [t])?;
                        Ok(Ack::Ok)
                    })
                    .await;
                match res {
                    Ok(_) => {
                        tracing::info!(path = %target, "sqlite backup written");
                        prune_backups(&db_path, keep);
                    }
                    Err(e) => tracing::warn!(error = %e, "sqlite backup failed"),
                }
            }
        });
    }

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
        let engine_metrics = metrics.clone();
        tokio::spawn(async move {
            let mut tick = tokio::time::interval(std::time::Duration::from_secs(tick_secs));
            loop {
                tick.tick().await;
                match engine.tick().await {
                    Ok(r) => {
                        if r.actions > 0 {
                            engine_metrics
                                .alert_actions
                                .fetch_add(r.actions as u64, Ordering::Relaxed);
                            tracing::debug!(actions = r.actions, hosts = r.hosts, "alert tick");
                        }
                    }
                    Err(e) => tracing::warn!(error = %e, "alert tick failed"),
                }
            }
        });

        // 通知渠道按配置构建（webhook/log）；未配置时 outbox 行为不变（未配置渠道会重试至 failed）。
        let registry = match notify::build_registry(&alerts_cfg.channels) {
            Ok(r) => r,
            Err(e) => {
                tracing::error!(error = %e, "failed to build notification channels");
                std::process::exit(2);
            }
        };
        let outbox = OutboxWorker::new(
            store.clone(),
            queue.clone(),
            Arc::new(registry),
            Arc::new(glow_server_core::time::now_seconds),
            alerts_cfg.outbox_max_attempts,
        );
        let batch = alerts_cfg.outbox_batch;
        let outbox_metrics = metrics.clone();
        tokio::spawn(async move {
            let mut tick = tokio::time::interval(std::time::Duration::from_secs(5));
            loop {
                tick.tick().await;
                match outbox.tick(batch).await {
                    Ok(r) if r.delivered + r.failed + r.retried > 0 => {
                        outbox_metrics
                            .outbox_ok
                            .fetch_add(r.delivered as u64, Ordering::Relaxed);
                        outbox_metrics
                            .outbox_failed
                            .fetch_add(r.failed as u64, Ordering::Relaxed);
                        outbox_metrics
                            .outbox_retried
                            .fetch_add(r.retried as u64, Ordering::Relaxed);
                        tracing::debug!(
                            delivered = r.delivered,
                            retried = r.retried,
                            failed = r.failed,
                            "outbox tick"
                        );
                    }
                    Ok(_) => {}
                    Err(e) => tracing::warn!(error = %e, "outbox tick failed"),
                }
            }
        });
    }

    // M4：外部探测 runner（每 5s 检查到期探测）
    let probe_runner = probes::ProbeRunner::new(store.clone(), queue.clone());
    let probe_metrics = metrics.clone();
    tokio::spawn(async move {
        let mut tick = tokio::time::interval(std::time::Duration::from_secs(5));
        loop {
            tick.tick().await;
            match probe_runner.tick().await {
                Ok(n) if n > 0 => {
                    probe_metrics.probes_run.fetch_add(n as u64, Ordering::Relaxed);
                    tracing::debug!(probes = n, "probe tick");
                }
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
        metrics: metrics.clone(),
        db_path: Some(std::path::PathBuf::from(&cfg.file.db_path)),
        register_rate: api::RateLimiter::new(5, 60),
        auth_rate: api::RateLimiter::new(5, 300),
        trusted_proxies: cfg.file.trusted_proxies.clone(),
        configured_channels: cfg
            .file
            .alerts
            .channels
            .iter()
            .map(|(name, ch)| (name.clone(), ch.kind.clone()))
            .collect(),
    });

    let app = api::router(state).layer(tower_http::trace::TraceLayer::new_for_http());

    let addr_str = cfg.file.http_addr.clone();
    let listener = tokio::net::TcpListener::bind(&addr_str).await?;
    if cfg.file.http_tls == "off" {
        tracing::info!(addr = %addr_str, tls = "off", "glow-server listening");
        axum::serve(
            listener,
            app.into_make_service_with_connect_info::<std::net::SocketAddr>(),
        )
        .with_graceful_shutdown(shutdown_signal())
        .await?;
    } else {
        let client_ca = if cfg.file.http_tls == "mtls" {
            Some(cfg.file.tls_client_ca.clone())
        } else {
            None
        };
        tracing::info!(addr = %addr_str, tls = %cfg.file.http_tls, "glow-server listening");
        tls::serve_tls(
            listener,
            app,
            tls::TlsFiles {
                cert: cfg.file.tls_cert.clone(),
                key: cfg.file.tls_key.clone(),
                client_ca,
            },
            shutdown_signal(),
        )
        .await?;
    }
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

/// 只保留最近 `keep` 份 `<db>.bak-<ts>` 备份。
fn prune_backups(db_path: &str, keep: usize) {
    let Some(dir) = std::path::Path::new(db_path).parent() else {
        return;
    };
    let prefix = format!(
        "{}.",
        std::path::Path::new(db_path)
            .file_name()
            .and_then(|n| n.to_str())
            .unwrap_or("stats.db")
    );
    let mut backups: Vec<(i64, std::path::PathBuf)> = std::fs::read_dir(dir)
        .map(|rd| {
            rd.flatten()
                .filter_map(|e| {
                    let name = e.file_name().to_string_lossy().to_string();
                    let ts = name.strip_prefix(&prefix)?.strip_prefix("bak-")?.parse::<i64>().ok()?;
                    Some((ts, e.path()))
                })
                .collect()
        })
        .unwrap_or_default();
    backups.sort_by_key(|(ts, _)| *ts);
    while backups.len() > keep {
        if let Some((_, path)) = backups.first().cloned() {
            let _ = std::fs::remove_file(path);
            backups.remove(0);
        } else {
            break;
        }
    }
}
