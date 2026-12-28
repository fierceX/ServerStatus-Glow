//! QueryService 只读查询契约测试：
//! - 默认查询（host=None）必须返回空列表而不是参数绑定错误（历史 P0：/api/v1/alerts|incidents 恒 500）
//! - host 过滤生效
//! - limit=0 使用默认上限

use futures_util::StreamExt;
use glow_server_core::{
    AlertQuery, Granularity, HistoryQuery, IncidentQuery, QueryService, SqlQueryService, SqliteStore, UptimeQuery,
    UptimeRange,
};
use std::sync::Arc;
use std::time::Duration;

fn seed(store: &SqliteStore) {
    let conn = store.open_writer().unwrap();
    let now = 1_700_000_000_i64;
    conn.execute(
        "INSERT INTO hosts(id, name, alias, group_id, meta_json, created_at, updated_at)
         VALUES(1, 'h1', '', '', '{\"labels\":{\"os\":\"ubuntu\"}}', ?1, ?1)",
        [now],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO alert_rules(id, name, metric, op, threshold, duration_secs, severity, enabled, host_scope, notify_channels, updated_at)
         VALUES(1, 'cpu-high', 'cpu', '>=', 90, 300, 'critical', 1, '*', '{}', ?1)",
        [now],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO alert_state(rule_id, host_id, phase, condition_since, fired_at, last_transition_at, last_eval_ts, last_value)
         VALUES(1, 1, 'firing', ?1, ?1, ?1, ?1, 95.5)",
        [now],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO incidents(host_id, host_name, host_meta_json, kind, severity, started_at, rule_id, detail_json)
         VALUES(1, 'h1', '{\"alias\":\"\"}', 'Alert', 'critical', ?1, 1, '{}')",
        [now],
    )
    .unwrap();
}

#[tokio::test]
async fn alerts_default_query_returns_list_not_error() {
    let store = Arc::new(SqliteStore::open_ephemeral().unwrap());
    seed(&store);
    let svc = SqlQueryService::new(store, 60);

    // 默认（host=None, limit=0）：必须是 Ok 且有数据
    let all = svc
        .list_alerts(&AlertQuery::default())
        .await
        .expect("default alert query must not fail");
    assert_eq!(all.len(), 1);
    assert_eq!(all[0].rule_name, "cpu-high");
    assert_eq!(all[0].host_name, "h1");

    let filtered = svc
        .list_alerts(&AlertQuery {
            host: Some("h1".into()),
            limit: 10,
        })
        .await
        .expect("filtered alert query must not fail");
    assert_eq!(filtered.len(), 1);

    let none = svc
        .list_alerts(&AlertQuery {
            host: Some("missing".into()),
            limit: 10,
        })
        .await
        .unwrap();
    assert!(none.is_empty());
}

#[tokio::test]
async fn incidents_default_query_returns_list_not_error() {
    let store = Arc::new(SqliteStore::open_ephemeral().unwrap());
    seed(&store);
    let svc = SqlQueryService::new(store, 60);

    let all = svc
        .list_incidents(&IncidentQuery::default())
        .await
        .expect("default incident query must not fail");
    assert_eq!(all.len(), 1);
    assert_eq!(all[0].host_name, "h1");

    let filtered = svc
        .list_incidents(&IncidentQuery {
            host: Some("h1".into()),
            limit: 10,
            offset: 0,
        })
        .await
        .unwrap();
    assert_eq!(filtered.len(), 1);

    let none = svc
        .list_incidents(&IncidentQuery {
            host: Some("missing".into()),
            limit: 10,
            offset: 0,
        })
        .await
        .unwrap();
    assert!(none.is_empty());
}

/// CSV 导出超过单页 limit（500）时必须按游标继续翻页并最终终止，而不是重复第一页。
#[tokio::test]
async fn export_csv_paginates_beyond_limit() {
    let store = Arc::new(SqliteStore::open_ephemeral().unwrap());
    {
        let conn = store.open_writer().unwrap();
        let now = 1_700_000_000_i64;
        conn.execute(
            "INSERT INTO hosts(id, name, alias, group_id, meta_json, created_at, updated_at)
             VALUES(1, 'h1', '', '', '{}', ?1, ?1)",
            [now],
        )
        .unwrap();
        // 1200 行 raw 数据，超过默认 limit=500（3 页：500 + 500 + 200）
        let mut stmt = conn
            .prepare("INSERT INTO stats_raw(host_id, ts, seq, cpu) VALUES(1, ?1, ?2, ?3)")
            .unwrap();
        for i in 0..1200_i64 {
            stmt.execute(rusqlite::params![1000 + i, i + 1, 10.0 + (i % 50) as f64])
                .unwrap();
        }
    }
    let svc = SqlQueryService::new(store, 60);
    let q = HistoryQuery {
        host: Some("h1".into()),
        start: 0,
        end: 10_000,
        granularity: Some(Granularity::Raw),
        disks: false,
        cursor: None,
        limit: 500,
    };
    let csv = tokio::time::timeout(Duration::from_secs(5), async {
        let mut stream = svc.export_csv(q).await.unwrap();
        let mut out = String::new();
        while let Some(chunk) = stream.next().await {
            out.push_str(&String::from_utf8_lossy(&chunk.unwrap()));
        }
        out
    })
    .await
    .expect("export_csv must terminate (cursor must advance)");

    let lines: Vec<&str> = csv.lines().collect();
    assert_eq!(
        lines[0],
        "host,ts,cpu_avg,cpu_max,mem_avg,mem_max,net_in_delta,net_out_delta,net_rx_avg,net_tx_avg,online_ratio"
    );
    assert_eq!(lines.len(), 1201, "header + 1200 data rows");
    let mut ts_seen = std::collections::HashSet::new();
    for line in &lines[1..] {
        let ts: i64 = line.split(',').nth(1).unwrap().parse().unwrap();
        assert!(ts_seen.insert(ts), "duplicate row ts={ts} (pagination repeated a page)");
    }
    assert_eq!(ts_seen.len(), 1200);
    assert!(ts_seen.contains(&1000) && ts_seen.contains(&2199));
}

/// P2-5：多主机 history 必须按 (ts, host) 全局分页，不丢不重、可终止；快照 updated 为真实 updated_at。
#[tokio::test]
async fn history_multi_host_pagination_and_snapshot_updated() {
    let store = Arc::new(SqliteStore::open_ephemeral().unwrap());
    {
        let conn = store.open_writer().unwrap();
        conn.execute(
            "INSERT INTO hosts(id, name, alias, group_id, meta_json, created_at, updated_at)
             VALUES(1, 'h1', '', '', '{}', 100, 111)",
            [],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO hosts(id, name, alias, group_id, meta_json, created_at, updated_at)
             VALUES(2, 'h2', '', '', '{}', 100, 222)",
            [],
        )
        .unwrap();
        let mut stmt = conn
            .prepare("INSERT INTO stats_raw(host_id, ts, seq, cpu) VALUES(?1, ?2, ?3, ?4)")
            .unwrap();
        for i in 0..5_i64 {
            stmt.execute(rusqlite::params![1, 1000 + i, i + 1, 10.0 + i as f64])
                .unwrap();
            stmt.execute(rusqlite::params![2, 1000 + i, i + 1, 20.0 + i as f64])
                .unwrap();
        }
    }
    let svc = SqlQueryService::new(store.clone(), 60);
    let snaps = svc.current_snapshot().await.unwrap();
    let h1 = snaps.iter().find(|s| s.name == "h1").unwrap();
    let h2 = snaps.iter().find(|s| s.name == "h2").unwrap();
    assert_eq!(h1.updated, 111);
    assert_eq!(h2.updated, 222);

    let mut cursor: Option<i64> = None;
    let mut seen: std::collections::HashSet<(String, i64)> = std::collections::HashSet::new();
    let mut pages = 0;
    loop {
        let w = svc
            .history(HistoryQuery {
                host: None,
                start: 0,
                end: 2000,
                granularity: Some(Granularity::Raw),
                disks: false,
                cursor,
                limit: 3,
            })
            .await
            .unwrap();
        assert!(w.points.len() <= 3, "page respects limit: {}", w.points.len());
        for p in &w.points {
            assert!(
                seen.insert((p.host.clone(), p.ts)),
                "duplicate point {}@{}",
                p.host,
                p.ts
            );
        }
        pages += 1;
        cursor = w.next_cursor;
        if cursor.is_none() {
            break;
        }
        assert!(pages < 10, "pagination must terminate");
    }
    assert_eq!(seen.len(), 10, "all 10 points returned without loss");
    assert!(pages >= 4, "interleaved hosts require multiple pages, got {pages}");

    // 单主机边界：cursor 小于 start 时不得返回 start 之前的数据
    let w = svc
        .history(HistoryQuery {
            host: Some("h1".into()),
            start: 1003,
            end: 1004,
            granularity: Some(Granularity::Raw),
            disks: false,
            cursor: Some(0),
            limit: 100,
        })
        .await
        .unwrap();
    assert_eq!(w.points.len(), 2);
    assert!(w.points.iter().all(|p| p.ts >= 1003 && p.ts <= 1004));
}

/// P2-3：uptime 按 bucket 对齐、排除当前未完成 bucket；MTTR 仅统计已关闭 Incident。
#[tokio::test]
async fn uptime_window_alignment_and_mttr_closed_only() {
    let store = Arc::new(SqliteStore::open_ephemeral().unwrap());
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs() as i64;
    let end = now - now.rem_euclid(60);
    {
        let conn = store.open_writer().unwrap();
        conn.execute(
            "INSERT INTO hosts(id, name, alias, group_id, meta_json, created_at, updated_at)
             VALUES(1, 'h1', '', '', '{}', 0, 0)",
            [],
        )
        .unwrap();
        // 最后一个已关闭 bucket 在线；当前未完成 bucket（ts=end）写入在线也不得计入
        conn.execute(
            "INSERT INTO agg_stats(host_id, bucket_ts, granularity, online_ratio)
             VALUES(1, ?1, 60, 1.0), (1, ?2, 60, 1.0)",
            rusqlite::params![end - 60, end],
        )
        .unwrap();
        // 已关闭事故：120s；未关闭事故：不计入 MTTR，但计入 downtime
        conn.execute(
            "INSERT INTO incidents(host_id, host_name, kind, severity, started_at, ended_at)
             VALUES(1, 'h1', 'NodeDown', 'critical', ?1, ?2)",
            rusqlite::params![end - 1000, end - 880],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO incidents(host_id, host_name, kind, severity, started_at, ended_at)
             VALUES(1, 'h1', 'NodeDown', 'critical', ?1, NULL)",
            rusqlite::params![end - 60],
        )
        .unwrap();
    }
    let svc = SqlQueryService::new(store.clone(), 60);
    let r = svc
        .uptime(UptimeQuery {
            host: "h1".into(),
            range: UptimeRange::Day,
        })
        .await
        .unwrap();
    assert_eq!(
        r.total_buckets, 1440,
        "exclude current incomplete bucket from denominator"
    );
    assert_eq!(r.up_buckets, 1, "only closed bucket counted");
    assert!((r.ratio - 1.0 / 1440.0).abs() < 1e-9, "ratio={}", r.ratio);
    assert_eq!(r.incident_count, 2);
    assert_eq!(r.mttr_secs, Some(120.0), "MTTR only averages closed incidents");
    assert!(r.downtime_secs >= 180, "closed 120s + open >=60s: {}", r.downtime_secs);
}
