//! QueryService 只读查询契约测试：
//! - 默认查询（host=None）必须返回空列表而不是参数绑定错误（历史 P0：/api/v1/alerts|incidents 恒 500）
//! - host 过滤生效
//! - limit=0 使用默认上限

use glow_server_core::{AlertQuery, IncidentQuery, QueryService, SqlQueryService, SqliteStore};
use std::sync::Arc;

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
