//! M3 告警引擎集成测试（虚拟时钟）：
//! 规则触发 → firing + incident + 状态/转换落库；重启恢复 pending；维护窗口抑制；NodeDown/NodeUp。

use glow_server_core::alert::engine::{AlertEngine, EngineConfig};
use glow_server_core::alert::store::{self, RuleInput};
use glow_server_core::alert::Phase;
use glow_server_core::storage::{SqliteStore, WriteQueue};
use glow_server_core::{AlertQuery, QueryService, SqlQueryService};
use std::sync::{Arc, Mutex};

fn store_and_queue() -> (Arc<SqliteStore>, WriteQueue, tokio::task::JoinHandle<()>) {
    let store = Arc::new(SqliteStore::open_ephemeral().unwrap());
    let writer = store.open_writer().unwrap();
    let (q, h) = WriteQueue::spawn(writer, 64, 64);
    (store, q, h)
}

fn seed_host(store: &SqliteStore, now: i64, cpu: f64) {
    let conn = store.open_writer().unwrap();
    conn.execute(
        "INSERT INTO hosts(id,name,alias,group_id,meta_json,created_at,updated_at)
         VALUES(1,'h1','','','{\"labels\":{\"os\":\"ubuntu\"}}',?1,?1)",
        [now],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO stats_raw(host_id, ts, seq, cpu, memory_total, memory_used, online4)
         VALUES(1, ?1, 1, ?2, 100, 50, 1)",
        rusqlite::params![now, cpu],
    )
    .unwrap();
}

fn rule_input() -> RuleInput {
    RuleInput {
        name: "cpu-high".into(),
        metric: "cpu".into(),
        op: ">=".into(),
        threshold: 90.0,
        duration_secs: 0,
        severity: "critical".into(),
        enabled: true,
        host_scope: "*".into(),
        channels: vec![],
    }
}

fn engine(store: Arc<SqliteStore>, q: WriteQueue, now: i64) -> AlertEngine {
    AlertEngine::new(
        store,
        q,
        EngineConfig {
            offline_secs: 60,
            cooldown_secs: 300,
            flapping_window_secs: 3600,
            flapping_threshold: 6,
        },
        Arc::new(move || now),
    )
}

#[tokio::test]
async fn rule_fires_and_creates_incident() {
    let (store, q, h) = store_and_queue();
    let now = 1_700_000_000;
    seed_host(&store, now, 95.0);
    {
        let mut conn = store.open_writer().unwrap();
        store::insert_rule(&mut conn, &rule_input(), now).unwrap();
    }
    let eng = engine(store.clone(), q.clone(), now);
    let report = eng.tick().await.unwrap();
    assert!(report.actions >= 1, "{report:?}");

    let conn = store.read().unwrap();
    let (phase, value): (String, f64) = conn
        .query_row(
            "SELECT phase, last_value FROM alert_state WHERE rule_id=1 AND host_id=1",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap();
    assert_eq!(phase, "firing");
    assert!((value - 95.0).abs() < 1e-6);
    let incidents: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM incidents WHERE kind='Alert' AND ended_at IS NULL",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(incidents, 1);
    let transitions: i64 = conn
        .query_row("SELECT COUNT(*) FROM alert_transitions WHERE event='fired'", [], |r| {
            r.get(0)
        })
        .unwrap();
    assert_eq!(transitions, 1);
    drop(conn);
    h.abort();
}

#[tokio::test]
async fn recover_closes_incident_and_sets_cooldown() {
    let (store, q, h) = store_and_queue();
    let now = 1_700_000_000;
    seed_host(&store, now, 10.0);
    {
        let mut conn = store.open_writer().unwrap();
        store::insert_rule(&mut conn, &rule_input(), now).unwrap();
        conn.execute(
            "INSERT INTO alert_state(rule_id, host_id, phase, fired_at, last_transition_at, last_eval_ts)
             VALUES(1,1,'firing',?1,?1,?1)",
            [now - 10],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO incidents(host_id, host_name, host_meta_json, kind, severity, started_at, rule_id, detail_json)
             VALUES(1,'h1','{}','Alert','critical',?1,1,'{}')",
            [now - 10],
        )
        .unwrap();
    }
    let eng = engine(store.clone(), q.clone(), now);
    eng.tick().await.unwrap();

    let conn = store.read().unwrap();
    let (phase, cooldown): (String, Option<i64>) = conn
        .query_row(
            "SELECT phase, cooldown_until FROM alert_state WHERE rule_id=1 AND host_id=1",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap();
    assert_eq!(phase, "inactive");
    assert_eq!(cooldown, Some(now + 300));
    let ended: Option<i64> = conn
        .query_row("SELECT ended_at FROM incidents WHERE rule_id=1", [], |r| r.get(0))
        .unwrap();
    assert_eq!(ended, Some(now));
    drop(conn);
    h.abort();
}

#[tokio::test]
async fn pending_state_survives_restart_and_fires() {
    let (store, q, h) = store_and_queue();
    let now = 1_700_000_000;
    seed_host(&store, now, 95.0);
    {
        let mut conn = store.open_writer().unwrap();
        let mut input = rule_input();
        input.duration_secs = 60;
        store::insert_rule(&mut conn, &input, now).unwrap();
        // 模拟“上一个进程已持续满足 100s”的 pending 状态
        conn.execute(
            "INSERT INTO alert_state(rule_id, host_id, phase, condition_since, last_transition_at, last_eval_ts)
             VALUES(1,1,'pending',?1,?1,?1)",
            [now - 100],
        )
        .unwrap();
    }
    let eng = engine(store.clone(), q.clone(), now);
    eng.tick().await.unwrap();
    let conn = store.read().unwrap();
    let phase: String = conn
        .query_row("SELECT phase FROM alert_state WHERE rule_id=1 AND host_id=1", [], |r| {
            r.get(0)
        })
        .unwrap();
    assert_eq!(phase, "firing", "pending duration must resume after restart");
    drop(conn);
    h.abort();
}

#[tokio::test]
async fn maintenance_suppresses_rule_and_down() {
    let (store, q, h) = store_and_queue();
    let now = 1_700_000_000;
    // 过期样本：默认会触发 NodeDown
    seed_host(&store, now - 600, 95.0);
    {
        let mut conn = store.open_writer().unwrap();
        store::insert_rule(&mut conn, &rule_input(), now).unwrap();
        conn.execute(
            "INSERT INTO maintenance_windows(scope, starts_at, ends_at, reason, created_by)
             VALUES('host:h1', ?1, ?2, 'upgrade', 'test')",
            rusqlite::params![now - 10, now + 600],
        )
        .unwrap();
    }
    let eng = engine(store.clone(), q.clone(), now);
    let report = eng.tick().await.unwrap();
    assert_eq!(report.actions, 0, "maintenance must suppress all actions");
    let conn = store.read().unwrap();
    let incidents: i64 = conn
        .query_row("SELECT COUNT(*) FROM incidents", [], |r| r.get(0))
        .unwrap();
    assert_eq!(incidents, 0);
    drop(conn);
    h.abort();
}

#[tokio::test]
async fn node_down_incident_opens_and_recovers() {
    let (store, q, h) = store_and_queue();
    let now = 1_700_000_000;
    seed_host(&store, now - 600, 10.0);
    let clock = Arc::new(Mutex::new(now));
    let clock2 = clock.clone();
    let eng = AlertEngine::new(
        store.clone(),
        q.clone(),
        EngineConfig {
            offline_secs: 60,
            cooldown_secs: 300,
            flapping_window_secs: 3600,
            flapping_threshold: 6,
        },
        Arc::new(move || *clock2.lock().unwrap()),
    );
    eng.tick().await.unwrap();
    {
        let conn = store.read().unwrap();
        let open: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM incidents WHERE kind='NodeDown' AND ended_at IS NULL",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(open, 1, "node down incident must open");
    }

    // 恢复上报：同 host 新样本（ts=now）
    {
        let conn = store.open_writer().unwrap();
        conn.execute(
            "INSERT INTO stats_raw(host_id, ts, seq, cpu, online4) VALUES(1, ?1, 2, 10.0, 1)",
            [now],
        )
        .unwrap();
    }
    *clock.lock().unwrap() = now + 1;
    eng.tick().await.unwrap();
    {
        let conn = store.read().unwrap();
        let open: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM incidents WHERE kind='NodeDown' AND ended_at IS NULL",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(open, 0, "node down incident must close on recovery");
    }
    h.abort();
}

/// 外部探测规则：最新 probe_results → probe_alert_state/incident/outbox → 恢复关闭。
#[tokio::test]
async fn probe_rule_fires_and_recovers() {
    let (store, q, h) = store_and_queue();
    let now = 1_700_000_000;
    {
        let mut conn = store.open_writer().unwrap();
        conn.execute(
            "INSERT INTO probes(id, kind, target, interval_secs, timeout_ms, enabled, labels, rule_binding, updated_at)
             VALUES('p1', 'tcp', '127.0.0.1:1', 30, 1000, 1, '', '', ?1)",
            [now],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO probe_results(probe_id, ts, ok, latency_ms) VALUES('p1', ?1, 0, 5.0)",
            [now],
        )
        .unwrap();
        let mut input = rule_input();
        input.name = "probe-down".into();
        input.metric = "probe_ok".into();
        input.op = "==".into();
        input.threshold = 0.0;
        input.host_scope = "probe:p1".into();
        input.channels = vec!["log".into()];
        store::insert_rule(&mut conn, &input, now).unwrap();
    }
    let clock = Arc::new(Mutex::new(now));
    let clock2 = clock.clone();
    let eng = AlertEngine::new(
        store.clone(),
        q.clone(),
        EngineConfig {
            offline_secs: 60,
            cooldown_secs: 300,
            flapping_window_secs: 3600,
            flapping_threshold: 6,
        },
        Arc::new(move || *clock2.lock().unwrap()),
    );

    // 1) 探测失败 → 规则 firing，产生 incident（host_id NULL, host_name=p1）与 outbox。
    eng.tick().await.unwrap();
    {
        let conn = store.read().unwrap();
        let (phase, notified): (String, Option<i64>) = conn
            .query_row(
                "SELECT phase, last_notified_at FROM probe_alert_state WHERE rule_id=1 AND probe_id='p1'",
                [],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .unwrap();
        assert_eq!(phase, "firing");
        assert_eq!(notified, Some(now));
        let inc: (Option<i64>, String, Option<i64>) = conn
            .query_row(
                "SELECT host_id, host_name, ended_at FROM incidents WHERE kind='Alert' AND rule_id=1",
                [],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .unwrap();
        assert_eq!(inc, (None, "p1".to_string(), None));
        let outbox: i64 = conn
            .query_row("SELECT COUNT(*) FROM notification_outbox", [], |r| r.get(0))
            .unwrap();
        assert_eq!(outbox, 1);
    }
    // /api/v1/alerts 查询服务也要能看到探测告警（host_id=0, host_name=probe_id）。
    {
        let svc = SqlQueryService::new(store.clone(), 60);
        let alerts = svc.list_alerts(&AlertQuery::default()).await.unwrap();
        assert_eq!(alerts.len(), 1);
        assert_eq!(alerts[0].rule_name, "probe-down");
        assert_eq!(alerts[0].host_id, 0);
        assert_eq!(alerts[0].host_name, "p1");
    }

    // 2) 新结果成功 → 恢复：关闭 incident、状态 inactive、写入 cooldown/outbox。
    {
        let conn = store.open_writer().unwrap();
        conn.execute(
            "INSERT INTO probe_results(probe_id, ts, ok, latency_ms) VALUES('p1', ?1, 1, 3.0)",
            [now + 1],
        )
        .unwrap();
    }
    *clock.lock().unwrap() = now + 1;
    eng.tick().await.unwrap();
    {
        let conn = store.read().unwrap();
        let (phase, notified, cooldown): (String, Option<i64>, Option<i64>) = conn
            .query_row(
                "SELECT phase, last_notified_at, cooldown_until FROM probe_alert_state WHERE rule_id=1 AND probe_id='p1'",
                [],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .unwrap();
        assert_eq!(phase, "inactive");
        assert_eq!(notified, Some(now + 1));
        assert_eq!(cooldown, Some(now + 1 + 300));
        let ended: Option<i64> = conn
            .query_row(
                "SELECT ended_at FROM incidents WHERE kind='Alert' AND rule_id=1 AND host_name='p1'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(ended, Some(now + 1));
        let outbox: i64 = conn
            .query_row("SELECT COUNT(*) FROM notification_outbox", [], |r| r.get(0))
            .unwrap();
        assert_eq!(outbox, 2);
    }
    h.abort();
}

#[test]
fn phase_roundtrip() {
    assert_eq!(Phase::parse("pending"), Phase::Pending);
    assert_eq!(Phase::parse("firing"), Phase::Firing);
    assert_eq!(Phase::parse("weird"), Phase::Inactive);
    assert_eq!(Phase::Firing.as_str(), "firing");
}

/// 冷却期语义：恢复后 cooldown_until 之前不再产生新的通知（状态仍照常评估）；
/// 冷却结束后才重新入 outbox，并回写 last_notified_at。
#[tokio::test]
async fn cooldown_suppresses_notifications_then_resumes() {
    let (store, q, h) = store_and_queue();
    let now = 1_700_000_000;
    seed_host(&store, now, 95.0);
    {
        let mut conn = store.open_writer().unwrap();
        let mut input = rule_input();
        input.channels = vec!["log".into()];
        store::insert_rule(&mut conn, &input, now).unwrap();
        // 预热：上一轮恢复留下的冷却期，当前条件已满足。
        conn.execute(
            "INSERT INTO alert_state(rule_id, host_id, phase, last_transition_at, cooldown_until, last_eval_ts)
             VALUES(1, 1, 'inactive', ?1, ?2, ?1)",
            rusqlite::params![now - 1, now + 300],
        )
        .unwrap();
    }
    let clock = Arc::new(Mutex::new(now));
    let clock2 = clock.clone();
    let eng = AlertEngine::new(
        store.clone(),
        q.clone(),
        EngineConfig {
            offline_secs: 60,
            cooldown_secs: 300,
            flapping_window_secs: 3600,
            flapping_threshold: 6,
        },
        Arc::new(move || *clock2.lock().unwrap()),
    );

    // 1) 冷却期内触发：状态照常 firing/Incident，但不写 outbox、不更新 last_notified_at。
    eng.tick().await.unwrap();
    {
        let conn = store.read().unwrap();
        let (phase, notified): (String, Option<i64>) = conn
            .query_row(
                "SELECT phase, last_notified_at FROM alert_state WHERE rule_id=1 AND host_id=1",
                [],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .unwrap();
        assert_eq!(phase, "firing");
        assert_eq!(notified, None, "cooldown must suppress notification");
        let outbox: i64 = conn
            .query_row("SELECT COUNT(*) FROM notification_outbox", [], |r| r.get(0))
            .unwrap();
        assert_eq!(outbox, 0);
    }

    // 2) 条件恢复：仍处于冷却期（now+1 < now+300）→ 不通知，重新设置 cooldown_until。
    {
        let conn = store.open_writer().unwrap();
        conn.execute("UPDATE stats_raw SET cpu=10.0 WHERE host_id=1 AND ts=?1", [now])
            .unwrap();
    }
    *clock.lock().unwrap() = now + 1;
    eng.tick().await.unwrap();
    {
        let conn = store.read().unwrap();
        let (phase, outbox): (String, i64) = conn
            .query_row(
                "SELECT (SELECT phase FROM alert_state WHERE rule_id=1 AND host_id=1),
                        (SELECT COUNT(*) FROM notification_outbox)",
                [],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .unwrap();
        assert_eq!(phase, "inactive");
        assert_eq!(outbox, 0);
    }

    // 3) 冷却期内再次满足条件：不重复通知。
    {
        let conn = store.open_writer().unwrap();
        conn.execute("UPDATE stats_raw SET cpu=95.0 WHERE host_id=1 AND ts=?1", [now])
            .unwrap();
    }
    *clock.lock().unwrap() = now + 2;
    eng.tick().await.unwrap();
    {
        let conn = store.read().unwrap();
        let (phase, outbox): (String, i64) = conn
            .query_row(
                "SELECT (SELECT phase FROM alert_state WHERE rule_id=1 AND host_id=1),
                        (SELECT COUNT(*) FROM notification_outbox)",
                [],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .unwrap();
        assert_eq!(phase, "firing");
        assert_eq!(outbox, 0);
    }

    // 4) 冷却结束（now+301 >= cooldown_until）后恢复：产生通知并回写 last_notified_at。
    {
        let conn = store.open_writer().unwrap();
        conn.execute("UPDATE stats_raw SET cpu=10.0 WHERE host_id=1 AND ts=?1", [now])
            .unwrap();
    }
    let after = now + 301;
    *clock.lock().unwrap() = after;
    eng.tick().await.unwrap();
    {
        let conn = store.read().unwrap();
        let (phase, notified, outbox): (String, Option<i64>, i64) = conn
            .query_row(
                "SELECT (SELECT phase FROM alert_state WHERE rule_id=1 AND host_id=1),
                        (SELECT last_notified_at FROM alert_state WHERE rule_id=1 AND host_id=1),
                        (SELECT COUNT(*) FROM notification_outbox)",
                [],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .unwrap();
        assert_eq!(phase, "inactive");
        assert_eq!(outbox, 1, "recovery after cooldown must enqueue notification");
        assert_eq!(notified, Some(after), "last_notified_at must be recorded");
    }
    h.abort();
}
