//! M3 告警引擎集成测试（虚拟时钟）：
//! 规则触发 → firing + incident + 状态/转换落库；重启恢复 pending；维护窗口抑制；NodeDown/NodeUp。

use glow_server_core::alert::engine::{AlertEngine, EngineConfig};
use glow_server_core::alert::store::{self, RuleInput};
use glow_server_core::alert::Phase;
use glow_server_core::storage::{SqliteStore, WriteQueue};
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

#[test]
fn phase_roundtrip() {
    assert_eq!(Phase::parse("pending"), Phase::Pending);
    assert_eq!(Phase::parse("firing"), Phase::Firing);
    assert_eq!(Phase::parse("weird"), Phase::Inactive);
    assert_eq!(Phase::Firing.as_str(), "firing");
}
