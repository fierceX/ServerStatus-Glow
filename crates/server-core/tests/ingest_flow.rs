//! Schema 契约 + HMAC ingest 全链路测试：
//! 空库执行 schema.sql → PRAGMA foreign_key_check / user_version；注册 → 签名上报 →
//! 204(Accepted) → 幂等(Replayed) → 缺口(Gap=400) → 坏签名(401) → 过期时间戳(400)。

use glow_protocol::hmac;
use glow_protocol::pb::ReportRequest;
use glow_protocol::policy::check_seq;
use glow_server_core::*;
use prost::Message;
use std::sync::Arc;

fn now() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}

#[tokio::test]
async fn schema_contract_empty_db() {
    let store = SqliteStore::open_ephemeral().unwrap();
    let conn = store.read().unwrap();
    let version: i64 = conn.query_row("PRAGMA user_version", [], |r| r.get(0)).unwrap();
    assert_eq!(version, 5, "schema init must migrate to v5");
    // 外键契约：foreign_key_check 必须无违反
    let mut stmt = conn.prepare("PRAGMA foreign_key_check").unwrap();
    let violations: Vec<i64> = stmt
        .query_map([], |r| r.get(0))
        .unwrap()
        .collect::<std::result::Result<Vec<_>, _>>()
        .unwrap();
    assert!(violations.is_empty(), "foreign_key_check must be clean");
    // 关键表存在
    for t in [
        "hosts",
        "host_credentials",
        "stats_raw",
        "disk_snapshots",
        "net_quality",
        "agg_stats",
        "alert_rules",
        "alert_state",
        "incidents",
        "notification_outbox",
        "registration_codes",
        "vnstat_monthly",
        "probe_alert_state",
        "probe_alert_transitions",
    ] {
        let n: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name=?1",
                [t],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(n, 1, "missing table {t}");
    }
    // seq CHECK 约束生效（用写连接；读连接为 query_only）
    let wconn = store.open_writer().unwrap();
    let err = wconn
        .execute("INSERT INTO stats_raw(host_id, ts, seq) VALUES(1, 1, 0)", [])
        .unwrap_err();
    assert!(err.to_string().contains("CHECK"), "seq>0 CHECK enforced: {err}");
}

#[tokio::test]
async fn ingest_full_flow() {
    let store = Arc::new(SqliteStore::open_ephemeral().unwrap());
    let writer = store.open_writer().unwrap();
    let (queue, handle) = WriteQueue::spawn(writer, 64, 64);
    let registry = Registry::new(queue.clone(), b"master-key-123");
    registry.seed_codes(&["code-1".into()]).await.unwrap();
    let ing = IngestService::new(store.clone(), queue, b"master-key-123");

    let reg = registry.register("code-1", Some("h1")).await.unwrap();
    assert_eq!(reg.host_id, "h1");

    // 构造签名样本
    let ts = now();
    let make_body = |seq: u64, ts: i64| ReportRequest {
        host_id: reg.host_id.clone(),
        key_id: reg.key_id.clone(),
        seq,
        ts: ts as u64,
        cpu: 12.5,
        memory_used: 1024,
        network_in: 1000,
        network_out: 2000,
        online4: true,
        disks: vec![glow_protocol::pb::DiskInfo {
            mount: "/".into(),
            fs: "ext4".into(),
            total: 100,
            used: 50,
            free: 50,
        }],
        net_quality: vec![glow_protocol::pb::NetQuality {
            carrier: "cu".into(),
            latency_ms: 30.0,
            loss_rate: 0.0,
        }],
        ..Default::default()
    };
    let sign_req = |seq: u64, ts: i64| {
        let body = make_body(seq, ts);
        let bytes = body.encode_to_vec();
        let canonical = hmac::canonical_for_body(&reg.host_id, &reg.key_id, ts, seq, &bytes);
        let secret = hmac::hex_to_bytes(&reg.secret).unwrap();
        let sig = hmac::sign_hex(&secret, &canonical);
        (
            bytes,
            IngestHeaders {
                host_id: reg.host_id.clone(),
                key_id: reg.key_id.clone(),
                ts,
                seq,
                signature: sig,
            },
        )
    };

    // 正常：seq=1 → Accepted
    let (b1, h1) = sign_req(1, ts);
    assert_eq!(
        ing.ingest(&b1, &h1).await.unwrap(),
        IngestOutcome::Accepted { seq_last: 1 }
    );

    // 同一 seq（seq=1）重放 → Replayed（幂等 ack）
    let (b2, h2) = sign_req(1, ts);
    assert_eq!(
        ing.ingest(&b2, &h2).await.unwrap(),
        IngestOutcome::Replayed { seq_last: 1 }
    );

    // 顺序 seq=2 → Accepted
    let (b3, h3) = sign_req(2, ts + 1);
    assert_eq!(
        ing.ingest(&b3, &h3).await.unwrap(),
        IngestOutcome::Accepted { seq_last: 2 }
    );

    // 跳跃 seq=5 → Gap（400 语义）
    let (b4, h4) = sign_req(5, ts + 2);
    let err = ing.ingest(&b4, &h4).await.unwrap_err();
    assert!(err.to_string().contains("sequence gap"), "gap: {err}");

    // 坏签名 → Unauthorized
    let (b5, mut h5) = sign_req(3, ts + 3);
    h5.signature = "00".repeat(32);
    assert!(matches!(
        ing.ingest(&b5, &h5).await.unwrap_err(),
        ServiceError::Unauthorized(_)
    ));

    // 过期时间戳（±300s 之外）→ Invalid
    let (b6, h6) = sign_req(3, ts - 400);
    let err = ing.ingest(&b6, &h6).await.unwrap_err();
    assert!(err.to_string().contains("timestamp"), "ts window: {err}");

    // 未知凭证 → Unauthorized
    let mut h7 = h3.clone();
    h7.host_id = "nope".into();
    let (b7, _x) = (b3.clone(), ());
    assert!(matches!(
        ing.ingest(&b7, &h7).await.unwrap_err(),
        ServiceError::Unauthorized(_)
    ));

    // 数据落库断言（宿主快照 + seq_last）
    let svc = SqlQueryService::new(store.clone(), 60);
    let snaps = svc.current_snapshot().await.unwrap();
    assert_eq!(snaps.len(), 1);
    assert_eq!(snaps[0].cpu, Some(12.5));
    assert!(snaps[0].online);
    let conn = store.read().unwrap();
    let seq_last: i64 = conn
        .query_row(
            "SELECT seq_last FROM host_credentials WHERE host_id=(SELECT id FROM hosts WHERE name='h1')",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(seq_last as u64, 2);
    // 磁盘/网络质量落库（两次 Accepted：ts 与 ts+1）
    let disks: i64 = conn
        .query_row("SELECT COUNT(*) FROM disk_snapshots", [], |r| r.get(0))
        .unwrap();
    assert_eq!(disks, 2);
    let nq: i64 = conn
        .query_row("SELECT COUNT(*) FROM net_quality", [], |r| r.get(0))
        .unwrap();
    assert_eq!(nq, 2);
    drop(conn);

    handle.abort();
}

#[tokio::test]
async fn key_rotation_seq_collision_handled() {
    // 同主机轮换 key：新 key 从 seq1 重发（不同 ts）时不得 500，
    // 应返回 Replay(幂等) 并让 seq_last 跳过旧 key 占用的最大序号。
    let store = Arc::new(SqliteStore::open_ephemeral().unwrap());
    let writer = store.open_writer().unwrap();
    let (queue, handle) = WriteQueue::spawn(writer, 64, 64);
    let registry = Registry::new(queue.clone(), b"mk");
    registry.seed_codes(&["code-1".into(), "code-2".into()]).await.unwrap();
    let ing = IngestService::new(store.clone(), queue, b"mk");

    let ts = now();
    let a = registry.register("code-1", Some("h1")).await.unwrap();
    let b = registry.register("code-2", Some("h1")).await.unwrap();
    assert_ne!(a.key_id, b.key_id);

    let sign = |reg: &glow_server_core::Registered, seq: u64, ts: i64| {
        let body = ReportRequest {
            host_id: reg.host_id.clone(),
            key_id: reg.key_id.clone(),
            seq,
            ts: ts as u64,
            cpu: 1.0,
            ..Default::default()
        };
        let bytes = body.encode_to_vec();
        let canonical = hmac::canonical_for_body(&reg.host_id, &reg.key_id, ts, seq, &bytes);
        let secret = hmac::hex_to_bytes(&reg.secret).unwrap();
        let sig = hmac::sign_hex(&secret, &canonical);
        (
            bytes,
            IngestHeaders {
                host_id: reg.host_id.clone(),
                key_id: reg.key_id.clone(),
                ts,
                seq,
                signature: sig,
            },
        )
    };

    // 旧 key 用掉 seq1..3
    for seq in 1..=3u64 {
        let (bb, hh) = sign(&a, seq, ts - 60 + seq as i64);
        assert_eq!(
            ing.ingest(&bb, &hh).await.unwrap(),
            IngestOutcome::Accepted { seq_last: seq }
        );
    }
    // 新 key 从 seq1 重发（不同 ts）→ Replay（幂等，非 500），且 X-Seq-Last 应告知主机最大序号 3
    let (bb, hh) = sign(&b, 1, ts);
    assert_eq!(
        ing.ingest(&bb, &hh).await.unwrap(),
        IngestOutcome::Replayed { seq_last: 3 }
    );
    // 先验证 seq_last 已跳到 3：发 seq4 → Accept
    let (bb, hh) = sign(&b, 4, ts + 1);
    assert_eq!(
        ing.ingest(&bb, &hh).await.unwrap(),
        IngestOutcome::Accepted { seq_last: 4 }
    );
    // seq5 → Accept（被新 key 自己占用过）
    let (bb, hh) = sign(&b, 5, ts + 2);
    assert_eq!(
        ing.ingest(&bb, &hh).await.unwrap(),
        IngestOutcome::Accepted { seq_last: 5 }
    );

    let conn = store.read().unwrap();
    let seq_last: i64 = conn
        .query_row(
            "SELECT seq_last FROM host_credentials WHERE id=(SELECT MAX(id) FROM host_credentials)",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(seq_last, 5);
    drop(conn);
    handle.abort();
}

/// 显式 seq_reset（带签名）握手：状态丢失/服务端回滚/key 轮换均应 O(1) 收敛。
#[tokio::test]
async fn seq_reset_resyncs_lost_state_and_key_rotation() {
    let store = Arc::new(SqliteStore::open_ephemeral().unwrap());
    let writer = store.open_writer().unwrap();
    let (queue, handle) = WriteQueue::spawn(writer, 64, 64);
    let registry = Registry::new(queue.clone(), b"mk");
    registry.seed_codes(&["c1".into(), "c2".into()]).await.unwrap();
    let ing = IngestService::new(store.clone(), queue, b"mk");
    let ts = now();
    let a = registry.register("c1", Some("h1")).await.unwrap();
    let b = registry.register("c2", Some("h1")).await.unwrap();

    let sign = |reg: &glow_server_core::Registered, seq: u64, ts: i64, reset: bool| {
        let body = ReportRequest {
            host_id: reg.host_id.clone(),
            key_id: reg.key_id.clone(),
            seq,
            ts: ts as u64,
            cpu: 2.0,
            seq_reset: reset,
            ..Default::default()
        };
        let bytes = body.encode_to_vec();
        let canonical = hmac::canonical_for_body(&reg.host_id, &reg.key_id, ts, seq, &bytes);
        let secret = hmac::hex_to_bytes(&reg.secret).unwrap();
        let sig = hmac::sign_hex(&secret, &canonical);
        (
            bytes,
            IngestHeaders {
                host_id: reg.host_id.clone(),
                key_id: reg.key_id.clone(),
                ts,
                seq,
                signature: sig,
            },
        )
    };

    for seq in 1..=3u64 {
        let (bb, hh) = sign(&a, seq, ts - 30 + seq as i64, false);
        assert_eq!(
            ing.ingest(&bb, &hh).await.unwrap(),
            IngestOutcome::Accepted { seq_last: seq }
        );
    }
    // 客户端本地状态丢失，从 seq=1 重发并带 seq_reset：服务端告知已用最大序号 3
    let (bb, hh) = sign(&a, 1, ts, true);
    assert_eq!(
        ing.ingest(&bb, &hh).await.unwrap(),
        IngestOutcome::Replayed { seq_last: 3 }
    );
    // 客户端下一次直接 seq=4（无需 O(seq_last) 轮询）
    let (bb, hh) = sign(&a, 4, ts + 1, false);
    assert_eq!(
        ing.ingest(&bb, &hh).await.unwrap(),
        IngestOutcome::Accepted { seq_last: 4 }
    );

    // 服务端 seq_last 回退（如 DB 恢复旧备）：客户端领先时带 reset 显式前跳并接受本样本
    {
        let w = store.open_writer().unwrap();
        w.execute(
            "UPDATE host_credentials SET seq_last=0 WHERE id=(SELECT id FROM host_credentials WHERE key_id=?1)",
            [a.key_id.as_str()],
        )
        .unwrap();
    }
    let (bb, hh) = sign(&a, 10, ts + 2, true);
    assert_eq!(
        ing.ingest(&bb, &hh).await.unwrap(),
        IngestOutcome::Accepted { seq_last: 10 }
    );
    // 重放旧的 reset 请求不得回退 seq_last（仅允许前跳）
    let (bb, hh) = sign(&a, 1, ts, true);
    assert_eq!(
        ing.ingest(&bb, &hh).await.unwrap(),
        IngestOutcome::Replayed { seq_last: 10 }
    );

    // key 轮换：新 key 状态丢失从 seq=1 + reset 发送 → 同步到主机最大序号 10，下一轮 seq=11 接受
    let (bb, hh) = sign(&b, 1, ts + 3, true);
    assert_eq!(
        ing.ingest(&bb, &hh).await.unwrap(),
        IngestOutcome::Replayed { seq_last: 10 }
    );
    let (bb, hh) = sign(&b, 11, ts + 4, false);
    assert_eq!(
        ing.ingest(&bb, &hh).await.unwrap(),
        IngestOutcome::Accepted { seq_last: 11 }
    );

    let conn = store.read().unwrap();
    let seq_last: i64 = conn
        .query_row(
            "SELECT seq_last FROM host_credentials WHERE key_id=?1",
            [b.key_id.as_str()],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(seq_last, 11);
    drop(conn);
    handle.abort();
}

#[test]
fn seq_policy_contract() {
    // 与协议层一致：旧 seq 幂等、跳跃为缺口
    assert_eq!(check_seq(1, 0), glow_protocol::policy::SeqVerdict::Accept);
    assert_eq!(check_seq(1, 5), glow_protocol::policy::SeqVerdict::Replay);
    assert_eq!(check_seq(3, 1), glow_protocol::policy::SeqVerdict::Gap);
    assert_eq!(check_seq(0, 0), glow_protocol::policy::SeqVerdict::Gap);
}

/// vnStat 月流量：协议 → vnstat_monthly（唯一事实源）→ 快照；与 network_in/out 解耦。
#[tokio::test]
async fn vnstat_month_is_upserted_and_exposed() {
    let store = Arc::new(SqliteStore::open_ephemeral().unwrap());
    let writer = store.open_writer().unwrap();
    let (queue, handle) = WriteQueue::spawn(writer, 64, 64);
    let registry = Registry::new(queue.clone(), b"mk");
    registry.seed_codes(&["c1".into()]).await.unwrap();
    let ing = IngestService::new(store.clone(), queue, b"mk");
    let reg = registry.register("c1", Some("vh")).await.unwrap();

    let ts = now();
    let sign = |seq: u64, ts: i64, rx: u64, tx: u64| {
        let body = ReportRequest {
            host_id: reg.host_id.clone(),
            key_id: reg.key_id.clone(),
            seq,
            ts: ts as u64,
            cpu: 5.0,
            network_in: 1_000_000, // 自开机累计（与 vnstat 无关）
            network_out: 2_000_000,
            network_rx: 100,
            network_tx: 200,
            vnstat_month_in: rx,
            vnstat_month_out: tx,
            vnstat_month: "2026-10".into(),
            vnstat_iface: "eth0,eth1".into(),
            vnstat_collected_at: ts as u64,
            ..Default::default()
        };
        let bytes = body.encode_to_vec();
        let canonical = hmac::canonical_for_body(&reg.host_id, &reg.key_id, ts, seq, &bytes);
        let secret = hmac::hex_to_bytes(&reg.secret).unwrap();
        let sig = hmac::sign_hex(&secret, &canonical);
        (
            bytes,
            IngestHeaders {
                host_id: reg.host_id.clone(),
                key_id: reg.key_id.clone(),
                ts,
                seq,
                signature: sig,
            },
        )
    };

    let (b1, h1) = sign(1, ts, 123_456_789, 987_654_321);
    assert_eq!(
        ing.ingest(&b1, &h1).await.unwrap(),
        IngestOutcome::Accepted { seq_last: 1 }
    );
    // 同一月份更晚的样本：UPsert 覆盖（不是再插一行）
    let (b2, h2) = sign(2, ts + 1, 200_000_000, 1_000_000_000);
    assert_eq!(
        ing.ingest(&b2, &h2).await.unwrap(),
        IngestOutcome::Accepted { seq_last: 2 }
    );

    let conn = store.read().unwrap();
    let rows: i64 = conn
        .query_row("SELECT COUNT(*) FROM vnstat_monthly", [], |r| r.get(0))
        .unwrap();
    assert_eq!(rows, 1, "one row per (host, month, iface)");
    let (rx, tx, iface): (i64, i64, String) = conn
        .query_row("SELECT rx_bytes, tx_bytes, iface FROM vnstat_monthly", [], |r| {
            Ok((r.get(0)?, r.get(1)?, r.get(2)?))
        })
        .unwrap();
    assert_eq!((rx, tx, iface.as_str()), (200_000_000, 1_000_000_000, "eth0,eth1"));
    drop(conn);

    let svc = SqlQueryService::new(store.clone(), 60);
    let snap = svc.current_snapshot().await.unwrap();
    let v = snap[0].vnstat.as_ref().expect("vnstat exposed in snapshot");
    assert_eq!(v.month, "2026-10");
    assert_eq!(v.rx_bytes, 200_000_000);
    assert_eq!(v.tx_bytes, 1_000_000_000);
    // 自开机累计仍是客户端上报值，未被 vnstat 覆盖
    assert_eq!(snap[0].network_in, Some(1_000_000));
    handle.abort();
}
