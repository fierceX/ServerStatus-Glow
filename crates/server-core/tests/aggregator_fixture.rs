//! 聚合级联 fixture 测试（虚拟时间，不等真实时钟）：
//! raw(60s 间隔) → Minute → Hour → Day；验证 1h/1d 行、net delta、缺口跳过。

use glow_server_core::domain::Granularity;
use glow_server_core::storage::aggregator::{Aggregator, NowFn};
use glow_server_core::storage::{Ack, SqliteStore, WriteQueue};
use std::sync::{Arc, Mutex};

async fn insert_raw_batch(q: &WriteQueue, host: &str, start: i64, step: i64, count: i64, cpu: f64) {
    let host = host.to_string();
    q.submit_high_ack(move |conn| {
        let tx = conn.transaction()?;
        tx.execute(
            "INSERT INTO hosts(name, alias, group_id, meta_json, created_at, updated_at)
             VALUES(?1, '', '', '{}', 0, 0)",
            [host.as_str()],
        )?;
        let host_id: i64 = tx.query_row("SELECT id FROM hosts WHERE name=?1", [host.as_str()], |r| r.get(0))?;
        let mut i = 0;
        while i < count {
            let ts = start + i * step;
            let net_in = 1000 + ts; // 累计：随时间递增
            tx.execute(
                "INSERT INTO stats_raw(host_id, ts, seq, cpu, memory_used, network_in, network_out, online4)
                 VALUES(?1, ?2, ?3, ?4, ?5, ?6, ?7, 1)",
                rusqlite::params![host_id, ts, i + 1, cpu + (i % 10) as f64, 512 + i, net_in, 2 * net_in],
            )?;
            i += 1;
        }
        tx.commit()?;
        Ok(Ack::Ok)
    })
    .await
    .unwrap();
}

type AggRowBox = (Option<f64>, Option<f64>, Option<i64>, Option<f64>, Option<f64>);

fn read_agg(q: &WriteQueue, conn: &rusqlite::Connection, host: &str, gran: i64, bucket_ts: i64) -> Option<AggRowBox> {
    let row = conn
        .query_row(
            "SELECT cpu_avg, cpu_max, mem_avg, net_in_delta, online_ratio FROM agg_stats
             WHERE host_id=(SELECT id FROM hosts WHERE name=?1) AND granularity=?2 AND bucket_ts=?3",
            rusqlite::params![host, gran, bucket_ts],
            |r| {
                Ok((
                    r.get::<_, Option<f64>>(0)?,
                    r.get::<_, Option<f64>>(1)?,
                    r.get::<_, Option<i64>>(2)?,
                    r.get::<_, Option<f64>>(3)?,
                    r.get::<_, Option<f64>>(4)?,
                ))
            },
        )
        .ok();
    let _ = q;
    row
}

#[tokio::test]
async fn aggregator_cascade_hour_and_day() {
    let store = SqliteStore::open_ephemeral().unwrap();
    let writer = store.open_writer().unwrap();
    let (q, handle) = WriteQueue::spawn(writer, 256, 256);

    // fixture：1 台主机，24h 数据，10s 间隔（每个 minute bucket 6 行 → delta 非零）
    insert_raw_batch(&q, "h1", 0, 10, 24 * 360, 50.0).await;

    // 虚拟时钟：now = 24h + 10min（Day bucket [0, 86400) 与 Hour bucket 均已关闭）
    let tick = Arc::new(Mutex::new(86_400 + 600));
    let now: NowFn = {
        let tick = tick.clone();
        Arc::new(move || *tick.lock().unwrap())
    };
    let agg = Aggregator::new(store.clone(), q.clone(), now.clone(), 1000, 0);

    // 1) Minute 级（批量上限 1000/批，循环跑完）
    let mut total_min = 0;
    loop {
        let n = agg.run(Granularity::Minute).await.unwrap();
        if n == 0 {
            break;
        }
        total_min += n;
    }
    assert!(total_min >= 1400, "minute buckets written: {total_min}");
    // 2) 级联 ×  5m → 30m → 1h（每级依赖上一级已提交）
    for gran in [Granularity::FiveMin, Granularity::HalfHour, Granularity::Hour] {
        let mut total = 0;
        loop {
            let n = agg.run(gran).await.unwrap();
            if n == 0 {
                break;
            }
            total += n;
        }
        assert!(total > 0, "{gran:?} buckets written: {total}");
    }
    let n2 = agg.run(Granularity::Hour).await.unwrap();
    assert_eq!(n2, 0, "hour already caught up: {n2}");
    // 3) Day 级（依赖 Hour 已提交）
    let n3 = agg.run(Granularity::Day).await.unwrap();
    assert_eq!(n3, 1, "day buckets written: {n3}");

    let conn = store.read().unwrap();
    let day = read_agg(&q, &conn, "h1", 86400, 0).expect("day bucket exists");
    // cpu_avg ≈ 50 + avg(i%10) = 54.5（约）；online_ratio=1.0
    assert!(day.0.unwrap() > 50.0 && day.0.unwrap() < 60.0, "cpu_avg={:?}", day.0);
    assert_eq!(day.4.unwrap(), 1.0);
    // net_in_delta = 级联 SUM（每分钟内 max-min≈50，共1440分钟 → 72000）
    let delta = day.3.unwrap();
    assert!(delta > 60_000.0 && delta < 80_000.0, "net_in_delta={delta}");

    let hour = read_agg(&q, &conn, "h1", 3600, 0).expect("hour bucket 0 exists");
    assert!(hour.0.unwrap() > 50.0);
    let hour_delta = hour.3.unwrap();
    assert!(hour_delta > 2500.0 && hour_delta < 3500.0, "hour delta={hour_delta}");

    // 幂等：再次 run 不重复推进（已提交表识别）
    let n4 = agg.run(Granularity::Day).await.unwrap();
    assert_eq!(n4, 0, "day must not re-run");
    drop(conn);
    handle.abort();
}

#[tokio::test]
async fn aggregator_gap_detected_from_committed() {
    let store = SqliteStore::open_ephemeral().unwrap();
    let writer = store.open_writer().unwrap();
    let (q, handle) = WriteQueue::spawn(writer, 256, 256);

    // 2h 数据但中间删掉一条 Minute 上游（模拟缺口）：只给 [0,3600) 的 raw
    insert_raw_batch(&q, "h1", 0, 60, 60, 10.0).await;
    let tick = Arc::new(Mutex::new(7200));
    let now: NowFn = {
        let tick = tick.clone();
        Arc::new(move || *tick.lock().unwrap())
    };
    let agg = Aggregator::new(store.clone(), q.clone(), now, 1000, 0);
    let mut total_min = 0;
    loop {
        let n = agg.run(Granularity::Minute).await.unwrap();
        if n == 0 {
            break;
        }
        total_min += n;
    }
    assert!(total_min >= 60);
    // 级联 5m→30m→1h（上游覆盖后才会推进）
    for gran in [Granularity::FiveMin, Granularity::HalfHour, Granularity::Hour] {
        loop {
            let n = agg.run(gran).await.unwrap();
            if n == 0 {
                break;
            }
        }
    }
    let conn = store.read().unwrap();
    assert!(
        read_agg(&q, &conn, "h1", 3600, 3600).is_none(),
        "bucket 3600 must be missing (gap)"
    );
    drop(conn);
    handle.abort();
}
