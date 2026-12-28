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

/// 聚合必须保留真实的 MAX 口径：net_quality.latency_max 与 custom.max_value 不得写成 avg。
#[tokio::test]
async fn aggregator_preserves_net_quality_and_custom_max() {
    let store = SqliteStore::open_ephemeral().unwrap();
    {
        let conn = store.open_writer().unwrap();
        conn.execute(
            "INSERT INTO hosts(id,name,alias,group_id,meta_json,created_at,updated_at)
             VALUES(1,'h1','','','{}',0,0)",
            [],
        )
        .unwrap();
        for (i, (lat, loss, val)) in [(10.0, 0.0, 1.0), (20.0, 10.0, 2.0), (60.0, 20.0, 9.0)]
            .into_iter()
            .enumerate()
        {
            let ts = 10 + (i as i64) * 10;
            conn.execute(
                "INSERT INTO stats_raw(host_id, ts, seq, cpu, online4) VALUES(1, ?1, ?2, 1.0, 1)",
                rusqlite::params![ts, i as i64 + 1],
            )
            .unwrap();
            conn.execute(
                "INSERT INTO net_quality(host_id, ts, carrier, latency_ms, loss_rate)
                 VALUES(1, ?1, 'cu', ?2, ?3)",
                rusqlite::params![ts, lat, loss],
            )
            .unwrap();
            conn.execute(
                "INSERT INTO custom_metrics_raw(host_id, ts, key, value) VALUES(1, ?1, 'temp', ?2)",
                rusqlite::params![ts, val],
            )
            .unwrap();
        }
    }
    let writer = store.open_writer().unwrap();
    let (q, handle) = WriteQueue::spawn(writer, 64, 64);
    let now: NowFn = Arc::new(|| 100);
    let agg = Aggregator::new(store.clone(), q.clone(), now, 1000, 0);
    assert_eq!(agg.run(Granularity::Minute).await.unwrap(), 1);

    let conn = store.read().unwrap();
    let (lat_avg, lat_max, loss_avg): (Option<f64>, Option<f64>, Option<f64>) = conn
        .query_row(
            "SELECT latency_avg, latency_max, loss_avg FROM agg_net_quality
             WHERE host_id=1 AND granularity=60 AND bucket_ts=0 AND carrier='cu'",
            [],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .unwrap();
    assert!((lat_avg.unwrap() - 30.0).abs() < 1e-6, "latency_avg={lat_avg:?}");
    assert!(
        (lat_max.unwrap() - 60.0).abs() < 1e-6,
        "latency_max must be MAX=60, got {lat_max:?}"
    );
    assert!((loss_avg.unwrap() - 10.0).abs() < 1e-6, "loss_avg={loss_avg:?}");

    let (avg_v, max_v): (Option<f64>, Option<f64>) = conn
        .query_row(
            "SELECT avg_value, max_value FROM agg_custom_metrics
             WHERE host_id=1 AND granularity=60 AND bucket_ts=0 AND key='temp'",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap();
    assert!((avg_v.unwrap() - 4.0).abs() < 1e-6, "avg_value={avg_v:?}");
    assert!(
        (max_v.unwrap() - 9.0).abs() < 1e-6,
        "max_value must be MAX=9, got {max_v:?}"
    );
    drop(conn);
    handle.abort();
}

async fn insert_raw_rows_with_seq(q: &WriteQueue, host: &str, create_host: bool, rows: &[(i64, i64, f64)]) {
    let host = host.to_string();
    let rows = rows.to_vec();
    q.submit_high_ack(move |conn| {
        let tx = conn.transaction()?;
        if create_host {
            tx.execute(
                "INSERT INTO hosts(name, alias, group_id, meta_json, created_at, updated_at)
                 VALUES(?1, '', '', '{}', 0, 0) ON CONFLICT(name) DO NOTHING",
                [host.as_str()],
            )?;
        }
        let host_id: i64 = tx.query_row("SELECT id FROM hosts WHERE name=?1", [host.as_str()], |r| r.get(0))?;
        for (ts, seq, cpu) in &rows {
            tx.execute(
                "INSERT INTO stats_raw(host_id, ts, seq, cpu, memory_used, online4)
                 VALUES(?1, ?2, ?3, ?4, 512, 1)",
                rusqlite::params![host_id, ts, seq, cpu],
            )?;
        }
        tx.commit()?;
        Ok(Ack::Ok)
    })
    .await
    .unwrap();
}

/// P2-2：尾部窗口内被跳过的缺口应可重试；迟到数据重聚合；幂等跳过未变化 bucket。
#[tokio::test]
async fn aggregator_retries_gap_and_reaggregates_late_data() {
    let store = SqliteStore::open_ephemeral().unwrap();
    let writer = store.open_writer().unwrap();
    let (q, handle) = WriteQueue::spawn(writer, 256, 256);

    // 0..540s 每分钟一条，故意缺 240s（使 5m bucket 0 上游不足）
    let mut rows: Vec<(i64, i64, f64)> = Vec::new();
    for i in 0..10_i64 {
        let ts = i * 60;
        if ts == 240 {
            continue;
        }
        rows.push((ts, ts + 1, 50.0));
    }
    insert_raw_rows_with_seq(&q, "h1", true, &rows).await;

    let now: NowFn = Arc::new(|| 1200);
    let agg = Aggregator::new(store.clone(), q.clone(), now, 1000, 0);
    loop {
        if agg.run(Granularity::Minute).await.unwrap() == 0 {
            break;
        }
    }
    let conn = store.read().unwrap();
    assert!(
        read_agg(&q, &conn, "h1", 60, 240).is_none(),
        "minute bucket 240 missing before late data"
    );
    drop(conn);

    // 5m 首次：bucket 0 跳过，bucket 300 写入
    let n = agg.run(Granularity::FiveMin).await.unwrap();
    assert_eq!(n, 1, "only 5m bucket 300 written first pass");
    let conn = store.read().unwrap();
    assert!(read_agg(&q, &conn, "h1", 300, 0).is_none(), "5m bucket 0 gapped");
    assert!(read_agg(&q, &conn, "h1", 300, 300).is_some(), "5m bucket 300 written");
    drop(conn);

    // 迟到数据：补齐 240s，并在 minute bucket 540 内追加一条新样本
    insert_raw_rows_with_seq(&q, "h1", false, &[(240, 9999, 99.0), (575, 10000, 100.0)]).await;
    let minute_written = agg.run(Granularity::Minute).await.unwrap();
    assert!(
        minute_written >= 2,
        "tail window re-aggregated minutes: {minute_written}"
    );
    let conn = store.read().unwrap();
    assert!(read_agg(&q, &conn, "h1", 60, 240).is_some(), "late minute 240 written");
    let cpu540 = read_agg(&q, &conn, "h1", 60, 540).unwrap().0.unwrap();
    assert!(cpu540 > 50.0, "late raw data changed minute 540 avg: {cpu540}");
    drop(conn);

    // 5m 重试窗口内重新计算缺口 bucket 0；bucket 300 因 minute 540 迟到数据变化也重写
    let n = agg.run(Granularity::FiveMin).await.unwrap();
    assert_eq!(n, 2, "gapped 5m bucket 0 retried and changed bucket 300 rewritten");
    let conn = store.read().unwrap();
    let b0 = read_agg(&q, &conn, "h1", 300, 0).expect("5m bucket 0 now exists");
    assert!((b0.0.unwrap() - 50.0).abs() < 10.0, "cpu_avg={:?}", b0.0);
    drop(conn);
    // 内容未变化时不重复写（幂等）
    assert_eq!(agg.run(Granularity::FiveMin).await.unwrap(), 0);
    handle.abort();
}

/// P2-2：5m+ 聚合的磁盘数据必须来自上级 agg_disk_stats，而非回读 raw。
#[tokio::test]
async fn aggregator_reads_disks_from_upper_agg() {
    let store = SqliteStore::open_ephemeral().unwrap();
    let writer = store.open_writer().unwrap();
    let (q, handle) = WriteQueue::spawn(writer, 256, 256);
    let rows: Vec<(i64, i64, f64)> = (0..5).map(|i| (i * 60, i + 1, 10.0)).collect();
    insert_raw_rows_with_seq(&q, "h1", true, &rows).await;
    {
        let host = "h1";
        q.submit_high_ack(move |conn| {
            let tx = conn.transaction()?;
            let host_id: i64 = tx.query_row("SELECT id FROM hosts WHERE name=?1", [host], |r| r.get(0))?;
            for i in 0..5_i64 {
                tx.execute(
                    "INSERT INTO disk_snapshots(host_id, ts, mount, fs, total, used, free)
                     VALUES(?1, ?2, '/', 'ext4', 100, 40, 60)",
                    rusqlite::params![host_id, i * 60],
                )?;
            }
            tx.commit()?;
            Ok(Ack::Ok)
        })
        .await
        .unwrap();
    }
    let now: NowFn = Arc::new(|| 1800);
    let agg = Aggregator::new(store.clone(), q.clone(), now, 1000, 0);
    loop {
        if agg.run(Granularity::Minute).await.unwrap() == 0 {
            break;
        }
    }
    {
        let conn = store.open_writer().unwrap();
        conn.execute(
            "UPDATE agg_disk_stats SET used_avg=77 WHERE granularity=60 AND mount='/' AND bucket_ts<300",
            [],
        )
        .unwrap();
        conn.execute("DELETE FROM disk_snapshots", []).unwrap();
    }
    let n = agg.run(Granularity::FiveMin).await.unwrap();
    assert_eq!(n, 1);
    let conn = store.read().unwrap();
    let (total, used): (Option<i64>, Option<i64>) = conn
        .query_row(
            "SELECT total_avg, used_avg FROM agg_disk_stats
             WHERE granularity=300 AND bucket_ts=0 AND mount='/'",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap();
    assert_eq!(total, Some(100));
    assert_eq!(used, Some(77), "5m disk must come from minute agg_disk_stats");
    drop(conn);
    handle.abort();
}

/// raw 缺口超过 batch_buckets 时，1m 聚合必须跳过空 bucket 继续推进，
/// 否则 last_bucket 永远停在缺口前，后续历史数据无法聚合（NAS 报表无数据回归）。
#[tokio::test]
async fn aggregator_minute_skips_raw_gap_larger_than_batch() {
    let store = SqliteStore::open_ephemeral().unwrap();
    let writer = store.open_writer().unwrap();
    let (q, handle) = WriteQueue::spawn(writer, 256, 256);

    // 有数据 bucket: 0, 360, 420；1..=5 为空缺口；batch_buckets=2
    let rows: Vec<(i64, i64, f64)> = vec![(0, 1, 10.0), (360, 2, 20.0), (420, 3, 30.0)];
    insert_raw_rows_with_seq(&q, "h1", true, &rows).await;

    let now: NowFn = Arc::new(|| 600);
    let agg = Aggregator::new(store.clone(), q.clone(), now, 2, 0);
    let n1 = agg.run(Granularity::Minute).await.unwrap();
    assert_eq!(n1, 2, "首个批次应写入 0 与 360（跳过空桶 60..=300）");
    let n2 = agg.run(Granularity::Minute).await.unwrap();
    assert_eq!(n2, 1, "下一批次应写入 420");

    let conn = store.read().unwrap();
    assert!(read_agg(&q, &conn, "h1", 60, 0).is_some());
    assert!(read_agg(&q, &conn, "h1", 60, 360).is_some());
    assert!(read_agg(&q, &conn, "h1", 60, 420).is_some());
    assert!(read_agg(&q, &conn, "h1", 60, 60).is_none(), "空桶不应写入");
    drop(conn);
    assert_eq!(agg.run(Granularity::Minute).await.unwrap(), 0);
    handle.abort();
}

/// 在线率按“有上报即在线”计：online4/online6 仅表示 IPv4/IPv6 连通性，
/// 不能因为探测目标（Google）不可达让可正常上报的主机可用率为 0。
#[tokio::test]
async fn aggregator_online_ratio_uses_report_presence() {
    let store = SqliteStore::open_ephemeral().unwrap();
    let writer = store.open_writer().unwrap();
    let (q, handle) = WriteQueue::spawn(writer, 256, 256);

    insert_raw_rows_with_seq(&q, "h1", true, &[(0, 1, 10.0)]).await;
    q.submit_high_ack(|conn| {
        conn.execute("UPDATE stats_raw SET online4=0, online6=0", [])?;
        Ok(Ack::Ok)
    })
    .await
    .unwrap();

    let now: NowFn = Arc::new(|| 120);
    let agg = Aggregator::new(store.clone(), q.clone(), now, 1000, 0);
    assert_eq!(agg.run(Granularity::Minute).await.unwrap(), 1);
    let conn = store.read().unwrap();
    let row = read_agg(&q, &conn, "h1", 60, 0).expect("minute bucket exists");
    assert_eq!(row.4, Some(1.0), "有上报的 bucket 在线率应为 1.0");
    drop(conn);
    handle.abort();
}
