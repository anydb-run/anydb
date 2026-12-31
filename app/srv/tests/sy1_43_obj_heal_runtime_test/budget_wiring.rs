//! Explicit budget wiring checks for SY1_43: cancellation release and background isolation.

use core::{
  future::{Future, pending},
  pin::pin,
  task::{Context, Poll, Waker},
  time::Duration,
};
use std::{env, fs, process};

use anydb_mock_obj::MemObjStore;
use anydb_net::Shutdown;
use anydb_obj_disk::{DiskCfg, DiskObjStore};
use anydb_obj_heal::SharedIoBudget;
use anydb_obj_pool::{ClusterCfg, PoolCluster};
use anydb_spi_obj::{ObjKey, ObjResult, ObjStore, ObjStreamStore, PutCond, StreamGetReq};
use anydb_srv::server::{
  node_obj::{ObjHealLoopCfg, spawn_ec_heal_loop_with_cfg},
  obj_adapter::{LocalDiskObj, NodeObjStore},
};
use hio::{Runtime, time::sleep};

use super::{
  TestResult, break_shard, finish_heal, join_heal, make_named_4_plus_2_pool, open_cluster,
  put_ec_bytes, run_stop_at, scrub_cfg, shard_eq, wait_shard, wait_until,
};

#[test]
fn sy1_43_cancelled_foreground_stream_releases_budget() -> TestResult {
  Runtime::new()?.block_on(Box::pin(async {
    let root = env::temp_dir().join(format!("anydb-sy1-43-cancel-{}", process::id()));
    let _ = fs::remove_dir_all(&root);
    fs::create_dir_all(&root)?;
    let res: TestResult = async {
      let disk = DiskObjStore::open_dir(DiskCfg::new(root.clone())).await?;
      let shared = SharedIoBudget::new(2_048);
      let store = NodeObjStore::Local(LocalDiskObj::new(disk), Some(shared.clone()));
      let key = ObjKey::parse("sy1_43/cancel-stream")?;
      let payload = vec![0x5A_u8; 32 * 1024];
      store.put(&key, &payload, PutCond::if_absent()).await?;
      assert_eq!(shared.foreground_cost(), 0, "completed put must release");

      {
        let mut stream = pin!(store.get_stream(StreamGetReq::new(key), |_chunk: Vec<u8>| {
          pending::<ObjResult<()>>()
        }));
        let mut cx = Context::from_waker(Waker::noop());
        assert!(
          matches!(stream.as_mut().poll(&mut cx), Poll::Pending),
          "pending chunk callback must suspend the foreground stream"
        );
        assert!(
          shared.foreground_cost() > 0,
          "in-flight foreground stream must hold its budget charge"
        );
      }
      assert_eq!(
        shared.foreground_cost(),
        0,
        "dropping a foreground future must release its budget charge"
      );
      Ok(())
    }
    .await;
    let _ = fs::remove_dir_all(&root);
    res
  }))
}

#[test]
fn sy1_43_background_heal_never_charges_foreground_budget() -> TestResult {
  Runtime::new()?.block_on(Box::pin(async {
    let (pool, drives) = open_cluster().await?;
    let key = ObjKey::parse("sy1_43/bg-isolation")?;
    put_ec_bytes(&pool, &key, 0x3C, 32 * 1024).await?;
    let (skey, orig) = break_shard(&pool, &drives, &key, 0, 0, false).await?;
    let shared = SharedIoBudget::new(1_000);
    let stop = Shutdown::new();
    let heal_cfg = ObjHealLoopCfg {
      scrub_interval: Duration::from_millis(10),
      ..ObjHealLoopCfg::default()
    }
    .with_io_budget(shared.clone());
    let handle = spawn_ec_heal_loop_with_cfg(pool.clone(), &stop, heal_cfg)?;
    pool.enqueue_repair_key(&key);
    let mut max_fg = 0_u64;
    let mut done = false;
    for _ in 0..80 {
      sleep(Duration::from_millis(10)).await;
      max_fg = max_fg.max(shared.foreground_cost());
      if shard_eq(&drives[0], &skey, &orig).await {
        done = true;
        break;
      }
    }
    stop.trigger();
    join_heal(handle).await?;
    assert!(done, "background repair must complete");
    assert_eq!(
      max_fg, 0,
      "background healing must not add foreground budget pressure"
    );
    assert_eq!(shared.foreground_cost(), 0);
    Ok(())
  }))
}

#[test]
fn gv1_47_startup_snapshot_discovery_exceeds_512_objects_without_truncation() -> TestResult {
  Runtime::new()?.block_on(Box::pin(async {
    let meta = MemObjStore::new();
    let (cfg1, _p1_drives) = make_named_4_plus_2_pool(1, "p1", "g47-p1")?;
    let (cfg2, p2_drives) = make_named_4_plus_2_pool(2, "p2", "g47-p2")?;
    let pools = vec![cfg1, cfg2];
    let pool = PoolCluster::open(meta.clone(), ClusterCfg::default(), pools.clone()).await?;
    let payload = vec![0x3B_u8; 64];

    // Seed 530 objects on pool 1 before pool 2 objects so pool 2 sits past the old 512 cap.
    for idx in 0..530_u32 {
      let key = ObjKey::parse(&format!("gv1_47/512/{idx:04}-p1"))?;
      pool
        .put_ec_in_tier(&key, &payload, PutCond::if_absent(), "p1")
        .await?;
    }
    let p2_first = ObjKey::parse("gv1_47/512/0530-p2-first")?;
    let p2_second = ObjKey::parse("gv1_47/512/0531-p2-second")?;
    pool
      .put_ec_in_tier(&p2_first, &payload, PutCond::if_absent(), "p2")
      .await?;
    pool
      .put_ec_in_tier(&p2_second, &payload, PutCond::if_absent(), "p2")
      .await?;

    // Persist degraded partition state on pool 2 with cursor ahead of p2_second.
    p2_drives[5].fail.set(true);
    pool.enqueue_repair_key(&p2_first);
    let mut cfg = scrub_cfg(10);
    cfg.scrub_batch = 16;
    let _ = run_stop_at(pool, &p2_drives[0], "0531-p2-second", cfg.clone(), None).await?;
    p2_drives[5].fail.set(false);

    let pool2 = PoolCluster::open_existing(meta, ClusterCfg::default(), pools).await?;
    let (s2_key, s2_orig) = break_shard(&pool2, &p2_drives, &p2_second, 0, 1, false).await?;
    let stop2 = Shutdown::new();
    let h2 = spawn_ec_heal_loop_with_cfg(pool2, &stop2, cfg)?;
    let healed = wait_shard(&p2_drives[1], &s2_key, &s2_orig, 120, 20).await;
    finish_heal(&stop2, h2).await?;
    assert!(
      healed,
      "startup snapshot discovery past 512 objects must resume and heal pool 2"
    );
    Ok(())
  }))
}

#[test]
fn gv1_47_persist_snapshot_avoids_cross_partition_fanout_puts() -> TestResult {
  Runtime::new()?.block_on(Box::pin(async {
    let meta = MemObjStore::new();
    let (cfg1, p1_drives) = make_named_4_plus_2_pool(1, "p1", "fan-p1")?;
    let (cfg2, p2_drives) = make_named_4_plus_2_pool(2, "p2", "fan-p2")?;
    let pool = PoolCluster::open(meta, ClusterCfg::default(), vec![cfg1, cfg2]).await?;
    let k1 = ObjKey::parse("gv1_47/fan/p1-obj")?;
    let k2 = ObjKey::parse("gv1_47/fan/p2-obj")?;
    let payload = vec![0x71_u8; 4 * 1024];
    pool
      .put_ec_in_tier(&k1, &payload, PutCond::if_absent(), "p1")
      .await?;
    pool
      .put_ec_in_tier(&k2, &payload, PutCond::if_absent(), "p2")
      .await?;
    let (s1_key, s1_orig) = break_shard(&pool, &p1_drives, &k1, 0, 0, false).await?;

    let stop = Shutdown::new();
    let mut cfg = scrub_cfg(15);
    cfg.scrub_batch = 8;
    let handle = spawn_ec_heal_loop_with_cfg(pool.clone(), &stop, cfg)?;
    let first_pass = wait_shard(&p1_drives[0], &s1_key, &s1_orig, 80, 15).await;
    assert!(first_pass);

    // Wait for initial pass settle, then reset pool 2 metadata put counters and repair only pool 1.
    sleep(Duration::from_millis(30)).await;
    for d in &p2_drives {
      d.meta_put_cnt.set(0);
    }
    let k1_b = ObjKey::parse("gv1_47/fan/p1-obj-b")?;
    pool
      .put_ec_in_tier(&k1_b, &payload, PutCond::if_absent(), "p1")
      .await?;
    let (s1b_key, s1b_orig) = break_shard(&pool, &p1_drives, &k1_b, 0, 1, true).await?;
    p1_drives[0].fail.set(true);
    pool.enqueue_repair_key(&k1_b);
    sleep(Duration::from_millis(60)).await;
    p1_drives[0].fail.set(false);
    pool.notify_recovery_sweep();
    let healed = wait_shard(&p1_drives[1], &s1b_key, &s1b_orig, 80, 15).await;
    finish_heal(&stop, handle).await?;
    assert!(healed);
    let p2_fanout: usize = p2_drives.iter().map(|d| d.meta_put_cnt.get()).sum();
    assert_eq!(
      p2_fanout, 0,
      "dirtying pool 1 must not fan out metadata puts onto clean pool 2 drives"
    );
    Ok(())
  }))
}

#[test]
fn gv1_47_deferred_queue_4096_overflow_never_drops_first_key() -> TestResult {
  Runtime::new()?.block_on(Box::pin(async {
    let meta = MemObjStore::new();
    let (cfg, drives) = make_named_4_plus_2_pool(1, "standard", "g47-cap")?;
    let pool = PoolCluster::open(meta.clone(), ClusterCfg::default(), vec![cfg.clone()]).await?;
    let payload = vec![0x4D_u8; 64];

    // Write 4105 objects with drive 5 offline so every object lacks shard 5 until healed.
    drives[5].fail.set(true);
    let mut keys = Vec::with_capacity(4105);
    for idx in 0..4105_u32 {
      let key = ObjKey::parse(&format!("gv1_47/cap/{idx:04}"))?;
      pool.put_ec(&key, &payload, PutCond::if_absent()).await?;
      keys.push(key);
    }
    let first_s5 = pool
      .inspect_ec_heal_plan(&keys[0])
      .await?
      .ok_or("missing first plan")?
      .chunks[0]
      .shard_key_li[5]
      .clone();
    let tail_s5 = pool
      .inspect_ec_heal_plan(&keys[4104])
      .await?
      .ok_or("missing tail plan")?
      .chunks[0]
      .shard_key_li[5]
      .clone();

    // Saturate the 4096 deferred queue by keeping 3 drives offline during scrub.
    drives[3].fail.set(true);
    drives[4].fail.set(true);
    let stop1 = Shutdown::new();
    let mut loop_cfg = scrub_cfg(10);
    loop_cfg.scrub_batch = 512;
    loop_cfg.drain_batch = 512;
    let h1 = spawn_ec_heal_loop_with_cfg(pool.clone(), &stop1, loop_cfg.clone())?;
    let scanned_past_cap = wait_until(160, Duration::from_millis(25), || async {
      drives[0]
        .head_log
        .borrow()
        .iter()
        .any(|k| k.contains("4096"))
    })
    .await;
    finish_heal(&stop1, h1).await?;
    assert!(scanned_past_cap, "scrub must reach beyond 4096 items");

    // Restart with all drives online: both the oldest (0000) and overflow (4104) keys must heal.
    for d in &drives {
      d.fail.set(false);
    }
    let pool2 = PoolCluster::open_existing(meta, ClusterCfg::default(), vec![cfg]).await?;
    pool2.notify_recovery_sweep();
    let stop2 = Shutdown::new();
    let h2 = spawn_ec_heal_loop_with_cfg(pool2, &stop2, loop_cfg)?;
    let both_healed = wait_until(160, Duration::from_millis(25), || async {
      drives[5].inner.get(&first_s5).await.is_ok() && drives[5].inner.get(&tail_s5).await.is_ok()
    })
    .await;
    finish_heal(&stop2, h2).await?;
    assert!(
      both_healed,
      "oldest key 0000 and overflow key 4104 must both recover without silent drop"
    );
    Ok(())
  }))
}
