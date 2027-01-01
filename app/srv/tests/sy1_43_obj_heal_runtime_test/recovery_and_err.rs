//! Degraded recovery, multi-chunk defer, and structured `ObjErr` classification tests for SY1_43/SY1_44.

use core::time::Duration;

use anydb_mock_obj::MemObjStore;
use anydb_net::Shutdown;
use anydb_obj_heal::HealBudgetCfg;
use anydb_obj_pool::{ClusterCfg, PoolCluster};
use anydb_spi_obj::{DeleteCond, ObjErr, ObjKey, ObjStore, PutCond};
use anydb_srv::server::node_obj::{ObjHealLoopCfg, spawn_ec_heal_loop_with_cfg};
use hio::{Runtime, time::sleep};

use super::{
  TestResult, break_shard, c128_cfg, clear_logs, finish_heal, make_named_4_plus_2_pool,
  open_cluster, put_ec_bytes, put_ec_raw, run_stop_at, scrub_cfg, shard_eq, wait_shard, wait_until,
};

#[test]
fn sy1_43_bad_item_and_offline_drive_do_not_drop_or_stall_healthy_objects() -> TestResult {
  Runtime::new()?.block_on(Box::pin(async {
    let (pool, drives) = open_cluster().await?;
    let k_bad = ObjKey::parse("sy1_43/err/a-unrecoverable")?;
    let k_rep = ObjKey::parse("sy1_43/err/b-healthy-repair")?;
    let k_scrub = ObjKey::parse("sy1_43/err/c-healthy-scrub")?;
    let k_offline = ObjKey::parse("sy1_43/err/d-queued-offline")?;
    for k in [&k_bad, &k_rep, &k_scrub, &k_offline] {
      put_ec_bytes(&pool, k, 0x55, 32 * 1024).await?;
    }
    for idx in 0..3 {
      let _ = break_shard(&pool, &drives, &k_bad, 0, idx, false).await?;
    }
    let (s_rep, s_rep_orig) = break_shard(&pool, &drives, &k_rep, 0, 1, false).await?;
    let (s_scrub, s_scrub_orig) = break_shard(&pool, &drives, &k_scrub, 0, 2, false).await?;
    let (s_off, s_off_orig) = break_shard(&pool, &drives, &k_offline, 0, 5, false).await?;
    assert!(pool.set_drive_online("sy1-43-d5", false));
    let stop = Shutdown::new();
    let handle = spawn_ec_heal_loop_with_cfg(pool.clone(), &stop, scrub_cfg(20))?;
    pool.enqueue_repair_key(&k_bad);
    pool.enqueue_repair_key(&k_offline);
    pool.enqueue_repair_key(&k_rep);
    let healthy_ok = wait_until(50, Duration::from_millis(20), || async {
      shard_eq(&drives[1], &s_rep, &s_rep_orig).await
        && shard_eq(&drives[2], &s_scrub, &s_scrub_orig).await
        && pool.pending_repair_cnt() == 0
    })
    .await;
    assert!(healthy_ok, "bad/offline drive must not stall healthy items");

    assert!(pool.set_drive_online("sy1-43-d5", true));
    let off_healed = wait_shard(&drives[5], &s_off, &s_off_orig, 50, 20).await;
    finish_heal(&stop, handle).await?;
    assert!(off_healed, "queued key deferred offline must not drop");
    Ok(())
  }))
}

#[test]
fn sy1_43_multi_partition_degraded_catchup_priority_and_stop_resume() -> TestResult {
  Runtime::new()?.block_on(Box::pin(async {
    let meta = MemObjStore::new();
    let (cfg1, p1_drives) = make_named_4_plus_2_pool(1, "p1", "mp1")?;
    let (cfg2, p2_drives) = make_named_4_plus_2_pool(2, "p2", "mp2")?;
    let pools = vec![cfg1.clone(), cfg2.clone()];
    let pool = PoolCluster::open(meta.clone(), ClusterCfg::default(), pools.clone()).await?;
    let payload = vec![0x6D_u8; 32 * 1024];
    for (name, tier) in [
      ("sy1_43/mp/00-p1-first", "p1"),
      ("sy1_43/mp/01-p2-head", "p2"),
      ("sy1_43/mp/02-p1-f1", "p1"),
      ("sy1_43/mp/02-p1-f2", "p1"),
      ("sy1_43/mp/03-p1-f3", "p1"),
      ("sy1_43/mp/04-p1-anchor", "p1"),
      ("sy1_43/mp/05-p1-tail", "p1"),
      ("sy1_43/mp/06-p2-trip", "p2"),
    ] {
      pool
        .put_ec_in_tier(&ObjKey::parse(name)?, &payload, PutCond::if_absent(), tier)
        .await?;
    }

    // Loop 1: scrub [00..04] cleanly so global_cursor=04-p1-anchor and part_p2.last_key=01-p2-head.
    let mut c6 = scrub_cfg(10);
    c6.scrub_batch = 6;
    let _ = run_stop_at(pool, &p1_drives[0], "05-p1-tail", c6.clone(), None).await?;

    // Loop 2 (prep): fail 06-p2-trip in repair queue to mark Pool 2 degraded while cursor stays at 01-p2-head.
    let pool_prep =
      PoolCluster::open_existing(meta.clone(), ClusterCfg::default(), pools.clone()).await?;
    p2_drives[5].fail.set(true);
    pool_prep.enqueue_repair_key(&ObjKey::parse("sy1_43/mp/06-p2-trip")?);
    let _ = run_stop_at(pool_prep, &p2_drives[0], "06-p2-trip", c6, None).await?;
    p2_drives[5].fail.set(false);

    // Drop state on Pool 1 drives to prove multi-pool load_persisted_state probes Pool 2 as well.
    let skey = ObjKey::parse("sys/heal/scrub_cursor/v1")?;
    for d in &p1_drives {
      let _ = d.inner.delete(&skey, DeleteCond::any()).await;
    }

    let k_a = ObjKey::parse("sy1_43/mp/03-p2-catch-a")?;
    let k_b = ObjKey::parse("sy1_43/mp/03-p2-catch-b")?;
    let k_tail = ObjKey::parse("sy1_43/mp/05-p1-tail")?;
    let pool2 =
      PoolCluster::open_existing(meta.clone(), ClusterCfg::default(), pools.clone()).await?;
    pool2
      .put_ec_in_tier(&k_a, &payload, PutCond::if_absent(), "p2")
      .await?;
    pool2
      .put_ec_in_tier(&k_b, &payload, PutCond::if_absent(), "p2")
      .await?;
    let (sa_key, sa_orig) = break_shard(&pool2, &p2_drives, &k_a, 0, 1, false).await?;
    let (sb_key, sb_orig) = break_shard(&pool2, &p2_drives, &k_b, 0, 1, false).await?;
    let (st_key, st_orig) = break_shard(&pool2, &p1_drives, &k_tail, 0, 0, false).await?;
    clear_logs(&p1_drives);
    clear_logs(&p2_drives);

    // Loop 3 (scrub_batch=2): crosses Pool-1-only page [02-p1-f1, 02-p1-f2], heals k_a, then stops mid-catchup on k_b.
    let mut c2 = scrub_cfg(10);
    c2.scrub_batch = 2;
    let _ = run_stop_at(pool2, &p2_drives[0], "03-p2-catch-b", c2.clone(), None).await?;
    assert!(shard_eq(&p2_drives[1], &sa_key, &sa_orig).await);
    assert!(
      !p1_drives[0]
        .head_log
        .borrow()
        .iter()
        .any(|k| k.contains("05-p1-tail")),
      "healthy tail must wait while degraded Pool 2 catches up"
    );

    // Loop 4: resumes degraded Pool 2 catchup, heals k_b FIRST, then advances global_cursor to heal k_tail.
    let pool3 = PoolCluster::open_existing(meta, ClusterCfg::default(), pools).await?;
    let stop3 = Shutdown::new();
    let h3 = spawn_ec_heal_loop_with_cfg(pool3, &stop3, c2)?;
    let done = wait_until(80, Duration::from_millis(15), || async {
      shard_eq(&p2_drives[1], &sb_key, &sb_orig).await
        && shard_eq(&p1_drives[0], &st_key, &st_orig).await
    })
    .await;
    finish_heal(&stop3, h3).await?;
    assert!(done, "Pool 2 k_b and Pool 1 tail must both heal");
    Ok(())
  }))
}

#[test]
fn sy1_43_multi_chunk_checkpoint_preserved_across_defer() -> TestResult {
  Runtime::new()?.block_on(Box::pin(async {
    let (pool, drives) = open_cluster().await?;
    let key = ObjKey::parse("sy1_43/multi-chunk-defer")?;
    put_ec_raw(&pool, &key, 0x4B, 640 * 1024).await?;
    let (s0, s0_orig) = break_shard(&pool, &drives, &key, 0, 0, false).await?;
    let (s1, s1_orig) = break_shard(&pool, &drives, &key, 1, 0, false).await?;
    drives[0].shard_put_cnt.set(0);
    *drives[0].fail_on_head.borrow_mut() = Some(s1.as_str().to_owned());

    let stop = Shutdown::new();
    let heal_cfg = c128_cfg(Duration::from_secs(60), 128, 256);
    let handle = spawn_ec_heal_loop_with_cfg(pool.clone(), &stop, heal_cfg)?;
    pool.enqueue_repair_key(&key);

    let paused_c0 = wait_until(80, Duration::from_millis(10), || async {
      drives[0].fail.get() && shard_eq(&drives[0], &s0, &s0_orig).await
    })
    .await;
    assert!(paused_c0, "chunk 0 must complete before tripping offline");
    sleep(Duration::from_millis(30)).await;
    *drives[0].fail_on_head.borrow_mut() = None;
    drives[0].fail.set(false);
    pool.notify_recovery_sweep();

    let c1_done = wait_shard(&drives[0], &s1, &s1_orig, 80, 10).await;
    finish_heal(&stop, handle).await?;
    assert!(c1_done, "chunk 1 must complete after recovery");
    assert_eq!(drives[0].shard_put_cnt.get(), 2, "chunk 0 must not rewrite");
    Ok(())
  }))
}

#[test]
fn sy1_44_structured_obj_err_transient_classification() {
  assert!(ObjErr::QuorumUnavailable("wal quorum unreachable").is_transient_conflict());
  let err = ObjErr::UnresolvedPrepare("wal unresolved prepare pending timeout");
  assert!(err.is_transient_conflict());
  assert!(ObjErr::AlreadyExists.is_transient_conflict());
  let err = ObjErr::VersionConflict {
    expected: 1,
    actual: 2,
  };
  assert!(err.is_transient_conflict());
  assert!(!ObjErr::Backend("fatal disk failure".into()).is_transient_conflict());
  assert!(!ObjErr::NotFound.is_transient_conflict());
}

#[test]
fn ec_scrub_honors_pass_cooldown_and_mid_page_budget() -> TestResult {
  Runtime::new()?.block_on(Box::pin(async {
    let (pool, drives) = open_cluster().await?;
    for idx in 0..16_u32 {
      let key = ObjKey::parse(&format!("sy1_43/budget/obj-{idx:02}"))?;
      put_ec_bytes(&pool, &key, 0x2A, 32 * 1024).await?;
    }
    clear_logs(&drives);

    let cfg = ObjHealLoopCfg {
      scrub_interval: Duration::from_millis(5),
      pass_cooldown: Duration::from_millis(90),
      scrub_batch: 16,
      max_scrub_batch: 16,
      resolve_concurrency: 4,
      budget: HealBudgetCfg {
        max_obj_per_pass: Some(2),
        ..HealBudgetCfg::default()
      },
      ..ObjHealLoopCfg::default()
    };
    let stop = Shutdown::new();
    let handle = spawn_ec_heal_loop_with_cfg(pool, &stop, cfg)?;
    sleep(Duration::from_millis(200)).await;
    finish_heal(&stop, handle).await?;

    let scanned = drives[0].head_log.borrow().len();
    assert!(
      (2..=8).contains(&scanned),
      "expected mid-page budget + pass_cooldown to bound heads to 2..=8, got {scanned}"
    );
    Ok(())
  }))
}

#[test]
fn ec_scrub_production_cfg_bounded_and_repairs_promptly() -> TestResult {
  Runtime::new()?.block_on(Box::pin(async {
    let prod = ObjHealLoopCfg::production();
    assert!(prod.scrub_interval >= Duration::from_secs(600));
    assert!(prod.pass_cooldown >= Duration::from_millis(100));
    assert!(prod.max_scrub_batch <= 64);
    assert!(prod.resolve_concurrency <= 8);
    assert!(prod.budget.max_scan_byte_per_pass.is_some());
    assert!(prod.budget.max_dur_per_pass.is_some());
    assert!(prod.budget.max_obj_per_pass.is_some());
    assert!(prod.budget.rate_byte_per_sec.is_some());

    let (pool, drives) = open_cluster().await?;
    let key = ObjKey::parse("sy1_43/prod/reactive-repair")?;
    put_ec_bytes(&pool, &key, 0x5E, 32 * 1024).await?;
    let (skey, orig) = break_shard(&pool, &drives, &key, 0, 0, true).await?;

    let stop = Shutdown::new();
    let handle = spawn_ec_heal_loop_with_cfg(pool.clone(), &stop, prod)?;
    pool.enqueue_repair_key(&key);
    let repaired = wait_until(100, Duration::from_millis(20), || {
      shard_eq(&drives[0], &skey, &orig)
    })
    .await;
    finish_heal(&stop, handle).await?;
    assert!(
      repaired,
      "reactive repair must complete promptly under production scrub cfg"
    );
    Ok(())
  }))
}

#[test]
fn ec_scrub_progresses_when_pass_cooldown_exceeds_max_dur_per_pass() -> TestResult {
  Runtime::new()?.block_on(Box::pin(async {
    let (pool, drives) = open_cluster().await?;
    for idx in 0..6_u32 {
      let key = ObjKey::parse(&format!("sy1_43/cooldown-dur/obj-{idx:02}"))?;
      put_ec_bytes(&pool, &key, 0x3F, 32 * 1024).await?;
    }
    clear_logs(&drives);

    let cfg = ObjHealLoopCfg {
      scrub_interval: Duration::from_millis(5),
      pass_cooldown: Duration::from_millis(70),
      scrub_batch: 6,
      max_scrub_batch: 6,
      resolve_concurrency: 4,
      budget: HealBudgetCfg {
        max_dur_per_pass: Some(Duration::from_millis(15)),
        max_obj_per_pass: Some(1),
        rate_byte_per_sec: None,
        ..HealBudgetCfg::default()
      },
      ..ObjHealLoopCfg::default()
    };
    let stop = Shutdown::new();
    let handle = spawn_ec_heal_loop_with_cfg(pool, &stop, cfg)?;
    let progressed = wait_until(40, Duration::from_millis(15), || async {
      drives[0].head_log.borrow().len() >= 3
    })
    .await;
    finish_heal(&stop, handle).await?;

    let scanned = drives[0].head_log.borrow().len();
    assert!(
      progressed && (3..=6).contains(&scanned),
      "expected 3..=6 heads when pass_cooldown > max_dur_per_pass, got {scanned} \
       (progressed={progressed})"
    );
    Ok(())
  }))
}

#[test]
fn ec_scrub_honors_pass_cooldown_across_pages_without_exhausting_budget() -> TestResult {
  Runtime::new()?.block_on(Box::pin(async {
    let (pool, drives) = open_cluster().await?;
    for idx in 0..12_u32 {
      let key = ObjKey::parse(&format!("sy1_43/page-cooldown/obj-{idx:02}"))?;
      put_ec_bytes(&pool, &key, 0x4C, 32 * 1024).await?;
    }
    clear_logs(&drives);

    let cfg = ObjHealLoopCfg {
      scrub_interval: Duration::from_millis(5),
      pass_cooldown: Duration::from_millis(80),
      scrub_batch: 2,
      max_scrub_batch: 2,
      resolve_concurrency: 4,
      budget: HealBudgetCfg {
        max_obj_per_pass: Some(16),
        ..HealBudgetCfg::default()
      },
      ..ObjHealLoopCfg::default()
    };
    let stop = Shutdown::new();
    let handle = spawn_ec_heal_loop_with_cfg(pool, &stop, cfg)?;
    sleep(Duration::from_millis(200)).await;
    finish_heal(&stop, handle).await?;

    let scanned = drives[0].head_log.borrow().len();
    assert!(
      (4..=8).contains(&scanned),
      "expected non-exhausted pages to honor pass_cooldown (4..=8 heads in 200ms), got {scanned}"
    );
    Ok(())
  }))
}
