//! Regression tests for W1-A pool batch:
//! `GV6_02` (`mutate_topo_persisted` rejects stale local generation),
//! `GV6_17` (corrupt GC handoff skipped & counted without aborting commits/replay),
//! `GV6_18` (`release_staged_orphan` bounds to `DropGcQueue` without unbounded retain),
//! `GV6_46` (bounded sliding-window EC write pipeline & `LocalShardPool`),
//! `GV6_47` (`sys/pool/idx/` reverse index scan & capacity/latency-aware placement),
//! `GV6_49` (4-state `DriveHealth`, `ShardReadCost`, `2*P95` range hedge & sticky repair),
//! and `GV6_77` (multi-node `mrf_cnt` resync & batched `read_page` repair queue reload).

#[path = "gv6_pool_regressions_test/support.rs"]
mod support;

use core::{error::Error, future::Future, time::Duration};
use std::{cell::Cell, rc::Rc, time::Instant};

use anydb_mock_obj::MemObjStore;
use anydb_obj_pool::{
  ClusterCfg, DEFAULT_HOT_CHUNK_BYTE, DriveHealth, DriveRecoveryClass, DriveSpec, ErasureSetCfg,
  HealthCfg, PoolCfg, PoolCluster, PoolErr, ShardReadCost,
};
use anydb_spi_obj::{
  CodecKind, DeleteCond, ListPageReq, ObjKey, ObjStore, ObjStreamStore, PutCond, RangeSpec,
  ReadPageReq, StreamPutInit,
};
use anydb_spi_type::{PoolId, SetId};
use ec_stripe::EcProfile;
use hio::{Either, Runtime, select, time::sleep};

use self::support::{ControlledMeta, InstrumentedDrive};

type TestResult<T = ()> = Result<T, Box<dyn Error>>;

fn run_test<F: Future<Output = TestResult>>(fut: F) -> TestResult {
  Runtime::new()?.block_on(Box::pin(fut))
}

fn k(raw: &str) -> TestResult<ObjKey> {
  Ok(ObjKey::parse(raw)?)
}

fn raw_absent() -> PutCond {
  PutCond::if_absent().with_codec(CodecKind::Raw)
}

fn raw_over() -> PutCond {
  PutCond::overwrite().with_codec(CodecKind::Raw)
}

fn make_4p2_pool<B: Clone>(
  pool_id: u32,
  prefix: &str,
  drives: &[B],
  weight: u32,
) -> TestResult<PoolCfg<B>> {
  let specs = drives
    .iter()
    .enumerate()
    .map(|(idx, drv)| DriveSpec::new(format!("{prefix}-d{idx}"), drv.clone()))
    .collect();
  Ok(PoolCfg::new(
    PoolId(pool_id),
    EcProfile::new(4, 2, 256)?,
    weight,
    vec![ErasureSetCfg {
      set_id: SetId(0),
      drive_li: specs,
    }],
  ))
}

#[test]
fn gv6_02_stale_persisted_topo_rejects_local_mutation() -> TestResult {
  run_test(async {
    let meta = MemObjStore::new();
    let drives_a: Vec<MemObjStore> = (0..6).map(|_| MemObjStore::new()).collect();
    let drives_b: Vec<MemObjStore> = (0..6).map(|_| MemObjStore::new()).collect();
    let cfg1 = make_4p2_pool(1, "gv6-02-a", &drives_a, 100)?;
    let cfg2 = make_4p2_pool(2, "gv6-02-b", &drives_b, 100)?;

    let node_a = PoolCluster::open(meta.clone(), ClusterCfg::default(), vec![cfg1.clone()]).await?;
    let node_b = PoolCluster::open(meta.clone(), ClusterCfg::default(), vec![cfg1]).await?;
    let ticket = node_b.preflight_expand(cfg2)?;
    let new_gen = node_b.commit_expand_persisted(ticket).await?;
    assert!(new_gen > node_a.generation());

    // Node A has stale `mem_gen` and must reject topology mutations with `StaleTicket`.
    let before_gen = node_a.generation();
    assert!(matches!(
      node_a.drain_pool_persisted(PoolId(1)).await,
      Err(PoolErr::StaleTicket)
    ));
    assert!(matches!(
      node_a.set_pool_weight_persisted(PoolId(1), 50).await,
      Err(PoolErr::StaleTicket)
    ));
    assert!(matches!(
      node_a
        .set_drive_online_persisted("gv6-02-a-d0", false)
        .await,
      Err(PoolErr::StaleTicket)
    ));
    assert_eq!(node_a.generation(), before_gen);
    Ok(())
  })
}

#[test]
fn gv6_17_corrupt_gc_handoff_skipped_and_counted_without_abort() -> TestResult {
  run_test(async {
    let meta = MemObjStore::new();
    let drives: Vec<MemObjStore> = (0..6).map(|_| MemObjStore::new()).collect();
    let cluster = PoolCluster::open(
      meta.clone(),
      ClusterCfg::default(),
      vec![make_4p2_pool(1, "gv6-17", &drives, 100)?],
    )
    .await?;

    let key = k("gv6_17/obj")?;
    let v1 = vec![0x11_u8; 32 * 1024];
    let v2 = vec![0x22_u8; 32 * 1024];
    cluster.put_ec(&key, &v1, raw_absent()).await?;

    // Inject corrupt handoff sorts before any valid handoffs under `sys/pool/handoff/`.
    let bad_global = k("sys/pool/handoff/00000000000000000000000000000000/0000000000000001")?;
    meta
      .put(&bad_global, b"corrupt-handoff-bytes", raw_absent())
      .await?;
    assert_eq!(cluster.replay_pending_gc(32).await?, 0);
    assert!(cluster.corrupt_handoff_cnt() >= 1);

    // Put a corrupt handoff under this key's own hash prefix and verify overwrite CAS still commits.
    let bad_cnt_before = cluster.corrupt_handoff_cnt();
    meta
      .put(
        &k("sys/pool/handoff/ffffffffffffffffffffffffffffffff/0000000000000001")?,
        b"corrupt",
        raw_absent(),
      )
      .await?;
    cluster.put_ec(&key, &v2, raw_over()).await?;
    assert_eq!(cluster.get_ec(&key).await?, v2);
    assert_eq!(cluster.corrupt_handoff_cnt(), bad_cnt_before);
    Ok(())
  })
}

#[test]
fn gv6_18_discard_staged_relocate_bounds_drop_gc_queue_on_failure() -> TestResult {
  run_test(async {
    let meta = ControlledMeta::new();
    let d1: Vec<MemObjStore> = (0..6).map(|_| MemObjStore::new()).collect();
    let d2: Vec<MemObjStore> = (0..6).map(|_| MemObjStore::new()).collect();
    let cluster = PoolCluster::open(
      meta.clone(),
      ClusterCfg::default(),
      vec![
        make_4p2_pool(1, "gv6-18-p1", &d1, 100)?,
        make_4p2_pool(2, "gv6-18-p2", &d2, 0)?,
      ],
    )
    .await?;

    let key = k("gv6_18/staged")?;
    let payload = vec![0x33_u8; 64 * 1024];
    cluster.put_ec(&key, &payload, raw_absent()).await?;
    cluster.set_pool_weight_persisted(PoolId(2), 100).await?;
    let staged_meta = cluster
      .stage_relocate_put(&key, &payload, raw_absent(), PoolId(1), Some(PoolId(2)))
      .await?;

    // Fail both `sys/pool/gc/` and `sys/pool/handoff/` while discarding staged object.
    meta.fail_gc_and_handoff.set(true);
    cluster
      .discard_staged_relocate(&key, staged_meta.version)
      .await?;
    assert_eq!(cluster.pending_drop_gc_cnt(), 1);

    // Once MetaStore recovers, `replay_pending_gc` drains the bounded `DropGcQueue` cleanly.
    meta.fail_gc_and_handoff.set(false);
    assert_eq!(cluster.replay_pending_gc(64).await?, 1);
    assert_eq!(cluster.pending_drop_gc_cnt(), 0);
    Ok(())
  })
}

#[test]
fn gv6_77_multinode_mrf_resync_and_batched_reload() -> TestResult {
  run_test(async {
    let meta = ControlledMeta::new();
    let drives: Vec<MemObjStore> = (0..6).map(|_| MemObjStore::new()).collect();
    let pool_cfg = make_4p2_pool(1, "gv6-77", &drives, 100)?;
    let node_a =
      PoolCluster::open(meta.clone(), ClusterCfg::default(), vec![pool_cfg.clone()]).await?;
    let node_b = PoolCluster::open(meta.clone(), ClusterCfg::default(), vec![pool_cfg]).await?;
    node_a.set_repair_mrf_cap(2);

    let k1 = k("gv6_77/k1")?;
    let k2 = k("gv6_77/k2")?;
    let k3 = k("gv6_77/k3")?;
    assert!(node_a.enqueue_repair_key_durable(&k1).await?);
    assert!(node_a.enqueue_repair_key_durable(&k2).await?);
    assert_eq!(node_a.repair_mrf_cnt(), 2);

    // Node B deletes both markers from shared MetaStore without Node A knowing locally.
    assert!(node_b.ack_repair_key(&k1).await?);
    assert!(node_b.ack_repair_key(&k2).await?);

    // Node A must resync mrf_cnt instead of hanging at local cap = 2.
    match select(
      node_a.enqueue_repair_key_durable(&k3),
      sleep(Duration::from_secs(2)),
    )
    .await
    {
      Either::Left(res) => assert!(res?),
      Either::Right(()) => return Err("node_a deadlocked on stale mrf_cnt".into()),
    }
    assert_eq!(node_a.repair_mrf_cnt(), 1);

    // PoolCluster::open already reloaded persisted repair markers via batched `read_page`.
    let reopened = PoolCluster::open(
      meta.clone(),
      ClusterCfg::default(),
      vec![make_4p2_pool(1, "gv6-77", &drives, 100)?],
    )
    .await?;
    assert_eq!(reopened.pending_repair_cnt(), 1);
    assert_eq!(reopened.drain_repair_keys(16), vec![k3.clone()]);

    // Reloading persisted repair markers on restart uses batched `read_page`, zero per-key `get`.
    meta.get_cnt.set(0);
    let loaded = reopened.load_persisted_repair_queue().await?;
    assert_eq!(loaded, 1);
    assert_eq!(
      meta.get_cnt.get(),
      0,
      "load_persisted_repair_queue must batch read_page"
    );
    Ok(())
  })
}

#[test]
fn gv6_49_four_state_health_read_cost_and_range_hedge() -> TestResult {
  run_test(async {
    let drives: Vec<InstrumentedDrive> = (0..6).map(|_| InstrumentedDrive::new()).collect();
    let cfg = ClusterCfg {
      health: HealthCfg {
        slow_threshold: Duration::from_millis(20),
        degraded_threshold: 2,
        trip_threshold: 3,
        cooldown: Duration::from_millis(25),
      },
      read_timeout: Duration::from_millis(200),
      hedge_delay: Some(Duration::from_millis(25)),
      ..ClusterCfg::default()
    };
    let cluster = PoolCluster::open(
      MemObjStore::new(),
      cfg,
      vec![make_4p2_pool(1, "gv6-49", &drives, 100)?],
    )
    .await?;

    let key = k("gv6_49/obj")?;
    let payload = vec![0x44_u8; 64 * 1024];
    cluster.put_ec(&key, &payload, raw_absent()).await?;

    // Static `ShardReadCost` prefers Local drives over Remote drives.
    cluster.set_drive_read_cost("gv6-49-d0", ShardReadCost::Remote);
    cluster.set_drive_read_cost("gv6-49-d4", ShardReadCost::Local);
    cluster.set_drive_read_cost("gv6-49-d5", ShardReadCost::Local);
    for d in &drives {
      d.get_cnt.set(0);
    }
    assert_eq!(cluster.get_ec(&key).await?, payload);
    assert_eq!(drives[4].get_cnt.get(), 1);
    assert_eq!(drives[5].get_cnt.get(), 1);
    assert_eq!(
      drives[0].get_cnt.get(),
      0,
      "Remote d0 should yield to Local d4/d5"
    );

    // Reset read costs and verify 4-state transition: Healthy -> Suspect -> CircuitOpen -> Returning -> Healthy.
    cluster.set_drive_read_cost("gv6-49-d0", ShardReadCost::Local);
    drives[0].get_delay_ms.set(35);
    assert_eq!(cluster.get_ec(&key).await?, payload);
    assert_eq!(cluster.drive_health("gv6-49-d0"), DriveHealth::Healthy);
    assert_eq!(cluster.get_ec(&key).await?, payload);
    assert_eq!(cluster.drive_health("gv6-49-d0"), DriveHealth::Suspect);
    assert_eq!(cluster.get_ec(&key).await?, payload);
    assert_eq!(cluster.drive_health("gv6-49-d0"), DriveHealth::CircuitOpen);

    drives[0].get_delay_ms.set(0);
    sleep(Duration::from_millis(35)).await;
    assert_eq!(cluster.get_ec(&key).await?, payload);
    assert_eq!(cluster.drive_health("gv6-49-d0"), DriveHealth::Returning);
    assert_eq!(
      cluster.drive_recovery_class("gv6-49-d0"),
      Some(DriveRecoveryClass::Short)
    );
    assert_eq!(cluster.get_ec(&key).await?, payload);
    assert_eq!(cluster.drive_health("gv6-49-d0"), DriveHealth::Returning);
    assert_eq!(cluster.get_ec(&key).await?, payload);
    assert_eq!(cluster.drive_health("gv6-49-d0"), DriveHealth::Healthy);

    // Sticky `ShardReadRepair`: minority corrupt shard still schedules repair on successful quorum read.
    drives[0].corrupt_reads.set(true);
    let _ = cluster.drain_repair_keys(16);
    assert_eq!(cluster.get_ec(&key).await?, payload);
    assert!(cluster.drain_repair_keys(16).contains(&key));
    drives[0].corrupt_reads.set(false);

    // `range_read_ec` with jittery data shard finishes early via adaptive parity hedge.
    drives[1].get_delay_ms.set(60);
    let t0 = Instant::now();
    let slice = cluster
      .range_read_ec(&key, RangeSpec { off: 0, len: 512 })
      .await?;
    assert_eq!(slice.as_slice(), &payload[..512]);
    assert!(t0.elapsed() < Duration::from_millis(55));
    Ok(())
  })
}

#[test]
fn gv6_46_sliding_window_put_ec_and_put_stream_overlap() -> TestResult {
  run_test(async {
    let drives: Vec<InstrumentedDrive> = (0..6).map(|_| InstrumentedDrive::new()).collect();
    let cluster = PoolCluster::open(
      MemObjStore::new(),
      ClusterCfg::default(),
      vec![make_4p2_pool(1, "gv6-46", &drives, 100)?],
    )
    .await?;

    // 4 chunks (`4 * DEFAULT_HOT_CHUNK_BYTE`) should launch multiple chunks concurrently in flight.
    let multi = vec![0x5a_u8; DEFAULT_HOT_CHUNK_BYTE * 4];
    drives[0].gate_puts_until.set(2);
    let key = k("gv6_46/window")?;
    cluster.put_ec(&key, &multi, raw_absent()).await?;
    assert!(
      drives[0].max_inflight_puts.get() >= 2,
      "expected sliding window overlap >= 2 chunks on drive 0, got {}",
      drives[0].max_inflight_puts.get()
    );
    assert_eq!(cluster.get_ec(&key).await?, multi);

    // Streaming put across multiple chunks overlapping pull + chunk write pipeline.
    let skey = k("gv6_46/stream")?;
    let pieces: Vec<Vec<u8>> = (0..6)
      .map(|i| vec![(0x70 + i) as u8; DEFAULT_HOT_CHUNK_BYTE / 2])
      .collect();
    let expected: Vec<u8> = pieces.iter().flatten().copied().collect();
    let idx = Rc::new(Cell::new(0_usize));
    let mut init = StreamPutInit::new(skey.clone(), raw_absent());
    init.chunk_byte = DEFAULT_HOT_CHUNK_BYTE / 2;
    cluster
      .put_stream(init, || {
        let i = idx.get();
        idx.set(i + 1);
        let piece = pieces.get(i).cloned();
        async move { Ok(piece) }
      })
      .await?;
    assert_eq!(cluster.get_ec(&skey).await?, expected);
    Ok(())
  })
}

#[test]
fn gv6_47_reverse_index_and_capacity_latency_aware_placement() -> TestResult {
  run_test(async {
    let meta = ControlledMeta::new();
    let d1: Vec<InstrumentedDrive> = (0..6).map(|_| InstrumentedDrive::new()).collect();
    let d2: Vec<InstrumentedDrive> = (0..6).map(|_| InstrumentedDrive::new()).collect();
    let cluster = PoolCluster::open(
      meta.clone(),
      ClusterCfg::default(),
      vec![
        make_4p2_pool(1, "gv6-47-p1", &d1, 100)?,
        make_4p2_pool(2, "gv6-47-p2", &d2, 100)?,
      ],
    )
    .await?;

    // Put 30 objects into Pool 2 (weight=100, Pool 1 weight=0) and 1 object into Pool 1.
    cluster.set_pool_weight_persisted(PoolId(1), 0).await?;
    for i in 0..30_u32 {
      cluster
        .put_ec(&k(&format!("gv6_47/p2-{i:02}"))?, b"p2-data", raw_absent())
        .await?;
    }
    cluster.set_pool_weight_persisted(PoolId(1), 100).await?;
    cluster.set_pool_weight_persisted(PoolId(2), 0).await?;
    let p1_key = k("gv6_47/p1-only")?;
    cluster.put_ec(&p1_key, b"p1-data", raw_absent()).await?;
    cluster.set_pool_weight_persisted(PoolId(2), 100).await?;

    // `list_page_in_pool(PoolId(1))` scans `sys/pool/idx/00000001/`, never `sys/pool/obj/`.
    meta.scan_prefixes.borrow_mut().clear();
    let page = cluster
      .list_page_in_pool(PoolId(1), &ListPageReq::prefix("", 16))
      .await?;
    assert_eq!(page.item_li.len(), 1);
    assert_eq!(page.item_li[0].key, p1_key);
    assert!(
      meta
        .scan_prefixes
        .borrow()
        .iter()
        .all(|p| p.starts_with("sys/pool/idx/00000001/"))
    );
    assert!(cluster.has_live_objects_in_pool(PoolId(1)).await?);
    assert!(cluster.delete_ec(&p1_key).await?);
    assert!(!cluster.has_live_objects_in_pool(PoolId(1)).await?);

    // Capacity-aware placement steers writes away from nearly-full Pool 1 to empty Pool 2.
    for ep in (0..6).map(|i| format!("gv6-47-p1-d{i}")) {
      cluster.set_drive_capacity(&ep, 1_000_000, 10_000);
    }
    for ep in (0..6).map(|i| format!("gv6-47-p2-d{i}")) {
      cluster.set_drive_capacity(&ep, 1_000_000, 1_000_000);
    }
    for i in 0..40_u32 {
      cluster
        .put_ec(&k(&format!("gv6_47/placed-{i:02}"))?, b"cap", raw_absent())
        .await?;
    }
    let p1_cnt = cluster
      .list_page_in_pool(PoolId(1), &ListPageReq::prefix("gv6_47/placed-", 64))
      .await?
      .item_li
      .len();
    let p2_cnt = cluster
      .list_page_in_pool(PoolId(2), &ListPageReq::prefix("gv6_47/placed-", 64))
      .await?
      .item_li
      .len();
    assert!(
      p2_cnt > p1_cnt * 4,
      "empty Pool 2 ({p2_cnt}) should receive overwhelmingly more writes than full Pool 1 ({p1_cnt})"
    );

    // Secondary pool-index write failure must not abort committed put_ec and must bump counter.
    meta.fail_pool_idx.set(true);
    let idx_err_key = k("gv6_47/idx-err")?;
    cluster
      .put_ec(&idx_err_key, b"ok-data", raw_absent())
      .await?;
    assert_eq!(cluster.get_ec(&idx_err_key).await?, b"ok-data");
    assert_eq!(cluster.pool_idx_err_cnt(), 1);
    meta.fail_pool_idx.set(false);

    // `KeyList` returning `InvalidArg` (e.g. PageBudget exceeded) must fall back to `meta.get`.
    meta.fail_keylist_invalid_arg.set(true);
    meta.get_cnt.set(0);
    let fallback_page = cluster
      .list_page_in_pool(PoolId(2), &ListPageReq::prefix("gv6_47/p2-", 64))
      .await?;
    assert_eq!(fallback_page.item_li.len(), 30);
    assert!(meta.get_cnt.get() >= 30);
    meta.fail_keylist_invalid_arg.set(false);

    // Large page (> ReadPageReq::MAX_ITEM = 256) chunks KeyList cleanly <= 256.
    meta.max_keylist_chunk.set(0);
    for i in 0..270_u32 {
      let idx_key = k(&format!("sys/pool/idx/00000001/bulk/{i:04}"))?;
      meta.put(&idx_key, &[0_u8; 20], raw_absent()).await?;
    }
    let cleaned = cluster
      .list_page_in_pool(PoolId(1), &ListPageReq::prefix("bulk/", 300))
      .await?;
    assert!(cleaned.item_li.is_empty());
    assert!(meta.max_keylist_chunk.get() <= ReadPageReq::MAX_ITEM);
    Ok(())
  })
}

#[test]
fn gv6_61_cluster_identity_is_csprng_and_invariant_across_expand_and_reopen() -> TestResult {
  run_test(async {
    let meta = MemObjStore::new();
    let d1: Vec<_> = (0..6).map(|_| MemObjStore::new()).collect();
    let d2: Vec<_> = (0..6).map(|_| MemObjStore::new()).collect();
    let p1 = make_4p2_pool(1, "gv6-61-p1", &d1, 1)?;
    let p2 = make_4p2_pool(2, "gv6-61-p2", &d2, 1)?;

    let empty =
      PoolCluster::<MemObjStore, _>::open(meta.clone(), ClusterCfg::default(), vec![]).await?;
    assert_eq!(empty.cluster_identity(), None);

    let cluster = PoolCluster::open(meta.clone(), ClusterCfg::default(), vec![p1.clone()]).await?;
    let id_initial = cluster
      .cluster_identity()
      .ok_or("expected non-empty cluster_identity")?;
    assert_ne!(id_initial, [0; 16]);

    // Expanding the pool topology or toggling drives must never mutate cluster_identity.
    let ticket = cluster.preflight_expand(p2.clone())?;
    let _gen = cluster.commit_expand_persisted(ticket).await?;
    assert_eq!(cluster.cluster_identity(), Some(id_initial));
    assert!(cluster.set_drive_online("gv6-61-p1-d0", false));
    assert_eq!(cluster.cluster_identity(), Some(id_initial));

    // Reopening from the same meta_store preserves the exact persisted CSPRNG UUID.
    let reopened =
      PoolCluster::open_existing(meta.clone(), ClusterCfg::default(), vec![p1, p2]).await?;
    assert_eq!(reopened.cluster_identity(), Some(id_initial));

    // A separate cluster with identical topology gets a distinct CSPRNG UUID.
    let meta_other = MemObjStore::new();
    let p1_other = make_4p2_pool(1, "gv6-61-p1", &d1, 1)?;
    let other = PoolCluster::open(meta_other, ClusterCfg::default(), vec![p1_other]).await?;
    assert_ne!(other.cluster_identity(), Some(id_initial));
    Ok(())
  })
}

#[test]
fn gv6_61_empty_open_sync_persisted_topo_loads_and_persists_cluster_uuid() -> TestResult {
  run_test(async {
    let meta = MemObjStore::new();
    let d1: Vec<_> = (0..6).map(|_| MemObjStore::new()).collect();
    let p1 = make_4p2_pool(1, "gv6-61-sync-p1", &d1, 1)?;

    // Node B boots empty (`vec![]`) before any persisted `PTOP` exists (`cluster_uuid == None`).
    let node_b =
      PoolCluster::<MemObjStore, _>::open(meta.clone(), ClusterCfg::default(), vec![]).await?;
    assert_eq!(node_b.cluster_identity(), None);

    // Cluster A initializes persisted topology and `sys/pool/cluster_id`, then Node B syncs.
    let node_a = PoolCluster::open(meta.clone(), ClusterCfg::default(), vec![p1.clone()]).await?;
    let id_a = node_a
      .cluster_identity()
      .ok_or("expected cluster_identity on node_a")?;
    let cid_key = k("sys/pool/cluster_id")?;
    let cid_blob = meta.get(&cid_key).await?.data;

    let p1_sync = p1.clone();
    let report = node_b
      .sync_persisted_topo(|_| {
        let cfg = p1_sync.clone();
        async move { Ok(cfg) }
      })
      .await?;
    assert_eq!(report.mounted_pools, 1);
    assert_eq!(node_b.cluster_identity(), Some(id_a));

    // If `sys/pool/cluster_id` is absent when a fresh `with_meta_store` node runs
    // `sync_persisted_topo`, it persists one atomically so restarts see the identical UUID.
    meta.delete(&cid_key, DeleteCond::any()).await?;
    let node_c =
      PoolCluster::<MemObjStore, _>::with_meta_store(meta.clone(), ClusterCfg::default());
    assert_eq!(node_c.cluster_identity(), None);
    let p1_sync2 = p1.clone();
    let report_c = node_c
      .sync_persisted_topo(|_| {
        let cfg = p1_sync2.clone();
        async move { Ok(cfg) }
      })
      .await?;
    assert_eq!(report_c.mounted_pools, 1);
    let id_c = node_c
      .cluster_identity()
      .ok_or("expected persisted cluster_identity after sync")?;
    let reopened = PoolCluster::open_existing(meta, ClusterCfg::default(), vec![p1]).await?;
    assert_eq!(reopened.cluster_identity(), Some(id_c));
    assert!(!cid_blob.is_empty());
    Ok(())
  })
}
