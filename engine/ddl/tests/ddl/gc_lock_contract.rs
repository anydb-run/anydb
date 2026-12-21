//! DDL GC lock-resolution integration with durable `SYS_GC_LEASE` fencing.

use anydb_base::{KeyspaceSlot, LeaseOwnerId, TimeoutBudget};
use anydb_catalog::{Catalog, SYS_GC_LEASE, table_prefix_with};
use anydb_ddl::{Error as DdlError, GcAdvance, GcQueue, GcRoute, GcRun, GcTarget, table_range};
use anydb_kv::{ConfirmedEnd, GcBound, GcCoordinator, GcLeaseStamp, GcLockCfg, KvError};
use anydb_kv_mock::MockCluster;
use anydb_kv_proto::kvrpcpb;
use hio::MockRuntime;

use super::common::{
  TestResult, abort_token, backend, drain_run, gc_run, table_gc_task, test_stamp,
};

#[test]
fn ddl_gc_without_lease_row_is_rejected() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let kv = backend(&cluster)?;
    let coordinator = GcCoordinator::new(&codec, 1);
    let abort = abort_token();
    let mut queue = GcQueue::new();
    let stamp = test_stamp(codec.id().get());
    let err = queue
      .advance_and_drain(&coordinator, &cluster, &kv, gc_run(stamp, &abort))
      .await
      .err()
      .ok_or("GC without a SYS_GC_LEASE row must be rejected")?;
    assert!(
      matches!(&err, DdlError::Kv(KvError::RegionError(msg)) if msg.contains("lease lost")),
      "unexpected missing-lease error: {err}"
    );
    Ok(())
  })
}

#[test]
fn ddl_gc_lock_progress_rejects_oversize_decode() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let ks = codec.id().get();
    let kv = backend(&cluster)?;
    let budget = TimeoutBudget::empty();
    let mut key = table_prefix_with(SYS_GC_LEASE, 1 + 4);
    key.push(b'p');
    key.extend_from_slice(&ks.to_be_bytes());
    let physical = codec.pack_key(&key);

    let mut hdr = Vec::new();
    hdr.push(1_u8);
    hdr.extend_from_slice(&ks.to_be_bytes());
    hdr.extend_from_slice(&1_u64.to_be_bytes());
    hdr.extend_from_slice(&[0_u8; 16]);
    hdr.extend_from_slice(&10_u64.to_be_bytes());
    hdr.extend_from_slice(&9_u64.to_be_bytes());

    let mut oversize = hdr.clone();
    oversize.extend_from_slice(&u32::MAX.to_be_bytes());
    let ts = cluster.tso_one();
    cluster.commit_write(vec![(physical.clone(), Some(oversize))], ts, ts, 0);
    let err = GcQueue::load_lock_progress(&kv, ks, budget)
      .await
      .expect_err("oversize range length must fail decoding");
    assert!(
      matches!(err, DdlError::Kv(KvError::RegionError(_))),
      "{err}"
    );

    let mut sentinel = hdr;
    sentinel.extend_from_slice(&0_u32.to_be_bytes());
    sentinel.extend_from_slice(&0_u32.to_be_bytes());
    sentinel.push(0);
    sentinel.extend_from_slice(&u64::MAX.to_be_bytes());
    for _ in 0..4 {
      sentinel.extend_from_slice(&0_u64.to_be_bytes());
    }
    let ts = cluster.tso_one();
    cluster.commit_write(vec![(physical, Some(sentinel))], ts, ts, 0);
    let err = GcQueue::load_lock_progress(&kv, ks, budget)
      .await
      .expect_err("overflow sentinel must fail decoding");
    assert!(
      matches!(err, DdlError::Kv(KvError::RegionError(_))),
      "{err}"
    );
    Ok(())
  })
}

#[test]
fn ddl_gc_lease_fences_stale_epoch_and_persists_progress_and_proof() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let ks = codec.id().get();
    let kv = backend(&cluster)?;
    let catalog = Catalog::new(kv.clone())?;
    let budget = TimeoutBudget::empty();
    let abort = abort_token();

    let (table_start, _table_end) = table_range(1024);
    let mut k1 = table_start.clone();
    k1.extend_from_slice(b"aaaa");
    let mut k2 = table_start;
    k2.extend_from_slice(b"zzzz");
    let r2 = cluster
      .split_region(&codec.pack_key(&k2))
      .ok_or("split region failed")?;

    kv.seed_lock(&k1, &k1, 140, 0, kvrpcpb::Op::Put);
    kv.seed_lock(&k2, &k2, 145, 0, kvrpcpb::Op::Put);
    kv.seed_lock(&k2, &k2, 150, 0, kvrpcpb::Op::Put);

    let owner_a = LeaseOwnerId::new([0xAA_u8; 16]);
    let lease_a = catalog
      .acquire_gc_lease(ks, owner_a, 0, 5_000, budget)
      .await?
      .ok_or("initial lease must succeed")?;
    assert_eq!(lease_a.lease_epoch, 1);
    let stamp_a = GcLeaseStamp {
      keyspace_id: ks,
      owner_id: owner_a.get(),
      lease_epoch: lease_a.lease_epoch,
    };

    let target = GcTarget {
      slot: KeyspaceSlot::Sys,
      backend: &kv,
      coordinator: GcCoordinator::new(&codec, 1),
    };
    let mut queue_a = GcQueue::new();

    // Fail on the second region so progress is saved cleanly up to region 1 without a proof.
    cluster.inject_scan_lock_region_error(r2, KvError::RegionError("region 2 unreachable"));
    let err = queue_a
      .advance_and_resolve_with_lease(
        &target,
        &cluster,
        GcLockCfg {
          region_concurrency: 1,
          ..GcLockCfg::default()
        },
        GcRun {
          policy: GcAdvance {
            stamp: stamp_a,
            candidate: 150,
            ttl: 60,
          },
          budget,
          abort: &abort,
        },
      )
      .await;
    assert!(err.is_err());
    assert_eq!(cluster.txn_safe_point(ks), 150);
    assert_eq!(cluster.gc_safe_point(ks), 0);
    assert!(
      GcQueue::load_lock_proof(&kv, ks, budget).await?.is_none(),
      "failure must never emit durable completion proof"
    );
    let progress = GcQueue::load_lock_progress(&kv, ks, budget)
      .await?
      .ok_or("durable progress must exist in SYS_GC_LEASE")?;
    assert_eq!(progress.lease_epoch, 1);
    assert!(matches!(progress.confirmed_end, ConfirmedEnd::Key(_)));
    assert_eq!(progress.max_version, 149);

    // Expire owner_a's lease and let owner_b take over SYS_GC_LEASE with lease_epoch = 2.
    cluster.advance_physical_ms(10_000);
    let owner_b = LeaseOwnerId::new([0xBB_u8; 16]);
    let lease_b = catalog
      .acquire_gc_lease(ks, owner_b, lease_a.lease_epoch, 10_000, budget)
      .await?
      .ok_or("takeover lease must succeed after expiry")?;
    assert_eq!(lease_b.lease_epoch, 2);
    let stamp_b = GcLeaseStamp {
      keyspace_id: ks,
      owner_id: owner_b.get(),
      lease_epoch: lease_b.lease_epoch,
    };

    // Old worker (lease_a) is rejected immediately by CatalogGcLeaseGuard / SYS_GC_LEASE fence.
    let stale = queue_a
      .resolve_locks_with_lease(
        &target,
        150,
        GcLockCfg::default(),
        drain_run(stamp_a, &abort),
      )
      .await;
    assert!(stale.is_err(), "stale SYS_GC_LEASE epoch must fail");
    assert!(GcQueue::load_lock_proof(&kv, ks, budget).await?.is_none());

    // The composite advance+resolve path must also fence before advance_txn.
    let stale_advance = queue_a
      .advance_and_resolve_with_lease(
        &target,
        &cluster,
        GcLockCfg::default(),
        GcRun {
          policy: GcAdvance {
            stamp: stamp_a,
            candidate: 200,
            ttl: 60,
          },
          budget,
          abort: &abort,
        },
      )
      .await;
    assert!(
      stale_advance.is_err(),
      "stale SYS_GC_LEASE epoch must not advance txn_safe_point"
    );
    assert_eq!(cluster.txn_safe_point(ks), 150);
    assert_eq!(cluster.gc_safe_point(ks), 0);

    // New worker (lease_b) crashes/restarts, resumes unconfirmed region, completes proof.
    let mut queue_b = GcQueue::new();
    let proof = queue_b
      .resolve_locks_with_lease(
        &target,
        150,
        GcLockCfg {
          region_concurrency: 1,
          ..GcLockCfg::default()
        },
        drain_run(stamp_b, &abort),
      )
      .await?
      .ok_or("active lease holder must produce completion proof")?;
    assert!(proof.authorizes(ks, lease_b.lease_epoch, 150));
    assert!(!proof.authorizes(ks, lease_a.lease_epoch, 150));
    assert_eq!(queue_b.last_txn_safe_point(), 150);
    assert_eq!(queue_b.last_safe_point(), 0);
    assert_eq!(cluster.gc_safe_point(ks), 0);

    let persisted = GcQueue::load_lock_proof(&kv, ks, budget)
      .await?
      .ok_or("durable completion proof must be persisted")?;
    assert_eq!(persisted, proof);
    assert!(persisted.is_complete());

    // Locks 140 and 145 resolved; lock 150 >= actual_txn_safe_point stays intact.
    let remaining = cluster.lock_ts_li(codec.prefix());
    assert_eq!(remaining.len(), 1);
    assert_eq!(remaining[0].1, 150);

    // Phase 2 (r5k5): stale epoch 1 cannot advance physical gc_safe_point, while
    // active epoch 2 survives commit-ack-lost timeout and re-enters idempotently.
    assert!(
      queue_a
        .advance_gc_with_lease(&target, &cluster, &proof, drain_run(stamp_a, &abort))
        .await
        .is_err(),
      "stale lease_a must not advance physical gc_safe_point"
    );
    assert_eq!(cluster.gc_safe_point(ks), 0);

    cluster.inject_gc_advance_ack_lost(Some(ks));
    let ack_err = queue_b
      .advance_gc_with_lease(&target, &cluster, &proof, drain_run(stamp_b, &abort))
      .await
      .expect_err("lost commit ack must surface as timeout");
    assert!(matches!(ack_err, DdlError::Kv(err) if err.timeout_kind().is_some()));
    assert_eq!(cluster.gc_safe_point(ks), 150);

    let bound_b = queue_b
      .advance_gc_with_lease(&target, &cluster, &proof, drain_run(stamp_b, &abort))
      .await?;
    assert_eq!(bound_b.gc_safe_point, 150);
    assert_eq!(queue_b.last_safe_point(), 150);
    Ok(())
  })
}

#[test]
fn ddl_gc_stale_lease_holder_cannot_impersonate_new_holder() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let ks = codec.id().get();
    let kv = backend(&cluster)?;
    let catalog = Catalog::new(kv.clone())?;
    let budget = TimeoutBudget::empty();
    let abort = abort_token();

    let owner_a = LeaseOwnerId::new([0xAA_u8; 16]);
    let owner_b = LeaseOwnerId::new([0xBB_u8; 16]);
    let lease_a = catalog
      .acquire_gc_lease(ks, owner_a, 0, 5_000, budget)
      .await?
      .ok_or("initial GC lease must succeed")?;
    assert_eq!(lease_a.lease_epoch, 1);
    let stamp_a = GcLeaseStamp {
      keyspace_id: ks,
      owner_id: owner_a.get(),
      lease_epoch: lease_a.lease_epoch,
    };

    let (table_start, _table_end) = table_range(1024);
    let mut k1 = table_start;
    k1.extend_from_slice(b"aaaa");
    kv.seed_lock(&k1, &k1, 140, 0, kvrpcpb::Op::Put);
    let (task_start, task_end) = table_range(2048);
    let mut write_li = Vec::with_capacity(1_025);
    for offset in 0..1_025_u32 {
      let mut key = task_start.clone();
      key.extend_from_slice(&offset.to_be_bytes());
      write_li.push((codec.pack_key(&key), Some(vec![1_u8])));
    }
    let write_ts = cluster.tso_one();
    cluster.commit_write(write_li, write_ts, write_ts, 0);

    // Node A stalls past the lease TTL; node B legally takes over epoch 2.
    cluster.advance_physical_ms(10_000);
    let lease_b = catalog
      .acquire_gc_lease(ks, owner_b, lease_a.lease_epoch, 10_000, budget)
      .await?
      .ok_or("expired GC lease must be taken over")?;
    assert_eq!(lease_b.lease_epoch, 2);
    let stamp_b = GcLeaseStamp {
      keyspace_id: ks,
      owner_id: owner_b.get(),
      lease_epoch: lease_b.lease_epoch,
    };

    let coordinator = GcCoordinator::new(&codec, 1);
    let mut queue_a = GcQueue::new();
    queue_a
      .persist(&kv, &table_gc_task(1, 2048, 100), budget)
      .await?;
    let stale = queue_a
      .advance_and_drain(&coordinator, &cluster, &kv, gc_run(stamp_a, &abort))
      .await;
    assert!(
      stale.is_err(),
      "stale lease holder must not advance after epoch takeover"
    );
    assert_eq!(cluster.txn_safe_point(ks), 0);
    assert_eq!(cluster.gc_safe_point(ks), 0);
    assert!(
      GcQueue::load_lock_progress(&kv, ks, budget)
        .await?
        .is_none()
    );
    assert!(GcQueue::load_lock_proof(&kv, ks, budget).await?.is_none());
    assert_eq!(cluster.lock_ts_li(codec.prefix()).len(), 1);
    assert!(cluster.destroy_li().is_empty());
    assert_eq!(queue_a.pending_li(&kv, budget).await?.len(), 1);

    let stale_drain = queue_a
      .drain_routed(
        GcRoute {
          target_li: &[],
          pd: &cluster,
        },
        &coordinator,
        &kv,
        GcBound {
          txn_safe_point: 200,
          gc_safe_point: 200,
        },
        drain_run(stamp_a, &abort),
      )
      .await;
    assert!(
      stale_drain.is_err(),
      "stale lease holder must not drain ranges after epoch takeover"
    );
    assert!(cluster.destroy_li().is_empty());
    assert_eq!(queue_a.pending_li(&kv, budget).await?.len(), 1);

    // The current holder B advances both safe points, resolves the lock and
    // reclaims the queued interval.
    let mut queue_b = GcQueue::new();
    queue_b
      .advance_and_drain(&coordinator, &cluster, &kv, gc_run(stamp_b, &abort))
      .await?;
    let txn_safe_point = cluster.txn_safe_point(ks);
    assert!(txn_safe_point > 140);
    assert_eq!(cluster.gc_safe_point(ks), txn_safe_point);
    assert!(GcQueue::load_lock_proof(&kv, ks, budget).await?.is_some());
    assert!(cluster.lock_ts_li(codec.prefix()).is_empty());
    assert_eq!(
      cluster.destroy_li(),
      vec![(codec.pack_key(&task_start), codec.pack_key(&task_end))]
    );
    assert!(queue_b.pending_li(&kv, budget).await?.is_empty());
    Ok(())
  })
}
