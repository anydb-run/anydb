//! Durable `SYS_GC_LEASE` fencing tests for GC safe-point advancement and drain.

use anydb_base::{LeaseOwnerId, TimeoutBudget};
use anydb_catalog::Catalog;
use anydb_cdc::Error as CdcError;
use anydb_ddl::{
  Error as DdlError, GcAdvance, GcBound, GcLeaseStamp, GcQueue, GcRoute, GcRun, GcTarget,
  KvSafePointPlane, SafePointPlane, SafePointSet, table_range,
};
use anydb_spi_type::{EngineId, KeyspaceSlot};
use hio::MockRuntime;

use super::common::{
  TestCluster, TestResult, abort_token, arm_gc_lease, backend, drain_run, gc_run, table_gc_task,
  test_stamp,
};

#[test]
fn ddl_gc_without_lease_row_is_rejected() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = TestCluster::new();
    let codec = cluster.codec("anydb")?;
    let kv = backend(&cluster)?;
    let abort = abort_token();
    let mut queue = GcQueue::new();
    let stamp = test_stamp(codec.id().get());
    let err = queue
      .advance_and_drain(&codec, &cluster, &kv, gc_run(stamp, &abort))
      .await
      .err()
      .ok_or("GC without a SYS_GC_LEASE row must be rejected")?;
    assert!(
      matches!(err, DdlError::LeaseLost),
      "unexpected missing-lease error: {err}"
    );
    Ok(())
  }))
}

#[test]
fn ddl_gc_stale_lease_holder_cannot_impersonate_new_holder() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = TestCluster::new();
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

    let (task_start, task_end) = table_range(5120);
    let mut write_li = Vec::with_capacity(1_025);
    for offset in 0..1_025_u32 {
      let mut key = task_start.clone();
      key.extend_from_slice(&offset.to_be_bytes());
      write_li.push((codec.pack_key(&key), Some(vec![1_u8])));
    }
    cluster.commit_write(write_li).await?;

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

    let mut queue_a = GcQueue::new();
    queue_a
      .persist(&codec, &kv, &table_gc_task(1, 5120, 100), budget)
      .await?;
    let stale = queue_a
      .advance_and_drain(&codec, &cluster, &kv, gc_run(stamp_a, &abort))
      .await;
    assert!(
      matches!(stale, Err(DdlError::LeaseLost)),
      "stale lease holder must not advance after epoch takeover"
    );
    assert_eq!(cluster.txn_safe_point(ks), 0);
    assert_eq!(cluster.gc_safe_point(ks), 0);
    assert!(cluster.destroy_li().is_empty());
    assert_eq!(queue_a.pending_li(&kv, budget).await?.len(), 1);

    let stale_drain = queue_a
      .drain_routed(
        GcRoute {
          target_li: &[],
          safe_point: &cluster,
        },
        &codec,
        &kv,
        GcBound {
          txn_safe_point: 200,
          gc_safe_point: 200,
        },
        drain_run(stamp_a, &abort),
      )
      .await;
    assert!(
      matches!(stale_drain, Err(DdlError::LeaseLost)),
      "stale lease holder must not drain ranges after epoch takeover"
    );
    assert!(cluster.destroy_li().is_empty());
    assert_eq!(queue_a.pending_li(&kv, budget).await?.len(), 1);

    // The current holder B advances both safe points and reclaims the queued interval.
    let mut queue_b = GcQueue::new();
    queue_b
      .advance_and_drain(&codec, &cluster, &kv, gc_run(stamp_b, &abort))
      .await?;
    let txn_safe_point = cluster.txn_safe_point(ks);
    assert!(txn_safe_point > 140);
    assert_eq!(cluster.gc_safe_point(ks), txn_safe_point);
    assert_eq!(
      cluster.destroy_li(),
      vec![(codec.pack_key(&task_start), codec.pack_key(&task_end))]
    );
    assert!(queue_b.pending_li(&kv, budget).await?.is_empty());
    Ok(())
  }))
}

#[test]
fn sy1_11_cross_core_kv_barrier_clamps_advance_and_ttl_expiry_unlocks_drain() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = TestCluster::new();
    let codec = cluster.codec("anydb")?;
    let ks = codec.id().get();
    let kv = backend(&cluster)?;
    let catalog = Catalog::new(kv.clone())?;
    let budget = TimeoutBudget::empty();
    let abort = abort_token();

    let owner = LeaseOwnerId::new([0xCC_u8; 16]);
    let lease = catalog
      .acquire_gc_lease(ks, owner, 0, 60_000, budget)
      .await?
      .ok_or("initial GC lease must succeed")?;
    let stamp = GcLeaseStamp {
      keyspace_id: ks,
      owner_id: owner.get(),
      lease_epoch: lease.lease_epoch,
    };

    let (task_start, task_end) = table_range(5125);
    let mut write_li = Vec::with_capacity(1_025);
    for offset in 0..1_025_u32 {
      let mut key = task_start.clone();
      key.extend_from_slice(&offset.to_be_bytes());
      write_li.push((codec.pack_key(&key), Some(vec![2_u8])));
    }
    cluster.commit_write(write_li).await?;

    let mut queue_core0 = GcQueue::new();
    queue_core0
      .persist(&codec, &kv, &table_gc_task(7, 5125, 150), budget)
      .await?;

    // Worker core 1 (completely isolated `SafePointSet`) pins `ts = 100` in KV.
    let sp_core1 = SafePointSet::new();
    let barrier_1 = format!("anydb_ks{ks}_pg_node_1_slot_0");
    assert_eq!(
      sp_core1
        .set_kv_barrier(&kv, (ks, &barrier_1), 100, 60, budget)
        .await?,
      100
    );

    // Core 0 runs with its own empty `SafePointSet`; KV barrier at 100 must clamp advancement.
    let sp_core0 = SafePointSet::new();
    queue_core0
      .advance_and_drain(
        &codec,
        &sp_core0,
        &kv,
        GcRun {
          policy: GcAdvance {
            stamp,
            candidate: 300,
            ttl: 60,
          },
          budget,
          abort: &abort,
        },
      )
      .await?;
    assert!(queue_core0.last_safe_point() <= 100);
    let bound_mid = sp_core0.kv_gc_bound(&kv, ks, budget).await?;
    assert!(bound_mid.txn_safe_point <= 100);
    assert!(bound_mid.gc_safe_point <= 100);
    assert!(cluster.destroy_li().is_empty());
    assert_eq!(queue_core0.pending_li(&kv, budget).await?.len(), 1);

    // A cold-started worker cannot register a barrier behind Core 0's persisted floor.
    let sp_cold = SafePointSet::new();
    let barrier_cold = format!("anydb_ks{ks}_pg_node_2_slot_0");
    let behind_res = sp_cold
      .set_kv_barrier(&kv, (ks, &barrier_cold), 50, 60, budget)
      .await;
    assert!(matches!(
      behind_res,
      Err(DdlError::Cdc(ref inner)) if matches!(**inner, CdcError::SafePointBehindFloor { .. })
    ));

    // Releasing Core 1's barrier lets Core 0 advance and drain the pending task at drop_ts = 150.
    assert!(
      sp_core1
        .delete_kv_barrier(&kv, ks, &barrier_1, budget)
        .await?
        .is_none()
    );
    queue_core0
      .advance_and_drain(
        &codec,
        &sp_core0,
        &kv,
        GcRun {
          policy: GcAdvance {
            stamp,
            candidate: 300,
            ttl: 60,
          },
          budget,
          abort: &abort,
        },
      )
      .await?;
    assert_eq!(queue_core0.last_safe_point(), 300);
    let bound_after = sp_core1.kv_gc_bound(&kv, ks, budget).await?;
    assert_eq!(bound_after.gc_safe_point, 300);
    assert_eq!(
      cluster.destroy_li(),
      vec![(codec.pack_key(&task_start), codec.pack_key(&task_end))]
    );
    assert!(queue_core0.pending_li(&kv, budget).await?.is_empty());

    // Expired KV barrier (measured against TSO physical ms) is pruned from KV and local cache.
    let barrier_ttl = format!("anydb_ks{ks}_pg_node_3_slot_0");
    assert_eq!(
      sp_core1
        .set_kv_barrier(&kv, (ks, &barrier_ttl), 320, 1, budget)
        .await?,
      320
    );
    cluster.advance_physical_ms(2_000);
    queue_core0
      .advance_and_drain(
        &codec,
        &sp_core1,
        &kv,
        GcRun {
          policy: GcAdvance {
            stamp,
            candidate: 400,
            ttl: 60,
          },
          budget,
          abort: &abort,
        },
      )
      .await?;
    assert_eq!(queue_core0.last_safe_point(), 400);
    Ok(())
  }))
}

#[test]
fn ddl_kv_safe_point_plane_syncs_watermarks_and_advances_routed_targets() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = TestCluster::new();
    let sys_codec = cluster.codec("anydb")?;
    let pg_codec = cluster.add_keyspace("anydb_pg")?;
    let sys_ks = sys_codec.id().get();
    let pg_ks = pg_codec.id().get();
    let sys_kv = backend(&cluster)?;
    let pg_kv = cluster.scoped(pg_codec.clone());
    let stamp = arm_gc_lease(&sys_kv, sys_ks).await?;
    let budget = TimeoutBudget::empty();
    let abort = abort_token();

    let plane_core0 = KvSafePointPlane::new(sys_kv.clone());
    let plane_core1 = KvSafePointPlane::new(sys_kv.clone());
    let pg_plane_core1 = KvSafePointPlane::new(pg_kv.clone());

    // Pin the PG target keyspace at 150 while allowing Sys to advance freely to 300.
    let pg_barrier = format!("anydb_ks{pg_ks}_pg_node_7_slot_0");
    assert_eq!(
      pg_plane_core1
        .set_kv_barrier(pg_ks, &pg_barrier, 150, 60, budget)
        .await?,
      150
    );

    let target_li = [
      GcTarget::new(KeyspaceSlot::Sys, sys_codec.clone(), &sys_kv),
      GcTarget::new(KeyspaceSlot::Engine(EngineId::PG), pg_codec.clone(), &pg_kv),
    ];
    let mut queue_core0 = GcQueue::new();
    queue_core0
      .advance_and_drain_routed(
        &target_li,
        &sys_codec,
        &plane_core0,
        &sys_kv,
        GcRun {
          policy: GcAdvance {
            stamp,
            candidate: 300,
            ttl: 60,
          },
          budget,
          abort: &abort,
        },
      )
      .await?;

    // Core 1 observes durable KV watermarks and synchronizes them into its local cache.
    assert_eq!(
      plane_core1.kv_gc_bound(sys_ks, budget).await?,
      GcBound {
        txn_safe_point: 300,
        gc_safe_point: 300,
      }
    );
    assert_eq!(
      plane_core1.gc_bound(sys_ks)?,
      GcBound {
        txn_safe_point: 300,
        gc_safe_point: 300,
      }
    );
    assert_eq!(
      pg_plane_core1.kv_gc_bound(pg_ks, budget).await?,
      GcBound {
        txn_safe_point: 150,
        gc_safe_point: 150,
      }
    );

    // Unregistering PG's barrier allows the next routed advance to push PG to 400.
    assert!(
      pg_plane_core1
        .delete_kv_barrier(pg_ks, &pg_barrier, budget)
        .await?
        .is_none()
    );
    queue_core0
      .advance_and_drain_routed(
        &target_li,
        &sys_codec,
        &plane_core0,
        &sys_kv,
        GcRun {
          policy: GcAdvance {
            stamp,
            candidate: 400,
            ttl: 60,
          },
          budget,
          abort: &abort,
        },
      )
      .await?;
    assert_eq!(
      pg_plane_core1.kv_gc_bound(pg_ks, budget).await?,
      GcBound {
        txn_safe_point: 400,
        gc_safe_point: 400,
      }
    );
    Ok(())
  }))
}
