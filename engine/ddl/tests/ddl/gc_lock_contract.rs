//! Durable `SYS_GC_LEASE` fencing tests for GC safe-point advancement and drain.

use anydb_base::{LeaseOwnerId, TimeoutBudget};
use anydb_catalog::Catalog;
use anydb_ddl::{Error as DdlError, GcBound, GcLeaseStamp, GcQueue, GcRoute, table_range};
use hio::MockRuntime;

use super::common::{
  TestCluster, TestResult, abort_token, backend, drain_run, gc_run, table_gc_task, test_stamp,
};

#[test]
fn ddl_gc_without_lease_row_is_rejected() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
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
  })
}

#[test]
fn ddl_gc_stale_lease_holder_cannot_impersonate_new_holder() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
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
  })
}
