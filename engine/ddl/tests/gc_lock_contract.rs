//! DDL GC lock-resolution integration with durable `SYS_GC_LEASE` fencing.

use core::fmt;
use std::io::Error as IoError;

use anydb_base::{KeyspaceSlot, LeaseOwnerId, TimeoutBudget};
use anydb_catalog::Catalog;
use anydb_ddl::{Error as DdlError, GcAdvance, GcDrain, GcQueue, GcRun, GcTarget, table_range};
use anydb_kv::{ConfirmedEnd, GcCoordinator, GcLockCfg, KvError};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_kv_proto::kvrpcpb;
use hio::MockRuntime;
use hio_sync::{AbortSource, AbortToken};

#[derive(Debug)]
struct TestError(String);

impl fmt::Display for TestError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str(&self.0)
  }
}

impl From<&str> for TestError {
  fn from(value: &str) -> Self {
    Self(value.to_owned())
  }
}

impl From<IoError> for TestError {
  fn from(value: IoError) -> Self {
    Self(value.to_string())
  }
}

impl From<KvError> for TestError {
  fn from(value: KvError) -> Self {
    Self(value.to_string())
  }
}

impl From<anydb_catalog::Error> for TestError {
  fn from(value: anydb_catalog::Error) -> Self {
    Self(value.to_string())
  }
}

impl From<anydb_ddl::Error> for TestError {
  fn from(value: anydb_ddl::Error) -> Self {
    Self(value.to_string())
  }
}

type TestResult = Result<(), TestError>;

fn backend(cluster: &MockCluster) -> Result<MockTiKvClient, TestError> {
  Ok(MockTiKvClient::new(
    cluster.clone(),
    cluster.codec("anydb")?,
  ))
}

fn abort_token() -> AbortToken {
  let source = AbortSource::new();
  source.token()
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
        lease_a,
        GcLockCfg {
          region_concurrency: 1,
          ..GcLockCfg::default()
        },
        GcRun {
          policy: GcAdvance {
            lease_held: true,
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

    // Old worker (lease_a) is rejected immediately by CatalogGcLeaseGuard / SYS_GC_LEASE fence.
    let stale = queue_a
      .resolve_locks_with_lease(
        &target,
        lease_a,
        150,
        GcLockCfg::default(),
        GcDrain {
          lease_held: true,
          budget,
          abort: &abort,
        },
      )
      .await;
    assert!(stale.is_err(), "stale SYS_GC_LEASE epoch must fail");
    assert!(GcQueue::load_lock_proof(&kv, ks, budget).await?.is_none());

    // New worker (lease_b) crashes/restarts, resumes unconfirmed region, completes proof.
    let mut queue_b = GcQueue::new();
    let proof = queue_b
      .resolve_locks_with_lease(
        &target,
        lease_b,
        150,
        GcLockCfg {
          region_concurrency: 1,
          ..GcLockCfg::default()
        },
        GcDrain {
          lease_held: true,
          budget,
          abort: &abort,
        },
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
        .advance_gc_with_lease(
          &target,
          &cluster,
          lease_a,
          &proof,
          GcDrain {
            lease_held: true,
            budget,
            abort: &abort,
          },
        )
        .await
        .is_err(),
      "stale lease_a must not advance physical gc_safe_point"
    );
    assert_eq!(cluster.gc_safe_point(ks), 0);

    cluster.inject_gc_advance_ack_lost(Some(ks));
    let ack_err = queue_b
      .advance_gc_with_lease(
        &target,
        &cluster,
        lease_b,
        &proof,
        GcDrain {
          lease_held: true,
          budget,
          abort: &abort,
        },
      )
      .await
      .expect_err("lost commit ack must surface as timeout");
    assert!(matches!(ack_err, DdlError::Kv(err) if err.timeout_kind().is_some()));
    assert_eq!(cluster.gc_safe_point(ks), 150);

    let bound_b = queue_b
      .advance_gc_with_lease(
        &target,
        &cluster,
        lease_b,
        &proof,
        GcDrain {
          lease_held: true,
          budget,
          abort: &abort,
        },
      )
      .await?;
    assert_eq!(bound_b.gc_safe_point, 150);
    assert_eq!(queue_b.last_safe_point(), 150);
    Ok::<(), TestError>(())
  })?;
  Ok(())
}
