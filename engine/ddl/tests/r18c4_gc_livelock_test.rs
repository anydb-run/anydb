//! Batched GC lock checkpointing and cross-tick `txn_safe_point` retention
//! tests (r18c4).

use std::{
  cell::{Cell, RefCell},
  error,
};

use anydb_base::{KeyspaceSlot, LeaseOwnerId, TimeoutBudget};
use anydb_catalog::Catalog;
use anydb_ddl::{GcAdvance, GcQueue, GcRun, GcTarget, table_range};
use anydb_kv::{
  GcCoordinator, GcLeaseGuard, GcLeaseStamp, GcLockCfg, GcLockProgress, GcLockProof, GcLockStore,
  GcResolveReq, KvError, KvResult,
};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use hio::{MockRuntime, sync::AbortSource};

type TestResult = Result<(), Box<dyn error::Error>>;

struct CountingGuard {
  verify_cnt: Cell<usize>,
}

impl CountingGuard {
  fn new() -> Self {
    Self {
      verify_cnt: Cell::new(0),
    }
  }
}

impl GcLeaseGuard for CountingGuard {
  async fn verify_lease(&self, _stamp: GcLeaseStamp, _budget: TimeoutBudget) -> KvResult<bool> {
    self.verify_cnt.set(self.verify_cnt.get() + 1);
    Ok(true)
  }
}

struct CountingStore {
  progress: RefCell<Option<GcLockProgress>>,
  proof: RefCell<Option<GcLockProof>>,
  save_progress_cnt: Cell<usize>,
  save_proof_cnt: Cell<usize>,
}

impl CountingStore {
  fn new() -> Self {
    Self {
      progress: RefCell::new(None),
      proof: RefCell::new(None),
      save_progress_cnt: Cell::new(0),
      save_proof_cnt: Cell::new(0),
    }
  }
}

impl GcLockStore for CountingStore {
  async fn load_progress(&self, _keyspace_id: u32) -> KvResult<Option<GcLockProgress>> {
    Ok(self.progress.borrow().clone())
  }

  async fn save_progress(&self, progress: &GcLockProgress) -> KvResult<()> {
    self.save_progress_cnt.set(self.save_progress_cnt.get() + 1);
    *self.progress.borrow_mut() = Some(progress.clone());
    Ok(())
  }

  async fn save_proof(&self, proof: &GcLockProof) -> KvResult<()> {
    self.save_proof_cnt.set(self.save_proof_cnt.get() + 1);
    *self.proof.borrow_mut() = Some(proof.clone());
    Ok(())
  }

  async fn load_proof(&self, _keyspace_id: u32) -> KvResult<Option<GcLockProof>> {
    Ok(self.proof.borrow().clone())
  }
}

#[test]
fn resolve_locks_batches_checkpoints_over_1024_regions() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let ks = codec.id().get();
    let kv = MockTiKvClient::new(cluster.clone(), codec.clone());

    let (table_start, _) = table_range(1024);
    for idx in 1..1_024_u32 {
      let mut split = table_start.clone();
      split.extend_from_slice(&idx.to_be_bytes());
      let _ = cluster.split_region(&codec.pack_key(&split));
    }

    let coord = GcCoordinator::new(&codec, 1);
    let guard = CountingGuard::new();
    let store = CountingStore::new();
    let abort = AbortSource::new();
    let proof = coord
      .resolve_locks_with(
        &kv,
        GcResolveReq {
          actual_txn_safe_point: 500,
          stamp: GcLeaseStamp {
            keyspace_id: ks,
            owner_id: [0x55_u8; 16],
            lease_epoch: 1,
          },
          guard: &guard,
          store: &store,
          range_start: Vec::new(),
          range_end: Vec::new(),
          cfg: GcLockCfg {
            region_concurrency: 1,
            ..GcLockCfg::default()
          },
          budget: TimeoutBudget::empty(),
          abort: Some(&abort.token()),
        },
      )
      .await?
      .ok_or("expected completion proof")?;

    assert!(proof.is_complete());
    assert!(
      proof.metric.scanned_region_cnt >= 1_024,
      "expected >= 1024 regions scanned, got {}",
      proof.metric.scanned_region_cnt
    );
    let progress_writes = store.save_progress_cnt.get();
    let verify_calls = guard.verify_cnt.get();
    assert!(
      progress_writes <= 20,
      "expected batched progress writes (<= 20, >= 50x reduction), got {progress_writes}"
    );
    assert!(
      verify_calls <= 22,
      "expected batched lease verifications (<= 22), got {verify_calls}"
    );
    assert_eq!(store.save_proof_cnt.get(), 1);
    Ok(())
  })
}

#[test]
fn resolve_and_advance_retains_inflight_txn_safe_point_across_ticks() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let ks = codec.id().get();
    let kv = MockTiKvClient::new(cluster.clone(), codec.clone());
    let catalog = Catalog::new(kv.clone())?;
    let budget = TimeoutBudget::empty();
    let abort = AbortSource::new();
    let abort_tok = abort.token();

    let (table_start, _) = table_range(2048);
    let mut split_key = table_start.clone();
    split_key.extend_from_slice(b"mmmm");
    let r2 = cluster
      .split_region(&codec.pack_key(&split_key))
      .ok_or("split region failed")?;

    // Advance TSO well past GC_LIFE_TIME_MS before acquiring the lease so
    // `GcAdvance::safe_point` is non-zero while the lease stays live across ticks.
    cluster.advance_physical_ms(900_000);
    let owner = LeaseOwnerId::new([0xAA_u8; 16]);
    let lease = catalog
      .acquire_gc_lease(ks, owner, 0, 600_000, budget)
      .await?
      .ok_or("initial GC lease must succeed")?;
    let stamp = GcLeaseStamp {
      keyspace_id: ks,
      owner_id: owner.get(),
      lease_epoch: lease.lease_epoch,
    };

    let coord = GcCoordinator::new(&codec, 1);
    let target = GcTarget {
      slot: KeyspaceSlot::Sys,
      backend: &kv,
      coordinator: GcCoordinator::new(&codec, 1),
    };
    let mut queue = GcQueue::new();

    let first_tso = cluster.tso_one();
    let expected_first_sp = GcAdvance {
      stamp,
      candidate: first_tso,
      ttl: 60,
    }
    .safe_point(first_tso, None);
    assert!(expected_first_sp > 0);

    // Fail on region 2 so tick 1 checkpoints region 1 with `txn_safe_point = expected_first_sp`.
    cluster.inject_scan_lock_region_error(r2, KvError::RegionError("transient split"));
    let first_err = queue
      .advance_and_drain(
        &coord,
        &cluster,
        &kv,
        GcRun {
          policy: GcAdvance {
            stamp,
            candidate: first_tso,
            ttl: 60,
          },
          budget,
          abort: &abort_tok,
        },
      )
      .await;
    assert!(first_err.is_err());
    let saved = GcQueue::load_lock_progress(&kv, ks, budget)
      .await?
      .ok_or("expected durable progress after partial failure")?;
    let inflight_sp = saved.txn_safe_point;
    assert!(inflight_sp > 0);
    assert_eq!(cluster.gc_safe_point(ks), 0);

    // Move wall clock forward so the next tick gets a strictly higher `txn_safe_point`.
    // The injected scan-lock error on `r2` is one-shot and already consumed.
    cluster.advance_physical_ms(120_000);
    let second_tso = cluster.tso_one();

    // Tick 2 must retain `inflight_sp`, complete the proof for it, and advance
    // `gc_safe_point` to `inflight_sp` (instead of dropping progress and restarting).
    let _ = queue
      .advance_and_drain(
        &coord,
        &cluster,
        &kv,
        GcRun {
          policy: GcAdvance {
            stamp,
            candidate: second_tso,
            ttl: 60,
          },
          budget,
          abort: &abort_tok,
        },
      )
      .await?;
    assert_eq!(cluster.gc_safe_point(ks), inflight_sp);
    let proof = GcQueue::load_lock_proof(&kv, ks, budget)
      .await?
      .ok_or("expected completion proof for retained txn_safe_point")?;
    assert_eq!(proof.txn_safe_point, inflight_sp);

    // Tick 3 starts a fresh round and advances `gc_safe_point` past `inflight_sp`.
    cluster.advance_physical_ms(60_000);
    let third_tso = cluster.tso_one();
    let _ = target;
    let _ = queue
      .advance_and_drain(
        &coord,
        &cluster,
        &kv,
        GcRun {
          policy: GcAdvance {
            stamp,
            candidate: third_tso,
            ttl: 60,
          },
          budget,
          abort: &abort_tok,
        },
      )
      .await?;
    assert!(
      cluster.gc_safe_point(ks) > inflight_sp,
      "expected gc_safe_point to move forward past {inflight_sp}, got {}",
      cluster.gc_safe_point(ks)
    );
    Ok(())
  })
}
