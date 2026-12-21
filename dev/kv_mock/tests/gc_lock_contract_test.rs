//! End-to-end acceptance tests for PD 9 split safe-point advancement and
//! per-keyspace GC lock resolution (`r5k2`).

use std::{
  cell::Cell,
  error,
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_base::TimeoutBudget;
use anydb_kv::{
  ConfirmedEnd, GcCoordinator, GcLeaseGuard, GcLeaseStamp, GcLockCfg, GcLockProgress, GcLockProof,
  GcLockStore, GcPd, GcResolveReq, KvClient, KvError, KvResult,
};
use anydb_kv_mock::{
  MemoryGcLockStore, MockCluster, MockScanLockFault, MockScanLockFaultKind, MockTiKvClient,
};
use anydb_kv_proto::kvrpcpb;
use anydb_tuple::encode_i64;
use hio::MockRuntime;

type TestResult = Result<(), Box<dyn error::Error>>;

#[derive(Debug, Clone, Copy, Default)]
struct AllowLeaseGuard;

impl GcLeaseGuard for AllowLeaseGuard {
  async fn verify_lease(&self, _stamp: GcLeaseStamp, _budget: TimeoutBudget) -> KvResult<bool> {
    Ok(true)
  }
}

async fn resolve_locks_guarded<B: KvClient>(
  coord: &GcCoordinator,
  backend: &B,
  actual_txn_safe_point: u64,
  cfg: GcLockCfg,
  budget: TimeoutBudget,
) -> KvResult<Option<GcLockProof>> {
  let guard = AllowLeaseGuard;
  let store = MemoryGcLockStore::new();
  coord
    .resolve_locks_with(
      backend,
      GcResolveReq {
        actual_txn_safe_point,
        stamp: GcLeaseStamp {
          keyspace_id: coord.keyspace().id().get(),
          owner_id: [0_u8; 16],
          lease_epoch: 0,
        },
        guard: &guard,
        store: &store,
        range_start: Vec::new(),
        range_end: Vec::new(),
        cfg,
        budget,
        abort: None,
      },
    )
    .await
}

fn row_key(table: i64, suffix: &[u8]) -> Vec<u8> {
  let mut key = vec![b't'];
  key.extend_from_slice(&encode_i64(table));
  key.extend_from_slice(b"_r");
  key.extend_from_slice(suffix);
  key
}

#[test]
fn zero_safe_point_skips_scan_and_boundary_resolves_only_below_safe_point() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    cluster.add_keyspace("ks_alpha");
    cluster.add_keyspace("ks_beta");
    let alpha = cluster.codec("ks_alpha")?;
    let beta = cluster.codec("ks_beta")?;
    let client_a = MockTiKvClient::new(cluster.clone(), alpha.clone());
    let client_b = MockTiKvClient::new(cluster.clone(), beta.clone());
    let coord_a = GcCoordinator::new(&alpha, 1);

    // 1. actual_txn_safe_point == 0 must skip scanning and emit no proof.
    let skipped = resolve_locks_guarded(
      &coord_a,
      &client_a,
      0,
      GcLockCfg::default(),
      TimeoutBudget::empty(),
    )
    .await?;
    assert!(skipped.is_none());
    assert_eq!(cluster.scan_lock_call_cnt(), 0);
    assert_eq!(cluster.gc_safe_point(alpha.id().get()), 0);

    // 2. Boundary check at actual_txn_safe_point = 150 -> max_version = 149.
    let k149 = row_key(1024, b"a_149");
    let k150 = row_key(1024, b"b_150");
    let k151 = row_key(1024, b"c_151");
    client_a.seed_lock(&k149, &k149, 149, 0, kvrpcpb::Op::Put);
    client_a.seed_lock(&k150, &k150, 150, 0, kvrpcpb::Op::Put);
    client_a.seed_lock(&k151, &k151, 151, 0, kvrpcpb::Op::Put);
    // Foreign keyspace holds ts = 140 which must remain untouched.
    client_b.seed_lock(&k149, &k149, 140, 0, kvrpcpb::Op::Put);

    let report = coord_a
      .advance_and_resolve_locks(
        &cluster,
        &client_a,
        150,
        60,
        GcResolveReq {
          actual_txn_safe_point: 0,
          stamp: GcLeaseStamp {
            keyspace_id: alpha.id().get(),
            owner_id: [1_u8; 16],
            lease_epoch: 1,
          },
          guard: &AllowLeaseGuard,
          store: &cluster,
          range_start: Vec::new(),
          range_end: Vec::new(),
          cfg: GcLockCfg::default(),
          budget: TimeoutBudget::empty(),
          abort: None,
        },
      )
      .await?;
    assert_eq!(report.advance.new_txn_safe_point, 150);
    let proof = report.proof.ok_or("missing completion proof")?;
    assert!(proof.authorizes(alpha.id().get(), 1, 150));
    assert_eq!(proof.max_version, 149);
    assert_eq!(proof.metric.resolved_lock_cnt, 1);

    // Confirm gc_safe_point never moves in r5k2.
    assert_eq!(cluster.txn_safe_point(alpha.id().get()), 150);
    assert_eq!(cluster.gc_safe_point(alpha.id().get()), 0);
    assert_eq!(cluster.txn_safe_point(beta.id().get()), 0);

    // 149 resolved; 150, 151 in alpha and 140 in beta stay alive.
    let alpha_left = cluster.lock_ts_li(alpha.prefix());
    assert_eq!(alpha_left.len(), 2);
    assert!(alpha_left.iter().all(|(_, ts)| *ts >= 150));
    let beta_left = cluster.lock_ts_li(beta.prefix());
    assert_eq!(beta_left.len(), 1);
    assert_eq!(beta_left[0].1, 140);

    // Mismatched backend keyspace must be rejected cleanly.
    let mismatch = resolve_locks_guarded(
      &coord_a,
      &client_b,
      150,
      GcLockCfg::default(),
      TimeoutBudget::empty(),
    )
    .await;
    assert!(matches!(mismatch, Err(KvError::InvalidKeyspace(_))));
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn global_and_expired_barriers_slow_replica_and_pending_txn_behavior() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    cluster.add_keyspace("ks_alpha");
    let alpha = cluster.codec("ks_alpha")?;
    let client = MockTiKvClient::new(cluster.clone(), alpha.clone());
    let coord = GcCoordinator::new(&alpha, 2);

    // Simulate slow/not-ready replica reader; ScanLock uses leader reads and still works.
    cluster.set_stale_not_ready(true);

    // Global barrier clamps txn_safe_point at 120; peer keyspace barrier with short TTL clamps at 110.
    let peer_coord = GcCoordinator::new(&alpha, 9);
    cluster.set_global_gc_barrier("global_cdc", 120, 60)?;
    cluster
      .set_gc_barrier(alpha.id().get(), peer_coord.service_id(), 110, 5)
      .await?;

    let k_105 = row_key(1024, b"k105");
    let k_115 = row_key(1024, b"k115");
    let k_130 = row_key(1024, b"k130");
    client.seed_lock(&k_105, &k_105, 105, 0, kvrpcpb::Op::Put);
    client.seed_lock(&k_115, &k_115, 115, 0, kvrpcpb::Op::Put);
    client.seed_lock(&k_130, &k_130, 130, 0, kvrpcpb::Op::Put);

    let r1 = coord
      .advance_and_resolve_locks(
        &cluster,
        &client,
        200,
        60,
        GcResolveReq {
          actual_txn_safe_point: 0,
          stamp: GcLeaseStamp {
            keyspace_id: alpha.id().get(),
            owner_id: [2_u8; 16],
            lease_epoch: 1,
          },
          guard: &AllowLeaseGuard,
          store: &MemoryGcLockStore::new(),
          range_start: Vec::new(),
          range_end: Vec::new(),
          cfg: GcLockCfg::default(),
          budget: TimeoutBudget::empty(),
          abort: None,
        },
      )
      .await?;
    assert_eq!(r1.advance.new_txn_safe_point, 110);
    assert_eq!(r1.proof.as_ref().map(|p| p.max_version), Some(109));
    assert!(
      cluster
        .lock_ts_li(alpha.prefix())
        .iter()
        .all(|(_, ts)| *ts >= 110)
    );

    // Expire the 5-second keyspace barrier; global barrier (120) now dominates.
    cluster.advance_physical_ms(6_000);
    let r2 = coord
      .advance_and_resolve_locks(
        &cluster,
        &client,
        200,
        60,
        GcResolveReq {
          actual_txn_safe_point: 0,
          stamp: GcLeaseStamp {
            keyspace_id: alpha.id().get(),
            owner_id: [2_u8; 16],
            lease_epoch: 1,
          },
          guard: &AllowLeaseGuard,
          store: &MemoryGcLockStore::new(),
          range_start: Vec::new(),
          range_end: Vec::new(),
          cfg: GcLockCfg::default(),
          budget: TimeoutBudget::empty(),
          abort: None,
        },
      )
      .await?;
    assert_eq!(r2.advance.new_txn_safe_point, 120);
    assert_eq!(r2.proof.as_ref().map(|p| p.max_version), Some(119));
    assert!(
      cluster
        .lock_ts_li(alpha.prefix())
        .iter()
        .all(|(_, ts)| *ts >= 120)
    );

    // Remove global barrier; add a pending unexpired transaction holding a lock at ts=125.
    cluster.delete_global_gc_barrier("global_cdc")?;
    let pending_key = row_key(1024, b"pending");
    client.seed_lock(&pending_key, &pending_key, 125, 60_000, kvrpcpb::Op::Put);
    let short_budget =
      TimeoutBudget::new(Some(Instant::now() + Duration::from_millis(5)), None, None);
    let pending_res =
      resolve_locks_guarded(&coord, &client, 150, GcLockCfg::default(), short_budget).await;
    assert!(
      pending_res.is_err(),
      "active pending txn lock must block confirmation"
    );
    assert!(cluster.holds_lock(&alpha.pack_key(&pending_key), 125));

    // Expire pending lock; retry completes clean proof and clears stale locks <= 149.
    cluster.expire_lock(125);
    let final_proof = resolve_locks_guarded(
      &coord,
      &client,
      150,
      GcLockCfg::default(),
      TimeoutBudget::empty(),
    )
    .await?
    .ok_or("expected completion proof after pending lock expires")?;
    assert_eq!(final_proof.max_version, 149);
    assert!(cluster.lock_ts_li(alpha.prefix()).is_empty());
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn lock_free_and_paginated_shared_locks_respect_bounds_and_metrics() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    cluster.add_keyspace("ks_shared");
    let codec = cluster.codec("ks_shared")?;
    let client = MockTiKvClient::new(cluster.clone(), codec.clone());
    let coord = GcCoordinator::new(&codec, 3);

    // Split keyspace across 5 regions.
    for tag in [b"b", b"d", b"f", b"h"] {
      cluster.split_region(&codec.pack_key(&row_key(1024, tag)));
    }

    // 1. Lock-free pass scans all regions and produces valid proof with 0 locks resolved.
    let empty_proof = resolve_locks_guarded(
      &coord,
      &client,
      150,
      GcLockCfg {
        region_concurrency: 2,
        ..GcLockCfg::default()
      },
      TimeoutBudget::empty(),
    )
    .await?
    .ok_or("lock-free keyspace must emit proof")?;
    assert_eq!(empty_proof.metric.resolved_lock_cnt, 0);
    assert!(empty_proof.metric.scanned_region_cnt >= 5);

    // 2. Shared locks on same key: 5 expired holders <= 149 plus 1 newer holder = 155.
    let shared_key = row_key(1024, b"c_shared");
    for idx in 0..5_u64 {
      let primary = row_key(1024, format!("p_{idx}").as_bytes());
      client.seed_lock(&shared_key, &primary, 100 + idx, 0, kvrpcpb::Op::SharedLock);
    }
    let newer_primary = row_key(1024, b"p_new");
    client.seed_lock(
      &shared_key,
      &newer_primary,
      155,
      60_000,
      kvrpcpb::Op::SharedLock,
    );

    // Small scan_lock_limit=2 and batch_byte_limit forces multi-round shared-lock pagination.
    let cfg = GcLockCfg {
      scan_lock_limit: 2,
      batch_byte_limit: 512,
      region_concurrency: 2,
      resolve_concurrency: 2,
    };
    let proof = resolve_locks_guarded(&coord, &client, 150, cfg, TimeoutBudget::empty())
      .await?
      .ok_or("shared-lock resolution must complete")?;
    assert_eq!(proof.metric.resolved_lock_cnt, 5);
    assert!(proof.metric.rpc_round_cnt > proof.metric.scanned_region_cnt);
    assert!(proof.metric.peak_batch_lock_cnt <= 2 * cfg.region_concurrency);
    assert!(proof.metric.peak_batch_byte > 0);

    // Only the ts=155 holder must survive on the shared key.
    let left = cluster.lock_ts_li(codec.prefix());
    assert_eq!(left.len(), 1);
    assert_eq!(left[0].1, 155);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

struct ToggleLeaseGuard {
  allow: Rc<Cell<bool>>,
}

impl GcLeaseGuard for ToggleLeaseGuard {
  async fn verify_lease(&self, _stamp: GcLeaseStamp, _budget: TimeoutBudget) -> KvResult<bool> {
    Ok(self.allow.get())
  }
}

#[test]
fn failure_split_leader_switch_lease_loss_and_restart_resume() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    cluster.add_keyspace("ks_fault");
    let codec = cluster.codec("ks_fault")?;
    let client = MockTiKvClient::new(cluster.clone(), codec.clone());
    let coord = GcCoordinator::new(&codec, 4);

    // Three regions: [.., m), [m, s), [s, ..)
    let split_m = codec.pack_key(&row_key(1024, b"m"));
    let split_s = codec.pack_key(&row_key(1024, b"s"));
    cluster.split_region(&split_m);
    let r_right = cluster.split_region(&split_s).ok_or("split s failed")?;

    let k1 = row_key(1024, b"a_1");
    let k2 = row_key(1024, b"p_2");
    let k2_split = row_key(1024, b"q_2");
    let k3 = row_key(1024, b"z_3");
    client.seed_lock(&k1, &k1, 110, 0, kvrpcpb::Op::Put);
    client.seed_lock(&k2, &k2, 120, 0, kvrpcpb::Op::Put);
    client.seed_lock(&k2_split, &k2_split, 125, 0, kvrpcpb::Op::Put);
    client.seed_lock(&k3, &k3, 130, 0, kvrpcpb::Op::Put);

    let store = MemoryGcLockStore::new();
    let allow_lease = Rc::new(Cell::new(true));
    let guard = ToggleLeaseGuard {
      allow: Rc::clone(&allow_lease),
    };
    let stamp = GcLeaseStamp {
      keyspace_id: codec.id().get(),
      owner_id: [4_u8; 16],
      lease_epoch: 1,
    };

    // Single-region failure on right region blocks completion proof, saves partial prefix.
    cluster
      .inject_scan_lock_region_error(r_right, KvError::RegionError("injected single region fail"));
    let failed = coord
      .resolve_locks_with(
        &client,
        GcResolveReq {
          actual_txn_safe_point: 150,
          stamp,
          guard: &guard,
          store: &store,
          range_start: Vec::new(),
          range_end: Vec::new(),
          cfg: GcLockCfg {
            region_concurrency: 1,
            ..GcLockCfg::default()
          },
          budget: TimeoutBudget::empty(),
          abort: None,
        },
      )
      .await;
    assert!(failed.is_err());
    assert!(store.load_proof(codec.id().get()).await?.is_none());
    let partial: GcLockProgress = store
      .load_progress(codec.id().get())
      .await?
      .ok_or("expected saved partial progress")?;
    assert!(matches!(partial.confirmed_end, ConfirmedEnd::Key(_)));
    assert_eq!(cluster.gc_safe_point(codec.id().get()), 0);
    // k3 in right region was not scanned yet because region r_right failed.
    assert!(cluster.holds_lock(&codec.pack_key(&k3), 130));

    // Seed k2 again in unconfirmed/resumed region & inject mid-scan split + leader switch on r_right.
    let split_x = codec.pack_key(&row_key(1024, b"x"));
    cluster.inject_scan_lock_fault(MockScanLockFault {
      region_id: Some(r_right),
      key_in_range: None,
      kind: MockScanLockFaultKind::Split {
        split_key: split_x,
        fail_after: None,
      },
    });
    cluster.inject_scan_lock_fault(MockScanLockFault {
      region_id: Some(r_right),
      key_in_range: None,
      kind: MockScanLockFaultKind::SwitchLeader {
        new_store_id: 2,
        fail_after: None,
      },
    });

    // Lease loss must fence/block completion on verification.
    allow_lease.set(false);
    let lost_err = coord
      .resolve_locks_with(
        &client,
        GcResolveReq {
          actual_txn_safe_point: 150,
          stamp,
          guard: &guard,
          store: &store,
          range_start: Vec::new(),
          range_end: Vec::new(),
          cfg: GcLockCfg {
            region_concurrency: 1,
            ..GcLockCfg::default()
          },
          budget: TimeoutBudget::empty(),
          abort: None,
        },
      )
      .await;
    assert!(lost_err.is_err());
    assert!(store.load_proof(codec.id().get()).await?.is_none());

    // Epoch switch (takeover to epoch 2): old epoch 1 cannot overwrite store even if guard passes.
    store.fence_epoch(codec.id().get(), 2)?;
    allow_lease.set(true);
    let stale_err = coord
      .resolve_locks_with(
        &client,
        GcResolveReq {
          actual_txn_safe_point: 150,
          stamp,
          guard: &guard,
          store: &store,
          range_start: Vec::new(),
          range_end: Vec::new(),
          cfg: GcLockCfg {
            region_concurrency: 1,
            ..GcLockCfg::default()
          },
          budget: TimeoutBudget::empty(),
          abort: None,
        },
      )
      .await;
    assert!(stale_err.is_err());

    // Crash recovery with epoch 2 resumes unconfirmed range (handles split + leader switch) and finishes.
    let recovered: GcLockProof = coord
      .resolve_locks_with(
        &client,
        GcResolveReq {
          actual_txn_safe_point: 150,
          stamp: GcLeaseStamp {
            keyspace_id: codec.id().get(),
            owner_id: [9_u8; 16],
            lease_epoch: 2,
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
          abort: None,
        },
      )
      .await?
      .ok_or("recovered worker must emit completion proof")?;
    assert!(recovered.authorizes(codec.id().get(), 2, 150));
    assert!(cluster.lock_ts_li(codec.prefix()).is_empty());
    assert!(
      cluster
        .scan_lock_log_li()
        .iter()
        .any(|call| call.store_id == 2),
      "leader switch target store must handle retried scan_lock"
    );
    assert_eq!(cluster.gc_safe_point(codec.id().get()), 0);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
