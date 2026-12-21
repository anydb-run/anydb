//! PD 9 independent physical `AdvanceGcSafePoint` contract and fault-injection tests (`r5k5`).

use std::{cell::Cell, error, rc::Rc, slice::from_ref};

use anydb_base::TimeoutBudget;
use anydb_kv::{
  ConfirmedEnd, GcAdvanceReq, GcCoordinator, GcDestroyVerifiedReq, GcLeaseGuard, GcLeaseStamp,
  GcLockCfg, GcLockMetric, GcLockProof, GcLockStore, GcPd, GcResolveReq, KvError, KvResult,
  TiKvTxn, TxnCfg,
};
use anydb_kv_mock::{
  MemoryGcLockStore, MockCluster, MockGcAdvanceFault, MockGcAdvanceFaultKind, MockGcStateFault,
  MockGcStateFaultKind, MockTiKvClient,
};
use anydb_kv_proto::kvrpcpb;
use anydb_tuple::encode_i64;
use hio::MockRuntime;

type TestResult = Result<(), Box<dyn error::Error>>;

fn row_key(table: i64, suffix: &[u8]) -> Vec<u8> {
  let mut key = vec![b't'];
  key.extend_from_slice(&encode_i64(table));
  key.extend_from_slice(b"_r");
  key.extend_from_slice(suffix);
  key
}

/// Full half-open range of one physical table: next complete table id, or `u`.
fn table_range(table: i64) -> (Vec<u8>, Vec<u8>) {
  let mut start = vec![b't'];
  start.extend_from_slice(&encode_i64(table));
  let end = match table.checked_add(1) {
    Some(next) => {
      let mut end = vec![b't'];
      end.extend_from_slice(&encode_i64(next));
      end
    }
    None => vec![b't' + 1],
  };
  (start, end)
}

#[derive(Debug, Clone, Copy, Default)]
struct AllowLeaseGuard;

impl GcLeaseGuard for AllowLeaseGuard {
  async fn verify_lease(&self, _stamp: GcLeaseStamp, _budget: TimeoutBudget) -> KvResult<bool> {
    Ok(true)
  }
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
fn dual_keyspace_global_barrier_and_slow_replica_isolation() -> TestResult {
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
    let coord_b = GcCoordinator::new(&beta, 1);
    let budget = TimeoutBudget::empty();

    // Seed MVCC data in both keyspaces; alpha will be dropped at ts = 140.
    let key_a = row_key(1024, b"alpha_row");
    let key_b = row_key(1024, b"beta_row");
    for (client, key, val) in [
      (&client_a, &key_a, b"v_a".as_slice()),
      (&client_b, &key_b, b"v_b".as_slice()),
    ] {
      let mut txn = TiKvTxn::begin(client.clone(), TxnCfg::new(), budget).await?;
      txn.put(key, val)?;
      txn.commit().await?;
    }

    // Slow/unready replica reader must not block leader-based lock scan or safe-point progress.
    cluster.set_stale_not_ready(true);
    // Global barrier clamps txn_safe_point at 150.
    cluster.set_global_gc_barrier("global_cdc", 150, 60)?;

    let stale_lock = row_key(1024, b"stale");
    client_a.seed_lock(&stale_lock, &stale_lock, 120, 0, kvrpcpb::Op::Put);
    client_b.seed_lock(&stale_lock, &stale_lock, 125, 0, kvrpcpb::Op::Put);

    let stamp_a = GcLeaseStamp {
      keyspace_id: alpha.id().get(),
      owner_id: [0xA1_u8; 16],
      lease_epoch: 1,
    };
    let store = MemoryGcLockStore::new();
    let report = coord_a
      .advance_and_resolve_locks(
        &cluster,
        &client_a,
        200,
        60,
        GcResolveReq {
          actual_txn_safe_point: 0,
          stamp: stamp_a,
          guard: &AllowLeaseGuard,
          store: &store,
          range_start: Vec::new(),
          range_end: Vec::new(),
          cfg: GcLockCfg::default(),
          budget,
          abort: None,
        },
      )
      .await?;
    assert_eq!(report.advance.new_txn_safe_point, 150);
    assert_eq!(cluster.gc_safe_point(alpha.id().get()), 0);
    let proof_a = report.proof.ok_or("missing alpha lock proof")?;

    // Cross-keyspace authorization must fail before touching PD.
    let cross_ks_err = coord_b
      .advance_gc_safe_point(
        &cluster,
        GcAdvanceReq {
          target: 150,
          stamp: GcLeaseStamp {
            keyspace_id: beta.id().get(),
            owner_id: [0xA1_u8; 16],
            lease_epoch: 1,
          },
          guard: &AllowLeaseGuard,
          store: &MemoryGcLockStore::new(),
          proof: &proof_a,
          budget,
          abort: None,
        },
      )
      .await;
    assert!(matches!(cross_ks_err, Err(KvError::InvalidKeyspace(_))));
    assert_eq!(cluster.gc_advance_call_cnt(), 0);

    // Advance alpha physical gc_safe_point to 150; beta must stay at (0, 0).
    let bound_a = coord_a
      .advance_gc_safe_point(
        &cluster,
        GcAdvanceReq {
          target: 150,
          stamp: stamp_a,
          guard: &AllowLeaseGuard,
          store: &store,
          proof: &proof_a,
          budget,
          abort: None,
        },
      )
      .await?;
    assert_eq!(bound_a.txn_safe_point, 150);
    assert_eq!(bound_a.gc_safe_point, 150);
    assert_eq!(cluster.gc_safe_point(alpha.id().get()), 150);
    assert_eq!(cluster.txn_safe_point(beta.id().get()), 0);
    assert_eq!(cluster.gc_safe_point(beta.id().get()), 0);
    assert_eq!(cluster.lock_ts_li(beta.prefix()).len(), 1);

    // Verified destroy removes alpha's range while beta's data and lock survive.
    let range_a = table_range(1024);
    let destroyed = coord_a
      .drain_destroy_verified(
        &cluster,
        &client_a,
        GcDestroyVerifiedReq {
          drop_ts: 140,
          range_li: &[range_a],
          budget,
          abort: None,
        },
      )
      .await?;
    assert_eq!(destroyed, 1);
    assert!(
      cluster
        .get_value(&alpha.pack_key(&key_a), u64::MAX)
        .is_none()
    );
    assert_eq!(
      cluster.get_value(&beta.pack_key(&key_b), u64::MAX),
      Some(b"v_b".to_vec())
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn incomplete_proof_stale_epoch_regression_and_forged_bound_rejections() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    cluster.add_keyspace("ks_guard");
    let codec = cluster.codec("ks_guard")?;
    let ks = codec.id().get();
    let coord = GcCoordinator::new(&codec, 2);
    let budget = TimeoutBudget::empty();

    cluster.advance_txn_safe_point(ks, 200).await?;
    let owner = [0x22_u8; 16];
    let stamp = GcLeaseStamp {
      keyspace_id: ks,
      owner_id: owner,
      lease_epoch: 2,
    };
    let valid_proof = GcLockProof {
      keyspace_id: ks,
      lease_epoch: 2,
      owner_id: owner,
      txn_safe_point: 200,
      max_version: 199,
      range_start: Vec::new(),
      range_end: Vec::new(),
      confirmed_end: ConfirmedEnd::Complete,
      metric: GcLockMetric::default(),
    };

    // 1. Incomplete, partial-range, wrong-max-version, and zero/over-bound targets fail preflight.
    let bad_proof_li = [
      GcLockProof {
        confirmed_end: ConfirmedEnd::Key(b"t".to_vec()),
        ..valid_proof.clone()
      },
      GcLockProof {
        confirmed_end: ConfirmedEnd::Empty,
        ..valid_proof.clone()
      },
      GcLockProof {
        range_start: b"a".to_vec(),
        ..valid_proof.clone()
      },
      GcLockProof {
        range_end: b"z".to_vec(),
        ..valid_proof.clone()
      },
      GcLockProof {
        max_version: 198,
        ..valid_proof.clone()
      },
      GcLockProof {
        lease_epoch: 1,
        ..valid_proof.clone()
      },
      GcLockProof {
        owner_id: [0x99_u8; 16],
        ..valid_proof.clone()
      },
    ];
    for bad in &bad_proof_li {
      assert!(
        coord
          .advance_gc_safe_point(
            &cluster,
            GcAdvanceReq {
              target: 180,
              stamp,
              guard: &AllowLeaseGuard,
              store: &MemoryGcLockStore::new(),
              proof: bad,
              budget,
              abort: None,
            },
          )
          .await
          .is_err()
      );
    }
    for bad_target in [0_u64, 201_u64] {
      assert!(
        coord
          .advance_gc_safe_point(
            &cluster,
            GcAdvanceReq {
              target: bad_target,
              stamp,
              guard: &AllowLeaseGuard,
              store: &MemoryGcLockStore::new(),
              proof: &valid_proof,
              budget,
              abort: None,
            },
          )
          .await
          .is_err()
      );
    }
    assert_eq!(cluster.gc_advance_call_cnt(), 0);

    // 2. Forged PD response (regression or exceeding proof upper bound) is rejected.
    cluster.advance_gc_safe_point(ks, 100)?;
    cluster.inject_gc_advance_fault(MockGcAdvanceFault {
      keyspace_id: Some(ks),
      kind: MockGcAdvanceFaultKind::ForgedResponse {
        old_gc_safe_point: 100,
        new_gc_safe_point: 90,
      },
    });
    assert!(
      coord
        .advance_gc_safe_point(
          &cluster,
          GcAdvanceReq {
            target: 150,
            stamp,
            guard: &AllowLeaseGuard,
            store: &MemoryGcLockStore::new(),
            proof: &valid_proof,
            budget,
            abort: None,
          },
        )
        .await
        .is_err()
    );

    cluster.inject_gc_advance_fault(MockGcAdvanceFault {
      keyspace_id: Some(ks),
      kind: MockGcAdvanceFaultKind::ForgedResponse {
        old_gc_safe_point: 100,
        new_gc_safe_point: 201,
      },
    });
    assert!(
      coord
        .advance_gc_safe_point(
          &cluster,
          GcAdvanceReq {
            target: 150,
            stamp,
            guard: &AllowLeaseGuard,
            store: &MemoryGcLockStore::new(),
            proof: &valid_proof,
            budget,
            abort: None,
          },
        )
        .await
        .is_err()
    );

    // 3. Direct PD call enforces no regression and no exceeding txn_safe_point.
    assert!(GcPd::advance_gc_safe_point(&cluster, ks, 99).await.is_err());
    assert!(
      GcPd::advance_gc_safe_point(&cluster, ks, 201)
        .await
        .is_err()
    );

    // 4. Post-advance reread returning global/mismatched/regressed state is rejected.
    cluster.inject_gc_state_fault(MockGcStateFault {
      keyspace_id: Some(ks),
      kind: MockGcStateFaultKind::RedirectToGlobal,
    });
    assert!(matches!(
      coord
        .advance_gc_safe_point(
          &cluster,
          GcAdvanceReq {
            target: 120,
            stamp,
            guard: &AllowLeaseGuard,
            store: &MemoryGcLockStore::new(),
            proof: &valid_proof,
            budget,
            abort: None,
          },
        )
        .await,
      Err(KvError::InvalidKeyspace(_))
    ));
    // Re-read after `advance_gc_safe_point` (fault consumed by pre-read above; inject on post-read).
    cluster.inject_gc_state_fault(MockGcStateFault {
      keyspace_id: Some(ks),
      kind: MockGcStateFaultKind::OverrideSafePoint {
        txn_safe_point: 200,
        gc_safe_point: 100,
      },
    });
    let _ = coord
      .advance_gc_safe_point(
        &cluster,
        GcAdvanceReq {
          target: 120,
          stamp,
          guard: &AllowLeaseGuard,
          store: &MemoryGcLockStore::new(),
          proof: &valid_proof,
          budget,
          abort: None,
        },
      )
      .await?;
    assert_eq!(cluster.gc_safe_point(ks), 120);

    // Regression against already-advanced 120 fails before RPC.
    let call_cnt = cluster.gc_advance_call_cnt();
    assert!(
      coord
        .advance_gc_safe_point(
          &cluster,
          GcAdvanceReq {
            target: 110,
            stamp,
            guard: &AllowLeaseGuard,
            store: &MemoryGcLockStore::new(),
            proof: &valid_proof,
            budget,
            abort: None,
          },
        )
        .await
        .is_err()
    );
    assert_eq!(cluster.gc_advance_call_cnt(), call_cnt);

    // Post-read reporting gc_safe_point < adv.new_gc_safe_point is rejected.
    cluster.inject_gc_state_fault(MockGcStateFault {
      keyspace_id: Some(ks),
      kind: MockGcStateFaultKind::OverrideSafePoint {
        txn_safe_point: 200,
        gc_safe_point: 120,
      },
    });
    // First OverrideSafePoint goes to pre-read, so inject valid pre-read then regressed post-read.
    cluster.inject_gc_state_fault(MockGcStateFault {
      keyspace_id: Some(ks),
      kind: MockGcStateFaultKind::OverrideSafePoint {
        txn_safe_point: 200,
        gc_safe_point: 115,
      },
    });
    assert!(
      coord
        .advance_gc_safe_point(
          &cluster,
          GcAdvanceReq {
            target: 150,
            stamp,
            guard: &AllowLeaseGuard,
            store: &MemoryGcLockStore::new(),
            proof: &valid_proof,
            budget,
            abort: None,
          },
        )
        .await
        .is_err()
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn crash_after_lock_resolution_ack_lost_timeout_and_reentrant_takeover() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    cluster.add_keyspace("ks_recover");
    let codec = cluster.codec("ks_recover")?;
    let ks = codec.id().get();
    let client = MockTiKvClient::new(cluster.clone(), codec.clone());
    let coord = GcCoordinator::new(&codec, 3);
    let budget = TimeoutBudget::empty();
    let store = MemoryGcLockStore::new();
    let allow_a = Rc::new(Cell::new(true));
    let guard_a = ToggleLeaseGuard {
      allow: Rc::clone(&allow_a),
    };
    let stamp_a = GcLeaseStamp {
      keyspace_id: ks,
      owner_id: [0xA0_u8; 16],
      lease_epoch: 1,
    };

    let row = row_key(1024, b"drop_target");
    let mut txn = TiKvTxn::begin(client.clone(), TxnCfg::new(), budget).await?;
    txn.put(&row, b"payload")?;
    txn.commit().await?;

    // Worker A resolves locks at txn_safe_point = 150 and crashes before AdvanceGCSafePoint.
    let report_a = coord
      .advance_and_resolve_locks(
        &cluster,
        &client,
        150,
        60,
        GcResolveReq {
          actual_txn_safe_point: 0,
          stamp: stamp_a,
          guard: &guard_a,
          store: &store,
          range_start: Vec::new(),
          range_end: Vec::new(),
          cfg: GcLockCfg::default(),
          budget,
          abort: None,
        },
      )
      .await?;
    let proof_a = report_a.proof.ok_or("worker A must persist proof")?;
    assert_eq!(cluster.gc_safe_point(ks), 0);

    // Worker B takes over at epoch 2, fences store, and upgrades the persisted proof.
    allow_a.set(false);
    store.fence_epoch(ks, 2)?;
    let allow_b = Rc::new(Cell::new(true));
    let guard_b = ToggleLeaseGuard {
      allow: Rc::clone(&allow_b),
    };
    let stamp_b = GcLeaseStamp {
      keyspace_id: ks,
      owner_id: [0xB0_u8; 16],
      lease_epoch: 2,
    };

    // Stale worker A is rejected immediately.
    assert!(
      coord
        .advance_gc_safe_point(
          &cluster,
          GcAdvanceReq {
            target: 150,
            stamp: stamp_a,
            guard: &guard_a,
            store: &store,
            proof: &proof_a,
            budget,
            abort: None,
          },
        )
        .await
        .is_err()
    );

    // Worker B resumes the completed proof without re-scanning locks.
    cluster.clear_scan_lock_log();
    let proof_b = coord
      .resolve_locks_with(
        &client,
        GcResolveReq {
          actual_txn_safe_point: 150,
          stamp: stamp_b,
          guard: &guard_b,
          store: &store,
          range_start: Vec::new(),
          range_end: Vec::new(),
          cfg: GcLockCfg::default(),
          budget,
          abort: None,
        },
      )
      .await?
      .ok_or("worker B must recover proof")?;
    assert_eq!(cluster.scan_lock_call_cnt(), 0);

    // 1. Injected rejection leaves gc_safe_point at 0 and blocks destroy.
    cluster.inject_gc_advance_reject(Some(ks), KvError::RegionError("pd transient reject"));
    assert!(
      coord
        .advance_gc_safe_point(
          &cluster,
          GcAdvanceReq {
            target: 150,
            stamp: stamp_b,
            guard: &guard_b,
            store: &store,
            proof: &proof_b,
            budget,
            abort: None,
          },
        )
        .await
        .is_err()
    );
    assert_eq!(cluster.gc_safe_point(ks), 0);
    let range = table_range(1024);
    assert_eq!(
      coord
        .drain_destroy_verified(
          &cluster,
          &client,
          GcDestroyVerifiedReq {
            drop_ts: 140,
            range_li: from_ref(&range),
            budget,
            abort: None,
          },
        )
        .await?,
      0
    );

    // 2. Pre-commit timeout leaves gc_safe_point at 0.
    cluster.inject_gc_advance_timeout(Some(ks));
    let timeout_err = coord
      .advance_gc_safe_point(
        &cluster,
        GcAdvanceReq {
          target: 150,
          stamp: stamp_b,
          guard: &guard_b,
          store: &store,
          proof: &proof_b,
          budget,
          abort: None,
        },
      )
      .await
      .expect_err("injected timeout must surface");
    assert!(timeout_err.timeout_kind().is_some());
    assert_eq!(cluster.gc_safe_point(ks), 0);

    // 3. Commit ack lost: PD commits 150, client gets timeout, then re-entry succeeds idempotently.
    cluster.inject_gc_advance_ack_lost(Some(ks));
    let ack_err = coord
      .advance_gc_safe_point(
        &cluster,
        GcAdvanceReq {
          target: 150,
          stamp: stamp_b,
          guard: &guard_b,
          store: &store,
          proof: &proof_b,
          budget,
          abort: None,
        },
      )
      .await
      .expect_err("lost ack must surface as timeout");
    assert!(ack_err.timeout_kind().is_some());
    assert_eq!(cluster.gc_safe_point(ks), 150);

    let reentered = coord
      .advance_gc_safe_point(
        &cluster,
        GcAdvanceReq {
          target: 150,
          stamp: stamp_b,
          guard: &guard_b,
          store: &store,
          proof: &proof_b,
          budget,
          abort: None,
        },
      )
      .await?;
    assert_eq!(reentered.gc_safe_point, 150);

    // 4. Reentrant takeover during a higher target (200) fences epoch 2 after peer commits 180.
    cluster
      .set_gc_barrier(ks, coord.service_id(), 200, 60)
      .await?;
    cluster.advance_txn_safe_point(ks, 200).await?;
    let stamp_c = GcLeaseStamp {
      keyspace_id: ks,
      owner_id: [0xC0_u8; 16],
      lease_epoch: 3,
    };
    let proof_b_200 = GcLockProof {
      txn_safe_point: 200,
      max_version: 199,
      ..proof_b.clone()
    };
    store.save_proof(&proof_b_200).await?;
    cluster.inject_gc_advance_fault(MockGcAdvanceFault {
      keyspace_id: Some(ks),
      kind: MockGcAdvanceFaultKind::ReentrantTakeover {
        peer_target: 180,
        fence_epoch: Some(3),
        fail_with: Some(KvError::RegionError("concurrent takeover")),
      },
    });
    cluster.save_proof(&proof_b_200).await?;
    let reentrant_err = coord
      .advance_gc_safe_point(
        &cluster,
        GcAdvanceReq {
          target: 200,
          stamp: stamp_b,
          guard: &guard_b,
          store: &cluster,
          proof: &proof_b_200,
          budget,
          abort: None,
        },
      )
      .await;
    assert!(
      reentrant_err.is_err(),
      "fenced epoch 2 must not authorize after peer takeover"
    );
    assert_eq!(cluster.gc_safe_point(ks), 180);

    // Epoch 3 takes over, cannot regress below 180, and advances to 200.
    let proof_c = coord
      .resolve_locks_with(
        &client,
        GcResolveReq {
          actual_txn_safe_point: 200,
          stamp: stamp_c,
          guard: &AllowLeaseGuard,
          store: &cluster,
          range_start: Vec::new(),
          range_end: Vec::new(),
          cfg: GcLockCfg::default(),
          budget,
          abort: None,
        },
      )
      .await?
      .ok_or("worker C must obtain proof")?;
    assert!(
      coord
        .advance_gc_safe_point(
          &cluster,
          GcAdvanceReq {
            target: 170,
            stamp: stamp_c,
            guard: &AllowLeaseGuard,
            store: &cluster,
            proof: &proof_c,
            budget,
            abort: None,
          },
        )
        .await
        .is_err()
    );
    let bound_c = coord
      .advance_gc_safe_point(
        &cluster,
        GcAdvanceReq {
          target: 200,
          stamp: stamp_c,
          guard: &AllowLeaseGuard,
          store: &cluster,
          proof: &proof_c,
          budget,
          abort: None,
        },
      )
      .await?;
    assert_eq!(bound_c.gc_safe_point, 200);
    assert_eq!(
      coord
        .drain_destroy_verified(
          &cluster,
          &client,
          GcDestroyVerifiedReq {
            drop_ts: 140,
            range_li: from_ref(&range),
            budget,
            abort: None,
          },
        )
        .await?,
      1
    );
    assert!(cluster.get_value(&codec.pack_key(&row), u64::MAX).is_none());
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
