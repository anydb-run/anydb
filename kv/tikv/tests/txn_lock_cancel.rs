//! Buffered lock reads and cancellation cleanup of lock and commit requests.
//!
//! A buffered lock-only mutation must not hide the snapshot value underneath
//! it, and a lock must never downgrade an already buffered write. A future
//! cancelled between taking the write buffer and finishing the round trip must
//! restore enough state for `rollback` to cover every key, while a cancelled
//! pessimistic lock must release the keys the backend already acquired.

use std::{cell::RefCell, error, rc::Rc, time::Instant};

use anydb_base::{TimeoutBudget, TimeoutKind};
use anydb_grpc::GrpcError;
use anydb_kv::{
  CommitKind, KvError, LockResolver, LockedKey, MutOp, MutationEntry, ResolveOutcome,
  ResolvedLockCache, TiKvClient, TiKvTxn, TxnCfg, TxnState, TxnStatusCache,
  rpc::{ForceLockResult, PessimisticResp},
};
use anydb_kv_proto::kvrpcpb::{KeyError, WriteConflict, WriteConflictReason};
use hio::{Either, MockRuntime};
use prost::Message;
type TestResult = Result<(), Box<dyn error::Error>>;

mod backend;

use backend::{RecordingBackend, txn_with, wait_flag};

/// Builds the wire shape TiKV uses for a write conflict.
fn conflict_key_error(
  retryable: &str,
  conflict_ts: u64,
  conflict_commit_ts: u64,
  reason: WriteConflictReason,
) -> KeyError {
  KeyError {
    retryable: retryable.to_owned(),
    conflict: Some(Box::new(WriteConflict {
      start_ts: 80,
      conflict_ts,
      key: b"a".to_vec(),
      primary: b"a".to_vec(),
      conflict_commit_ts,
      reason: reason as i32,
    })),
    ..KeyError::default()
  }
}

/// Encodes and decodes one key error so the test uses the wire representation.
fn roundtrip_key_error(error: KeyError) -> KeyError {
  KeyError::decode(error.encode_to_vec().as_slice()).expect("key error roundtrip")
}

#[test]
fn buffered_lock_reads_through_to_the_snapshot() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let backend = RecordingBackend::new(Some(b"stored".to_vec()));
    let mut txn = txn_with(backend).await?;
    txn.lock_key(b"k")?;
    assert_eq!(txn.get(b"k").await?, Some(b"stored".to_vec()));
    assert_eq!(
      txn.batch_get(&[b"k".to_vec()]).await?,
      vec![Some(b"stored".to_vec())]
    );
    Ok::<_, KvError>(())
  })?;
  Ok(())
}

#[test]
fn buffered_lock_never_replaces_a_buffered_write() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let backend = RecordingBackend::new(Some(b"old".to_vec()));
    let mut txn = txn_with(backend).await?;
    txn.put(b"k", b"new")?;
    txn.lock_key(b"k")?;
    assert_eq!(txn.get(b"k").await?, Some(b"new".to_vec()));
    let client = txn.client().clone();
    txn.commit().await?;
    let entry = client
      .prewrite_li
      .borrow()
      .iter()
      .find(|entry| entry.key == b"k")
      .cloned()
      .ok_or("prewrite must carry the buffered key")?;
    assert_eq!(entry.op, MutOp::Put);
    assert_eq!(entry.value, b"new");
    Ok::<_, Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn cancelled_region_probe_preserves_writes_for_retry() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let backend = RecordingBackend::new(None);
    backend.cold.set(true);
    backend.one_pc_commit.set(true);
    let mut txn = txn_with(backend.clone()).await?;
    txn.put(b"k", b"value")?;
    let outcome = hio::select(txn.commit_in_place(), wait_flag(backend.warming.clone())).await;
    assert!(matches!(outcome, Either::Right(())));
    assert!(!backend.prewrite_entered.get());
    backend.cold.set(false);
    assert_eq!(txn.commit_in_place().await?.kind, CommitKind::OnePc);
    assert_eq!(backend.prewrite_li.borrow()[0].value, b"value");
    assert!(txn.rollback_in_place().await.is_err());
    assert!(backend.rollback_li.borrow().is_empty());
    Ok::<_, KvError>(())
  })?;
  Ok(())
}

#[test]
fn cancelled_fast_prewrite_forbids_explicit_rollback() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    for forbid_one_pc in [false, true] {
      let backend = RecordingBackend::new(None);
      backend.prewrite_blocked.set(true);
      let cfg = TxnCfg {
        forbid_one_pc,
        ..TxnCfg::optimistic()
      };
      let mut txn = TiKvTxn::begin(backend.clone(), cfg, TimeoutBudget::empty()).await?;
      txn.put(b"k", b"value")?;
      txn.put(b"z", b"second")?;
      let entered = wait_flag(backend.prewrite_entered.clone());
      assert!(matches!(
        hio::select(txn.commit_in_place(), entered).await,
        Either::Right(())
      ));
      assert!(txn.rollback_in_place().await.is_err());
      drop(txn);
      hio::yield_now().await;
      assert!(backend.rollback_li.borrow().is_empty());
    }
    Ok::<_, KvError>(())
  })?;
  Ok(())
}

#[test]
fn cancelled_tso_after_one_pc_declined_allows_rollback() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let backend = RecordingBackend::new(None);
    let mut txn = txn_with(backend.clone()).await?;
    txn.put(b"k", b"value")?;
    let before = backend.tso_cnt.get();
    backend.tso_blocked.set(true);
    let entered = wait_flag(backend.prewrite_entered.clone());
    assert!(matches!(
      hio::select(txn.commit_in_place(), entered).await,
      Either::Right(())
    ));
    assert_eq!(backend.tso_cnt.get(), before + 1);
    txn.rollback_in_place().await?;
    txn.rollback_in_place().await?;
    assert_eq!(*backend.rollback_li.borrow(), [vec![b"k".to_vec()]]);
    Ok::<_, KvError>(())
  })?;
  Ok(())
}

#[test]
fn cancelled_prewrite_restores_the_buffer_for_rollback() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let backend = RecordingBackend::new(None);
    backend.prewrite_blocked.set(true);
    let entered = Rc::clone(&backend.prewrite_entered);
    let rollback_li = Rc::clone(&backend.rollback_li);
    let cfg = TxnCfg {
      forbid_one_pc: true,
      forbid_async_commit: true,
      ..TxnCfg::optimistic()
    };
    let mut txn = TiKvTxn::begin(backend, cfg, TimeoutBudget::empty()).await?;
    txn.put(b"k", b"value")?;
    let outcome = hio::select(txn.commit(), wait_flag(entered)).await;
    assert!(
      matches!(outcome, Either::Right(())),
      "commit must be cancelled while the prewrite is in flight"
    );
    // The consuming commit drops the transaction on cancellation; `Drop` must
    // roll back the key that the pending guard restored to the buffer.
    let mut rolled_back = false;
    for _ in 0..256 {
      if rollback_li.borrow().iter().flatten().any(|key| key == b"k") {
        rolled_back = true;
        break;
      }
      hio::yield_now().await;
    }
    assert!(
      rolled_back,
      "drop must roll back the key restored from the cancelled prewrite"
    );
    Ok::<_, KvError>(())
  })?;
  Ok(())
}

#[test]
fn cancelled_pessimistic_lock_releases_acquired_keys() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let backend = RecordingBackend::new(None);
    backend.pessimistic_blocked.set(true);
    let entered = Rc::clone(&backend.pessimistic_entered);
    let rollback_li = Rc::clone(&backend.pessimistic_rollback_li);
    let mut txn = txn_with(backend).await?;
    txn.ensure_primary(b"k");
    let key_li = vec![b"k".to_vec()];
    let outcome = hio::select(txn.lock(&key_li, false), wait_flag(entered)).await;
    assert!(
      matches!(outcome, Either::Right(())),
      "the lock request must be cancelled while the backend call is in flight"
    );
    for _ in 0..64 {
      if !rollback_li.borrow().is_empty() {
        break;
      }
      hio::yield_now().await;
    }
    let released = rollback_li.borrow().iter().flatten().any(|key| key == b"k");
    assert!(
      released,
      "a cancelled lock request must release the keys it acquired"
    );
    Ok::<_, KvError>(())
  })?;
  Ok(())
}

#[test]
fn lock_key_does_not_downgrade_a_flushed_write() -> TestResult {
  // A write already buffered keeps its value when the same key is later locked;
  // the merge is checked without touching the backend.
  let mut state = TxnState::new(100, TxnCfg::optimistic());
  state.record(MutationEntry::put(b"k", b"v")).expect("put");
  state
    .record(MutationEntry::lock(b"k"))
    .expect("lock after put");
  let entry = state
    .mutation_li()
    .iter()
    .find(|entry| entry.key == b"k")
    .expect("buffered key");
  assert_eq!(entry.op, MutOp::Put);
  assert_eq!(entry.value, b"v");
  Ok(())
}

/// One lock owned by a transaction that started at `lock_ts`.
fn owned_lock(primary: &[u8], lock_ts: u64, min_commit_ts: u64, async_commit: bool) -> LockedKey {
  LockedKey {
    key: primary.to_vec(),
    lock_ts,
    primary: primary.to_vec(),
    ttl: 3_000,
    lock_type: 0,
    min_commit_ts,
    use_async_commit: async_commit,
    secondary_li: Vec::new(),
    txn_size: 1,
    for_update_ts: 0,
    shared_lock_li: Vec::new(),
  }
}

#[test]
fn async_commit_lock_invisible_to_read_is_bypassed_without_rpc() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let backend = RecordingBackend::new(None);
    let resolver = LockResolver::new(backend.clone());
    let lock = owned_lock(b"k", 42, 200, true);
    let outcome = resolver
      .resolve_at(&lock, 100, TimeoutBudget::empty(), Instant::now(), None)
      .await?;
    assert_eq!(outcome, ResolveOutcome::Committed(200));
    assert_eq!(backend.status_cnt.get(), 0, "0-RTT bypass needs no probe");
    assert_eq!(
      backend.resolve_cnt.get(),
      0,
      "0-RTT bypass resolves nothing"
    );
    assert!(resolver.cache().borrow().bypass_start_li(100).contains(&42));
    Ok::<(), KvError>(())
  })?;
  Ok(())
}

#[test]
fn resolved_status_is_reused_across_requests() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let backend = RecordingBackend::new(None);
    backend.status_commit_ts.set(150);
    let status = Rc::new(RefCell::new(TxnStatusCache::new()));
    let lock = owned_lock(b"k", 42, 0, false);
    let first = LockResolver::with_caches(
      backend.clone(),
      Rc::new(RefCell::new(ResolvedLockCache::new())),
      Rc::clone(&status),
    );
    assert_eq!(
      first
        .resolve_at(&lock, 99, TimeoutBudget::empty(), Instant::now(), None)
        .await?,
      ResolveOutcome::Committed(150)
    );
    assert_eq!(backend.status_cnt.get(), 1);
    // A second request shares the core-wide status cache but has its own
    // per-request bypass hints.
    let second = LockResolver::with_caches(
      backend.clone(),
      Rc::new(RefCell::new(ResolvedLockCache::new())),
      status,
    );
    assert_eq!(
      second
        .resolve_at(&lock, 99, TimeoutBudget::empty(), Instant::now(), None)
        .await?,
      ResolveOutcome::Committed(150)
    );
    assert_eq!(
      backend.status_cnt.get(),
      1,
      "a cached status must skip CheckTxnStatus"
    );
    assert_eq!(backend.resolve_cnt.get(), 2);
    Ok::<(), KvError>(())
  })?;
  Ok(())
}

#[test]
fn pessimistic_force_mode_is_exclusive_to_single_keys() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let backend = RecordingBackend::new(None);
    let mut txn = txn_with(backend.clone()).await?;
    txn.put(b"a", b"1")?;
    txn.lock(&[b"a".to_vec(), b"b".to_vec()], false).await?;
    txn.lock(&[b"c".to_vec()], false).await?;
    txn.lock_shared(&[b"d".to_vec()], false).await?;
    backend
      .pessimistic_result_li
      .borrow_mut()
      .push_back(Ok(PessimisticResp {
        value_li: vec![Some(Vec::new()), None],
        ..PessimisticResp::default()
      }));
    let fetched = txn
      .lock_and_fetch_li(&[b"e".to_vec(), b"f".to_vec()], false, false)
      .await?;
    assert_eq!(fetched, [Some(Vec::new()), None]);
    let req_li = backend.pessimistic_req_li.borrow();
    let [batch, single, shared, fetch] = req_li.as_slice() else {
      return Err(KvError::RegionError("unexpected lock request count"));
    };
    assert_eq!(batch.key_li.len(), 2);
    assert!(!batch.force_single);
    assert!(!batch.return_value);
    assert!(!fetch.force_single && fetch.return_value);
    assert!(single.force_single && single.return_value);
    assert!(shared.is_shared && !shared.force_single);
    Ok::<(), KvError>(())
  })?;
  Ok(())
}

#[test]
fn structured_write_conflict_retries_without_tso() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let backend = RecordingBackend::new(None);
    backend
      .pessimistic_result_li
      .borrow_mut()
      .push_back(Err(KvError::WriteConflict { conflict_ts: 500 }));
    let mut txn = txn_with(backend.clone()).await?;
    // `begin` allocated the start timestamp; the conflict path must not need one.
    backend.tso_cnt.set(0);
    txn.put(b"a", b"1")?;
    txn.lock(&[b"a".to_vec()], false).await?;
    assert_eq!(txn.state().for_update_ts(), 500);
    assert_eq!(
      backend.tso_cnt.get(),
      0,
      "conflict_ts must avoid a TSO round trip"
    );
    let req_li = backend.pessimistic_req_li.borrow();
    assert_eq!(req_li.len(), 2);
    assert_eq!(req_li[1].for_update_ts, 500);
    Ok::<(), KvError>(())
  })?;
  Ok(())
}

#[test]
fn structured_conflict_advances_by_the_commit_timestamp() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    for retryable in ["write conflict", ""] {
      let backend = RecordingBackend::new(None);
      let proto = roundtrip_key_error(conflict_key_error(
        retryable,
        90,
        150,
        WriteConflictReason::PessimisticRetry,
      ));
      backend
        .pessimistic_result_li
        .borrow_mut()
        .push_back(Err(TiKvClient::key_error(proto)));
      let mut txn = txn_with(backend.clone()).await?;
      // `begin` allocated the start timestamp; the conflict path must not need one.
      backend.tso_cnt.set(0);
      txn.put(b"a", b"1")?;
      txn.lock(&[b"a".to_vec()], false).await?;
      let req_li = backend.pessimistic_req_li.borrow();
      assert_eq!(
        req_li.len(),
        2,
        "exactly one retry with retryable text {retryable:?}"
      );
      assert!(
        req_li[1].for_update_ts >= 150,
        "the retry must use the conflict commit timestamp"
      );
      assert_eq!(
        backend.tso_cnt.get(),
        0,
        "the structured conflict must not allocate a TSO"
      );
      assert!(txn.state().for_update_ts() >= 150);
    }
    Ok::<(), KvError>(())
  })?;
  Ok(())
}

#[test]
fn pessimistic_lock_without_conflict_makes_one_request() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let backend = RecordingBackend::new(None);
    let mut txn = txn_with(backend.clone()).await?;
    backend.tso_cnt.set(0);
    txn.put(b"a", b"1")?;
    txn.lock(&[b"a".to_vec()], false).await?;
    assert_eq!(backend.pessimistic_req_li.borrow().len(), 1);
    assert_eq!(backend.tso_cnt.get(), 0);
    Ok::<(), KvError>(())
  })?;
  Ok(())
}

#[test]
fn conflict_without_a_usable_timestamp_keeps_the_plain_retry() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let text_only = KeyError {
      retryable: "write conflict".to_owned(),
      ..KeyError::default()
    };
    let zero_commit = conflict_key_error(
      "write conflict",
      90,
      0,
      WriteConflictReason::PessimisticRetry,
    );
    let other_reason = conflict_key_error(
      "write conflict",
      90,
      150,
      WriteConflictReason::SelfRolledBack,
    );
    for (label, proto) in [
      ("text only", text_only),
      ("zero commit ts", zero_commit),
      ("other reason", other_reason),
    ] {
      let error = TiKvClient::key_error(roundtrip_key_error(proto));
      assert!(
        matches!(error, KvError::Conflict),
        "{label} must fall back to the plain conflict retry"
      );
    }
    Ok::<(), KvError>(())
  })?;
  Ok(())
}

#[test]
fn non_increasing_conflict_timestamp_ends_without_a_retry() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let backend = RecordingBackend::new(None);
    let proto = roundtrip_key_error(conflict_key_error(
      "write conflict",
      90,
      100,
      WriteConflictReason::PessimisticRetry,
    ));
    backend
      .pessimistic_result_li
      .borrow_mut()
      .push_back(Err(TiKvClient::key_error(proto)));
    let mut txn = txn_with(backend.clone()).await?;
    backend.tso_cnt.set(0);
    txn.put(b"a", b"1")?;
    let error = txn
      .lock(&[b"a".to_vec()], false)
      .await
      .expect_err("a stale conflict timestamp cannot advance the lock");
    assert!(matches!(error, KvError::WriteConflict { conflict_ts: 100 }));
    assert_eq!(backend.pessimistic_req_li.borrow().len(), 1);
    assert_eq!(backend.tso_cnt.get(), 0);
    Ok::<(), KvError>(())
  })?;
  Ok(())
}

#[test]
fn sustained_structured_conflict_stops_at_the_round_limit() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let backend = RecordingBackend::new(None);
    {
      let mut result_li = backend.pessimistic_result_li.borrow_mut();
      for conflict_ts in 101..=164 {
        result_li.push_back(Err(KvError::WriteConflict { conflict_ts }));
      }
    }
    let mut txn = txn_with(backend.clone()).await?;
    backend.tso_cnt.set(0);
    txn.put(b"a", b"1")?;
    let error = txn
      .lock(&[b"a".to_vec()], false)
      .await
      .expect_err("a conflict that never resolves must stop");
    assert!(matches!(error, KvError::Timeout(TimeoutKind::Lock)));
    // Every round advances past the reported commit timestamp without a TSO.
    assert_eq!(backend.pessimistic_req_li.borrow().len(), 64);
    assert_eq!(backend.tso_cnt.get(), 0);
    Ok::<(), KvError>(())
  })?;
  Ok(())
}

#[test]
fn force_lock_advances_for_update_ts_to_conflict_ts() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let backend = RecordingBackend::new(None);
    {
      let mut result_li = backend.pessimistic_result_li.borrow_mut();
      result_li.push_back(Ok(PessimisticResp {
        value_li: vec![Some(b"v".to_vec())],
        force_li: vec![ForceLockResult {
          key: b"a".to_vec(),
          value: Some(b"v".to_vec()),
          conflict_ts: 105,
        }],
        ..PessimisticResp::default()
      }));
      // A concurrent writer committed at 106, one tick after the forced lock.
      result_li.push_back(Err(KvError::WriteConflict { conflict_ts: 106 }));
    }
    let mut txn = txn_with(backend.clone()).await?;
    txn.put(b"a", b"1")?;
    txn.lock(&[b"a".to_vec()], false).await?;
    assert_eq!(
      txn.state().for_update_ts(),
      105,
      "force lock must advance for_update_ts to the conflict timestamp itself"
    );
    // The next request uses 105, so a commit at 106 is still a conflict and
    // must trigger a retry instead of passing a strict `106 > 106` comparison.
    txn.lock(&[b"a".to_vec()], false).await?;
    assert_eq!(txn.state().for_update_ts(), 106);
    let req_li = backend.pessimistic_req_li.borrow();
    assert_eq!(req_li.len(), 3);
    assert_eq!(req_li[1].for_update_ts, 105);
    assert_eq!(req_li[2].for_update_ts, 106);
    Ok::<(), KvError>(())
  })?;
  Ok(())
}

#[test]
fn uncertain_pessimistic_lock_rolls_back_only_new_keys() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let case_li = [
      ("timeout", KvError::Timeout(TimeoutKind::Lock)),
      ("disconnect", KvError::Grpc(GrpcError::Closed)),
      (
        "undetermined",
        KvError::RegionError("pessimistic lock result is undetermined"),
      ),
    ];
    for (label, err) in case_li {
      let backend = RecordingBackend::new(None);
      let mut txn = txn_with(backend.clone()).await?;
      let held_li = vec![b"held".to_vec(), b"held2".to_vec()];
      txn.ensure_primary(b"held");
      txn.lock(&held_li, false).await?;
      backend.pessimistic_result_li.borrow_mut().push_back(Err(err));
      let request_li = vec![b"new".to_vec(), b"held".to_vec()];
      let result = txn.lock(&request_li, false).await;
      assert!(result.is_err(), "{label}: uncertain lock must fail");
      for _ in 0..64 {
        if !backend.pessimistic_rollback_li.borrow().is_empty() {
          break;
        }
        hio::yield_now().await;
      }
      let rollback_li = backend.pessimistic_rollback_li.borrow();
      let first = rollback_li
        .first()
        .unwrap_or_else(|| panic!("{label}: uncertain lock must roll back new keys"));
      assert_eq!(
        first,
        &vec![b"new".to_vec()],
        "{label}: rollback must contain only the new request key"
      );
      assert!(
        !first.iter().any(|key| key == b"held"),
        "{label}: held keys must never be released"
      );
      assert!(txn.state().has_lock(b"held"), "{label}: held lock stays recorded");
      assert!(
        !txn.state().has_lock(b"new"),
        "{label}: failed key stays unrecorded"
      );
    }
    Ok::<(), KvError>(())
  })?;
  Ok(())
}

#[test]
fn pipelined_flush_keeps_four_generations_in_flight() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let backend = RecordingBackend::new(None);
    backend.flush_gate.set(false);
    let mut txn = txn_with(backend.clone()).await?;
    for idx in 0..4_u8 {
      txn.put(format!("k{idx}").as_bytes(), b"v")?;
      txn.flush_chunk().await?;
    }
    // Let every spawned flush task reach its first poll.
    for _ in 0..8 {
      hio::yield_now().await;
    }
    assert_eq!(backend.flush_max.get(), 4);
    assert_eq!(backend.flush_started.get(), 4);
    backend.flush_gate.set(true);
    txn.commit().await?;
    assert_eq!(backend.flush_started.get(), 0);
    Ok::<(), KvError>(())
  })?;
  Ok(())
}

#[test]
fn same_region_read_only_lock_is_fused_into_one_pc() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let backend = RecordingBackend::new(None);
    backend.one_pc_commit.set(true);
    let mut txn = txn_with(backend.clone()).await?;
    txn.put(b"a", b"1")?;
    // A read-only pessimistic lock in the write region must not force 2PC.
    txn.lock(&[b"b".to_vec()], false).await?;
    let outcome = txn.commit().await?;
    assert_eq!(outcome.kind, CommitKind::OnePc);
    let prewrite_li = backend.prewrite_li.borrow();
    assert!(
      prewrite_li
        .iter()
        .any(|entry| entry.key == b"b" && entry.op == MutOp::Lock),
      "the read-only lock must be prewritten as Op::Lock"
    );
    assert!(
      backend.pessimistic_rollback_li.borrow().is_empty(),
      "a fused lock needs no phase-two rollback"
    );
    Ok::<(), KvError>(())
  })?;
  Ok(())
}

#[test]
fn failed_older_flush_chunk_keeps_a_newer_chunk_flushed() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let backend = RecordingBackend::new(None);
    backend
      .flush_result_li
      .borrow_mut()
      .push_back(Err(KvError::Timeout(TimeoutKind::Lock)));
    let mut txn = txn_with(backend).await?;
    for (key, value) in [
      (b"a".as_slice(), b"1".as_slice()),
      (b"b".as_slice(), b"2".as_slice()),
      (b"c".as_slice(), b"3".as_slice()),
      (b"d".as_slice(), b"4".as_slice()),
    ] {
      txn.put(key, value)?;
      assert_eq!(txn.flush_chunk().await?, 1);
    }
    // The fifth chunk joins the oldest one, whose failure must not revoke the
    // keys already persisted by the newer chunks.
    txn.put(b"e", b"5")?;
    let error = txn
      .flush_chunk()
      .await
      .expect_err("the oldest chunk failed");
    assert!(matches!(error, KvError::Timeout(TimeoutKind::Lock)));
    let state = txn.state();
    assert!(state.is_flushed(), "a successful newer chunk stays flushed");
    let flushed_li = state.flushed_key_li();
    assert!(
      !flushed_li.iter().any(|key| key.as_slice() == b"a"),
      "the failed chunk key is revoked"
    );
    assert!(
      flushed_li.iter().any(|key| key.as_slice() == b"b"),
      "a key of a successful chunk survives"
    );
    Ok::<(), KvError>(())
  })?;
  Ok(())
}

#[test]
fn cancelled_finish_oldest_keeps_the_in_flight_generation() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let backend = RecordingBackend::new(None);
    backend.flush_gate.set(false);
    backend
      .flush_gen_result_li
      .borrow_mut()
      .push((1, Err(KvError::Timeout(TimeoutKind::Lock))));
    let mut txn = txn_with(backend.clone()).await?;
    for idx in 0..4_u8 {
      txn.put(format!("k{idx}").as_bytes(), b"v")?;
      assert_eq!(txn.flush_chunk().await?, 1);
    }
    let started = Rc::clone(&backend.flush_started);
    let ready = async move {
      while started.get() < 4 {
        hio::yield_now().await;
      }
    };
    // The fifth chunk must join the oldest generation, which is still blocked.
    txn.put(b"k4", b"v")?;
    let outcome = hio::select(txn.flush_chunk(), ready).await;
    assert!(
      matches!(outcome, Either::Right(())),
      "the fifth chunk must wait on the oldest generation"
    );
    // Release the backend: the transaction still owns the cancelled generation.
    backend.flush_gate.set(true);
    let error = txn
      .get(b"k0")
      .await
      .expect_err("a reader observes the cancelled generation failure");
    assert!(
      matches!(error, KvError::Timeout(TimeoutKind::Lock)),
      "the original failure class survives the cancellation"
    );
    let error = txn
      .commit_in_place()
      .await
      .expect_err("commit observes the cancelled generation failure");
    assert!(matches!(error, KvError::Timeout(TimeoutKind::Lock)));
    let rollback_li = Rc::clone(&backend.rollback_li);
    txn.rollback().await?;
    let mut keys = rollback_li.borrow()[0].clone();
    keys.sort();
    assert_eq!(
      keys,
      [
        b"k0".to_vec(),
        b"k1".to_vec(),
        b"k2".to_vec(),
        b"k3".to_vec(),
        b"k4".to_vec(),
      ],
      "rollback covers every flushed and buffered key exactly once"
    );
    Ok::<(), KvError>(())
  })?;
  Ok(())
}

#[test]
fn cancelled_finish_flush_keeps_the_first_failure() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let backend = RecordingBackend::new(None);
    backend.flush_gate.set(false);
    backend.flush_block_from.set(2);
    backend
      .flush_gen_result_li
      .borrow_mut()
      .push((1, Err(KvError::Timeout(TimeoutKind::Lock))));
    let mut txn = txn_with(backend.clone()).await?;
    txn.put(b"a", b"1")?;
    txn.flush_chunk().await?;
    while backend.flush_done_cnt.get() < 1 {
      hio::yield_now().await;
    }
    txn.put(b"b", b"2")?;
    txn.flush_chunk().await?;
    let wait_gen = Rc::clone(&backend.flush_wait_gen);
    let blocked = async move {
      while wait_gen.get() < 2 {
        hio::yield_now().await;
      }
    };
    // The first generation already failed; the commit hangs on the second.
    let outcome = hio::select(txn.commit_in_place(), blocked).await;
    assert!(
      matches!(outcome, Either::Right(())),
      "commit must wait on the second generation"
    );
    backend.flush_gate.set(true);
    // The cancelled commit must not drop the failure or the hanging generation.
    let error = txn
      .commit_in_place()
      .await
      .expect_err("the first generation failure is not lost");
    assert!(matches!(error, KvError::Timeout(TimeoutKind::Lock)));
    let rollback_li = Rc::clone(&backend.rollback_li);
    txn.rollback().await?;
    let mut keys = rollback_li.borrow()[0].clone();
    keys.sort();
    assert_eq!(
      keys,
      [b"a".to_vec(), b"b".to_vec()],
      "rollback covers the failed and the hanging generation"
    );
    Ok::<(), KvError>(())
  })?;
  Ok(())
}

#[test]
fn settle_flush_restores_the_original_failure_sqlstate() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let backend = RecordingBackend::new(None);
    backend
      .flush_result_li
      .borrow_mut()
      .push_back(Err(KvError::Timeout(TimeoutKind::Lock)));
    let mut txn = txn_with(backend).await?;
    txn.put(b"k", b"v")?;
    txn.flush_chunk().await?;
    let error = txn
      .get(b"k")
      .await
      .expect_err("a reader observes the failed chunk");
    assert!(
      matches!(error, KvError::Timeout(TimeoutKind::Lock)),
      "the original failure class is restored"
    );
    assert_eq!(error.sqlstate(), "55P03");
    Ok::<(), KvError>(())
  })?;
  Ok(())
}
