//! Pessimistic locking, lock waits, shared locks and commit-shape contracts.

use std::{
  error,
  rc::Rc,
  slice,
  time::{Duration, Instant},
};

use anydb_base::{Error as BaseError, TimeoutBudget, TimeoutKind};
use anydb_kv::{
  ASYNC_COMMIT_MAX_MUTATION_CNT, ASYNC_COMMIT_MAX_SECONDARY_KEY_BYTE, CommitPlan,
  DEFAULT_LOCK_TTL_MS, KvError, MutationEntry, ONE_PC_MAX_MUTATION_CNT, ReadMode, TxnCfg, TxnMode,
  rpc::{HeartbeatReq, KvTxnRpc, PrewriteReq, RollbackReq},
};
use anydb_kv_mock::{MockCluster, MockTiKvClient, begin_mock};
use anydb_kv_proto::kvrpcpb::Op;
use anydb_tuple::encode_i64;
use hio::{MockRuntime, Runtime, time::sleep};

type TestResult = Result<(), Box<dyn error::Error>>;

fn row_key(table: i64, handle: &[u8]) -> Vec<u8> {
  let mut key = vec![b't'];
  key.extend_from_slice(&encode_i64(table));
  key.extend_from_slice(b"_r");
  key.extend_from_slice(handle);
  key
}

fn cfg(mode: TxnMode, read_mode: ReadMode) -> TxnCfg {
  TxnCfg {
    mode,
    read_mode,
    ..TxnCfg::new()
  }
}

/// Pessimistic configuration that waits on an active lock instead of stealing it.
fn shared_cfg() -> TxnCfg {
  TxnCfg {
    mode: TxnMode::Pessimistic,
    ..TxnCfg::new()
  }
}

#[test]
fn pessimistic_force_lock_and_wait_timeout() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let key = row_key(1024, b"lock");
    let mut owner = begin_mock(
      cluster.clone(),
      codec.clone(),
      cfg(TxnMode::Pessimistic, ReadMode::Leader),
      TimeoutBudget::empty(),
    )
    .await?;
    owner.put(&key, b"owned")?;
    owner.lock(slice::from_ref(&key), false).await?;
    assert!(cluster.last_force_single());
    assert_eq!(cluster.lock_cnt(), 1);

    let mut waiter = begin_mock(
      cluster.clone(),
      codec.clone(),
      cfg(TxnMode::Pessimistic, ReadMode::Leader),
      TimeoutBudget::empty(),
    )
    .await?;
    waiter.put(&key, b"other")?;
    match waiter.lock(slice::from_ref(&key), true).await {
      Err(KvError::KeyLocked(locked)) => assert_eq!(locked.lock_ts, owner.start_ts()),
      _other => return Err(KvError::RegionError("expected a locked key")),
    }

    let mut timed = begin_mock(
      cluster.clone(),
      codec.clone(),
      cfg(TxnMode::Pessimistic, ReadMode::Leader),
      TimeoutBudget::new(None, None, Some(Instant::now() + Duration::from_millis(5))),
    )
    .await?;
    timed.put(&key, b"timed")?;
    let other = row_key(1024, b"lock-batch");
    let batch_li = vec![key.clone(), other];
    let err = match timed.lock(&batch_li, false).await {
      Err(err) => err,
      Ok(()) => return Err(KvError::RegionError("expected a lock timeout")),
    };
    assert!(
      matches!(err, KvError::Timeout(TimeoutKind::Lock)),
      "unexpected: {err:?}"
    );
    assert_eq!(BaseError::from(err).sqlstate(), "55P03");
    Ok::<(), KvError>(())
  })?;
  Ok(())
}

#[test]
fn contended_lock_reports_the_holder() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let key = row_key(1024, b"force");
    let mut owner = begin_mock(
      cluster.clone(),
      codec.clone(),
      cfg(TxnMode::Pessimistic, ReadMode::Leader),
      TimeoutBudget::empty(),
    )
    .await?;
    owner.put(&key, b"owner")?;
    owner.lock(slice::from_ref(&key), false).await?;

    let mut contender = begin_mock(
      cluster.clone(),
      codec.clone(),
      cfg(TxnMode::Pessimistic, ReadMode::Leader),
      TimeoutBudget::empty(),
    )
    .await?;
    contender.put(&key, b"contender")?;
    match contender.lock(slice::from_ref(&key), true).await {
      Err(KvError::KeyLocked(locked)) => assert_eq!(locked.lock_ts, owner.start_ts()),
      _other => return Err(KvError::RegionError("expected a locked key")),
    }
    assert_eq!(
      cluster.lock_owner(&codec.pack_key(&key)),
      Some(owner.start_ts())
    );
    Ok::<(), KvError>(())
  })?;
  Ok(())
}

#[test]
fn batch_lock_uses_normal_wake_up_mode() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let first = row_key(1024, b"b1");
    let second = row_key(1024, b"b2");
    let mut txn = begin_mock(
      cluster.clone(),
      codec,
      cfg(TxnMode::Pessimistic, ReadMode::Leader),
      TimeoutBudget::empty(),
    )
    .await?;
    txn.put(&first, b"1")?;
    txn.lock(&[first.clone(), second.clone()], false).await?;
    assert!(!cluster.last_force_single());
    assert_eq!(cluster.lock_cnt(), 2);
    Ok::<(), KvError>(())
  })?;
  Ok(())
}

#[test]
fn heartbeat_renews_the_lock_lease() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let key = row_key(1024, b"hb");
    let mut txn = begin_mock(
      cluster.clone(),
      codec.clone(),
      TxnCfg {
        mode: TxnMode::Pessimistic,
        lock_ttl_cap_ms: 1_000,
        ..TxnCfg::new()
      },
      TimeoutBudget::empty(),
    )
    .await?;
    txn.put(&key, b"v")?;
    txn.lock(slice::from_ref(&key), false).await?;
    let renewed = txn
      .client()
      .heartbeat(HeartbeatReq {
        primary: key.clone(),
        start_ts: txn.start_ts(),
        ttl: 1_000,
        budget: TimeoutBudget::empty(),
        now: Instant::now(),
        request_source: None,
      })
      .await?;
    assert_eq!(renewed, 1_000);
    assert_eq!(cluster.lock_ttl(&codec.pack_key(&key)), Some(1_000));
    Ok::<(), KvError>(())
  })?;
  Ok(())
}

#[test]
fn expired_budget_maps_to_57014_and_25p04() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let key = row_key(1024, b"expire");
    let past = Instant::now() - Duration::from_millis(1);

    let mut statement = begin_mock(
      cluster.clone(),
      codec.clone(),
      cfg(TxnMode::Pessimistic, ReadMode::Leader),
      TimeoutBudget::new(Some(past), None, None),
    )
    .await?;
    statement.put(&key, b"v")?;
    let err = match statement.lock(slice::from_ref(&key), false).await {
      Err(err) => err,
      Ok(()) => return Err(KvError::RegionError("expected a statement timeout")),
    };
    assert!(matches!(err, KvError::Timeout(TimeoutKind::Statement)));
    assert_eq!(BaseError::from(err).sqlstate(), "57014");
    assert_eq!(cluster.lock_cnt(), 0);

    let mut txn_timeout = begin_mock(
      cluster.clone(),
      codec,
      cfg(TxnMode::Pessimistic, ReadMode::Leader),
      TimeoutBudget::new(None, Some(past), None),
    )
    .await?;
    txn_timeout.put(&key, b"v")?;
    let err = match txn_timeout.lock(slice::from_ref(&key), false).await {
      Err(err) => err,
      Ok(()) => return Err(KvError::RegionError("expected a transaction timeout")),
    };
    assert!(matches!(err, KvError::Timeout(TimeoutKind::Transaction)));
    assert_eq!(BaseError::from(err).sqlstate(), "25P04");
    Ok::<(), KvError>(())
  })?;
  Ok(())
}

#[test]
fn mock_partial_lock_conflict_leaks_no_key() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let first = row_key(1024, b"free");
    let second = row_key(1024, b"busy");
    let mut owner = begin_mock(
      cluster.clone(),
      codec.clone(),
      cfg(TxnMode::Pessimistic, ReadMode::Leader),
      TimeoutBudget::empty(),
    )
    .await?;
    owner.put(&second, b"busy")?;
    owner.lock(slice::from_ref(&second), false).await?;
    assert_eq!(cluster.lock_cnt(), 1);

    let mut contender = begin_mock(
      cluster.clone(),
      codec,
      cfg(TxnMode::Pessimistic, ReadMode::Leader),
      TimeoutBudget::empty(),
    )
    .await?;
    contender.put(&first, b"free")?;
    let err = match contender.lock(&[first, second], true).await {
      Err(err) => err,
      Ok(()) => return Err(KvError::RegionError("expected a locked key")),
    };
    assert!(matches!(err, KvError::KeyLocked(_)));
    assert_eq!(cluster.lock_cnt(), 1, "partial lock leaked");
    Ok::<(), KvError>(())
  })?;
  Ok(())
}

#[test]
fn sub_millisecond_budget_does_not_block_uncontended_lock() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let key = row_key(1024, b"fast");
    let deadline = Instant::now() + Duration::from_micros(500);
    let mut txn = begin_mock(
      cluster.clone(),
      codec,
      cfg(TxnMode::Pessimistic, ReadMode::Leader),
      TimeoutBudget::new(Some(deadline), None, None),
    )
    .await?;
    txn.put(&key, b"value")?;
    txn.lock(slice::from_ref(&key), false).await?;
    assert_eq!(cluster.lock_cnt(), 1);
    Ok::<(), KvError>(())
  })?;
  Ok(())
}

#[test]
fn rollback_releases_lock_after_budget_expires() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let key = row_key(1024, b"expired-rollback");
    let deadline = Instant::now() + Duration::from_millis(5);
    let mut txn = begin_mock(
      cluster.clone(),
      codec,
      cfg(TxnMode::Pessimistic, ReadMode::Leader),
      TimeoutBudget::new(Some(deadline), None, None),
    )
    .await?;
    txn.put(&key, b"value")?;
    txn.lock(slice::from_ref(&key), false).await?;
    assert_eq!(cluster.lock_cnt(), 1);
    sleep(Duration::from_millis(20)).await;
    txn.rollback().await?;
    assert_eq!(cluster.lock_cnt(), 0);
    Ok::<(), KvError>(())
  })?;
  Ok(())
}

#[test]
fn failed_lock_keeps_earlier_lock_until_rollback() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let held = row_key(1024, b"expired-held");
    let free = row_key(1024, b"expired-free");
    let deadline = Instant::now() + Duration::from_millis(5);
    let mut txn = begin_mock(
      cluster.clone(),
      codec,
      cfg(TxnMode::Pessimistic, ReadMode::Leader),
      TimeoutBudget::new(Some(deadline), None, None),
    )
    .await?;
    txn.put(&held, b"value")?;
    txn.lock(slice::from_ref(&held), false).await?;
    assert_eq!(cluster.lock_cnt(), 1);
    sleep(Duration::from_millis(20)).await;
    let err = match txn.lock(slice::from_ref(&free), false).await {
      Err(err) => err,
      Ok(()) => return Err(KvError::RegionError("expected a statement timeout")),
    };
    assert!(matches!(err, KvError::Timeout(TimeoutKind::Statement)));
    // A failed statement must not release a lock an earlier statement of the
    // same transaction still owns; only the transaction's own rollback does.
    assert_eq!(
      cluster.lock_cnt(),
      1,
      "a failed statement released an earlier statement's lock"
    );
    txn.rollback().await?;
    assert_eq!(cluster.lock_cnt(), 0, "rollback leaked a lock");
    Ok::<(), KvError>(())
  })?;
  Ok(())
}

#[test]
fn pessimistic_rollback_sends_bumped_for_update_ts() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let key = row_key(1024, b"bumped");
    // A commit newer than the reader's `for_update_ts` makes the single-key
    // lock force-commit at that timestamp, bumping `for_update_ts` above the
    // transaction's own start_ts.
    let mut early = begin_mock(
      cluster.clone(),
      codec.clone(),
      cfg(TxnMode::Pessimistic, ReadMode::Leader),
      TimeoutBudget::empty(),
    )
    .await?;
    let start_ts = early.start_ts();
    let commit_ts = start_ts.saturating_add(10);
    cluster.commit_write(
      vec![(codec.pack_key(&key), Some(b"late".to_vec()))],
      start_ts.saturating_add(1),
      commit_ts,
      0,
    );
    early.put(&key, b"early")?;
    early.lock(slice::from_ref(&key), false).await?;
    let contender = early;
    let bumped = contender.state().for_update_ts;
    assert!(bumped > contender.start_ts());
    assert_eq!(
      cluster.lock_owner(&codec.pack_key(&key)),
      Some(contender.start_ts())
    );

    let client = MockTiKvClient::new(cluster.clone(), codec.clone());
    // Rolling back with the original start_ts must not silently release a lock
    // whose for_update_ts was bumped.
    client
      .pessimistic_rollback(RollbackReq {
        key_li: vec![key.clone()],
        start_ts: contender.start_ts(),
        for_update_ts: contender.start_ts(),
        budget: TimeoutBudget::empty(),
        now: Instant::now(),
      })
      .await?;
    assert_eq!(
      cluster.lock_owner(&codec.pack_key(&key)),
      Some(contender.start_ts())
    );

    client
      .pessimistic_rollback(RollbackReq {
        key_li: vec![key.clone()],
        start_ts: contender.start_ts(),
        for_update_ts: bumped,
        budget: TimeoutBudget::empty(),
        now: Instant::now(),
      })
      .await?;
    assert_eq!(cluster.lock_owner(&codec.pack_key(&key)), None);
    Ok::<(), KvError>(())
  })?;
  Ok(())
}

#[test]
fn shared_pessimistic_lock_primary_commits_as_shared_prewrite() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let key = row_key(1024, b"shared-primary");
    let mut txn = begin_mock(
      cluster.clone(),
      codec.clone(),
      shared_cfg(),
      TimeoutBudget::empty(),
    )
    .await?;
    txn.ensure_primary(&key);
    txn.lock_shared(slice::from_ref(&key), false).await?;
    assert!(txn.state().is_shared_lock(&key));
    // The shared-only primary must be prewritten as `Op::SharedLock` and the
    // transaction must commit without materialising a value.
    txn.commit().await?;
    assert_eq!(
      cluster.get_value(&codec.pack_key(&key), cluster.tso_one()),
      None
    );
    assert_eq!(cluster.lock_cnt(), 0);
    // A shared lock downgrades away from one-phase commit, so commit is a
    // distinct phase-two RPC.
    assert_eq!(cluster.commit_call_cnt(), 1);
    Ok::<(), KvError>(())
  })?;
  Ok(())
}

#[test]
fn shared_lock_coexists_and_excludes_exclusive_writer() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let key = row_key(1024, b"shared");
    let single = slice::from_ref(&key);

    let mut left = begin_mock(
      cluster.clone(),
      codec.clone(),
      shared_cfg(),
      TimeoutBudget::empty(),
    )
    .await?;
    left.ensure_primary(&key);
    left.lock_shared(single, false).await?;
    let mut right = begin_mock(
      cluster.clone(),
      codec.clone(),
      shared_cfg(),
      TimeoutBudget::empty(),
    )
    .await?;
    right.ensure_primary(&key);
    right.lock_shared(single, false).await?;

    // Both holders coexist and are reported as TiKV 9 shared locks.
    let left_holder = cluster.txn_lock_li(left.start_ts());
    assert_eq!(left_holder.len(), 1);
    assert_eq!(left_holder[0].lock_type, Op::SharedLock as i32);
    assert_eq!(cluster.txn_lock_li(right.start_ts()).len(), 1);
    assert_eq!(cluster.lock_cnt(), 2);

    // An exclusive writer cannot join two shared holders.
    let mut writer = begin_mock(
      cluster.clone(),
      codec.clone(),
      shared_cfg(),
      TimeoutBudget::empty(),
    )
    .await?;
    writer.put(&key, b"writer")?;
    let err = match writer.lock(single, true).await {
      Err(err) => err,
      Ok(()) => {
        return Err(KvError::RegionError(
          "exclusive lock bypassed shared holders",
        ));
      }
    };
    assert!(matches!(err, KvError::KeyLocked(_)));
    left.rollback().await?;
    right.rollback().await?;
    assert_eq!(cluster.lock_cnt(), 0);

    // Conversely, a shared reader cannot join an exclusive holder.
    let mut owner = begin_mock(
      cluster.clone(),
      codec.clone(),
      shared_cfg(),
      TimeoutBudget::empty(),
    )
    .await?;
    owner.put(&key, b"owner")?;
    owner.lock(single, false).await?;
    let mut reader =
      begin_mock(cluster.clone(), codec, shared_cfg(), TimeoutBudget::empty()).await?;
    reader.ensure_primary(&key);
    let err = match reader.lock_shared(single, true).await {
      Err(err) => err,
      Ok(()) => {
        return Err(KvError::RegionError(
          "shared lock bypassed an exclusive holder",
        ));
      }
    };
    assert!(matches!(err, KvError::KeyLocked(_)));
    Ok::<(), KvError>(())
  })?;
  Ok(())
}

#[test]
fn lock_and_fetch_shared_returns_value_and_coexists() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let key = row_key(1024, b"shared-fetch");
    let mut writer = begin_mock(
      cluster.clone(),
      codec.clone(),
      TxnCfg::new(),
      TimeoutBudget::empty(),
    )
    .await?;
    writer.put(&key, b"value")?;
    writer.commit().await?;

    let single = slice::from_ref(&key);
    let mut left = begin_mock(
      cluster.clone(),
      codec.clone(),
      shared_cfg(),
      TimeoutBudget::empty(),
    )
    .await?;
    left.ensure_primary(&key);
    let value_li = left.lock_and_fetch_li(single, false, true).await?;
    assert_eq!(value_li[0], Some(b"value".to_vec()));
    let mut right = begin_mock(
      cluster.clone(),
      codec.clone(),
      shared_cfg(),
      TimeoutBudget::empty(),
    )
    .await?;
    right.ensure_primary(&key);
    assert_eq!(
      right.lock_and_fetch_li(single, false, true).await?[0],
      Some(b"value".to_vec())
    );
    assert_eq!(
      cluster.txn_lock_li(left.start_ts())[0].lock_type,
      Op::SharedLock as i32
    );
    left.rollback().await?;
    right.rollback().await?;
    Ok::<(), KvError>(())
  })?;
  Ok(())
}

#[test]
fn commit_plan_prefers_one_pc_then_async_commit() {
  let one_pc = CommitPlan::select_bounded(false, Some(1), 1, 0, false, 0);
  assert!(one_pc.one_pc && !one_pc.async_commit && one_pc.is_fast());
  assert_eq!(
    CommitPlan::select_bounded(false, Some(1), ONE_PC_MAX_MUTATION_CNT, 0, false, 0),
    one_pc
  );
  // One extra region with a key count inside the async bound moves to async.
  let async_commit =
    CommitPlan::select_bounded(false, Some(2), ASYNC_COMMIT_MAX_MUTATION_CNT, 0, false, 0);
  assert!(!async_commit.one_pc && async_commit.async_commit);
  // Beyond the one-phase bound without a second region is classic two-phase.
  let beyond_one_pc =
    CommitPlan::select_bounded(false, Some(1), ONE_PC_MAX_MUTATION_CNT + 1, 0, false, 0);
  assert!(!beyond_one_pc.one_pc && !beyond_one_pc.async_commit && !beyond_one_pc.is_fast());
  assert_eq!(
    CommitPlan::select_bounded(false, Some(2), 1, 0, false, 0),
    CommitPlan {
      one_pc: false,
      async_commit: true,
    }
  );
  let slow = CommitPlan::select_bounded(
    false,
    Some(2),
    ASYNC_COMMIT_MAX_MUTATION_CNT + 1,
    0,
    false,
    0,
  );
  assert!(!slow.one_pc && !slow.async_commit && !slow.is_fast());
  // A pipelined transaction already persisted locks, so both fast shapes stop.
  let flushed = CommitPlan::select_bounded(true, Some(1), 1, 0, false, 0);
  assert!(!flushed.one_pc && !flushed.async_commit);
  // A TiKV 9 shared lock forbids both one-phase and async commit.
  let shared = CommitPlan::select_bounded(false, Some(1), 1, 0, true, 0);
  assert!(!shared.one_pc && !shared.async_commit && !shared.is_fast());
  // Async commit is bounded by secondary-key bytes as well as key count.
  let wide = CommitPlan::select_bounded(
    false,
    Some(2),
    2,
    0,
    false,
    ASYNC_COMMIT_MAX_SECONDARY_KEY_BYTE + 1,
  );
  assert!(!wide.one_pc && !wide.async_commit);
  let exact = CommitPlan::select_bounded(
    false,
    Some(2),
    2,
    0,
    false,
    ASYNC_COMMIT_MAX_SECONDARY_KEY_BYTE,
  );
  assert!(!exact.one_pc && exact.async_commit);
}

#[test]
fn mock_client_one_pc_commits_without_a_second_phase() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let client = MockTiKvClient::new(cluster.clone(), codec.clone());
    cluster.set_one_pc(true);
    let key = row_key(1024, b"one-pc");
    let start_ts = cluster.tso_one();
    let resp = client
      .prewrite(PrewriteReq {
        mutation_li: Rc::new(vec![MutationEntry::put(&key, b"value")]),
        primary: key.clone(),
        secondary_li: Vec::new(),
        start_ts,
        lock_ttl: DEFAULT_LOCK_TTL_MS,
        txn_size: 1,
        min_commit_ts: 0,
        try_one_pc: true,
        use_async_commit: false,
        max_commit_ts: 0,
        for_update_ts: 0,
        txn_source: 0,
        budget: TimeoutBudget::empty(),
        now: Instant::now(),
        request_source: None,
      })
      .await?;
    assert_ne!(resp.one_pc_commit_ts, 0, "1PC must commit in prewrite");
    assert_eq!(cluster.commit_call_cnt(), 0, "1PC needs no commit round");
    let reader = begin_mock(
      cluster.clone(),
      codec,
      TxnCfg::new(),
      TimeoutBudget::empty(),
    )
    .await?;
    assert_eq!(reader.get(&key).await?, Some(b"value".to_vec()));
    Ok::<(), KvError>(())
  })?;
  Ok(())
}

#[test]
fn shared_lock_mutation_commits_without_writing_a_value() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let key = row_key(1024, b"shared-write");
    let mut txn = begin_mock(
      cluster.clone(),
      codec.clone(),
      shared_cfg(),
      TimeoutBudget::empty(),
    )
    .await?;
    txn.shared_lock_key(&key)?;
    txn.commit().await?;
    assert_eq!(
      cluster.get_value(&codec.pack_key(&key), cluster.tso_one()),
      None
    );
    // A `SharedLock` mutation must use standard two-phase commit even when the
    // single-region transaction would otherwise qualify for one-phase commit.
    assert_eq!(cluster.commit_call_cnt(), 1);
    Ok::<(), KvError>(())
  })?;
  Ok(())
}
