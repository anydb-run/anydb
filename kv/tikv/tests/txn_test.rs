//! Transaction state machine, locking, timeouts and read routing.

use std::{
  cell::{Cell, RefCell},
  error,
  future::Future,
  pin::pin,
  rc::Rc,
  slice,
  task::{Context, Poll, Waker},
  time::{Duration, Instant},
};

use anydb_base::{Error as BaseError, TimeoutBudget, TimeoutKind};
use anydb_kv::{
  ASYNC_COMMIT_MAX_MUTATION_CNT, BufferGetReq, CheckSecondaryReq, CheckSecondaryResp,
  CheckTxnStatusReq, CheckTxnStatusResp, CommitKind, CommitPlan, CommitReq, CommitResp, CoprBatch,
  CoprReq, DestroyReq, FlushReq, GetReq, HeartbeatReq, KeyspaceCodec, KvClient, KvError,
  KvIdentity, KvResult, MockCluster, MockTiKvClient, MutationEntry, ONE_PC_MAX_MUTATION_CNT,
  PessimisticReq, PessimisticResp, PrewriteReq, PrewriteResp, ReadMode, ResolveLockReq,
  RollbackReq, Route, ScanReq, TiKvTxn, TxnCfg, TxnMode,
};
use anydb_kv_proto::kvrpcpb::{Assertion, Op};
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
    wait_on_active_lock: true,
    ..TxnCfg::new()
  }
}

/// Drives a mock transaction future without entering a `hio` executor context.
fn block_on_sync<F: Future>(fut: F) -> F::Output {
  let mut fut = pin!(fut);
  let mut cx = Context::from_waker(Waker::noop());
  match fut.as_mut().poll(&mut cx) {
    Poll::Ready(output) => output,
    Poll::Pending => panic!("mock transaction future must complete synchronously"),
  }
}

#[test]
fn one_phase_commit_is_atomic() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let key = row_key(1024, b"1");
    let mut txn = TiKvTxn::begin_mock(
      cluster.clone(),
      codec.clone(),
      TxnCfg::new(),
      TimeoutBudget::empty(),
    )
    .await?;
    txn.put(&key, b"v1")?;
    let outcome = txn.commit().await?;
    assert_eq!(outcome.kind, CommitKind::OnePc);

    let reader = TiKvTxn::begin_mock(
      cluster.clone(),
      codec,
      TxnCfg::new(),
      TimeoutBudget::empty(),
    )
    .await?;
    assert_eq!(reader.get(&key).await?, Some(b"v1".to_vec()));
    Ok::<(), KvError>(())
  })?;
  Ok(())
}

#[test]
fn multi_region_commit_uses_async_commit() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let split = codec.pack_key(&row_key(1024, b"m"));
    assert!(cluster.split_region(&split).is_some());
    let low = row_key(1024, b"a");
    let high = row_key(1024, b"z");
    assert_eq!(
      cluster.region_cnt(&codec.pack_key(&low), &codec.pack_key(&high)),
      2
    );
    let mut txn = TiKvTxn::begin_mock(
      cluster.clone(),
      codec,
      TxnCfg::new(),
      TimeoutBudget::empty(),
    )
    .await?;
    txn.put(&low, b"1")?;
    txn.put(&high, b"2")?;
    let outcome = txn.commit().await?;
    assert_eq!(outcome.kind, CommitKind::AsyncCommit);
    Ok::<(), KvError>(())
  })?;
  Ok(())
}

#[test]
fn optimistic_pipelined_flush_and_buffer_read() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let key = row_key(1024, b"pipe");
    let mut txn = TiKvTxn::begin_mock(
      cluster.clone(),
      codec.clone(),
      TxnCfg::new(),
      TimeoutBudget::empty(),
    )
    .await?;
    txn.put(&key, b"flushed")?;
    assert_eq!(txn.flush_chunk().await?, 1);
    assert!(txn.state().flushed);
    assert_eq!(txn.state().generation, 1);
    let value_li = txn.buffer_batch_get(slice::from_ref(&key)).await?;
    assert_eq!(value_li[0], Some(b"flushed".to_vec()));
    let second = row_key(1024, b"pipe2");
    txn.put(&second, b"late")?;
    txn.commit().await?;
    let reader = TiKvTxn::begin_mock(
      cluster.clone(),
      codec,
      TxnCfg::new(),
      TimeoutBudget::empty(),
    )
    .await?;
    assert_eq!(reader.get(&key).await?, Some(b"flushed".to_vec()));
    assert_eq!(reader.get(&second).await?, Some(b"late".to_vec()));
    Ok::<(), KvError>(())
  })?;
  Ok(())
}

#[test]
fn pessimistic_force_lock_and_wait_timeout() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let key = row_key(1024, b"lock");
    let mut owner = TiKvTxn::begin_mock(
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

    let mut waiter = TiKvTxn::begin_mock(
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

    let mut timed = TiKvTxn::begin_mock(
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
    assert!(matches!(err, KvError::Timeout(TimeoutKind::Lock)));
    assert_eq!(BaseError::from(err).sqlstate(), "55P03");
    Ok::<(), KvError>(())
  })?;
  Ok(())
}

#[test]
fn force_lock_acquires_and_advances_for_update_ts() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let key = row_key(1024, b"force");
    let mut owner = TiKvTxn::begin_mock(
      cluster.clone(),
      codec.clone(),
      cfg(TxnMode::Pessimistic, ReadMode::Leader),
      TimeoutBudget::empty(),
    )
    .await?;
    owner.put(&key, b"owner")?;
    owner.lock(slice::from_ref(&key), false).await?;

    let mut contender = TiKvTxn::begin_mock(
      cluster.clone(),
      codec.clone(),
      cfg(TxnMode::Pessimistic, ReadMode::Leader),
      TimeoutBudget::empty(),
    )
    .await?;
    contender.put(&key, b"contender")?;
    contender.lock(slice::from_ref(&key), false).await?;
    assert!(contender.state().for_update_ts >= contender.start_ts());
    assert!(contender.state().for_update_ts > owner.start_ts());
    assert_eq!(
      cluster.lock_owner(&codec.pack_key(&key)),
      Some(contender.start_ts())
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
    let mut txn = TiKvTxn::begin_mock(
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
    let mut txn = TiKvTxn::begin_mock(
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

    let mut statement = TiKvTxn::begin_mock(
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

    let mut txn_timeout = TiKvTxn::begin_mock(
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
fn stale_read_falls_back_to_leader() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let key = row_key(1024, b"stale");
    let mut writer = TiKvTxn::begin_mock(
      cluster.clone(),
      codec.clone(),
      TxnCfg::new(),
      TimeoutBudget::empty(),
    )
    .await?;
    writer.put(&key, b"fresh")?;
    writer.commit().await?;

    cluster.set_stale_not_ready(true);
    let reader = TiKvTxn::begin_mock(
      cluster.clone(),
      codec,
      cfg(TxnMode::Optimistic, ReadMode::StaleRead),
      TimeoutBudget::empty(),
    )
    .await?;
    assert_eq!(reader.get(&key).await?, Some(b"fresh".to_vec()));
    assert_eq!(cluster.stale_fallback_cnt(), 1);
    Ok::<(), KvError>(())
  })?;
  Ok(())
}

#[test]
fn mock_client_prewrite_then_commit_writes_prewritten_values() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let client = MockTiKvClient::new(cluster.clone(), codec.clone());
    let kept = row_key(1024, b"prewrite");
    let removed = row_key(1024, b"removed");
    let start_ts = cluster.tso_one();
    let mutation_li = vec![
      MutationEntry::put(&kept, b"prewritten"),
      MutationEntry::delete(&removed),
    ];
    client
      .prewrite(PrewriteReq {
        mutation_li,
        primary: kept.clone(),
        secondary_li: Vec::new(),
        start_ts,
        lock_ttl: 1_000,
        txn_size: 2,
        min_commit_ts: 0,
        try_one_pc: false,
        use_async_commit: false,
        max_commit_ts: 0,
        for_update_ts: 0,
        txn_source: 0,
        budget: TimeoutBudget::empty(),
        now: Instant::now(),
        request_source: None,
      })
      .await?;
    let commit_ts = cluster.tso_one();
    client
      .commit(CommitReq {
        key_li: vec![kept.clone(), removed.clone()],
        start_ts,
        commit_ts,
        primary: kept.clone(),
        budget: TimeoutBudget::empty(),
        now: Instant::now(),
        request_source: None,
      })
      .await?;
    let reader = TiKvTxn::begin_mock(
      cluster.clone(),
      codec,
      TxnCfg::new(),
      TimeoutBudget::empty(),
    )
    .await?;
    assert_eq!(reader.get(&kept).await?, Some(b"prewritten".to_vec()));
    assert_eq!(reader.get(&removed).await?, None);
    Ok::<(), KvError>(())
  })?;
  Ok(())
}

#[test]
fn mock_client_stale_read_falls_back_to_leader() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let key = row_key(1024, b"stale-direct");
    let mut writer = TiKvTxn::begin_mock(
      cluster.clone(),
      codec.clone(),
      TxnCfg::new(),
      TimeoutBudget::empty(),
    )
    .await?;
    writer.put(&key, b"value")?;
    writer.commit().await?;
    let client = MockTiKvClient::new(cluster.clone(), codec);
    let ts = cluster.tso_one();
    cluster.set_stale_not_ready(true);
    for mode in [ReadMode::StaleRead, ReadMode::Follower] {
      let value_li = client
        .get(GetReq {
          key_li: vec![key.clone()],
          ts,
          mode,
          budget: TimeoutBudget::empty(),
          now: Instant::now(),
          request_source: None,
        })
        .await?;
      assert_eq!(value_li[0], Some(b"value".to_vec()));
    }
    assert_eq!(cluster.stale_fallback_cnt(), 2);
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
    let mut owner = TiKvTxn::begin_mock(
      cluster.clone(),
      codec.clone(),
      cfg(TxnMode::Pessimistic, ReadMode::Leader),
      TimeoutBudget::empty(),
    )
    .await?;
    owner.put(&second, b"busy")?;
    owner.lock(slice::from_ref(&second), false).await?;
    assert_eq!(cluster.lock_cnt(), 1);

    let mut contender = TiKvTxn::begin_mock(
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
    let mut txn = TiKvTxn::begin_mock(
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
    let mut txn = TiKvTxn::begin_mock(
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
fn failed_lock_keeps_earlier_locks_until_rollback() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let held = row_key(1024, b"expired-held");
    let free = row_key(1024, b"expired-free");
    let deadline = Instant::now() + Duration::from_millis(5);
    let mut txn = TiKvTxn::begin_mock(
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
    // The early transaction starts first but locks last, so force-locking the
    // later writer's lock bumps `for_update_ts` above its own start_ts.
    let mut early = TiKvTxn::begin_mock(
      cluster.clone(),
      codec.clone(),
      cfg(TxnMode::Pessimistic, ReadMode::Leader),
      TimeoutBudget::empty(),
    )
    .await?;
    let mut late = TiKvTxn::begin_mock(
      cluster.clone(),
      codec.clone(),
      cfg(TxnMode::Pessimistic, ReadMode::Leader),
      TimeoutBudget::empty(),
    )
    .await?;
    early.put(&key, b"early")?;
    late.put(&key, b"late")?;
    late.lock(slice::from_ref(&key), false).await?;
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
fn commit_plan_prefers_one_pc_then_async_commit() {
  let one_pc = CommitPlan::select(false, 1, 1);
  assert!(one_pc.one_pc && !one_pc.async_commit && one_pc.is_fast());
  assert_eq!(
    CommitPlan::select(false, 1, ONE_PC_MAX_MUTATION_CNT),
    one_pc
  );
  // One extra mutation or one extra region moves to async commit.
  let async_commit = CommitPlan::select(false, 1, ONE_PC_MAX_MUTATION_CNT + 1);
  assert!(!async_commit.one_pc && async_commit.async_commit);
  assert_eq!(
    CommitPlan::select(false, 2, 1),
    CommitPlan {
      one_pc: false,
      async_commit: true,
    }
  );
  let slow = CommitPlan::select(false, 2, ASYNC_COMMIT_MAX_MUTATION_CNT + 1);
  assert!(!slow.one_pc && !slow.async_commit && !slow.is_fast());
  // A pipelined transaction already persisted locks, so both fast shapes stop.
  let flushed = CommitPlan::select(true, 1, 1);
  assert!(!flushed.one_pc && !flushed.async_commit);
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
        mutation_li: vec![MutationEntry::put(&key, b"value")],
        primary: key.clone(),
        secondary_li: Vec::new(),
        start_ts,
        lock_ttl: anydb_kv::DEFAULT_LOCK_TTL_MS,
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
    let reader = TiKvTxn::begin_mock(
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

fn prewrite_req(key: &[u8], assertion: Option<Assertion>, start_ts: u64) -> PrewriteReq {
  PrewriteReq {
    mutation_li: vec![match assertion {
      Some(assertion) => MutationEntry::put(key, b"next").with_assertion(assertion),
      None => MutationEntry::put(key, b"next"),
    }],
    primary: key.to_vec(),
    secondary_li: Vec::new(),
    start_ts,
    lock_ttl: anydb_kv::DEFAULT_LOCK_TTL_MS,
    txn_size: 1,
    min_commit_ts: 0,
    try_one_pc: false,
    use_async_commit: false,
    max_commit_ts: 0,
    for_update_ts: 0,
    txn_source: 0,
    budget: TimeoutBudget::empty(),
    now: Instant::now(),
    request_source: None,
  }
}

#[test]
fn mock_prewrite_enforces_assertion_and_write_conflict() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let client = MockTiKvClient::new(cluster.clone(), codec.clone());
    let key = row_key(1024, b"assert");
    let physical = codec.pack_key(&key);
    cluster.commit_write(vec![(physical.clone(), Some(b"old".to_vec()))], 1, 2, 0);

    let not_exist = client
      .prewrite(prewrite_req(&key, Some(Assertion::NotExist), 10))
      .await;
    assert!(matches!(not_exist, Err(KvError::Conflict)));

    let missing = row_key(1024, b"absent");
    let exist = client
      .prewrite(prewrite_req(&missing, Some(Assertion::Exist), 10))
      .await;
    assert!(matches!(exist, Err(KvError::Conflict)));

    let present = client
      .prewrite(prewrite_req(&key, Some(Assertion::Exist), 10))
      .await;
    assert!(present.is_ok());

    // A version committed after `start_ts` is a write conflict even without an
    // assertion, matching TiKV's optimistic prewrite check.
    let stale = client.prewrite(prewrite_req(&key, None, 1)).await;
    assert!(matches!(stale, Err(KvError::Conflict)));
    Ok(())
  })
}

/// RPC requests recorded by [`RpcClient`].
#[derive(Clone, Default)]
struct RpcLog {
  commit_cnt: Rc<Cell<u64>>,
  commit_key_li: Rc<RefCell<Vec<Vec<u8>>>>,
  rollback_cnt: Rc<Cell<u64>>,
  rollback_key_li: Rc<RefCell<Vec<Vec<u8>>>>,
}

/// Mock RPC driver over one [`MockCluster`] that records phase-two requests.
///
/// The mock client's `commit` drops every lock of the transaction, which would
/// hide a leaked read-only `FOR UPDATE` lock. This driver commits only the
/// keys carried by the commit request and leaves every other pessimistic lock
/// in place, matching TiKV.
struct RpcClient {
  inner: MockTiKvClient,
  log: RpcLog,
}

impl RpcClient {
  fn new(cluster: MockCluster, codec: KeyspaceCodec) -> (Self, RpcLog) {
    let log = RpcLog::default();
    (
      Self {
        inner: MockTiKvClient::new(cluster, codec),
        log: log.clone(),
      },
      log,
    )
  }
}

impl Clone for RpcClient {
  fn clone(&self) -> Self {
    Self {
      inner: MockTiKvClient::new(self.inner.cluster().clone(), self.inner.keyspace().clone()),
      log: self.log.clone(),
    }
  }
}

impl KvIdentity for RpcClient {
  fn keyspace(&self) -> &KeyspaceCodec {
    self.inner.keyspace()
  }

  fn cluster_id(&self) -> u64 {
    self.inner.cluster_id()
  }
}

impl KvClient for RpcClient {
  async fn tso(&self) -> KvResult<u64> {
    self.inner.tso().await
  }

  async fn get(&self, req: GetReq) -> KvResult<Vec<Option<Vec<u8>>>> {
    self.inner.get(req).await
  }

  async fn scan(&self, req: ScanReq) -> KvResult<Vec<(Vec<u8>, Vec<u8>)>> {
    self.inner.scan(req).await
  }

  async fn scan_reverse(&self, req: ScanReq) -> KvResult<Vec<(Vec<u8>, Vec<u8>)>> {
    self.inner.scan_reverse(req).await
  }

  async fn prewrite(&self, req: PrewriteReq) -> KvResult<PrewriteResp> {
    self.inner.prewrite(req).await
  }

  async fn commit(&self, req: CommitReq) -> KvResult<CommitResp> {
    self
      .log
      .commit_cnt
      .set(self.log.commit_cnt.get().saturating_add(1));
    self.log.commit_key_li.borrow_mut().clone_from(&req.key_li);
    let cluster = self.inner.cluster();
    let physical_li: Vec<Vec<u8>> = req
      .key_li
      .iter()
      .map(|key| self.inner.keyspace().pack_key(key))
      .collect();
    let write_li = cluster
      .prewrite_write_li(req.start_ts)
      .into_iter()
      .filter(|(physical, _)| physical_li.contains(physical))
      .collect();
    cluster.commit_write(write_li, req.start_ts, req.commit_ts, 0);
    // Only committed keys release their pessimistic lock; a read-only lock
    // outside the phase-two list stays until an explicit rollback.
    for physical in &physical_li {
      cluster.release_lock(physical, req.start_ts, u64::MAX);
    }
    Ok(CommitResp {
      commit_ts: req.commit_ts,
    })
  }

  async fn rollback(&self, req: RollbackReq) -> KvResult<()> {
    self.inner.rollback(req).await
  }

  async fn pessimistic_lock(&self, req: PessimisticReq) -> KvResult<PessimisticResp> {
    self.inner.pessimistic_lock(req).await
  }

  async fn pessimistic_rollback(&self, req: RollbackReq) -> KvResult<()> {
    self
      .log
      .rollback_cnt
      .set(self.log.rollback_cnt.get().saturating_add(1));
    self
      .log
      .rollback_key_li
      .borrow_mut()
      .clone_from(&req.key_li);
    self.inner.pessimistic_rollback(req).await
  }

  async fn check_secondary_lock(&self, req: CheckSecondaryReq) -> KvResult<CheckSecondaryResp> {
    self.inner.check_secondary_lock(req).await
  }

  async fn check_txn_status(&self, req: CheckTxnStatusReq) -> KvResult<CheckTxnStatusResp> {
    self.inner.check_txn_status(req).await
  }

  async fn resolve_lock(&self, req: ResolveLockReq) -> KvResult<()> {
    self.inner.resolve_lock(req).await
  }

  async fn heartbeat(&self, req: HeartbeatReq) -> KvResult<u64> {
    self.inner.heartbeat(req).await
  }

  async fn flush(&self, req: FlushReq) -> KvResult<()> {
    self.inner.flush(req).await
  }

  async fn buffer_get(&self, req: BufferGetReq) -> KvResult<Vec<Option<Vec<u8>>>> {
    self.inner.buffer_get(req).await
  }

  async fn get_store_safe_ts(
    &self,
    store_id: u64,
    start: &[u8],
    end: &[u8],
    budget: TimeoutBudget,
    now: Instant,
  ) -> KvResult<u64> {
    self
      .inner
      .get_store_safe_ts(store_id, start, end, budget, now)
      .await
  }

  async fn coprocessor(&self, req: CoprReq) -> KvResult<CoprBatch> {
    self.inner.coprocessor(req).await
  }

  async fn destroy_range(&self, req: DestroyReq) -> KvResult<()> {
    self.inner.destroy_range(req).await
  }

  fn route(&self, start: &[u8], end: &[u8]) -> Vec<Route> {
    self.inner.route(start, end)
  }

  fn uses_encoded_plan(&self) -> bool {
    self.inner.uses_encoded_plan()
  }

  async fn warm_range(&self, start: &[u8], end: &[u8]) -> KvResult<()> {
    self.inner.warm_range(start, end).await
  }
}

#[test]
fn for_update_lock_is_released_by_two_phase_commit() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let (client, log) = RpcClient::new(cluster.clone(), codec.clone());
    let written = row_key(1024, b"2pc-written");
    let locked = row_key(1024, b"2pc-locked");
    let mut txn = TiKvTxn::begin_at(
      client,
      cfg(TxnMode::Pessimistic, ReadMode::Leader),
      TimeoutBudget::empty(),
      100,
    )
    .await?;
    txn.put(&written, b"value")?;
    txn.lock(slice::from_ref(&locked), false).await?;
    assert_eq!(cluster.lock_cnt(), 1);

    let outcome = txn.commit().await?;
    assert_eq!(outcome.kind, CommitKind::TwoPc);
    // The read-only lock is not covered by a prewrite mutation, so commit must
    // roll it back explicitly instead of leaking it until its lease expires.
    assert_eq!(log.rollback_cnt.get(), 1);
    assert_eq!(*log.rollback_key_li.borrow(), vec![locked.clone()]);
    assert_eq!(cluster.lock_cnt(), 0, "2PC leaked a FOR UPDATE lock");
    assert_eq!(log.commit_cnt.get(), 1);
    assert_eq!(*log.commit_key_li.borrow(), vec![written.clone()]);

    let reader = TiKvTxn::begin_mock(
      cluster.clone(),
      codec,
      TxnCfg::new(),
      TimeoutBudget::empty(),
    )
    .await?;
    assert_eq!(reader.get(&written).await?, Some(b"value".to_vec()));
    assert_eq!(reader.get(&locked).await?, None);
    Ok::<(), KvError>(())
  })?;
  Ok(())
}

#[test]
fn async_commit_outside_hio_sends_every_phase_two_key() -> TestResult {
  // No `hio` runtime is entered: the synchronous fallback must send the whole
  // phase-two list collected before the buffer was taken, never an empty one.
  block_on_sync(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let (client, log) = RpcClient::new(cluster.clone(), codec.clone());
    let key_li: Vec<Vec<u8>> = (0..=ONE_PC_MAX_MUTATION_CNT)
      .map(|idx| row_key(1024, format!("async-{idx}").as_bytes()))
      .collect();
    let mut txn = TiKvTxn::begin_at(client, TxnCfg::new(), TimeoutBudget::empty(), 100).await?;
    for (idx, key) in key_li.iter().enumerate() {
      txn.put(key, format!("value-{idx}").as_bytes())?;
    }

    let outcome = txn.commit().await?;
    assert_eq!(outcome.kind, CommitKind::AsyncCommit);
    assert_eq!(log.commit_cnt.get(), 1);
    assert_eq!(*log.commit_key_li.borrow(), key_li);
    for (idx, key) in key_li.iter().enumerate() {
      assert_eq!(
        cluster.get_value(&codec.pack_key(key), outcome.commit_ts),
        Some(format!("value-{idx}").into_bytes())
      );
    }
    Ok::<(), KvError>(())
  })?;
  Ok(())
}

#[test]
fn shared_locks_coexist_and_exclude_exclusive_writers() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let key = row_key(1024, b"shared");
    let single = slice::from_ref(&key);

    let mut left = TiKvTxn::begin_mock(
      cluster.clone(),
      codec.clone(),
      shared_cfg(),
      TimeoutBudget::empty(),
    )
    .await?;
    left.ensure_primary(&key);
    left.lock_shared(single, false).await?;
    let mut right = TiKvTxn::begin_mock(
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
    let mut writer = TiKvTxn::begin_mock(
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
    let mut owner = TiKvTxn::begin_mock(
      cluster.clone(),
      codec.clone(),
      shared_cfg(),
      TimeoutBudget::empty(),
    )
    .await?;
    owner.put(&key, b"owner")?;
    owner.lock(single, false).await?;
    let mut reader =
      TiKvTxn::begin_mock(cluster.clone(), codec, shared_cfg(), TimeoutBudget::empty()).await?;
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
fn shared_lock_mutation_commits_without_writing_a_value() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let key = row_key(1024, b"shared-write");
    let mut txn = TiKvTxn::begin_mock(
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
    Ok::<(), KvError>(())
  })?;
  Ok(())
}
