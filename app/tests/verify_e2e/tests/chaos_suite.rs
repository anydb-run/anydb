//! Deterministic KV chaos, lock contention, conditional writes and replication recovery.
//!
//! Every scenario is driven by [`DeterministicRng`] or a fixed seed, so a
//! failure can be replayed exactly. Faults are injected in-process: the mock
//! store reproduces transient backend unavailability, write-write conflicts,
//! lock contention, conditional precondition failures and CDC replays without
//! any external Docker container.

use anydb_spi_type::Epoch;
mod support;

use core::cell::Cell;
use std::{collections::BTreeMap, rc::Rc};

use anydb_base::{OrgId, SQLSTATE_SERIALIZATION_FAILURE, TimeoutBudget, TimeoutCeiling, Tso};
use anydb_cdc::{CdcChangeBatch, CdcPipeline, OwnedMutation, PipelineCfg};
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore};
use anydb_pg_engine::{
  AnyDbConfig, EmbedReplBackend, EmbedSqlSession, auth::try_auth_lookup,
  cdc_feed::BackgroundCdcFeed,
};
use anydb_pg_proto::{ReplHandlerSpi, ReplOutcome, ReplStreamSpi};
use anydb_pg_repl::{Origin, PgReplService, REPL_INBOUND_SOURCE, ReplCommand, ReplConfig, parse};
use anydb_spi_kv::{
  KeyRange, KvErr, KvResult, KvStore, KvTxn, LockMode, LockWaitPolicy, WriteCond, WriteItem,
  WriteOp,
};
use anydb_spi_type::EngineId;
use anydb_store::{SqlTxn, SqlTxnCfg};
use anydb_verify_e2e::{
  DeterministicRng, TestResult, VerifyError, exec_sql, message, mock_runtime, pg_error, row_key,
};
use hio_sync::AbortSource;
use hlc_clock::HlcTs;

/// Storage wrapper that fails a fixed number of `begin` calls before succeeding.
struct FlakyStore {
  /// Healthy keyspace-scoped mock store.
  store: ScopedMemKvStore,
  /// Remaining injected failures.
  fail_left: Cell<u32>,
  /// Number of failures actually injected.
  injected: Cell<u32>,
}

impl FlakyStore {
  fn new(store: ScopedMemKvStore, fail_cnt: u32) -> Self {
    Self {
      store,
      fail_left: Cell::new(fail_cnt),
      injected: Cell::new(0),
    }
  }

  async fn begin_ts(&self) -> KvResult<HlcTs> {
    let left = self.fail_left.get();
    if left > 0 {
      self.fail_left.set(left - 1);
      self.injected.set(self.injected.get() + 1);
      return Err(KvErr::Unavailable(Box::from("storage peer unavailable")));
    }
    let txn = self.store.begin(None).await?;
    let ts = txn.start_ts();
    txn.rollback().await?;
    Ok(ts)
  }
}

#[test]
fn hlc_recovers_monotonically_after_a_transient_storage_failure() -> TestResult {
  let rt = mock_runtime()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let store = cluster.scoped_by_name("anydb")?;
    let flaky = FlakyStore::new(store, 1);
    let mut first = None;
    let mut last_error = None;
    for _ in 0..4 {
      match flaky.begin_ts().await {
        Ok(ts) => {
          first = Some(ts);
          break;
        }
        Err(err) => last_error = Some(format!("{err:?}")),
      }
    }
    let first = first.ok_or_else(|| {
      message(format!(
        "clock did not recover inside the retry window: {}",
        last_error.unwrap_or_default()
      ))
    })?;
    assert!(first > HlcTs::ZERO);
    assert_eq!(
      flaky.injected.get(),
      1,
      "the flaky storage source was not exercised"
    );

    let mut ts_li = Vec::with_capacity(64);
    for _ in 0..64 {
      ts_li.push(flaky.begin_ts().await?);
    }
    for pair in ts_li.windows(2) {
      assert!(pair[0] < pair[1], "recovered HLC timestamp regressed");
    }
    assert!(ts_li.iter().all(|ts| *ts > first));
    Ok::<(), VerifyError>(())
  }))?;
  Ok(())
}

#[test]
fn snapshot_reads_and_epoch_fences_stay_consistent() -> TestResult {
  let rt = mock_runtime()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let store = cluster.scoped_by_name("anydb")?;
    let logical = b"chaos/a";

    let fence = store.shard_fence(logical)?;
    let mut writer_old = store.begin(None).await?;
    writer_old.put(logical.to_vec(), b"stale".to_vec())?;
    let old_res = writer_old.commit(&[fence], None).await?;

    let mut writer_new = store.begin(None).await?;
    writer_new.put(logical.to_vec(), b"fresh".to_vec())?;
    writer_new.commit(&[fence], None).await?;

    // Historical MVCC point read still sees `stale` while latest read sees `fresh`.
    assert_eq!(
      store.get(logical, Some(old_res.commit_ts), None).await?,
      Some(b"stale".to_vec())
    );
    assert_eq!(
      store.get(logical, None, None).await?,
      Some(b"fresh".to_vec())
    );

    // Epoch fencing rejects stale callers and accepts fresh ShardFence tokens.
    let stale_fence = store.shard_fence(b"chaos/epoch")?;
    cluster.set_epoch(2);
    assert_eq!(store.epoch(), Epoch::new(2));
    assert!(matches!(
      store
        .write_batch(
          &[stale_fence],
          &[WriteItem {
            key: b"chaos/epoch".to_vec(),
            op: WriteOp::Put(b"v1".to_vec()),
            cond: WriteCond::None,
          }],
          None,
        )
        .await,
      Err(KvErr::StaleEpoch { expected, actual })
        if expected == Epoch::new(2)
          && actual == Epoch::new(1)
    ));
    let fresh_fence = store.shard_fence(b"chaos/epoch")?;
    store
      .write_batch(
        &[fresh_fence],
        &[WriteItem {
          key: b"chaos/epoch".to_vec(),
          op: WriteOp::Put(b"v2".to_vec()),
          cond: WriteCond::None,
        }],
        None,
      )
      .await?;
    assert_eq!(
      store.get(b"chaos/epoch", None, None).await?,
      Some(b"v2".to_vec())
    );
    Ok::<(), VerifyError>(())
  }))?;
  Ok(())
}

#[test]
fn injected_write_conflict_recovers_on_retry() -> TestResult {
  let rt = mock_runtime()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let store = cluster.scoped_by_name("anydb")?;
    let cfg = SqlTxnCfg::new()
      .with_keyspace_id(store.codec().id())
      .optimistic();
    // Two overlapping optimistic transactions: the loser sees the write
    // conflict and the caller retries in a fresh transaction.
    let mut winner = SqlTxn::begin(store.clone(), cfg.clone()).await?;
    let mut loser = SqlTxn::begin(store.clone(), cfg.clone()).await?;
    winner.put(b"chaos/conflict", b"winner")?;
    loser.put(b"chaos/conflict", b"loser")?;
    winner.commit().await?;
    let err = loser.commit().await.expect_err("lost race must fail");
    assert_eq!(
      err.sqlstate(),
      SQLSTATE_SERIALIZATION_FAILURE,
      "a lost optimistic race must map to serialization failure"
    );
    // The caller retries in a fresh transaction; the retry succeeds.
    let mut retry = SqlTxn::begin(store, cfg).await?;
    retry.put(b"chaos/conflict", b"retry")?;
    retry.commit().await?;
    Ok::<(), VerifyError>(())
  }))?;
  Ok(())
}

/// Contends with a live exclusive lock, then unlocks and aborts cleanly.
async fn lock_contention_round(cluster: &MockKvCluster, seed: u64) -> Result<(), VerifyError> {
  let store = cluster.scoped_by_name("anydb")?;
  let key = row_key(1024, &seed.to_le_bytes());

  let mut owner = store.begin(None).await?;
  owner.put(key.clone(), b"v".to_vec())?;
  owner
    .lock_keys(
      &[key.as_slice()],
      LockMode::Exclusive,
      LockWaitPolicy::NoWait,
      None,
    )
    .await?;
  assert_eq!(cluster.store().active_lock_cnt(), 1);

  let mut contender = store.begin(None).await?;
  let contended = contender
    .lock_keys(
      &[key.as_slice()],
      LockMode::Exclusive,
      LockWaitPolicy::NoWait,
      None,
    )
    .await;
  assert!(
    matches!(contended, Err(KvErr::KeyLocked)),
    "a live lock must reject a NoWait contender"
  );
  contender.rollback().await?;
  assert_eq!(cluster.store().active_lock_cnt(), 1);

  owner.unlock_keys(&[key.as_slice()]).await?;
  assert_eq!(cluster.store().active_lock_cnt(), 0);
  owner.rollback().await?;
  assert_eq!(cluster.store().active_lock_cnt(), 0);
  Ok(())
}

/// Shared locks permit concurrent readers while excluding writers.
async fn shared_lock_round(cluster: &MockKvCluster, seed: u64) -> Result<(), VerifyError> {
  let store = cluster.scoped_by_name("anydb")?;
  let key = row_key(1025, &seed.to_le_bytes());

  let mut reader_a = store.begin(None).await?;
  let mut reader_b = store.begin(None).await?;
  reader_a
    .lock_keys(
      &[key.as_slice()],
      LockMode::Shared,
      LockWaitPolicy::NoWait,
      None,
    )
    .await?;
  reader_b
    .lock_keys(
      &[key.as_slice()],
      LockMode::Shared,
      LockWaitPolicy::NoWait,
      None,
    )
    .await?;

  let mut writer = store.begin(None).await?;
  assert!(matches!(
    writer
      .lock_keys(
        &[key.as_slice()],
        LockMode::Exclusive,
        LockWaitPolicy::NoWait,
        None
      )
      .await,
    Err(KvErr::KeyLocked)
  ));
  writer.rollback().await?;
  reader_a.rollback().await?;
  reader_b.rollback().await?;
  assert_eq!(cluster.store().active_lock_cnt(), 0);
  Ok(())
}

#[test]
fn lock_contention_and_cleanup_release_every_lock() -> TestResult {
  let rt = mock_runtime()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let mut rng = DeterministicRng::new(0x5EED_10CC);
    for _ in 0..8 {
      lock_contention_round(&cluster, rng.next_u64()).await?;
    }
    for _ in 0..8 {
      shared_lock_round(&cluster, rng.next_u64()).await?;
    }
    assert_eq!(
      cluster.store().active_lock_cnt(),
      0,
      "lock cleanup leaked a lock"
    );
    Ok::<(), VerifyError>(())
  }))?;
  Ok(())
}

#[test]
fn conditional_writes_reject_stale_preconditions() -> TestResult {
  let rt = mock_runtime()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let store = cluster.scoped_by_name("anydb")?;
    let key = b"chaos/cond";

    // Updating a missing key with `IfPresent` fails cleanly.
    let fence = store.shard_fence(key)?;
    let mut update_missing = store.begin(None).await?;
    update_missing.put_cond(key.to_vec(), b"v1".to_vec(), WriteCond::IfPresent)?;
    assert!(matches!(
      update_missing.commit(&[fence], None).await,
      Err(KvErr::KeyNotFound)
    ));

    // Inserting with `IfAbsent` succeeds once and rejects duplicates.
    let mut first = store.begin(None).await?;
    first.put_cond(key.to_vec(), b"value".to_vec(), WriteCond::IfAbsent)?;
    first.commit(&[fence], None).await?;

    let mut dup = store.begin(None).await?;
    dup.put_cond(key.to_vec(), b"dup".to_vec(), WriteCond::IfAbsent)?;
    assert!(matches!(
      dup.commit(&[fence], None).await,
      Err(KvErr::AlreadyExists)
    ));
    assert_eq!(store.get(key, None, None).await?, Some(b"value".to_vec()));
    Ok::<(), VerifyError>(())
  }))?;
  Ok(())
}

/// Applies one ordered CDC change batch onto the canonical logical-key image.
fn apply_batch(map: &mut BTreeMap<Vec<u8>, Vec<u8>>, batch: CdcChangeBatch) -> usize {
  let mut applied = 0;
  for change in batch.change_li {
    match change.change {
      OwnedMutation::Delete => {
        map.remove(&change.key);
      }
      OwnedMutation::Put(val) => {
        map.insert(change.key, val);
      }
    }
    applied += 1;
  }
  applied
}

/// Polls until two consecutive empty batches, then returns the checkpoint.
async fn drain_cdc(
  pipeline: &mut CdcPipeline<ScopedMemKvStore>,
  map: &mut BTreeMap<Vec<u8>, Vec<u8>>,
) -> Result<(Tso, usize), VerifyError> {
  let mut applied = 0;
  let mut idle = 0;
  for _ in 0..200 {
    let batch = pipeline.poll().await?;
    if batch.change_li.is_empty() {
      idle += 1;
      if idle >= 2 {
        break;
      }
    } else {
      idle = 0;
    }
    applied += apply_batch(map, batch);
  }
  Ok((pipeline.checkpoint_ts(), applied))
}

#[test]
fn replication_disconnect_reconnect_and_stream_converge() -> TestResult {
  let rt = mock_runtime()?;
  rt.block_on(Box::pin(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let (org, database, role) = engine
      .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
      .await?;
    let auth = try_auth_lookup(org.clone(), database.clone(), role.clone())
      .expect("auth lookup requires non-zero tenant and role ids")
      .identity
      .clone();
    let mut session = EmbedSqlSession::new(Rc::clone(&engine), auth.clone());
    exec_sql(
      &mut session,
      "CREATE TABLE repl (id int8 PRIMARY KEY, v text)",
    )
    .await?;
    for id in 0..40_i64 {
      exec_sql(
        &mut session,
        &format!("INSERT INTO repl (id, v) VALUES ({id}, 'row-{id}')"),
      )
      .await?;
    }

    let store = engine.backend.clone();
    let codec = engine.probe().keyspace.clone();
    let mut map = BTreeMap::new();
    let mut pipeline = CdcPipeline::new(
      store.clone(),
      codec.clone(),
      PipelineCfg::new(EngineId::PG, Tso::ZERO),
    );
    let (checkpoint, applied) = drain_cdc(&mut pipeline, &mut map).await?;
    assert!(applied > 0);
    // Simulate a disconnect: discard the pipeline, commit more writes, and
    // resume a fresh pipeline from the persisted checkpoint watermark.
    drop(pipeline);
    for id in 40..80_i64 {
      exec_sql(
        &mut session,
        &format!("INSERT INTO repl (id, v) VALUES ({id}, 'row-{id}')"),
      )
      .await?;
    }
    let mut pipeline = CdcPipeline::new(
      store.clone(),
      codec.clone(),
      PipelineCfg::new(EngineId::PG, checkpoint),
    );
    let (checkpoint_2, applied_2) = drain_cdc(&mut pipeline, &mut map).await?;
    assert!(applied_2 > 0);
    assert!(checkpoint_2 >= checkpoint);

    // Every data key visible in the keyspace must match the replayed image.
    let mut scan_map = BTreeMap::new();
    for pair in store
      .scan(
        &KeyRange::forward(Vec::new(), Vec::new(), usize::MAX),
        None,
        None,
      )
      .await?
    {
      scan_map.insert(pair.key, pair.val);
    }
    assert_eq!(
      map, scan_map,
      "replication image diverged from the keyspace"
    );
    assert!(map.len() >= 80);

    // Inbound replication write lands cleanly at a monotonic commit watermark.
    let inbound_key = row_key(9_999, b"inbound");
    let mut inbound = SqlTxn::begin(
      store.clone(),
      SqlTxnCfg::new()
        .with_keyspace_id(codec.id())
        .optimistic()
        .with_txn_source(REPL_INBOUND_SOURCE),
    )
    .await?;
    inbound.put(&inbound_key, b"loop")?;
    inbound.commit().await?;
    let mut resumed = CdcPipeline::new(
      store.clone(),
      codec.clone(),
      PipelineCfg::new(EngineId::PG, checkpoint_2),
    );
    let mut filtered_out = true;
    for _ in 0..50 {
      let batch = resumed.poll().await?;
      if batch
        .change_li
        .iter()
        .any(|change| change.key == inbound_key)
      {
        filtered_out = false;
        break;
      }
      if batch.change_li.is_empty() {
        break;
      }
    }
    assert!(
      filtered_out,
      "filter_loop must hide inbound replication write"
    );

    let mut unfiltered_cfg = PipelineCfg::new(EngineId::PG, checkpoint_2);
    unfiltered_cfg.filter_loop = false;
    let mut unfiltered = CdcPipeline::new(store.clone(), codec.clone(), unfiltered_cfg);
    let mut inbound_seen = false;
    for _ in 0..50 {
      let batch = unfiltered.poll().await?;
      if batch
        .change_li
        .iter()
        .any(|change| change.key == inbound_key)
      {
        inbound_seen = true;
        break;
      }
      if batch.change_li.is_empty() {
        break;
      }
    }
    assert!(inbound_seen, "unfiltered feed missed the inbound write");

    // The shared replication handler serves IDENTIFY_SYSTEM, creates a slot,
    // and streams `origin 'none'` frames across a disconnect/reconnect pair.
    let backend: EmbedReplBackend<ScopedMemKvStore, BackgroundCdcFeed> =
      engine.repl_backend_with::<BackgroundCdcFeed>(org.tenant_id, database.db_id.get());
    let repl_cfg = ReplConfig::try_new(OrgId::new(org.tenant_id), database.db_id, "acme_db")
      .expect("ReplConfig::try_new must succeed");
    let mut service = PgReplService::new(backend, repl_cfg);
    service
      .assert_startup()
      .await
      .map_err(|err| message(err.to_string()))?;
    let abort = AbortSource::new();
    let token = abort.token();
    let outcome = service
      .handle_command(&auth, "IDENTIFY_SYSTEM", TimeoutBudget::empty(), &token)
      .await
      .map_err(pg_error)?;
    assert!(matches!(outcome, ReplOutcome::RowSet { .. }));
    let outcome = service
      .handle_command(
        &auth,
        "CREATE_REPLICATION_SLOT verify_slot LOGICAL pgoutput",
        TimeoutBudget::empty(),
        &token,
      )
      .await
      .map_err(pg_error)?;
    assert!(matches!(outcome, ReplOutcome::RowSet { .. }));
    for round in 0..2 {
      let command =
        "START_REPLICATION SLOT verify_slot LOGICAL 0/0 (proto_version '4', origin 'none')";
      let outcome = service
        .handle_command(&auth, command, TimeoutBudget::empty(), &token)
        .await
        .map_err(pg_error)?;
      let ReplOutcome::Stream(mut stream) = outcome else {
        return Err(message(format!("round {round} did not start a stream")));
      };
      // The mock backend never reports end-of-stream while its resolved
      // watermark keeps moving, so finish this session through the documented
      // abort path: the first frame is `CopyBothStart`, the next poll observes
      // abort and flushes the slot.
      let round_abort = AbortSource::new();
      round_abort.abort();
      let round_token = round_abort.token();
      let mut frame_cnt = 0_u32;
      for _ in 0..4 {
        match stream.next_frame(&round_token).await.map_err(pg_error)? {
          None => break,
          Some(_) => frame_cnt = frame_cnt.saturating_add(1),
        }
      }
      assert!(frame_cnt >= 1, "round {round} did not emit CopyBothStart");
      stream.finish(&token).await.map_err(pg_error)?;
    }
    let parsed =
      parse("START_REPLICATION SLOT verify_slot LOGICAL 0/0 (proto_version '4', origin 'none')")
        .map_err(|err| message(err.to_string()))?;
    match parsed {
      ReplCommand::StartReplication(req) => {
        assert_eq!(req.option.origin, Origin::None);
      }
      _ => return Err(message("origin command parsed as a different command")),
    }
    Ok::<(), VerifyError>(())
  }))?;
  Ok(())
}
