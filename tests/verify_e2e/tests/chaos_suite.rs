//! Deterministic PD/TiKV chaos, lock resolution and replication recovery.
//!
//! Every scenario is driven by [`DeterministicRng`] or a fixed seed, so a
//! failure can be replayed exactly. Faults are injected in-process: the mock
//! cluster reproduces TSO outages, region errors, stale locks and CDC replays
//! without any external Docker container.

mod support;

use core::cell::Cell;
use std::{collections::BTreeMap, rc::Rc, slice, time::Instant};

use anydb::{AnyDbConfig, EmbedReplBackend, EmbedSqlSession, auth::auth_lookup};
use anydb_base::{SQLSTATE_SERIALIZATION_FAILURE, TimeoutBudget, TimeoutCeiling};
use anydb_kv::{
  CdcBatch, CdcClient, CdcOp, KeyspaceCodec, KvError, KvResult, LocalRegionCache, LockResolver,
  ReadMode, ResolveOutcome, TiKvTxn, TsoAlloc, TsoBatcher, TsoSource, TxnCfg, TxnMode,
  rpc::{CheckTxnStatusReq, KvTxnRpc, PessimisticReq},
};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_pg_proto::{ReplHandlerSpi, ReplOutcome, ReplStreamSpi};
use anydb_pg_repl::{Origin, PgReplService, REPL_INBOUND_SOURCE, ReplCommand, ReplConfig, parse};
use anydb_runtime_mock::MockCdcFeed;
use anydb_store::{SqlTxn, SqlTxnCfg};
use anydb_verify_e2e::{
  DeterministicRng, TestResult, VerifyError, exec_sql, message, mock_runtime, pg_error, row_key,
};
use hio::sync::AbortSource;

/// TSO source that fails a fixed number of batches before delegating to PD.
struct FlakyTso {
  /// Healthy mock PD.
  cluster: MockCluster,
  /// Remaining injected failures.
  fail_left: Cell<u32>,
  /// Number of failures actually injected.
  injected: Cell<u32>,
}

impl FlakyTso {
  fn new(cluster: MockCluster, fail_cnt: u32) -> Self {
    Self {
      cluster,
      fail_left: Cell::new(fail_cnt),
      injected: Cell::new(0),
    }
  }
}

impl TsoSource for FlakyTso {
  async fn tso_batch(&self, count: u32) -> KvResult<TsoAlloc> {
    let left = self.fail_left.get();
    if left > 0 {
      self.fail_left.set(left - 1);
      self.injected.set(self.injected.get() + 1);
      return Err(KvError::RegionError("pd leader unavailable"));
    }
    self.cluster.tso_batch(count).await
  }
}

#[test]
fn tso_reconnects_monotonically_after_a_transient_pd_failure() -> TestResult {
  let rt = mock_runtime()?;
  rt.block_on(async {
    let source = Rc::new(FlakyTso::new(MockCluster::new(), 1));
    // A retry window that hides the single transient failure from the caller.
    let batcher = TsoBatcher::new(Rc::clone(&source));
    let mut first = None;
    let mut last_error = None;
    for _ in 0..4 {
      match batcher.tso().await {
        Ok(ts) => {
          first = Some(ts);
          break;
        }
        Err(err) => last_error = Some(format!("{err:?}")),
      }
    }
    let first = first.ok_or_else(|| {
      message(format!(
        "TSO did not recover inside the retry window: {}",
        last_error.unwrap_or_default()
      ))
    })?;
    assert!(first > 0);
    assert_eq!(
      source.injected.get(),
      1,
      "the flaky PD source was not exercised"
    );

    let mut ts_li = Vec::with_capacity(64);
    for _ in 0..64 {
      ts_li.push(batcher.tso().await?);
    }
    for pair in ts_li.windows(2) {
      assert!(pair[0] < pair[1], "recovered TSO regressed");
    }
    assert!(ts_li.iter().all(|ts| *ts > first));
    assert!(batcher.last_ts() >= *ts_li.last().ok_or_else(|| message("empty TSO batch"))?);
    Ok::<(), VerifyError>(())
  })?;
  Ok(())
}

#[test]
fn stale_read_and_region_split_recover_in_place() -> TestResult {
  let rt = mock_runtime()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let key = codec.pack_key(b"chaos/a");
    let other = codec.pack_key(b"chaos/z");
    let mut cache = LocalRegionCache::new(8);
    cluster.fill_cache(&mut cache);
    assert_eq!(
      cache.find(&key).map(|meta| meta.id),
      cache.find(&other).map(|meta| meta.id)
    );

    // A region split leaves the stale cache entry behind; invalidating and
    // refilling recovers both routing entries without a cross-region read.
    assert!(cluster.split_region(&codec.pack_key(b"chaos/m")).is_some());
    let Some(stale_id) = cache.find(&key).map(|meta| meta.id) else {
      return Err(message("key must be cached before the split"));
    };
    cache.invalidate(stale_id);
    cluster.fill_cache(&mut cache);
    assert_ne!(
      cache.find(&key).map(|meta| meta.id),
      cache.find(&other).map(|meta| meta.id)
    );

    // A stale-read fallback returns the leader value and records the retry.
    let mut writer = TiKvTxn::begin(
      MockTiKvClient::new(cluster.clone(), codec.clone()),
      TxnCfg::new(),
      TimeoutBudget::empty(),
    )
    .await?;
    let logical = b"chaos/a";
    writer.put(logical, b"fresh")?;
    writer.commit().await?;
    cluster.set_stale_not_ready(true);
    let reader = TiKvTxn::begin(
      MockTiKvClient::new(cluster.clone(), codec),
      TxnCfg {
        read_mode: ReadMode::StaleRead,
        ..TxnCfg::new()
      },
      TimeoutBudget::empty(),
    )
    .await?;
    assert_eq!(reader.get(logical).await?, Some(b"fresh".to_vec()));
    assert!(cluster.stale_fallback_cnt() >= 1);
    Ok::<(), VerifyError>(())
  })?;
  Ok(())
}

#[test]
fn injected_write_conflict_recovers_on_retry() -> TestResult {
  let rt = mock_runtime()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    // Two overlapping optimistic transactions: the loser sees the write
    // conflict and the caller retries in a fresh transaction.
    let mut winner = SqlTxn::begin(
      MockTiKvClient::new(cluster.clone(), codec.clone()),
      SqlTxnCfg::new().optimistic(),
    )
    .await?;
    let mut loser = SqlTxn::begin(
      MockTiKvClient::new(cluster.clone(), codec.clone()),
      SqlTxnCfg::new().optimistic(),
    )
    .await?;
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
    let mut retry = SqlTxn::begin(
      MockTiKvClient::new(cluster.clone(), codec),
      SqlTxnCfg::new().optimistic(),
    )
    .await?;
    retry.put(b"chaos/conflict", b"retry")?;
    retry.commit().await?;
    Ok::<(), VerifyError>(())
  })?;
  Ok(())
}

/// Resolves one expired pessimistic primary through `CheckTxnStatus`.
async fn resolve_pessimistic_primary(
  cluster: &MockCluster,
  codec: &KeyspaceCodec,
  seed: u64,
) -> Result<(), VerifyError> {
  let key = row_key(1024, &seed.to_le_bytes());
  let mode = if seed % 2 == 0 {
    TxnMode::Optimistic
  } else {
    TxnMode::Pessimistic
  };
  let cfg = TxnCfg {
    mode,
    ..TxnCfg::new()
  };
  let mut owner = TiKvTxn::begin(
    MockTiKvClient::new(cluster.clone(), codec.clone()),
    cfg,
    TimeoutBudget::empty(),
  )
  .await?;
  owner.put(&key, b"v")?;
  owner.lock(slice::from_ref(&key), false).await?;
  let Some(locked) = cluster.txn_lock_li(owner.start_ts()).into_iter().next() else {
    return Err(message("missing lock"));
  };
  cluster.expire_lock(owner.start_ts());
  let client = MockTiKvClient::new(cluster.clone(), codec.clone());
  let resolver = LockResolver::new(client);
  let outcome = resolver
    .resolve(&locked, TimeoutBudget::empty(), Instant::now(), None)
    .await?;
  assert_eq!(outcome, ResolveOutcome::RolledBack);
  assert_eq!(cluster.lock_cnt(), 0, "stale lock survived resolution");
  Ok(())
}

/// Resolves one stale async-commit secondary through `CheckSecondaryLocks`.
async fn resolve_async_secondary(
  cluster: &MockCluster,
  codec: &KeyspaceCodec,
  seed: u64,
) -> Result<(), VerifyError> {
  let primary = row_key(1024, &seed.to_le_bytes());
  let secondary = row_key(1025, &seed.to_le_bytes());
  let mut owner = TiKvTxn::begin(
    MockTiKvClient::new(cluster.clone(), codec.clone()),
    TxnCfg {
      mode: TxnMode::Pessimistic,
      ..TxnCfg::new()
    },
    TimeoutBudget::empty(),
  )
  .await?;
  owner.put(&primary, b"p")?;
  owner.put(&secondary, b"s")?;
  owner
    .lock(&[primary.clone(), secondary.clone()], false)
    .await?;
  let start_ts = owner.start_ts();
  let Some(mut locked) = cluster.txn_lock_li(start_ts).into_iter().next() else {
    return Err(message("missing async lock"));
  };
  locked.use_async_commit = true;
  locked.secondary_li = vec![codec.pack_key(&secondary)];
  locked.min_commit_ts = start_ts + 7;
  locked.txn_size = 2;
  cluster.expire_lock(start_ts);
  let client = MockTiKvClient::new(cluster.clone(), codec.clone());
  let resolver = LockResolver::new(client);
  let outcome = resolver
    .resolve(&locked, TimeoutBudget::empty(), Instant::now(), None)
    .await?;
  match outcome {
    ResolveOutcome::Committed(ts) => assert_eq!(ts, start_ts + 7),
    other => return Err(message(format!("async commit resolved as {other:?}"))),
  }
  assert_eq!(cluster.lock_cnt(), 0);
  Ok(())
}

/// Contends with a live pessimistic lock, then resolves the expired winner.
async fn force_lock_and_resolve(
  cluster: &MockCluster,
  codec: &KeyspaceCodec,
  seed: u64,
) -> Result<(), VerifyError> {
  let key = row_key(1026, &seed.to_le_bytes());
  let mut owner = TiKvTxn::begin(
    MockTiKvClient::new(cluster.clone(), codec.clone()),
    TxnCfg {
      mode: TxnMode::Pessimistic,
      ..TxnCfg::new()
    },
    TimeoutBudget::empty(),
  )
  .await?;
  owner.put(&key, b"old")?;
  owner.lock(slice::from_ref(&key), false).await?;
  let owner_ts = owner.start_ts();
  let contender_ts = cluster.tso_one();
  let req = PessimisticReq {
    key_li: vec![key.clone()],
    held_key_li: Vec::new(),
    primary: key.clone(),
    start_ts: contender_ts,
    lock_ttl: 3_000,
    for_update_ts: contender_ts,
    wait_timeout: -1,
    force_single: true,
    return_value: true,
    first_lock: true,
    is_shared: false,
    budget: TimeoutBudget::empty(),
    now: Instant::now(),
    request_source: None,
  };
  let contended = cluster.pessimistic_lock(req, true, codec).await;
  assert!(
    matches!(contended, Err(KvError::KeyLocked(_))),
    "a live lock must win over a force request"
  );
  assert_eq!(cluster.lock_owner(&codec.pack_key(&key)), Some(owner_ts));
  cluster.expire_lock(owner_ts);
  let Some(locked) = cluster.txn_lock_li(owner_ts).into_iter().next() else {
    return Err(message("missing contended lock"));
  };
  let client = MockTiKvClient::new(cluster.clone(), codec.clone());
  let resolver = LockResolver::new(client);
  let _outcome = resolver
    .resolve(&locked, TimeoutBudget::empty(), Instant::now(), None)
    .await?;
  assert_eq!(cluster.lock_cnt(), 0);
  Ok(())
}

#[test]
fn lock_resolver_cleans_every_stale_lock_shape() -> TestResult {
  let rt = mock_runtime()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let mut rng = DeterministicRng::new(0x5EED_10CC);
    for _ in 0..8 {
      resolve_pessimistic_primary(&cluster, &codec, rng.next_u64()).await?;
    }
    for _ in 0..8 {
      resolve_async_secondary(&cluster, &codec, rng.next_u64()).await?;
    }
    for _ in 0..8 {
      force_lock_and_resolve(&cluster, &codec, rng.next_u64()).await?;
    }
    assert_eq!(cluster.lock_cnt(), 0, "lock resolver leaked a lock");
    Ok::<(), VerifyError>(())
  })?;
  Ok(())
}

#[test]
fn undetermined_write_is_verified_through_the_primary() -> TestResult {
  let rt = mock_runtime()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let client = MockTiKvClient::new(cluster.clone(), codec.clone());
    let key = codec.pack_key(b"chaos/undetermined");
    let start_ts = cluster.tso_one();
    let commit_ts = start_ts + 5;
    cluster.commit_write(
      vec![(key.clone(), Some(b"value".to_vec()))],
      start_ts,
      commit_ts,
      0,
    );
    let status = client
      .check_txn_status(CheckTxnStatusReq {
        primary: key,
        lock_ts: start_ts,
        caller_start_ts: start_ts.saturating_add(1),
        current_ts: start_ts.saturating_add(1),
        rollback_if_not_exist: false,
        resolving_pessimistic_lock: false,
        verify_is_primary: true,
        force_sync_commit: false,
        budget: TimeoutBudget::empty(),
        now: Instant::now(),
      })
      .await?;
    assert_eq!(status.commit_ts, commit_ts);
    Ok::<(), VerifyError>(())
  })?;
  Ok(())
}

/// Applies one CDC batch onto the canonical logical-key image.
fn apply_batch(map: &mut BTreeMap<Vec<u8>, Vec<u8>>, batch: CdcBatch) -> usize {
  let mut applied = 0;
  for event in batch.event_li {
    match event.op {
      CdcOp::Delete => {
        map.remove(&event.key);
      }
      CdcOp::Insert | CdcOp::Update => {
        map.insert(event.key, event.value);
      }
    }
    applied += 1;
  }
  applied
}

/// Polls until two consecutive empty batches, then returns the checkpoint.
async fn drain_cdc(
  client: &mut CdcClient<MockCluster>,
  map: &mut BTreeMap<Vec<u8>, Vec<u8>>,
) -> Result<(u64, usize), VerifyError> {
  let mut applied = 0;
  let mut idle = 0;
  for _ in 0..200 {
    let batch = client.poll().await?;
    if batch.event_li.is_empty() {
      idle += 1;
      if idle >= 2 {
        break;
      }
    } else {
      idle = 0;
    }
    applied += apply_batch(map, batch);
  }
  Ok((client.checkpoint_ts(), applied))
}

#[test]
fn replication_disconnect_reconnect_and_loop_filter_converge() -> TestResult {
  let rt = mock_runtime()?;
  rt.block_on(async {
    let engine = Rc::new(support::mock_engine(&AnyDbConfig::default())?);
    let (org, database, role) = engine
      .seed("acme", "acme_db", "alice", TimeoutCeiling::default())
      .await?;
    let auth = auth_lookup(org.clone(), database.clone(), role.clone())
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

    let cluster = engine.backend.cluster().clone();
    let codec = engine.probe().keyspace.clone();
    let mut map = BTreeMap::new();
    let mut client = CdcClient::subscribe(cluster.clone(), codec.clone(), 0, true, true);
    let (checkpoint, applied) = drain_cdc(&mut client, &mut map).await?;
    assert!(applied > 0);
    // Simulate a network drop: the client is discarded, more writes land, and
    // a new subscription resumes from the persisted commit watermark.
    drop(client);
    for id in 40..80_i64 {
      exec_sql(
        &mut session,
        &format!("INSERT INTO repl (id, v) VALUES ({id}, 'row-{id}')"),
      )
      .await?;
    }
    let mut client = CdcClient::subscribe(cluster.clone(), codec.clone(), checkpoint, true, true);
    let (checkpoint_2, applied_2) = drain_cdc(&mut client, &mut map).await?;
    assert!(applied_2 > 0);
    assert!(checkpoint_2 >= checkpoint);

    // Every data key visible in the keyspace must match the replayed image.
    let range = codec.pack_range(b"", b"");
    let mut scan_map = BTreeMap::new();
    for (physical, value) in cluster.scan_range(&range.start, &range.end, u64::MAX, u32::MAX) {
      scan_map.insert(codec.strip_key(&physical)?.to_vec(), value);
    }
    assert_eq!(
      map, scan_map,
      "replication image diverged from the keyspace"
    );
    assert!(map.len() >= 80);

    // Zero-loopback: an inbound replication write is hidden from the outbound
    // feed while `txn_source & 0xFF != 0`, and visible only without filtering.
    let inbound_key = row_key(9_999, b"inbound");
    let mut inbound = SqlTxn::begin(
      MockTiKvClient::new(cluster.clone(), codec.clone()),
      SqlTxnCfg::new()
        .optimistic()
        .with_txn_source(REPL_INBOUND_SOURCE),
    )
    .await?;
    inbound.put(&inbound_key, b"loop")?;
    inbound.commit().await?;
    // First prove the inbound event is reachable from the same checkpoint,
    // then prove the filtered feed never exposes it. Both feeds are polled for
    // the same bounded window, so the negative assertion cannot pass because
    // the filtered feed stopped early.
    let mut unfiltered =
      CdcClient::subscribe(cluster.clone(), codec.clone(), checkpoint_2, false, false);
    let mut inbound_seen = false;
    for _ in 0..50 {
      let batch = unfiltered.poll().await?;
      if batch.event_li.iter().any(|event| event.key == inbound_key) {
        inbound_seen = true;
        break;
      }
      if batch.event_li.is_empty() && batch.resolved_ts == 0 {
        break;
      }
    }
    assert!(inbound_seen, "unfiltered feed missed the inbound write");
    let mut filtered =
      CdcClient::subscribe(cluster.clone(), codec.clone(), checkpoint_2, true, false);
    for _ in 0..50 {
      let batch = filtered.poll().await?;
      assert!(
        !batch.event_li.iter().any(|event| event.key == inbound_key),
        "loop filter leaked an inbound write"
      );
    }

    // The shared replication handler serves IDENTIFY_SYSTEM, creates a slot,
    // and streams `origin 'none'` frames across a disconnect/reconnect pair.
    let backend: EmbedReplBackend<MockTiKvClient, MockCdcFeed, MockCluster> =
      EmbedReplBackend::new(
        MockTiKvClient::new(cluster.clone(), codec.clone()),
        codec.clone(),
        engine.probe().kv.clone(),
        org.org_id.get(),
        database.db_id.get(),
        Rc::new(cluster.clone()),
      )
      .with_dir(Rc::clone(engine.probe().dir));
    let repl_cfg = ReplConfig::new(org.org_id, database.db_id, "acme_db");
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
  })?;
  Ok(())
}
