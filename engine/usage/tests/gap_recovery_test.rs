//! Gap reconciliation: trusted evidence, partial chunks, replay and takeover.

#[path = "support/clock_client.rs"]
mod clock_client;

use anydb_base::{DatabaseId, EngineKind, OrgId, RoleId, TimeoutBudget, UsageSlice};
use anydb_catalog::commit_mutation_li_at;
use anydb_kv::{KvClient, MutationEntry};
use anydb_kv_mock::MockCluster;
use anydb_kv_proto::kvrpcpb::Assertion;
use anydb_tuple::{KeyBuf, PREFIX_LEN, push_record_prefix};
use anydb_usage::{
  Error, FlushState, FlushToken, GapEvidence, GapRecovery, OperatorId, Progress,
  SYS_USAGE_CPU_HOURLY, SYS_USAGE_FLUSH_SEQ, SourceProgress, TiKvUsageStore, UsageKey, UsageOwner,
  UsageRow, UsageStore, UsageTarget, decode_engine_key, decode_flush_state, decode_value,
  encode_value, engine_hourly_key, flush_seq_key, table_range,
};
use clock_client::{ClockClient, clock_hour};
use hio::MockRuntime;
use hio_sync::{AbortSource, AbortToken};

fn pg_client(cluster: &MockCluster) -> ClockClient {
  cluster.add_keyspace("anydb_pg");
  let codec = cluster.codec("anydb_pg").expect("pg codec");
  ClockClient::new(cluster.clone(), codec)
}

fn vk_client(cluster: &MockCluster) -> ClockClient {
  cluster.add_keyspace("anydb_vk");
  let codec = cluster.codec("anydb_vk").expect("vk codec");
  ClockClient::new(cluster.clone(), codec)
}

fn store_with(cluster: &MockCluster) -> (TiKvUsageStore<ClockClient>, ClockClient) {
  cluster.add_keyspace("anydb_sys");
  let sys = ClockClient::new(
    cluster.clone(),
    cluster.codec("anydb_sys").expect("sys codec"),
  );
  let pg = pg_client(cluster);
  (
    TiKvUsageStore::new(sys)
      .with_engine(EngineKind::Pg, pg.clone())
      .with_engine(EngineKind::Valkey, vk_client(cluster)),
    pg,
  )
}

fn budget_and_abort() -> (TimeoutBudget, AbortToken) {
  (TimeoutBudget::empty(), AbortSource::new().token())
}

fn engine_row(db: u64, cpu_us: u64) -> UsageRow {
  let key = UsageKey::new(
    EngineKind::Pg,
    9,
    OrgId::new(5),
    DatabaseId::new(db),
    RoleId::new(7),
  );
  let mut slice = UsageSlice::new(
    EngineKind::Pg,
    9,
    OrgId::new(5),
    DatabaseId::new(db),
    RoleId::new(7),
  );
  slice.sql_cpu_us = cpu_us;
  slice.window_start_ms = 0;
  UsageRow {
    target: UsageTarget::Engine(EngineKind::Pg),
    key: engine_hourly_key(&key, 5),
    value: KeyBuf::from_vec(encode_value(&slice).expect("encoded value")),
  }
}

fn cpu_row(db: u64, hour: u64, ns: u128) -> UsageRow {
  let mut key = KeyBuf::with_capacity(PREFIX_LEN + 33);
  push_record_prefix(&mut key, SYS_USAGE_CPU_HOURLY);
  key.extend_from_slice(&5_u64.to_be_bytes());
  key.push(EngineKind::Pg as u8);
  key.extend_from_slice(&db.to_be_bytes());
  key.extend_from_slice(&hour.to_be_bytes());
  key.extend_from_slice(&0_u64.to_be_bytes());
  UsageRow {
    target: UsageTarget::Engine(EngineKind::Pg),
    key,
    value: KeyBuf::from_slice(&ns.to_be_bytes()),
  }
}

async fn flush_state(
  store: &TiKvUsageStore<ClockClient>,
  target: UsageTarget,
  node_id: u64,
) -> FlushState {
  let (budget, abort) = budget_and_abort();
  let row_li = store
    .scan_range(target, &table_range(SYS_USAGE_FLUSH_SEQ), budget, &abort)
    .await
    .expect("flush state scan");
  let key = flush_seq_key(target, node_id);
  let row = row_li
    .iter()
    .find(|row| row.key.as_slice() == key.as_slice())
    .expect("flush state row");
  decode_flush_state(&row.value).expect("state decode")
}

async fn overwrite_state(
  client: &ClockClient,
  target: UsageTarget,
  node_id: u64,
  state: &FlushState,
) {
  let (budget, _abort) = budget_and_abort();
  let key = flush_seq_key(target, node_id);
  let ts = client.tso().await.expect("tso");
  let mutation =
    vec![MutationEntry::put(key.as_slice(), &state.encode()).with_assertion(Assertion::Exist)];
  commit_mutation_li_at(client, ts, mutation, key.as_slice(), budget, "test")
    .await
    .expect("overwrite state");
}

async fn engine_rows(store: &TiKvUsageStore<ClockClient>) -> Vec<UsageRow> {
  let (budget, abort) = budget_and_abort();
  store
    .scan_range(
      UsageTarget::Engine(EngineKind::Pg),
      &table_range(anydb_usage::SYS_USAGE_ENGINE_HOURLY),
      budget,
      &abort,
    )
    .await
    .expect("engine rows")
}

fn find_source(source_li: &[SourceProgress], node: u64) -> &SourceProgress {
  source_li
    .iter()
    .find(|source| source.node_id == node)
    .expect("source")
}

/// Builds a gap whose interrupted original batch has two chunks and only the
/// first chunk committed.
async fn partial_gap(
  store: &TiKvUsageStore<ClockClient>,
  pg: &ClockClient,
) -> (Vec<UsageRow>, u64) {
  let target = UsageTarget::Engine(EngineKind::Pg);
  let (budget, abort) = budget_and_abort();
  clock_hour(5);
  let _writer = store
    .register_writer(EngineKind::Pg, 1, budget, &abort)
    .await
    .expect("register");
  let source_li = store
    .source_progress(EngineKind::Pg, budget, &abort)
    .await
    .expect("source progress");
  let epoch = find_source(&source_li, 1).boot_epoch;
  let mut rows = Vec::new();
  for db in 1..=40_u64 {
    rows.push(engine_row(db, db * 10));
  }
  // Commit only the first 16-row chunk under sequence one.
  store
    .merge_target(
      target,
      FlushToken {
        node_id: 1,
        boot_epoch: epoch,
        seq: 1,
      },
      &rows[..16],
      budget,
      &abort,
    )
    .await
    .expect("first chunk");
  // Extend the stored batch to two chunks with only the first bit set.
  let mut state = flush_state(store, target, 1).await;
  state.chunk_cnt = 3;
  state.chunk_mask = vec![1];
  overwrite_state(pg, target, 1, &state).await;
  // A takeover turns the active partial batch into a gap.
  clock_hour(6);
  let _replacement = store
    .register_writer(EngineKind::Pg, 1, budget, &abort)
    .await
    .expect("takeover");
  (rows, epoch)
}

async fn recover(
  store: &TiKvUsageStore<ClockClient>,
  operator: u64,
  evidence: GapEvidence,
) -> anydb_usage::Result<anydb_usage::RecoveryReport> {
  let (budget, abort) = budget_and_abort();
  store
    .recover_gap(
      &GapRecovery {
        operator: OperatorId::new(operator).expect("operator"),
        evidence,
      },
      budget,
      &abort,
    )
    .await
}

#[test]
fn partial_commit_is_reconciled_once_and_duplicate_recovery_is_idempotent()
-> anydb_usage::Result<()> {
  MockRuntime::new().expect("runtime").block_on(async {
    let cluster = MockCluster::new();
    let (store, pg) = store_with(&cluster);
    let (budget, abort) = budget_and_abort();
    let (rows, epoch) = partial_gap(&store, &pg).await;
    let source_li = store
      .source_progress(EngineKind::Pg, budget, &abort)
      .await?;
    let source = find_source(&source_li, 1);
    assert_eq!(source.engine, EngineKind::Pg);
    assert_eq!(source.progress, Progress::Gap(5));
    let interrupted = source.interrupted.as_ref().expect("interrupted batch");
    assert_eq!(interrupted.boot_epoch, epoch);
    assert_eq!(interrupted.seq, 1);
    assert_eq!(interrupted.chunk_cnt, 3);
    assert_eq!(interrupted.chunk_mask, vec![1]);
    assert_eq!(interrupted.committed_cnt(), 1);
    assert_eq!(engine_rows(&store).await.len(), 16);
    // Evidence with no original batch cannot prove the missing chunks.
    assert!(matches!(
      recover(
        &store,
        77,
        GapEvidence {
          engine: EngineKind::Pg,
          node_id: 1,
          boot_epoch: epoch,
          seq: 1,
          end_hour: 6,
          row_li: Vec::new(),
        }
      )
      .await,
      Err(Error::InvalidUsage)
    ));
    let report = recover(
      &store,
      77,
      GapEvidence {
        engine: EngineKind::Pg,
        node_id: 1,
        boot_epoch: epoch,
        seq: 1,
        end_hour: 6,
        row_li: rows,
      },
    )
    .await?;
    assert!(!report.already_confirmed);
    assert_eq!(report.before, Progress::Gap(5));
    assert_eq!(report.after, Progress::Closed(6));
    assert_eq!(report.recovered_commit_chunk_cnt, 2);
    assert_eq!(report.total_chunk_cnt, 3);
    assert_eq!(report.audit.operator, 77);
    assert_eq!(report.audit.node_id, 1);
    assert_eq!(report.audit.boot_epoch, epoch);
    assert_eq!(report.audit.seq, 1);
    assert_eq!(report.audit.chunk_cnt, 3);
    assert_eq!(report.audit.before, Progress::Gap(5));
    assert_eq!(report.audit.after, Progress::Closed(6));

    let stored = engine_rows(&store).await;
    assert_eq!(stored.len(), 40);
    for row in &stored {
      let (_, key, _) = decode_engine_key(&row.key).expect("engine key");
      let value = decode_value(&row.value).expect("value");
      assert_eq!(value.sql_cpu_us, key.db_id * 10);
    }
    let source_li = store
      .source_progress(EngineKind::Pg, budget, &abort)
      .await?;
    let source = find_source(&source_li, 1);
    assert_eq!(source.progress, Progress::Closed(6));
    assert_eq!(source.interrupted, None);
    assert_eq!(source.recovery.as_ref(), Some(&report.audit));

    // Replaying the same evidence is a no-op and never doubles counters.
    let duplicate = recover(
      &store,
      77,
      GapEvidence {
        engine: EngineKind::Pg,
        node_id: 1,
        boot_epoch: epoch,
        seq: 1,
        end_hour: 6,
        row_li: stored.clone(),
      },
    )
    .await?;
    assert!(duplicate.already_confirmed);
    assert_eq!(duplicate.recovered_commit_chunk_cnt, 0);
    assert_eq!(engine_rows(&store).await.len(), 40);
    for row in engine_rows(&store).await {
      let (_, key, _) = decode_engine_key(&row.key).expect("engine key");
      let value = decode_value(&row.value).expect("value");
      assert_eq!(value.sql_cpu_us, key.db_id * 10);
    }
    // A different recovery after confirmation cannot overwrite the audit.
    assert!(matches!(
      recover(
        &store,
        78,
        GapEvidence {
          engine: EngineKind::Pg,
          node_id: 1,
          boot_epoch: epoch,
          seq: 1,
          end_hour: 7,
          row_li: stored,
        }
      )
      .await,
      Err(Error::InvalidUsage)
    ));
    Ok(())
  })
}

#[test]
fn recovery_rejects_foreign_progress_key_and_keeps_target_state() -> anydb_usage::Result<()> {
  MockRuntime::new().expect("runtime").block_on(async {
    let cluster = MockCluster::new();
    let (store, pg) = store_with(&cluster);
    let (budget, abort) = budget_and_abort();
    let (mut rows, epoch) = partial_gap(&store, &pg).await;
    let target = UsageTarget::Engine(EngineKind::Pg);
    clock_hour(6);
    let _node2 = store
      .register_writer(EngineKind::Pg, 2, budget, &abort)
      .await?;
    let node2_before = flush_state(&store, target, 2).await;
    // A foreign sequence key with an empty value must never overwrite the
    // progress row of another node.
    rows.push(UsageRow {
      target,
      key: flush_seq_key(target, 2),
      value: KeyBuf::new(),
    });
    assert!(matches!(
      recover(
        &store,
        77,
        GapEvidence {
          engine: EngineKind::Pg,
          node_id: 1,
          boot_epoch: epoch,
          seq: 1,
          end_hour: 6,
          row_li: rows,
        },
      )
      .await,
      Err(Error::InvalidUsage)
    ));
    assert_eq!(flush_state(&store, target, 2).await, node2_before);
    let source_li = store
      .source_progress(EngineKind::Pg, budget, &abort)
      .await?;
    let source = find_source(&source_li, 1);
    assert_eq!(source.progress, Progress::Gap(5));
    assert_eq!(
      source
        .interrupted
        .as_ref()
        .expect("interrupted")
        .committed_cnt(),
      1
    );
    Ok(())
  })
}

#[test]
fn recovery_rejects_duplicate_rows_split_across_chunks() -> anydb_usage::Result<()> {
  MockRuntime::new().expect("runtime").block_on(async {
    let cluster = MockCluster::new();
    let (store, pg) = store_with(&cluster);
    let (budget, abort) = budget_and_abort();
    let (_rows, epoch) = partial_gap(&store, &pg).await;
    let target = UsageTarget::Engine(EngineKind::Pg);
    // 31 distinct keys followed by a duplicate pair places the pair across
    // the 16-row chunk boundary while keeping the three-chunk batch shape.
    let mut row_li: Vec<UsageRow> = (1..=31).map(|db| cpu_row(db, 5, 10)).collect();
    row_li.push(cpu_row(32, 5, 10));
    row_li.push(cpu_row(32, 5, 10));
    assert!(matches!(
      recover(
        &store,
        77,
        GapEvidence {
          engine: EngineKind::Pg,
          node_id: 1,
          boot_epoch: epoch,
          seq: 1,
          end_hour: 6,
          row_li,
        },
      )
      .await,
      Err(Error::InvalidUsage)
    ));
    let cpu_rows = store
      .scan_range(target, &table_range(SYS_USAGE_CPU_HOURLY), budget, &abort)
      .await?;
    assert!(cpu_rows.is_empty());
    let source_li = store
      .source_progress(EngineKind::Pg, budget, &abort)
      .await?;
    assert_eq!(find_source(&source_li, 1).progress, Progress::Gap(5));
    Ok(())
  })
}

#[test]
fn recovery_rejects_wrong_engine_tag_and_length_in_evidence() -> anydb_usage::Result<()> {
  MockRuntime::new().expect("runtime").block_on(async {
    let cluster = MockCluster::new();
    let (store, pg) = store_with(&cluster);
    let (budget, abort) = budget_and_abort();
    let (rows, epoch) = partial_gap(&store, &pg).await;
    // A key whose engine tag names Valkey cannot be applied to Pg.
    let mut wrong_tag = rows.clone();
    let mut key = wrong_tag[0].key.to_vec();
    key[PREFIX_LEN + 16] = EngineKind::Valkey as u8;
    wrong_tag[0].key = KeyBuf::from_vec(key);
    assert!(matches!(
      recover(
        &store,
        77,
        GapEvidence {
          engine: EngineKind::Pg,
          node_id: 1,
          boot_epoch: epoch,
          seq: 1,
          end_hour: 6,
          row_li: wrong_tag,
        },
      )
      .await,
      Err(Error::InvalidUsage)
    ));
    // A truncated key must also be rejected before any chunk commits.
    let mut short = rows;
    short[0].key = KeyBuf::from_slice(&short[0].key[..PREFIX_LEN]);
    assert!(matches!(
      recover(
        &store,
        77,
        GapEvidence {
          engine: EngineKind::Pg,
          node_id: 1,
          boot_epoch: epoch,
          seq: 1,
          end_hour: 6,
          row_li: short,
        },
      )
      .await,
      Err(Error::InvalidUsage)
    ));
    let source_li = store
      .source_progress(EngineKind::Pg, budget, &abort)
      .await?;
    assert_eq!(find_source(&source_li, 1).progress, Progress::Gap(5));
    Ok(())
  })
}

#[test]
fn gap_without_trusted_batch_keeps_last_safe_hour_and_pauses_publication() -> anydb_usage::Result<()>
{
  MockRuntime::new().expect("runtime").block_on(async {
    let cluster = MockCluster::new();
    let (store, _pg) = store_with(&cluster);
    let (budget, abort) = budget_and_abort();
    clock_hour(5);
    let _writer = store
      .register_writer(EngineKind::Pg, 1, budget, &abort)
      .await?;
    let old = find_source(
      &store
        .source_progress(EngineKind::Pg, budget, &abort)
        .await?,
      1,
    )
    .boot_epoch;
    clock_hour(6);
    let _takeover = store
      .register_writer(EngineKind::Pg, 1, budget, &abort)
      .await?;
    let source_li = store
      .source_progress(EngineKind::Pg, budget, &abort)
      .await?;
    let source = find_source(&source_li, 1);
    assert_eq!(source.progress, Progress::Gap(5));
    assert_eq!(source.interrupted, None);
    // A node with no committed batch cannot prove zero usage for the gap.
    assert!(matches!(
      store.publishable_hour(EngineKind::Pg, budget, &abort).await,
      Err(Error::InvalidUsage)
    ));
    let owner = UsageOwner {
      org_id: OrgId::new(5),
      engine: EngineKind::Pg,
      db_id: DatabaseId::new(9),
      user_id: None,
    };
    assert!(matches!(
      store.confirmed_usage(owner, 0, 6, budget, &abort).await,
      Err(Error::InvalidUsage)
    ));
    // A gap with no interrupted batch is still recoverable from trusted
    // evidence instead of locking the source forever.
    let report = recover(
      &store,
      77,
      GapEvidence {
        engine: EngineKind::Pg,
        node_id: 1,
        boot_epoch: old,
        seq: 1,
        end_hour: 6,
        row_li: vec![engine_row(1, 10)],
      },
    )
    .await?;
    assert_eq!(report.before, Progress::Gap(5));
    assert_eq!(report.after, Progress::Closed(6));
    assert_eq!(report.recovered_commit_chunk_cnt, 1);
    assert_eq!(report.total_chunk_cnt, 1);
    assert!(!report.already_confirmed);
    assert_eq!(report.audit.before, Progress::Gap(5));
    assert_eq!(report.audit.after, Progress::Closed(6));
    let after = store
      .source_progress(EngineKind::Pg, budget, &abort)
      .await?;
    let source = find_source(&after, 1);
    assert_eq!(source.progress, Progress::Closed(6));
    assert_eq!(source.interrupted, None);
    assert_eq!(source.recovery.as_ref(), Some(&report.audit));
    assert_eq!(engine_rows(&store).await.len(), 1);
    // Zero operator identity and mismatched evidence are rejected.
    assert!(matches!(OperatorId::new(0), Err(Error::InvalidUsage)));
    Ok(())
  })
}

#[test]
fn takeover_during_recovery_rejects_stale_repair_and_old_worker() -> anydb_usage::Result<()> {
  MockRuntime::new().expect("runtime").block_on(async {
    let cluster = MockCluster::new();
    let (store, pg) = store_with(&cluster);
    let (budget, abort) = budget_and_abort();
    let (rows, epoch) = partial_gap(&store, &pg).await;
    let before = store
      .source_progress(EngineKind::Pg, budget, &abort)
      .await?;
    let main_epoch = find_source(&before, 1).boot_epoch;
    let evidence = GapEvidence {
      engine: EngineKind::Pg,
      node_id: 1,
      boot_epoch: epoch,
      seq: 1,
      end_hour: 6,
      row_li: rows.clone(),
    };
    let recovery = GapRecovery {
      operator: OperatorId::new(77)?,
      evidence: evidence.clone(),
    };
    let repair = store
      .recover_gap_with_hook(&recovery, budget, &abort, async |chunk_idx| {
        if chunk_idx == 1 {
          let _newer = store
            .register_writer(EngineKind::Pg, 1, budget, &abort)
            .await?;
        }
        Ok(())
      })
      .await;
    assert!(matches!(repair, Err(Error::StaleWriter)));
    let after = store
      .source_progress(EngineKind::Pg, budget, &abort)
      .await?;
    let current = find_source(&after, 1);
    assert_eq!(current.progress, Progress::Gap(5));
    assert_ne!(current.boot_epoch, main_epoch);
    assert_eq!(current.recovery, None);
    let interrupted = current.interrupted.as_ref().expect("interrupted");
    assert!(interrupted.committed_cnt() >= 2);
    assert_eq!(engine_rows(&store).await.len(), 16 + 16);

    // The old writer generation is also refused for new batches.
    let stale = store
      .merge_target(
        UsageTarget::Engine(EngineKind::Pg),
        FlushToken {
          node_id: 1,
          boot_epoch: epoch,
          seq: 2,
        },
        &[engine_row(99, 1)],
        budget,
        &abort,
      )
      .await;
    assert!(matches!(stale, Err(Error::StaleWriter)));
    Ok(())
  })
}

#[test]
fn cancellation_preserves_gap_and_retry_finishes_missing_chunk() -> anydb_usage::Result<()> {
  MockRuntime::new().expect("runtime").block_on(async {
    let cluster = MockCluster::new();
    let (store, pg) = store_with(&cluster);
    let (budget, _) = budget_and_abort();
    let (rows, epoch) = partial_gap(&store, &pg).await;
    let evidence = GapEvidence {
      engine: EngineKind::Pg,
      node_id: 1,
      boot_epoch: epoch,
      seq: 1,
      end_hour: 6,
      row_li: rows.clone(),
    };
    let aborted = AbortSource::new();
    aborted.abort();
    assert!(matches!(
      store
        .recover_gap(
          &GapRecovery {
            operator: OperatorId::new(77)?,
            evidence: evidence.clone(),
          },
          budget,
          &aborted.token(),
        )
        .await,
      Err(Error::Canceled)
    ));
    let source_li = store
      .source_progress(EngineKind::Pg, budget, &AbortSource::new().token())
      .await?;
    let source = find_source(&source_li, 1);
    assert_eq!(source.progress, Progress::Gap(5));
    assert_eq!(
      source
        .interrupted
        .as_ref()
        .expect("interrupted")
        .committed_cnt(),
      1
    );
    assert_eq!(engine_rows(&store).await.len(), 16);

    // Cancellation after the first supplemented chunk keeps the gap and
    // persists only that chunk.
    let cancel = AbortSource::new();
    let token = cancel.token();
    let result = store
      .recover_gap_with_hook(
        &GapRecovery {
          operator: OperatorId::new(77)?,
          evidence: evidence.clone(),
        },
        budget,
        &token,
        async |chunk_idx| {
          if chunk_idx == 1 {
            cancel.abort();
          }
          Ok(())
        },
      )
      .await;
    assert!(matches!(result, Err(Error::Canceled)));
    let source_li = store
      .source_progress(EngineKind::Pg, budget, &AbortSource::new().token())
      .await?;
    let source = find_source(&source_li, 1);
    assert_eq!(source.progress, Progress::Gap(5));
    assert_eq!(
      source
        .interrupted
        .as_ref()
        .expect("interrupted")
        .committed_cnt(),
      2
    );
    assert_eq!(engine_rows(&store).await.len(), 16 + 16);

    // A retry with a live token completes the same original batch.
    let report = recover(&store, 77, evidence).await?;
    assert!(!report.already_confirmed);
    assert_eq!(report.recovered_commit_chunk_cnt, 1);
    assert_eq!(engine_rows(&store).await.len(), 40);
    Ok(())
  })
}

#[test]
fn recovery_is_isolated_per_engine_and_unaffected_engine_still_publishes() -> anydb_usage::Result<()>
{
  MockRuntime::new().expect("runtime").block_on(async {
    let cluster = MockCluster::new();
    let (store, pg) = store_with(&cluster);
    let (budget, abort) = budget_and_abort();
    let (rows, epoch) = partial_gap(&store, &pg).await;
    clock_hour(6);
    let (_tx, rx) = anydb_usage::channel_pair(8);
    let mut vk = rx.into_metered(
      store
        .register_writer(EngineKind::Valkey, 2, budget, &abort)
        .await?,
    );
    vk.flush_metered(&store, budget, &abort, |_| {}).await?;
    assert!(matches!(
      store.publishable_hour(EngineKind::Pg, budget, &abort).await,
      Err(Error::InvalidUsage)
    ));
    assert_eq!(
      store
        .publishable_hour(EngineKind::Valkey, budget, &abort)
        .await?,
      Some(6)
    );
    let report = recover(
      &store,
      77,
      GapEvidence {
        engine: EngineKind::Pg,
        node_id: 1,
        boot_epoch: epoch,
        seq: 1,
        end_hour: 6,
        row_li: rows,
      },
    )
    .await?;
    assert_eq!(report.after, Progress::Closed(6));
    assert_eq!(
      store
        .publishable_hour(EngineKind::Pg, budget, &abort)
        .await?,
      Some(6)
    );
    assert_eq!(
      store
        .publishable_hour(EngineKind::Valkey, budget, &abort)
        .await?,
      Some(6)
    );
    Ok(())
  })
}
