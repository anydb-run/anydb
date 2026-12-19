//! r10a5: recovery evidence binding, PD TSO time bounds and empty-batch gap recovery.

#[path = "support/clock_client.rs"]
mod clock_client;

use anydb_base::{DatabaseId, EngineKind, OrgId, RoleId, TimeoutBudget, UsageSlice};
use anydb_catalog::commit_mutation_li_at;
use anydb_kv::{KvClient, MutationEntry};
use anydb_kv_mock::MockCluster;
use anydb_kv_proto::kvrpcpb::Assertion;
use anydb_tuple::KeyBuf;
use anydb_usage::{
  Error, FlushState, GapEvidence, GapRecovery, OperatorId, Progress, Result, SYS_USAGE_FLUSH_SEQ,
  TiKvUsageStore, UsageKey, UsageRow, UsageStore, UsageTarget, decode_flush_state, encode_value,
  engine_hourly_key, flush_seq_key, table_range,
};
use clock_client::{ClockClient, clock_hour};
use hio::MockRuntime;
use hio_sync::{AbortSource, AbortToken};

const NODE: u64 = 1;

fn client(cluster: &MockCluster, name: &str) -> ClockClient {
  if cluster.codec(name).is_err() {
    cluster.add_keyspace(name);
  }
  let codec = cluster.codec(name).expect("keyspace codec");
  ClockClient::new(cluster.clone(), codec)
}

fn store_with(cluster: &MockCluster) -> (TiKvUsageStore<ClockClient>, ClockClient) {
  let sys = client(cluster, "anydb_sys");
  let pg = client(cluster, "anydb_pg");
  (
    TiKvUsageStore::new(sys).with_engine(EngineKind::Pg, pg.clone()),
    pg,
  )
}

fn budget_and_abort() -> (TimeoutBudget, AbortToken) {
  (TimeoutBudget::empty(), AbortSource::new().token())
}

fn engine_row(db: u64, hour: u64, cpu_us: u64) -> UsageRow {
  let key = UsageKey::new(
    EngineKind::Pg,
    NODE,
    OrgId::new(5),
    DatabaseId::new(db),
    RoleId::new(7),
  );
  let mut slice = UsageSlice::new(
    EngineKind::Pg,
    NODE,
    OrgId::new(5),
    DatabaseId::new(db),
    RoleId::new(7),
  );
  slice.sql_cpu_us = cpu_us;
  slice.window_start_ms = 0;
  UsageRow {
    target: UsageTarget::Engine(EngineKind::Pg),
    key: engine_hourly_key(&key, hour),
    value: KeyBuf::from_vec(encode_value(&slice).expect("encoded value")),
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

/// Builds a two-chunk gap whose interrupted mask has no committed chunks.
async fn open_gap(
  store: &TiKvUsageStore<ClockClient>,
  pg: &ClockClient,
) -> (u64, FlushState) {
  let target = UsageTarget::Engine(EngineKind::Pg);
  let (budget, abort) = budget_and_abort();
  clock_hour(5);
  let _writer = store
    .register_writer(EngineKind::Pg, NODE, budget, &abort)
    .await
    .expect("register");
  let source_li = store
    .source_progress(EngineKind::Pg, budget, &abort)
    .await
    .expect("source progress");
  let epoch = source_li
    .iter()
    .find(|source| source.node_id == NODE)
    .expect("source")
    .boot_epoch;
  let mut state = flush_state(store, target, NODE).await;
  state.seq = 1;
  state.chunk_cnt = 2;
  state.chunk_mask = vec![0];
  overwrite_state(pg, target, NODE, &state).await;
  clock_hour(6);
  let _replacement = store
    .register_writer(EngineKind::Pg, NODE, budget, &abort)
    .await
    .expect("takeover");
  let after = flush_state(store, target, NODE).await;
  (epoch, after)
}

fn recovery(epoch: u64, end_hour: u64, row_li: Vec<UsageRow>) -> GapRecovery {
  GapRecovery {
    operator: OperatorId::new(77).expect("operator"),
    evidence: GapEvidence {
      engine: EngineKind::Pg,
      node_id: NODE,
      boot_epoch: epoch,
      seq: 1,
      end_hour,
      row_li,
    },
  }
}

#[test]
fn recovery_rejects_mixed_evidence_after_first_chunk() -> Result<()> {
  MockRuntime::new().expect("runtime").block_on(async {
    let cluster = MockCluster::new();
    let (store, pg) = store_with(&cluster);
    let (budget, abort) = budget_and_abort();
    let rows: Vec<UsageRow> = (1..=32_u64).map(|db| engine_row(db, 5, db * 10)).collect();
    let (epoch, state) = open_gap(&store, &pg).await;
    assert_eq!(state.progress, Progress::Gap(5));
    assert_eq!(
      state.interrupted.as_ref().expect("interrupted").chunk_mask,
      vec![0]
    );

    // Commit only the first chunk with evidence E1, then stop.
    let first = recovery(epoch, 6, rows.clone());
    let stopped = store
      .recover_gap_with_hook(&first, budget, &abort, async |chunk_idx| {
        if chunk_idx == 0 {
          Err(Error::Canceled)
        } else {
          Ok(())
        }
      })
      .await;
    assert!(matches!(stopped, Err(Error::Canceled)));
    assert_eq!(engine_rows(&store).await.len(), 16);
    let after_first = flush_state(&store, UsageTarget::Engine(EngineKind::Pg), NODE).await;
    let interrupted = after_first.interrupted.as_ref().expect("interrupted");
    assert_eq!(interrupted.committed_cnt(), 1);
    assert_ne!(interrupted.evidence_hash, [0; 32]);

    // A different row set with the same identity must not fill the second chunk.
    let alt_rows: Vec<UsageRow> = (1..=32_u64).map(|db| engine_row(db, 5, db * 20)).collect();
    let mixed = store
      .recover_gap(&recovery(epoch, 6, alt_rows.clone()), budget, &abort)
      .await;
    assert!(matches!(mixed, Err(Error::Conflict { .. })));
    assert_eq!(engine_rows(&store).await.len(), 16);

    // A different end hour changes the digest and is rejected as well.
    clock_hour(7);
    let shifted = store
      .recover_gap(&recovery(epoch, 7, rows.clone()), budget, &abort)
      .await;
    assert!(matches!(shifted, Err(Error::Conflict { .. })));
    let after = flush_state(&store, UsageTarget::Engine(EngineKind::Pg), NODE).await;
    assert_eq!(after.progress, Progress::Gap(5));
    assert_eq!(after.recovery, None);
    let interrupted = after.interrupted.as_ref().expect("interrupted");
    assert_eq!(interrupted.committed_cnt(), 1);
    assert_eq!(interrupted.chunk_mask, vec![1]);
    assert_eq!(after_first.interrupted, after.interrupted);

    // The original evidence still completes the missing chunk exactly once.
    let report = store.recover_gap(&first, budget, &abort).await?;
    assert_eq!(report.after, Progress::Closed(6));
    assert_eq!(report.recovered_commit_chunk_cnt, 1);
    assert_eq!(engine_rows(&store).await.len(), 32);
    Ok(())
  })
}

#[test]
fn recovery_rejects_row_at_or_past_end_and_future_end_hour() -> Result<()> {
  MockRuntime::new().expect("runtime").block_on(async {
    let cluster = MockCluster::new();
    let (store, pg) = store_with(&cluster);
    let (budget, abort) = budget_and_abort();
    let rows: Vec<UsageRow> = (1..=32_u64).map(|db| engine_row(db, 5, db * 10)).collect();
    let (epoch, _state) = open_gap(&store, &pg).await;

    // A row exactly at end_hour is outside the proof interval.
    let late = vec![engine_row(1, 6, 10), engine_row(2, 5, 20)];
    let row_err = store
      .recover_gap(&recovery(epoch, 6, late), budget, &abort)
      .await;
    assert!(matches!(row_err, Err(Error::InvalidUsage)));

    // An end hour beyond the current PD TSO hour is rejected.
    clock_hour(6);
    let future = store
      .recover_gap(&recovery(epoch, 6 + 10_000, rows.clone()), budget, &abort)
      .await;
    assert!(matches!(future, Err(Error::InvalidUsage)));

    // Rejected evidence leaves both the gap progress and chunk mask untouched.
    let source_li = store
      .source_progress(EngineKind::Pg, budget, &abort)
      .await?;
    let source = source_li
      .iter()
      .find(|source| source.node_id == NODE)
      .expect("source");
    assert_eq!(source.progress, Progress::Gap(5));
    let interrupted = source.interrupted.as_ref().expect("interrupted");
    assert_eq!(interrupted.chunk_mask, vec![0]);
    assert_eq!(interrupted.evidence_hash, [0; 32]);
    assert_eq!(source.recovery, None);
    assert!(engine_rows(&store).await.is_empty());
    Ok(())
  })
}
