//! r9k12c: legacy-compatible flush codec, merged Prometheus sampler and
//! deterministic recovery scheduling without a production yield.

#[path = "support/clock_client.rs"]
mod clock_client;

use core::cell::RefCell;

use anydb_base::{DatabaseId, EngineKind, OrgId, RoleId, TimeoutBudget, UsageSlice};
use anydb_catalog::commit_mutation_li_at;
use anydb_kv::{KvClient, MutationEntry};
use anydb_kv_mock::MockCluster;
use anydb_kv_proto::kvrpcpb::Assertion;
use anydb_tuple::KeyBuf;
use anydb_usage::{
  Error, FlushState, GapEvidence, GapRecovery, InterruptedBatch, OperatorId, Progress,
  RecoveryAudit, Result, SYS_USAGE_FLUSH_SEQ, TiKvUsageStore, UsageKey, UsageRollup, UsageRow,
  UsageStore, UsageTarget, decode_flush_state, encode_value, engine_hourly_key, flush_seq_key,
  table_range,
};
use clock_client::{ClockClient, clock_hour};
use hio::MockRuntime;
use hio_sync::AbortSource;

fn push_u32(out: &mut Vec<u8>, value: u32) {
  out.extend_from_slice(&value.to_be_bytes());
}

fn push_u64(out: &mut Vec<u8>, value: u64) {
  out.extend_from_slice(&value.to_be_bytes());
}

fn push_progress(out: &mut Vec<u8>, progress: Progress) {
  let (tag, hour) = match progress {
    Progress::Unknown => (0, 0),
    Progress::Active(hour) => (1, hour),
    Progress::Closed(hour) => (2, hour),
    Progress::Gap(hour) => (3, hour),
    Progress::Starting(hour) => (4, hour),
  };
  out.push(tag);
  push_u64(out, hour);
}

fn full_state() -> FlushState {
  FlushState {
    progress: Progress::Gap(5),
    boot_epoch: 0x1122_3344_5566_7788,
    seq: 9,
    chunk_cnt: 17,
    chunk_mask: vec![0x81, 0x00, 0x01],
    interrupted: Some(InterruptedBatch {
      boot_epoch: 0x0102_0304_0506_0708,
      seq: 7,
      chunk_cnt: 17,
      chunk_mask: vec![0x01, 0x00, 0x01],
      evidence_hash: [0x5A; 32],
    }),
    recovery: Some(RecoveryAudit {
      operator: 77,
      node_id: 3,
      boot_epoch: 0x0102_0304_0506_0708,
      seq: 7,
      chunk_cnt: 17,
      evidence_hash: [0xA5; 32],
      before: Progress::Gap(5),
      after: Progress::Closed(6),
    }),
  }
}

fn encoded_bytes(state: &FlushState) -> Vec<u8> {
  let mut out = Vec::new();
  out.extend_from_slice(b"US3\0");
  push_u64(&mut out, state.boot_epoch);
  push_u64(&mut out, state.seq);
  push_u32(&mut out, state.chunk_cnt);
  push_progress(&mut out, state.progress);
  out.extend_from_slice(&state.chunk_mask);
  let mut flags = 0_u8;
  if state.interrupted.is_some() {
    flags |= 1;
  }
  if state.recovery.is_some() {
    flags |= 2;
  }
  out.push(flags);
  if let Some(batch) = &state.interrupted {
    push_u64(&mut out, batch.boot_epoch);
    push_u64(&mut out, batch.seq);
    push_u32(&mut out, batch.chunk_cnt);
    out.extend_from_slice(&batch.chunk_mask);
    out.extend_from_slice(&batch.evidence_hash);
  }
  if let Some(audit) = &state.recovery {
    push_u64(&mut out, audit.operator);
    push_u64(&mut out, audit.node_id);
    push_u64(&mut out, audit.boot_epoch);
    push_u64(&mut out, audit.seq);
    push_u32(&mut out, audit.chunk_cnt);
    out.extend_from_slice(&audit.evidence_hash);
    push_progress(&mut out, audit.before);
    push_progress(&mut out, audit.after);
  }
  out
}

#[test]
fn r9k12c_flush_state_codec_uses_us3_and_rejects_legacy() {
  let state = full_state();
  let expected = encoded_bytes(&state);
  assert_eq!(state.encode(), expected);
  assert_eq!(decode_flush_state(&expected).expect("decode"), state);

  // Every truncated prefix is rejected, as is any trailing byte.
  for len in 0..expected.len() {
    assert!(decode_flush_state(&expected[..len]).is_err(), "len {len}");
  }
  let mut trailing = expected.clone();
  trailing.push(0);
  assert!(decode_flush_state(&trailing).is_err());

  // A stale magic, including the previous US2 version, is rejected explicitly.
  let mut wrong_magic = expected.clone();
  wrong_magic[3] = b'1';
  assert!(decode_flush_state(&wrong_magic).is_err());
  let mut legacy_magic = expected.clone();
  legacy_magic[3] = b'2';
  assert!(decode_flush_state(&legacy_magic).is_err());
  let mut bad_flags = expected.clone();
  bad_flags[4 + 8 + 8 + 4 + 1 + 8 + 3] |= 0x80;
  assert!(decode_flush_state(&bad_flags).is_err());

  // A state without the optional records keeps the exact same header layout.
  let plain = FlushState {
    progress: Progress::Active(4),
    boot_epoch: 2,
    seq: 3,
    chunk_cnt: 1,
    chunk_mask: vec![1],
    interrupted: None,
    recovery: None,
  };
  let plain_raw = encoded_bytes(&plain);
  assert_eq!(plain.encode(), plain_raw);
  assert_eq!(decode_flush_state(&plain_raw).expect("decode plain"), plain);
}

fn slice(
  engine: EngineKind,
  node_id: u64,
  org_id: u64,
  db_id: u64,
  role_id: u64,
  base: u64,
) -> UsageSlice {
  let mut slice = UsageSlice::new(
    engine,
    node_id,
    OrgId::new(org_id),
    DatabaseId::new(db_id),
    RoleId::new(role_id),
  );
  slice.sql_cpu_us = base;
  slice.tikv_cpu_us = base + 1;
  slice.read_op_cnt = base + 2;
  slice.write_op_cnt = base + 3;
  slice.processed_byte_cnt = base + 4;
  slice.write_byte_cnt = base + 5;
  slice.net_byte_cnt = base + 6;
  slice.window_start_ms = 1_000;
  slice
}

fn push_metric(expected: &mut String, name: &str, help: &str, value: u64) {
  expected.push_str("# HELP ");
  expected.push_str(name);
  expected.push(' ');
  expected.push_str(help);
  expected.push_str("\n# TYPE ");
  expected.push_str(name);
  expected.push_str(" counter\n");
  expected.push_str(name);
  expected.push_str("{engine=\"pg\",node_id=\"3\"} ");
  expected.push_str(&value.to_string());
  expected.push('\n');
}

#[test]
fn r9k12c_prometheus_samples_match_merged_renderer_bytes() {
  let mut rollup = UsageRollup::new();
  assert!(rollup.ingest(slice(EngineKind::Pg, 3, 1, 10, 4, 100)));
  assert!(!rollup.ingest(slice(EngineKind::Pg, 3, 0, 10, 4, 200).with_internal(true)));

  let mut expected = String::new();
  let billable = [
    (
      "anydb_usage_sql_cpu_us_total",
      "SQL CPU microseconds per org database role.",
      100,
    ),
    (
      "anydb_usage_tikv_cpu_us_total",
      "TiKV CPU microseconds per org database role.",
      101,
    ),
    (
      "anydb_usage_read_op_total",
      "Logical read operations per org database role.",
      102,
    ),
    (
      "anydb_usage_write_op_total",
      "Logical write operations per org database role.",
      103,
    ),
    (
      "anydb_usage_processed_byte_total",
      "Bytes scanned or read per org database role.",
      104,
    ),
    (
      "anydb_usage_write_byte_total",
      "Bytes written per org database role.",
      105,
    ),
    (
      "anydb_usage_net_byte_total",
      "Wire bytes exchanged per org database role.",
      106,
    ),
  ];
  for (name, help, value) in billable {
    push_metric(&mut expected, name, help, value);
  }
  let internal = [
    (
      "anydb_usage_internal_sql_cpu_us_total",
      "Internal SQL CPU microseconds per engine and node.",
      200,
    ),
    (
      "anydb_usage_internal_tikv_cpu_us_total",
      "Internal TiKV CPU microseconds per engine and node.",
      201,
    ),
    (
      "anydb_usage_internal_read_op_total",
      "Internal logical read operations per engine and node.",
      202,
    ),
    (
      "anydb_usage_internal_write_op_total",
      "Internal logical write operations per engine and node.",
      203,
    ),
    (
      "anydb_usage_internal_processed_byte_total",
      "Internal bytes scanned or read per engine and node.",
      204,
    ),
    (
      "anydb_usage_internal_write_byte_total",
      "Internal bytes written per engine and node.",
      205,
    ),
    (
      "anydb_usage_internal_net_byte_total",
      "Internal wire bytes exchanged per engine and node.",
      206,
    ),
  ];
  for (name, help, value) in internal {
    push_metric(&mut expected, name, help, value);
  }

  assert_eq!(rollup.render_prometheus(), expected);
}

fn store_with(cluster: &MockCluster) -> (TiKvUsageStore<ClockClient>, ClockClient) {
  cluster.add_keyspace("anydb_sys");
  cluster.add_keyspace("anydb_pg");
  let sys = ClockClient::new(
    cluster.clone(),
    cluster.codec("anydb_sys").expect("sys codec"),
  );
  let pg = ClockClient::new(
    cluster.clone(),
    cluster.codec("anydb_pg").expect("pg codec"),
  );
  (
    TiKvUsageStore::new(sys).with_engine(EngineKind::Pg, pg.clone()),
    pg,
  )
}

fn budget_and_abort() -> (TimeoutBudget, hio_sync::AbortToken) {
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
  let epoch = source_li
    .iter()
    .find(|source| source.node_id == 1)
    .expect("source")
    .boot_epoch;
  let rows: Vec<UsageRow> = (1..=40_u64).map(|db| engine_row(db, db * 10)).collect();
  store
    .merge_target(
      target,
      anydb_usage::FlushToken {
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
  let (budget, abort) = budget_and_abort();
  let row_li = store
    .scan_range(target, &table_range(SYS_USAGE_FLUSH_SEQ), budget, &abort)
    .await
    .expect("flush state scan");
  let key = flush_seq_key(target, 1);
  let row = row_li
    .iter()
    .find(|row| row.key.as_slice() == key.as_slice())
    .expect("flush state row");
  let mut state = decode_flush_state(&row.value).expect("state decode");
  state.chunk_cnt = 3;
  state.chunk_mask = vec![1];
  overwrite_state(pg, target, 1, &state).await;
  clock_hour(6);
  let _replacement = store
    .register_writer(EngineKind::Pg, 1, budget, &abort)
    .await
    .expect("takeover");
  (rows, epoch)
}

#[test]
fn r9k12c_recovery_hook_visits_each_chunk_in_order() -> Result<()> {
  MockRuntime::new().expect("runtime").block_on(async {
    let cluster = MockCluster::new();
    let (store, pg) = store_with(&cluster);
    let (rows, epoch) = partial_gap(&store, &pg).await;
    let (budget, abort) = budget_and_abort();
    let recovery = GapRecovery {
      operator: OperatorId::new(77)?,
      evidence: GapEvidence {
        engine: EngineKind::Pg,
        node_id: 1,
        boot_epoch: epoch,
        seq: 1,
        end_hour: 6,
        row_li: rows,
      },
    };
    let seen = RefCell::new(Vec::new());
    let report = store
      .recover_gap_with_hook(&recovery, budget, &abort, async |chunk_idx| {
        seen.borrow_mut().push(chunk_idx);
        Ok(())
      })
      .await?;
    assert_eq!(*seen.borrow(), vec![0, 1, 2]);
    assert_eq!(report.recovered_commit_chunk_cnt, 2);
    assert_eq!(report.after, Progress::Closed(6));
    assert_eq!(report.before, Progress::Gap(5));
    Ok(())
  })
}

#[test]
fn r9k12c_recovery_hook_cancels_deterministically_after_one_chunk() -> Result<()> {
  MockRuntime::new().expect("runtime").block_on(async {
    let cluster = MockCluster::new();
    let (store, pg) = store_with(&cluster);
    let (rows, epoch) = partial_gap(&store, &pg).await;
    let (budget, _) = budget_and_abort();
    let cancel = AbortSource::new();
    let token = cancel.token();
    let recovery = GapRecovery {
      operator: OperatorId::new(77)?,
      evidence: GapEvidence {
        engine: EngineKind::Pg,
        node_id: 1,
        boot_epoch: epoch,
        seq: 1,
        end_hour: 6,
        row_li: rows,
      },
    };
    let seen = RefCell::new(Vec::new());
    let result = store
      .recover_gap_with_hook(&recovery, budget, &token, async |chunk_idx| {
        seen.borrow_mut().push(chunk_idx);
        if chunk_idx == 1 {
          cancel.abort();
        }
        Ok(())
      })
      .await;
    assert!(matches!(result, Err(Error::Canceled)));
    assert_eq!(*seen.borrow(), vec![0, 1]);
    let source_li = store
      .source_progress(EngineKind::Pg, budget, &AbortSource::new().token())
      .await?;
    let source = source_li
      .iter()
      .find(|source| source.node_id == 1)
      .expect("source");
    assert_eq!(source.progress, Progress::Gap(5));
    assert_eq!(
      source
        .interrupted
        .as_ref()
        .expect("interrupted")
        .committed_cnt(),
      2
    );
    Ok(())
  })
}
