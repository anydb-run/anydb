use core::{
  future::Future,
  mem::size_of,
  pin::pin,
  task::{Context, Poll, Waker},
};

use anydb_mock_sql::{MockReplSink, MockReplSource, conformance};
use anydb_spi_rel::RelErr;
use anydb_spi_sql::{
  CdcOrigin, ChangeOp, LogicalBatch, LogicalMutation, MutationChange, ReplSinkSpi, ReplSourceSpi,
  ReplicaTag, SqlErr, SqlState,
};
use anydb_spi_type::{CommitTs, DatabaseId, EngineId, TableId, TenantId, TypeErr};

fn block_on<F: Future>(fut: F) -> F::Output {
  let waker = Waker::noop();
  let mut cx = Context::from_waker(waker);
  let mut pinned = pin!(fut);
  match pinned.as_mut().poll(&mut cx) {
    Poll::Ready(val) => val,
    Poll::Pending => panic!("mock future unexpectedly returned Pending"),
  }
}

#[test]
fn sql_err_size_and_conversions() {
  assert!(size_of::<SqlErr>() <= 24);

  let syntax = SqlErr::syntax("unexpected token", Some(7));
  assert_eq!(syntax.sqlstate().bytes(), *b"42601");
  assert_eq!(syntax.diag().map(|d| d.sqlstate_str()), Some("42601"));
  assert_eq!(syntax.diag().and_then(|d| d.pos), Some(7));

  let depth = SqlErr::TriggerDepth {
    depth: 32,
    limit: 32,
  };
  assert_eq!(depth.sqlstate().bytes(), *b"54001");

  // IF29: construct-time SQLSTATE validation rejects invalid bytes without fallback.
  let ok_state = SqlState::parse_str("22P02").expect("valid sqlstate");
  assert_eq!(ok_state.as_str(), "22P02");
  assert_eq!(ok_state.to_string(), "22P02");
  let custom = SqlErr::with_sqlstate(ok_state, 0, "bad input");
  assert_eq!(custom.to_string(), "sqlstate 22P02: bad input");

  assert_eq!(SqlState::new([0xFF, b'2', b'0', b'0', b'0']), Err(SqlErr::InvalidSqlState));
  assert_eq!(SqlState::new(*b"42p01"), Err(SqlErr::InvalidSqlState));
  assert_eq!(SqlState::new(*b"42 01"), Err(SqlErr::InvalidSqlState));
  assert_eq!(SqlState::new(*b"42\n01"), Err(SqlErr::InvalidSqlState));
  assert_eq!(SqlState::parse_str("4260"), Err(SqlErr::InvalidSqlState));
  assert_eq!(SqlState::parse_str("426011"), Err(SqlErr::InvalidSqlState));
  assert_eq!(SqlErr::InvalidSqlState.sqlstate().bytes(), *b"22023");

  let from_type: SqlErr = TypeErr::Truncated.into();
  assert!(matches!(from_type, SqlErr::Type(_)));

  let from_rel: SqlErr = RelErr::PartitionNotFound.into();
  assert!(matches!(from_rel, SqlErr::Rel(_)));
}

#[test]
fn repl_batch_echo_suppression_and_ddl_round_trip() {
  let now_ms = hio_exec::try_wall_clock_ms().unwrap_or(1_000);
  let ts1 = CommitTs::from_part(now_ms, 1);
  let ts2 = CommitTs::from_part(now_ms, 2);
  let tag_a = ReplicaTag::new(1).unwrap();
  let tag_b = ReplicaTag::new(2).unwrap();
  assert_eq!(ReplicaTag::new(0), Err(SqlErr::InvalidReplicaTag(0)));
  assert_eq!(ReplicaTag::new(16), Err(SqlErr::InvalidReplicaTag(16)));
  assert_eq!(CdcOrigin::from_txn_source(0xFF02), CdcOrigin::Replica(tag_b));

  let table_id = TableId::new(5001);
  let mutation_li = [
    LogicalMutation {
      table_id,
      key: b"k1",
      change: MutationChange::Put(b"v1"),
      old_value: None,
      start_ts: ts1,
      commit_ts: ts1,
      origin: CdcOrigin::Local,
    },
    LogicalMutation {
      table_id,
      key: b"k2",
      change: MutationChange::Put(b"echo"),
      old_value: None,
      start_ts: ts1,
      commit_ts: ts1,
      origin: CdcOrigin::Replica(tag_a),
    },
  ];
  assert_eq!(mutation_li[0].op(), ChangeOp::Put);
  assert_eq!(mutation_li[0].value(), Some(b"v1".as_slice()));

  let batch = LogicalBatch {
    engine: EngineId::PG,
    tenant_id: TenantId::ROOT,
    db_id: DatabaseId::new(10),
    resolved_ts: ts1,
    mutation_li: &mutation_li,
  };

  let mut sink = MockReplSink::new(true);
  let frame = block_on(sink.encode_batch(&batch)).unwrap().unwrap();
  assert_eq!(sink.echo_drop_cnt, 1);
  assert_eq!(frame.mutation_li.len(), 1);
  block_on(sink.ack_watermark(ts1)).unwrap();
  assert_eq!(sink.confirmed_ts, Some(ts1));
  assert!(block_on(sink.ack_watermark(CommitTs::from_part(now_ms.saturating_sub(1), 0))).is_err());

  let mut source = MockReplSource::new(tag_a);
  let cp = block_on(source.apply_batch(&frame)).unwrap();
  assert_eq!(cp, ts1);
  assert_eq!(source.get_row(table_id, b"k1"), Some(b"v1".as_slice()));

  // Apply a delete batch alongside a self-origin echo that source must drop.
  let del_mutation_li = [
    LogicalMutation {
      table_id,
      key: b"k1",
      change: MutationChange::Delete,
      old_value: Some(b"v1"),
      start_ts: ts2,
      commit_ts: ts2,
      origin: CdcOrigin::Replica(tag_b),
    },
    LogicalMutation {
      table_id,
      key: b"k3",
      change: MutationChange::Put(b"self"),
      old_value: None,
      start_ts: ts2,
      commit_ts: ts2,
      origin: CdcOrigin::Replica(tag_a),
    },
  ];
  let mut pass_sink = MockReplSink::new(false);
  let del_batch = LogicalBatch {
    engine: EngineId::PG,
    tenant_id: TenantId::ROOT,
    db_id: DatabaseId::new(10),
    resolved_ts: ts2,
    mutation_li: &del_mutation_li,
  };
  let del_frame = block_on(pass_sink.encode_batch(&del_batch))
    .unwrap()
    .unwrap();
  let cp2 = block_on(source.apply_batch(&del_frame)).unwrap();
  assert_eq!(cp2, ts2);
  assert_eq!(source.get_row(table_id, b"k1"), None);
  assert_eq!(source.get_row(table_id, b"k3"), None);
  assert_eq!(source.skipped_self_echo_cnt, 1);
}

#[test]
fn sql_conformance_suite_passes() {
  let table_id = TableId::new(9001);
  let ts = CommitTs::from_part(10_000, 1);
  let mutation_li = [LogicalMutation {
    table_id,
    key: b"k1",
    change: MutationChange::Put(b"v1"),
    old_value: None,
    start_ts: ts,
    commit_ts: ts,
    origin: CdcOrigin::Local,
  }];
  let batch = LogicalBatch {
    engine: EngineId::PG,
    tenant_id: TenantId::ROOT,
    db_id: DatabaseId::new(10),
    resolved_ts: ts,
    mutation_li: &mutation_li,
  };
  let mut sink = MockReplSink::new(true);
  block_on(conformance::check_repl_sink(&mut sink, &batch)).expect("repl sink conformance");

  let frame = sink.encoded_frame_li[0].clone();
  let mut source = MockReplSource::new(ReplicaTag::new(1).expect("tag"));
  block_on(conformance::check_repl_source(&mut source, &frame, ts))
    .expect("repl source conformance");
}
