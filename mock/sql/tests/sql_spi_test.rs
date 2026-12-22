use core::{
  future::Future,
  mem::size_of,
  pin::pin,
  task::{Context, Poll, Waker},
};

use anydb_mock_sql::{
  FLAG_BACKTICK, FLAG_DDL_IMPLICIT_COMMIT, FLAG_DIV_NULL_WARN, FLAG_DML_SATURATE,
  FLAG_EMPTY_IS_NULL, FLAG_FOLD_UPPER, FLAG_OVERFLOW_SATURATE, FLAG_TRIGGER_CREATION_ORDER,
  MockCfgDialect, MockDialect, MockParser, MockReplSink, MockReplSource, MockReplTxn,
  MockRoutineHost, MockRoutineKind, MockTriggerHost, MockTriggerRule, conformance,
};
use anydb_spi_rel::{ColumnMeta, HandleLayout, RelErr, SchemaFence, TableKind, TableMeta};
use anydb_spi_sql::{
  CaseFold, CdcOrigin, ChangeOp, DdlStatement, DefaultNullOrder, DivByZeroMode, DmlCoercion,
  LogicalBatch, LogicalMutation, MutationChange, OverflowMode, PushdownFeature, QuoteStyle,
  ReplDdlSpi, ReplSinkSpi, ReplSourceSpi, ReplicaTag, RoutineCall, RoutineCursorSpi,
  RoutineHostSpi, RoutineOut, SqlDialect, SqlErr, SqlParserSpi, StmtKind, TriggerAction,
  TriggerEvent, TriggerHost, TriggerLevel, TriggerMask, TriggerOrder, TriggerReplRole,
  TriggerRowCtx, TriggerTiming, TxnDdlMode,
};
use anydb_spi_type::{
  ColId, CommitTs, DatabaseId, EngineId, OrgId, OwnedDatum, SchemaId, SchemaVer, SqlType,
  TableId, TenantId, TypeErr,
};

fn block_on<F: Future>(fut: F) -> F::Output {
  let waker = Waker::noop();
  let mut cx = Context::from_waker(waker);
  let mut pinned = pin!(fut);
  match pinned.as_mut().poll(&mut cx) {
    Poll::Ready(val) => val,
    Poll::Pending => panic!("mock future unexpectedly returned Pending"),
  }
}

fn sample_table_meta(table_id: TableId, ver: SchemaVer) -> TableMeta {
  TableMeta {
    org_id: OrgId::new(1),
    db_id: DatabaseId::new(10),
    schema_id: SchemaId::new(2),
    table_id,
    name: "orders".to_owned(),
    kind: TableKind::User,
    version: ver,
    handle: HandleLayout::IntPk(ColId::new(1)),
    shard_by: vec![ColId::new(1)],
    colocation_group: None,
    column_li: vec![ColumnMeta::new(ColId::new(1), "id", SqlType::Int8)],
    index_li: Vec::new(),
    partition: None,
    rls: false,
    force_rls: false,
  }
}

#[test]
fn sql_err_size_and_conversions() {
  assert!(size_of::<SqlErr>() <= 24);

  let syntax = SqlErr::syntax("unexpected token", Some(7));
  assert_eq!(syntax.sqlstate(), *b"42601");
  assert_eq!(syntax.diag().and_then(|d| d.pos), Some(7));

  let depth = SqlErr::TriggerDepth {
    depth: 32,
    limit: 32,
  };
  assert_eq!(depth.sqlstate(), *b"54001");

  let from_type: SqlErr = TypeErr::Truncated.into();
  assert!(matches!(from_type, SqlErr::Type(_)));

  let from_rel: SqlErr = RelErr::PartitionNotFound.into();
  assert!(matches!(from_rel, SqlErr::Rel(_)));
}

#[test]
fn dialect_policy_and_quoting() {
  type MariaLike = MockCfgDialect<
    {
      FLAG_BACKTICK
        | FLAG_DIV_NULL_WARN
        | FLAG_OVERFLOW_SATURATE
        | FLAG_DML_SATURATE
        | FLAG_DDL_IMPLICIT_COMMIT
        | FLAG_TRIGGER_CREATION_ORDER
    },
  >;
  type OracleLike = MockCfgDialect<{ FLAG_FOLD_UPPER | FLAG_EMPTY_IS_NULL }>;

  assert_eq!(MockDialect::ENGINE, EngineId::PG);
  assert_eq!(MockDialect::QUOTE_STYLE, QuoteStyle::DoubleQuote);
  assert_eq!(MockDialect::TXN_DDL_MODE, TxnDdlMode::Transactional);
  assert_eq!(MockDialect::ASC_DEFAULT_NULL, DefaultNullOrder::Last);
  assert_eq!(MockDialect::default_search_path(), &["$user", "public"]);
  assert!(MockDialect::is_reserved_keyword("select"));
  assert!(!MockDialect::is_empty_str_null(""));

  let mut buf = String::new();
  MockDialect::fold_ident("OrderItem", false, &mut buf);
  assert_eq!(buf, "orderitem");
  buf.clear();
  MockDialect::QUOTE_STYLE.write_ident("a\"b", true, &mut buf);
  assert_eq!(buf, "\"a\"\"b\"");

  assert_eq!(MariaLike::ENGINE, EngineId::MARIADB);
  assert_eq!(MariaLike::DIV_BY_ZERO, DivByZeroMode::NullWarning);
  assert_eq!(MariaLike::OVERFLOW_MODE, OverflowMode::SaturateWarning);
  assert_eq!(MariaLike::DML_OVERFLOW_MODE, DmlCoercion::SaturateWarning);
  assert_eq!(MariaLike::TXN_DDL_MODE, TxnDdlMode::ImplicitCommitBeforeAfter);
  assert_eq!(MariaLike::TRIGGER_ORDER, TriggerOrder::Creation);
  assert!(!MariaLike::pushdown_safe(PushdownFeature::DivExpr, 0));

  buf.clear();
  MariaLike::QUOTE_STYLE.write_ident("a`b", true, &mut buf);
  assert_eq!(buf, "`a``b`");

  assert_eq!(OracleLike::ENGINE, EngineId::ORACLE);
  assert_eq!(OracleLike::UNQUOTED_FOLD, CaseFold::Upper);
  assert!(OracleLike::is_empty_str_null(""));
  assert!(!OracleLike::pushdown_safe(PushdownFeature::EmptyStringNull, 0));
  buf.clear();
  OracleLike::fold_ident("orders", false, &mut buf);
  assert_eq!(buf, "ORDERS");

  assert_eq!(
    MockDialect::agg_result_type("sum", SqlType::Int4, 0),
    SqlType::Int8
  );
  assert_eq!(
    MockDialect::map_error(&SqlErr::InvalidReplicaTag(99)).sqlstate,
    *b"22023"
  );
}

#[test]
fn parser_split_classify_and_errors() {
  let parser = MockParser::default();
  assert_eq!(parser.classify("  SELECT * FROM t"), StmtKind::Select);
  assert_eq!(
    parser.classify("CREATE OR REPLACE FUNCTION f()"),
    StmtKind::CreateRoutine
  );

  let stmt_li = parser
    .parse("SELECT 'a;b' FROM \"Orders\" WHERE id = $1; UPDATE Orders SET c = ?;")
    .unwrap();
  assert_eq!(stmt_li.len(), 2);
  assert_eq!(stmt_li[0].kind, StmtKind::Select);
  assert_eq!(stmt_li[0].target_table.as_deref(), Some("Orders"));
  assert_eq!(stmt_li[0].param_cnt, 1);
  assert!(stmt_li[0].read_only);
  assert_eq!(stmt_li[1].kind, StmtKind::Update);
  assert_eq!(stmt_li[1].target_table.as_deref(), Some("orders"));
  assert_eq!(stmt_li[1].param_cnt, 1);
  assert!(!stmt_li[1].read_only);

  let ddl = parser.parse_one("ALTER TABLE Orders ADD COLUMN x int").unwrap();
  assert!(ddl.kind.is_ddl());
  assert_eq!(ddl.target_table.as_deref(), Some("orders"));

  assert!(parser.parse_one("SELECT 1; SELECT 2").is_err());
  assert!(parser.parse("SELECT 'unterminated").is_err());

  let injected = MockParser::default().with_fail_on("BAD");
  assert!(injected.parse("SELECT BAD FROM t").is_err());
}

#[test]
fn routine_host_and_cursor_streaming() {
  let mut host = MockRoutineHost::new();
  host.register(
    Some("public"),
    "echo_val",
    MockRoutineKind::EchoFirst,
  );
  host.register(
    Some("public"),
    "gen_pair",
    MockRoutineKind::RowSet {
      col_type_li: vec![SqlType::Int4, SqlType::Text],
      row_li: vec![
        vec![OwnedDatum::Int4(1), OwnedDatum::Text("alpha".into())],
        vec![OwnedDatum::Int4(2), OwnedDatum::Text("beta".into())],
      ],
    },
  );
  assert!(host.has_routine(Some("PUBLIC"), "ECHO_VAL"));

  let echo_call = RoutineCall::scalar(
    Some("public"),
    "echo_val",
    vec![OwnedDatum::Int8(42)],
    vec![SqlType::Int8],
    SqlType::Int8,
  );
  assert_eq!(
    block_on(host.invoke(&echo_call)).unwrap(),
    RoutineOut::Scalar(OwnedDatum::Int8(42))
  );

  let mut cur_call = RoutineCall::scalar(
    Some("public"),
    "gen_pair",
    Vec::new(),
    Vec::new(),
    SqlType::Record,
  );
  cur_call.is_set_returning = true;
  let mut cursor = block_on(host.open_cursor(&cur_call)).unwrap();
  assert_eq!(cursor.col_type_li(), &[SqlType::Int4, SqlType::Text]);
  assert_eq!(
    block_on(cursor.next_row()).unwrap(),
    Some(vec![OwnedDatum::Int4(1), OwnedDatum::Text("alpha".into())])
  );
  assert_eq!(
    block_on(cursor.next_row()).unwrap(),
    Some(vec![OwnedDatum::Int4(2), OwnedDatum::Text("beta".into())])
  );
  assert_eq!(block_on(cursor.next_row()).unwrap(), None);
  block_on(cursor.close()).unwrap();

  let affected = block_on(host.exec_sql("UPDATE t SET v = $1", &[OwnedDatum::Int4(9)])).unwrap();
  assert_eq!(affected, 1);
  assert_eq!(host.exec_log_li.len(), 1);
  assert_eq!(host.cursor_open_cnt, 1);

  let missing = RoutineCall::scalar(None, "no_such_fn", Vec::new(), Vec::new(), SqlType::Void);
  assert!(matches!(
    block_on(host.invoke(&missing)),
    Err(SqlErr::RoutineNotFound(_))
  ));
}

#[test]
fn trigger_rewrite_skip_after_and_depth_guard() {
  let table_id = TableId::new(4096);
  let mask = TriggerMask::of(TriggerTiming::Before, TriggerLevel::Row, TriggerEvent::Insert)
    .union(TriggerMask::of(
      TriggerTiming::After,
      TriggerLevel::Row,
      TriggerEvent::Insert,
    ));
  assert!(mask.has(TriggerTiming::Before, TriggerLevel::Row, TriggerEvent::Insert));
  assert!(!mask.has(TriggerTiming::After, TriggerLevel::Statement, TriggerEvent::Delete));

  let mut host = MockTriggerHost::new(2);
  let rewritten = vec![OwnedDatum::Int4(99)];
  host.register(
    "trg_rewrite",
    MockTriggerRule {
      action: TriggerAction::Rewrite(rewritten.clone()),
      ..MockTriggerRule::default()
    },
  );
  host.register(
    "trg_skip",
    MockTriggerRule {
      action: TriggerAction::Skip,
      when_result: false,
      ..MockTriggerRule::default()
    },
  );
  host.register("trg_after", MockTriggerRule::default());

  let loop_ctx = TriggerRowCtx::new(
    table_id,
    "trg_loop",
    TriggerTiming::Before,
    TriggerEvent::Update,
    TriggerReplRole::Origin,
  );
  host.register(
    "trg_loop",
    MockTriggerRule {
      recurse_ctx: Some(Box::new(loop_ctx.clone())),
      ..MockTriggerRule::default()
    },
  );

  let rewrite_ctx = TriggerRowCtx::new(
    table_id,
    "trg_rewrite",
    TriggerTiming::Before,
    TriggerEvent::Insert,
    TriggerReplRole::Origin,
  )
  .with_new(vec![OwnedDatum::Int4(1)]);
  assert_eq!(
    block_on(host.invoke_row(&rewrite_ctx)).unwrap(),
    TriggerAction::Rewrite(rewritten)
  );

  let skip_ctx = TriggerRowCtx::new(
    table_id,
    "trg_skip",
    TriggerTiming::Before,
    TriggerEvent::Insert,
    TriggerReplRole::Origin,
  )
  .with_new(vec![OwnedDatum::Int4(2)]);
  assert_eq!(
    block_on(host.invoke_row(&skip_ctx)).unwrap(),
    TriggerAction::Skip
  );
  assert!(!block_on(host.eval_when("trg_skip", None, None)).unwrap());

  let after_ctx = TriggerRowCtx::new(
    table_id,
    "trg_after",
    TriggerTiming::After,
    TriggerEvent::Insert,
    TriggerReplRole::Replica,
  )
  .with_new(vec![OwnedDatum::Int4(99)]);
  assert_eq!(
    block_on(host.invoke_row(&after_ctx)).unwrap(),
    TriggerAction::Continue
  );
  assert_eq!(host.after_record_li.len(), 1);
  assert_eq!(host.after_record_li[0].role, TriggerReplRole::Replica);

  assert_eq!(
    block_on(host.dispatch_row(&loop_ctx)),
    Err(SqlErr::TriggerDepth { depth: 2, limit: 2 })
  );

  block_on(host.invoke_stmt(
    table_id,
    "trg_stmt",
    TriggerTiming::After,
    TriggerEvent::Truncate,
    TriggerReplRole::Local,
  ))
  .unwrap();
  assert_eq!(host.stmt_record_li.len(), 1);
  block_on(host.checkpoint()).unwrap();
  assert_eq!(host.checkpoint_cnt, 1);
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

  // DDL replication round-trip carrying SchemaFence and TableMeta.
  let meta = sample_table_meta(table_id, SchemaVer::new(3));
  let fence = SchemaFence::from_meta(TenantId::ROOT, &meta);
  let ddl_li = [DdlStatement {
    fence,
    commit_ts: ts2,
    sql: "ALTER TABLE orders ADD COLUMN note text",
    table_meta: Some(&meta),
  }];
  let mut txn = MockReplTxn::default();
  block_on(source.apply_ddl(&mut txn, &ddl_li)).unwrap();
  assert_eq!(txn.ddl_li.len(), 1);
  source.commit_ddl_txn(txn);
  assert_eq!(source.ddl_log_li.len(), 1);
  assert_eq!(source.ddl_log_li[0].fence, fence);
  assert_eq!(source.ddl_log_li[0].table_meta.as_ref(), Some(&meta));
}

#[test]
fn sql_conformance_suite_passes() {
  conformance::check_sql_dialect::<MockDialect>().expect("MockDialect conformance");
  conformance::check_sql_dialect::<MockCfgDialect<{ FLAG_BACKTICK }>>()
    .expect("MockCfgDialect backtick conformance");
  conformance::check_sql_dialect::<MockCfgDialect<{ FLAG_FOLD_UPPER | FLAG_EMPTY_IS_NULL }>>()
    .expect("MockCfgDialect upper/empty-null conformance");

  let parser = MockParser::default();
  conformance::check_sql_parser(&parser).expect("parser conformance");

  let mut routine_host = MockRoutineHost::new();
  routine_host.register(Some("public"), "echo_val", MockRoutineKind::EchoFirst);
  routine_host.register(
    Some("public"),
    "gen_pair",
    MockRoutineKind::RowSet {
      col_type_li: vec![SqlType::Int4, SqlType::Text],
      row_li: vec![vec![OwnedDatum::Int4(1), OwnedDatum::Text("one".into())]],
    },
  );
  let scalar_call = RoutineCall::scalar(
    Some("public"),
    "echo_val",
    vec![OwnedDatum::Int4(7)],
    vec![SqlType::Int4],
    SqlType::Int4,
  );
  let mut set_call = RoutineCall::scalar(
    Some("public"),
    "gen_pair",
    Vec::new(),
    Vec::new(),
    SqlType::Record,
  );
  set_call.is_set_returning = true;
  block_on(conformance::check_routine_host(
    &mut routine_host,
    &scalar_call,
    &RoutineOut::Scalar(OwnedDatum::Int4(7)),
    Some(&set_call),
  ))
  .expect("routine host conformance");

  let table_id = TableId::new(9001);
  let mut trigger_host = MockTriggerHost::new(4);
  block_on(conformance::check_trigger_host(&mut trigger_host, table_id))
    .expect("trigger host conformance");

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
