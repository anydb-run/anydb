//! Integration tests covering `anydb_spi_proto` and `anydb_mock_proto` contracts.

use core::{
  future::Future,
  mem::size_of,
  pin::pin,
  task::{Context, Poll, Waker},
};

use anydb_mock_proto::{
  DestroyOp, MockDestroyHost, MockEventEmit, MockEventTxnSink, MockModule, MockProtoEventEmitter,
  MockTriggerRule, conformance,
};
use anydb_spi_net::NetErr;
use anydb_spi_proto::{
  DestroyHost, EmptyModule, EventEmitSpi, EventStageReq, ModuleChain, ProtoErr, ProtoEvent,
  ProtoEventEmitter, ServerModuleSet,
};
use anydb_spi_rel::{CdcMode, StaticHandleLayout, TableKind, TableSchema, WritePolicy};
use anydb_spi_tenant::{
  DEFAULT_MAX_DEPTH, EventInput, HARD_MAX_DEPTH, MAX_INLINE_PAYLOAD_BYTE, TriggerCtx,
};
use anydb_spi_type::{
  ColId, ColSchema, DatabaseId, DeadlineMs, EngineId, ResourceId, SqlType, TableId, TenantId,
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

const PG_COL_LI: &[ColSchema] = &[ColSchema {
  col_id: ColId::new(1),
  name: "oid",
  ty: SqlType::Oid,
  not_null: true,
}];

const PG_SCHEMA_LI: &[TableSchema] = &[TableSchema {
  table_id: TableId::new(100),
  name: "pg_mock_catalog",
  kind: TableKind::Static,
  shard_by: &[],
  col_li: PG_COL_LI,
  handle: StaticHandleLayout::IntPk(ColId::new(1)),
  index_li: &[],
  cdc_mode: CdcMode::Row,
  write_policy: WritePolicy::ReadOnly,
  hidden_col_li: &[],
}];

const VALKEY_COL_LI: &[ColSchema] = &[ColSchema {
  col_id: ColId::new(1),
  name: "slot",
  ty: SqlType::Int4,
  not_null: true,
}];

const VALKEY_SCHEMA_LI: &[TableSchema] = &[
  TableSchema {
    table_id: TableId::new(200),
    name: "vk_slot_map",
    kind: TableKind::Static,
    shard_by: &[],
    col_li: VALKEY_COL_LI,
    handle: StaticHandleLayout::IntPk(ColId::new(1)),
    index_li: &[],
    cdc_mode: CdcMode::Row,
    write_policy: WritePolicy::ReadOnly,
    hidden_col_li: &[],
  },
  TableSchema {
    table_id: TableId::new(201),
    name: "vk_acl_rule",
    kind: TableKind::Static,
    shard_by: &[],
    col_li: VALKEY_COL_LI,
    handle: StaticHandleLayout::IntPk(ColId::new(1)),
    index_li: &[],
    cdc_mode: CdcMode::Row,
    write_policy: WritePolicy::ReadOnly,
    hidden_col_li: &[],
  },
];

#[test]
fn proto_err_size_within_24_bytes() {
  assert!(size_of::<ProtoErr>() <= 24);
  let net_err = ProtoErr::from(NetErr::Closed);
  assert!(matches!(net_err, ProtoErr::Net(_)));
}

#[test]
fn module_chain_aggregates_desc_and_static_schemas() {
  let pg_mod = MockModule::<0>::new("pg", 5432, PG_SCHEMA_LI);
  let vk_mod = MockModule::<3>::new("valkey", 6379, VALKEY_SCHEMA_LI);
  let chain: ModuleChain<ModuleChain<EmptyModule, MockModule<0>>, MockModule<3>> =
    EmptyModule.chain(pg_mod).chain(vk_mod);

  assert!(chain.contains_engine(EngineId::PG));
  assert!(chain.contains_engine(EngineId::VALKEY));
  assert!(!chain.contains_engine(EngineId::S3));

  let desc_li = chain.desc_li();
  assert_eq!(desc_li.len(), 2);
  assert_eq!(desc_li[0].name, "pg");
  assert_eq!(desc_li[0].default_port, 5432);
  assert_eq!(desc_li[1].name, "valkey");
  assert_eq!(desc_li[1].default_port, 6379);

  let schema_li = chain.static_schema_li();
  assert_eq!(schema_li.len(), 3);
  assert_eq!(schema_li[0].name, "pg_mock_catalog");
  assert_eq!(schema_li[1].name, "vk_slot_map");
  assert_eq!(schema_li[2].name, "vk_acl_rule");
}

#[test]
fn destroy_host_sequencing_with_retry_and_deadline() {
  block_on(async {
    let mut host = MockDestroyHost::new();
    let tenant = TenantId::new(11).expect("non-zero tenant");
    let db = DatabaseId::new(22);
    let deadline = DeadlineMs::new(5000);

    assert!(matches!(
      host.prepare_destroy(tenant, db, DeadlineMs::new(0)).await,
      Err(ProtoErr::DeadlineExceeded { .. })
    ));

    host.set_fail_prepare_cnt(1);
    assert!(matches!(
      host.prepare_destroy(tenant, db, deadline).await,
      Err(ProtoErr::DestroyFailed(_))
    ));
    let token = host
      .prepare_destroy(tenant, db, deadline)
      .await
      .expect("retry prepare");
    assert_eq!(token, 1);

    host.set_fail_finish_cnt(1);
    assert!(matches!(
      host.finish_destroy(tenant, db, token, deadline).await,
      Err(ProtoErr::DestroyFailed(_))
    ));
    host
      .finish_destroy(tenant, db, token, deadline)
      .await
      .expect("retry finish");

    let step_li = host.step_li();
    assert_eq!(step_li.len(), 5);
    assert_eq!(step_li[0].op, DestroyOp::Prepare);
    assert_eq!(step_li[2].op, DestroyOp::Prepare);
    assert_eq!(
      step_li[4].op,
      DestroyOp::Finish {
        reclaim_token: token
      }
    );
  });
}

#[test]
fn proto_event_emitter_records_and_injects_fault() {
  block_on(async {
    let mut emitter = MockProtoEventEmitter::new();
    let tenant = TenantId::new(5).expect("non-zero tenant");
    let res_id = ResourceId::new(99).expect("non-zero resource");
    let event = ProtoEvent::new(tenant, EngineId::S3, res_id, "put_object", b"payload".as_slice())
      .with_trace_id(1234);

    emitter.set_fail_next_cnt(1);
    assert!(matches!(
      emitter.emit(event.clone()).await,
      Err(ProtoErr::EmitFailed(_))
    ));
    assert!(emitter.event_li().is_empty());

    emitter.emit(event.clone()).await.expect("emit ok");
    assert_eq!(emitter.event_li(), &[event]);
  });
}

#[test]
fn transactional_event_emit_spi_rules_truncation_and_hop_limit() {
  let mut emitter = MockEventEmit::new();
  let mut sink = MockEventTxnSink::new();
  let tenant = TenantId::new(7).expect("non-zero tenant");
  let runner = TenantId::new(8).expect("non-zero runner");
  let other_tenant = TenantId::new(9).expect("non-zero tenant");

  // Absent rules fast-path returns false and stages zero rows.
  assert!(!emitter.has_rules(tenant, EngineId::MAIL, false));
  let inline_input = EventInput {
    engine_id: EngineId::MAIL,
    source_path: "mail/example.com/inbox".to_owned(),
    event_kind: "receive".to_owned(),
    payload: b"hello".to_vec(),
  };
  let req = EventStageReq {
    origin_tenant_id: tenant,
    occurred_ms: 100,
    input: &inline_input,
  };
  assert_eq!(
    emitter
      .stage_in_txn(&mut sink, &TriggerCtx::new(9001), &req)
      .expect("absent rules stage"),
    0
  );
  assert!(sink.put_li().is_empty());

  // Register rule with default depth ceiling and prefix filter.
  emitter.add_rule(
    tenant,
    EngineId::MAIL,
    false,
    MockTriggerRule::new(runner, 2).with_source_prefix("mail/example.com/"),
  );
  assert!(emitter.has_rules(tenant, EngineId::MAIL, false));
  assert!(!emitter.has_rules(tenant, EngineId::MAIL, true));
  assert!(!emitter.has_rules(other_tenant, EngineId::MAIL, false));

  // Inline payload fits within MAX_INLINE_PAYLOAD_BYTE without truncation.
  assert_eq!(
    emitter
      .stage_in_txn(&mut sink, &TriggerCtx::new(9001), &req)
      .expect("inline stage"),
    1
  );
  assert_eq!(sink.put_li().len(), 1);
  let env_li = emitter.envelope_li();
  assert_eq!(env_li.len(), 1);
  assert!(!env_li[0].truncated);
  assert!(env_li[0].locator.is_none());
  assert_eq!(env_li[0].inline_payload, b"hello");
  assert_eq!(env_li[0].runner_tenant_id, runner);
  assert_eq!(env_li[0].hop_depth, 1);

  // Oversized payload truncates to MAX_INLINE_PAYLOAD_BYTE and attaches locator.
  let large_input = EventInput {
    engine_id: EngineId::MAIL,
    source_path: "mail/example.com/inbox".to_owned(),
    event_kind: "receive".to_owned(),
    payload: vec![0x55u8; MAX_INLINE_PAYLOAD_BYTE + 128],
  };
  let large_req = EventStageReq {
    origin_tenant_id: tenant,
    occurred_ms: 101,
    input: &large_input,
  };
  assert_eq!(
    emitter
      .stage_in_txn(&mut sink, &TriggerCtx::new(9002), &large_req)
      .expect("truncated stage"),
    1
  );
  let env_li = emitter.envelope_li();
  assert_eq!(env_li.len(), 2);
  assert!(env_li[1].truncated);
  assert!(env_li[1].locator.is_some());
  assert_eq!(env_li[1].inline_payload.len(), MAX_INLINE_PAYLOAD_BYTE);

  // Exceeding rule max_depth rejects cleanly without staging partial rows.
  let put_cnt_before = sink.put_li().len();
  let at_limit_ctx = TriggerCtx {
    trace_id: 9003,
    hop_depth: 2,
  };
  let err = emitter
    .stage_in_txn(&mut sink, &at_limit_ctx, &req)
    .expect_err("hop limit must fail");
  assert!(matches!(
    err,
    ProtoErr::HopLimitExceeded {
      hop_depth: 2,
      max_depth: 2
    }
  ));
  assert_eq!(sink.put_li().len(), put_cnt_before);

  // Fault injection fires once then clears.
  emitter.set_fail_next_cnt(1);
  assert!(matches!(
    emitter.stage_in_txn(&mut sink, &TriggerCtx::new(9004), &req),
    Err(ProtoErr::EmitFailed(_))
  ));
  assert_eq!(
    emitter
      .stage_in_txn(&mut sink, &TriggerCtx::new(9004), &req)
      .expect("recovered after fault"),
    1
  );

  // Rule with max_depth=0 uses DEFAULT_MAX_DEPTH and clamps above HARD_MAX_DEPTH.
  let default_tenant = TenantId::new(10).expect("non-zero tenant");
  emitter.add_rule(
    default_tenant,
    EngineId::S3,
    false,
    MockTriggerRule::new(runner, 0),
  );
  let s3_input = EventInput {
    engine_id: EngineId::S3,
    source_path: "s3/bucket/key".to_owned(),
    event_kind: "put".to_owned(),
    payload: b"ok".to_vec(),
  };
  let s3_req = EventStageReq {
    origin_tenant_id: default_tenant,
    occurred_ms: 102,
    input: &s3_input,
  };
  let at_default = TriggerCtx {
    trace_id: 1,
    hop_depth: DEFAULT_MAX_DEPTH,
  };
  assert!(matches!(
    emitter.stage_in_txn(&mut sink, &at_default, &s3_req),
    Err(ProtoErr::HopLimitExceeded {
      hop_depth: DEFAULT_MAX_DEPTH,
      max_depth: DEFAULT_MAX_DEPTH
    })
  ));
  let above_hard = TriggerCtx {
    trace_id: 1,
    hop_depth: HARD_MAX_DEPTH,
  };
  assert!(matches!(
    emitter.stage_in_txn(&mut sink, &above_hard, &s3_req),
    Err(ProtoErr::HopLimitExceeded { .. })
  ));
}

#[test]
fn proto_conformance_suite_passes() {
  let pg_mod = MockModule::<0>::new("pg", 5432, PG_SCHEMA_LI);
  let vk_mod = MockModule::<3>::new("valkey", 6379, VALKEY_SCHEMA_LI);
  let chain = EmptyModule.chain(pg_mod).chain(vk_mod);
  conformance::check_server_module_set(&chain, EngineId::PG, EngineId::S3, 2, 3)
    .expect("server module set conformance");

  block_on(async {
    let mut host = MockDestroyHost::new();
    let tenant = TenantId::new(13).expect("non-zero tenant");
    let db = DatabaseId::new(24);
    let token = conformance::check_destroy_host(&mut host, tenant, db, DeadlineMs::new(5000))
      .await
      .expect("destroy host conformance");
    assert!(token >= 1);

    let mut proto_emitter = MockProtoEventEmitter::new();
    let res_id = ResourceId::new(77).expect("non-zero resource");
    let event = ProtoEvent::new(tenant, EngineId::PG, res_id, "ddl", b"create".as_slice());
    conformance::check_proto_event_emitter(&mut proto_emitter, event)
      .await
      .expect("proto event emitter conformance");
    assert_eq!(proto_emitter.event_li().len(), 2);

    let mut txn_emitter = MockEventEmit::new();
    let absent_tenant = TenantId::new(14).expect("non-zero tenant");
    txn_emitter.add_rule(
      tenant,
      EngineId::S3,
      false,
      MockTriggerRule::new(tenant, 0),
    );
    let mut sink = MockEventTxnSink::new();
    let sample_input = EventInput {
      engine_id: EngineId::S3,
      source_path: "s3/bucket/obj".to_owned(),
      event_kind: "put_object".to_owned(),
      payload: Vec::new(),
    };
    conformance::check_event_emit_spi(&txn_emitter, &mut sink, tenant, absent_tenant, &sample_input)
      .expect("transactional event emit spi conformance");
    assert_eq!(sink.put_li().len(), 2);
  });
}

#[test]
fn check_server_module_set_rejects_engine_port_and_table_conflicts() {
  let pg_mod = MockModule::<0>::new("pg", 5432, PG_SCHEMA_LI);
  let dup_engine = MockModule::<0>::new("pg_dup", 5433, &[]);
  let dup_chain = EmptyModule.chain(pg_mod).chain(dup_engine);
  assert!(
    conformance::check_server_module_set(&dup_chain, EngineId::PG, EngineId::S3, 2, 1)
      .is_err()
  );

  let dup_port_mod = MockModule::<3>::new("valkey_dup_port", 5432, &[]);
  let port_chain = EmptyModule.chain(pg_mod).chain(dup_port_mod);
  assert!(
    conformance::check_server_module_set(&port_chain, EngineId::PG, EngineId::S3, 2, 1)
      .is_err()
  );

  let dup_table_mod = MockModule::<3>::new("valkey_dup_table", 6379, PG_SCHEMA_LI);
  let table_chain = EmptyModule.chain(pg_mod).chain(dup_table_mod);
  assert!(
    conformance::check_server_module_set(&table_chain, EngineId::PG, EngineId::S3, 2, 2)
      .is_err()
  );
}
