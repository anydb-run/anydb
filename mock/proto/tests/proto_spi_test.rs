//! Integration tests covering `anydb_spi_proto` and `anydb_mock_proto` contracts.

use core::{
  future::Future,
  mem::size_of,
  pin::pin,
  task::{Context, Poll, Waker},
};

use anydb_mock_proto::{DestroyOp, MockDestroyHost, MockEventEmit, MockModule, conformance};
use anydb_spi_net::NetErr;
use anydb_spi_proto::{
  DestroyHost, EmptyModule, EventEmitSpi, ModuleChain, ProtoErr, ProtoEvent, ServerModuleSet,
};
use anydb_spi_rel::{CdcMode, StaticHandleLayout, TableKind, TableSchema, WritePolicy};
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
fn event_emit_records_and_injects_fault() {
  block_on(async {
    let mut emitter = MockEventEmit::new();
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

    let mut emitter = MockEventEmit::new();
    let res_id = ResourceId::new(77).expect("non-zero resource");
    let event = ProtoEvent::new(tenant, EngineId::PG, res_id, "ddl", b"create".as_slice());
    conformance::check_event_emit(&mut emitter, event)
      .await
      .expect("event emit conformance");
    assert_eq!(emitter.event_li().len(), 2);
  });
}
