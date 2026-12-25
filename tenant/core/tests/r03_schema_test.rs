//! Integration tests for the R03 static control-plane `TableSchema` registry.

use core::{
  future::Future,
  hint::spin_loop,
  task::{Context, Poll, Waker},
};
use std::borrow::Cow;

use anydb_mock_kv::MemKvStore;
use anydb_rel_sys::{
  CONTROL_PLANE_SCHEMA_LI, CREDENTIAL_COL_VERIFIER, CREDENTIAL_SCHEMA, CRON_JOB_SCHEMA,
  CRON_RUN_SCHEMA, GLOBAL_ALLOC_SCHEMA, GLOBAL_NAME_SCHEMA, GLOBAL_ROUTE_SCHEMA, GRANT_SCHEMA,
  OUTBOX_SCHEMA, PRINCIPAL_MEMBER_SCHEMA, PRINCIPAL_PG_SCHEMA, PRINCIPAL_SCHEMA, RESOURCE_SCHEMA,
  TENANT_CHILD_SCHEMA, TENANT_RETIRE_TASK_SCHEMA, TENANT_SCHEMA, TRIGGER_ERROR_SCHEMA,
  TRIGGER_RULE_SCHEMA, USAGE_DELTA_SCHEMA, USAGE_META_DELTA_SCHEMA, USAGE_PUB_SCHEMA,
  USAGE_ROLLUP_SCHEMA, control_plane_schema,
};
use anydb_spi_kv::CdcCursor;
use anydb_spi_rel::{
  CdcBuf, CdcMode, ColumnMeta, DatabaseMeta, IndexMeta, PutMode, RelCatalog, RelCdc, RelErr,
  RelScan, RelTable, RelTxn, RowBatch, RowBytes, RowOp, RowRange, ShardKey, StaticHandleLayout,
  TableKind, TableMeta, TableSchema, WritePolicy,
};
use anydb_spi_tenant::sys_table_id;
use anydb_spi_type::{
  ColId, DatabaseId, Datum, IndexId, OrgId, OwnedDatum, SchemaId, SchemaVer, TableId, TenantId,
};
use anydb_store::{KvRelEngine, decode_spi_row, encode_spi_row};
use ihash::{HashSet, HashSetExt};

const SYS_ORG: OrgId = OrgId::new(0);
const SYS_DB: DatabaseId = DatabaseId::new(1);
const SYS_SCHEMA: SchemaId = SchemaId::new(1);

fn block_on<F: Future>(fut: F) -> F::Output {
  let mut fut = core::pin::pin!(fut);
  let mut cx = Context::from_waker(Waker::noop());
  loop {
    if let Poll::Ready(out) = fut.as_mut().poll(&mut cx) {
      return out;
    }
    spin_loop();
  }
}

fn schema_to_table_meta(schema: &TableSchema) -> TableMeta {
  let column_li = schema
    .col_li
    .iter()
    .map(|col| {
      let mut meta = ColumnMeta::new(col.col_id, Cow::Borrowed(col.name), col.ty);
      meta.not_null = col.not_null;
      meta
    })
    .collect();
  let index_li = schema
    .index_li
    .iter()
    .map(|idx| {
      IndexMeta::new(idx.index_id, idx.name, idx.key_col_li.to_vec()).with_unique(idx.unique)
    })
    .collect();
  TableMeta {
    org_id: SYS_ORG,
    db_id: SYS_DB,
    schema_id: SYS_SCHEMA,
    table_id: schema.table_id,
    name: schema.name.to_owned(),
    kind: schema.kind,
    version: SchemaVer::new(1),
    handle: schema.handle.to_handle_layout(),
    shard_by: schema.shard_by.to_vec(),
    colocation_group: None,
    column_li,
    index_li,
    partition: None,
    rls: false,
    force_rls: false,
  }
}

fn mount_engine() -> KvRelEngine<MemKvStore> {
  let engine = KvRelEngine::new(MemKvStore::new());
  engine.register_database(DatabaseMeta {
    org_id: SYS_ORG,
    db_id: SYS_DB,
    name: "anydb".into(),
    encoding: 6,
    collate: "C".into(),
    ctype: "C".into(),
    is_template: false,
    allow_conn: true,
  });
  for schema in CONTROL_PLANE_SCHEMA_LI {
    engine.register_static_table(schema);
    engine.register_table(schema_to_table_meta(schema));
  }
  engine
}

#[test]
fn registry_invariants_and_r03_policies() {
  assert_eq!(CONTROL_PLANE_SCHEMA_LI.len(), 21);

  let mut id_set = HashSet::new();
  let mut name_set = HashSet::new();
  for schema in CONTROL_PLANE_SCHEMA_LI {
    assert!(
      schema.table_id.get() >= 1 && schema.table_id.is_static(),
      "table {} id {} outside static range",
      schema.name,
      schema.table_id
    );
    assert_eq!(schema.kind, TableKind::Static);
    assert!(
      id_set.insert(schema.table_id),
      "duplicate table_id {}",
      schema.table_id
    );
    assert!(
      name_set.insert(schema.name),
      "duplicate name {}",
      schema.name
    );
    assert!(
      !schema.col_li.is_empty(),
      "table {} has no columns",
      schema.name
    );

    let mut col_set = HashSet::new();
    let mut col_name_set = HashSet::new();
    for col in schema.col_li {
      assert!(
        col_set.insert(col.col_id),
        "duplicate col_id {} in {}",
        col.col_id,
        schema.name
      );
      assert!(
        col_name_set.insert(col.name),
        "duplicate col name {} in {}",
        col.name,
        schema.name
      );
    }

    for &shard_col in schema.shard_by {
      assert!(
        col_set.contains(&shard_col),
        "shard_by col {} missing in {}",
        shard_col,
        schema.name
      );
    }
    match schema.handle {
      StaticHandleLayout::RowId => panic!("control-plane table {} must declare PK", schema.name),
      StaticHandleLayout::IntPk(pk) => assert!(col_set.contains(&pk)),
      StaticHandleLayout::CommonPk(pk_li) => {
        assert!(!pk_li.is_empty());
        for &pk in pk_li {
          assert!(col_set.contains(&pk));
        }
      }
    }
    let mut idx_set = HashSet::new();
    for idx in schema.index_li {
      assert!(idx_set.insert(idx.index_id));
      assert!(!idx.key_col_li.is_empty());
      for &kcol in idx.key_col_li {
        assert!(col_set.contains(&kcol));
      }
    }
    for &hidden in schema.hidden_col_li {
      assert!(col_set.contains(&hidden));
    }

    assert_eq!(control_plane_schema(schema.table_id), Some(schema));
  }

  let expected_meta: &[(TableId, CdcMode, WritePolicy)] = &[
    (
      TENANT_SCHEMA.table_id,
      CdcMode::Gate,
      WritePolicy::ControlPlaneOnly,
    ),
    (
      TENANT_CHILD_SCHEMA.table_id,
      CdcMode::Row,
      WritePolicy::ReadOnly,
    ),
    (
      TENANT_RETIRE_TASK_SCHEMA.table_id,
      CdcMode::None,
      WritePolicy::ReadOnly,
    ),
    (
      PRINCIPAL_SCHEMA.table_id,
      CdcMode::Row,
      WritePolicy::ControlledDirect,
    ),
    (
      PRINCIPAL_PG_SCHEMA.table_id,
      CdcMode::Row,
      WritePolicy::ReadOnly,
    ),
    (
      PRINCIPAL_MEMBER_SCHEMA.table_id,
      CdcMode::Row,
      WritePolicy::ControlledDirect,
    ),
    (
      CREDENTIAL_SCHEMA.table_id,
      CdcMode::Row,
      WritePolicy::ControlPlaneOnly,
    ),
    (
      GRANT_SCHEMA.table_id,
      CdcMode::Row,
      WritePolicy::ControlledDirect,
    ),
    (
      RESOURCE_SCHEMA.table_id,
      CdcMode::Row,
      WritePolicy::ControlledDirect,
    ),
    (
      GLOBAL_NAME_SCHEMA.table_id,
      CdcMode::Row,
      WritePolicy::ReadOnly,
    ),
    (
      GLOBAL_ROUTE_SCHEMA.table_id,
      CdcMode::Row,
      WritePolicy::ReadOnly,
    ),
    (
      GLOBAL_ALLOC_SCHEMA.table_id,
      CdcMode::None,
      WritePolicy::ReadOnly,
    ),
    (
      USAGE_DELTA_SCHEMA.table_id,
      CdcMode::None,
      WritePolicy::ReadOnly,
    ),
    (
      USAGE_META_DELTA_SCHEMA.table_id,
      CdcMode::None,
      WritePolicy::ReadOnly,
    ),
    (
      USAGE_ROLLUP_SCHEMA.table_id,
      CdcMode::Row,
      WritePolicy::ReadOnly,
    ),
    (
      USAGE_PUB_SCHEMA.table_id,
      CdcMode::Row,
      WritePolicy::ReadOnly,
    ),
    (
      TRIGGER_RULE_SCHEMA.table_id,
      CdcMode::Row,
      WritePolicy::ControlledDirect,
    ),
    (
      TRIGGER_ERROR_SCHEMA.table_id,
      CdcMode::Row,
      WritePolicy::ReadOnly,
    ),
    (OUTBOX_SCHEMA.table_id, CdcMode::None, WritePolicy::ReadOnly),
    (
      CRON_JOB_SCHEMA.table_id,
      CdcMode::Row,
      WritePolicy::ControlledDirect,
    ),
    (
      CRON_RUN_SCHEMA.table_id,
      CdcMode::Row,
      WritePolicy::ReadOnly,
    ),
  ];
  assert_eq!(expected_meta.len(), 21);
  for &(id, cdc, policy) in expected_meta {
    let schema = control_plane_schema(id).expect("schema registered");
    assert_eq!(
      schema.cdc_mode, cdc,
      "cdc_mode mismatch for {}",
      schema.name
    );
    assert_eq!(
      schema.write_policy, policy,
      "write_policy mismatch for {}",
      schema.name
    );
  }

  assert_eq!(TENANT_SCHEMA.cdc_mode, CdcMode::Gate);
  assert!(CREDENTIAL_SCHEMA.is_hidden(CREDENTIAL_COL_VERIFIER));
  assert!(!CREDENTIAL_SCHEMA.is_hidden(ColId::new(1)));
  assert_eq!(USAGE_DELTA_SCHEMA.cdc_mode, CdcMode::None);
  assert_eq!(OUTBOX_SCHEMA.cdc_mode, CdcMode::None);
  assert!(GLOBAL_NAME_SCHEMA.shard_by.is_empty());
  assert!(GLOBAL_ROUTE_SCHEMA.shard_by.is_empty());
  assert!(GLOBAL_ALLOC_SCHEMA.shard_by.is_empty());
  assert_eq!(control_plane_schema(TableId::new(4096)), None);
}

#[test]
fn mount_rel_engine_crud_shard_isolation_and_cdc_projection() {
  block_on(async {
    let engine = mount_engine();

    for schema in CONTROL_PLANE_SCHEMA_LI {
      assert_eq!(engine.static_schema(schema.table_id), Some(schema));
    }

    let principal_tbl = engine
      .table_handle(sys_table_id::PRINCIPAL)
      .expect("principal handle");
    let shard_a = ShardKey::from_u64(10);
    let shard_b = ShardKey::from_u64(20);
    let h_tenant_a = anydb_spi_rel::Handle::from_i64(10);
    let h_p1 = anydb_spi_rel::Handle::from_i64(1001);
    let h_p2 = anydb_spi_rel::Handle::from_i64(1002);
    let h_p3 = anydb_spi_rel::Handle::from_i64(2001);

    let tenant_row = encode_spi_row(&[
      (ColId::new(1), OwnedDatum::Uint8(10)),
      (ColId::new(2), OwnedDatum::Uint8(1)),
      (ColId::new(3), OwnedDatum::Uint1(1)),
      (ColId::new(5), OwnedDatum::Text("acme".into())),
      (ColId::new(7), OwnedDatum::Bool(false)),
      (ColId::new(8), OwnedDatum::Bool(true)),
      (ColId::new(9), OwnedDatum::Bool(false)),
      (ColId::new(10), OwnedDatum::Uint8(0x3f)),
      (ColId::new(14), OwnedDatum::Uint8(1)),
    ])
    .expect("encode tenant");
    let principal_a1 = encode_spi_row(&[
      (ColId::new(1), OwnedDatum::Uint8(1001)),
      (ColId::new(2), OwnedDatum::Uint8(10)),
      (ColId::new(3), OwnedDatum::Text("admin".into())),
      (ColId::new(4), OwnedDatum::Uint1(0)),
      (ColId::new(5), OwnedDatum::Bool(false)),
      (ColId::new(6), OwnedDatum::Bool(false)),
    ])
    .expect("encode principal_a1");
    let principal_a_dup = encode_spi_row(&[
      (ColId::new(1), OwnedDatum::Uint8(1002)),
      (ColId::new(2), OwnedDatum::Uint8(10)),
      (ColId::new(3), OwnedDatum::Text("admin".into())),
      (ColId::new(4), OwnedDatum::Uint1(0)),
      (ColId::new(5), OwnedDatum::Bool(false)),
      (ColId::new(6), OwnedDatum::Bool(false)),
    ])
    .expect("encode principal_a_dup");
    let principal_b1 = encode_spi_row(&[
      (ColId::new(1), OwnedDatum::Uint8(2001)),
      (ColId::new(2), OwnedDatum::Uint8(20)),
      (ColId::new(3), OwnedDatum::Text("admin".into())),
      (ColId::new(4), OwnedDatum::Uint1(0)),
      (ColId::new(5), OwnedDatum::Bool(false)),
      (ColId::new(6), OwnedDatum::Bool(false)),
    ])
    .expect("encode principal_b1");
    let usage_row = encode_spi_row(&[
      (ColId::new(1), OwnedDatum::Uint8(10)),
      (ColId::new(2), OwnedDatum::Uint1(1)),
      (ColId::new(3), OwnedDatum::Uint8(50)),
      (ColId::new(4), OwnedDatum::Uint2(4)),
      (ColId::new(5), OwnedDatum::Uint8(1_700_000_000)),
      (ColId::new(6), OwnedDatum::Int8(3)),
      (ColId::new(7), OwnedDatum::Int8(4096)),
    ])
    .expect("encode usage");
    let outbox_row = encode_spi_row(&[
      (ColId::new(1), OwnedDatum::Uint8(1_700_000_100)),
      (ColId::new(2), OwnedDatum::Uint8(9001)),
      (ColId::new(3), OwnedDatum::Uint8(10)),
      (ColId::new(4), OwnedDatum::Uint8(77)),
      (ColId::new(5), OwnedDatum::Uint1(0)),
      (ColId::new(6), OwnedDatum::Uint4(1)),
      (ColId::new(8), OwnedDatum::Bool(false)),
    ])
    .expect("encode outbox");

    let mut txn = engine
      .begin(TenantId::ROOT, SYS_DB, SYS_SCHEMA, sys_table_id::TENANT)
      .await
      .expect("begin txn");
    txn
      .put(
        sys_table_id::TENANT,
        &shard_a,
        RowBytes::new(h_tenant_a.as_slice(), &tenant_row),
        PutMode::Insert,
      )
      .await
      .expect("insert tenant");
    txn
      .put(
        sys_table_id::PRINCIPAL,
        &shard_a,
        RowBytes::new(h_p1.as_slice(), &principal_a1),
        PutMode::Insert,
      )
      .await
      .expect("insert principal a1");

    // Unique index (tenant_id, name) rejects duplicate name inside the same tenant shard.
    let dup_err = txn
      .put(
        sys_table_id::PRINCIPAL,
        &shard_a,
        RowBytes::new(h_p2.as_slice(), &principal_a_dup),
        PutMode::Insert,
      )
      .await;
    assert_eq!(
      dup_err,
      Err(RelErr::UniqueViolation {
        index: IndexId::new(1)
      })
    );

    // Same name is isolated and allowed in another tenant shard.
    txn
      .put(
        sys_table_id::PRINCIPAL,
        &shard_b,
        RowBytes::new(h_p3.as_slice(), &principal_b1),
        PutMode::Insert,
      )
      .await
      .expect("insert principal b1");

    txn
      .put(
        sys_table_id::USAGE_DELTA,
        &shard_a,
        RowBytes::new(b"u-10-1-50", &usage_row),
        PutMode::Insert,
      )
      .await
      .expect("insert usage_delta");
    txn
      .put(
        sys_table_id::OUTBOX,
        &shard_a,
        RowBytes::new(b"o-1700000100-9001", &outbox_row),
        PutMode::Insert,
      )
      .await
      .expect("insert outbox");
    txn.commit().await.expect("commit");

    // Point lookup & colocated shard key prefix check.
    let reader = engine
      .begin(TenantId::ROOT, SYS_DB, SYS_SCHEMA, sys_table_id::PRINCIPAL)
      .await
      .expect("begin read");
    let got_a1 = reader
      .get(sys_table_id::PRINCIPAL, &shard_a, &h_p1, &[])
      .await
      .expect("get a1")
      .expect("a1 exists");
    let decoded = decode_spi_row(got_a1.val()).expect("decode principal");
    assert!(decoded.contains(&(ColId::new(3), OwnedDatum::Text("admin".into()))));
    assert!(
      reader
        .get(sys_table_id::PRINCIPAL, &shard_b, &h_p1, &[])
        .await
        .expect("get cross shard")
        .is_none()
    );

    // Verify RelTable keys are colocated under tenant shard prefix.
    let pk_a = principal_tbl.row_key(&shard_a, &h_p1).expect("pk_a");
    let pk_b = principal_tbl.row_key(&shard_b, &h_p3).expect("pk_b");
    assert_eq!(pk_a.as_slice().first(), Some(&b's'));
    assert_eq!(pk_b.as_slice().first(), Some(&b's'));
    assert_ne!(&pk_a.as_slice()[..10], &pk_b.as_slice()[..10]);
    let idx_key = principal_tbl
      .index_key(
        &shard_a,
        IndexId::new(1),
        &[Datum::Uint8(10), Datum::Text("admin")],
      )
      .expect("idx_key");
    assert_eq!(&idx_key.as_slice()[..10], &pk_a.as_slice()[..10]);

    // Verify scan isolation per tenant shard.
    let mut scan = reader
      .scan(
        sys_table_id::PRINCIPAL,
        &RowRange::forward(shard_a.clone(), Vec::new(), Vec::new(), 16),
      )
      .await
      .expect("scan shard a");
    let mut batch = RowBatch::with_capacity(256, 8);
    let cnt = scan.next_batch(&mut batch, 8).await.expect("next_batch");
    assert_eq!(cnt, 1);
    assert_eq!(batch.iter().next().map(|r| r.handle), Some(h_p1.as_slice()));
    reader.rollback().await.expect("rollback read");

    // Verify CDC events carry the exact static schemas and CDC projection modes.
    let mut cdc_buf = CdcBuf::with_capacity(1024, 16, 16);
    let ev_cnt = engine
      .poll_into(CdcCursor::ZERO, 32, &mut cdc_buf)
      .await
      .expect("poll cdc");
    assert!(ev_cnt >= 5);
    let mut gate_cnt = 0usize;
    let mut row_cnt = 0usize;
    let mut none_cnt = 0usize;
    for ev in cdc_buf.row_iter() {
      assert!(matches!(ev.op, RowOp::Put(_)));
      let schema = engine
        .static_schema(ev.table)
        .expect("static schema mounted");
      match schema.cdc_mode {
        CdcMode::Gate => gate_cnt += 1,
        CdcMode::Row => row_cnt += 1,
        CdcMode::None => none_cnt += 1,
      }
    }
    assert_eq!(gate_cnt, 1);
    assert_eq!(row_cnt, 2);
    assert_eq!(none_cnt, 0);
  });
}
