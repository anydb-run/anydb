//! Regression tests for validated primary-key handle layouts (`r19k6`).

use core::num::NonZeroU32;
use std::error;

use anydb_base::{
  ColId, DatabaseId, HandleKind, OrgId, RoleId, SchemaId, SqlType, TableId, TierPolicy,
  TimeoutBudget,
};
use anydb_catalog::{
  Catalog, ColumnMeta, ConstraintKind, ConstraintMeta, Error, FIRST_USER_OID, HandleLayout,
  ReplicaIdentity, TableExtList, TableMeta, try_handle_col,
};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use hio::MockRuntime;

type TestResult<T = ()> = Result<T, Box<dyn error::Error>>;

fn base_meta() -> TableMeta {
  TableMeta {
    org_id: OrgId::new(1),
    db_id: DatabaseId::new(2),
    schema_id: SchemaId::new(3),
    table_id: TableId::new(4),
    name: "t".into(),
    pg_oid: FIRST_USER_OID,
    phys_table_id: 1024,
    scope_id: None,
    temporary: false,
    unlogged: false,
    replica_identity: ReplicaIdentity::Default,
    replica_identity_index_id: None,
    relallfrozen: 0,
    table_version: 1,
    identity_col: None,
    column_li: vec![
      ColumnMeta::new(ColId::new(1), "id", SqlType::Int8),
      ColumnMeta::new(ColId::new(2), "name", SqlType::Text),
    ],
    constraint_li: Vec::new(),
    foreign_key_li: Vec::new(),
    index_li: Vec::new(),
    tier_policy: TierPolicy::HOT_ONLY,
    rls: false,
    force_rls: false,
    owner: RoleId::new(1),
  }
}

fn pk_constraint(col_li: Vec<ColId>) -> ConstraintMeta {
  ConstraintMeta {
    name: "t_pkey".into(),
    pg_oid: NonZeroU32::new(1).unwrap_or(NonZeroU32::MIN),
    kind: ConstraintKind::PrimaryKey,
    conenforced: true,
    convalidated: true,
    conperiod: false,
    col_li,
    expr_raw: None,
  }
}

fn invalid_cases() -> [TableMeta; 3] {
  let mut empty = base_meta();
  empty.constraint_li.push(pk_constraint(Vec::new()));

  let mut missing = base_meta();
  missing
    .constraint_li
    .push(pk_constraint(vec![ColId::new(3)]));

  let mut dropped = base_meta();
  dropped.column_li[0].dropped = true;
  dropped
    .constraint_li
    .push(pk_constraint(vec![ColId::new(1)]));

  [empty, missing, dropped]
}

#[test]
fn malformed_primary_key_fails_layout_kind_decode_and_publish() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let catalog = Catalog::new(MockTiKvClient::new(cluster, codec))?;
    let budget = TimeoutBudget::empty();

    for bad in invalid_cases() {
      assert!(matches!(bad.handle_layout(), Err(Error::InvalidTable { .. })));
      assert!(matches!(
        bad.try_handle_kind(),
        Err(Error::InvalidTable { .. })
      ));
      assert!(matches!(
        try_handle_col(&bad),
        Err(Error::InvalidTable { .. })
      ));

      let raw = bad.encode(1)?;
      assert!(matches!(
        TableMeta::decode(&raw),
        Err(Error::InvalidTable { .. })
      ));

      let res = catalog
        .put_table_with_ext(&bad, 1, &TableExtList::default(), budget)
        .await;
      assert!(matches!(res, Err(Error::InvalidTable { .. })));
    }
    Ok(())
  })
}

#[test]
fn valid_handle_layouts_survive_cold_decode() -> TestResult {
  let keyless = base_meta();

  let mut int_pk = base_meta();
  int_pk.constraint_li.push(pk_constraint(vec![ColId::new(1)]));

  let mut text_pk = base_meta();
  text_pk
    .constraint_li
    .push(pk_constraint(vec![ColId::new(2)]));

  let mut composite = base_meta();
  composite
    .constraint_li
    .push(pk_constraint(vec![ColId::new(1), ColId::new(2)]));

  let cases = [
    (keyless, HandleLayout::RowId, HandleKind::IntHandle),
    (
      int_pk,
      HandleLayout::IntPk(ColId::new(1)),
      HandleKind::IntHandle,
    ),
    (
      text_pk,
      HandleLayout::CommonPk(vec![ColId::new(2)]),
      HandleKind::CommonHandle,
    ),
    (
      composite,
      HandleLayout::CommonPk(vec![ColId::new(1), ColId::new(2)]),
      HandleKind::CommonHandle,
    ),
  ];

  for (meta, expected_layout, expected_kind) in cases {
    let raw = meta.encode(1)?;
    let decoded = TableMeta::decode(&raw)?;
    assert_eq!(decoded.handle_layout()?, expected_layout);
    assert_eq!(decoded.try_handle_kind()?, expected_kind);
  }
  Ok(())
}
