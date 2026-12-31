//! Integration tests for immutable index layout overlay filtering (`r19k5`)
//! and strict primary-key layout enforcement at `TableStore::new` (`r19k6`).

use core::num::NonZeroU32;
use std::error;

use anydb_base::{
  ColId, DatabaseId, HandleKind, IndexId, OrgId, OwnedDatum, RoleId, SchemaId, TableId, TierPolicy,
};
use anydb_catalog::{
  ColumnMeta, ConstraintKind, ConstraintMeta, FIRST_USER_OID, HandleLayout, ReplicaIdentity,
  TableMeta,
};
use anydb_index::{Handle, IndexSpec, Row};
use anydb_mock_kv::spi::MockKvCluster;
use anydb_spi_type::SqlType;
use anydb_store::{SqlTxn, SqlTxnCfg, TableStore};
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
    phys_table_id: 4096,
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

#[test]
fn overlay_delta_respects_retargeted_immutable_index_layout() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let store = cluster.scoped_by_name("anydb")?;
    let mut txn = SqlTxn::begin(store, SqlTxnCfg::new().optimistic()).await?;
    let row = Row::new().with_field(ColId::new(1), OwnedDatum::Int8(10));
    let handle = Handle::Int(5);

    let old_spec = IndexSpec::new(OrgId::new(1), 4096, IndexId::new(7), vec![ColId::new(1)]);
    let new_spec = old_spec.with_phys_table_id(5120)?;
    let old_entry = old_spec.entry(&row, &handle)?.ok_or("missing old entry")?;
    let new_entry = new_spec.entry(&row, &handle)?.ok_or("missing new entry")?;

    txn.put(&old_entry.key, &old_entry.value)?;
    txn.put(&new_entry.key, &new_entry.value)?;

    let old_delta = txn.local_index_delta_li(&old_spec)?;
    let new_delta = txn.local_index_delta_li(&new_spec)?;
    assert_eq!(old_delta, vec![(old_entry.key, Some(handle.clone()))]);
    assert_eq!(new_delta, vec![(new_entry.key, Some(handle))]);
    Ok(())
  }))
}

#[test]
fn store_rejects_malformed_primary_keys_and_caches_valid_layout() -> TestResult {
  let mut empty = base_meta();
  empty.constraint_li.push(pk_constraint(Vec::new()));
  assert!(matches!(
    TableStore::new(empty, ColId::new(1)),
    Err(anydb_store::Error::Catalog(
      anydb_catalog::Error::InvalidTable { .. }
    ))
  ));

  let mut missing = base_meta();
  missing
    .constraint_li
    .push(pk_constraint(vec![ColId::new(3)]));
  assert!(matches!(
    TableStore::new(missing, ColId::new(1)),
    Err(anydb_store::Error::Catalog(
      anydb_catalog::Error::InvalidTable { .. }
    ))
  ));

  let mut dropped = base_meta();
  dropped.column_li[0].dropped = true;
  dropped
    .constraint_li
    .push(pk_constraint(vec![ColId::new(1)]));
  assert!(matches!(
    TableStore::new(dropped, ColId::new(2)),
    Err(anydb_store::Error::Catalog(
      anydb_catalog::Error::InvalidTable { .. }
    ))
  ));

  let mut int_pk = base_meta();
  int_pk
    .constraint_li
    .push(pk_constraint(vec![ColId::new(1)]));
  let int_store = TableStore::new(int_pk, ColId::new(1))?;
  assert_eq!(
    int_store.handle_layout(),
    &HandleLayout::IntPk(ColId::new(1))
  );
  assert_eq!(
    int_store.handle_layout().handle_kind(),
    HandleKind::IntHandle
  );
  let int_handle = Handle::Int(42);
  assert_eq!(
    int_store.decode_row_handle(&int_store.row_key(&int_handle))?,
    int_handle
  );

  let mut text_pk = base_meta();
  text_pk
    .constraint_li
    .push(pk_constraint(vec![ColId::new(2)]));
  let text_store = TableStore::new(text_pk, ColId::new(2))?;
  assert_eq!(
    text_store.handle_layout(),
    &HandleLayout::CommonPk(vec![ColId::new(2)])
  );
  assert_eq!(
    text_store.handle_layout().handle_kind(),
    HandleKind::CommonHandle
  );
  let common_handle = Handle::Common(vec![0_u8; 8]);
  assert_eq!(
    text_store.decode_row_handle(&text_store.row_key(&common_handle))?,
    common_handle
  );
  Ok(())
}
