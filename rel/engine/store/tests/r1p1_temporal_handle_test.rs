//! Regression tests for temporal row payloads and handle-kind routing.

use core::num::NonZeroU32;
use std::error;

use anydb_base::{
  ColId, DatabaseId, HandleKind, OrgId, OwnedDatum, RoleId, SchemaId, TableId, TierPolicy,
};
use anydb_catalog::{
  ColumnMeta, ConstraintKind, ConstraintMeta, FIRST_USER_OID, ReplicaIdentity, TableMeta,
};
use anydb_index::Handle;
use anydb_spi_type::{KeyspaceId, SqlType};
use anydb_store::{TableStore, decode_row, encode_row};
use anydb_tuple::RowKeyAad;
use jiff::Timestamp;

type TestResult = Result<(), Box<dyn error::Error>>;

fn base_meta(column_li: Vec<ColumnMeta>) -> TableMeta {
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
    column_li,
    constraint_li: Vec::new(),
    foreign_key_li: Vec::new(),
    index_li: Vec::new(),
    tier_policy: TierPolicy::HOT_ONLY,
    rls: false,
    force_rls: false,
    owner: RoleId::new(1),
  }
}

fn primary_key(col_id: ColId) -> ConstraintMeta {
  ConstraintMeta {
    name: "t_pkey".into(),
    pg_oid: NonZeroU32::new(1).expect("non-zero oid"),
    kind: ConstraintKind::PrimaryKey,
    conenforced: true,
    conperiod: false,
    convalidated: true,
    col_li: vec![col_id],
    expr_raw: None,
  }
}

#[test]
fn date_timestamp_and_time_roundtrip_bc_and_infinity() -> TestResult {
  let meta = base_meta(vec![
    ColumnMeta::new(ColId::new(1), "d", SqlType::Date),
    ColumnMeta::new(ColId::new(2), "ts", SqlType::Timestamp),
    ColumnMeta::new(ColId::new(3), "t", SqlType::Time),
  ]);
  let bc_date = -800_000;
  let bc_stamp = Timestamp::from_microsecond(-50_000_000_000_000_000)?;
  let aad = RowKeyAad::new(
    KeyspaceId::default(),
    b"t\x80\x00\x00\x00\x00\x00\x04\x00_r\x01",
  );
  for (date, stamp, time) in [
    (i32::MAX, bc_stamp, -1_i64),
    (i32::MIN, bc_stamp, 1_i64),
    (bc_date, bc_stamp, 0_i64),
  ] {
    let raw = encode_row(
      &[
        (ColId::new(1), OwnedDatum::Date(date)),
        (ColId::new(2), OwnedDatum::Timestamp(stamp)),
        (ColId::new(3), OwnedDatum::Time(time)),
      ],
      aad,
    )?;
    let value_li = decode_row(
      &raw,
      &[ColId::new(1), ColId::new(2), ColId::new(3)],
      &meta,
      aad,
    )?;
    assert_eq!(value_li[0].1, OwnedDatum::Date(date));
    assert_eq!(value_li[1].1, OwnedDatum::Timestamp(stamp));
    assert_eq!(value_li[2].1, OwnedDatum::Time(time));
  }
  Ok(())
}

#[test]
fn integer_primary_key_keeps_the_native_handle() -> TestResult {
  let mut meta = base_meta(vec![ColumnMeta::new(ColId::new(1), "id", SqlType::Int8)]);
  meta.constraint_li = vec![primary_key(ColId::new(1))];
  let store = TableStore::new(meta, ColId::new(1))?;
  assert_eq!(store.meta().try_handle_kind()?, HandleKind::IntHandle);
  let handle = Handle::Int(-7);
  assert_eq!(store.decode_row_handle(&store.row_key(&handle))?, handle);
  Ok(())
}

#[test]
fn eight_byte_common_primary_key_is_not_decoded_as_integer() -> TestResult {
  // Four empty text components encode to exactly eight memcomparable bytes.
  // The kind stored with the descriptor must win over the suffix width.
  let mut meta = base_meta(
    (1..=4)
      .map(|id| ColumnMeta::new(ColId::new(id), "k", SqlType::Text))
      .collect(),
  );
  let mut pk = primary_key(ColId::new(1));
  pk.col_li = (2..=4).map(ColId::new).collect();
  meta.constraint_li = vec![pk];
  let store = TableStore::new(meta, ColId::new(1))?;
  assert_eq!(store.meta().try_handle_kind()?, HandleKind::CommonHandle);

  let handle = Handle::Common(vec![0_u8; 8]);
  assert_eq!(store.decode_row_handle(&store.row_key(&handle))?, handle);
  Ok(())
}

#[test]
fn composite_primary_key_is_a_common_handle() -> TestResult {
  let mut meta = base_meta(vec![
    ColumnMeta::new(ColId::new(1), "a", SqlType::Int8),
    ColumnMeta::new(ColId::new(2), "b", SqlType::Int8),
  ]);
  let mut pk = primary_key(ColId::new(1));
  pk.col_li.push(ColId::new(2));
  meta.constraint_li = vec![pk];
  assert_eq!(meta.try_handle_kind()?, HandleKind::CommonHandle);
  Ok(())
}
