//! Row storage keeps full PostgreSQL numeric precision instead of a fixed-width decimal.

use std::error;

use anydb_base::{
  ColId, DatabaseId, OrgId, OwnedDatum, RoleId, SchemaId, SqlDecimal, TableId, TierPolicy,
};
use anydb_catalog::{ColumnMeta, FIRST_USER_OID, ReplicaIdentity, TableMeta};
use anydb_spi_type::{KeyspaceId, SqlType};
use anydb_store::{decode_row, encode_row};
use anydb_tuple::RowKeyAad;

type TestResult = Result<(), Box<dyn error::Error>>;

fn table_meta() -> TableMeta {
  TableMeta {
    org_id: OrgId::new(1),
    db_id: DatabaseId::new(2),
    schema_id: SchemaId::new(3),
    table_id: TableId::new(4),
    name: "numeric".into(),
    pg_oid: FIRST_USER_OID,
    phys_table_id: 4096,
    temporary: false,
    unlogged: false,
    replica_identity: ReplicaIdentity::Default,
    replica_identity_index_id: None,
    relallfrozen: 0,
    table_version: 1,
    identity_col: None,
    column_li: vec![ColumnMeta::new(ColId::new(1), "n", SqlType::Numeric)],
    constraint_li: Vec::new(),
    foreign_key_li: Vec::new(),
    index_li: Vec::new(),
    tier_policy: TierPolicy::HOT_ONLY,
    rls: false,
    force_rls: false,
    owner: RoleId::new(1),
  }
}

#[test]
fn r9k17_numeric_row_round_trips_wide_integer_and_long_fraction() -> TestResult {
  let meta = table_meta();
  let wide_int: SqlDecimal = format!("1{}", "0".repeat(85)).parse()?;
  let long_frac: SqlDecimal = format!("0.{}", "12345678901234567890123456789012345").parse()?;
  let compact: SqlDecimal = "123.4500".parse()?;
  let aad = RowKeyAad::new(
    KeyspaceId::default(),
    b"t\x80\x00\x00\x00\x00\x00\x04\x00_r\x01",
  );
  for value in [wide_int, long_frac, compact] {
    let row = vec![(ColId::new(1), OwnedDatum::Numeric(value))];
    let raw = encode_row(&row, aad)?;
    let decoded = decode_row(&raw, &[ColId::new(1)], &meta, aad)?;
    assert_eq!(decoded, row);
  }
  Ok(())
}
