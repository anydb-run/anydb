//! Unmapped `SqlType` row decoding error checks for `r18s3`.

use std::error;

use anydb_base::{
  ColId, DatabaseId, KeyspaceId, OrgId, OwnedDatum, RoleId, SchemaId, SqlType, TableId, TierPolicy,
};
use anydb_catalog::{ColumnMeta, ReplicaIdentity, TableMeta};
use anydb_store::{Error, RowKeyAad, decode_row, encode_row};

type TestResult = Result<(), Box<dyn error::Error>>;

fn single_col_table(sql_type: SqlType) -> TableMeta {
  TableMeta {
    org_id: OrgId::new(1),
    db_id: DatabaseId::new(1),
    schema_id: SchemaId::new(1),
    table_id: TableId::new(1),
    name: "t".into(),
    pg_oid: 20_000,
    phys_table_id: 1024,
    scope_id: None,
    temporary: false,
    unlogged: false,
    replica_identity: ReplicaIdentity::Default,
    replica_identity_index_id: None,
    relallfrozen: 0,
    table_version: 1,
    identity_col: None,
    column_li: vec![ColumnMeta::new(ColId::new(1), "c", sql_type)],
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
fn decode_row_rejects_unmapped_sql_types_explicitly() -> TestResult {
  let aad = RowKeyAad::new(KeyspaceId::default(), b"t\x80\x00\x00\x00\x00\x00\x04\x00_r\x01");
  let raw = encode_row(
    &[(ColId::new(1), OwnedDatum::Bytea(b"payload".to_vec().into()))],
    aad,
  )?;
  for sql_type in [
    SqlType::Point,
    SqlType::MacAddr,
    SqlType::Xml,
    SqlType::PgSnapshot,
  ] {
    let meta = single_col_table(sql_type);
    let err = decode_row(&raw, &[ColId::new(1)], &meta, aad)
      .expect_err("unmapped SqlType must return Unsupported");
    assert!(
      matches!(err, Error::Unsupported(_)),
      "{sql_type:?}: {err:?}"
    );
  }
  Ok(())
}
