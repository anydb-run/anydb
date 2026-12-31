//! Row v2 symmetry for newly supported persistent types and bpchar defaults.

use std::error;

use anydb_base::{ColId, DatabaseId, OrgId, OwnedDatum, RoleId, SchemaId, TableId, TierPolicy};
use anydb_catalog::{ColumnMeta, FIRST_USER_OID, ReplicaIdentity, TableMeta};
use anydb_spi_type::{KeyspaceId, SqlType};
use anydb_store::{decode_row, encode_row};
use anydb_tuple::RowKeyAad;

type TestResult = Result<(), Box<dyn error::Error>>;

fn table_meta(column_li: Vec<ColumnMeta>) -> TableMeta {
  TableMeta {
    org_id: OrgId::new(1),
    db_id: DatabaseId::new(1),
    schema_id: SchemaId::new(1),
    table_id: TableId::new(1),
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

#[test]
fn new_persistent_types_roundtrip_row_v2() -> TestResult {
  let meta = table_meta(vec![
    ColumnMeta::new(ColId::new(1), "lsn", SqlType::PgLsn),
    ColumnMeta::new(ColId::new(2), "rel", SqlType::Regclass),
    ColumnMeta::new(ColId::new(3), "xid8", SqlType::Xid8),
    ColumnMeta::new(ColId::new(4), "mac", SqlType::MacAddr),
  ]);
  let row = vec![
    (ColId::new(1), OwnedDatum::Uint8(9)),
    (ColId::new(2), OwnedDatum::Oid(1234)),
    (ColId::new(3), OwnedDatum::Uint8(77)),
    (
      ColId::new(4),
      OwnedDatum::MacAddr([0x08, 0x00, 0x2b, 0x01, 0x02, 0x03]),
    ),
  ];
  let aad = RowKeyAad::new(
    KeyspaceId::default(),
    b"t\x80\x00\x00\x00\x00\x00\x04\x00_r\x01",
  );
  let raw = encode_row(&row, aad)?;
  let decoded = decode_row(
    &raw,
    &[ColId::new(1), ColId::new(2), ColId::new(3), ColId::new(4)],
    &meta,
    aad,
  )?;
  assert_eq!(decoded, row);
  Ok(())
}

#[test]
fn bpchar_missing_val_preserves_padding_on_decode() -> TestResult {
  let mut col = ColumnMeta::new(ColId::new(1), "c", SqlType::Bpchar);
  col.typmod = 8;
  col.missing_val = Some(OwnedDatum::Text("z   ".into()));
  let meta = table_meta(vec![col]);
  let aad = RowKeyAad::new(
    KeyspaceId::default(),
    b"t\x80\x00\x00\x00\x00\x00\x04\x00_r\x01",
  );
  let raw = encode_row(&[], aad)?;
  let decoded = decode_row(&raw, &[ColId::new(1)], &meta, aad)?;
  assert_eq!(
    decoded,
    vec![(ColId::new(1), OwnedDatum::Text("z   ".into()))]
  );
  Ok(())
}
