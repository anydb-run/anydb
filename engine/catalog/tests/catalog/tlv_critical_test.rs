//! Unknown critical TLV records must fail instead of being dropped.

use anydb_base::{
  ColId, DatabaseId, Error as BaseError, OrgId, RoleId, SchemaId, SqlType, TableId, TierPolicy,
  TimeoutCeiling, tlv_critical,
};
use anydb_catalog::{
  ColumnMeta, DatabaseMeta, Error, MetaObject, ReplicaIdentity, Result, SchemaDiff, SchemaDiffKind,
  TableMeta,
};

/// An identifier no catalog codec knows.
const UNKNOWN_TAG: u16 = 0x1234;

fn append_tlv(raw: &mut Vec<u8>, tag: u16, payload: &[u8]) {
  raw.extend_from_slice(&tag.to_be_bytes());
  raw.extend_from_slice(&u32::try_from(payload.len()).unwrap_or(0).to_be_bytes());
  raw.extend_from_slice(payload);
}

fn table() -> TableMeta {
  TableMeta {
    org_id: OrgId::new(1),
    db_id: DatabaseId::new(2),
    schema_id: SchemaId::new(3),
    table_id: TableId::new(4),
    name: "orders".into(),
    pg_oid: 16_384,
    phys_table_id: 2_048,
    temporary: false,
    unlogged: false,
    replica_identity: ReplicaIdentity::Default,
    replica_identity_index_id: None,
    relallfrozen: 0,
    table_version: 3,
    identity_col: None,
    column_li: vec![ColumnMeta::new(ColId::new(1), "id", SqlType::Int8)],
    constraint_li: Vec::new(),
    foreign_key_li: Vec::new(),
    index_li: Vec::new(),
    tier_policy: TierPolicy::HOT_ONLY,
    rls: false,
    force_rls: false,
    owner: RoleId::new(1),
  }
}

fn database() -> DatabaseMeta {
  DatabaseMeta {
    pg_oid: 16_384,
    db_id: DatabaseId::new(2),
    owner_role_id: RoleId::new(1),
    name: "app".into(),
    datlocale: "C".into(),
    datlocprovider: 'c',
    encoding: 6,
    collate: "C".into(),
    ctype: "C".into(),
    timeout_ceiling: TimeoutCeiling::default(),
    max_conn: 0,
    is_template: false,
    allow_connections: true,
    phys_extent_li: Vec::new(),
    phys_alloc_cursor: 0,
  }
}

fn meta_object() -> MetaObject {
  MetaObject {
    org_id: OrgId::new(1),
    db_id: DatabaseId::new(2),
    schema_id: SchemaId::new(3),
    object_id: 7,
    name: "v1".into(),
    pg_oid: 20_007,
    version: 1,
    payload: b"select 1".to_vec(),
  }
}

fn diff() -> SchemaDiff {
  SchemaDiff {
    version: 5,
    kind: SchemaDiffKind::Alter,
    org_id: OrgId::new(1),
    db_id: DatabaseId::new(2),
    schema_id: SchemaId::new(3),
    old_schema_id: None,
    table_id: TableId::new(4),
    old_table_id: None,
    payload: b"diff".to_vec(),
  }
}

#[test]
fn every_catalog_value_rejects_an_unknown_critical_tlv() -> Result<()> {
  let mut raw = table().encode(0)?;
  append_tlv(&mut raw, tlv_critical(UNKNOWN_TAG), b"future");
  assert!(matches!(
    TableMeta::decode(&raw),
    Err(Error::Wire(BaseError::Codec(
      "wire unknown critical tlv tag"
    )))
  ));
  assert!(matches!(
    TableMeta::decode_with_ext(&raw),
    Err(Error::Wire(BaseError::Codec(
      "wire unknown critical tlv tag"
    )))
  ));

  let mut raw = database().encode()?;
  append_tlv(&mut raw, tlv_critical(UNKNOWN_TAG), b"future");
  assert!(matches!(
    DatabaseMeta::decode(&raw),
    Err(Error::Wire(BaseError::Codec(
      "wire unknown critical tlv tag"
    )))
  ));

  let mut raw = meta_object().encode()?;
  append_tlv(&mut raw, tlv_critical(UNKNOWN_TAG), b"future");
  assert!(matches!(
    MetaObject::decode(&raw),
    Err(Error::Wire(BaseError::Codec(
      "wire unknown critical tlv tag"
    )))
  ));

  let mut raw = diff().encode()?;
  append_tlv(&mut raw, tlv_critical(UNKNOWN_TAG), b"future");
  assert!(matches!(
    SchemaDiff::decode(&raw),
    Err(Error::Wire(BaseError::Codec(
      "wire unknown critical tlv tag"
    )))
  ));
  Ok(())
}

#[test]
fn an_unknown_optional_tlv_is_skipped() -> Result<()> {
  let mut raw = table().encode(0)?;
  append_tlv(&mut raw, UNKNOWN_TAG, b"hint");
  assert_eq!(TableMeta::decode(&raw)?, table());

  let mut raw = database().encode()?;
  append_tlv(&mut raw, UNKNOWN_TAG, b"hint");
  assert_eq!(DatabaseMeta::decode(&raw)?, database());

  let mut raw = diff().encode()?;
  append_tlv(&mut raw, UNKNOWN_TAG, b"hint");
  assert_eq!(SchemaDiff::decode(&raw)?, diff());
  Ok(())
}
