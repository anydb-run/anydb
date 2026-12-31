//! Truncated and empty catalog `icode` frames must fail cleanly with `Error::CorruptValue`.

use anydb_base::{ColId, DatabaseId, OrgId, RoleId, SchemaId, TableId, TierPolicy, TimeoutCeiling};
use anydb_catalog::{
  ColumnMeta, DatabaseMeta, Error, MetaObject, OBJ_HEADER_LEN, ReplicaIdentity, Result, SchemaDiff,
  SchemaDiffKind, TableMeta,
};
use anydb_spi_type::SqlType;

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
fn every_catalog_value_rejects_empty_and_truncated_frames() -> Result<()> {
  let raw = table().encode(0)?;
  assert!(matches!(TableMeta::decode(&[]), Err(Error::CorruptValue)));
  assert!(matches!(
    TableMeta::decode(&raw[..OBJ_HEADER_LEN]),
    Err(Error::CorruptValue)
  ));
  assert!(matches!(
    TableMeta::decode_with_ext(&raw[..raw.len() - 1]),
    Err(Error::CorruptValue)
  ));

  let raw = database().encode()?;
  assert!(matches!(
    DatabaseMeta::decode(&[]),
    Err(Error::CorruptValue)
  ));
  assert!(matches!(
    DatabaseMeta::decode(&raw[..raw.len() - 1]),
    Err(Error::CorruptValue)
  ));

  let raw = meta_object().encode()?;
  assert!(matches!(MetaObject::decode(&[]), Err(Error::CorruptValue)));
  assert!(matches!(
    MetaObject::decode(&raw[..raw.len() - 1]),
    Err(Error::CorruptValue)
  ));

  let raw = diff().encode()?;
  assert!(matches!(SchemaDiff::decode(&[]), Err(Error::CorruptValue)));
  assert!(matches!(
    SchemaDiff::decode(&raw[..raw.len() - 1]),
    Err(Error::CorruptValue)
  ));
  Ok(())
}

#[test]
fn corrupt_trailer_bytes_are_rejected_across_catalog_types() -> Result<()> {
  let mut raw = table().encode(0)?;
  raw.push(0xFF);
  assert!(matches!(TableMeta::decode(&raw), Err(Error::CorruptValue)));

  let mut raw = database().encode()?;
  raw.push(0xFF);
  assert!(matches!(
    DatabaseMeta::decode(&raw),
    Err(Error::CorruptValue)
  ));

  let mut raw = diff().encode()?;
  raw.push(0xFF);
  assert!(matches!(SchemaDiff::decode(&raw), Err(Error::CorruptValue)));
  Ok(())
}
