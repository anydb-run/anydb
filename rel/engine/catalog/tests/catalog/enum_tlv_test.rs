//! Optional enum OID TLV record.

use std::error;

use anydb_base::{ColId, DatabaseId, OrgId, RoleId, SchemaId, TableId, TierPolicy};
use anydb_catalog::{
  ColumnMeta, EnumOidExt, OBJ_HEADER_LEN, ObjHeader, ReplicaIdentity, TableExt, TableExtList,
  TableMeta,
};
use anydb_spi_type::SqlType;

type TestResult = Result<(), Box<dyn error::Error>>;

fn table(enum_oid: Option<u32>) -> TableMeta {
  let mut plain = ColumnMeta::new(ColId::new(1), "id", SqlType::Int8);
  plain.not_null = true;
  let mut tagged = ColumnMeta::new(ColId::new(2), "m", SqlType::Text);
  tagged.enum_type_oid = enum_oid;
  TableMeta {
    org_id: OrgId::new(1),
    db_id: DatabaseId::new(1),
    schema_id: SchemaId::new(1),
    table_id: TableId::new(7),
    name: "t".into(),
    pg_oid: 20_000,
    phys_table_id: 1_031,
    temporary: false,
    unlogged: false,
    replica_identity: ReplicaIdentity::Default,
    replica_identity_index_id: None,
    relallfrozen: 0,
    table_version: 3,
    identity_col: None,
    column_li: vec![plain, tagged],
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
fn enum_oid_round_trips_directly_inside_column_meta() -> TestResult {
  let meta = table(Some(40_001));
  let raw = meta.encode(9)?;
  assert!(raw.len() > OBJ_HEADER_LEN);
  assert_eq!(ObjHeader::decode(&raw)?.catalog_epoch, 9);
  let (decoded, ext_li) = TableMeta::decode_with_ext(&raw)?;
  assert_eq!(decoded, meta);
  assert!(ext_li.is_empty());
  assert_eq!(
    decoded.column_li[1].enum_type_oid,
    Some(40_001),
    "enum binding must round-trip inside ColumnMeta"
  );
  assert_eq!(
    EnumOidExt::of(&decoded),
    Some(EnumOidExt {
      entry_li: vec![(ColId::new(2), 40_001)],
    })
  );
  Ok(())
}

#[test]
fn a_table_without_enums_keeps_the_core_body() -> TestResult {
  let meta = table(None);
  let raw = meta.encode(9)?;
  assert_eq!(ObjHeader::decode(&raw)?.catalog_epoch, 9);
  assert_eq!(TableMeta::decode(&raw)?, meta);
  Ok(())
}

#[test]
fn caller_extensions_and_enum_bindings_coexist_cleanly() -> TestResult {
  let meta = table(Some(40_002));
  let ext_li = TableExtList::new(vec![TableExt::Pg(anydb_catalog::PgTableExt {
    reloption_raw: Vec::new(),
    toast_rel_id: 12,
  })]);
  let raw = meta.encode_with_ext(4, &ext_li)?;
  assert_eq!(ObjHeader::decode(&raw)?.catalog_epoch, 4);
  let (decoded, decoded_ext) = TableMeta::decode_with_ext(&raw)?;
  assert_eq!(decoded.column_li[1].enum_type_oid, Some(40_002));
  assert_eq!(decoded_ext.pg().map(|ext| ext.toast_rel_id), Some(12));
  assert_eq!(
    EnumOidExt::of(&decoded),
    Some(EnumOidExt {
      entry_li: vec![(ColId::new(2), 40_002)],
    })
  );
  Ok(())
}
