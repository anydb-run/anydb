//! `FORMAT_V6` fixed-body and `FORMAT_V7` optional dialect TLV round-trips.

use anydb_base::{
  ColId, DatabaseId, RoleId, SchemaId, ScopeId, SqlType, TableId, TenantId, TierPolicy,
};
use anydb_catalog::{
  ColumnMeta, FIRST_USER_OID, MariaDbTableExt, OBJ_HEADER_LEN, OracleTableExt, PgTableExt,
  ReplicaIdentity, Result, TableExt, TableExtList, TableMeta,
};

type TestResult = Result<()>;

fn table_meta() -> TableMeta {
  TableMeta {
    tenant_id: TenantId::new(7),
    db_id: DatabaseId::new(9),
    schema_id: SchemaId::new(3),
    table_id: TableId::new(11),
    name: "orders".into(),
    pg_oid: FIRST_USER_OID,
    phys_table_id: 2048,
    scope_id: Some(ScopeId::new(5)),
    temporary: false,
    unlogged: false,
    replica_identity: ReplicaIdentity::Default,
    relallfrozen: 0,
    table_version: 4,
    column_li: vec![ColumnMeta::new(ColId::new(1), "id", SqlType::Int8)],
    constraint_li: Vec::new(),
    index_li: Vec::new(),
    tier_policy: TierPolicy::HOT_ONLY,
    rls: false,
    force_rls: false,
    owner: RoleId::new(1),
  }
}

fn all_ext() -> TableExtList {
  TableExtList::new(vec![
    TableExt::Pg(PgTableExt {
      reloption_raw: b"fillfactor=70".to_vec(),
      toast_rel_id: 42,
    }),
    TableExt::MariaDb(MariaDbTableExt {
      engine: "InnoDB".into(),
      row_format: 2,
      charset: "utf8mb4".into(),
      collate: "utf8mb4_0900_ai_ci".into(),
    }),
    TableExt::Oracle(OracleTableExt {
      tablespace: "USERS".into(),
      pdb_id: 17,
      compress: true,
      parallel_degree: 8,
    }),
  ])
}

#[test]
fn format_v6_round_trips_the_fixed_body() -> TestResult {
  let meta = table_meta();
  let raw = meta.encode_with_ext(21, &TableExtList::default())?;
  assert_eq!(raw[OBJ_HEADER_LEN], 6);
  assert_eq!(TableMeta::decode(&raw)?, meta);

  let (decoded, ext_li) = TableMeta::decode_with_ext(&raw)?;
  assert_eq!(decoded, meta);
  assert!(ext_li.is_empty());
  Ok(())
}

#[test]
fn format_v5_default_value_stays_readable() -> TestResult {
  let meta = table_meta();
  let raw = meta.encode(21)?;
  assert_eq!(raw[OBJ_HEADER_LEN], 5);
  assert_eq!(TableMeta::decode(&raw)?, meta);
  Ok(())
}

#[test]
fn format_v7_round_trips_every_dialect_extension() -> TestResult {
  let meta = table_meta();
  let ext_li = all_ext();
  let raw = meta.encode_with_ext(21, &ext_li)?;
  assert_eq!(raw[OBJ_HEADER_LEN], 7);

  let (decoded, decoded_ext) = TableMeta::decode_with_ext(&raw)?;
  assert_eq!(decoded, meta);
  assert_eq!(decoded_ext, ext_li);
  assert_eq!(decoded_ext.pg().map(|ext| ext.toast_rel_id), Some(42));
  assert_eq!(decoded_ext.maria_db().map(|ext| ext.row_format), Some(2));
  assert_eq!(decoded_ext.oracle().map(|ext| ext.parallel_degree), Some(8));

  // The plain decoder ignores the trailer but still materializes the table.
  assert_eq!(TableMeta::decode(&raw)?, meta);
  Ok(())
}

#[test]
fn extension_trailer_never_widens_the_fixed_mode_a_b_header() -> TestResult {
  let meta = table_meta();
  let v5 = meta.encode(21)?;
  let v6 = meta.encode_with_ext(21, &TableExtList::default())?;
  assert_eq!(v5.len(), v6.len());
  assert_eq!(v5[OBJ_HEADER_LEN], 5);
  assert_eq!(v6[OBJ_HEADER_LEN], 6);
  // Every byte outside the format byte is identical, including the 16-byte
  // object header that the CDC invalidation path reads.
  assert_eq!(v5[..OBJ_HEADER_LEN], v6[..OBJ_HEADER_LEN]);
  assert_eq!(v5[OBJ_HEADER_LEN + 1..], v6[OBJ_HEADER_LEN + 1..]);

  let v7 = meta.encode_with_ext(21, &all_ext())?;
  assert_eq!(v7[OBJ_HEADER_LEN], 7);
  assert!(v7.len() > v6.len());
  assert_eq!(v7[..OBJ_HEADER_LEN], v6[..OBJ_HEADER_LEN]);
  assert_eq!(v7[OBJ_HEADER_LEN + 1..v6.len()], v6[OBJ_HEADER_LEN + 1..]);
  Ok(())
}

#[test]
fn format_v7_skips_an_unknown_tlv_record() -> TestResult {
  let meta = table_meta();
  let mut raw = meta.encode(21)?;
  raw[OBJ_HEADER_LEN] = 7;
  // Unknown tag 0x7fff with a three-byte payload must be ignored.
  raw.extend_from_slice(&0x7fff_u16.to_be_bytes());
  raw.extend_from_slice(&3_u32.to_be_bytes());
  raw.extend_from_slice(b"new");

  let (decoded, ext_li) = TableMeta::decode_with_ext(&raw)?;
  assert_eq!(decoded, meta);
  assert!(ext_li.is_empty());
  Ok(())
}

#[test]
fn format_v7_rejects_a_truncated_tlv_record() -> TestResult {
  let meta = table_meta();
  let mut raw = meta.encode(21)?;
  raw[OBJ_HEADER_LEN] = 7;
  raw.extend_from_slice(&1_u16.to_be_bytes());
  raw.extend_from_slice(&64_u32.to_be_bytes());
  raw.extend_from_slice(b"short");
  assert!(TableMeta::decode_with_ext(&raw).is_err());
  assert!(TableMeta::decode(&raw).is_err());
  Ok(())
}

#[test]
fn format_v7_rejects_a_known_record_with_a_trailing_byte() -> TestResult {
  let meta = table_meta();
  let mut raw = meta.encode(21)?;
  raw[OBJ_HEADER_LEN] = 7;
  // A valid PostgreSQL payload is `raw_len || reloptions || toast_relid`.
  let mut payload = Vec::new();
  payload.extend_from_slice(&0_u32.to_be_bytes());
  payload.extend_from_slice(&0_u32.to_be_bytes());
  let len = u32::try_from(payload.len() + 1).expect("payload fits u32");
  payload.push(0xff);
  raw.extend_from_slice(&1_u16.to_be_bytes());
  raw.extend_from_slice(&len.to_be_bytes());
  raw.extend_from_slice(&payload);
  assert!(TableMeta::decode_with_ext(&raw).is_err());
  Ok(())
}

#[test]
fn format_v7_rejects_an_unknown_format_byte() -> TestResult {
  let meta = table_meta();
  let mut raw = meta.encode(21)?;
  raw[OBJ_HEADER_LEN] = 8;
  assert!(TableMeta::decode(&raw).is_err());
  Ok(())
}
