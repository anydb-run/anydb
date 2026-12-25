//! Canonical single-format body and optional dialect TLV round-trips.

use anydb_base::{
  ColId, DatabaseId, Error as BaseError, IndexId, OrgId, RoleId, SchemaId, SqlType, TableId,
  TierPolicy,
};
use anydb_catalog::{
  ColumnMeta, Error, FIRST_USER_OID, ForeignKeyMeta, IndexKind, IndexMeta, MariaDbTableExt,
  OBJ_HEADER_LEN, OracleTableExt, PartitionMeta, PgTableExt, ReplicaIdentity, Result, SchemaState,
  TableExt, TableExtList, TableMeta,
};

/// The one canonical body layout byte.
const FORMAT: u8 = 3;

type TestResult = Result<()>;

fn table_meta() -> TableMeta {
  TableMeta {
    org_id: OrgId::new(7),
    db_id: DatabaseId::new(9),
    schema_id: SchemaId::new(3),
    table_id: TableId::new(11),
    name: "orders".into(),
    pg_oid: FIRST_USER_OID,
    phys_table_id: 5120,
    temporary: false,
    unlogged: false,
    replica_identity: ReplicaIdentity::Default,
    replica_identity_index_id: None,
    relallfrozen: 0,
    table_version: 4,
    identity_col: Some(ColId::new(1)),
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
fn canonical_body_round_trips_without_a_trailer() -> TestResult {
  let meta = table_meta();
  let raw = meta.encode_with_ext(21, &TableExtList::default())?;
  assert_eq!(raw[OBJ_HEADER_LEN], FORMAT);
  assert_eq!(TableMeta::decode(&raw)?, meta);
  let (decoded, ext_li) = TableMeta::decode_with_ext(&raw)?;
  assert_eq!(decoded, meta);
  assert!(ext_li.is_empty());
  Ok(())
}

#[test]
fn plain_encoder_and_empty_extension_agree() -> TestResult {
  let meta = table_meta();
  assert_eq!(
    meta.encode(21)?,
    meta.encode_with_ext(21, &TableExtList::default())?
  );
  Ok(())
}

#[test]
fn dialect_extensions_round_trip_losslessly() -> TestResult {
  let meta = table_meta();
  let ext_li = all_ext();
  let raw = meta.encode_with_ext(21, &ext_li)?;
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
fn extension_trailer_never_widens_the_fixed_body() -> TestResult {
  let meta = table_meta();
  let plain = meta.encode(21)?;
  let extended = meta.encode_with_ext(21, &all_ext())?;
  assert!(extended.len() > plain.len());
  assert_eq!(plain[..], extended[..plain.len()]);
  Ok(())
}

#[test]
fn unknown_tlv_record_is_skipped() -> TestResult {
  let meta = table_meta();
  let mut raw = meta.encode(21)?;
  raw.extend_from_slice(&0x7fff_u16.to_be_bytes());
  raw.extend_from_slice(&3_u32.to_be_bytes());
  raw.extend_from_slice(b"new");
  let (decoded, ext_li) = TableMeta::decode_with_ext(&raw)?;
  assert_eq!(decoded, meta);
  assert!(ext_li.is_empty());
  Ok(())
}

#[test]
fn truncated_tlv_record_is_rejected() -> TestResult {
  let meta = table_meta();
  let mut raw = meta.encode(21)?;
  raw.extend_from_slice(&1_u16.to_be_bytes());
  raw.extend_from_slice(&64_u32.to_be_bytes());
  raw.extend_from_slice(b"short");
  assert!(matches!(
    TableMeta::decode_with_ext(&raw),
    Err(Error::Wire(BaseError::Codec("wire tlv truncated")))
  ));
  assert!(matches!(
    TableMeta::decode(&raw),
    Err(Error::Wire(BaseError::Codec("wire tlv truncated")))
  ));
  Ok(())
}

#[test]
fn known_record_with_a_trailing_byte_is_rejected() -> TestResult {
  let meta = table_meta();
  let mut raw = meta.encode(21)?;
  let mut payload = Vec::new();
  payload.extend_from_slice(&0_u32.to_be_bytes());
  payload.extend_from_slice(&0_u32.to_be_bytes());
  let len = u32::try_from(payload.len() + 1).expect("payload fits u32");
  payload.push(0xff);
  raw.extend_from_slice(&1_u16.to_be_bytes());
  raw.extend_from_slice(&len.to_be_bytes());
  raw.extend_from_slice(&payload);
  assert!(matches!(
    TableMeta::decode_with_ext(&raw),
    Err(Error::CorruptValue)
  ));
  Ok(())
}

#[test]
fn column_lifecycle_index_family_and_partition_scheme_round_trip() -> TestResult {
  let mut meta = table_meta();
  meta.column_li[0].state = SchemaState::WriteReorg;
  meta.index_li.push(
    IndexMeta::new(
      IndexId::new(5),
      "idx_vec",
      FIRST_USER_OID + 1,
      vec![ColId::new(1)],
    )
    .with_kind(IndexKind::Hnsw { raw: vec![1, 2, 3] }),
  );
  meta.index_li.push(
    IndexMeta::new(
      IndexId::new(6),
      "idx_tags",
      FIRST_USER_OID + 2,
      vec![ColId::new(1)],
    )
    .with_kind(IndexKind::Gin { raw: vec![7, 8] }),
  );
  let mut foreign = ForeignKeyMeta::new("orders_customer_fk", SchemaId::new(3), TableId::new(21));
  foreign.col_li = vec![ColId::new(1)];
  foreign.ref_col_li = vec![ColId::new(1)];
  meta.foreign_key_li.push(foreign);
  let part = PartitionMeta::new(2, 16, vec![ColId::new(1)], vec![4, 5], 7);
  let ext_li = TableExtList::new(vec![TableExt::Partition(part.clone())]);
  let raw = meta.encode_with_ext(21, &ext_li)?;
  let (decoded, decoded_ext) = TableMeta::decode_with_ext(&raw)?;
  assert_eq!(decoded.column_li[0].state, SchemaState::WriteReorg);
  assert_eq!(
    decoded.index_li[0].kind,
    IndexKind::Hnsw { raw: vec![1, 2, 3] }
  );
  assert_eq!(decoded.index_li[1].kind, IndexKind::Gin { raw: vec![7, 8] });
  assert_eq!(decoded.foreign_key_li.len(), 1);
  assert_eq!(decoded.foreign_key_li[0].ref_table_id, TableId::new(21));
  assert_eq!(decoded_ext.partition(), Some(&part));
  Ok(())
}

#[test]
fn unknown_format_byte_is_rejected() -> TestResult {
  let meta = table_meta();
  let mut raw = meta.encode(21)?;
  raw[OBJ_HEADER_LEN] = 9;
  assert!(matches!(
    TableMeta::decode(&raw),
    Err(Error::Wire(BaseError::Codec("wire version")))
  ));
  Ok(())
}
