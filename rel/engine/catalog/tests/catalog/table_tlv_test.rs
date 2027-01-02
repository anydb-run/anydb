//! Canonical single-format body and optional dialect TLV round-trips.

use core::num::NonZeroU32;

use anydb_base::{ColId, DatabaseId, IndexId, OrgId, RoleId, SchemaId, TableId, TierPolicy};
use anydb_catalog::{
  ColumnMeta, Error, FIRST_USER_OID, ForeignKeyMeta, IndexKind, IndexMeta, MariaDbTableExt,
  OBJ_HEADER_LEN, ObjHeader, OracleTableExt, PartitionMeta, PgTableExt, ReplicaIdentity, Result,
  SchemaState, TableExt, TableExtList, TableMeta,
};
use anydb_spi_type::SqlType;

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
  assert_eq!(ObjHeader::decode(&raw)?.catalog_epoch, 21);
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
fn extension_trailer_round_trips_alongside_fixed_header() -> TestResult {
  let meta = table_meta();
  let plain = meta.encode(21)?;
  let extended = meta.encode_with_ext(21, &all_ext())?;
  assert!(extended.len() > plain.len());
  let plain_hdr = ObjHeader::decode(&plain)?;
  let ext_hdr = ObjHeader::decode(&extended)?;
  assert_eq!(plain_hdr.table_version, ext_hdr.table_version);
  assert_eq!(plain_hdr.catalog_epoch, ext_hdr.catalog_epoch);
  // AnyFrame v1 payload_len covers the 16B extended header + body (total minus 24B base header).
  const ANYFRAME_HDR_LEN: usize = OBJ_HEADER_LEN - 16;
  assert_eq!(
    usize::try_from(ext_hdr.payload_len).unwrap_or(0) + ANYFRAME_HDR_LEN,
    extended.len()
  );
  let (decoded, decoded_ext) = TableMeta::decode_with_ext(&extended)?;
  assert_eq!(decoded, meta);
  assert_eq!(decoded_ext, all_ext());
  Ok(())
}

#[test]
fn truncated_payload_is_rejected() -> TestResult {
  let meta = table_meta();
  let raw = meta.encode(21)?;
  let truncated = &raw[..raw.len() - 1];
  assert!(matches!(
    TableMeta::decode_with_ext(truncated),
    Err(Error::CorruptValue)
  ));
  assert!(matches!(
    TableMeta::decode(truncated),
    Err(Error::CorruptValue)
  ));
  Ok(())
}

#[test]
fn trailing_dirty_byte_is_rejected() -> TestResult {
  let meta = table_meta();
  let mut raw = meta.encode(21)?;
  raw.push(0xff);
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
  foreign.parent_oid = NonZeroU32::new(FIRST_USER_OID + 3);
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
  assert_eq!(decoded.foreign_key_li, meta.foreign_key_li);
  assert_eq!(decoded.foreign_key_li[0].ref_table_id, TableId::new(21));
  assert_eq!(decoded_ext.partition(), Some(&part));
  Ok(())
}

#[test]
fn hash_partition_meta_persists_versioned_binding() -> TestResult {
  let meta = table_meta();
  let part = PartitionMeta::new_hash(
    4,
    vec![ColId::new(1)],
    vec![9, 8],
    3,
    PartitionMeta::HASH_ALGO_PG_V1,
    PartitionMeta::HASH_LAYOUT_PG_V1,
  )?;
  let ext_li = TableExtList::new(vec![TableExt::Partition(part.clone())]);
  let raw = meta.encode_with_ext(21, &ext_li)?;
  let (_, decoded_ext) = TableMeta::decode_with_ext(&raw)?;
  let decoded = decoded_ext.partition().expect("partition ext");
  assert_eq!(decoded, &part);
  assert_eq!(decoded.hash_algo_version, PartitionMeta::HASH_ALGO_PG_V1);
  assert_eq!(decoded.hash_layout_id, PartitionMeta::HASH_LAYOUT_PG_V1);
  assert_eq!(
    decoded.hash_spec()?,
    Some((
      PartitionMeta::HASH_ALGO_PG_V1,
      PartitionMeta::HASH_LAYOUT_PG_V1
    ))
  );
  decoded.validate_write()?;
  Ok(())
}

#[test]
fn unknown_and_unversioned_hash_partition_meta_reject_writes() -> TestResult {
  let meta = table_meta();
  let unknown = PartitionMeta {
    strategy: PartitionMeta::STRATEGY_HASH,
    hash_modulus: 4,
    key_col_li: vec![ColId::new(1)],
    tree_raw: vec![1, 2],
    schema_epoch: 5,
    hash_algo_version: 2,
    hash_layout_id: PartitionMeta::HASH_LAYOUT_PG_V1,
  };
  let unversioned = PartitionMeta {
    strategy: PartitionMeta::STRATEGY_HASH,
    hash_modulus: 4,
    key_col_li: vec![ColId::new(1)],
    tree_raw: vec![3],
    schema_epoch: 6,
    hash_algo_version: PartitionMeta::HASH_ALGO_NONE,
    hash_layout_id: PartitionMeta::HASH_LAYOUT_NONE,
  };
  for part in [unknown, unversioned] {
    assert!(matches!(part.hash_spec(), Err(Error::InvalidTable { .. })));
    assert!(matches!(
      part.validate_write(),
      Err(Error::InvalidTable { .. })
    ));
    let ext_li = TableExtList::new(vec![TableExt::Partition(part.clone())]);
    assert!(matches!(
      meta.encode_with_ext(21, &ext_li),
      Err(Error::InvalidTable { .. })
    ));
  }
  Ok(())
}

#[test]
fn header_only_without_body_is_rejected() -> TestResult {
  let meta = table_meta();
  let raw = meta.encode(21)?;
  assert!(matches!(
    TableMeta::decode(&raw[..OBJ_HEADER_LEN]),
    Err(Error::CorruptValue)
  ));
  Ok(())
}
