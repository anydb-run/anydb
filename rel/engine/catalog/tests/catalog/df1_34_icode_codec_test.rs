//! Regression tests for `DF1_34` and `GV7_07`: single-pass `icode` catalog
//! encoding, 100-column wide-table `O(C)` decode, versioned CRC32C `ObjHeader`,
//! and strict rejection of missing/trailing `icode` fields.

use anydb_base::{
  ColId, DatabaseId, IndexId, OrgId, OwnedDatum, RoleId, SchemaId, StorageTier, TableId,
  TierPolicy, TierWritePolicy, Tso, encode_datum,
};
use anydb_catalog::{
  ColumnMeta, Error, GeneratedKind, IndexKind, IndexMeta, OBJ_HEADER_FORMAT_VER, OBJ_HEADER_LEN,
  OBJ_HEADER_MAGIC, ObjHeader, PgTableExt, ReplicaIdentity, Result, SchemaState, TableExt,
  TableExtList, TableMeta, TxIdWatermark,
};
use anydb_spi_type::{KeyspaceId, RowKeyAad, SqlType, row_frame_crc32};

#[derive(Clone, Copy, Default, icode::Encode, icode::Decode)]
struct TierPolicyWire {
  tier: u8,
  write_policy: u8,
  cold_after_sec: u64,
  cold_watermark_ts: u64,
  #[icode(default)]
  cold_epoch: u64,
}

#[derive(icode::Encode)]
struct ColumnWirePrev {
  col_id: u32,
  name: &'static str,
  pg_type: u32,
  elem_type: Option<u32>,
  typmod: i32,
  not_null: bool,
  default_val: Option<Vec<u8>>,
  missing_val: Option<Vec<u8>>,
  attgenerated: u8,
  dropped: bool,
  state: u8,
}

#[derive(icode::Encode)]
struct ConstraintWireStub {
  name: &'static str,
  pg_oid: u32,
  kind: u8,
  conenforced: bool,
  convalidated: bool,
  conperiod: bool,
  col_li: Vec<u32>,
  #[icode(default)]
  expr_raw: Option<&'static [u8]>,
}

#[derive(icode::Encode)]
struct ForeignKeyWireStub {
  name: &'static str,
  pg_oid: u32,
  ref_schema_id: u64,
  ref_table_id: u64,
  col_li: Vec<u32>,
  ref_col_li: Vec<u32>,
  on_delete: u8,
  on_update: u8,
  match_type: u8,
  deferrable: bool,
  #[icode(default)]
  initially_deferred: bool,
  #[icode(default)]
  parent_oid: u32,
}

#[derive(icode::Encode)]
struct IndexKeyAttrWireStub {
  collation: &'static str,
  opclass: &'static str,
}

#[derive(icode::Encode)]
struct IndexWireStub {
  index_id: u64,
  name: &'static str,
  pg_oid: u32,
  key_col_li: Vec<u32>,
  key_attr_li: Vec<IndexKeyAttrWireStub>,
  include_col_li: Vec<u32>,
  unique: bool,
  nulls_not_distinct: bool,
  expr_raw: Option<&'static [u8]>,
  pred_raw: Option<&'static [u8]>,
  state: u8,
  kind_tag: u8,
  #[icode(default)]
  kind_raw: &'static [u8],
}

#[derive(icode::Encode)]
enum TableExtWireStub {
  Pg {
    reloption_raw: &'static [u8],
    toast_rel_id: u32,
  },
  MariaDb {
    engine: &'static str,
    row_format: u8,
    charset: &'static str,
    collate: &'static str,
  },
  Oracle {
    tablespace: &'static str,
    pdb_id: u64,
    compress: bool,
    parallel_degree: u16,
  },
  Reserved,
  Partition {
    strategy: u8,
    hash_modulus: u32,
    key_col_li: Vec<u32>,
    tree_raw: &'static [u8],
    schema_epoch: u64,
    hash_algo_version: u16,
    hash_layout_id: u16,
  },
}

#[derive(icode::Encode)]
struct TableWirePrev {
  org_id: u64,
  db_id: u64,
  schema_id: u64,
  table_id: u64,
  name: &'static str,
  pg_oid: u32,
  phys_table_id: i64,
  temporary: bool,
  unlogged: bool,
  replica_identity: u8,
  replica_identity_index_id: Option<u64>,
  relallfrozen: i64,
  identity_col: Option<u32>,
  column_li: Vec<ColumnWirePrev>,
  constraint_li: Vec<ConstraintWireStub>,
  foreign_key_li: Vec<ForeignKeyWireStub>,
  index_li: Vec<IndexWireStub>,
  tier_policy: TierPolicyWire,
}

#[derive(icode::Encode)]
struct ColumnWireFuture {
  col_id: u32,
  name: String,
  pg_type: u32,
  elem_type: Option<u32>,
  typmod: i32,
  not_null: bool,
  default_val: Option<Vec<u8>>,
  missing_val: Option<Vec<u8>>,
  attgenerated: u8,
  dropped: bool,
  state: u8,
  #[icode(default)]
  enum_type_oid: Option<u32>,
  #[icode(default)]
  has_non_finite_numeric: bool,
  #[icode(default)]
  future_col_comment: Option<&'static str>,
}

#[derive(icode::Encode)]
struct TableWireFuture {
  org_id: u64,
  db_id: u64,
  schema_id: u64,
  table_id: u64,
  name: &'static str,
  pg_oid: u32,
  phys_table_id: i64,
  temporary: bool,
  unlogged: bool,
  replica_identity: u8,
  replica_identity_index_id: Option<u64>,
  relallfrozen: i64,
  identity_col: Option<u32>,
  column_li: Vec<ColumnWireFuture>,
  constraint_li: Vec<ConstraintWireStub>,
  foreign_key_li: Vec<ForeignKeyWireStub>,
  index_li: Vec<IndexWireStub>,
  tier_policy: TierPolicyWire,
  #[icode(default)]
  rls: bool,
  #[icode(default)]
  force_rls: bool,
  #[icode(default)]
  owner: u64,
  #[icode(default)]
  ext_li: Vec<TableExtWireStub>,
  #[icode(default)]
  future_table_note: Option<&'static str>,
}

#[test]
fn df1_34_wide_100_col_table_round_trip_without_tlv_backfill() -> Result<()> {
  let mut column_li = Vec::with_capacity(100);
  for idx in 1..=100_u32 {
    let mut col = ColumnMeta::new(ColId::new(idx), &format!("c_{idx}"), SqlType::Numeric);
    if idx % 3 == 0 {
      col.enum_type_oid = Some(50_000 + idx);
      col.pg_type = SqlType::Text;
    }
    if idx % 5 == 0 {
      col.has_non_finite_numeric = true;
    }
    if idx % 10 == 0 {
      col.default_val = Some(OwnedDatum::Int4(idx as i32));
    }
    column_li.push(col);
  }
  let meta = TableMeta {
    org_id: OrgId::new(7),
    db_id: DatabaseId::new(9),
    schema_id: SchemaId::new(3),
    table_id: TableId::new(88),
    name: "wide_100".into(),
    pg_oid: 25_000,
    phys_table_id: 9_000,
    temporary: false,
    unlogged: false,
    replica_identity: ReplicaIdentity::Default,
    replica_identity_index_id: None,
    relallfrozen: 0,
    table_version: 17,
    identity_col: Some(ColId::new(1)),
    column_li,
    constraint_li: Vec::new(),
    foreign_key_li: Vec::new(),
    index_li: vec![
      IndexMeta::new(IndexId::new(1), "idx_w1", 25_001, vec![ColId::new(1)])
        .with_kind(IndexKind::BTree),
    ],
    tier_policy: TierPolicy::HOT_ONLY,
    rls: true,
    force_rls: false,
    owner: RoleId::new(42),
  };
  let ext_li = TableExtList::new(vec![TableExt::Pg(PgTableExt {
    reloption_raw: b"autovacuum_enabled=true".to_vec(),
    toast_rel_id: 91,
  })]);

  let raw = meta.encode_with_ext(99, &ext_li)?;
  let hdr = ObjHeader::decode(&raw)?;
  assert_eq!(hdr.table_version, 17);
  assert_eq!(hdr.catalog_epoch, 99);
  assert!(raw.len() > OBJ_HEADER_LEN);

  let (decoded, decoded_ext, epoch) = TableMeta::decode_with_ext_epoch(&raw)?;
  assert_eq!(epoch, 99);
  assert_eq!(decoded, meta);
  assert_eq!(decoded_ext, ext_li);
  assert_eq!(decoded.column_li[2].enum_type_oid, Some(50_003));
  assert!(decoded.column_li[4].has_non_finite_numeric);
  assert!(!decoded.column_li[1].has_non_finite_numeric);
  Ok(())
}

fn wrap_obj_frame(table_version: u64, catalog_epoch: u64, body: &[u8]) -> Result<Vec<u8>> {
  let mut out = Vec::with_capacity(OBJ_HEADER_LEN + body.len());
  out.resize(OBJ_HEADER_LEN, 0);
  out.extend_from_slice(body);
  let aad = RowKeyAad::new(KeyspaceId::DEFAULT, b"");
  let payload_crc = row_frame_crc32(&out[36..], 0, aad).map_err(|_| Error::CorruptValue)?;
  let mut hdr = ObjHeader::new(table_version, catalog_epoch);
  hdr.payload_len = u32::try_from(body.len()).map_err(|_| Error::CorruptValue)?;
  hdr.payload_crc = payload_crc;
  out[..OBJ_HEADER_LEN].copy_from_slice(&hdr.encode());
  Ok(out)
}

#[test]
fn gv7_07_rejects_truncated_missing_and_unknown_trailing_fields() -> Result<()> {
  // Older wire payload missing `enum_type_oid`, `has_non_finite_numeric`, `rls`, `force_rls`, `owner`, `ext_li`
  // must be rejected strictly instead of silently zero-filling security/semantic flags.
  let prev_wire = TableWirePrev {
    org_id: 1,
    db_id: 2,
    schema_id: 3,
    table_id: 4,
    name: "legacy_tbl",
    pg_oid: 20_100,
    phys_table_id: 4_096,
    temporary: false,
    unlogged: false,
    replica_identity: ReplicaIdentity::Default as u8,
    replica_identity_index_id: None,
    relallfrozen: 0,
    identity_col: None,
    column_li: vec![ColumnWirePrev {
      col_id: 1,
      name: "id",
      pg_type: SqlType::Int8.type_id(),
      elem_type: None,
      typmod: -1,
      not_null: true,
      default_val: None,
      missing_val: None,
      attgenerated: GeneratedKind::None as u8,
      dropped: false,
      state: SchemaState::Public.as_u8(),
    }],
    constraint_li: Vec::new(),
    foreign_key_li: Vec::new(),
    index_li: Vec::new(),
    tier_policy: TierPolicyWire {
      tier: StorageTier::Hot.as_u8(),
      write_policy: TierWritePolicy::ReadWrite.as_u8(),
      cold_after_sec: 0,
      cold_watermark_ts: Tso::default().get(),
      cold_epoch: 0,
    },
  };
  let prev_raw = wrap_obj_frame(3, 15, &icode::encode(&prev_wire))?;
  assert!(matches!(
    TableMeta::decode_with_ext_epoch(&prev_raw),
    Err(Error::CorruptValue)
  ));

  // Newer wire payload carrying unknown trailing fields must be rejected strictly.
  let mut default_bytes = Vec::new();
  let _ = encode_datum(OwnedDatum::Int8(7).as_datum(), &mut default_bytes);
  let future_wire = TableWireFuture {
    org_id: 1,
    db_id: 2,
    schema_id: 3,
    table_id: 4,
    name: "future_tbl",
    pg_oid: 20_200,
    phys_table_id: 4_097,
    temporary: false,
    unlogged: false,
    replica_identity: ReplicaIdentity::Default as u8,
    replica_identity_index_id: None,
    relallfrozen: 0,
    identity_col: None,
    column_li: vec![ColumnWireFuture {
      col_id: 1,
      name: "status".to_owned(),
      pg_type: SqlType::Text.type_id(),
      elem_type: None,
      typmod: -1,
      not_null: true,
      default_val: Some(default_bytes),
      missing_val: None,
      attgenerated: GeneratedKind::None as u8,
      dropped: false,
      state: SchemaState::Public.as_u8(),
      enum_type_oid: Some(60_001),
      has_non_finite_numeric: true,
      future_col_comment: Some("added in vNext"),
    }],
    constraint_li: Vec::new(),
    foreign_key_li: Vec::new(),
    index_li: Vec::new(),
    tier_policy: TierPolicyWire {
      tier: StorageTier::Hot.as_u8(),
      write_policy: TierWritePolicy::ReadWrite.as_u8(),
      cold_after_sec: 0,
      cold_watermark_ts: 0,
      cold_epoch: 0,
    },
    rls: true,
    force_rls: true,
    owner: 9,
    ext_li: vec![
      TableExtWireStub::Pg {
        reloption_raw: b"fillfactor=90",
        toast_rel_id: 10,
      },
      TableExtWireStub::MariaDb {
        engine: "InnoDB",
        row_format: 1,
        charset: "utf8mb4",
        collate: "utf8mb4_bin",
      },
      TableExtWireStub::Oracle {
        tablespace: "USERS",
        pdb_id: 2,
        compress: true,
        parallel_degree: 4,
      },
      TableExtWireStub::Partition {
        strategy: 1,
        hash_modulus: 8,
        key_col_li: vec![1],
        tree_raw: &[],
        schema_epoch: 3,
        hash_algo_version: 0,
        hash_layout_id: 0,
      },
    ],
    future_table_note: Some("added table attr"),
  };
  let future_raw = wrap_obj_frame(3, 15, &icode::encode(&future_wire))?;
  assert!(matches!(
    TableMeta::decode(&future_raw),
    Err(Error::CorruptValue)
  ));

  // The removed unversioned partition tag is rejected instead of consumed.
  let reserved_wire = TableWireFuture {
    ext_li: vec![TableExtWireStub::Reserved],
    ..future_wire
  };
  let reserved_raw = wrap_obj_frame(3, 15, &icode::encode(&reserved_wire))?;
  assert!(matches!(
    TableMeta::decode(&reserved_raw),
    Err(Error::CorruptValue)
  ));
  assert!(matches!(
    TableMeta::decode_with_ext(&reserved_raw),
    Err(Error::CorruptValue)
  ));

  // Zero-field TxIdWatermark node (empty struct frame [0, 0]) must be rejected.
  assert!(matches!(
    TxIdWatermark::decode(&[0, 0]),
    Err(Error::CorruptValue)
  ));

  // ObjHeader validates magic, format_ver, incompat_flags, hdr_crc, and payload_crc.
  let valid_hdr = ObjHeader::new(7, 19);
  assert_eq!(valid_hdr.format_ver, OBJ_HEADER_FORMAT_VER);
  let mut bad_magic = valid_hdr.encode();
  assert_eq!(&bad_magic[..4], &OBJ_HEADER_MAGIC);
  bad_magic[0] = b'X';
  assert!(matches!(
    ObjHeader::decode(&bad_magic),
    Err(Error::CorruptValue)
  ));

  let mut bad_incompat = valid_hdr;
  bad_incompat.incompat_flags = 1;
  assert!(matches!(
    ObjHeader::decode(&bad_incompat.encode()),
    Err(Error::CorruptValue)
  ));

  let mut bad_ver = valid_hdr;
  bad_ver.format_ver = OBJ_HEADER_FORMAT_VER + 1;
  assert!(matches!(
    ObjHeader::decode(&bad_ver.encode()),
    Err(Error::CorruptValue)
  ));
  Ok(())
}
