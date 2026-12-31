//! Catalog table-range bound, lease owner-kind tag, vector finiteness and
//! strict trailing-byte checks for `r18s3`.

use core::num::NonZeroU32;
use std::error;

use anydb_base::{
  ColId, DatabaseId, EnvelopeWriter, IndexId, KeyBound, LeaseOwnerId, NodeId, OrgId, OwnedDatum,
  RoleId, SchemaId, TableId, TierPolicy, TimeoutCeiling, encode_datum, tlv_critical,
};
use anydb_catalog::{
  ADVISORY_LOCK_LEN, AdvisoryKind, AdvisoryLock, ColumnMeta, ConstraintKind, ConstraintMeta,
  DatabaseMeta, Error, FIRST_USER_OID, IndexMeta, LeaseOwnerKind, MetaObject, OBJ_HEADER_LEN,
  ObjHeader, PgTableExt, ReplicaIdentity, SchemaDiff, SchemaDiffKind, TABLE_LOCK_HOLDER_LEN,
  TableExt, TableExtList, TableLockHolder, TableMeta, advisory_owner_raw, decode_column,
  decode_index, encode_column, encode_index, table_boundary, table_range, wire,
};
use anydb_spi_type::SqlType;

type TestResult = Result<(), Box<dyn error::Error>>;

/// Appends one trailing dirty byte onto an encoded `icode` catalog value.
fn append_dirty_body_byte(
  raw: &[u8],
  _prefix_len: usize,
) -> Result<Vec<u8>, Box<dyn error::Error>> {
  let mut out = raw.to_vec();
  out.push(0xAA);
  Ok(out)
}

fn sample_table(default_val: Option<OwnedDatum>) -> TableMeta {
  let mut column = ColumnMeta::new(ColId::new(1), "v", SqlType::Vector);
  column.default_val = default_val;
  TableMeta {
    org_id: OrgId::new(1),
    db_id: DatabaseId::new(2),
    schema_id: SchemaId::new(3),
    table_id: TableId::new(4),
    name: "tbl".into(),
    pg_oid: 20_000,
    phys_table_id: 4096,
    temporary: false,
    unlogged: false,
    replica_identity: ReplicaIdentity::Default,
    replica_identity_index_id: None,
    relallfrozen: 0,
    table_version: 1,
    identity_col: None,
    column_li: vec![column],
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
fn table_range_max_closes_at_excluded_u() {
  let range = table_range(i64::MAX);
  assert_eq!(range.begin, KeyBound::Included(table_boundary(i64::MAX)));
  assert_eq!(range.end, KeyBound::Excluded(vec![b'u']));

  let normal = table_range(4096);
  assert_eq!(normal.begin, KeyBound::Included(table_boundary(4096)));
  assert_eq!(normal.end, KeyBound::Excluded(table_boundary(4097)));
}

#[test]
fn advisory_lock_owner_kind_ignores_trailing_zero_bytes() -> TestResult {
  let node_id = NodeId::new(0x0001_0002_0003_0004).ok_or("valid node id")?;
  let mut zero_tail_opaque = advisory_owner_raw(node_id, 7).get();
  zero_tail_opaque[12..].fill(0);
  let opaque = AdvisoryLock {
    owner_id: LeaseOwnerId::new(zero_tail_opaque),
    owner_kind: LeaseOwnerKind::Opaque,
    expire_ts_ms: 99,
    kind: AdvisoryKind::Big,
    lock_id: 11,
  };
  let encoded_opaque = opaque.encode();
  assert_eq!(encoded_opaque.len(), ADVISORY_LOCK_LEN);
  let decoded_opaque = AdvisoryLock::decode(&encoded_opaque)?;
  assert_eq!(decoded_opaque.owner_kind, LeaseOwnerKind::Opaque);
  assert_eq!(decoded_opaque.node_id(), None);

  let mut nonzero_tail_node = advisory_owner_raw(node_id, 7).get();
  nonzero_tail_node[12..].copy_from_slice(&[0xAA, 0xBB, 0xCC, 0xDD]);
  let node_lock = AdvisoryLock {
    owner_id: LeaseOwnerId::new(nonzero_tail_node),
    owner_kind: LeaseOwnerKind::Node,
    expire_ts_ms: 99,
    kind: AdvisoryKind::Pair,
    lock_id: 22,
  };
  let decoded_node = AdvisoryLock::decode(&node_lock.encode())?;
  assert_eq!(decoded_node.owner_kind, LeaseOwnerKind::Node);
  assert_eq!(decoded_node.node_id(), Some(node_id));

  let mut bad = node_lock.encode();
  bad[ADVISORY_LOCK_LEN - 1] = 2;
  assert!(matches!(
    AdvisoryLock::decode(&bad),
    Err(Error::CorruptValue)
  ));
  Ok(())
}

#[test]
fn table_lock_holder_owner_kind_ignores_trailing_zero_bytes_and_rejects_v2() -> TestResult {
  let node_id = NodeId::new(42).ok_or("valid node id")?;
  let opaque = TableLockHolder {
    owner_id: advisory_owner_raw(node_id, 3),
    owner_kind: LeaseOwnerKind::Opaque,
    mode: 7,
    epoch: 55,
  };
  assert_eq!(opaque.encode().len(), TABLE_LOCK_HOLDER_LEN);
  assert_eq!(TableLockHolder::decode(&opaque.encode())?.node_id(), None);

  let mut nonzero_tail = advisory_owner_raw(node_id, 3).get();
  nonzero_tail[12..].copy_from_slice(&[1, 2, 3, 4]);
  let node_holder = TableLockHolder {
    owner_id: LeaseOwnerId::new(nonzero_tail),
    owner_kind: LeaseOwnerKind::Node,
    mode: 2,
    epoch: 66,
  };
  let decoded = TableLockHolder::decode(&node_holder.encode())?;
  assert_eq!(decoded.node_id(), Some(node_id));

  // Previous 26-byte v2 format without owner_kind tag must be rejected.
  let mut v2 = [0_u8; 26];
  v2[17] = 2;
  assert!(matches!(
    TableLockHolder::decode(&v2),
    Err(Error::CorruptValue)
  ));
  Ok(())
}

#[test]
fn catalog_rejects_non_finite_vector_on_encode_and_decode() -> TestResult {
  for bad in [f32::NAN, f32::INFINITY, f32::NEG_INFINITY] {
    let bad_table = sample_table(Some(OwnedDatum::Vector(vec![1.0_f32, bad])));
    assert!(matches!(bad_table.encode(1), Err(Error::CorruptValue)));

    let good_table = sample_table(Some(OwnedDatum::Vector(vec![1.0_f32, 2.0_f32])));
    let mut raw = good_table.encode(1)?;
    let needle = 2.0_f32.to_le_bytes();
    let pos = raw
      .windows(4)
      .position(|window| window == needle)
      .ok_or("vector element bytes missing")?;
    raw[pos..pos + 4].copy_from_slice(&bad.to_le_bytes());
    assert!(matches!(TableMeta::decode(&raw), Err(Error::CorruptValue)));
  }
  Ok(())
}

#[test]
fn catalog_value_decoders_reject_trailing_body_byte() -> TestResult {
  let db = DatabaseMeta {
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
    max_conn: 100,
    is_template: false,
    allow_connections: true,
    phys_extent_li: Vec::new(),
    phys_alloc_cursor: 0,
  };
  let db_raw = db.encode()?;
  assert_eq!(DatabaseMeta::decode(&db_raw)?, db);
  assert!(matches!(
    DatabaseMeta::decode(&append_dirty_body_byte(&db_raw, 0)?),
    Err(Error::CorruptValue)
  ));

  let obj = MetaObject {
    org_id: OrgId::new(1),
    db_id: DatabaseId::new(2),
    schema_id: SchemaId::new(3),
    object_id: 9,
    name: "v1".into(),
    pg_oid: 20_001,
    version: 1,
    payload: vec![1, 2, 3],
  };
  let obj_raw = obj.encode()?;
  assert_eq!(MetaObject::decode(&obj_raw)?, obj);
  assert!(matches!(
    MetaObject::decode(&append_dirty_body_byte(&obj_raw, 0)?),
    Err(Error::CorruptValue)
  ));

  let tbl = sample_table(Some(OwnedDatum::Int2(-12)));
  let tbl_raw = tbl.encode(1)?;
  assert_eq!(TableMeta::decode(&tbl_raw)?, tbl);
  assert!(matches!(
    TableMeta::decode(&append_dirty_body_byte(&tbl_raw, OBJ_HEADER_LEN)?),
    Err(Error::CorruptValue)
  ));

  let diff = SchemaDiff {
    version: 7,
    kind: SchemaDiffKind::Alter,
    org_id: OrgId::new(1),
    db_id: DatabaseId::new(2),
    schema_id: SchemaId::new(3),
    old_schema_id: None,
    table_id: TableId::new(4),
    old_table_id: None,
    payload: vec![9, 8],
  };
  let diff_raw = diff.encode()?;
  assert_eq!(SchemaDiff::decode(&diff_raw)?, diff);
  assert!(matches!(
    SchemaDiff::decode(&append_dirty_body_byte(&diff_raw, 0)?),
    Err(Error::CorruptValue)
  ));
  Ok(())
}

#[test]
fn table_default_uses_exact_anydb_base_datum_bytes() -> TestResult {
  let datum = OwnedDatum::Int2(-123);
  let mut expected = Vec::new();
  encode_datum(datum.as_datum(), &mut expected)?;

  let raw = sample_table(Some(datum.clone())).encode(1)?;
  assert!(raw.windows(expected.len()).any(|window| window == expected));
  let decoded = TableMeta::decode(&raw)?;
  assert_eq!(decoded.column_li[0].default_val, Some(datum));
  Ok(())
}

fn build_column_layout_table(
  col_ids: &[u32],
  index_ids: &[u64],
) -> Result<TableMeta, Box<dyn error::Error>> {
  let mut column_li = Vec::with_capacity(col_ids.len());
  for (slot, &id) in col_ids.iter().enumerate() {
    let mut col = if slot == 2 {
      let mut enum_col = ColumnMeta::new(ColId::new(id), &format!("c_{id}"), SqlType::Text);
      enum_col.enum_type_oid = Some(40_000 + id);
      enum_col
    } else if slot == 4 {
      let mut num_col = ColumnMeta::new(ColId::new(id), &format!("c_{id}"), SqlType::Numeric);
      num_col.has_non_finite_numeric = true;
      num_col.default_val = Some(OwnedDatum::Int8(i64::from(id)));
      num_col
    } else {
      ColumnMeta::new(ColId::new(id), &format!("c_{id}"), SqlType::Int8)
    };
    if slot == 0 {
      col.not_null = true;
    }
    column_li.push(col);
  }
  let pk_col = ColId::new(col_ids[0]);
  let pk = ConstraintMeta {
    name: "pk".into(),
    pg_oid: NonZeroU32::new(FIRST_USER_OID).ok_or("non-zero pk oid")?,
    kind: ConstraintKind::PrimaryKey,
    conenforced: true,
    convalidated: true,
    conperiod: false,
    col_li: vec![pk_col],
    expr_raw: None,
  };
  let index_li = index_ids
    .iter()
    .map(|&idx_id| -> Result<IndexMeta, Box<dyn error::Error>> {
      let oid_offset = u32::try_from(idx_id)?;
      Ok(IndexMeta::new(
        IndexId::new(idx_id),
        &format!("idx_{idx_id}"),
        FIRST_USER_OID + oid_offset,
        vec![pk_col],
      ))
    })
    .collect::<Result<Vec<_>, _>>()?;
  Ok(TableMeta {
    org_id: OrgId::new(1),
    db_id: DatabaseId::new(2),
    schema_id: SchemaId::new(3),
    table_id: TableId::new(10),
    name: "layout_tbl".into(),
    pg_oid: FIRST_USER_OID + 1,
    phys_table_id: 4096,
    temporary: false,
    unlogged: false,
    replica_identity: ReplicaIdentity::Default,
    replica_identity_index_id: None,
    relallfrozen: 0,
    table_version: 9,
    identity_col: Some(pk_col),
    column_li,
    constraint_li: vec![pk],
    foreign_key_li: Vec::new(),
    index_li,
    tier_policy: TierPolicy::HOT_ONLY,
    rls: false,
    force_rls: false,
    owner: RoleId::new(1),
  })
}

#[test]
fn df1_34_dense_and_sparse_columns_preserve_order_missing_and_trailers() -> TestResult {
  const COL_COUNT: u32 = 16;
  let dense_ids: Vec<u32> = (1..=COL_COUNT).collect();
  let sparse_ids: Vec<u32> = (1..=COL_COUNT).map(|n| n * 2).collect();
  let dense = build_column_layout_table(&dense_ids, &[1, 2])?;
  let sparse = build_column_layout_table(&sparse_ids, &[3, 9])?;
  assert_eq!(dense.column_li.len(), sparse.column_li.len());

  let ext_li = TableExtList::new(vec![TableExt::Pg(PgTableExt {
    reloption_raw: b"fillfactor=85".to_vec(),
    toast_rel_id: 77,
  })]);

  let mut prev_dense_raw: Option<Vec<u8>> = None;
  let mut prev_sparse_raw: Option<Vec<u8>> = None;
  for _round in 0..3 {
    let dense_raw = dense.encode_with_ext(17, &ext_li)?;
    let sparse_raw = sparse.encode_with_ext(17, &ext_li)?;
    if let Some(prev) = &prev_dense_raw {
      assert_eq!(&dense_raw, prev);
    }
    if let Some(prev) = &prev_sparse_raw {
      assert_eq!(&sparse_raw, prev);
    }
    prev_dense_raw = Some(dense_raw.clone());
    prev_sparse_raw = Some(sparse_raw.clone());

    assert_eq!(TableMeta::decode_version(&dense_raw)?, 9);
    assert_eq!(TableMeta::decode_version(&sparse_raw)?, 9);

    let (dense_dec, dense_ext, dense_epoch) = TableMeta::decode_with_ext_epoch(&dense_raw)?;
    let (sparse_dec, sparse_ext, sparse_epoch) = TableMeta::decode_with_ext_epoch(&sparse_raw)?;
    assert_eq!(dense_epoch, 17);
    assert_eq!(sparse_epoch, 17);
    assert_eq!(dense_dec, dense);
    assert_eq!(sparse_dec, sparse);
    assert_eq!(dense_ext, ext_li);
    assert_eq!(sparse_ext, ext_li);

    let dense_order: Vec<u32> = dense_dec.column_li.iter().map(|c| c.col_id.get()).collect();
    let sparse_order: Vec<u32> = sparse_dec
      .column_li
      .iter()
      .map(|c| c.col_id.get())
      .collect();
    assert_eq!(dense_order, dense_ids);
    assert_eq!(sparse_order, sparse_ids);

    for slot in 0..usize::try_from(COL_COUNT)? {
      let d_col = dense_dec
        .column(ColId::new(dense_ids[slot]))
        .ok_or("dense column missing")?;
      let s_col = sparse_dec
        .column(ColId::new(sparse_ids[slot]))
        .ok_or("sparse column missing")?;
      assert_eq!(d_col.pg_type, s_col.pg_type);
      assert_eq!(d_col.has_non_finite_numeric, s_col.has_non_finite_numeric);
      assert_eq!(d_col.enum_type_oid.is_some(), s_col.enum_type_oid.is_some());
    }

    assert!(dense_dec.column(ColId::new(0)).is_none());
    assert!(dense_dec.column(ColId::new(COL_COUNT + 1)).is_none());
    assert!(sparse_dec.column(ColId::new(0)).is_none());
    for gap in (1..=COL_COUNT * 2 + 1).step_by(2) {
      assert!(sparse_dec.column(ColId::new(gap)).is_none());
    }
    assert_eq!(
      sparse_dec
        .index(IndexId::new(9))
        .ok_or("sparse index 9 missing")?
        .index_id,
      IndexId::new(9)
    );
    assert!(sparse_dec.index(IndexId::new(4)).is_none());

    // Trailing dirty byte must fail across table, column, and index decoders.
    for raw in [&dense_raw, &sparse_raw] {
      let dirty = append_dirty_body_byte(raw, OBJ_HEADER_LEN)?;
      assert!(matches!(
        TableMeta::decode(&dirty),
        Err(Error::CorruptValue)
      ));
      assert!(matches!(
        TableMeta::decode_with_ext(&dirty),
        Err(Error::CorruptValue)
      ));
      assert!(matches!(
        TableMeta::decode_with_ext_epoch(&dirty),
        Err(Error::CorruptValue)
      ));
    }

    let mut col_w = wire::Writer::with_capacity(64);
    encode_column(&mut col_w, &sparse_dec.column_li[2])?;
    let mut col_r = wire::Reader::new(&col_w.buf);
    assert_eq!(decode_column(&mut col_r)?, sparse_dec.column_li[2]);
    let dirty_col = append_dirty_body_byte(&col_w.buf, 0)?;
    let mut dirty_col_r = wire::Reader::new(&dirty_col);
    assert!(matches!(
      decode_column(&mut dirty_col_r),
      Err(Error::CorruptValue)
    ));

    let mut idx_w = wire::Writer::with_capacity(64);
    encode_index(&mut idx_w, &sparse_dec.index_li[1])?;
    let mut idx_r = wire::Reader::new(&idx_w.buf);
    assert_eq!(decode_index(&mut idx_r)?, sparse_dec.index_li[1]);
    let dirty_idx = append_dirty_body_byte(&idx_w.buf, 0)?;
    let mut dirty_idx_r = wire::Reader::new(&dirty_idx);
    assert!(matches!(
      decode_index(&mut dirty_idx_r),
      Err(Error::CorruptValue)
    ));
  }

  let mut missing_pk = sparse;
  missing_pk.constraint_li[0].col_li = vec![ColId::new(3)];
  let missing_pk_raw = missing_pk.encode(1)?;
  assert!(matches!(
    TableMeta::decode(&missing_pk_raw),
    Err(Error::InvalidTable { .. })
  ));
  Ok(())
}

#[test]
fn df1_34_legacy_envelope_descriptors_are_rejected() -> TestResult {
  let mut env = EnvelopeWriter::new(3, 0);
  env.tlv(tlv_critical(1), &[0x55; 512])?;
  let legacy_body = env.finish()?;

  let hdr = ObjHeader {
    table_version: 4,
    catalog_epoch: 12,
  }
  .encode();
  let mut legacy_table = Vec::with_capacity(hdr.len() + legacy_body.len());
  legacy_table.extend_from_slice(&hdr);
  legacy_table.extend_from_slice(&legacy_body);

  for _round in 0..3 {
    assert!(matches!(
      TableMeta::decode(&legacy_table),
      Err(Error::CorruptValue)
    ));
    assert!(matches!(
      TableMeta::decode_with_ext(&legacy_table),
      Err(Error::CorruptValue)
    ));
    assert!(matches!(
      TableMeta::decode_with_ext_epoch(&legacy_table),
      Err(Error::CorruptValue)
    ));
    assert!(matches!(
      DatabaseMeta::decode(&legacy_body),
      Err(Error::CorruptValue)
    ));
    assert!(matches!(
      MetaObject::decode(&legacy_body),
      Err(Error::CorruptValue)
    ));
    assert!(matches!(
      SchemaDiff::decode(&legacy_body),
      Err(Error::CorruptValue)
    ));
  }
  Ok(())
}
