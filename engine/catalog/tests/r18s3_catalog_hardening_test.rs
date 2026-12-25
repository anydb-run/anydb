//! Catalog table-range bound, lease owner-kind tag, vector finiteness and
//! strict trailing-byte checks for `r18s3`.

use std::error;

use anydb_base::{
  ColId, DatabaseId, EnvelopeReader, EnvelopeWriter, KeyBound, LeaseOwnerId, NodeId, OrgId,
  OwnedDatum, RoleId, SchemaId, SqlType, TableId, TierPolicy, TimeoutCeiling, encode_datum,
  tlv_critical,
};
use anydb_catalog::{
  ADVISORY_LOCK_LEN, AdvisoryKind, AdvisoryLock, ColumnMeta, DatabaseMeta, Error, LeaseOwnerKind,
  MetaObject, OBJ_HEADER_LEN, ReplicaIdentity, SchemaDiff, SchemaDiffKind, TABLE_LOCK_HOLDER_LEN,
  TableLockHolder, TableMeta, advisory_owner_raw, table_boundary, table_range,
};

type TestResult = Result<(), Box<dyn error::Error>>;

/// Appends one trailing dirty byte inside the `TAG_VALUE_BODY` TLV item.
fn append_dirty_body_byte(raw: &[u8], prefix_len: usize) -> Result<Vec<u8>, Box<dyn error::Error>> {
  let (prefix, envelope_raw) = raw.split_at(prefix_len);
  let mut reader = EnvelopeReader::parse(envelope_raw)?;
  let ver = reader.version();
  let mut writer = EnvelopeWriter::new(ver, 0);
  while let Some(item) = reader.next_tlv(&[0])? {
    if item.id() == 0 {
      let mut body = item.payload().to_vec();
      body.push(0xAA);
      writer.tlv(tlv_critical(0), &body)?;
    } else {
      writer.tlv(item.tag(), item.payload())?;
    }
  }
  let sealed = writer.finish()?;
  let mut out = Vec::with_capacity(prefix.len() + sealed.len());
  out.extend_from_slice(prefix);
  out.extend_from_slice(&sealed);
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
