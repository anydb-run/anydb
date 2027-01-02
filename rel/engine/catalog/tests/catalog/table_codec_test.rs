//! Header-only version decoding and corrupt constraint rejection.

use core::num::NonZeroU32;

use anydb_base::{ColId, DatabaseId, IndexId, OrgId, RoleId, SchemaId, TableId, TierPolicy};
use anydb_catalog::{
  ColumnMeta, ConstraintKind, ConstraintMeta, Error, FIRST_USER_OID, IndexMeta, OBJ_HEADER_LEN,
  ReplicaIdentity, Result, TableMeta, decode_index, encode_index, wire,
};
use anydb_spi_rel::IndexState;
use anydb_spi_type::SqlType;

/// Constraint OID chosen so its four little-endian bytes are distinct inside `icode`.
const CONSTRAINT_OID: u32 = 0x6A5B_3C1D;

fn meta() -> TableMeta {
  TableMeta {
    org_id: OrgId::new(1),
    db_id: DatabaseId::new(2),
    schema_id: SchemaId::new(3),
    table_id: TableId::new(4),
    name: "orders".into(),
    pg_oid: FIRST_USER_OID,
    phys_table_id: 5120,
    temporary: false,
    unlogged: false,
    replica_identity: ReplicaIdentity::Default,
    replica_identity_index_id: None,
    relallfrozen: 0,
    table_version: 7,
    identity_col: None,
    column_li: vec![ColumnMeta::new(ColId::new(1), "id", SqlType::Int8)],
    constraint_li: vec![ConstraintMeta {
      name: "orders_check".into(),
      pg_oid: NonZeroU32::new(CONSTRAINT_OID).expect("non-zero test OID"),
      kind: ConstraintKind::Check,
      conenforced: true,
      conperiod: false,
      convalidated: true,
      col_li: vec![ColId::new(1)],
      expr_raw: Some(b"id > 0".to_vec()),
    }],
    foreign_key_li: Vec::new(),
    index_li: Vec::new(),
    tier_policy: TierPolicy::HOT_ONLY,
    rls: false,
    force_rls: false,
    owner: RoleId::new(1),
  }
}

#[test]
fn version_decode_rejects_a_truncated_header() -> Result<()> {
  let raw = meta().encode(0)?;
  assert!(matches!(
    TableMeta::decode_version(&raw[..OBJ_HEADER_LEN - 1]),
    Err(Error::CorruptValue)
  ));
  Ok(())
}

#[test]
fn version_decode_rejects_empty_body() -> Result<()> {
  let raw = meta().encode(0)?;
  assert!(matches!(
    TableMeta::decode_version(&raw[..OBJ_HEADER_LEN]),
    Err(Error::CorruptValue)
  ));
  Ok(())
}

#[test]
fn version_decode_rejects_a_corrupt_body() -> Result<()> {
  let mut raw = meta().encode(0)?;
  for byte in raw.iter_mut().skip(OBJ_HEADER_LEN + 1) {
    *byte = 0xFF;
  }
  assert!(matches!(
    TableMeta::decode_version(&raw),
    Err(Error::CorruptValue)
  ));
  Ok(())
}

#[test]
fn constraint_decode_rejects_a_zero_oid() -> Result<()> {
  let mut raw = meta().encode(0)?;
  let needle = CONSTRAINT_OID.to_le_bytes();
  let offset = raw
    .windows(needle.len())
    .position(|window| window == needle)
    .expect("constraint OID must be stored");
  raw[offset..offset + needle.len()].fill(0);
  assert!(matches!(TableMeta::decode(&raw), Err(Error::CorruptValue)));
  Ok(())
}

#[test]
fn replica_identity_index_id_round_trips() -> Result<()> {
  let mut meta = meta();
  meta.replica_identity = ReplicaIdentity::Index;
  meta.replica_identity_index_id = Some(IndexId::new(42));
  let decoded = TableMeta::decode(&meta.encode(0)?)?;
  assert_eq!(decoded.replica_identity, ReplicaIdentity::Index);
  assert_eq!(decoded.replica_identity_index_id, Some(IndexId::new(42)));
  Ok(())
}

fn index_with_state(state: IndexState) -> IndexMeta {
  let mut index = IndexMeta::new(
    IndexId::new(7),
    "orders_idx",
    FIRST_USER_OID + 1,
    vec![ColId::new(1)],
  );
  index.state = state;
  index
}

fn encode_index_bytes(index: &IndexMeta) -> Result<Vec<u8>> {
  let mut writer = wire::Writer::with_capacity(64);
  encode_index(&mut writer, index)?;
  Ok(writer.buf)
}

#[test]
fn index_state_round_trips_and_rejects_unknown_discriminant() -> Result<()> {
  for state in [
    IndexState::Absent,
    IndexState::DeleteOnly,
    IndexState::WriteOnly,
    IndexState::WriteReorg,
    IndexState::Public,
  ] {
    let index = index_with_state(state);
    let raw = encode_index_bytes(&index)?;
    let mut reader = wire::Reader::new(&raw);
    let decoded = decode_index(&mut reader)?;
    assert_eq!(decoded, index);
    assert_eq!(decoded.state, state);
  }

  let absent = encode_index_bytes(&index_with_state(IndexState::Absent))?;
  let public = encode_index_bytes(&index_with_state(IndexState::Public))?;
  assert_eq!(absent.len(), public.len());
  let diff_offset_li: Vec<usize> = absent
    .iter()
    .zip(&public)
    .enumerate()
    .filter_map(|(offset, (left, right))| (left != right).then_some(offset))
    .collect();
  assert_eq!(diff_offset_li.len(), 1);
  let state_offset = diff_offset_li[0];
  for unknown in [5_u8, 0xFF] {
    let mut raw = public.clone();
    raw[state_offset] = unknown;
    let mut reader = wire::Reader::new(&raw);
    assert!(matches!(
      decode_index(&mut reader),
      Err(Error::CorruptValue)
    ));
  }
  Ok(())
}
