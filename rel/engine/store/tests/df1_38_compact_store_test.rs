//! `DF1_38` compact store codec tests for the binary `macaddr`, `macaddr8`,
//! `bit`/`varbit`, `tsvector` and `tsquery` datums.
//!
//! Row v2, the schema-dense table store and the `anydb_spi_rel` bridge must
//! agree on one wire contract: validated binary payloads with no `text`
//! fallback, so legacy text bytes and malformed headers reject as corrupt rows.

use core::cmp::Ordering;
use std::error;

use anydb_base::{
  ColId, DatabaseId, Datum, OrgId, OwnedBit, OwnedDatum, OwnedTsQuery, OwnedTsVector, RoleId,
  SchemaId, TableId, TierPolicy,
};
use anydb_catalog::{ColumnMeta, FIRST_NORMAL_TXID, FIRST_USER_OID, ReplicaIdentity, TableMeta};
use anydb_index::Handle;
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore};
use anydb_spi_rel::{RelErr, try_encode_spi_key_col};
use anydb_spi_type::{KeyspaceId, SqlType};
use anydb_store::{
  DecodedCell, Error, SqlTxn, SqlTxnCfg, TableStore, decode_canonical_row, decode_row,
  decode_spi_row, decode_v2_col_borrowed, encode_row, encode_spi_row, encode_v2_col,
  fixed_col_width,
};
use anydb_tuple::{
  RowFieldLen, RowKeyAad, encode_row_layout_reserved, encode_row_layout_xmin_reserved,
  row_header_len,
};
use hio::MockRuntime;

type TestError = Box<dyn error::Error>;
type TestResult = Result<(), TestError>;

/// Six-byte IEEE 802 MAC address payload.
const MAC: [u8; 6] = [0x08, 0x00, 0x2b, 0x01, 0x02, 0x03];
/// Eight-byte extended MAC address payload.
const MAC8: [u8; 8] = [0x08, 0x00, 0x2b, 0x01, 0x02, 0x03, 0x04, 0x05];
/// Legacy text spelling of [`MAC`], must never decode again.
const LEGACY_MAC_TEXT: &[u8] = b"08:00:2b:01:02:03";

fn test_aad() -> RowKeyAad<'static> {
  RowKeyAad::new(
    KeyspaceId::default(),
    b"t\x80\x00\x00\x00\x00\x00\x04\x00_r\x01",
  )
}

/// One validated `tsvector` wire buffer: one lexeme ("cat") at position one.
fn sample_tsvector() -> Vec<u8> {
  vec![1, 0x03, b'c', b'a', b't', 1, 4]
}

/// One validated `tsquery` wire buffer: a single `cat` lexeme node.
fn sample_tsquery() -> Vec<u8> {
  vec![0x01, 3, b'c', b'a', b't']
}

fn owned_bit(bit_cnt: u64, packed: &[u8]) -> Result<OwnedBit, TestError> {
  Ok(OwnedBit::from_bits(bit_cnt, packed)?)
}

fn owned_tsvector() -> Result<OwnedTsVector, TestError> {
  Ok(OwnedTsVector::from_wire(
    sample_tsvector().into_boxed_slice(),
  )?)
}

fn owned_tsquery() -> Result<OwnedTsQuery, TestError> {
  Ok(OwnedTsQuery::from_wire(
    sample_tsquery().into_boxed_slice(),
  )?)
}

fn table_meta(column_li: Vec<ColumnMeta>) -> TableMeta {
  TableMeta {
    org_id: OrgId::new(1),
    db_id: DatabaseId::new(2),
    schema_id: SchemaId::new(3),
    table_id: TableId::new(4),
    name: "t".into(),
    pg_oid: FIRST_USER_OID,
    phys_table_id: 4096,
    temporary: false,
    unlogged: false,
    replica_identity: ReplicaIdentity::Default,
    replica_identity_index_id: None,
    relallfrozen: 0,
    table_version: 1,
    identity_col: None,
    column_li,
    constraint_li: Vec::new(),
    foreign_key_li: Vec::new(),
    index_li: Vec::new(),
    tier_policy: TierPolicy::HOT_ONLY,
    rls: false,
    force_rls: false,
    owner: RoleId::new(1),
  }
}

/// Table descriptor covering the five compact types across six columns.
fn typed_meta() -> TableMeta {
  table_meta(vec![
    ColumnMeta::new(ColId::new(1), "mac", SqlType::MacAddr),
    ColumnMeta::new(ColId::new(2), "mac8", SqlType::MacAddr8),
    ColumnMeta::new(ColId::new(3), "b", SqlType::Bit),
    ColumnMeta::new(ColId::new(4), "vb", SqlType::VarBit),
    ColumnMeta::new(ColId::new(5), "tsv", SqlType::TsVector),
    ColumnMeta::new(ColId::new(6), "tsq", SqlType::TsQuery),
  ])
}

fn typed_row() -> Result<Vec<(ColId, OwnedDatum)>, TestError> {
  Ok(vec![
    (ColId::new(1), OwnedDatum::MacAddr(MAC)),
    (ColId::new(2), OwnedDatum::MacAddr8(MAC8)),
    (
      ColId::new(3),
      OwnedDatum::Bit(owned_bit(10, &[0xab, 0xc0])?),
    ),
    (ColId::new(4), OwnedDatum::Bit(owned_bit(64, &[0xaa; 8])?)),
    (ColId::new(5), OwnedDatum::TsVector(owned_tsvector()?)),
    (ColId::new(6), OwnedDatum::TsQuery(owned_tsquery()?)),
  ])
}

/// Decodes `payload` through the borrowed path, proving the cell is a borrowed
/// compact datum of the expected shape and returning its wire bytes.
fn borrowed_cell(payload: &[u8], pg_type: SqlType) -> Result<(String, Vec<u8>), TestError> {
  let column = ColumnMeta::new(ColId::new(1), "v", pg_type);
  let (label, bytes) = match decode_v2_col_borrowed(payload, &column)? {
    DecodedCell::Borrowed(Datum::MacAddr(value)) => ("macaddr", value.to_vec()),
    DecodedCell::Borrowed(Datum::MacAddr8(value)) => ("macaddr8", value.to_vec()),
    DecodedCell::Borrowed(Datum::Bit(value)) => ("bit", value.as_bytes().to_vec()),
    DecodedCell::Borrowed(Datum::TsVector(value)) => ("tsvector", value.as_bytes().to_vec()),
    DecodedCell::Borrowed(Datum::TsQuery(value)) => ("tsquery", value.as_bytes().to_vec()),
    other => return Err(format!("unexpected borrowed cell: {other:?}").into()),
  };
  Ok((label.to_owned(), bytes))
}

/// Schema-dense table used by the `TableStore` KV roundtrip.
fn store_meta() -> TableMeta {
  table_meta(vec![
    ColumnMeta::new(ColId::new(1), "id", SqlType::Int8),
    ColumnMeta::new(ColId::new(2), "mac", SqlType::MacAddr),
    ColumnMeta::new(ColId::new(3), "mac8", SqlType::MacAddr8),
    ColumnMeta::new(ColId::new(4), "b", SqlType::Bit),
    ColumnMeta::new(ColId::new(5), "vb", SqlType::VarBit),
    ColumnMeta::new(ColId::new(6), "tsv", SqlType::TsVector),
    ColumnMeta::new(ColId::new(7), "tsq", SqlType::TsQuery),
  ])
}

fn store_row() -> Result<Vec<(ColId, OwnedDatum)>, TestError> {
  Ok(vec![
    (ColId::new(1), OwnedDatum::Int8(1)),
    (ColId::new(2), OwnedDatum::MacAddr(MAC)),
    (ColId::new(3), OwnedDatum::MacAddr8(MAC8)),
    (
      ColId::new(4),
      OwnedDatum::Bit(owned_bit(10, &[0xab, 0xc0])?),
    ),
    (ColId::new(5), OwnedDatum::Bit(owned_bit(64, &[0xaa; 8])?)),
    (ColId::new(6), OwnedDatum::TsVector(owned_tsvector()?)),
    (ColId::new(7), OwnedDatum::TsQuery(owned_tsquery()?)),
  ])
}

async fn begin(
  cluster: &MockKvCluster,
  cfg: SqlTxnCfg,
) -> Result<SqlTxn<ScopedMemKvStore>, TestError> {
  let kv = cluster.scoped_by_name("anydb")?;
  let cfg = cfg.with_keyspace_id(kv.codec().id());
  let mut txn = SqlTxn::begin(kv, cfg).await?;
  txn.set_write_xid(FIRST_NORMAL_TXID)?;
  Ok(txn)
}

/// Single-column descriptor for the corrupt payload rejection matrix.
fn single_col_meta(pg_type: SqlType) -> TableMeta {
  table_meta(vec![ColumnMeta::new(ColId::new(1), "v", pg_type)])
}

/// Plain tail-less one-column row carrying `payload` verbatim.
fn plain_one_col_row(payload: &[u8]) -> Result<Vec<u8>, TestError> {
  let field_li = [RowFieldLen::new(1, Some(payload.len()))];
  let head = row_header_len(1, 0, false);
  let mut buf = vec![0_u8; head];
  buf.extend_from_slice(payload);
  encode_row_layout_reserved(&field_li, &mut buf, head)?;
  Ok(buf)
}

/// Checksummed one-column row carrying `payload` verbatim.
fn persistent_one_col_row(payload: &[u8], aad: RowKeyAad<'_>) -> Result<Vec<u8>, TestError> {
  let field_li = [RowFieldLen::new(1, Some(payload.len()))];
  let head = row_header_len(1, 0, false);
  let mut buf = vec![0_u8; head];
  buf.extend_from_slice(payload);
  encode_row_layout_xmin_reserved(&field_li, &mut buf, head, 7, aad)?;
  Ok(buf)
}

/// Asserts that `payload` is rejected as `Error::CorruptRow` by the canonical
/// row decoder, the checksummed row decoder and the borrowed column decoder.
fn assert_payload_rejected(payload: &[u8], pg_type: SqlType) -> Result<usize, TestError> {
  let meta = single_col_meta(pg_type);
  let projection = [ColId::new(1)];

  let plain = plain_one_col_row(payload)?;
  match decode_canonical_row(&plain, &projection, &meta) {
    Err(Error::CorruptRow(_)) => {}
    Err(other) => return Err(format!("unexpected canonical decode error: {other:?}").into()),
    Ok(_) => return Err("canonical row accepted a corrupt payload".into()),
  }

  let aad = test_aad();
  let persistent = persistent_one_col_row(payload, aad)?;
  match decode_row(&persistent, &projection, &meta, aad) {
    Err(Error::CorruptRow(_)) => {}
    Err(other) => return Err(format!("unexpected persistent decode error: {other:?}").into()),
    Ok(_) => return Err("persistent row accepted a corrupt payload".into()),
  }

  let column = ColumnMeta::new(ColId::new(1), "v", pg_type);
  match decode_v2_col_borrowed(payload, &column) {
    Err(Error::CorruptRow(_)) => {}
    Err(other) => return Err(format!("unexpected borrowed decode error: {other:?}").into()),
    Ok(cell) => {
      return Err(format!("borrowed decode accepted a corrupt payload: {cell:?}").into());
    }
  }
  Ok(3)
}

#[test]
fn compact_types_roundtrip_row_v2_and_borrowed_decode() -> TestResult {
  let meta = typed_meta();
  let row = typed_row()?;
  let aad = test_aad();
  let projection: Vec<ColId> = (1..=6).map(ColId::new).collect();
  let raw = encode_row(&row, aad)?;
  assert_eq!(decode_row(&raw, &projection, &meta, aad)?, row);

  // Fixed widths feed the schema-dense layout; the rest stay variable-length.
  assert_eq!(fixed_col_width(SqlType::MacAddr), Some(6));
  assert_eq!(fixed_col_width(SqlType::MacAddr8), Some(8));
  assert_eq!(fixed_col_width(SqlType::Bit), None);
  assert_eq!(fixed_col_width(SqlType::VarBit), None);
  assert_eq!(fixed_col_width(SqlType::TsVector), None);
  assert_eq!(fixed_col_width(SqlType::TsQuery), None);

  // Borrowed decoding yields validated binary datums, never text.
  let mut mac_buf = Vec::new();
  encode_v2_col(&OwnedDatum::MacAddr(MAC), &mut mac_buf)?;
  assert_eq!(
    borrowed_cell(&mac_buf, SqlType::MacAddr)?,
    ("macaddr".to_owned(), MAC.to_vec())
  );

  let mut mac8_buf = Vec::new();
  encode_v2_col(&OwnedDatum::MacAddr8(MAC8), &mut mac8_buf)?;
  assert_eq!(
    borrowed_cell(&mac8_buf, SqlType::MacAddr8)?,
    ("macaddr8".to_owned(), MAC8.to_vec())
  );

  let bit10 = owned_bit(10, &[0xab, 0xc0])?;
  let mut bit_buf = Vec::new();
  encode_v2_col(&OwnedDatum::Bit(bit10.clone()), &mut bit_buf)?;
  assert_eq!(
    borrowed_cell(&bit_buf, SqlType::Bit)?,
    ("bit".to_owned(), bit10.as_bytes().to_vec())
  );

  let bit64 = owned_bit(64, &[0xaa; 8])?;
  let mut varbit_buf = Vec::new();
  encode_v2_col(&OwnedDatum::Bit(bit64.clone()), &mut varbit_buf)?;
  assert_eq!(
    borrowed_cell(&varbit_buf, SqlType::VarBit)?,
    ("bit".to_owned(), bit64.as_bytes().to_vec())
  );

  let tsv_buf = sample_tsvector();
  assert_eq!(
    borrowed_cell(&tsv_buf, SqlType::TsVector)?,
    ("tsvector".to_owned(), tsv_buf.clone())
  );

  let tsq_buf = sample_tsquery();
  assert_eq!(
    borrowed_cell(&tsq_buf, SqlType::TsQuery)?,
    ("tsquery".to_owned(), tsq_buf.clone())
  );
  Ok(())
}

#[test]
fn encode_v2_col_compact_binary_sizes() -> TestResult {
  let mut mac_out = Vec::new();
  encode_v2_col(&OwnedDatum::MacAddr(MAC), &mut mac_out)?;
  assert_eq!(mac_out.len(), 6);
  assert_eq!(mac_out.as_slice(), MAC.as_slice());

  let mut mac8_out = Vec::new();
  encode_v2_col(&OwnedDatum::MacAddr8(MAC8), &mut mac8_out)?;
  assert_eq!(mac8_out.len(), 8);
  assert_eq!(mac8_out.as_slice(), MAC8.as_slice());

  // `bit(64)` is one canonical varint header byte plus eight packed bytes.
  let bit64 = owned_bit(64, &[0xaa; 8])?;
  let mut bit_out = Vec::new();
  encode_v2_col(&OwnedDatum::Bit(bit64.clone()), &mut bit_out)?;
  assert!(bit_out.len() <= 10);
  assert_eq!(bit_out.len(), 9);
  assert_eq!(
    bit_out.first().copied(),
    Some(0x40),
    "bit(64) header must be the single-byte varint 64"
  );
  assert_eq!(bit_out.as_slice(), bit64.as_bytes());

  let tsv = owned_tsvector()?;
  let mut tsv_out = Vec::new();
  encode_v2_col(&OwnedDatum::TsVector(tsv.clone()), &mut tsv_out)?;
  assert_eq!(tsv_out.as_slice(), tsv.as_bytes());

  let tsq = owned_tsquery()?;
  let mut tsq_out = Vec::new();
  encode_v2_col(&OwnedDatum::TsQuery(tsq.clone()), &mut tsq_out)?;
  assert_eq!(tsq_out.as_slice(), tsq.as_bytes());
  Ok(())
}

#[test]
fn compact_types_roundtrip_through_table_store_kv() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = MockKvCluster::new();
    let meta = store_meta();
    let store = TableStore::new(meta, ColId::new(1))?;
    let handle = Handle::Int(1);
    let value_li = store_row()?;
    let projection = store.full_projection();

    let mut writer = begin(&cluster, SqlTxnCfg::new()).await?;
    store.insert(&mut writer, &handle, &value_li)?;
    writer.commit().await?;

    let mut reader = begin(&cluster, SqlTxnCfg::new()).await?;
    let fetched = store
      .get(&mut reader, &handle, &projection)
      .await?
      .ok_or("missing stored compact row")?;
    assert_eq!(fetched, value_li);
    Ok(())
  }))
}

#[test]
fn corrupt_compact_payloads_and_legacy_text_are_rejected() -> TestResult {
  let mut decoder_checks = 0_usize;
  for payload in [
    vec![0x08, 0x00, 0x2b, 0x01, 0x02],
    vec![0x08, 0x00, 0x2b, 0x01, 0x02, 0x03, 0x04],
    LEGACY_MAC_TEXT.to_vec(),
    Vec::new(),
  ] {
    decoder_checks += assert_payload_rejected(&payload, SqlType::MacAddr)?;
  }

  for payload in [
    vec![0x08, 0x00, 0x2b, 0x01, 0x02, 0x03, 0x04],
    vec![0x08, 0x00, 0x2b, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06],
    LEGACY_MAC_TEXT.to_vec(),
    Vec::new(),
  ] {
    decoder_checks += assert_payload_rejected(&payload, SqlType::MacAddr8)?;
  }

  // Missing header, non-canonical varint, truncated payload, wrong payload
  // length, non-zero trailing padding and legacy `"1010"` text bytes.
  let bad_bits = [
    Vec::new(),
    vec![0x80, 0x00],
    vec![0x40],
    vec![0x08, 0x01, 0x02],
    vec![0x02, 0x41],
    b"1010".to_vec(),
  ];
  for payload in &bad_bits {
    decoder_checks += assert_payload_rejected(payload, SqlType::Bit)?;
    decoder_checks += assert_payload_rejected(payload, SqlType::VarBit)?;
  }

  for payload in [
    Vec::new(),
    vec![1, 0x03, b'c'],
    vec![1, 0x01, 0xff],
    b"cat".to_vec(),
  ] {
    decoder_checks += assert_payload_rejected(&payload, SqlType::TsVector)?;
  }

  for payload in [Vec::new(), vec![0xfe], vec![0x01, 3, b'c'], b"cat".to_vec()] {
    decoder_checks += assert_payload_rejected(&payload, SqlType::TsQuery)?;
  }
  assert_eq!(decoder_checks, 28 * 3);
  Ok(())
}

#[test]
fn spi_bridge_row_roundtrip_and_key_order_parity() -> TestResult {
  use anydb_spi_type::{
    BitRef as SpiBitRef, Datum as SpiDatum, OwnedBit as SpiOwnedBit, OwnedDatum as SpiOwnedDatum,
    OwnedTsQuery as SpiOwnedTsQuery, OwnedTsVector as SpiOwnedTsVector,
    TsQueryRef as SpiTsQueryRef, TsVectorRef as SpiTsVectorRef, bit_cmp as spi_bit_cmp,
  };

  let col_li = vec![
    (ColId::new(1), SpiOwnedDatum::MacAddr(MAC)),
    (ColId::new(2), SpiOwnedDatum::MacAddr8(MAC8)),
    (
      ColId::new(3),
      SpiOwnedDatum::Bit(SpiOwnedBit::from_bits(10, &[0xab, 0xc0])?),
    ),
    (
      ColId::new(4),
      SpiOwnedDatum::Bit(SpiOwnedBit::from_bits(64, &[0x5a; 8])?),
    ),
    (
      ColId::new(5),
      SpiOwnedDatum::TsVector(SpiOwnedTsVector::from_wire(
        sample_tsvector().into_boxed_slice(),
      )?),
    ),
    (
      ColId::new(6),
      SpiOwnedDatum::TsQuery(SpiOwnedTsQuery::from_wire(
        sample_tsquery().into_boxed_slice(),
      )?),
    ),
  ];
  let raw = encode_spi_row(&col_li)?;
  assert_eq!(decode_spi_row(&raw)?, col_li);

  // `macaddr` and `macaddr8` keys keep unsigned bytewise order.
  let mut mac_lo = Vec::new();
  let mut mac_hi = Vec::new();
  try_encode_spi_key_col(&[SpiDatum::MacAddr([0, 0, 0, 0, 0, 1])], &mut mac_lo)?;
  try_encode_spi_key_col(&[SpiDatum::MacAddr([0, 0, 0, 0, 1, 0])], &mut mac_hi)?;
  assert!(mac_lo < mac_hi);

  let mut mac8_lo = Vec::new();
  let mut mac8_hi = Vec::new();
  try_encode_spi_key_col(
    &[SpiDatum::MacAddr8([1, 2, 3, 4, 5, 6, 7, 8])],
    &mut mac8_lo,
  )?;
  try_encode_spi_key_col(
    &[SpiDatum::MacAddr8([1, 2, 3, 4, 5, 6, 7, 9])],
    &mut mac8_hi,
  )?;
  assert!(mac8_lo < mac8_hi);

  // `bit` keys reproduce the exact PostgreSQL `bitcmp` order.
  let ordered_bits: [(u64, &[u8]); 9] = [
    (0, &[]),
    (2, &[0x40]),
    (3, &[0x40]),
    (8, &[0x40]),
    (9, &[0x40, 0x00]),
    (9, &[0x40, 0x80]),
    (8, &[0x41]),
    (3, &[0x60]),
    (1, &[0x80]),
  ];
  let mut encoded: Vec<(Vec<u8>, Vec<u8>)> = Vec::with_capacity(ordered_bits.len());
  for (bit_cnt, packed) in ordered_bits {
    let wire = SpiOwnedBit::from_bits(bit_cnt, packed)?.as_bytes().to_vec();
    let view = SpiBitRef::from_wire(&wire)?;
    let mut key = Vec::new();
    try_encode_spi_key_col(&[SpiDatum::Bit(view)], &mut key)?;
    encoded.push((wire, key));
  }
  for pair in encoded.windows(2) {
    let left = SpiBitRef::from_wire(&pair[0].0)?;
    let right = SpiBitRef::from_wire(&pair[1].0)?;
    assert_eq!(spi_bit_cmp(left, right), Ordering::Less);
    assert!(pair[0].1 < pair[1].1);
  }

  // Full-text values have no order-preserving B-tree key form.
  let tsv_wire = sample_tsvector();
  let tsq_wire = sample_tsquery();
  assert!(matches!(
    try_encode_spi_key_col(
      &[SpiDatum::TsVector(SpiTsVectorRef::from_wire(&tsv_wire)?)],
      &mut Vec::new()
    ),
    Err(RelErr::TypeMismatch(_))
  ));
  assert!(matches!(
    try_encode_spi_key_col(
      &[SpiDatum::TsQuery(SpiTsQueryRef::from_wire(&tsq_wire)?)],
      &mut Vec::new()
    ),
    Err(RelErr::TypeMismatch(_))
  ));
  Ok(())
}
