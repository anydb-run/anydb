//! Whole-frame CRC32, non-finite float bit coverage and single-pass projections.

use std::error;

use anydb_base::{
  ColId, DatabaseId, KeyspaceId, OrgId, OwnedDatum, RoleId, SchemaId, SqlDecimal, SqlType, TableId,
  TierPolicy,
};
use anydb_catalog::{ColumnMeta, FIRST_USER_OID, ReplicaIdentity, TableMeta};
use anydb_store::{
  RowDecodeCtx, RowKeyAad, decode_canonical_row, decode_row, decode_row_projected,
  decode_row_sparse, encode_canonical_row, encode_row, encode_row_xmin, parse_prepared_row,
};
use anydb_tuple::{Error as TupleError, RowV2, decode_v2_i64, encode_value_f64};
use crc32fast::Hasher;
use hipstr::LocalHipByt;
use jiff::Timestamp;

type TestResult = Result<(), Box<dyn error::Error>>;

fn test_aad() -> RowKeyAad<'static> {
  RowKeyAad::new(KeyspaceId::default(), b"t\x80\x00\x00\x00\x00\x00\x04\x00_r\x01")
}

fn decode_ctx(meta: &TableMeta) -> RowDecodeCtx<'_> {
  RowDecodeCtx {
    meta,
    col_slot_by_id: &[],
  }
}

fn frame_crc32(frame: &[u8], aad: RowKeyAad<'_>) -> u32 {
  let crc_pos = frame.len() - 8;
  let mut hasher = Hasher::new();
  hasher.update(&frame[..crc_pos]);
  hasher.update(&frame[crc_pos + 4..]);
  hasher.update(&aad.keyspace_id.api_v2_prefix());
  hasher.update(aad.row_key);
  hasher.update(&(aad.row_key.len() as u32).to_le_bytes());
  hasher.finalize()
}

fn table_meta() -> TableMeta {
  TableMeta {
    org_id: OrgId::new(1),
    db_id: DatabaseId::new(2),
    schema_id: SchemaId::new(3),
    table_id: TableId::new(4),
    name: "hot".into(),
    pg_oid: FIRST_USER_OID,
    phys_table_id: 1024,
    scope_id: None,
    temporary: false,
    unlogged: false,
    replica_identity: ReplicaIdentity::Default,
    replica_identity_index_id: None,
    relallfrozen: 0,
    table_version: 1,
    identity_col: None,
    column_li: vec![
      ColumnMeta::new(ColId::new(1), "id", SqlType::Int8),
      ColumnMeta::new(ColId::new(2), "name", SqlType::Text),
      ColumnMeta::new(ColId::new(3), "note", SqlType::Text),
    ],
    constraint_li: Vec::new(),
    foreign_key_li: Vec::new(),
    index_li: Vec::new(),
    tier_policy: TierPolicy::HOT_ONLY,
    rls: false,
    force_rls: false,
    owner: RoleId::new(1),
  }
}

fn row_a() -> Vec<(ColId, OwnedDatum)> {
  vec![
    (ColId::new(1), OwnedDatum::Int8(5)),
    (ColId::new(2), OwnedDatum::Text("alpha".into())),
    (ColId::new(3), OwnedDatum::Null),
  ]
}

#[test]
fn encode_row_xmin_writes_whole_frame_crc32_and_detects_every_bit_flip() -> TestResult {
  let mut meta = table_meta();
  meta.column_li = vec![ColumnMeta::new(ColId::new(1), "text", SqlType::Text)];
  let value_li = vec![(ColId::new(1), OwnedDatum::Text("alpha".into()))];
  let xmin = 0x1234_5678;
  let aad = test_aad();
  let tagged = encode_row_xmin(&value_li, xmin, aad)?;

  // Layout: 6-byte header, one id byte, one u16 offset, 5 payload bytes,
  // then the nine-byte trailer `header(0x0a) | crc32_le | xmin_le`.
  let trailer_pos = tagged.len() - 9;
  assert_eq!(trailer_pos - 5, 9);
  let trailer = &tagged[trailer_pos..];
  assert_eq!(trailer[0], 0x0a);
  assert_eq!(
    u32::from_le_bytes([trailer[1], trailer[2], trailer[3], trailer[4]]),
    frame_crc32(&tagged, aad)
  );
  assert_eq!(
    u32::from_le_bytes([trailer[5], trailer[6], trailer[7], trailer[8]]),
    xmin
  );

  let projection = [ColId::new(1)];
  assert_eq!(decode_row(&tagged, &projection, &meta, aad)?, value_li);
  for position in 0..tagged.len() {
    for bit in 0..8_u8 {
      let mut corrupt = tagged.clone();
      corrupt[position] ^= 1 << bit;
      assert!(
        decode_row(&corrupt, &projection, &meta, aad).is_err(),
        "bit {bit} at byte {position} was not detected"
      );
      assert!(
        decode_row(&corrupt, &[], &meta, aad).is_err(),
        "bit {bit} at byte {position} was not detected on empty projection"
      );
    }
  }
  Ok(())
}

#[test]
fn non_finite_floats_empty_null_and_big_dir_detect_every_bit_flip() -> TestResult {
  let mut meta = table_meta();
  meta.column_li = vec![
    ColumnMeta::new(ColId::new(1), "f", SqlType::Float8),
    ColumnMeta::new(ColId::new(2), "n", SqlType::Text),
    ColumnMeta::new(ColId::new(300), "wide", SqlType::Int8),
  ];
  let float_cases = [f64::INFINITY, f64::NAN, 0.0_f64, -0.0_f64];
  let mut rows: Vec<Vec<(ColId, OwnedDatum)>> = float_cases
    .into_iter()
    .map(|v| {
      vec![
        (ColId::new(1), OwnedDatum::Float8(v)),
        (ColId::new(2), OwnedDatum::Null),
        (ColId::new(300), OwnedDatum::Int8(7)),
      ]
    })
    .collect();
  rows.push(vec![]);
  rows.push(vec![
    (ColId::new(1), OwnedDatum::Null),
    (ColId::new(2), OwnedDatum::Null),
  ]);

  let aad = test_aad();
  let proj = [ColId::new(1), ColId::new(2), ColId::new(300)];
  for value_li in rows {
    let frame = encode_row_xmin(&value_li, 0x0102_0305, aad)?;
    assert_eq!(frame[1] & 0x02, 0x02);
    assert_eq!(frame[frame.len() - 9], 0x0a);
    let prepared = parse_prepared_row(&frame, decode_ctx(&meta), aad)?;
    assert_eq!(prepared.xmin(), 0x0102_0305);

    for byte_idx in 0..frame.len() {
      for bit in 0..8_u8 {
        let mut corrupt = frame.clone();
        corrupt[byte_idx] ^= 1 << bit;
        assert!(
          decode_row(&corrupt, &proj, &meta, aad).is_err(),
          "bit {bit} at byte {byte_idx} escaped detection"
        );
        assert!(
          decode_row(&corrupt, &[], &meta, aad).is_err(),
          "bit {bit} at byte {byte_idx} escaped detection with empty projection"
        );
      }
    }
  }

  // Explicit `+Inf` -> `qNaN` substitution inside the payload must fail.
  let inf_row = encode_row_xmin(&[(ColId::new(1), OwnedDatum::Float8(f64::INFINITY))], 9, aad)?;
  let inf_bits = encode_value_f64(f64::INFINITY).to_be_bytes();
  let qnan_bits = encode_value_f64(f64::NAN).to_be_bytes();
  let pos = inf_row
    .windows(8)
    .position(|window| window == inf_bits)
    .ok_or("missing +Inf payload")?;
  let mut swapped = inf_row;
  swapped[pos..pos + 8].copy_from_slice(&qnan_bits);
  assert!(matches!(
    decode_row(&swapped, &[], &meta, aad),
    Err(anydb_store::Error::Tuple(TupleError::ChecksumMismatch { .. }))
  ));
  Ok(())
}

#[test]
fn persistent_and_canonical_frames_are_strictly_isolated() -> TestResult {
  let meta = table_meta();
  let row = row_a();
  let aad = test_aad();
  let canonical = encode_canonical_row(&row)?;
  assert_eq!(canonical[1] & 0x02, 0);
  assert_eq!(
    decode_canonical_row(&canonical, &[ColId::new(1), ColId::new(2), ColId::new(3)], &meta)?,
    row
  );
  assert!(decode_row(&canonical, &[ColId::new(1)], &meta, aad).is_err());

  let persistent = encode_row(&row, aad)?;
  assert_eq!(persistent[1] & 0x02, 0x02);
  assert_eq!(persistent.len(), canonical.len() + 9);
  assert_eq!(RowV2::parse(&persistent, aad)?.extra(), 0);
  assert!(decode_canonical_row(&persistent, &[ColId::new(1)], &meta).is_err());

  let tagged = encode_row_xmin(&row, 0x1234_5678, aad)?;
  assert_eq!(tagged[1] & 0x02, 0x02);
  assert_eq!(tagged.len(), canonical.len() + 9);
  assert_eq!(RowV2::parse(&tagged, aad)?.extra(), 0x1234_5678);

  // Unknown trailer versions and 5-byte trailer without xmin are rejected.
  for bad_header in [0x08_u8, 0x09, 0x0b] {
    let mut bad = tagged.clone();
    let trailer_pos = bad.len() - 9;
    bad[trailer_pos] = bad_header;
    assert!(matches!(
      decode_row(&bad, &[], &meta, aad),
      Err(anydb_store::Error::Tuple(TupleError::ChecksumHeader(h))) if h == bad_header
    ));
  }
  let five_byte = tagged[..tagged.len() - 4].to_vec();
  assert!(matches!(
    decode_row(&five_byte, &[], &meta, aad),
    Err(anydb_store::Error::Tuple(TupleError::ChecksumLength(5)))
  ));
  Ok(())
}

#[test]
fn temporal_whole_frame_crc32_round_trips() -> TestResult {
  let mut meta = table_meta();
  meta.column_li = vec![
    ColumnMeta::new(ColId::new(1), "d", SqlType::Date),
    ColumnMeta::new(ColId::new(2), "ts", SqlType::Timestamp),
    ColumnMeta::new(ColId::new(3), "t", SqlType::Time),
  ];
  let day = -1000_i32;
  let micro = 1_700_000_000_123_456_i64;
  let clock = 3_600_000_000_i64;
  let value_li = vec![
    (ColId::new(1), OwnedDatum::Date(day)),
    (
      ColId::new(2),
      OwnedDatum::Timestamp(Timestamp::from_microsecond(micro)?),
    ),
    (ColId::new(3), OwnedDatum::Time(clock)),
  ];
  let aad = test_aad();
  let raw = encode_row(&value_li, aad)?;
  let parsed = RowV2::parse(&raw, aad)?;
  assert_eq!(
    decode_v2_i64(parsed.get(3)?.ok_or("missing time")?)?,
    clock
  );

  let trailer = &raw[raw.len() - 9..];
  assert_eq!(trailer[0], 0x0a);
  assert_eq!(
    u32::from_le_bytes([trailer[1], trailer[2], trailer[3], trailer[4]]),
    frame_crc32(&raw, aad)
  );

  let projection = [ColId::new(1), ColId::new(2), ColId::new(3)];
  let decoded = decode_row_projected(&raw, &projection, decode_ctx(&meta), aad)?;
  assert_eq!(
    decoded,
    vec![
      value_li[0].1.clone(),
      value_li[1].1.clone(),
      value_li[2].1.clone()
    ]
  );
  Ok(())
}

#[test]
fn unsorted_projection_and_defaults_match_per_column_decode() -> TestResult {
  let mut meta = table_meta();
  let mut extra = ColumnMeta::new(ColId::new(4), "qty", SqlType::Int4);
  extra.missing_val = Some(OwnedDatum::Int4(7));
  meta.column_li.push(extra);
  let aad = test_aad();
  let raw = encode_row(&row_a(), aad)?;

  let projection = [ColId::new(4), ColId::new(2), ColId::new(1), ColId::new(3)];
  let dense = decode_row_projected(&raw, &projection, decode_ctx(&meta), aad)?;
  let paired = decode_row(&raw, &projection, &meta, aad)?;
  for (slot, (col_id, value)) in paired.iter().enumerate() {
    assert_eq!(*col_id, projection[slot]);
    assert_eq!(&dense[slot], value);
  }
  assert_eq!(dense[0], OwnedDatum::Int4(7));
  assert_eq!(dense[1], OwnedDatum::Text("alpha".into()));
  assert_eq!(dense[2], OwnedDatum::Int8(5));
  assert_eq!(dense[3], OwnedDatum::Null);

  // Duplicate projection entries decode independently.
  let duplicate = decode_row_projected(
    &raw,
    &[ColId::new(2), ColId::new(2)],
    decode_ctx(&meta),
    aad,
  )?;
  assert_eq!(duplicate, vec![OwnedDatum::Text("alpha".into()); 2]);

  // Sparse decoding touches only the requested slots.
  let sparse = decode_row_sparse(&raw, &projection, &[0, 2], decode_ctx(&meta), aad)?;
  assert_eq!(sparse[0], OwnedDatum::Int4(7));
  assert_eq!(sparse[1], OwnedDatum::Null);
  assert_eq!(sparse[2], OwnedDatum::Int8(5));
  assert_eq!(sparse[3], OwnedDatum::Null);
  Ok(())
}

#[test]
fn encode_row_xmin_round_trips_numeric_bytea_and_big_col_id() -> TestResult {
  let mut meta = table_meta();
  meta.column_li = vec![
    ColumnMeta::new(ColId::new(1), "price", SqlType::Numeric),
    ColumnMeta::new(ColId::new(2), "blob", SqlType::Bytea),
    ColumnMeta::new(ColId::new(300), "wide_tag", SqlType::Text),
  ];
  let decimal: SqlDecimal = "12345.6789".parse()?;
  let value_li = vec![
    (ColId::new(300), OwnedDatum::Text("big-col".into())),
    (ColId::new(1), OwnedDatum::Numeric(decimal.clone())),
    (
      ColId::new(2),
      OwnedDatum::Bytea(LocalHipByt::from(b"\x00\x01\xffbin".as_slice())),
    ),
  ];
  let xmin = 0xCAFE_BABE;
  let aad = test_aad();
  let encoded = encode_row_xmin(&value_li, xmin, aad)?;
  assert_eq!(RowV2::parse(&encoded, aad)?.extra(), xmin);
  let projection = [ColId::new(1), ColId::new(2), ColId::new(300)];
  let decoded = decode_row(&encoded, &projection, &meta, aad)?;
  assert_eq!(
    decoded,
    vec![
      (ColId::new(1), OwnedDatum::Numeric(decimal)),
      (
        ColId::new(2),
        OwnedDatum::Bytea(LocalHipByt::from(b"\x00\x01\xffbin".as_slice())),
      ),
      (ColId::new(300), OwnedDatum::Text("big-col".into())),
    ]
  );
  Ok(())
}
