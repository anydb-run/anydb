//! Authoritative `DF1_38` `spi/rel` compact binary wire, projection, and key-order tests
//! for `MacAddr`, `MacAddr8`, `Bit`/`VarBit`, `TsVector`, and `TsQuery`.

use std::error::Error;

use anydb_spi_rel::{
  KeyTag, RelErr, SpiRowCodec, encode_spi_row, project_spi_row, try_encode_spi_key_col,
};
use anydb_spi_type::{
  BitRef, ColId, ColSchema, Datum, OwnedDatum, RowCodec, RowRef, RowScratch, SqlType, TsQueryRef,
  TsVectorRef, TypeErr, encode_bit_wire,
};

type TestResult = Result<(), Box<dyn Error>>;

fn sample_tsvector() -> Vec<u8> {
  // 1 lexeme ("cat", shared=0, suffix=3), 1 position (pos=1, weight=D -> (1 << 2) | 0 = 4).
  vec![1, 0x03, b'c', b'a', b't', 1, 4]
}

fn sample_tsquery() -> Vec<u8> {
  // QUERY_OP_LEXEME (0x01), len=3, "dog" (distinct from `sample_tsvector` prefix).
  vec![0x01, 3, b'd', b'o', b'g']
}

#[test]
fn df1_38_schema_dense_and_self_contained_binary_roundtrip() -> TestResult {
  let mac = [0x08, 0x00, 0x2b, 0x01, 0x02, 0x03];
  let mac8 = [0x08, 0x00, 0x2b, 0x01, 0x02, 0x03, 0x04, 0x05];
  let bit_wire = encode_bit_wire(10, &[0xab, 0xc0])?;
  let bit64_wire = encode_bit_wire(64, &[0x5a; 8])?;
  let tsv_wire = sample_tsvector();
  let tsq_wire = sample_tsquery();

  let bit_ref = BitRef::from_wire(&bit_wire)?;
  let bit64_ref = BitRef::from_wire(&bit64_wire)?;
  let tsv_ref = TsVectorRef::from_wire(&tsv_wire)?;
  let tsq_ref = TsQueryRef::from_wire(&tsq_wire)?;

  assert_eq!(bit64_ref.as_bytes().len(), 9);

  let schema = [
    ColSchema::new(ColId::new(1), "mac", SqlType::MacAddr, true),
    ColSchema::new(ColId::new(2), "mac8", SqlType::MacAddr8, true),
    ColSchema::new(ColId::new(3), "b", SqlType::Bit, true),
    ColSchema::new(ColId::new(4), "vb", SqlType::VarBit, true),
    ColSchema::new(ColId::new(5), "tsv", SqlType::TsVector, true),
    ColSchema::new(ColId::new(6), "tsq", SqlType::TsQuery, false),
  ];

  let ids = [
    ColId::new(1),
    ColId::new(2),
    ColId::new(3),
    ColId::new(4),
    ColId::new(5),
    ColId::new(6),
  ];
  let datums = [
    Datum::MacAddr(mac),
    Datum::MacAddr8(mac8),
    Datum::Bit(bit_ref),
    Datum::Bit(bit64_ref),
    Datum::TsVector(tsv_ref),
    Datum::TsQuery(tsq_ref),
  ];

  // Schema-dense encode + selective decode.
  let mut dense = Vec::new();
  SpiRowCodec.encode_row(&schema, &RowRef::new(&ids, &datums), &mut dense)?;
  let mut scratch = RowScratch::new();
  let decoded = SpiRowCodec.decode_row(&schema, &dense, &[], &mut scratch)?;
  assert_eq!(decoded.get(ColId::new(1)), Some(Datum::MacAddr(mac)));
  assert_eq!(decoded.get(ColId::new(2)), Some(Datum::MacAddr8(mac8)));
  assert_eq!(decoded.get(ColId::new(3)), Some(Datum::Bit(bit_ref)));
  assert_eq!(decoded.get(ColId::new(4)), Some(Datum::Bit(bit64_ref)));
  assert_eq!(decoded.get(ColId::new(5)), Some(Datum::TsVector(tsv_ref)));
  assert_eq!(decoded.get(ColId::new(6)), Some(Datum::TsQuery(tsq_ref)));

  // Schema-dense fixed-width NULLs for MacAddr / MacAddr8.
  let null_datums = [
    Datum::Null,
    Datum::Null,
    Datum::Bit(bit_ref),
    Datum::Null,
    Datum::TsVector(tsv_ref),
    Datum::Null,
  ];
  let mut dense_null = Vec::new();
  SpiRowCodec.encode_row(&schema, &RowRef::new(&ids, &null_datums), &mut dense_null)?;
  let dec_null = SpiRowCodec.decode_row(&schema, &dense_null, &[], &mut scratch)?;
  assert_eq!(dec_null.get(ColId::new(1)), Some(Datum::Null));
  assert_eq!(dec_null.get(ColId::new(2)), Some(Datum::Null));
  assert_eq!(dec_null.get(ColId::new(3)), Some(Datum::Bit(bit_ref)));
  assert_eq!(dec_null.get(ColId::new(4)), Some(Datum::Null));
  assert_eq!(dec_null.get(ColId::new(5)), Some(Datum::TsVector(tsv_ref)));
  assert_eq!(dec_null.get(ColId::new(6)), Some(Datum::Null));

  // Self-contained encode + projection + decode.
  let owned_cols: Vec<(ColId, OwnedDatum)> = ids
    .iter()
    .copied()
    .zip(datums.iter().map(Datum::to_owned))
    .collect();
  let self_raw = encode_spi_row(&owned_cols)?;
  let proj_raw = project_spi_row(&self_raw, &[ColId::new(1), ColId::new(4), ColId::new(6)])?;
  let dec_proj = SpiRowCodec.decode_row(&[], &proj_raw, &[], &mut scratch)?;
  assert_eq!(dec_proj.len(), 3);
  assert_eq!(dec_proj.get(ColId::new(1)), Some(Datum::MacAddr(mac)));
  assert_eq!(dec_proj.get(ColId::new(4)), Some(Datum::Bit(bit64_ref)));
  assert_eq!(dec_proj.get(ColId::new(6)), Some(Datum::TsQuery(tsq_ref)));
  Ok(())
}

#[test]
fn df1_38_malformed_binary_payloads_rejected_on_decode_and_project() -> TestResult {
  let bit_wire = encode_bit_wire(10, &[0xab, 0xc0])?;
  let tsv_wire = sample_tsvector();
  let tsq_wire = sample_tsquery();

  let cols = vec![
    (
      ColId::new(1),
      OwnedDatum::MacAddr([0x01, 0x02, 0x03, 0x04, 0x05, 0x06]),
    ),
    (
      ColId::new(2),
      OwnedDatum::Bit(BitRef::from_wire(&bit_wire)?.to_owned_buf()),
    ),
    (
      ColId::new(3),
      OwnedDatum::TsVector(TsVectorRef::from_wire(&tsv_wire)?.to_owned_buf()),
    ),
    (
      ColId::new(4),
      OwnedDatum::TsQuery(TsQueryRef::from_wire(&tsq_wire)?.to_owned_buf()),
    ),
  ];
  let valid = encode_spi_row(&cols)?;
  let mut scratch = RowScratch::new();

  // Flip trailing bit padding in Bit payload (offset lies at end of col 2 payload).
  let bit_pos = valid
    .windows(bit_wire.len())
    .position(|w| w == bit_wire.as_slice())
    .ok_or("bit wire slice missing")?;
  let mut bad_bit = valid.clone();
  bad_bit[bit_pos + bit_wire.len() - 1] |= 0x01;
  assert!(matches!(
    SpiRowCodec.decode_row(&[], &bad_bit, &[], &mut scratch),
    Err(TypeErr::InvalidValue(_))
  ));
  assert!(project_spi_row(&bad_bit, &[ColId::new(2)]).is_err());

  // Corrupt TsVector UTF-8 / header byte.
  let tsv_pos = valid
    .windows(tsv_wire.len())
    .position(|w| w == tsv_wire.as_slice())
    .ok_or("tsvector wire slice missing")?;
  let mut bad_tsv = valid.clone();
  bad_tsv[tsv_pos + 2] = 0xFF;
  assert!(
    SpiRowCodec
      .decode_row(&[], &bad_tsv, &[], &mut scratch)
      .is_err()
  );
  assert!(project_spi_row(&bad_tsv, &[ColId::new(3)]).is_err());

  // Corrupt TsQuery operator byte.
  let tsq_pos = valid
    .windows(tsq_wire.len())
    .position(|w| w == tsq_wire.as_slice())
    .ok_or("tsquery wire slice missing")?;
  let mut bad_tsq = valid;
  bad_tsq[tsq_pos] = 0xFE;
  assert!(
    SpiRowCodec
      .decode_row(&[], &bad_tsq, &[], &mut scratch)
      .is_err()
  );
  assert!(project_spi_row(&bad_tsq, &[ColId::new(4)]).is_err());
  Ok(())
}

#[test]
fn df1_38_key_ord_tags_mac_and_bitcmp_isomorphism() -> TestResult {
  assert_eq!(KeyTag::MacAddr as u8, 28);
  assert_eq!(KeyTag::MacAddr8 as u8, 29);
  assert_eq!(KeyTag::Bit as u8, 30);
  assert_eq!(KeyTag::TsVector as u8, 31);
  assert_eq!(KeyTag::TsQuery as u8, 32);

  // MacAddr & MacAddr8 preserve unsigned bytewise order.
  let mut k_m1 = Vec::new();
  let mut k_m2 = Vec::new();
  try_encode_spi_key_col(&[Datum::MacAddr([0, 0, 0, 0, 0, 1])], &mut k_m1)?;
  try_encode_spi_key_col(&[Datum::MacAddr([0, 0, 0, 0, 1, 0])], &mut k_m2)?;
  assert!(k_m1 < k_m2);

  let mut k_m8a = Vec::new();
  let mut k_m8b = Vec::new();
  try_encode_spi_key_col(&[Datum::MacAddr8([1, 2, 3, 4, 5, 6, 7, 8])], &mut k_m8a)?;
  try_encode_spi_key_col(&[Datum::MacAddr8([1, 2, 3, 4, 5, 6, 7, 9])], &mut k_m8b)?;
  assert!(k_m8a < k_m8b);

  // Bit keys preserve exact PostgreSQL `bitcmp` ordering across prefix and padding boundaries.
  let ordered_bits: Vec<(u64, &[u8])> = vec![
    (0, &[]),
    (2, &[0x40]),       // "01"
    (3, &[0x40]),       // "010"
    (8, &[0x40]),       // "01000000"
    (9, &[0x40, 0x00]), // "010000000"
    (9, &[0x40, 0x80]), // "010000001"
    (8, &[0x41]),       // "01000001"
    (3, &[0x60]),       // "011"
    (1, &[0x80]),       // "1"
  ];
  let mut encoded_keys = Vec::with_capacity(ordered_bits.len());
  for (bit_cnt, packed) in ordered_bits {
    let raw = encode_bit_wire(bit_cnt, packed)?;
    let bit_ref = BitRef::from_wire(&raw)?;
    let mut key = Vec::new();
    try_encode_spi_key_col(&[Datum::Bit(bit_ref)], &mut key)?;
    encoded_keys.push((bit_cnt, raw, key));
  }
  for pair in encoded_keys.windows(2) {
    let left = BitRef::from_wire(&pair[0].1)?;
    let right = BitRef::from_wire(&pair[1].1)?;
    assert!(left < right, "BitRef::cmp_pg order mismatch");
    assert!(
      pair[0].2 < pair[1].2,
      "ordkey order mismatch for bit_len {} vs {}",
      pair[0].0,
      pair[1].0
    );
  }

  // TsVector and TsQuery reject B-tree key encoding cleanly.
  let tsv = sample_tsvector();
  let tsq = sample_tsquery();
  assert!(matches!(
    try_encode_spi_key_col(
      &[Datum::TsVector(TsVectorRef::from_wire(&tsv)?)],
      &mut Vec::new()
    ),
    Err(RelErr::TypeMismatch(_))
  ));
  assert!(matches!(
    try_encode_spi_key_col(
      &[Datum::TsQuery(TsQueryRef::from_wire(&tsq)?)],
      &mut Vec::new()
    ),
    Err(RelErr::TypeMismatch(_))
  ));

  // Hash16 and Hash32 project cleanly through project_spi_row.
  let h16 = anydb_spi_type::Hash16::new([0x12; 16]);
  let h32 = anydb_spi_type::Hash32::new([0x34; 32]);
  let hash_row = encode_spi_row(&[
    (ColId::new(1), anydb_spi_type::OwnedDatum::Hash16(h16)),
    (
      ColId::new(2),
      anydb_spi_type::OwnedDatum::Hash32(Box::new(h32)),
    ),
    (ColId::new(3), anydb_spi_type::OwnedDatum::Bool(true)),
  ])?;
  let proj_hash = project_spi_row(&hash_row, &[ColId::new(1), ColId::new(2)])?;
  assert_eq!(
    anydb_spi_rel::decode_spi_row(&proj_hash)?,
    vec![
      (ColId::new(1), anydb_spi_type::OwnedDatum::Hash16(h16)),
      (
        ColId::new(2),
        anydb_spi_type::OwnedDatum::Hash32(Box::new(h32))
      ),
    ]
  );

  // Non-canonical bool byte (2) must be rejected by both decode and project.
  let bool_row = encode_spi_row(&[(ColId::new(1), anydb_spi_type::OwnedDatum::Bool(true))])?;
  let mut bad_bool = bool_row;
  let body_end = bad_bool.len() - anydb_spi_rel::ROW_CHECKSUM_TRAILER_LEN;
  bad_bool[body_end - 1] = 2;
  let mut scratch = anydb_spi_type::RowScratch::new();
  assert!(
    SpiRowCodec
      .decode_row(&[], &bad_bool, &[], &mut scratch)
      .is_err()
  );
  assert!(project_spi_row(&bad_bool, &[ColId::new(1)]).is_err());

  // Sparse col_id == 0, duplicate col_id, and decreasing col_id must all be rejected.
  let bad_sparse_cases = [
    vec![
      (ColId::new(0), anydb_spi_type::OwnedDatum::Uint4(1)),
      (ColId::new(2), anydb_spi_type::OwnedDatum::Uint4(2)),
    ],
    vec![
      (ColId::new(2), anydb_spi_type::OwnedDatum::Uint4(1)),
      (ColId::new(2), anydb_spi_type::OwnedDatum::Uint4(2)),
    ],
    vec![
      (ColId::new(3), anydb_spi_type::OwnedDatum::Uint4(1)),
      (ColId::new(1), anydb_spi_type::OwnedDatum::Uint4(2)),
    ],
  ];
  for cols in bad_sparse_cases {
    let raw = encode_spi_row(&cols)?;
    assert!(
      SpiRowCodec
        .decode_row(&[], &raw, &[], &mut scratch)
        .is_err()
    );
    assert!(project_spi_row(&raw, &[ColId::new(2)]).is_err());
  }
  Ok(())
}
