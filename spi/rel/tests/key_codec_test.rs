//! Authoritative unit tests for `anydb_spi_rel::key` (`RV23_01` + `DF1_31`):
//! - `KeyTag`, `Numeric`, `Inet`, `Vector`, and `Array` rejection.
//! - `fts_token_prefix` zero-byte escaping (`"a"` vs `"a\0b"` non-prefix isolation).
//! - Fixed 8-byte `IntPk` non-unique key omission of the 5-byte trailer and `decode_kv_key`.

use core::cmp::Ordering;
use std::error::Error;

use anydb_spi_rel::{
  COLOCATED_TAG, DecodedKey, KeyTag, ROW_TAG, RelErr, TABLE_TAG, colocated_row_prefix,
  colocated_table_prefix, colocated_tag_key, colocated_tenant_domain_range,
  colocated_tenant_id_of_key, colocated_tenant_row_prefix, colocated_tenant_row_range,
  colocated_tenant_shard_prefix, colocated_tenant_table_prefix, colocated_tenant_tag_key,
  decode_colocated_tenant_key, decode_kv_key, fts_token_prefix, match_row_key,
  next_colocated_tenant_cursor, next_shard_prefix, non_colocated_row_prefix,
  non_colocated_row_range, non_colocated_table_prefix, non_unique_index_key, non_unique_key_prefix,
  prefix_upper, row_key, row_prefix, table_prefix, try_encode_spi_key_col,
};
use anydb_spi_type::{
  ArrayRef, Datum, DecimalRef, IndexId, InetAddr, KeyspaceCodec, KeyspaceId, SqlInterval, TableId,
};
use ordkey::BytesFrame;

type TestResult = Result<(), Box<dyn Error>>;

#[test]
fn spi_rel_key_codec_tags_numeric_inet_array_and_fts_isolation() -> TestResult {
  assert_eq!(KeyTag::Vector as u8, 22);
  assert_eq!(KeyTag::Oid as u8, 23);
  assert_eq!(KeyTag::Jsonb as u8, 24);
  assert_eq!(KeyTag::Inet as u8, 25);
  assert_eq!(KeyTag::Numeric as u8, 26);
  assert_eq!(KeyTag::Array as u8, 27);

  // `Numeric`: -Infinity < -10.5 < -1.5 < 0 == -0.00 < 1.5 == 1.50 < 10 < Infinity < NaN.
  let raw_seq: &[&[u8]] = &[
    &[0x00],
    &[3, 1, 0x75, 0xFA],
    &[2, 1, 0x7E, 0xFA],
    &[1, 0, 0x80],
    &[2, 1, 0x81, 0x05],
    &[2, 0, 0x8A],
    &[0xFE],
    &[0xFF],
  ];
  let mut enc_seq = Vec::with_capacity(raw_seq.len());
  for raw in raw_seq {
    let mut out = Vec::new();
    try_encode_spi_key_col(&[Datum::Numeric(DecimalRef::new(raw))], &mut out)?;
    enc_seq.push(out);
  }
  for pair in enc_seq.windows(2) {
    assert!(pair[0] < pair[1]);
  }
  let mut k15 = Vec::new();
  let mut k150 = Vec::new();
  try_encode_spi_key_col(
    &[Datum::Numeric(DecimalRef::new(&[2, 1, 0x81, 0x05]))],
    &mut k15,
  )?;
  try_encode_spi_key_col(
    &[Datum::Numeric(DecimalRef::new(&[3, 2, 0x81, 0x32]))],
    &mut k150,
  )?;
  assert_eq!(k15, k150);

  // `Inet`: family || masked_network || prefix || addr.
  let mut inet_a = Vec::new();
  let mut inet_b = Vec::new();
  let a = InetAddr::V4 {
    addr: [10, 0, 0, 1],
    prefix: 8,
  };
  let b = InetAddr::V4 {
    addr: [10, 0, 0, 0],
    prefix: 32,
  };
  try_encode_spi_key_col(&[Datum::Inet(a)], &mut inet_a)?;
  try_encode_spi_key_col(&[Datum::Inet(b)], &mut inet_b)?;
  assert_eq!(inet_a.cmp(&inet_b), a.cmp_pg(b));
  assert_eq!(inet_a.cmp(&inet_b), Ordering::Less);

  // `Array` and non-finite `Vector` fail explicitly.
  assert!(
    try_encode_spi_key_col(&[Datum::Array(ArrayRef::new(b"\x01"))], &mut Vec::new()).is_err()
  );
  assert!(try_encode_spi_key_col(&[Datum::Vector(&[f32::NAN])], &mut Vec::new()).is_err());

  // `fts_token_prefix`: `"a"` and `"a\0b"` cannot prefix-collide.
  let table = TableId::new(5000);
  let idx = IndexId::new(3);
  let p_a = fts_token_prefix(false, &[], table, idx, "a")?;
  let p_anb = fts_token_prefix(false, &[], table, idx, "a\0b")?;
  assert!(!p_anb.starts_with(&p_a));
  assert!(!p_a.starts_with(&p_anb));
  assert!(prefix_upper(&p_a)? > p_a);

  // Fixed-8B `IntPk` non-unique key omits 5-byte trailer and round-trips via `decode_kv_key`.
  let handle = 42_i64.to_be_bytes();
  let fixed_key = non_unique_index_key(false, &[], table, idx, true, (&k15, &handle))?;
  let fixed_prefix = non_unique_key_prefix(false, &[], table, idx, true, &k15)?;
  assert!(fixed_key.as_slice().starts_with(&fixed_prefix));
  assert_eq!(fixed_key.len(), fixed_prefix.len() + 8);
  assert_eq!(
    decode_kv_key(fixed_key.as_slice())?,
    Some(DecodedKey::Index {
      table,
      shard: &[],
      index: idx,
      key: k15.as_slice(),
      handle: &handle,
    })
  );
  Ok(())
}

#[test]
fn spi_rel_key_codec_ignores_colocated_mail_and_ssi_aux_tags() -> TestResult {
  let shard = 7_u64.to_be_bytes();
  let table = TableId::new(9);
  let colocated = table_prefix(true, &shard, table)?;
  let plain = table_prefix(false, &[], table)?;

  // Mail route-cycle fence / reclaim cursor (`b'c'`) uses an empty suffix, while
  // mail opt-out (`b'o'`), outbox (`b'x'`), and SSI (`b's'`) keys carry payloads.
  let outbox_id = 1_u64.to_be_bytes();
  let cursor = b"cursor-0";
  let optout_dest = b"dest@example.com";
  let ssi_body = [0x00_u8];
  let aux_cases: [(u8, &[u8]); 5] = [
    (b'c', &[]),
    (b'c', &cursor[..]),
    (b'o', &optout_dest[..]),
    (b'x', &outbox_id[..]),
    (b's', &ssi_body[..]),
  ];
  for (tag, suffix) in aux_cases {
    let mut key = Vec::with_capacity(colocated.len() + 1 + suffix.len());
    key.extend_from_slice(&colocated);
    key.push(tag);
    key.extend_from_slice(suffix);
    assert_eq!(decode_kv_key(&key)?, None);
  }

  // Non-colocated catalog tables accept SSI auxiliary keys only; mail helper tags
  // are colocated-only and must fail closed on `b't'` prefixes.
  let mut plain_ssi = Vec::with_capacity(plain.len() + 1 + ssi_body.len());
  plain_ssi.extend_from_slice(&plain);
  plain_ssi.push(b's');
  plain_ssi.extend_from_slice(&ssi_body);
  assert_eq!(decode_kv_key(&plain_ssi)?, None);

  for (tag, suffix) in [
    (b'c', &[][..]),
    (b'c', &cursor[..]),
    (b'o', &optout_dest[..]),
    (b'x', &outbox_id[..]),
  ] {
    let mut bad = Vec::with_capacity(plain.len() + 1 + suffix.len());
    bad.extend_from_slice(&plain);
    bad.push(tag);
    bad.extend_from_slice(suffix);
    assert!(matches!(
      decode_kv_key(&bad),
      Err(RelErr::Internal(msg)) if msg.contains("unknown record kind")
    ));
  }

  // Unknown record kinds must still fail closed.
  for tag in *b"z_" {
    let mut bad = Vec::with_capacity(colocated.len() + 1);
    bad.extend_from_slice(&colocated);
    bad.push(tag);
    assert!(matches!(
      decode_kv_key(&bad),
      Err(RelErr::Internal(msg)) if msg.contains("unknown record kind")
    ));
  }
  Ok(())
}

#[test]
fn spi_rel_row_key_match_agrees_with_decode_across_layout_forms() -> TestResult {
  let table = TableId::new(77);
  let shard = 42_u64.to_be_bytes();
  let handle = b"row-handle";

  // Colocated row key exposes its borrowed shard and handle through `match_row_key`.
  let colocated = row_key(true, &shard, table, handle)?;
  let Some(DecodedKey::Row {
    table: decoded_table,
    shard: decoded_shard,
    handle: decoded_handle,
  }) = decode_kv_key(colocated.as_slice())?
  else {
    return Err("colocated row key must decode as a row".into());
  };
  assert_eq!(decoded_table, table);
  assert_eq!(
    match_row_key(colocated.as_slice(), table),
    Some((decoded_shard, decoded_handle))
  );
  assert_eq!(match_row_key(colocated.as_slice(), TableId::new(78)), None);
  assert_eq!(
    colocated_row_prefix(&shard, table)?,
    row_prefix(true, &shard, table)?
  );
  let next_shard = next_shard_prefix(&shard)?;
  assert!(colocated.as_slice() < next_shard.as_slice());
  let mut expected_next = vec![COLOCATED_TAG, 8];
  expected_next.extend_from_slice(&43_u64.to_be_bytes());
  assert_eq!(next_shard, expected_next);

  // Non-colocated row key yields an empty shard slice.
  let plain = row_key(false, &[], table, handle)?;
  let Some(DecodedKey::Row {
    table: decoded_table,
    shard: decoded_shard,
    handle: decoded_handle,
  }) = decode_kv_key(plain.as_slice())?
  else {
    return Err("non-colocated row key must decode as a row".into());
  };
  assert_eq!(decoded_table, table);
  assert!(decoded_shard.is_empty());
  assert_eq!(
    match_row_key(plain.as_slice(), table),
    Some((decoded_shard, decoded_handle))
  );
  assert_eq!(match_row_key(plain.as_slice(), TableId::new(78)), None);

  // Keyspace-prefixed physical keys stay rejected by both APIs until stripped.
  let keyspace = KeyspaceCodec::new(KeyspaceId::new(2)?, "non-default");
  let packed = keyspace.pack_key(colocated.as_slice());
  assert_eq!(decode_kv_key(&packed)?, None);
  assert_eq!(match_row_key(&packed, table), None);
  let logical = keyspace.strip_key(&packed)?;
  assert_eq!(
    match_row_key(logical, table),
    Some((shard.as_slice(), handle.as_slice()))
  );

  // Truncated and corrupt inputs stay rejected without allocating in the matcher.
  for bad in [
    &b""[..],
    &b"s"[..],
    &[COLOCATED_TAG, 255][..],
    &b"s\x08abc"[..],
    &b"t"[..],
    &b"t\x00\x00"[..],
  ] {
    assert_eq!(match_row_key(bad, table), None);
  }
  assert!(decode_kv_key(&[COLOCATED_TAG, 255]).is_err());
  assert!(decode_kv_key(b"t").is_err());
  assert!(decode_kv_key(b"t\x00\x00").is_err());
  Ok(())
}

#[test]
fn spi_rel_colocated_tenant_primitives_match_physical_layout() -> TestResult {
  let tenant_id = 42_u64;
  let table = TableId::new(12);
  let shard = tenant_id.to_be_bytes();

  let shard_prefix = colocated_tenant_shard_prefix(tenant_id);
  assert_eq!(
    colocated_tenant_domain_range(),
    (vec![COLOCATED_TAG, 8], vec![COLOCATED_TAG, 9])
  );
  assert_eq!(
    shard_prefix,
    [COLOCATED_TAG, 8]
      .into_iter()
      .chain(shard)
      .collect::<Vec<_>>()
  );
  assert_eq!(colocated_tenant_id_of_key(&shard_prefix), Some(tenant_id));
  assert_eq!(
    next_colocated_tenant_cursor(tenant_id),
    Some(colocated_tenant_shard_prefix(tenant_id + 1))
  );
  assert_eq!(next_colocated_tenant_cursor(u64::MAX), None);

  assert_eq!(
    colocated_table_prefix(&shard, table)?,
    table_prefix(true, &shard, table)?
  );
  let tenant_prefix = colocated_tenant_table_prefix(tenant_id, table);
  assert_eq!(tenant_prefix, table_prefix(true, &shard, table)?);
  let tenant_row_prefix = colocated_tenant_row_prefix(tenant_id, table);
  assert_eq!(tenant_row_prefix, colocated_row_prefix(&shard, table)?);
  assert_eq!(tenant_row_prefix.last().copied(), Some(ROW_TAG));
  assert!(colocated_row_prefix(&[0xab; 256], table).is_err());

  let tag_key = colocated_tenant_tag_key(tenant_id, table, b'o');
  assert_eq!(tag_key, colocated_tag_key(&shard, table, b'o')?);
  assert_eq!(
    decode_colocated_tenant_key(&tag_key),
    Some((tenant_id, table, b'o'))
  );
  assert_eq!(decode_colocated_tenant_key(b"s\x08short"), None);

  let (range_start, range_end) = colocated_tenant_row_range(tenant_id, table);
  assert_eq!(range_start, tenant_row_prefix);
  assert_eq!(range_end, prefix_upper(&range_start)?);

  let plain_prefix = non_colocated_table_prefix(table);
  assert_eq!(plain_prefix.first().copied(), Some(TABLE_TAG));
  assert_eq!(plain_prefix, table_prefix(false, &[], table)?);
  assert_eq!(
    non_colocated_row_prefix(table),
    row_prefix(false, &[], table)?
  );
  let (plain_start, plain_end) = non_colocated_row_range(table);
  assert_eq!(plain_start, non_colocated_row_prefix(table));
  assert_eq!(plain_end, prefix_upper(&plain_start)?);

  // Overlong or overflowing extended numeric varints must fail cleanly.
  assert!(matches!(
    try_encode_spi_key_col(
      &[Datum::Numeric(DecimalRef::new(&[82, 0x81, 0x00, b'1']))],
      &mut Vec::new()
    ),
    Err(RelErr::TypeMismatch(_))
  ));
  assert!(matches!(
    try_encode_spi_key_col(
      &[Datum::Numeric(DecimalRef::new(&[
        82, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x7F, b'1'
      ]))],
      &mut Vec::new()
    ),
    Err(RelErr::TypeMismatch(_))
  ));
  Ok(())
}

#[test]
fn gv7_04_and_gv7_05_float_temporal_vector_and_base100_numeric_keys() -> TestResult {
  // Float4/Float8: `-0.0 == +0.0`, all `NaN` bit patterns fold to canonical qNaN > +Infinity.
  let mut k_neg_zero_f4 = Vec::new();
  let mut k_pos_zero_f4 = Vec::new();
  let mut k_inf_f4 = Vec::new();
  let mut k_neg_nan_f4 = Vec::new();
  let mut k_pos_nan_f4 = Vec::new();
  try_encode_spi_key_col(&[Datum::Float4(-0.0)], &mut k_neg_zero_f4)?;
  try_encode_spi_key_col(&[Datum::Float4(0.0)], &mut k_pos_zero_f4)?;
  try_encode_spi_key_col(&[Datum::Float4(f32::INFINITY)], &mut k_inf_f4)?;
  try_encode_spi_key_col(
    &[Datum::Float4(f32::from_bits(0xFFC0_0001))],
    &mut k_neg_nan_f4,
  )?;
  try_encode_spi_key_col(
    &[Datum::Float4(f32::from_bits(0x7FC0_0042))],
    &mut k_pos_nan_f4,
  )?;
  assert_eq!(k_neg_zero_f4, k_pos_zero_f4);
  assert_eq!(k_neg_nan_f4, k_pos_nan_f4);
  assert!(k_inf_f4 < k_neg_nan_f4);

  let mut k_neg_zero_f8 = Vec::new();
  let mut k_pos_zero_f8 = Vec::new();
  let mut k_inf_f8 = Vec::new();
  let mut k_neg_nan_f8 = Vec::new();
  let mut k_pos_nan_f8 = Vec::new();
  try_encode_spi_key_col(&[Datum::Float8(-0.0)], &mut k_neg_zero_f8)?;
  try_encode_spi_key_col(&[Datum::Float8(0.0)], &mut k_pos_zero_f8)?;
  try_encode_spi_key_col(&[Datum::Float8(f64::INFINITY)], &mut k_inf_f8)?;
  try_encode_spi_key_col(
    &[Datum::Float8(f64::from_bits(0xFFF8_0000_0000_0001))],
    &mut k_neg_nan_f8,
  )?;
  try_encode_spi_key_col(
    &[Datum::Float8(f64::from_bits(0x7FF8_0000_0000_0042))],
    &mut k_pos_nan_f8,
  )?;
  assert_eq!(k_neg_zero_f8, k_pos_zero_f8);
  assert_eq!(k_neg_nan_f8, k_pos_nan_f8);
  assert!(k_inf_f8 < k_neg_nan_f8);

  // Date: i32::MIN -> i64::MIN < finite < i32::MAX -> i64::MAX.
  let mut d_min = Vec::new();
  let mut d_zero = Vec::new();
  let mut d_max = Vec::new();
  try_encode_spi_key_col(&[Datum::Date(i32::MIN)], &mut d_min)?;
  try_encode_spi_key_col(&[Datum::Date(0)], &mut d_zero)?;
  try_encode_spi_key_col(&[Datum::Date(i32::MAX)], &mut d_max)?;
  assert_eq!(d_min.len(), 9);
  assert!(d_min < d_zero && d_zero < d_max);

  // TimeTz: 12:00:00+02 (UTC 10:00) < 11:00:00+00 (UTC 11:00), and equal UTC breaks ties east-desc (+02 < +00).
  let mut tz_12_p2 = Vec::new();
  let mut tz_11_00 = Vec::new();
  let mut tz_10_00 = Vec::new();
  try_encode_spi_key_col(&[Datum::TimeTz(12 * 3_600_000_000, 7200)], &mut tz_12_p2)?;
  try_encode_spi_key_col(&[Datum::TimeTz(11 * 3_600_000_000, 0)], &mut tz_11_00)?;
  try_encode_spi_key_col(&[Datum::TimeTz(10 * 3_600_000_000, 0)], &mut tz_10_00)?;
  assert!(tz_12_p2 < tz_11_00);
  assert!(tz_12_p2 < tz_10_00);

  // Interval: 1 mon == 30 days, and 1 day < 48 hours.
  let mut iv_1mon = Vec::new();
  let mut iv_30d = Vec::new();
  let mut iv_1d = Vec::new();
  let mut iv_48h = Vec::new();
  try_encode_spi_key_col(
    &[Datum::Interval(SqlInterval {
      month: 1,
      day: 0,
      micro: 0,
    })],
    &mut iv_1mon,
  )?;
  try_encode_spi_key_col(
    &[Datum::Interval(SqlInterval {
      month: 0,
      day: 30,
      micro: 0,
    })],
    &mut iv_30d,
  )?;
  try_encode_spi_key_col(
    &[Datum::Interval(SqlInterval {
      month: 0,
      day: 1,
      micro: 0,
    })],
    &mut iv_1d,
  )?;
  try_encode_spi_key_col(
    &[Datum::Interval(SqlInterval {
      month: 0,
      day: 0,
      micro: 48 * 3_600_000_000,
    })],
    &mut iv_48h,
  )?;
  assert_eq!(iv_1mon, iv_30d);
  assert!(iv_1d < iv_48h);

  // Vector: no redundant `4 * dim` tail, and >64-elem batch matches ordkey BytesFrame.
  let zero_vec = vec![0.0_f32; 1536];
  let mut enc_vec = Vec::new();
  try_encode_spi_key_col(&[Datum::Vector(&zero_vec)], &mut enc_vec)?;
  assert_eq!(enc_vec.len(), 1 + 10_754);

  let mut small_vec = Vec::new();
  try_encode_spi_key_col(&[Datum::Vector(&[1.0_f32, -0.0_f32])], &mut small_vec)?;
  assert_eq!(small_vec[0], KeyTag::Vector as u8);
  let frame = BytesFrame::parse(&small_vec[1..]).expect("single ordkey frame");
  assert_eq!(frame.consumed(), small_vec.len() - 1);
  assert_eq!(frame.decoded_len(), 8);

  // Numeric: Base-100 BCD output matches `ordkey` directly.
  let mut k_num = Vec::new();
  try_encode_spi_key_col(
    &[Datum::Numeric(DecimalRef::new(&[2, 1, 0x81, 0x05]))],
    &mut k_num,
  )?;
  let mut expected_num = vec![KeyTag::Numeric as u8];
  ordkey::encode_decimal_i128_base100(15, 1, &mut expected_num)?;
  assert_eq!(k_num, expected_num);
  Ok(())
}
