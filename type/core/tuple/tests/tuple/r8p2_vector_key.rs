//! r8p2: vector index keys must match SQL order with canonical equality and
//! self-delimiting composite framing.

use core::cmp::Ordering;

use anydb_tuple::{
  Error, KeyDatum, VectorFloat32Ref, VectorFloat32Val, decode_key, decode_value, encode_key,
  encode_key_li, encode_value, key_datum_len,
};
use ordkey::{encode_bytes, encode_f32_arr};

use super::TestResult;

/// SQL vector comparator: element-wise numeric order, then length.
fn sql_cmp(left: &[f32], right: &[f32]) -> Ordering {
  for (a, b) in left.iter().zip(right) {
    let order = a.partial_cmp(b).unwrap_or(Ordering::Equal);
    if order != Ordering::Equal {
      return order;
    }
  }
  left.len().cmp(&right.len())
}

fn encode_vector(value: &[f32]) -> TestResult<Vec<u8>> {
  let datum = KeyDatum::Vector(VectorFloat32Ref::from_f32(value)?.into());
  let mut out = Vec::new();
  encode_key(&datum, &mut out)?;
  Ok(out)
}

fn encode_raw_order_vec(vals: &[f32]) -> Vec<u8> {
  let mut payload = Vec::with_capacity(vals.len() * 4);
  for &val in vals {
    payload.extend_from_slice(&encode_f32_arr(val));
  }
  let mut out = vec![0x15_u8];
  encode_bytes(&payload, &mut out);
  out
}

fn canonical(value: &[f32]) -> Vec<f32> {
  value
    .iter()
    .map(|element| if *element == 0.0 { 0.0 } else { *element })
    .collect()
}

fn boundary_value_li() -> Vec<f32> {
  vec![
    f32::MIN,
    -1.0e30,
    -1.0,
    -f32::MIN_POSITIVE,
    -f32::from_bits(1),
    -0.0,
    0.0,
    f32::from_bits(1),
    f32::MIN_POSITIVE,
    1.0,
    1.0e30,
    f32::MAX,
  ]
}

fn vector_sample_li() -> Vec<Vec<f32>> {
  let mut out = vec![Vec::new()];
  let value_li = boundary_value_li();
  for &value in &value_li {
    out.push(vec![value]);
  }
  for (index, &left) in value_li.iter().enumerate() {
    for &right in value_li.iter().skip(index) {
      out.push(vec![left, right]);
    }
  }
  // Same-prefix length variants and dimensions crossing the eight-byte group.
  out.push(vec![1.0]);
  out.push(vec![1.0, 0.0]);
  out.push(vec![1.0, -0.0]);
  out.push(vec![1.0, 2.0]);
  out.push(vec![1.0, 2.0, 0.0]);
  out.push(vec![-1.0]);
  out.push(vec![-1.0, 0.0]);
  out.push(vec![1.0, 2.0, 3.0, 4.0]);
  out.push(vec![1.0, 2.0, 3.0, 4.0, 5.0]);
  out.push(vec![1.0; 9]);
  out
}

#[test]
fn r8p2_vector_key_order_and_equality_match_sql() -> TestResult {
  let sample_li = vector_sample_li();
  let mut key_li = Vec::with_capacity(sample_li.len());
  for value in &sample_li {
    let key = encode_vector(value)?;
    assert_eq!(
      key_datum_len(&key)?,
      key.len(),
      "width mismatch for {value:?}"
    );
    let mut cursor = key.as_slice();
    let decoded = decode_key(&mut cursor)?;
    let KeyDatum::Vector(raw) = decoded else {
      return Err(Error::VectorLength(0));
    };
    assert!(cursor.is_empty(), "trailing bytes for {value:?}");
    let expect = canonical(value);
    let got = raw
      .as_raw()
      .as_chunks::<4>()
      .0
      .iter()
      .map(|chunk| f32::from_le_bytes(*chunk))
      .collect::<Vec<_>>();
    assert_eq!(got.len(), expect.len(), "dimension mismatch for {value:?}");
    for (actual, expected) in got.iter().zip(&expect) {
      assert!(
        actual.to_bits() == expected.to_bits(),
        "decoded element mismatch for {value:?}: {actual} vs {expected}"
      );
    }
    key_li.push(key);
  }

  for (left_index, left) in sample_li.iter().enumerate() {
    for (right_index, right) in sample_li.iter().enumerate() {
      let sql_order = sql_cmp(left, right);
      let key_order = key_li[left_index].cmp(&key_li[right_index]);
      assert_eq!(
        key_order, sql_order,
        "byte order mismatch for {left:?} vs {right:?}"
      );
      assert_eq!(
        key_li[left_index] == key_li[right_index],
        sql_order == Ordering::Equal,
        "equality mismatch for {left:?} vs {right:?}"
      );
    }
  }
  Ok(())
}

#[test]
fn r8p2_vector_key_canonical_zero_and_prefix_order() -> TestResult {
  assert_eq!(encode_vector(&[0.0])?, encode_vector(&[-0.0])?);
  assert_eq!(encode_vector(&[1.0, 0.0])?, encode_vector(&[1.0, -0.0])?);
  assert_ne!(encode_vector(&[0.0])?, encode_vector(&[1.0])?);

  let prefix = encode_vector(&[1.0])?;
  let longer_zero = encode_vector(&[1.0, 0.0])?;
  let longer_neg = encode_vector(&[1.0, -1.0])?;
  assert!(prefix < longer_neg, "shorter prefix must sort first");
  assert!(longer_neg < longer_zero, "element order after prefix");
  Ok(())
}

#[test]
fn r8p2_vector_key_composite_following_column_order() -> TestResult {
  let vector = VectorFloat32Ref::from_f32(&[1.0, -0.0])?;
  let vector_key = KeyDatum::Vector(vector.into());
  let mut first = Vec::new();
  encode_key_li(&[vector_key, KeyDatum::Int(5)], &mut first)?;
  let mut second = Vec::new();
  encode_key_li(
    &[KeyDatum::Vector(vector.into()), KeyDatum::Int(6)],
    &mut second,
  )?;
  assert!(first < second, "trailing column must break ties");

  let shorter = VectorFloat32Ref::from_f32(&[1.0])?;
  let mut shorter_key = Vec::new();
  encode_key_li(
    &[KeyDatum::Vector(shorter.into()), KeyDatum::Int(i64::MAX)],
    &mut shorter_key,
  )?;
  let longer = VectorFloat32Ref::from_f32(&[1.0, 0.0])?;
  let mut longer_key = Vec::new();
  encode_key_li(
    &[KeyDatum::Vector(longer.into()), KeyDatum::Int(i64::MIN)],
    &mut longer_key,
  )?;
  assert!(
    shorter_key < longer_key,
    "vector order must precede the following column"
  );
  Ok(())
}

#[test]
fn r8p2_vector_key_rejects_malformed_order_payload() -> TestResult {
  // Truncated zero-escaped order frame, trailing escape, and invalid escape after valid escape.
  for raw in [
    vec![0x15_u8, 0x80, 0x00],
    vec![0x15_u8, 0x80, 0x00, 0x01],
    vec![0x15_u8, 0x00, 0xFF],
    vec![0x15_u8, 0x00, 0xFF, 0x00, 0x02],
  ] {
    assert!(matches!(
      decode_key(&mut raw.as_slice()),
      Err(Error::UnexpectedEof("memcomparable bytes"))
    ));
    assert!(matches!(
      key_datum_len(&raw),
      Err(Error::UnexpectedEof("memcomparable bytes"))
    ));
  }

  // Non-multiple-of-4 decoded frame length must be rejected for both plain and escaped frames.
  for (unaligned, expected_len) in [
    (vec![0x15_u8, 0x80, 0x01, 0x02, 0x00, 0x00], 3_usize),
    (vec![0x15_u8, 0x00, 0xFF, 0x80, 0x00, 0x00], 2_usize),
  ] {
    assert!(matches!(
      decode_key(&mut unaligned.as_slice()),
      Err(Error::VectorLength(len)) if len == expected_len
    ));
    assert!(matches!(
      key_datum_len(&unaligned),
      Err(Error::VectorLength(len)) if len == expected_len
    ));
  }

  // Four zero order bytes (`[0x00, 0xFF]*4 + [0x00, 0x00]`) decode to `-NaN` and must be rejected.
  let nan_zero_ord = vec![
    0x15_u8, 0x00, 0xFF, 0x00, 0xFF, 0x00, 0xFF, 0x00, 0xFF, 0x00, 0x00,
  ];
  assert!(matches!(
    decode_key(&mut nan_zero_ord.as_slice()),
    Err(Error::VectorNotFinite(0))
  ));
  assert!(matches!(
    key_datum_len(&nan_zero_ord),
    Err(Error::VectorNotFinite(0))
  ));

  // Both zero-free (fast path) and zero-escaped payloads must reject truncation,
  // non-canonical `-0.0`, and non-finite elements (`NaN`, `+/-Infinity`).
  let zero_free = f32::from_bits(0x3F81_0101);
  for sample in [vec![zero_free; 128], vec![0.0_f32, 1.5, -2.5, 0.0]] {
    let encoded = encode_vector(&sample)?;
    let mut truncated = encoded;
    truncated.pop();
    assert!(matches!(
      decode_key(&mut truncated.as_slice()),
      Err(Error::UnexpectedEof("memcomparable bytes"))
    ));
    assert!(matches!(
      key_datum_len(&truncated),
      Err(Error::UnexpectedEof("memcomparable bytes"))
    ));

    for bad_idx in [0_usize, sample.len() - 1] {
      let mut neg_zero = sample.clone();
      neg_zero[bad_idx] = -0.0;
      let bad_neg_zero = encode_raw_order_vec(&neg_zero);
      assert!(matches!(
        decode_key(&mut bad_neg_zero.as_slice()),
        Err(Error::InvalidLength {
          kind: "vector key payload",
          ..
        })
      ));
      assert!(matches!(
        key_datum_len(&bad_neg_zero),
        Err(Error::InvalidLength {
          kind: "vector key payload",
          ..
        })
      ));

      for non_finite in [f32::NAN, f32::INFINITY, f32::NEG_INFINITY] {
        let mut with_nf = sample.clone();
        with_nf[bad_idx] = non_finite;
        let bad_nf = encode_raw_order_vec(&with_nf);
        assert!(matches!(
          decode_key(&mut bad_nf.as_slice()),
          Err(Error::VectorNotFinite(idx)) if idx == bad_idx
        ));
        assert!(matches!(
          key_datum_len(&bad_nf),
          Err(Error::VectorNotFinite(idx)) if idx == bad_idx
        ));
      }
    }
  }
  Ok(())
}

#[test]
fn r8p2_vector_key_1536_dim_single_section_size_and_roundtrip() -> TestResult {
  let zero_free = f32::from_bits(0x3F81_0101);
  let sample = vec![zero_free; 1536];
  let encoded = encode_vector(&sample)?;
  assert!(
    encoded.len() <= 6152,
    "1536-dim single-section key len {} exceeds 6152 B",
    encoded.len()
  );
  assert_eq!(key_datum_len(&encoded)?, encoded.len());

  let mut cursor = encoded.as_slice();
  let KeyDatum::Vector(val) = decode_key(&mut cursor)? else {
    return Err(Error::VectorLength(0));
  };
  assert!(cursor.is_empty());
  assert!(matches!(val, VectorFloat32Val::Owned(_)));
  let decoded_bits: Vec<u32> = val
    .as_raw()
    .as_chunks::<4>()
    .0
    .iter()
    .map(|chunk| u32::from_le_bytes(*chunk))
    .collect();
  let expected_bits: Vec<u32> = sample.iter().map(|v| v.to_bits()).collect();
  assert_eq!(decoded_bits, expected_bits);

  // Value codec remains zero-copy (`Borrowed`) and preserves raw `-0.0` bits.
  let raw_zero = VectorFloat32Ref::from_f32(&[-0.0, 1.5])?;
  let mut val_buf = Vec::new();
  encode_value(&KeyDatum::Vector(raw_zero.into()), &mut val_buf)?;
  let mut val_cursor = val_buf.as_slice();
  let KeyDatum::Vector(decoded_val) = decode_value(&mut val_cursor)? else {
    return Err(Error::VectorLength(0));
  };
  assert!(val_cursor.is_empty());
  assert!(matches!(decoded_val, VectorFloat32Val::Borrowed(_)));
  assert_eq!(decoded_val.as_raw(), raw_zero.as_raw());
  Ok(())
}

#[test]
fn r8p2_vector_key_high_dim_batches_preserve_order_and_bits() -> TestResult {
  for dim in [1_usize, 128, 1536] {
    let mut base = Vec::with_capacity(dim);
    for idx in 0..dim {
      let val = match idx % 4 {
        0 => 0.0,
        1 => -f32::from_bits(1),
        2 => 1.25 + idx as f32,
        _ => -(0.5 + idx as f32),
      };
      base.push(val);
    }
    let mut greater = base.clone();
    greater[dim - 1] += 1.0;

    let base_key = encode_vector(&base)?;
    let greater_key = encode_vector(&greater)?;
    assert_eq!(key_datum_len(&base_key)?, base_key.len());
    assert_eq!(key_datum_len(&greater_key)?, greater_key.len());
    assert_eq!(base_key.cmp(&greater_key), sql_cmp(&base, &greater));

    let mut cursor = base_key.as_slice();
    let KeyDatum::Vector(decoded) = decode_key(&mut cursor)? else {
      return Err(Error::VectorLength(0));
    };
    assert!(cursor.is_empty());
    let decoded_bits: Vec<u32> = decoded
      .as_raw()
      .as_chunks::<4>()
      .0
      .iter()
      .map(|chunk| u32::from_le_bytes(*chunk))
      .collect();
    let expected_bits: Vec<u32> = canonical(&base).iter().map(|v| v.to_bits()).collect();
    assert_eq!(decoded_bits, expected_bits);
  }
  Ok(())
}

#[test]
fn r8p2_vector_key_batch_boundaries_and_composite_decode() -> TestResult {
  let zero_free = f32::from_bits(0x3F81_0101);
  for dim in [0_usize, 63, 64, 65, 127, 128, 129] {
    for with_zero in [false, true] {
      let mut sample = vec![zero_free; dim];
      if with_zero && dim > 0 {
        sample[0] = -0.0;
        sample[dim - 1] = 0.0;
      }
      let vec_ref = VectorFloat32Ref::from_f32(&sample)?;
      let mut encoded = Vec::new();
      encode_key_li(
        &[KeyDatum::Vector(vec_ref.into()), KeyDatum::Int(-77)],
        &mut encoded,
      )?;

      let vec_width = key_datum_len(&encoded)?;
      let mut cursor = encoded.as_slice();
      let KeyDatum::Vector(decoded) = decode_key(&mut cursor)? else {
        return Err(Error::VectorLength(0));
      };
      assert_eq!(encoded.len() - cursor.len(), vec_width);
      let KeyDatum::Int(tail) = decode_key(&mut cursor)? else {
        return Err(Error::InvalidTag(0));
      };
      assert_eq!(tail, -77);
      assert!(cursor.is_empty());

      let decoded_bits: Vec<u32> = decoded
        .as_raw()
        .as_chunks::<4>()
        .0
        .iter()
        .map(|chunk| u32::from_le_bytes(*chunk))
        .collect();
      let expected_bits: Vec<u32> = canonical(&sample).iter().map(|v| v.to_bits()).collect();
      assert_eq!(decoded_bits, expected_bits);
    }
  }
  Ok(())
}
