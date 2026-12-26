//! r8p2: vector index keys must match SQL order with canonical equality and
//! self-delimiting composite framing.

use core::cmp::Ordering;

use anydb_tuple::{
  Error, KeyDatum, VectorFloat32Ref, decode_key, encode_key, encode_key_li, key_datum_len,
};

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
  let datum = KeyDatum::Vector(VectorFloat32Ref::from_f32(value)?);
  let mut out = Vec::new();
  encode_key(&datum, &mut out)?;
  Ok(out)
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
  let vector_key = KeyDatum::Vector(vector);
  let mut first = Vec::new();
  encode_key_li(&[vector_key, KeyDatum::Int(5)], &mut first)?;
  let mut second = Vec::new();
  encode_key_li(&[KeyDatum::Vector(vector), KeyDatum::Int(6)], &mut second)?;
  assert!(first < second, "trailing column must break ties");

  let shorter = VectorFloat32Ref::from_f32(&[1.0])?;
  let mut shorter_key = Vec::new();
  encode_key_li(
    &[KeyDatum::Vector(shorter), KeyDatum::Int(i64::MAX)],
    &mut shorter_key,
  )?;
  let longer = VectorFloat32Ref::from_f32(&[1.0, 0.0])?;
  let mut longer_key = Vec::new();
  encode_key_li(
    &[KeyDatum::Vector(longer), KeyDatum::Int(i64::MIN)],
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
  // Truncated zero-escaped order frame (trailing 0x00 without escape/terminator) and invalid escape byte.
  for raw in [vec![0x15_u8, 0x80, 0x00], vec![0x15_u8, 0x80, 0x00, 0x01]] {
    assert!(matches!(
      decode_key(&mut raw.as_slice()),
      Err(Error::UnexpectedEof("memcomparable bytes"))
    ));
    assert!(matches!(
      key_datum_len(&raw),
      Err(Error::UnexpectedEof("memcomparable bytes"))
    ));
  }

  // Valid order frame with four zero bytes (`[0x00, 0xFF]*4 + [0x00, 0x00]`) missing canonical raw payload.
  let missing_raw = vec![
    0x15_u8, 0x00, 0xFF, 0x00, 0xFF, 0x00, 0xFF, 0x00, 0xFF, 0x00, 0x00,
  ];
  assert!(matches!(
    decode_key(&mut missing_raw.as_slice()),
    Err(Error::UnexpectedEof("vector payload"))
  ));
  assert!(matches!(
    key_datum_len(&missing_raw),
    Err(Error::UnexpectedEof("vector payload"))
  ));
  Ok(())
}
