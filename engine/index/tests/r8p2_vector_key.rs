//! r8p2: ordinary vector indexes encode comparable keys in SQL order, share
//! one key for numerically equal values, and keep raw INCLUDE payloads.

use core::cmp::Ordering;
use std::error;

use anydb_base::{ColId, HandleKind, IndexId, OrgId, OwnedDatum, SqlType};
use anydb_index::{
  Error, Handle, IndexSpec, Row, ScalarValue, is_tikv_index_wire, key_datum,
};
use anydb_tuple::{KeyDatum, encode_key};

type TestResult = Result<(), Box<dyn error::Error>>;
type BoxResult<T> = Result<T, Box<dyn error::Error>>;

fn sql_cmp(left: &[f32], right: &[f32]) -> Ordering {
  for (a, b) in left.iter().zip(right) {
    let order = a.partial_cmp(b).unwrap_or(Ordering::Equal);
    if order != Ordering::Equal {
      return order;
    }
  }
  left.len().cmp(&right.len())
}

fn vector_row(value: Vec<f32>) -> Row {
  Row::new().with_field(ColId::new(1), OwnedDatum::Vector(value))
}

fn encode_datum(value: &[f32]) -> BoxResult<Vec<u8>> {
  let mut out = Vec::new();
  encode_key(
    &KeyDatum::Vector(anydb_tuple::VectorFloat32Ref::from_f32(value)?),
    &mut out,
  )?;
  Ok(out)
}

#[test]
fn r8p2_index_vector_key_order_matches_sql_comparator() -> TestResult {
  let spec = IndexSpec::new(
    OrgId::new(1),
    1024,
    None,
    IndexId::new(31),
    vec![ColId::new(1)],
  )
  .with_unique(true);
  let handle = Handle::Int(1);
  let sample_li = vec![
    Vec::new(),
    vec![-1.0],
    vec![-0.0],
    vec![0.0],
    vec![1.0],
    vec![1.0, -0.0],
    vec![1.0, 0.0],
    vec![1.0, 2.0],
    vec![1.0, 2.0, 0.0],
    vec![2.0],
    vec![f32::MAX],
    vec![f32::MIN],
  ];
  let mut key_li = Vec::with_capacity(sample_li.len());
  for value in &sample_li {
    let entry = spec
      .entry(&vector_row(value.clone()), &handle)?
      .ok_or(Error::CorruptEntry("missing vector entry"))?;
    let decoded = spec.decode(&entry)?;
    let ScalarValue::Vector(decoded_value) = decoded.key_li.first().ok_or(Error::CorruptEntry(
      "missing vector key column",
    ))? else {
      return Err(Error::CorruptEntry("vector key decoded as another type").into());
    };
    assert_eq!(
      decoded_value,
      &value
        .iter()
        .map(|element| if *element == 0.0 { 0.0 } else { *element })
        .collect::<Vec<_>>(),
      "decoded vector mismatch for {value:?}"
    );
    key_li.push(entry.key);
  }
  for (left_index, left) in sample_li.iter().enumerate() {
    for (right_index, right) in sample_li.iter().enumerate() {
      let expected = sql_cmp(left, right);
      assert_eq!(
        key_li[left_index].cmp(&key_li[right_index]),
        expected,
        "index key order mismatch for {left:?} vs {right:?}"
      );
      assert_eq!(
        key_li[left_index] == key_li[right_index],
        expected == Ordering::Equal,
        "index key equality mismatch for {left:?} vs {right:?}"
      );
    }
  }
  Ok(())
}

#[test]
fn r8p2_index_vector_key_zero_equality_and_unique_probe() -> TestResult {
  let spec = IndexSpec::new(
    OrgId::new(1),
    1024,
    None,
    IndexId::new(32),
    vec![ColId::new(1)],
  )
  .with_unique(true);
  let handle = Handle::Int(1);
  let positive = spec
    .entry(&vector_row(vec![0.0]), &handle)?
    .ok_or(Error::CorruptEntry("missing positive zero entry"))?;
  let negative = spec
    .entry(&vector_row(vec![-0.0]), &handle)?
    .ok_or(Error::CorruptEntry("missing negative zero entry"))?;
  assert_eq!(positive.key, negative.key, "zeros must share one unique key");

  let probe_pos = spec
    .equality_prefix(&[anydb_base::Datum::Vector(&[0.0])])?
    .ok_or(Error::CorruptEntry("missing equality prefix"))?;
  let probe_neg = spec
    .equality_prefix(&[anydb_base::Datum::Vector(&[-0.0])])?
    .ok_or(Error::CorruptEntry("missing equality prefix"))?;
  assert_eq!(probe_pos, probe_neg);
  assert_eq!(probe_pos, positive.key);

  let raw_pos = encode_datum(&[0.0])?;
  let raw_neg = encode_datum(&[-0.0])?;
  assert_eq!(raw_pos, raw_neg);
  let mut datum_pos = Vec::new();
  encode_key(
    &key_datum(anydb_base::Datum::Vector(&[0.0]))?,
    &mut datum_pos,
  )?;
  let mut datum_neg = Vec::new();
  encode_key(
    &key_datum(anydb_base::Datum::Vector(&[-0.0]))?,
    &mut datum_neg,
  )?;
  assert_eq!(datum_pos, datum_neg);
  Ok(())
}

#[test]
fn r8p2_index_vector_composite_following_columns() -> TestResult {
  let spec = IndexSpec::new(
    OrgId::new(1),
    1024,
    None,
    IndexId::new(33),
    vec![ColId::new(1), ColId::new(2)],
  )
  .with_unique(true);
  let handle = Handle::Int(1);
  let row = |vector: Vec<f32>, tail: i64| {
    vector_row(vector).with_field(ColId::new(2), OwnedDatum::Int8(tail))
  };
  let entry = |vector: Vec<f32>, tail: i64| -> BoxResult<Vec<u8>> {
    Ok(
      spec
        .entry(&row(vector, tail), &handle)?
        .ok_or(Error::CorruptEntry("missing composite entry"))?
        .key,
    )
  };
  let first = entry(vec![1.0, -0.0], 10)?;
  let second = entry(vec![1.0, 0.0], 11)?;
  assert!(first < second, "trailing int column must break ties");

  let shorter_max = entry(vec![1.0], i64::MAX)?;
  let longer_min = entry(vec![1.0, 0.0], i64::MIN)?;
  assert!(
    shorter_max < longer_min,
    "vector prefix order must precede the following column"
  );
  Ok(())
}

#[test]
fn r8p2_index_vector_include_keeps_raw_sign_bits() -> TestResult {
  let spec = IndexSpec::new(
    OrgId::new(1),
    1024,
    None,
    IndexId::new(34),
    vec![ColId::new(1)],
  )
  .with_unique(false)
  .with_include(vec![ColId::new(2)])
  .with_handle_kind(HandleKind::CommonHandle);
  let base_row = Row::new()
    .with_field(ColId::new(1), OwnedDatum::Int8(7))
    .with_field(ColId::new(2), OwnedDatum::Vector(vec![-0.0, 1.0]));
  let handle = Handle::Common(vec![1, 2, 3, 4]);
  let entry = spec
    .entry(&base_row, &handle)?
    .ok_or(Error::CorruptEntry("missing include entry"))?;
  let decoded = spec.decode(&entry)?;
  let ScalarValue::Vector(raw) = decoded
    .include_li
    .first()
    .ok_or(Error::CorruptEntry("missing vector include"))?
  else {
    return Err(Error::CorruptEntry("vector include decoded as another type").into());
  };
  assert_eq!(raw.len(), 2);
  assert!(raw[0] == 0.0 && raw[0].is_sign_negative(), "raw sign lost");
  assert_eq!(raw[1], 1.0);
  Ok(())
}

#[test]
fn r8p2_vector_index_is_not_tikv_wire_pushable() {
  assert!(!is_tikv_index_wire(SqlType::Vector));
}
