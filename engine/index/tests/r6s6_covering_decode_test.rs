//! Selective covering index decoding tests for `anydb_index`.

use std::error;

use anydb_base::{ColId, HandleKind, IndexId, OwnedDatum, ScopeId, SqlType, TenantId};
use anydb_index::{Handle, IndexEntry, IndexSpec, Row, ScalarValue};

type TestResult = Result<(), Box<dyn error::Error>>;

#[test]
fn selective_decode_skips_unneeded_include_and_validates_structure() -> TestResult {
  let spec = IndexSpec::new(
    TenantId::new(1),
    1024,
    None,
    IndexId::new(7),
    vec![ColId::new(2), ColId::new(3)],
  )
  .with_include(vec![ColId::new(4), ColId::new(5)]);

  let row = Row::new()
    .with_field(ColId::new(2), OwnedDatum::Int8(42))
    .with_field(ColId::new(3), OwnedDatum::Int4(9))
    .with_field(ColId::new(4), OwnedDatum::Int4(100))
    .with_field(ColId::new(5), OwnedDatum::Text("payload".into()));
  let entry = spec.entry(&row, &Handle::Int(11))?.ok_or("missing entry")?;

  let mut key_buf = Vec::new();
  let mut inc_buf = Vec::new();
  spec.decode_covering_bytes_into(
    &entry.key,
    &entry.value,
    (&[0], &[]),
    &mut key_buf,
    &mut inc_buf,
  )?;
  assert_eq!(key_buf, vec![ScalarValue::Int(42)]);
  assert!(inc_buf.is_empty());

  spec.decode_covering_bytes_into(
    &entry.key,
    &entry.value,
    (&[1], &[1]),
    &mut key_buf,
    &mut inc_buf,
  )?;
  assert_eq!(key_buf, vec![ScalarValue::Int(9)]);
  assert_eq!(inc_buf, vec![ScalarValue::Raw(b"payload".to_vec())]);

  let mut corrupt_val = entry.value.clone();
  corrupt_val[0] = 0x7f;
  assert!(
    spec
      .decode_covering_bytes_into(
        &entry.key,
        &corrupt_val,
        (&[0], &[]),
        &mut key_buf,
        &mut inc_buf
      )
      .is_err()
  );
  Ok(())
}

#[test]
fn selective_decode_handles_unique_nulls_common_handle_and_scoped() -> TestResult {
  let spec = IndexSpec::new(
    TenantId::new(1),
    1024,
    Some(ScopeId(3)),
    IndexId::new(8),
    vec![ColId::new(2)],
  )
  .with_handle_kind(HandleKind::CommonHandle)
  .with_unique(true)
  .with_include(vec![ColId::new(3)]);

  let handle = Handle::Common(vec![1, 2, 3, 4]);
  let row_non_null = Row::new()
    .with_field(ColId::new(2), OwnedDatum::Int8(7))
    .with_field(ColId::new(3), OwnedDatum::Text("u".into()));
  let e1 = spec
    .entry(&row_non_null, &handle)?
    .ok_or("missing unique entry")?;

  let row_null = Row::new()
    .with_field(ColId::new(2), OwnedDatum::Null)
    .with_field(ColId::new(3), OwnedDatum::Text("n".into()));
  let e2 = spec
    .entry(&row_null, &handle)?
    .ok_or("missing demoted null entry")?;

  let mut key_buf = Vec::new();
  let mut inc_buf = Vec::new();
  spec.decode_covering_bytes_into(&e1.key, &e1.value, (&[0], &[0]), &mut key_buf, &mut inc_buf)?;
  assert_eq!(key_buf, vec![ScalarValue::Int(7)]);
  assert_eq!(inc_buf, vec![ScalarValue::Raw(b"u".to_vec())]);

  spec.decode_covering_bytes_into(&e2.key, &e2.value, (&[0], &[0]), &mut key_buf, &mut inc_buf)?;
  assert_eq!(key_buf, vec![ScalarValue::Null]);
  assert_eq!(inc_buf, vec![ScalarValue::Raw(b"n".to_vec())]);

  // Truncated INCLUDE payload must error when include column is requested.
  let truncated = IndexEntry {
    key: e1.key.clone(),
    value: e1.value[..e1.value.len() - 1].to_vec(),
  };
  assert!(
    spec
      .decode_covering_bytes_into(
        &truncated.key,
        &truncated.value,
        (&[0], &[0]),
        &mut key_buf,
        &mut inc_buf,
      )
      .is_err()
  );
  Ok(())
}

#[test]
fn scalar_value_type_classification_rejects_normalized_keys() {
  assert!(ScalarValue::is_covering_key_type(SqlType::Int8));
  assert!(ScalarValue::is_covering_key_type(SqlType::Int4));
  assert!(ScalarValue::is_covering_key_type(SqlType::Bool));
  assert!(!ScalarValue::is_covering_key_type(SqlType::Float8));
  assert!(!ScalarValue::is_covering_key_type(SqlType::Numeric));
  assert!(!ScalarValue::is_covering_key_type(SqlType::Jsonb));
  assert!(!ScalarValue::is_covering_key_type(SqlType::Text));

  assert!(ScalarValue::is_covering_include_type(SqlType::Text));
  assert!(ScalarValue::is_covering_include_type(SqlType::Numeric));
  assert!(ScalarValue::is_covering_include_type(SqlType::Jsonb));
  assert!(ScalarValue::is_covering_include_type(SqlType::Int4Array));
  assert!(!ScalarValue::is_covering_include_type(SqlType::Unknown));
}
