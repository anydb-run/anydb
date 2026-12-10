//! Clustered values, handle tails and comparable key encoding tests.

use std::error;

use anydb_base::{ColId, Datum, IndexId, JsonbDoc, OwnedDatum, ScopeId, TenantId};
use anydb_index::{
  Error, Handle, INDEX_INT_HANDLE_LEN, IndexEntry, IndexSpec, Row, decode_index_tail,
  decode_unique_value, encode_unique_value,
};
use anydb_tuple::{KeyDatum, encode_key};

mod support;

use support::{row, unique_spec};

type TestResult = Result<(), Box<dyn error::Error>>;

#[test]
fn clustered_value_roundtrip_for_every_handle_width() -> TestResult {
  let int_value = encode_unique_value(&Handle::Int(42))?;
  assert_eq!(int_value.len(), 8);
  assert_eq!(decode_unique_value(&int_value)?, Handle::Int(42));

  for width in 4..=9 {
    let raw: Vec<u8> = (0..width).map(|index| index as u8 + 1).collect();
    let value = encode_unique_value(&Handle::Common(raw.clone()))?;
    assert!(value.starts_with(&[0, 125, 1, 127]));
    assert_eq!(value.len(), 6 + width);
    assert_eq!(decode_unique_value(&value)?, Handle::Common(raw));
  }
  let too_short = encode_unique_value(&Handle::Common(vec![1, 2, 3]));
  assert!(too_short.is_err());
  Ok(())
}

#[test]
fn handle_int_roundtrips_native_big_endian_and_avoids_clustered_header() -> TestResult {
  // These eight bytes start with the clustered v1 prefix `[0, 125, 1, 127]`;
  // TiKV still decodes them as a raw `IntHandle` because the payload is only
  // eight bytes long.
  let value = i64::from_be_bytes([0x00, 0x7d, 0x01, 0x7f, 0x11, 0x22, 0x33, 0x44]);
  let encoded = encode_unique_value(&Handle::Int(value))?;
  assert_eq!(encoded, value.to_be_bytes());
  assert_eq!(decode_unique_value(&encoded)?, Handle::Int(value));

  let spec = unique_spec(false);
  let base = row(b"pk", 7, "x");
  let entry = spec
    .entry(&base, &Handle::Int(value))?
    .ok_or("missing entry")?;
  assert_eq!(spec.decode(&entry)?.handle, Handle::Int(value));
  Ok(())
}

#[test]
fn mode_a_scope_change_index_prefix() -> TestResult {
  let scoped = IndexSpec::new(
    TenantId::new(1),
    1024,
    Some(ScopeId::new(55)),
    IndexId::new(2),
    vec![ColId::new(1)],
  );
  let other = IndexSpec::new(
    TenantId::new(1),
    1024,
    Some(ScopeId::new(56)),
    IndexId::new(2),
    vec![ColId::new(1)],
  );
  let base = row(b"pk", 1, "x");
  let left = scoped
    .entry(&base, &Handle::Common(b"handle".to_vec()))?
    .ok_or("missing")?;
  let right = other
    .entry(&base, &Handle::Common(b"handle".to_vec()))?
    .ok_or("missing")?;
  assert_ne!(left.key, right.key);
  assert!(left.key.starts_with(&scoped.prefix()?));
  assert!(!left.key.starts_with(&other.prefix()?));
  Ok(())
}

#[test]
fn key_datum_orders_int128_and_uint128() -> TestResult {
  let i128_spec = IndexSpec::new(
    TenantId::new(1),
    1024,
    None,
    IndexId::new(5),
    vec![ColId::new(3)],
  );
  let ordered_i128 = [i128::MIN, -1_i128, 0_i128, 1_i128, i128::MAX];
  let mut enc_i128 = Vec::new();
  for val in ordered_i128 {
    let row_val = row(b"k", 1, "x").with_field(ColId::new(3), OwnedDatum::Int128(val.into()));
    let entry = i128_spec
      .entry(&row_val, &Handle::Int(1))?
      .ok_or("missing i128 entry")?;
    enc_i128.push(entry.key);
  }
  for pair in enc_i128.windows(2) {
    assert!(pair[0] < pair[1], "Int128 key ordering failed");
  }

  let ordered_u128 = [0_u128, 1_u128, i128::MAX as u128 + 1, u128::MAX];
  let mut enc_u128 = Vec::new();
  for val in ordered_u128 {
    let row_val = row(b"k", 1, "x").with_field(ColId::new(3), OwnedDatum::Uint128(val.into()));
    let entry = i128_spec
      .entry(&row_val, &Handle::Int(1))?
      .ok_or("missing u128 entry")?;
    enc_u128.push(entry.key);
  }
  for pair in enc_u128.windows(2) {
    assert!(pair[0] < pair[1], "Uint128 key ordering failed");
  }
  Ok(())
}

#[test]
fn numeric_inet_and_jsonb_keys_are_ordered_and_canonical() -> TestResult {
  let spec = IndexSpec::new(
    TenantId::new(1),
    1024,
    None,
    IndexId::new(9),
    vec![ColId::new(1)],
  );
  let key = |value: OwnedDatum| -> Result<Vec<u8>, Error> {
    let row = Row::new().with_field(ColId::new(1), value);
    spec
      .key_of(&row, &Handle::Int(1))?
      .ok_or(Error::InvalidSpec("missing key"))
  };
  let numeric = |text: &str| key(OwnedDatum::Numeric(text.parse().unwrap())).unwrap();
  assert_eq!(numeric("1.5"), numeric("1.50"));
  assert_eq!(numeric("0"), numeric("-0"));
  assert!(numeric("-2") < numeric("-1"));
  assert!(numeric("-1") < numeric("0"));
  assert!(numeric("0") < numeric("1"));
  assert!(numeric("1.5") < numeric("1.51"));
  assert!(numeric("9") < numeric("10"));

  let inet = |text: &str| key(OwnedDatum::Inet(text.parse().unwrap())).unwrap();
  assert_eq!(inet("10.0.0.1/24"), inet("10.0.0.1/24"));
  assert!(inet("10.0.0.0/8") < inet("10.1.0.0/16"));
  assert!(inet("10.0.0.1/8") < inet("10.0.0.0/32"));

  let jsonb = |text: &str| {
    let doc = JsonbDoc::from_json_str(text).unwrap();
    key(Datum::Jsonb(doc.as_ref()).into_owned()).unwrap()
  };
  assert_eq!(jsonb(r#"{"a":1}"#), jsonb(r#"{"a":1}"#));
  assert_ne!(jsonb(r#"{"a":1}"#), jsonb(r#"{"a":2}"#));
  Ok(())
}

#[test]
fn non_unique_integer_handle_tail_carries_the_tikv_int_tag() -> TestResult {
  let spec = IndexSpec::new(
    TenantId::new(1),
    1024,
    None,
    IndexId::new(7),
    vec![ColId::new(1)],
  );
  let base = row(b"pk", 42, "x");
  let entry = spec
    .entry(&base, &Handle::Int(42))?
    .ok_or("missing non-unique entry")?;
  let tail = &entry.key[entry.key.len() - 9..];
  assert_eq!(tail[0], 0x03);
  assert_eq!(spec.decode(&entry)?.handle, Handle::Int(42));
  Ok(())
}

#[test]
fn decode_index_tail_rejects_truncated_int_tag() -> TestResult {
  assert!(decode_index_tail(&[0x03, 1, 2]).is_err());
  let int_tail = Handle::Int(7).encode_index_tail();
  assert_eq!(int_tail.len(), 9);
  assert_eq!(decode_index_tail(&int_tail)?, Handle::Int(7));
  assert_eq!(
    decode_index_tail(b"common-handle")?,
    Handle::Common(b"common-handle".to_vec())
  );
  Ok(())
}

#[test]
fn composite_integer_common_handle_roundtrips_through_index_tail() -> TestResult {
  // `PRIMARY KEY (a int4, b int4)` encodes both columns as tagged integers,
  // so the tail starts with `INT_TAG` yet is twice the integer handle width.
  let mut raw = Vec::new();
  encode_key(&KeyDatum::Int(1), &mut raw)?;
  encode_key(&KeyDatum::Int(2), &mut raw)?;
  assert_eq!(raw.len(), 2 * INDEX_INT_HANDLE_LEN);
  assert_eq!(decode_index_tail(&raw)?, Handle::Common(raw.clone()));

  let handle = Handle::from_pk_tuple(&raw);
  assert_eq!(handle, Handle::Common(raw.clone()));
  assert_eq!(decode_index_tail(&handle.encode_index_tail())?, handle);

  // Truncated and trailing-garbage tails must still be rejected.
  assert!(decode_index_tail(&raw[..INDEX_INT_HANDLE_LEN + 3]).is_err());
  assert!(decode_index_tail(&raw[..raw.len() - 1]).is_err());
  let mut garbage = raw.clone();
  garbage.push(0xff);
  assert!(decode_index_tail(&garbage).is_err());
  let mut sentinel = raw.clone();
  sentinel.push(0x01);
  assert!(decode_index_tail(&sentinel).is_err());
  Ok(())
}

#[test]
fn unique_decode_rejects_handle_tail_without_a_null_key() -> TestResult {
  let spec = unique_spec(false);
  let base = row(b"pk", 9, "x");
  let entry = spec.entry(&base, &Handle::Int(9))?.ok_or("missing entry")?;
  let mut corrupt = IndexEntry {
    key: entry.key.clone(),
    value: entry.value.clone(),
  };
  corrupt.key.push(0x03);
  corrupt.key.extend_from_slice(&9_i64.to_be_bytes());
  assert!(spec.decode(&corrupt).is_err());

  let not_distinct = unique_spec(true);
  let null_row = Row::new().with_field(ColId::new(1), OwnedDatum::Null);
  let entry = not_distinct
    .entry(&null_row, &Handle::Int(1))?
    .ok_or("missing null entry")?;
  let mut corrupt = IndexEntry {
    key: entry.key,
    value: entry.value,
  };
  corrupt.key.push(0x03);
  corrupt.key.extend_from_slice(&1_i64.to_be_bytes());
  assert!(not_distinct.decode(&corrupt).is_err());
  Ok(())
}
