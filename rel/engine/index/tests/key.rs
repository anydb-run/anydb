//! Clustered values, handle tails and comparable key encoding tests.

use std::error;

use anydb_base::{
  ColId, Datum, HandleKind, IndexId, JsonbDoc, OrgId, OwnedDatum, SqlInterval, inet_cmp,
};
use anydb_index::{
  Error, Handle, INDEX_INT_HANDLE_LEN, IndexEntry, IndexKeyBuf, IndexSpec, Row, ScalarValue,
  decode_index_tail, decode_unique_value, encode_key_col_into, encode_unique_value,
  encode_value_datum, include_datum, key_datum,
};
use anydb_tuple::{KeyDatum, encode_key, encode_value};
use uuid::Uuid;

mod support;

use support::{row, unique_spec};

type TestResult = Result<(), Box<dyn error::Error>>;

fn index_tail(handle: &Handle) -> Vec<u8> {
  let mut out = Vec::new();
  handle.write_index_tail(&mut out);
  out
}

#[test]
fn clustered_value_roundtrip_for_every_handle_width() -> TestResult {
  let int_value = encode_unique_value(&Handle::Int(42))?;
  assert_eq!(int_value.len(), 8);
  assert_eq!(
    decode_unique_value(&int_value, HandleKind::IntHandle)?,
    Handle::Int(42)
  );

  for width in 1..=9 {
    let raw: Vec<u8> = (0..width).map(|index| index as u8 + 1).collect();
    let value = encode_unique_value(&Handle::Common(raw.clone()))?;
    assert!(value.starts_with(&[0, 125, 1, 127]));
    assert_eq!(value.len(), 6 + width);
    assert_eq!(
      decode_unique_value(&value, HandleKind::CommonHandle)?,
      Handle::Common(raw)
    );
  }

  // Three-byte handles carry the same versioned header: the raw byte pair
  // `[1, 2, 3]` and the empty-string key datum `[0x01, 0x00, 0x00]`.
  for raw in [vec![1, 2, 3], vec![0x01, 0x00, 0x00]] {
    let value = encode_unique_value(&Handle::Common(raw.clone()))?;
    assert!(value.starts_with(&[0, 125, 1, 127]));
    assert_eq!(value.len(), 6 + raw.len());
    assert_eq!(
      decode_unique_value(&value, HandleKind::CommonHandle)?,
      Handle::Common(raw)
    );
  }

  // A nine-byte empty-string clustered value never decodes as an `IntHandle`,
  // so total width alone never selects the handle kind.
  let empty_value = encode_unique_value(&Handle::Common(vec![0x01, 0x00, 0x00]))?;
  assert_eq!(empty_value.len(), 9);
  assert!(matches!(
    decode_unique_value(&empty_value, HandleKind::IntHandle),
    Err(Error::CorruptEntry(_))
  ));

  // A zero-byte handle is rejected on both the encoding and decoding side.
  assert!(matches!(
    encode_unique_value(&Handle::Common(Vec::new())),
    Err(Error::Tuple(_))
  ));
  assert!(matches!(
    decode_unique_value(&[0, 125, 1, 127, 0, 0], HandleKind::CommonHandle),
    Err(Error::CorruptEntry(_))
  ));

  // Legacy nine-byte payloads never decode: a raw integer payload does not open
  // with the clustered head, and a forged frame whose declared length differs
  // from its trailing bytes is malformed rather than an old format.
  for bad in [
    [0x80_u8, 0, 0, 0, 0, 0, 0, 1, 0x01],
    [0, 125, 1, 127, 0, 4, 1, 2, 3],
  ] {
    assert!(matches!(
      decode_unique_value(&bad, HandleKind::CommonHandle),
      Err(Error::CorruptEntry(_))
    ));
  }
  Ok(())
}

#[test]
fn handle_int_roundtrips_native_big_endian_and_avoids_clustered_header() -> TestResult {
  // These eight bytes start with the clustered v1 prefix `[0, 125, 1, 127]`;
  // they still decode as a raw `IntHandle` because the payload is only
  // eight bytes long.
  let value = i64::from_be_bytes([0x00, 0x7d, 0x01, 0x7f, 0x11, 0x22, 0x33, 0x44]);
  let encoded = encode_unique_value(&Handle::Int(value))?;
  assert_eq!(encoded, value.to_be_bytes());
  assert_eq!(
    decode_unique_value(&encoded, HandleKind::IntHandle)?,
    Handle::Int(value)
  );

  let spec = unique_spec(false);
  let base = row(b"pk", 7, "x");
  let entry = spec
    .entry(&base, &Handle::Int(value))?
    .ok_or("missing entry")?;
  assert_eq!(spec.decode(&entry)?.handle, Handle::Int(value));
  Ok(())
}

#[test]
fn key_datum_orders_int128_and_uint128() -> TestResult {
  let i128_spec = IndexSpec::new(OrgId::new(1), 4096, IndexId::new(5), vec![ColId::new(3)]);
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
  let spec = IndexSpec::new(OrgId::new(1), 4096, IndexId::new(9), vec![ColId::new(1)]);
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
  assert!(inet("10.0.0.0/8") < inet("10.1.0.0/16"));
  assert!(inet("10.0.0.1/8") < inet("10.0.0.0/32"));
  let cmp = |left: &str, right: &str| {
    let left_net = left.parse().unwrap();
    let right_net = right.parse().unwrap();
    inet_cmp(&left_net, &right_net)
  };
  for (left, right) in [
    ("10.0.0.1/8", "10.0.0.0/32"),
    ("10.0.0.2/24", "10.0.0.1/24"),
    ("10.0.0.0/8", "10.0.0.0/16"),
    ("10.0.0.0/22", "10.0.0.128/25"),
    ("255.255.255.255/32", "::/0"),
    ("fd00::1/16", "fd00::/16"),
    ("192.168.1.0/24", "192.168.1.0/24"),
  ] {
    assert_eq!(
      cmp(left, right),
      inet(left).cmp(&inet(right)),
      "{left} vs {right}"
    );
  }

  let jsonb = |text: &str| {
    let doc = JsonbDoc::from_json_str(text).unwrap();
    key(Datum::Jsonb(doc.as_ref()).into_owned()).unwrap()
  };
  assert_eq!(jsonb(r#"{"a":1,"b":2.0}"#), jsonb(r#"{"b": 2, "a": 1.0}"#));
  assert_ne!(jsonb(r#"{"a":1}"#), jsonb(r#"{"a":2}"#));
  assert_ne!(jsonb(r#"{"a":1}"#), jsonb(r#"{"a":"1"}"#));
  Ok(())
}

#[test]
fn jsonb_equality_key_is_independent_of_number_spelling() -> TestResult {
  let key = |text: &str| -> Vec<u8> {
    let doc = JsonbDoc::from_json_str(text).unwrap();
    let mut out = Vec::new();
    doc.as_ref().write_canonical_key(&mut out);
    out
  };
  for (left, right) in [
    ("1", "1.0"),
    ("-0", "0"),
    ("1e999999", "10e999998"),
    (
      r#"[1, {"a": 1.0, "b": [2]}]"#,
      r#"[1.00, {"b": [2.0], "a": 1}]"#,
    ),
  ] {
    assert_eq!(key(left), key(right), "{left} vs {right}");
  }
  assert_ne!(key("1"), key(r#""1""#));
  assert_ne!(key(r#"{"a":1}"#), key(r#"{"a":"1"}"#));
  Ok(())
}

#[test]
fn non_unique_integer_handle_tail_carries_int_tag() -> TestResult {
  let spec = IndexSpec::new(OrgId::new(1), 4096, IndexId::new(7), vec![ColId::new(1)]);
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
fn decode_index_tail_routes_by_handle_kind() -> TestResult {
  assert!(matches!(
    decode_index_tail(&[0x03, 1, 2], HandleKind::IntHandle),
    Err(Error::CorruptEntry(_))
  ));
  let int_tail = index_tail(&Handle::Int(7));
  assert_eq!(int_tail.len(), 9);
  assert_eq!(
    decode_index_tail(&int_tail, HandleKind::IntHandle)?,
    Handle::Int(7)
  );
  assert_eq!(
    decode_index_tail(b"common-handle", HandleKind::CommonHandle)?,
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
  assert_eq!(
    decode_index_tail(&raw, HandleKind::CommonHandle)?,
    Handle::Common(raw.clone())
  );

  let handle = Handle::from_pk_suffix(&raw, HandleKind::CommonHandle)?;
  assert_eq!(handle, Handle::Common(raw.clone()));
  assert_eq!(
    decode_index_tail(&index_tail(&handle), HandleKind::CommonHandle)?,
    handle
  );

  // A common handle is opaque bytes: every suffix length stays a valid handle.
  for prefix_len in [INDEX_INT_HANDLE_LEN + 3, raw.len() - 1, raw.len()] {
    let truncated = &raw[..prefix_len];
    assert_eq!(
      decode_index_tail(truncated, HandleKind::CommonHandle)?,
      Handle::Common(truncated.to_vec())
    );
  }
  // The same tail routed as an integer handle is rejected.
  assert!(matches!(
    decode_index_tail(&raw, HandleKind::IntHandle),
    Err(Error::CorruptEntry(_))
  ));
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
  assert!(matches!(spec.decode(&corrupt), Err(Error::CorruptEntry(_))));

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
  assert!(matches!(
    not_distinct.decode(&corrupt),
    Err(Error::CorruptEntry(_))
  ));
  Ok(())
}

#[test]
fn composite_int_tagged_common_handle_tail_is_accepted() -> TestResult {
  let mut tail = Vec::new();
  encode_key(&KeyDatum::Int(5), &mut tail)?;
  encode_key(&KeyDatum::Int(6), &mut tail)?;
  assert_eq!(
    decode_index_tail(&tail, HandleKind::CommonHandle)?,
    Handle::Common(tail.clone())
  );

  // A common handle is opaque bytes, so a partial trailing datum is preserved
  // rather than reinterpreted as an integer handle.
  let mut extended = tail;
  extended.push(0x03);
  assert_eq!(
    decode_index_tail(&extended, HandleKind::CommonHandle)?,
    Handle::Common(extended)
  );
  Ok(())
}

#[test]
fn numeric_key_edges_stay_fallible_and_never_emit_an_empty_key() -> TestResult {
  for text in ["1e100000", "-1e100000", "1e-16000", "-1e-16000"] {
    let value: anydb_base::SqlDecimal = text.parse()?;
    let key = key_datum(Datum::Numeric(&value))?;
    let KeyDatum::Bytea(raw) = key else {
      return Err("numeric key is not bytea".into());
    };
    assert!(!raw.is_empty(), "{text}");
  }
  Ok(())
}

fn bytea_payload(key: KeyDatum<'_>) -> Result<Vec<u8>, Box<dyn error::Error>> {
  let KeyDatum::Bytea(raw) = key else {
    return Err("expected bytea key datum".into());
  };
  Ok(raw.into_owned())
}

#[test]
fn stack_key_and_value_encoding_matches_owned_helpers_and_roundtrips() -> TestResult {
  let int128 = i128::MIN / 3;
  let uint128 = u128::MAX / 7;
  let key_case_li = [
    OwnedDatum::Uuid(Uuid::from_bytes([
      0x00, 0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x88, 0x99, 0xaa, 0xbb, 0xcc, 0xdd, 0xee,
      0xff,
    ])),
    OwnedDatum::Int128(int128.into()),
    OwnedDatum::Uint128(uint128.into()),
  ];
  for owned in &key_case_li {
    let datum = owned.as_datum();
    let mut stack_key = IndexKeyBuf::new();
    encode_key_col_into(datum, &mut stack_key)?;
    let mut owned_key = Vec::new();
    encode_key(&key_datum(datum)?, &mut owned_key)?;
    assert_eq!(stack_key.as_slice(), owned_key.as_slice());

    let mut stack_value = Vec::new();
    encode_value_datum(datum, &mut stack_value)?;
    let mut owned_value = Vec::new();
    encode_value(&include_datum(datum)?, &mut owned_value)?;
    assert_eq!(stack_value, owned_value);

    let spec = IndexSpec::new(OrgId::new(1), 4096, IndexId::new(11), vec![ColId::new(1)]);
    let row = Row::new().with_field(ColId::new(1), owned.clone());
    let entry = spec.entry(&row, &Handle::Int(1))?.ok_or("missing entry")?;
    let decoded = spec.decode(&entry)?;
    assert_eq!(decoded.handle, Handle::Int(1));
    assert_eq!(
      decoded.key_li,
      vec![ScalarValue::Raw(bytea_payload(key_datum(datum)?)?)]
    );
  }

  let include_case_li = [
    OwnedDatum::Uuid(Uuid::from_bytes([0x7f; 16])),
    OwnedDatum::Int128(int128.into()),
    OwnedDatum::Uint128(uint128.into()),
    OwnedDatum::TimeTz(9_000_000, -1800),
    OwnedDatum::Interval(SqlInterval {
      month: -14,
      day: 9,
      micro: 123_456_789,
    }),
  ];
  let include_spec = IndexSpec::new(OrgId::new(1), 4096, IndexId::new(12), vec![ColId::new(1)])
    .with_include(vec![ColId::new(2)]);
  for owned in &include_case_li {
    let datum = owned.as_datum();
    let mut stack_value = Vec::new();
    encode_value_datum(datum, &mut stack_value)?;
    let mut owned_value = Vec::new();
    encode_value(&include_datum(datum)?, &mut owned_value)?;
    assert_eq!(stack_value, owned_value);

    let row = Row::new()
      .with_field(ColId::new(1), OwnedDatum::Int8(1))
      .with_field(ColId::new(2), owned.clone());
    let entry = include_spec
      .entry(&row, &Handle::Int(1))?
      .ok_or("missing include entry")?;
    let decoded = include_spec.decode(&entry)?;
    assert_eq!(decoded.key_li, vec![ScalarValue::Int(1)]);
    assert_eq!(
      decoded.include_li,
      vec![ScalarValue::Raw(bytea_payload(include_datum(datum)?)?)]
    );
  }

  let uuid_spec = IndexSpec::new(OrgId::new(1), 4096, IndexId::new(13), vec![ColId::new(1)]);
  let mut raw_li = [[0_u8; 16]; 3];
  raw_li[0][..12].copy_from_slice(&[0xde, 0xad, 0xbe, 0xef, 0, 1, 2, 3, 4, 5, 6, 7]);
  raw_li[0][15] = 0x01;
  raw_li[1][..12].copy_from_slice(&[0xde, 0xad, 0xbe, 0xef, 0, 1, 2, 3, 4, 5, 6, 7]);
  raw_li[1][15] = 0x02;
  raw_li[2][..12].copy_from_slice(&[0xde, 0xad, 0xbe, 0xef, 0, 1, 2, 3, 4, 5, 6, 8]);
  raw_li[2][15] = 0x00;
  let mut encoded_key_li = Vec::new();
  let mut entry_key_li = Vec::new();
  for raw in raw_li {
    let owned = OwnedDatum::Uuid(Uuid::from_bytes(raw));
    let mut stack_key = IndexKeyBuf::new();
    encode_key_col_into(owned.as_datum(), &mut stack_key)?;
    encoded_key_li.push(stack_key.as_slice().to_vec());
    let row = Row::new().with_field(ColId::new(1), owned);
    let entry = uuid_spec
      .entry(&row, &Handle::Int(1))?
      .ok_or("missing uuid entry")?;
    assert_eq!(uuid_spec.decode(&entry)?.handle, Handle::Int(1));
    entry_key_li.push(entry.key);
  }
  for pair in encoded_key_li.windows(2) {
    assert!(pair[0] < pair[1], "shared-prefix UUID key order changed");
  }
  for pair in entry_key_li.windows(2) {
    assert!(pair[0] < pair[1], "shared-prefix UUID entry order changed");
  }
  Ok(())
}
