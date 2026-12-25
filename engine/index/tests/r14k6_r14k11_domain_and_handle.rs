//! Regression tests for `r14k6` (common-handle minimum length and borrowed
//! decoding) and `r14k11` (strong key/value datum domain checks).

use std::{borrow::Cow, error, iter};

use anydb_base::{ColId, HandleKind, IndexId, OrgId, OwnedDatum};
use anydb_index::{Error, Handle, IndexEntry, IndexSpec, LOCAL_INCLUDE_TAG, Row, ScalarValue};
use anydb_tuple::{
  BYTEA_TAG, CLUSTERED_VALUE_HEAD, KeyDatum, MIN_COMMON_HANDLE_LEN, VectorFloat32Ref, encode_key,
  encode_value,
};

type TestResult = Result<(), Box<dyn error::Error>>;

fn make_spec(unique: bool, handle_kind: HandleKind, include: Vec<ColId>) -> IndexSpec {
  IndexSpec::new(
    OrgId::new(1),
    4096,
    IndexId::new(19),
    vec![ColId::new(1), ColId::new(2)],
  )
  .with_unique(unique)
  .with_handle_kind(handle_kind)
  .with_include(include)
}

fn enc_key(datum: KeyDatum<'_>) -> Result<Vec<u8>, anydb_tuple::Error> {
  let mut out = Vec::new();
  encode_key(&datum, &mut out)?;
  Ok(out)
}

fn enc_val(datum: KeyDatum<'_>) -> Result<Vec<u8>, anydb_tuple::Error> {
  let mut out = Vec::new();
  encode_value(&datum, &mut out)?;
  Ok(out)
}

fn sample_row() -> Row {
  Row::new()
    .with_field(ColId::new(1), OwnedDatum::Int8(10))
    .with_field(ColId::new(2), OwnedDatum::Int8(20))
    .with_field(ColId::new(3), OwnedDatum::Text("alpha".into()))
    .with_field(ColId::new(4), OwnedDatum::Int8(99))
}

#[test]
fn r14k6_short_common_handle_rejected_across_all_paths() -> TestResult {
  let spec = make_spec(true, HandleKind::CommonHandle, Vec::new());
  let row = sample_row();
  let valid_handle = Handle::Common(vec![0x11, 0x22, 0x33, 0x44]);
  let valid_entry = spec.entry(&row, &valid_handle)?.ok_or("missing entry")?;
  let mut k = Vec::new();
  let mut v = Vec::new();

  // Four-byte boundary succeeds on full decode, covering decode and unique probe.
  assert_eq!(spec.decode(&valid_entry)?.handle, valid_handle);
  assert!(spec.value_is_strict_unique(&valid_entry.value)?);
  spec.decode_covering_bytes_into(
    &valid_entry.key,
    &valid_entry.value,
    (&[0], &[]),
    &mut k,
    &mut v,
  )?;
  assert_eq!(k, vec![ScalarValue::Int(10)]);

  // Realistic composite common handle round-trips.
  let mut composite = Vec::new();
  encode_key(&KeyDatum::Int(7), &mut composite)?;
  encode_key(&KeyDatum::Bytea(Cow::Borrowed(b"tenant-a")), &mut composite)?;
  let comp_handle = Handle::Common(composite);
  let comp_entry = spec.entry(&row, &comp_handle)?.ok_or("missing entry")?;
  assert_eq!(spec.decode(&comp_entry)?.handle, comp_handle);
  assert!(spec.value_is_strict_unique(&comp_entry.value)?);
  spec.decode_covering_bytes_into(
    &comp_entry.key,
    &comp_entry.value,
    (&[1], &[]),
    &mut k,
    &mut v,
  )?;
  assert_eq!(k, vec![ScalarValue::Int(20)]);

  // Declared lengths 0, 1, 2 and 3 fail on all three paths.
  for len in 0..MIN_COMMON_HANDLE_LEN {
    let mut forged = CLUSTERED_VALUE_HEAD.to_vec();
    forged.extend_from_slice(&(len as u16).to_be_bytes());
    forged.extend(iter::repeat_n(0xAA_u8, len));
    let bad = IndexEntry {
      key: valid_entry.key.clone(),
      value: forged,
    };
    assert!(
      matches!(
        spec.decode(&bad),
        Err(Error::CorruptEntry(_) | Error::Tuple(_))
      ),
      "decode accepted len={len}"
    );
    assert!(
      matches!(
        spec.value_is_strict_unique(&bad.value),
        Err(Error::CorruptEntry(_) | Error::Tuple(_))
      ),
      "unique probe accepted len={len}"
    );
    assert!(
      matches!(
        spec.decode_covering_bytes_into(&bad.key, &bad.value, (&[0], &[]), &mut k, &mut v),
        Err(Error::CorruptEntry(_) | Error::Tuple(_))
      ),
      "covering decode accepted len={len}"
    );
  }

  // Truncated and trailing payloads fail on all three paths.
  let mut trailing = valid_entry.value.clone();
  trailing.push(0x00);
  for bad_val in [
    valid_entry.value[..valid_entry.value.len() - 1].to_vec(),
    trailing,
  ] {
    let bad = IndexEntry {
      key: valid_entry.key.clone(),
      value: bad_val,
    };
    assert!(matches!(
      spec.decode(&bad),
      Err(Error::CorruptEntry(_) | Error::Tuple(_))
    ));
    assert!(matches!(
      spec.value_is_strict_unique(&bad.value),
      Err(Error::CorruptEntry(_) | Error::Tuple(_))
    ));
    assert!(matches!(
      spec.decode_covering_bytes_into(&bad.key, &bad.value, (&[0], &[]), &mut k, &mut v),
      Err(Error::CorruptEntry(_) | Error::Tuple(_))
    ));
  }
  Ok(())
}

#[test]
fn r14k11_key_position_rejects_value_tags_and_sentinels() -> TestResult {
  let spec = make_spec(false, HandleKind::IntHandle, Vec::new());
  let prefix = spec.prefix()?;
  let col1 = enc_key(KeyDatum::Int(20))?;
  let handle = Handle::Int(5);
  let mut tail = Vec::new();
  handle.write_index_tail(&mut tail);
  let vector = VectorFloat32Ref::from_f32(&[1.0, 2.0])?;
  let bad_key_li = [
    enc_val(KeyDatum::Int(10))?,
    enc_val(KeyDatum::Uint(10))?,
    enc_val(KeyDatum::Bytea(Cow::Borrowed(b"ab")))?,
    enc_val(KeyDatum::Vector(vector))?,
    vec![0xFA],
    vec![BYTEA_TAG],
  ];
  let mut k = Vec::new();
  let mut v = Vec::new();
  for bad_col in bad_key_li {
    let mut key = prefix.clone();
    key.extend_from_slice(&bad_col);
    key.extend_from_slice(&col1);
    key.extend_from_slice(&tail);
    let entry = IndexEntry {
      key,
      value: vec![0x01],
    };
    assert!(
      matches!(
        spec.decode(&entry),
        Err(Error::CorruptEntry(_) | Error::Tuple(_))
      ),
      "decode accepted {bad_col:?}"
    );
    // Rejected both when decoded (pos 0) and when skipped (only pos 1 needed).
    assert!(
      matches!(
        spec.decode_covering_bytes_into(&entry.key, &entry.value, (&[0], &[]), &mut k, &mut v),
        Err(Error::CorruptEntry(_) | Error::Tuple(_))
      ),
      "covering decode accepted {bad_col:?}"
    );
    assert!(
      matches!(
        spec.decode_covering_bytes_into(&entry.key, &entry.value, (&[1], &[]), &mut k, &mut v),
        Err(Error::CorruptEntry(_) | Error::Tuple(_))
      ),
      "covering skip accepted {bad_col:?}"
    );
  }
  // A lone `BYTEA_TAG` as the entire key body is rejected too.
  let mut min_key = prefix;
  min_key.push(BYTEA_TAG);
  let min_entry = IndexEntry {
    key: min_key,
    value: vec![0x01],
  };
  assert!(matches!(
    spec.decode(&min_entry),
    Err(Error::CorruptEntry(_) | Error::Tuple(_))
  ));
  assert!(matches!(
    spec.decode_covering_bytes_into(
      &min_entry.key,
      &min_entry.value,
      (&[0], &[]),
      &mut k,
      &mut v
    ),
    Err(Error::CorruptEntry(_) | Error::Tuple(_))
  ));
  Ok(())
}

#[test]
fn r14k11_value_position_rejects_key_tags_and_sentinels() -> TestResult {
  let plain_spec = make_spec(
    false,
    HandleKind::IntHandle,
    vec![ColId::new(3), ColId::new(4)],
  );
  let unique_spec = make_spec(
    true,
    HandleKind::IntHandle,
    vec![ColId::new(3), ColId::new(4)],
  );
  let row = sample_row();
  let plain_entry = plain_spec
    .entry(&row, &Handle::Int(5))?
    .ok_or("missing plain entry")?;
  let inc1 = enc_val(KeyDatum::Int(99))?;
  let vector = VectorFloat32Ref::from_f32(&[1.0, 2.0])?;
  let bad_val_li = [
    enc_key(KeyDatum::Int(10))?,
    enc_key(KeyDatum::Uint(10))?,
    enc_key(KeyDatum::Bytea(Cow::Borrowed(b"ab")))?,
    enc_key(KeyDatum::Vector(vector))?,
    vec![0xFA],
    vec![BYTEA_TAG],
  ];
  let mut k = Vec::new();
  let mut v = Vec::new();
  for bad_col in bad_val_li {
    let mut plain_val = vec![LOCAL_INCLUDE_TAG];
    plain_val.extend_from_slice(&bad_col);
    plain_val.extend_from_slice(&inc1);
    let bad_entry = IndexEntry {
      key: plain_entry.key.clone(),
      value: plain_val,
    };
    assert!(
      matches!(
        plain_spec.decode(&bad_entry),
        Err(Error::CorruptEntry(_) | Error::Tuple(_))
      ),
      "decode accepted {bad_col:?}"
    );
    // Rejected both when decoded (pos 0) and when skipped (only pos 1 needed).
    assert!(
      matches!(
        plain_spec.decode_covering_bytes_into(
          &bad_entry.key,
          &bad_entry.value,
          (&[0], &[0]),
          &mut k,
          &mut v
        ),
        Err(Error::CorruptEntry(_) | Error::Tuple(_))
      ),
      "covering decode accepted {bad_col:?}"
    );
    assert!(
      matches!(
        plain_spec.decode_covering_bytes_into(
          &bad_entry.key,
          &bad_entry.value,
          (&[0], &[1]),
          &mut k,
          &mut v
        ),
        Err(Error::CorruptEntry(_) | Error::Tuple(_))
      ),
      "covering skip accepted {bad_col:?}"
    );

    let mut unique_val = vec![0x04];
    unique_val.extend_from_slice(&5_i64.to_be_bytes());
    unique_val.extend_from_slice(&bad_col);
    unique_val.extend_from_slice(&inc1);
    assert!(
      matches!(
        unique_spec.value_is_strict_unique(&unique_val),
        Err(Error::CorruptEntry(_) | Error::Tuple(_))
      ),
      "unique probe accepted {bad_col:?}"
    );
  }
  Ok(())
}
