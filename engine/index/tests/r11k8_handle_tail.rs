//! Handle tail unification regression tests (`r11k8`).
//!
//! Non-unique keys and covered unique values share one tagged handle tail
//! writer; these tests compare every byte of both layouts across handle widths,
//! integer extremes, `NULL` uniqueness policies and DML/backfill maintenance.

use std::{borrow::Cow, error};

use anydb_base::{ColId, HandleKind, IndexId, OrgId, OwnedDatum};
use anydb_catalog::IndexState;
use anydb_index::{
  Error, Handle, IndexEntry, IndexSpec, KvMutation, LOCAL_INCLUDE_TAG, LOCAL_UNIQUE_INCLUDE_TAG,
  Maintainer, Row, ScalarValue,
};
use anydb_tuple::{
  CLUSTERED_NON_UNIQUE_INDEX_VALUE, INT_TAG, KeyDatum, NON_UNIQUE_INDEX_VALUE, encode_key,
  encode_value, push_index_prefix,
};
use ordkey::encode_i64_arr;

type TestResult = Result<(), Box<dyn error::Error>>;
type TestError = Box<dyn error::Error>;
type ExpectedKeyValue = (Vec<u8>, Vec<u8>);

const PHYS_TABLE: i64 = 1024;
const INDEX_ID: u64 = 7;

fn prefix() -> Vec<u8> {
  let mut out = Vec::new();
  push_index_prefix(&mut out, PHYS_TABLE, INDEX_ID as i64);
  out
}

fn key_col(datum: KeyDatum<'_>) -> Result<Vec<u8>, anydb_tuple::Error> {
  let mut out = Vec::new();
  encode_key(&datum, &mut out)?;
  Ok(out)
}

fn include_value(datum: KeyDatum<'_>) -> Result<Vec<u8>, anydb_tuple::Error> {
  let mut out = Vec::new();
  encode_value(&datum, &mut out)?;
  Ok(out)
}

fn expected_tail(handle: &Handle) -> Vec<u8> {
  match handle {
    Handle::Int(value) => {
      let mut out = vec![INT_TAG];
      out.extend_from_slice(&encode_i64_arr(*value));
      out
    }
    Handle::Common(raw) => raw.clone(),
  }
}

fn expected_key(body: &[u8], handle: Option<&Handle>) -> Vec<u8> {
  let mut out = prefix();
  out.extend_from_slice(body);
  if let Some(handle) = handle {
    out.extend_from_slice(&expected_tail(handle));
  }
  out
}

fn expected_unique_include_value(handle: &Handle, include: &[u8]) -> Result<Vec<u8>, TestError> {
  let mut out = Vec::new();
  out.push(LOCAL_UNIQUE_INCLUDE_TAG);
  match handle {
    Handle::Int(value) => out.extend_from_slice(&value.to_be_bytes()),
    Handle::Common(raw) => {
      let len = u16::try_from(raw.len())?;
      out.extend_from_slice(&len.to_le_bytes());
      out.extend_from_slice(raw);
    }
  }
  out.extend_from_slice(include);
  Ok(out)
}

fn expected_include_value(include: &[u8]) -> Vec<u8> {
  let mut out = Vec::with_capacity(1 + include.len());
  out.push(LOCAL_INCLUDE_TAG);
  out.extend_from_slice(include);
  out
}

fn row_with(key: OwnedDatum, label: &'static str) -> Row {
  Row::new()
    .with_field(ColId::new(1), key)
    .with_field(ColId::new(2), OwnedDatum::Text(label.into()))
}

fn non_unique_spec(handle_kind: HandleKind) -> IndexSpec {
  IndexSpec::new(
    OrgId::new(1),
    PHYS_TABLE,
    IndexId::new(INDEX_ID),
    vec![ColId::new(1)],
  )
  .with_handle_kind(handle_kind)
}

fn unique_include_spec(handle_kind: HandleKind, nulls_not_distinct: bool) -> IndexSpec {
  non_unique_spec(handle_kind)
    .with_unique(true)
    .with_nulls_not_distinct(nulls_not_distinct)
    .with_include(vec![ColId::new(2)])
}

fn common_handle_8() -> Handle {
  Handle::Common(vec![0x00, 0x7d, 0x01, 0x7f, 0x11, 0x22, 0x33, 0x44])
}

#[test]
fn r11k8_non_unique_key_tail_bytes_for_int_extremes_and_common_handle() -> TestResult {
  let body = key_col(KeyDatum::Int(7))?;
  let spec_int = non_unique_spec(HandleKind::IntHandle);
  for value in [i64::MIN, i64::MAX] {
    let handle = Handle::Int(value);
    let entry = spec_int
      .entry(&row_with(OwnedDatum::Int8(7), "v"), &handle)?
      .ok_or("missing non-unique entry")?;
    let expected = expected_key(&body, Some(&handle));
    assert_eq!(entry.key, expected);
    assert_eq!(entry.value, NON_UNIQUE_INDEX_VALUE.to_vec());
    let tail = &entry.key[entry.key.len() - 9..];
    assert_eq!(tail[0], INT_TAG);
    assert_eq!(&tail[1..], &encode_i64_arr(value));
    let decoded = spec_int.decode(&entry)?;
    assert_eq!(decoded.key_li, vec![ScalarValue::Int(7)]);
    assert_eq!(decoded.handle, handle);
  }

  let spec_common = non_unique_spec(HandleKind::CommonHandle);
  let handle = common_handle_8();
  let entry = spec_common
    .entry(&row_with(OwnedDatum::Int8(7), "v"), &handle)?
    .ok_or("missing common non-unique entry")?;
  let expected = expected_key(&body, Some(&handle));
  assert_eq!(entry.key, expected);
  let Handle::Common(raw) = &handle else {
    return Err("expected common handle".into());
  };
  assert_eq!(entry.value, CLUSTERED_NON_UNIQUE_INDEX_VALUE.to_vec());
  assert_eq!(&entry.key[entry.key.len() - raw.len()..], raw.as_slice());
  assert_eq!(spec_common.decode(&entry)?.handle, handle);
  Ok(())
}

#[test]
fn r11k8_unique_covered_value_bytes_for_int_extremes_common_and_include() -> TestResult {
  let body = key_col(KeyDatum::Int(7))?;
  let include = [
    include_value(KeyDatum::Bytea(Cow::Borrowed(b"v")))?,
    include_value(KeyDatum::Int(100))?,
  ]
  .concat();
  let spec_int = unique_include_spec(HandleKind::IntHandle, false)
    .with_include(vec![ColId::new(2), ColId::new(3)]);
  let row = row_with(OwnedDatum::Int8(7), "v").with_field(ColId::new(3), OwnedDatum::Int8(100));

  for value in [i64::MIN, 0, i64::MAX] {
    let handle = Handle::Int(value);
    let entry = spec_int
      .entry(&row, &handle)?
      .ok_or("missing unique covered entry")?;
    assert_eq!(entry.key, expected_key(&body, None));
    assert_eq!(
      entry.value,
      expected_unique_include_value(&handle, &include)?
    );
    assert_eq!(entry.value[0], 0x04);
    assert_eq!(&entry.value[1..9], &value.to_be_bytes());
    let decoded = spec_int.decode(&entry)?;
    assert_eq!(decoded.key_li, vec![ScalarValue::Int(7)]);
    assert_eq!(
      decoded.include_li,
      vec![ScalarValue::Raw(b"v".to_vec()), ScalarValue::Int(100)]
    );
    assert_eq!(decoded.handle, handle);
    assert!(spec_int.value_is_strict_unique(&entry.value)?);
  }

  let spec_common = unique_include_spec(HandleKind::CommonHandle, false)
    .with_include(vec![ColId::new(2), ColId::new(3)]);
  let handle = common_handle_8();
  let entry = spec_common
    .entry(&row, &handle)?
    .ok_or("missing common unique covered entry")?;
  assert_eq!(entry.key, expected_key(&body, None));
  assert_eq!(
    entry.value,
    expected_unique_include_value(&handle, &include)?
  );
  assert_eq!(entry.value.get(..3), Some(&[0x04, 8, 0][..]));
  assert_eq!(spec_common.decode(&entry)?.handle, handle);
  Ok(())
}

#[test]
fn r11k8_unique_null_policies_and_include_bytes() -> TestResult {
  let null_body = key_col(KeyDatum::Null)?;
  let include = include_value(KeyDatum::Bytea(Cow::Borrowed(b"n")))?;
  let row = row_with(OwnedDatum::Null, "n");

  for (handle_kind, handle) in [
    (HandleKind::IntHandle, Handle::Int(i64::MIN)),
    (HandleKind::CommonHandle, common_handle_8()),
  ] {
    for nulls_not_distinct in [false, true] {
      let spec = unique_include_spec(handle_kind, nulls_not_distinct);
      let entry = spec
        .entry(&row, &handle)?
        .ok_or("missing null unique entry")?;
      if nulls_not_distinct {
        assert_eq!(entry.key, expected_key(&null_body, None));
        assert_eq!(
          entry.value,
          expected_unique_include_value(&handle, &include)?
        );
        assert!(spec.value_is_strict_unique(&entry.value)?);
      } else {
        assert_eq!(entry.key, expected_key(&null_body, Some(&handle)));
        assert_eq!(entry.value, expected_include_value(&include));
        assert!(!spec.value_is_strict_unique(&entry.value)?);
      }
      let decoded = spec.decode(&entry)?;
      assert_eq!(decoded.key_li, vec![ScalarValue::Null]);
      assert_eq!(decoded.include_li, vec![ScalarValue::Raw(b"n".to_vec())]);
      assert_eq!(decoded.handle, handle);
    }
  }
  Ok(())
}

#[test]
fn r11k8_handle_tail_length_limit_is_checked() -> TestResult {
  let include = include_value(KeyDatum::Bytea(Cow::Borrowed(b"z")))?;
  let row = row_with(OwnedDatum::Int8(7), "z");
  let spec = unique_include_spec(HandleKind::CommonHandle, false);

  let max_handle = Handle::Common(vec![0xA5; usize::from(u16::MAX)]);
  let entry = spec
    .entry(&row, &max_handle)?
    .ok_or("missing max-length covered entry")?;
  assert_eq!(entry.value.get(..3), Some(&[0x04, 0xFF, 0xFF][..]));
  assert_eq!(
    entry.value,
    expected_unique_include_value(&max_handle, &include)?
  );
  assert_eq!(spec.decode(&entry)?.handle, max_handle);

  let too_long = Handle::Common(vec![0xA5; usize::from(u16::MAX) + 1]);
  let err = spec
    .entry(&row, &too_long)
    .err()
    .ok_or("expected covered handle overflow")?;
  assert!(matches!(err, Error::IdOverflow), "unexpected error: {err}");

  let non_unique = non_unique_spec(HandleKind::CommonHandle);
  let entry = non_unique
    .entry(&row, &too_long)?
    .ok_or("missing long non-unique entry")?;
  assert!(entry.key.ends_with(too_long.encode_handle().as_slice()));
  Ok(())
}

#[test]
fn r11k8_insert_update_delete_backfill_and_decode_bytes() -> TestResult {
  let handle = Handle::Int(i64::MIN);
  let spec_li = [
    unique_include_spec(HandleKind::IntHandle, false),
    non_unique_spec(HandleKind::IntHandle).with_include(vec![ColId::new(2)]),
  ];

  for spec in spec_li {
    let maintainer = Maintainer::with_state(&spec, IndexState::WriteReorg);
    let unique = spec.unique;
    let old_row = row_with(OwnedDatum::Int8(11), "old");
    let new_row = row_with(OwnedDatum::Int8(12), "new");
    let newer_row = row_with(OwnedDatum::Int8(12), "newer");

    let expected_key_and_value =
      |row_key: i64, label: &'static str| -> Result<ExpectedKeyValue, TestError> {
        let body = key_col(KeyDatum::Int(row_key))?;
        let include = include_value(KeyDatum::Bytea(Cow::Borrowed(label.as_bytes())))?;
        if unique {
          Ok((
            expected_key(&body, None),
            expected_unique_include_value(&handle, &include)?,
          ))
        } else {
          Ok((
            expected_key(&body, Some(&handle)),
            expected_include_value(&include),
          ))
        }
      };

    let (old_key, old_value) = expected_key_and_value(11, "old")?;
    let (new_key, new_value) = expected_key_and_value(12, "new")?;
    let (newer_key, newer_value) = expected_key_and_value(12, "newer")?;

    let inserted = maintainer
      .on_insert(&old_row, &handle)?
      .ok_or("missing insert mutation")?;
    assert_eq!(
      inserted,
      KvMutation::put(old_key.clone(), old_value.clone())
    );

    let updated = maintainer.on_update(&old_row, &handle, &new_row, &handle)?;
    assert_eq!(updated.len(), 2);
    assert_eq!(updated[0], KvMutation::delete(old_key.clone()));
    assert_eq!(
      updated[1],
      KvMutation::put(new_key.clone(), new_value.clone())
    );

    let include_updated = maintainer.on_update(&new_row, &handle, &newer_row, &handle)?;
    assert_eq!(
      include_updated.as_slice(),
      &[KvMutation::put(newer_key.clone(), newer_value.clone())]
    );

    let deleted = maintainer
      .on_delete(&newer_row, &handle)?
      .ok_or("missing delete mutation")?;
    assert_eq!(deleted, KvMutation::delete(newer_key.clone()));

    let backfilled = maintainer
      .backfill(&new_row, &handle)?
      .ok_or("missing backfill mutation")?;
    assert_eq!(
      backfilled,
      KvMutation::put(new_key.clone(), new_value.clone())
    );

    for (row, key, value) in [
      (&old_row, old_key, old_value),
      (&new_row, new_key, new_value),
      (&newer_row, newer_key, newer_value),
    ] {
      let entry = IndexEntry { key, value };
      assert_eq!(spec.entry(row, &handle)?, Some(entry.clone()));
      let decoded = spec.decode(&entry)?;
      assert_eq!(decoded.handle, handle);
      assert_eq!(decoded.include_li.len(), 1);
      assert!(matches!(decoded.include_li[0], ScalarValue::Raw(_)));
    }
  }
  Ok(())
}
