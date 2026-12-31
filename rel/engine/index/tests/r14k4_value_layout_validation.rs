//! Regression tests for `r14k4`, `r14k5`, `r14k9` and `r14k12`.
//!
//! Covers the v0x04 local unique `INCLUDE` value layout (without `is_common`),
//! bidirectional handle-tail presence checks and zero-allocation full `INCLUDE`
//! validation on key-only covering scans.

use std::{borrow::Cow, error};

use anydb_base::{ColId, HandleKind, IndexId, OrgId, OwnedDatum};
use anydb_index::{
  Error, Handle, IndexEntry, IndexSpec, LOCAL_INCLUDE_TAG, LOCAL_UNIQUE_INCLUDE_TAG, Row,
  ScalarValue,
};
use anydb_tuple::{BYTEA_TAG, INT_TAG, KeyDatum, encode_value};

type TestResult = Result<(), Box<dyn error::Error>>;

fn make_spec(
  unique: bool,
  nulls_not_distinct: bool,
  handle_kind: HandleKind,
  include: Vec<ColId>,
) -> IndexSpec {
  IndexSpec::new(OrgId::new(1), 4096, IndexId::new(14), vec![ColId::new(1)])
    .with_unique(unique)
    .with_nulls_not_distinct(nulls_not_distinct)
    .with_handle_kind(handle_kind)
    .with_include(include)
}

fn enc_val(datum: KeyDatum<'_>) -> Result<Vec<u8>, anydb_tuple::Error> {
  let mut out = Vec::new();
  encode_value(&datum, &mut out)?;
  Ok(out)
}

fn row_with(key: OwnedDatum, a: &'static str, b: i64) -> Row {
  Row::new()
    .with_field(ColId::new(1), key)
    .with_field(ColId::new(2), OwnedDatum::Text(a.into()))
    .with_field(ColId::new(3), OwnedDatum::Int8(b))
}

#[test]
fn r14k4_legacy_tag_0x03_is_rejected_on_all_paths() -> TestResult {
  let inc = enc_val(KeyDatum::Bytea(Cow::Borrowed(b"x")))?;
  let row = row_with(OwnedDatum::Int8(7), "x", 9);

  for (handle_kind, handle, legacy_body) in [
    (
      HandleKind::IntHandle,
      Handle::Int(42),
      [
        vec![0x03, 0, 9, 0, INT_TAG],
        42_i64.to_be_bytes().to_vec(),
        inc.clone(),
      ]
      .concat(),
    ),
    (
      HandleKind::CommonHandle,
      Handle::Common(vec![1, 2, 3, 4, 5, 6, 7, 8]),
      [vec![0x03, 1, 8, 0, 1, 2, 3, 4, 5, 6, 7, 8], inc.clone()].concat(),
    ),
  ] {
    for nulls_not_distinct in [false, true] {
      let spec = make_spec(true, nulls_not_distinct, handle_kind, vec![ColId::new(2)]);
      let entry = spec.entry(&row, &handle)?.ok_or("missing entry")?;
      let legacy = IndexEntry {
        key: entry.key.clone(),
        value: legacy_body.clone(),
      };
      assert!(matches!(spec.decode(&legacy), Err(Error::CorruptEntry(_))));
      assert!(matches!(
        spec.value_is_strict_unique(&legacy.value),
        Err(Error::CorruptEntry(_))
      ));
      let mut k = Vec::new();
      let mut v = Vec::new();
      assert!(matches!(
        spec.decode_covering_bytes_into(&legacy.key, &legacy.value, (&[0], &[0]), &mut k, &mut v),
        Err(Error::CorruptEntry(_))
      ));
    }
  }
  Ok(())
}

#[test]
fn r14k4_flipped_byte_never_reinterprets_handle_kind_and_bounds_are_checked() -> TestResult {
  let inc = enc_val(KeyDatum::Bytea(Cow::Borrowed(b"p")))?;
  let row = row_with(OwnedDatum::Int8(1), "p", 2);

  // Flipping the first handle byte of an IntHandle stays an IntHandle.
  let int_spec = make_spec(true, false, HandleKind::IntHandle, vec![ColId::new(2)]);
  let int_handle = Handle::Int(0x00_11_22_33_44_55_66_77);
  let mut entry = int_spec
    .entry(&row, &int_handle)?
    .ok_or("missing int entry")?;
  assert_eq!(entry.value[0], LOCAL_UNIQUE_INCLUDE_TAG);
  entry.value[1] = 0x01;
  let flipped = Handle::Int(i64::from_be_bytes([
    0x01, 0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77,
  ]));
  assert_eq!(int_spec.decode(&entry)?.handle, flipped);
  assert!(int_spec.value_is_strict_unique(&entry.value)?);
  let mut k = Vec::new();
  let mut v = Vec::new();
  int_spec.decode_covering_bytes_into(&entry.key, &entry.value, (&[0], &[0]), &mut k, &mut v)?;
  assert_eq!(v, vec![ScalarValue::Raw(b"p".to_vec())]);

  // CommonHandle rejects len == 0 and out-of-bounds length.
  let common_spec = make_spec(true, false, HandleKind::CommonHandle, vec![ColId::new(2)]);
  let common_entry = common_spec
    .entry(&row, &Handle::Common(vec![1, 2, 3, 4]))?
    .ok_or("missing common entry")?;
  for bad_val in [
    [vec![LOCAL_UNIQUE_INCLUDE_TAG, 0, 0], inc.clone()].concat(),
    [vec![LOCAL_UNIQUE_INCLUDE_TAG, 10, 0, 1, 2, 3], inc].concat(),
  ] {
    let bad = IndexEntry {
      key: common_entry.key.clone(),
      value: bad_val,
    };
    assert!(matches!(
      common_spec.decode(&bad),
      Err(Error::CorruptEntry(_))
    ));
    assert!(matches!(
      common_spec.value_is_strict_unique(&bad.value),
      Err(Error::CorruptEntry(_))
    ));
    assert!(matches!(
      common_spec.decode_covering_bytes_into(&bad.key, &bad.value, (&[0], &[0]), &mut k, &mut v),
      Err(Error::CorruptEntry(_))
    ));
  }
  assert!(matches!(
    common_spec.entry(&row, &Handle::Common(Vec::new())),
    Err(Error::CorruptEntry(_))
  ));
  Ok(())
}

#[test]
fn r14k4_int_extremes_and_common_8b_agree_across_all_three_paths() -> TestResult {
  let row = row_with(OwnedDatum::Int8(5), "ok", 99);
  let int_spec = make_spec(
    true,
    false,
    HandleKind::IntHandle,
    vec![ColId::new(2), ColId::new(3)],
  );
  let common_spec = make_spec(
    true,
    false,
    HandleKind::CommonHandle,
    vec![ColId::new(2), ColId::new(3)],
  );

  let cases = [
    (&int_spec, Handle::Int(i64::MIN)),
    (&int_spec, Handle::Int(0)),
    (&int_spec, Handle::Int(i64::MAX)),
    (
      &common_spec,
      Handle::Common(vec![0x00, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07]),
    ),
  ];

  let mut k = Vec::new();
  let mut v = Vec::new();
  for (spec, handle) in cases {
    let entry = spec.entry(&row, &handle)?.ok_or("missing entry")?;
    let decoded = spec.decode(&entry)?;
    assert_eq!(decoded.handle, handle);
    assert_eq!(decoded.key_li, vec![ScalarValue::Int(5)]);
    assert_eq!(
      decoded.include_li,
      vec![ScalarValue::Raw(b"ok".to_vec()), ScalarValue::Int(99)]
    );
    assert!(spec.value_is_strict_unique(&entry.value)?);
    spec.decode_covering_bytes_into(&entry.key, &entry.value, (&[0], &[0, 1]), &mut k, &mut v)?;
    assert_eq!(k, decoded.key_li);
    assert_eq!(v, decoded.include_li);
  }
  Ok(())
}

#[test]
fn r14k5_bidirectional_handle_tail_presence_is_enforced() -> TestResult {
  let null_row = row_with(OwnedDatum::Null, "n", 1);
  let non_null_row = row_with(OwnedDatum::Int8(7), "v", 2);
  let mut k = Vec::new();
  let mut v = Vec::new();

  for (handle_kind, handle) in [
    (HandleKind::IntHandle, Handle::Int(11)),
    (HandleKind::CommonHandle, Handle::Common(vec![9, 8, 7, 6])),
  ] {
    for include in [Vec::new(), vec![ColId::new(2)]] {
      // (unique=true, any_null=true, nulls_not_distinct=false) requires a tail.
      let distinct = make_spec(true, false, handle_kind, include.clone());
      let demoted = distinct
        .entry(&null_row, &handle)?
        .ok_or("missing demoted entry")?;
      let stripped_len = demoted.key.len() - handle.index_tail_len();
      let strict_val = distinct
        .entry(&non_null_row, &handle)?
        .ok_or("missing strict entry")?
        .value;
      let missing_tail = IndexEntry {
        key: demoted.key[..stripped_len].to_vec(),
        value: strict_val,
      };
      assert!(matches!(
        distinct.decode(&missing_tail),
        Err(Error::CorruptEntry(_) | Error::Tuple(_))
      ));
      assert!(matches!(
        distinct.decode_covering_bytes_into(
          &missing_tail.key,
          &missing_tail.value,
          (&[0], &[]),
          &mut k,
          &mut v,
        ),
        Err(Error::CorruptEntry(_) | Error::Tuple(_))
      ));

      // (unique=true, any_null=false) rejects an extra tail.
      let strict = distinct
        .entry(&non_null_row, &handle)?
        .ok_or("missing strict entry")?;
      let mut extra_key = strict.key.clone();
      handle.write_index_tail(&mut extra_key);
      let extra_tail = IndexEntry {
        key: extra_key,
        value: demoted.value.clone(),
      };
      assert!(matches!(
        distinct.decode(&extra_tail),
        Err(Error::CorruptEntry(_) | Error::Tuple(_))
      ));
      assert!(matches!(
        distinct.decode_covering_bytes_into(
          &extra_tail.key,
          &extra_tail.value,
          (&[0], &[]),
          &mut k,
          &mut v,
        ),
        Err(Error::CorruptEntry(_) | Error::Tuple(_))
      ));

      // (unique=true, any_null=true, nulls_not_distinct=true) rejects an extra tail.
      let nnd = make_spec(true, true, handle_kind, include.clone());
      let nnd_entry = nnd.entry(&null_row, &handle)?.ok_or("missing nnd entry")?;
      let mut nnd_extra_key = nnd_entry.key.clone();
      handle.write_index_tail(&mut nnd_extra_key);
      let nnd_extra = IndexEntry {
        key: nnd_extra_key,
        value: demoted.value.clone(),
      };
      assert!(matches!(
        nnd.decode(&nnd_extra),
        Err(Error::CorruptEntry(_) | Error::Tuple(_))
      ));
      assert!(matches!(
        nnd.decode_covering_bytes_into(
          &nnd_extra.key,
          &nnd_extra.value,
          (&[0], &[]),
          &mut k,
          &mut v,
        ),
        Err(Error::CorruptEntry(_) | Error::Tuple(_))
      ));

      // Non-unique rejects a missing tail.
      let plain = make_spec(false, false, handle_kind, include);
      let plain_entry = plain
        .entry(&non_null_row, &handle)?
        .ok_or("missing plain entry")?;
      let plain_missing = IndexEntry {
        key: plain_entry.key[..plain_entry.key.len() - handle.index_tail_len()].to_vec(),
        value: plain_entry.value,
      };
      assert!(matches!(
        plain.decode(&plain_missing),
        Err(Error::CorruptEntry(_) | Error::Tuple(_))
      ));
      assert!(matches!(
        plain.decode_covering_bytes_into(
          &plain_missing.key,
          &plain_missing.value,
          (&[0], &[]),
          &mut k,
          &mut v,
        ),
        Err(Error::CorruptEntry(_) | Error::Tuple(_))
      ));
    }
  }
  Ok(())
}

#[test]
fn r14k12_key_only_covering_scan_validates_all_include_cols_and_sentinels() -> TestResult {
  let row = row_with(OwnedDatum::Int8(7), "alpha", 123);
  let inc0 = enc_val(KeyDatum::Bytea(Cow::Borrowed(b"alpha")))?;
  let inc1 = enc_val(KeyDatum::Int(123))?;
  let extra = enc_val(KeyDatum::Int(456))?;
  let mut k = Vec::new();
  let mut v = Vec::new();

  let plain_spec = make_spec(
    false,
    false,
    HandleKind::IntHandle,
    vec![ColId::new(2), ColId::new(3)],
  );
  let plain_entry = plain_spec
    .entry(&row, &Handle::Int(5))?
    .ok_or("missing plain entry")?;
  plain_spec.decode_covering_bytes_into(
    &plain_entry.key,
    &plain_entry.value,
    (&[0], &[]),
    &mut k,
    &mut v,
  )?;
  assert_eq!(k, vec![ScalarValue::Int(7)]);
  assert!(v.is_empty());

  let bad_payload_li = [
    vec![LOCAL_INCLUDE_TAG],
    [vec![LOCAL_INCLUDE_TAG], inc0.clone()].concat(),
    [
      vec![LOCAL_INCLUDE_TAG],
      inc0.clone(),
      inc1[..inc1.len() - 1].to_vec(),
    ]
    .concat(),
    [vec![LOCAL_INCLUDE_TAG], inc0.clone(), inc1.clone(), extra].concat(),
    [vec![LOCAL_INCLUDE_TAG], inc0.clone(), vec![0xFA]].concat(),
    [vec![LOCAL_INCLUDE_TAG], inc0, vec![BYTEA_TAG]].concat(),
  ];

  for bad_value in bad_payload_li {
    assert!(
      matches!(
        plain_spec.decode_covering_bytes_into(
          &plain_entry.key,
          &bad_value,
          (&[0], &[]),
          &mut k,
          &mut v
        ),
        Err(Error::CorruptEntry(_) | Error::Tuple(_))
      ),
      "expected corrupt include error for {bad_value:?}"
    );
  }

  // Unique strict value_is_strict_unique must also reject Min/Max sentinels.
  let unique_spec = make_spec(
    true,
    false,
    HandleKind::IntHandle,
    vec![ColId::new(2), ColId::new(3)],
  );
  let inc_a = enc_val(KeyDatum::Bytea(Cow::Borrowed(b"alpha")))?;
  for sentinel in [0xFA, BYTEA_TAG] {
    let mut bad = vec![LOCAL_UNIQUE_INCLUDE_TAG];
    bad.extend_from_slice(&5_i64.to_be_bytes());
    bad.extend_from_slice(&inc_a);
    bad.push(sentinel);
    assert!(matches!(
      unique_spec.value_is_strict_unique(&bad),
      Err(Error::CorruptEntry(_) | Error::Tuple(_))
    ));
  }
  Ok(())
}
