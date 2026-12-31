//! Unique `NULLS DISTINCT` demotion over `CommonHandle`, strict-uniqueness
//! value layout selection, and handle kind validation tests (`r18s1`).

use std::error;

use anydb_base::{ColId, HandleKind, IndexId, OrgId, OwnedDatum};
use anydb_index::{Error, Handle, IndexEntry, IndexSpec, Row, ScalarValue};
use anydb_tuple::{CLUSTERED_NON_UNIQUE_INDEX_VALUE, CLUSTERED_VALUE_HEAD, NON_UNIQUE_INDEX_VALUE};

type TestResult = Result<(), Box<dyn error::Error>>;

fn common_handle(tag: u8) -> Handle {
  Handle::Common(vec![0x01, 0x02, 0x03, 0x04, tag])
}

fn unique_common_spec() -> IndexSpec {
  IndexSpec::new(OrgId::new(1), 4096, IndexId::new(9), vec![ColId::new(2)])
    .with_handle_kind(HandleKind::CommonHandle)
    .with_unique(true)
}

#[test]
fn common_handle_unique_null_and_non_null_share_version_1() -> TestResult {
  let spec = unique_common_spec();
  let null_row = Row::new().with_field(ColId::new(2), OwnedDatum::Null);
  let val_row = Row::new().with_field(ColId::new(2), OwnedDatum::Int8(42));
  let null_handle = common_handle(0x10);
  let val_handle = common_handle(0x20);

  let null_entry = spec
    .entry(&null_row, &null_handle)?
    .ok_or("missing demoted null entry")?;
  let val_entry = spec
    .entry(&val_row, &val_handle)?
    .ok_or("missing strict unique entry")?;

  // Lexicographically the NULL entry precedes the non-NULL entry, so the
  // demoted non-unique value must never be read through the strict-unique layout.
  assert!(null_entry.key < val_entry.key);
  assert_eq!(null_entry.value, CLUSTERED_NON_UNIQUE_INDEX_VALUE.to_vec());
  assert_eq!(null_entry.value.len(), 3);
  assert_eq!(val_entry.value.get(..3), Some(&CLUSTERED_VALUE_HEAD[..3]));

  assert!(!spec.value_is_strict_unique(&null_entry.value)?);
  assert!(spec.value_is_strict_unique(&val_entry.value)?);

  let decoded_null = spec.decode(&null_entry)?;
  assert_eq!(decoded_null.key_li, vec![ScalarValue::Null]);
  assert_eq!(decoded_null.handle, null_handle);

  let decoded_val = spec.decode(&val_entry)?;
  assert_eq!(decoded_val.key_li, vec![ScalarValue::Int(42)]);
  assert_eq!(decoded_val.handle, val_handle);

  // Zero legacy double-read shims: 1-byte marker must fail on CommonHandle and
  // 3-byte clustered marker must fail on IntHandle.
  let forged_legacy = IndexEntry {
    key: null_entry.key.clone(),
    value: NON_UNIQUE_INDEX_VALUE.to_vec(),
  };
  assert!(matches!(
    spec.decode(&forged_legacy),
    Err(Error::CorruptEntry(_))
  ));
  assert!(matches!(
    spec.value_is_strict_unique(&forged_legacy.value),
    Err(Error::CorruptEntry(_))
  ));

  let int_spec =
    IndexSpec::new(OrgId::new(1), 4096, IndexId::new(9), vec![ColId::new(2)]).with_unique(true);
  assert!(matches!(
    int_spec.value_is_strict_unique(&CLUSTERED_NON_UNIQUE_INDEX_VALUE),
    Err(Error::CorruptEntry(_))
  ));
  let int_null_entry = int_spec
    .entry(&null_row, &Handle::Int(5))?
    .ok_or("missing int demoted null entry")?;
  assert_eq!(int_null_entry.value, NON_UNIQUE_INDEX_VALUE.to_vec());
  Ok(())
}

#[test]
fn strict_unique_entry_rejects_handle_kind_mismatch() -> TestResult {
  let row = Row::new().with_field(ColId::new(2), OwnedDatum::Int8(7));
  let common_spec = unique_common_spec();
  assert!(matches!(
    common_spec.entry(&row, &Handle::Int(7)),
    Err(Error::CorruptEntry(_))
  ));

  let int_spec =
    IndexSpec::new(OrgId::new(1), 4096, IndexId::new(9), vec![ColId::new(2)]).with_unique(true);
  assert!(matches!(
    int_spec.entry(&row, &common_handle(0x30)),
    Err(Error::CorruptEntry(_))
  ));
  Ok(())
}
