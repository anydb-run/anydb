//! Non-unique index entry identity and legacy frame rejection (`r8k10`).
//!
//! The removed global partition index framed only the value, so two rows from
//! different partitions that shared a key value and a row handle produced the
//! same key. Local leaf indexes keep their own physical-table prefix, and a
//! value that still starts with the legacy partition frame is rejected rather
//! than guessed into another layout.

use std::error;

use anydb_base::{ColId, IndexId, OrgId, OwnedDatum};
use anydb_catalog::IndexState;
use anydb_index::{Error, Handle, IndexSpec, Maintainer, Row, ScalarValue};
use anydb_tuple::NON_UNIQUE_INDEX_VALUE;

type TestResult = Result<(), Box<dyn error::Error>>;

fn row(name: &str) -> Row {
  Row::new()
    .with_field(ColId::new(1), OwnedDatum::Int8(5))
    .with_field(ColId::new(2), OwnedDatum::Text(name.into()))
}

fn local_spec(phys_table_id: i64) -> IndexSpec {
  IndexSpec::new(
    OrgId::new(1),
    phys_table_id,
    IndexId::new(4),
    vec![ColId::new(1)],
  )
}

#[test]
fn r8k10_non_unique_same_handle_entries_stay_partition_distinct() -> TestResult {
  let left = local_spec(4096);
  let right = local_spec(4097);
  let handle = Handle::Int(5);
  let value = row("value");
  let left_entry = left.entry(&value, &handle)?.ok_or("missing left entry")?;
  let right_entry = right.entry(&value, &handle)?.ok_or("missing right entry")?;

  assert_ne!(left_entry.key, right_entry.key);
  assert_eq!(left_entry.value, NON_UNIQUE_INDEX_VALUE.to_vec());
  assert_eq!(right_entry.value, NON_UNIQUE_INDEX_VALUE.to_vec());
  assert_eq!(left.decode(&left_entry)?.handle, handle);
  assert_eq!(right.decode(&right_entry)?.handle, handle);
  Ok(())
}

#[test]
fn r8k10_delete_one_handle_keeps_other_non_unique_row() -> TestResult {
  let spec = local_spec(4096).with_state(IndexState::Public);
  let maintainer = Maintainer::new(&spec);
  let value = row("value");
  let first_handle = Handle::Int(5);
  let second_handle = Handle::Int(9);
  let first = maintainer
    .on_insert(&value, &first_handle)?
    .ok_or("missing first insert")?;
  let second = maintainer
    .on_insert(&value, &second_handle)?
    .ok_or("missing second insert")?;
  assert_ne!(first.key, second.key);

  let deleted = maintainer
    .on_delete(&value, &first_handle)?
    .ok_or("missing delete")?;
  assert_eq!(deleted.key, first.key);
  assert_eq!(deleted.value, None);
  assert_ne!(deleted.key, second.key);
  Ok(())
}

#[test]
fn r8k10_legacy_global_frame_is_rejected_without_guessing() -> TestResult {
  let legacy = [vec![1_u8, 126], vec![0x02; 8]].concat();
  let base = local_spec(4096);
  let covered = base.clone().with_include(vec![ColId::new(2)]);
  let unique = base.clone().with_unique(true);
  let unique_covered = covered.clone().with_unique(true);
  let row = row("payload");

  for spec in [&base, &covered] {
    let entry = spec.entry(&row, &Handle::Int(5))?.ok_or("missing entry")?;
    let framed = anydb_index::IndexEntry {
      key: entry.key.clone(),
      value: legacy.clone(),
    };
    assert!(matches!(spec.decode(&framed), Err(Error::CorruptEntry(_))));
  }
  for spec in [&unique, &unique_covered] {
    let entry = spec.entry(&row, &Handle::Int(5))?.ok_or("missing entry")?;
    let framed = anydb_index::IndexEntry {
      key: entry.key.clone(),
      value: legacy.clone(),
    };
    assert!(matches!(spec.decode(&framed), Err(Error::CorruptEntry(_))));
    assert!(matches!(
      spec.value_is_strict_unique(&legacy),
      Err(Error::CorruptEntry(_))
    ));
  }
  // A local non-unique entry still decodes its own key and handle.
  let entry = base.entry(&row, &Handle::Int(5))?.ok_or("missing entry")?;
  assert_eq!(base.decode(&entry)?.key_li, vec![ScalarValue::Int(5)]);
  Ok(())
}
