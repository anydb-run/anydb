//! Regression tests for immutable `IndexSpec` identity, prefix and range (`r19k5`).

use std::error;

use anydb_base::{ColId, IndexId, OrgId, OwnedDatum};
use anydb_catalog::IndexMeta;
use anydb_index::{Error as IndexError, Handle, IndexSpec, Row};

type TestResult<T = ()> = Result<T, Box<dyn error::Error>>;

fn sample_row() -> Row {
  Row::new().with_field(ColId::new(1), OwnedDatum::Int8(42))
}

#[test]
fn equal_specs_share_prefix_and_key_stays_in_range() -> TestResult {
  let row = sample_row();
  let handle = Handle::Int(7);
  let cold = IndexSpec::new(OrgId::new(1), 4096, IndexId::new(7), vec![ColId::new(1)]);
  let mut meta = IndexMeta::new(IndexId::new(7), "idx_k", 50_001, vec![ColId::new(1)]);
  meta.unique = false;
  let from_meta = IndexSpec::from_meta(OrgId::new(1), 4096, &meta, None, None)?;

  assert_eq!(cold, from_meta);
  assert_eq!(cold.prefix()?, from_meta.prefix()?);
  assert_eq!(cold.range()?, from_meta.range()?);

  let key = cold.key_of(&row, &handle)?.ok_or("missing key")?;
  assert!(key.starts_with(&cold.prefix()?));
  assert!(cold.range()?.contains(&key));
  Ok(())
}

#[test]
fn retargeting_table_and_index_rebuilds_layout_without_mutating_old() -> TestResult {
  let row = sample_row();
  let handle = Handle::Int(99);
  let original = IndexSpec::new(OrgId::new(1), 4096, IndexId::new(7), vec![ColId::new(1)]);
  let orig_prefix = original.prefix()?;
  let orig_range = original.range()?;
  let orig_entry = original
    .entry(&row, &handle)?
    .ok_or("missing original entry")?;
  assert!(orig_range.contains(&orig_entry.key));

  let cloned = original.clone();
  let swapped = original.with_phys_table_id(5120)?;
  let swapped_key = swapped
    .key_of(&row, &handle)?
    .ok_or("missing swapped key")?;
  assert_eq!(swapped.phys_table_id(), 5120);
  assert!(swapped.range()?.contains(&swapped_key));
  assert!(matches!(
    swapped.decode(&orig_entry),
    Err(IndexError::CorruptEntry(_))
  ));

  let reindexed = original.with_index_id(IndexId::new(12))?;
  let reindexed_key = reindexed
    .key_of(&row, &handle)?
    .ok_or("missing reindexed key")?;
  assert_eq!(reindexed.index_id(), IndexId::new(12));
  assert!(reindexed.range()?.contains(&reindexed_key));
  assert!(matches!(
    reindexed.decode(&orig_entry),
    Err(IndexError::CorruptEntry(_))
  ));

  assert_eq!(original.prefix()?, orig_prefix);
  assert_eq!(original.range()?, orig_range);
  assert_eq!(cloned, original);
  assert_eq!(cloned.prefix()?, orig_prefix);
  assert_eq!(cloned.range()?, orig_range);
  Ok(())
}

#[test]
fn invalid_layout_identity_fails_explicitly() -> TestResult {
  let row = sample_row();
  let handle = Handle::Int(1);
  let bad_table = IndexSpec::new(OrgId::new(1), 4095, IndexId::new(1), vec![ColId::new(1)]);
  assert!(matches!(
    bad_table.validate(),
    Err(IndexError::InvalidSpec(_))
  ));
  assert!(matches!(
    bad_table.prefix(),
    Err(IndexError::InvalidSpec(_))
  ));
  assert!(matches!(bad_table.range(), Err(IndexError::InvalidSpec(_))));
  assert!(matches!(
    bad_table.key_of(&row, &handle),
    Err(IndexError::InvalidSpec(_))
  ));

  let valid = IndexSpec::new(OrgId::new(1), 4096, IndexId::new(1), vec![ColId::new(1)]);
  assert!(matches!(
    valid.with_phys_table_id(10),
    Err(IndexError::InvalidSpec(_))
  ));
  assert!(matches!(
    valid.with_index_id(IndexId::new(u64::MAX)),
    Err(IndexError::IdOverflow)
  ));
  valid.validate()?;
  Ok(())
}
