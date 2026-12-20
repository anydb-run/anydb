//! Regression tests for immutable `IndexSpec` identity, prefix and range (`r19k5`).

use std::error;

use anydb_base::{ColId, IndexId, OrgId, OwnedDatum, ScopeId};
use anydb_catalog::IndexMeta;
use anydb_index::{Handle, IndexSpec, Row};

type TestResult<T = ()> = Result<T, Box<dyn error::Error>>;

fn sample_row() -> Row {
  Row::new().with_field(ColId::new(1), OwnedDatum::Int8(42))
}

#[test]
fn equal_specs_share_prefix_and_key_stays_in_range() -> TestResult {
  let row = sample_row();
  let handle = Handle::Int(7);
  let cold = IndexSpec::new(
    OrgId::new(1),
    1024,
    Some(ScopeId::new(8)),
    IndexId::new(7),
    vec![ColId::new(1)],
  );
  let mut meta = IndexMeta::new(IndexId::new(7), "idx_k", 50_001, vec![ColId::new(1)]);
  meta.unique = false;
  let from_meta = IndexSpec::from_meta(
    OrgId::new(1),
    1024,
    Some(ScopeId::new(8)),
    &meta,
    None,
    None,
  )?;

  assert_eq!(cold, from_meta);
  assert_eq!(cold.prefix()?, from_meta.prefix()?);
  assert_eq!(cold.range()?, from_meta.range()?);

  let key = cold.key_of(&row, &handle)?.ok_or("missing key")?;
  assert!(key.starts_with(&cold.prefix()?));
  assert!(cold.range()?.contains(&key));
  Ok(())
}

#[test]
fn retargeting_scope_table_and_index_rebuilds_layout_without_mutating_old() -> TestResult {
  let row = sample_row();
  let handle = Handle::Int(99);
  let original = IndexSpec::new(
    OrgId::new(1),
    1024,
    Some(ScopeId::new(8)),
    IndexId::new(7),
    vec![ColId::new(1)],
  );
  // Warm up prefix, range and entry before cloning and retargeting.
  let orig_prefix = original.prefix()?;
  let orig_range = original.range()?;
  let orig_entry = original
    .entry(&row, &handle)?
    .ok_or("missing original entry")?;
  assert!(orig_range.contains(&orig_entry.key));

  let cloned = original.clone();
  let scoped = original.with_scope(Some(ScopeId::new(9)))?;
  let fresh_scope = IndexSpec::new(
    OrgId::new(1),
    1024,
    Some(ScopeId::new(9)),
    IndexId::new(7),
    vec![ColId::new(1)],
  );
  assert_eq!(scoped, fresh_scope);
  assert_eq!(scoped.prefix()?, fresh_scope.prefix()?);
  assert_eq!(scoped.range()?, fresh_scope.range()?);
  assert_ne!(scoped.prefix()?, orig_prefix);
  assert_ne!(scoped, original);

  let scoped_key = scoped.key_of(&row, &handle)?.ok_or("missing scoped key")?;
  assert!(scoped.range()?.contains(&scoped_key));
  assert!(!orig_range.contains(&scoped_key));
  assert!(!scoped.range()?.contains(&orig_entry.key));
  assert!(scoped.decode(&orig_entry).is_err());

  // Partition physical table swap.
  let swapped = original.with_phys_table_id(2048)?;
  let swapped_key = swapped
    .key_of(&row, &handle)?
    .ok_or("missing swapped key")?;
  assert_eq!(swapped.phys_table_id(), 2048);
  assert!(swapped.range()?.contains(&swapped_key));
  assert!(swapped.decode(&orig_entry).is_err());

  // Index id retarget.
  let reindexed = original.with_index_id(IndexId::new(12))?;
  let reindexed_key = reindexed
    .key_of(&row, &handle)?
    .ok_or("missing reindexed key")?;
  assert_eq!(reindexed.index_id(), IndexId::new(12));
  assert!(reindexed.range()?.contains(&reindexed_key));
  assert!(reindexed.decode(&orig_entry).is_err());

  // Switching scope off keeps old object and clone intact.
  let unscoped = original.with_scope(None)?;
  assert_eq!(unscoped.scope_id(), None);
  assert!(unscoped.decode(&orig_entry).is_err());
  assert_eq!(original.scope_id(), Some(ScopeId::new(8)));
  assert_eq!(original.prefix()?, orig_prefix);
  assert_eq!(original.range()?, orig_range);
  assert_eq!(cloned, original);
  assert_eq!(cloned.prefix()?, orig_prefix);
  assert_eq!(cloned.range()?, orig_range);
  Ok(())
}

#[test]
fn invalid_layout_identity_fails_explicitly() {
  let row = sample_row();
  let handle = Handle::Int(1);
  let bad_table = IndexSpec::new(
    OrgId::new(1),
    1023,
    None,
    IndexId::new(1),
    vec![ColId::new(1)],
  );
  assert!(bad_table.validate().is_err());
  assert!(bad_table.prefix().is_err());
  assert!(bad_table.range().is_err());
  assert!(bad_table.key_of(&row, &handle).is_err());

  let bad_scope = IndexSpec::new(
    OrgId::new(1),
    1024,
    Some(ScopeId(0)),
    IndexId::new(1),
    vec![ColId::new(1)],
  );
  assert!(bad_scope.validate().is_err());
  assert!(bad_scope.prefix().is_err());
  assert!(bad_scope.range().is_err());
  assert!(bad_scope.key_of(&row, &handle).is_err());

  let valid = IndexSpec::new(
    OrgId::new(1),
    1024,
    Some(ScopeId::new(1)),
    IndexId::new(1),
    vec![ColId::new(1)],
  );
  assert!(valid.with_phys_table_id(10).is_err());
  assert!(valid.with_scope(Some(ScopeId(0))).is_err());
  assert!(valid.with_index_id(IndexId::new(u64::MAX)).is_err());
  assert!(valid.validate().is_ok());
}
