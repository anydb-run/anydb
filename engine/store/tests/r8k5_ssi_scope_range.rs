//! r8k5 regressions: SSI scope ranges use the shared prefix successor.

use anydb_base::{KeyBound, ScopeId, strinc};
use anydb_store::{ssi_scope_prefix, ssi_scope_range};

const TABLE_ID: i64 = 1024;

#[test]
fn r8k5_ssi_scope_ranges_cover_exact_scope_and_adjacent_ranges() {
  let scope9 = ScopeId::new(9);
  let scope10 = ScopeId::new(10);
  let range9 = ssi_scope_range(TABLE_ID, Some(scope9));
  let prefix9 = ssi_scope_prefix(TABLE_ID, Some(scope9));
  let prefix10 = ssi_scope_prefix(TABLE_ID, Some(scope10));
  assert_eq!(range9.begin, KeyBound::Included(prefix9.clone()));
  assert_eq!(range9.end, KeyBound::Excluded(prefix10.clone()));
  assert_eq!(range9.end.as_key(), strinc(&prefix9).as_deref());
  assert!(range9.contains(&prefix9));
  assert!(!range9.contains(&prefix10));
  assert_eq!(
    ssi_scope_range(TABLE_ID, Some(scope10)).begin,
    KeyBound::Included(prefix10)
  );

  let unscoped = ssi_scope_range(TABLE_ID, None);
  let unscoped_prefix = ssi_scope_prefix(TABLE_ID, None);
  let scoped_prefix = ssi_scope_prefix(TABLE_ID, Some(ScopeId::new(0)));
  assert!(unscoped.contains(&unscoped_prefix));
  assert!(!unscoped.contains(&scoped_prefix));
  assert_eq!(
    unscoped.end,
    KeyBound::Excluded(strinc(&unscoped_prefix).expect("unscoped successor"))
  );
}

#[test]
fn r8k5_ssi_scope_max_range_keeps_explicit_finite_end() {
  let max_scope = ScopeId::new(u64::MAX);
  let range = ssi_scope_range(TABLE_ID, Some(max_scope));
  let prefix = ssi_scope_prefix(TABLE_ID, Some(max_scope));
  let end = strinc(&prefix).expect("scope tag always has a successor");
  assert!(end.len() < prefix.len());
  assert_eq!(range.end, KeyBound::Excluded(end.clone()));
  assert!(!matches!(range.end, KeyBound::Unbounded));
  assert!(range.contains(&prefix));
  assert!(!range.contains(&end));
}
