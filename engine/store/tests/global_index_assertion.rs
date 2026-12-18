//! Unique assertion decisions over encoded index values.

use anydb_base::{ColId, IndexId, OrgId};
use anydb_index::{IndexSpec, encode_global_index_value};
use anydb_store::unique_value_is_strict;
use anydb_tuple::NON_UNIQUE_INDEX_VALUE;

/// Unique index without `INCLUDE` columns.
fn unique_spec() -> IndexSpec {
  IndexSpec::new(
    OrgId::new(1),
    1024,
    None,
    IndexId::new(7),
    vec![ColId::new(1)],
  )
  .with_unique(true)
}

#[test]
fn framed_demoted_unique_entry_is_not_strict() {
  let local = unique_spec();
  // A `NULLS DISTINCT` demotion writes the local non-unique marker, bare for a
  // local index and behind the fixed-width global partition frame for a global
  // index. Both layouts must stay demoted, otherwise the insert would add a
  // `NotExist` assertion and reject a second legitimate `NULL` row.
  assert!(!unique_value_is_strict(&local, &NON_UNIQUE_INDEX_VALUE));
  let framed = encode_global_index_value(1102, &NON_UNIQUE_INDEX_VALUE);
  // A local declaration never decodes a global frame.
  assert!(!unique_value_is_strict(&local, &framed));
  // A non-null global entry still enforces uniqueness behind the same frame.
  let global = unique_spec().with_global_partition(true);
  assert!(!unique_value_is_strict(&global, &framed));
  let strict = encode_global_index_value(1102, &7_i64.to_be_bytes());
  assert!(unique_value_is_strict(&global, &strict));
}
