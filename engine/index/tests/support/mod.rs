//! Shared fixtures for the index integration tests.

use anydb_base::{ColId, IndexId, OwnedDatum, TenantId};
use anydb_index::{IndexSpec, Row};

/// Builds one row with an `int8` identifier and a text label.
pub fn row(_pk: &[u8], id: i64, name: &'static str) -> Row {
  Row::new()
    .with_field(ColId::new(1), OwnedDatum::Int8(id))
    .with_field(ColId::new(2), OwnedDatum::Text(name.into()))
}

/// Builds a single-column unique specification.
pub fn unique_spec(nulls_not_distinct: bool) -> IndexSpec {
  IndexSpec::new(
    TenantId::new(1),
    1024,
    None,
    IndexId::new(7),
    vec![ColId::new(1)],
  )
  .with_unique(true)
  .with_nulls_not_distinct(nulls_not_distinct)
}
