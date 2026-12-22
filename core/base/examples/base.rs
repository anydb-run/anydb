//! Identifiers, key ranges and numeric values.

use std::str::FromStr;

use anydb_base::{Error, KeyRange, OrgId, SqlDecimal};

fn main() -> Result<(), Error> {
  // Org 0 is reserved for the system catalog.
  let org = OrgId::new(7);
  assert_eq!(org.get(), 7);

  // Half-open [prefix, prefix_end(prefix)) range; an all-0xFF prefix is unbounded.
  let range = KeyRange::prefix_range(b"user:");
  assert!(range.contains(b"user:1"));

  // PostgreSQL numeric carries NaN and both infinities.
  let value = SqlDecimal::from_str("12.34")?;
  assert_eq!(value.to_string(), "12.34");
  Ok(())
}
