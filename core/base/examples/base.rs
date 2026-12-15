//! Identifiers, key ranges, numeric values and a columnar batch.

use std::str::FromStr;

use anydb_base::{BatchChunk, Datum, Error, KeyRange, OrgId, SqlDecimal, SqlType};

fn main() -> Result<(), Error> {
  // Org 0 is reserved for the system catalog.
  let org = OrgId::new(7);
  assert_eq!(org.get(), 7);

  // Half-open [prefix, strinc(prefix)) range; an all-0xFF prefix is unbounded.
  let range = KeyRange::prefix_range(b"user:");
  assert!(range.contains(b"user:1"));

  // PostgreSQL numeric carries NaN and both infinities.
  let value = SqlDecimal::from_str("12.34")?;
  assert_eq!(value.to_string(), "12.34");

  // A columnar batch holds fixed-width columns and a separate null bitmap.
  let mut chunk = BatchChunk::new(&[SqlType::Int4])?;
  chunk.push_row(&[Datum::Int4(7)])?;
  assert_eq!(chunk.get(0, 0)?, Datum::Int4(7));
  Ok(())
}
