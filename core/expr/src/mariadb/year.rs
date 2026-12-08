//! MariaDB `YEAR` normalization.

use anydb_sql_dialect::{normalize_year, normalize_year_text};

use crate::error::{Error, Result};

/// Normalizes a numeric `YEAR` input, rejecting values outside `1901..=2155`.
pub fn year(raw: i32) -> Result<i32> {
  normalize_year(raw).ok_or(Error::NumericOutOfRange("YEAR"))
}

/// Normalizes a textual `YEAR` input, including two-digit forms.
pub fn year_text(raw: &str) -> Result<i32> {
  normalize_year_text(raw).ok_or_else(|| Error::InvalidText {
    ty: "year",
    value: String::from(raw.trim()),
  })
}
