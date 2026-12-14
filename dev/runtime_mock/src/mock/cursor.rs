//! Forward-only cursor core and queued execution outcome.
//!
//! Every dialect double advances through [`MockCursor`] identically while its
//! SPI wrapper keeps its own column projection, and [`MockOutcome`] carries
//! the command tag, columns and rows one execution returns.

use anydb_base::OwnedDatum;

/// One materialized row set served by a double.
pub type MockRowSet = Vec<Vec<OwnedDatum>>;

/// One queued execution result consumed by a host double.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct MockOutcome {
  /// Command tag such as `UPDATE 3`.
  pub tag: String,
  /// Result column names.
  pub col_name_li: Vec<String>,
  /// Materialized rows.
  pub row_li: MockRowSet,
}

impl MockOutcome {
  /// Builds an outcome carrying only a command tag.
  #[must_use]
  pub fn tagged(tag: impl Into<String>) -> Self {
    Self {
      tag: tag.into(),
      ..Self::default()
    }
  }

  /// Builds an unnamed result set.
  #[must_use]
  pub fn rows(row_li: MockRowSet) -> Self {
    Self::result(Vec::new(), row_li)
  }

  /// Builds a result set from column names and rows.
  #[must_use]
  pub fn result(col_name_li: Vec<String>, row_li: MockRowSet) -> Self {
    Self {
      tag: format!("SELECT {}", row_li.len()),
      col_name_li,
      row_li,
    }
  }

  /// Rows affected or returned, parsed from the trailing tag number.
  #[must_use]
  pub fn row_count(&self) -> u64 {
    for token in self.tag.split_ascii_whitespace().rev() {
      if let Ok(value) = token.parse::<u64>() {
        return value;
      }
    }
    u64::try_from(self.row_li.len()).unwrap_or(u64::MAX)
  }
}

/// Forward-only cursor over queued rows.
#[derive(Debug, Clone, Default)]
pub struct MockCursor {
  row_li: MockRowSet,
  index: usize,
}

impl MockCursor {
  /// Builds a cursor over one materialized row set.
  #[must_use]
  pub fn new(row_li: MockRowSet) -> Self {
    Self { row_li, index: 0 }
  }

  /// Builds a cursor over one scalar row, as a scalar cursor SPI requires.
  #[must_use]
  pub fn from_scalar_row(row: Vec<OwnedDatum>) -> Self {
    Self::new(vec![row])
  }

  /// Clones and consumes the next row.
  pub fn next_row(&mut self) -> Option<Vec<OwnedDatum>> {
    let row = self.row_li.get(self.index).cloned();
    if row.is_some() {
      self.index += 1;
    }
    row
  }

  /// Rows consumed so far.
  #[must_use]
  pub fn row_count(&self) -> u64 {
    u64::try_from(self.index).unwrap_or(u64::MAX)
  }

  /// Rows left unread.
  #[must_use]
  pub fn remaining(&self) -> usize {
    self.row_li.len().saturating_sub(self.index)
  }
}
