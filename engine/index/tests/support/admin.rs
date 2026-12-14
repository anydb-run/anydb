//! Index-versus-row reconciliation used by the admin-check tests.

use anydb_index::{Error, Handle, IndexSpec, Row};

/// One stored index pair.
pub type EntryPair = (Vec<u8>, Vec<u8>);

/// Result of one reconciliation.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct AdminReport {
  /// Expected keys that are absent.
  pub missing_n: usize,
  /// Stored keys with no admitting row.
  pub orphan_n: usize,
  /// Duplicate expected or stored keys, plus diverging values.
  pub mismatch_n: usize,
}

impl AdminReport {
  /// Whether the index is consistent.
  pub fn is_clean(&self) -> bool {
    self.missing_n == 0 && self.orphan_n == 0 && self.mismatch_n == 0
  }
}

/// Reconciles one index against the rows of its table.
///
/// Both sides stay borrowed so nothing is copied; the table stays small enough
/// that a linear scan keeps the helper allocation-free.
pub fn admin_check(
  spec: &IndexSpec,
  row_li: &[(Row, Handle)],
  entry_li: &[EntryPair],
) -> Result<AdminReport, Error> {
  let mut expected: Vec<EntryPair> = Vec::with_capacity(row_li.len());
  let mut report = AdminReport::default();
  for (row, handle) in row_li {
    if let Some(entry) = spec.entry(row, handle)? {
      match expected
        .iter_mut()
        .find(|(key, _)| key.as_slice() == entry.key.as_slice())
      {
        Some(slot) => {
          // A repeated expected key is one mismatch; the last value wins, so
          // the value comparison below never counts it twice.
          report.mismatch_n += 1;
          slot.1 = entry.value;
        }
        None => expected.push((entry.key, entry.value)),
      }
    }
  }
  let mut actual: Vec<EntryPair> = Vec::with_capacity(entry_li.len());
  for (key, value) in entry_li {
    match actual
      .iter_mut()
      .find(|(stored, _)| stored.as_slice() == key.as_slice())
    {
      Some(slot) => {
        report.mismatch_n += 1;
        slot.1 = value.clone();
      }
      None => actual.push((key.clone(), value.clone())),
    }
  }
  for (key, value) in &expected {
    match actual
      .iter()
      .find(|(stored, _)| stored.as_slice() == key.as_slice())
    {
      None => report.missing_n += 1,
      Some((_, stored)) if stored != value => report.mismatch_n += 1,
      Some(_) => {}
    }
  }
  for (key, _) in &actual {
    if !expected
      .iter()
      .any(|(expected, _)| expected.as_slice() == key.as_slice())
    {
      report.orphan_n += 1;
    }
  }
  Ok(report)
}
