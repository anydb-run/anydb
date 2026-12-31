//! Usage key calendar boundary regression migrated from inline module.

use anydb_usage::{month_end_hour, month_of_hour, month_start_hour};

#[test]
fn month_of_hour_holds_at_every_month_boundary() {
  for year in [1970, 2000, 2024, 2025, 2026, 2100] {
    for month in 1..=12 {
      let key = year * 100 + month;
      let start = month_start_hour(key);
      assert_eq!(month_of_hour(start), key);
      assert_eq!(month_of_hour(month_end_hour(key) - 1), key);
    }
  }
}
