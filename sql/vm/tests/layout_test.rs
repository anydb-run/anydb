//! Hot-path layout budgets of the routine VM carrier types.

use anydb_sql_vm::{Error, RoutineStmt};

#[test]
fn carrier_size_stays_within_the_hot_path_budget() {
  assert!(
    size_of::<Error>() <= 32,
    "Error grew to {}",
    size_of::<Error>()
  );
  assert!(
    size_of::<RoutineStmt>() <= 48,
    "RoutineStmt grew to {}",
    size_of::<RoutineStmt>()
  );
}
