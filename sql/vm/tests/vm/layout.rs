//! Hot-path layout budgets of the routine VM carrier types.

use anydb_sql_vm::{Error, RoutineStmt};

const _: () = {
  assert!(size_of::<Error>() <= 32, "Error exceeds the VM size budget");
  assert!(
    size_of::<RoutineStmt>() <= 48,
    "RoutineStmt exceeds the VM size budget"
  );
};
