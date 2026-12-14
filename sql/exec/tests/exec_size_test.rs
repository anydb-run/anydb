//! Hot executor types stay compact enough for per-row pipelines.

use core::mem::size_of;

use anydb_exec::{Error, ScalarExpr};

#[test]
fn scalar_expr_stays_within_forty_bytes() {
  assert!(
    size_of::<ScalarExpr>() <= 40,
    "ScalarExpr grew to {} bytes",
    size_of::<ScalarExpr>()
  );
}

#[test]
fn exec_error_is_small_enough_for_a_result() {
  assert!(
    size_of::<Error>() <= 24,
    "exec Error grew to {} bytes",
    size_of::<Error>()
  );
}
