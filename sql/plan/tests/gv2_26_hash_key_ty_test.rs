//! Regression tests for GV2_26: `Hash16` and `Hash32` exact key type recognition.

use anydb_plan::opt::OptimizerPipeline;
use anydb_spi_type::SqlType;

#[test]
fn gv2_26_is_exact_key_ty_includes_hash16_and_hash32() {
  assert!(OptimizerPipeline::is_exact_key_ty(SqlType::Hash16));
  assert!(OptimizerPipeline::is_exact_key_ty(SqlType::Hash32));
}
