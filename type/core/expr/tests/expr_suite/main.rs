//! Consolidated integration test suite for `anydb_expr`.

mod shared;
mod support;

mod array_cast_test;
mod array_vector_index_test;
mod batch_parity_test;
mod cast_engine_test;
mod date_add_test;
mod date_shift_overflow_test;
mod df1_38_native_types_test;
mod eval_builtin_test;
mod eval_edge_test;
mod eval_policy_test;
mod eval_test;
mod expr_hardening_test;
mod float_order_test;
mod fts_test;
mod gv2_06_hash_array_cast_test;
mod gv5_45_bytea_numeric_pow_test;
mod gv_w0c_regression_test;
mod ir_test;
mod issue07e_listmonk_expr;
mod issue07f2_expr_kernel;
mod json_array_and_trunc_test;
mod json_strip_test;
mod jsonb_array_builtin_test;
mod jsonb_concat_test;
mod left_right_test;
mod money_cast_test;
mod numeric_align_test;
mod pad_test;
mod r10k14_cast_test;
mod r3a3_test;
mod r9p4_cast_typmod_test;
mod regex_cache_test;
mod row_ord_test;
mod scratch_jsonb_arena;
mod substr_length_test;
mod temporal_builtin_test;
mod text_md5_test;
mod time_bound_test;
mod time_zone_interval_test;
mod to_char_test;
mod trim_test;
mod vector_test;

#[ctor::ctor(unsafe)]
fn init() {
  log_init::init();
}
