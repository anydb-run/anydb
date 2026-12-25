//! Consolidated integration test suite for `anydb_expr`.

mod shared;
mod support;

mod array_cast_test;
mod array_vector_index_test;
mod batch_parity_test;
mod cast_engine_test;
mod date_add_test;
mod date_shift_overflow_test;
mod eval_builtin_test;
mod eval_edge_test;
mod eval_policy_test;
mod eval_test;
mod expr_hardening_test;
mod fts_test;
mod ir_test;
mod issue07e_listmonk_expr;
mod issue07f2_expr_kernel;
mod json_array_and_trunc_test;
mod json_strip_test;
mod jsonb_array_builtin_test;
mod jsonb_concat_test;
mod money_cast_test;
mod pad_test;
mod pushdown_numeric_locale_test;
mod pushdown_param_test;
mod pushdown_test;
mod r10k14_cast_test;
mod r10p21_pushdown_param_test;
mod r3a3_test;
mod r9p4_cast_typmod_test;
mod regex_cache_test;
mod row_ord_test;
mod scratch_jsonb_arena;
mod temporal_builtin_test;
mod text_md5_test;
mod tikv9_align_test;
mod time_bound_test;
mod time_zone_interval_test;
mod to_char_test;
mod vector_test;

#[ctor::ctor(unsafe)]
fn init() {
  log_init::init();
}
