//! Sibling items shared by the split `sql` submodules.

pub(super) use super::{
  copy::{decode_copy_binary, decode_copy_text},
  diag::{deadline, internal, plan_diag, store_error_diag, stricter},
  format::{
    command_tag, datum_text, encode_row_cell_into, expand_format_code_li_into, resolve_col_fmt_li,
    u64_text, value_type,
  },
  param::merge_param_oid_li,
  text::{
    clean_ident, command_starts, contains_ci, eq_kw, extract_snapshot_name, failed_txn_diag,
    find_keyword, ident_after, is_ddl_keyword, is_plpgsql_routine, is_query_or_dml_plan,
    is_simple_select_call, is_tier2_candidate, is_timeout_guc, is_txn_control, isolation_of,
    no_txn_diag, parse_bool_text, parse_notify, rewrite_session_user, routine_name, savepoint_name,
    split_assignment, split_statement, split_to_assignment, starts_with_ci, starts_with_kw,
    statement_writes, strip_comment,
  },
};
