//! Sibling items shared by the split `exec_bridge` submodules.

pub(super) use super::{
  analyze::check_billing_privilege,
  ctx::{
    BridgeCtx, PgHost, build_splitter_ctx, execute_query_plan, pushdown_index_range,
    pushdown_row_span_li,
  },
  diag::{exec_diag, internal, is_schema_fence_err, now_sec, plan_diag_err, store_diag},
  explain::{collect_expr_col, compute_scan_used_slot_li, unique_plan_parent},
  gin::{GinPushdown, build_gin_pushdown, eval_slot_val, plan_has_tsvector_match},
  host::{advisory_session_of, build_sys_host_if_needed_with_pl, plan_uses_ext},
  leaf::{LeafPlan, make_leaf_fn},
  leaf_sub::{
    SubLeafCfg, SysScanCfg, build_sub_leaf, build_sys_scan_exec, collect_conjunct_li,
    collect_scan_pred_owner_li, dag_read_mode, expr_has_column,
  },
  pk::{
    OrRangeCtx, PkPointCtx, PredTarget, extract_or_pk_range_li,
    extract_pk_point_handle_li_with_prefix,
  },
  pred::{
    MAX_POINT_GET_KEY_CNT, ScanPredContext, ScanPredReq, collect_disjunct_li,
    collect_scan_context_pred, collect_single_col_or_eq, eval_const_expr, eval_const_text,
    flip_range_op, resolve_col_id, unwrap_same_family_col, unwrap_same_family_slot,
  },
  range::{
    DmlIndexScore, DmlSecondaryIndex, RangeLimitHint, ScanHintCtx, build_composite_key_bound,
    build_index_lookup_hint, datum_to_i64, extract_pk_range_and_limit_ctx, extract_single_pk_bound,
    is_plain_btree_index, select_best_secondary_index,
  },
  row::{
    encode_pk_col_byte_li, encode_pk_handle, extract_col_ref_li, extract_expr_ref_li, handle_col,
    handle_of, pk_col_li, table_meta_for,
  },
  srf::{
    datum_element_li, generate_series, jsonb_array_element_li, jsonb_each_col_li,
    jsonb_object_key_li,
  },
};
