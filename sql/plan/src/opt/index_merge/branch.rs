use anydb_index::index_key_order_preserving;

use super::{predicate::*, *};
use crate::opt::keyrange::{int_handle_successor, max_lower, min_upper};

/// Result of deriving the static key ranges of one `OR` branch.
enum BranchBuild {
  /// Ranges were derived; emit the branch.
  Branch(IndexMergeBranch),
  /// The branch predicate is contradictory (empty key range); prune the branch.
  Empty,
}

/// Wraps one derived range, reporting a contradictory predicate as empty.
fn non_empty_range_li(range: KeyRange) -> Option<Vec<KeyRange>> {
  (!range.is_empty()).then(|| vec![range])
}

fn range_col_order_preserving(meta: &TableMeta, range_col: ColId) -> bool {
  meta
    .column(range_col)
    .is_some_and(|col| !col.dropped && index_key_order_preserving(col.pg_type))
}

pub(super) struct OrPlanCtx<'a, S: StatsCatalogSpi + ?Sized> {
  pub(super) plan: &'a PlanRef<'a>,
  pub(super) scan: &'a ScanNode,
  pub(super) scan_col_li: &'a [ColId],
  pub(super) meta: &'a TableMeta,
  pub(super) stats: &'a S,
  pub(super) table_row_cnt: f64,
  pub(super) row_width: f64,
}

pub(super) struct BranchBuildReq<'a> {
  pub(super) plan: &'a PlanRef<'a>,
  pub(super) meta: &'a TableMeta,
  pub(super) eq_prefix_len: usize,
  pub(super) range_after_prefix: bool,
  pub(super) col_preds: &'a [ColPred],
  pub(super) filter: ExprId,
  pub(super) selectivity: f64,
}

pub(super) fn try_plan_or_expr<S: StatsCatalogSpi + ?Sized>(
  ctx: &OrPlanCtx<'_, S>,
  or_expr: ExprId,
) -> Option<IndexMergePlan> {
  let OrPlanCtx {
    plan,
    scan,
    scan_col_li,
    meta,
    stats,
    table_row_cnt,
    row_width,
  } = *ctx;
  let mut arm_expr_li = Vec::new();
  collect_or_arms(plan, or_expr, &mut arm_expr_li);
  if arm_expr_li.len() < 2 || arm_expr_li.len() > MAX_OR_BRANCH_CNT {
    return None;
  }

  let mut arm_col_preds: Vec<Vec<ColPred>> = Vec::with_capacity(arm_expr_li.len());
  let mut arm_index_preds: Vec<Vec<IndexPredicate>> = Vec::with_capacity(arm_expr_li.len());
  let mut arm_sel_li: Vec<(f64, f64)> = Vec::with_capacity(arm_expr_li.len());

  for &arm_expr in &arm_expr_li {
    let mut sub_conj_li = Vec::new();
    collect_and_conjuncts(plan, arm_expr, &mut sub_conj_li);
    let mut col_preds = Vec::new();
    let mut idx_preds = Vec::new();
    let mut sel = 1.0_f64;
    let mut lead_corr = None;
    for sub in sub_conj_li {
      if let Some(cp) = extract_col_pred(plan, sub, scan_col_li, meta, stats) {
        sel *= cp.selectivity;
        if lead_corr.is_none() {
          lead_corr = Some(cp.correlation);
        }
        idx_preds.push(IndexPredicate {
          col_id: cp.col_id,
          class: cp.class,
        });
        col_preds.push(cp);
      }
    }
    if idx_preds.is_empty() {
      return None;
    }
    arm_col_preds.push(col_preds);
    arm_index_preds.push(idx_preds);
    arm_sel_li.push((sel.clamp(0.0, 1.0), lead_corr.unwrap_or(0.0)));
  }

  let probe_li: Vec<OrBranchProbe<'_>> = arm_index_preds
    .iter()
    .zip(arm_sel_li.iter())
    .map(|(pred_li, &(selectivity, correlation))| OrBranchProbe {
      pred_li,
      selectivity,
      correlation,
    })
    .collect();

  let merge_choice = select_index_merge_path(meta, &probe_li, table_row_cnt, row_width)?;

  let mut branch_li = Vec::with_capacity(merge_choice.branch_li.len());
  for (idx, choice) in merge_choice.branch_li.iter().enumerate() {
    let req = BranchBuildReq {
      plan,
      meta,
      eq_prefix_len: match choice {
        IndexMergeBranchChoice::Index(idx_choice) => idx_choice.eq_prefix_len,
        IndexMergeBranchChoice::PrimaryKey { eq_prefix_len, .. } => *eq_prefix_len,
      },
      range_after_prefix: match choice {
        IndexMergeBranchChoice::Index(idx_choice) => idx_choice.range_after_prefix,
        IndexMergeBranchChoice::PrimaryKey {
          range_after_prefix, ..
        } => *range_after_prefix,
      },
      col_preds: &arm_col_preds[idx],
      filter: arm_expr_li[idx],
      selectivity: arm_sel_li[idx].0,
    };
    let branch = match choice {
      IndexMergeBranchChoice::Index(idx_choice) => build_secondary_branch(&req, idx_choice.index)?,
      IndexMergeBranchChoice::PrimaryKey { .. } => build_pk_branch(&req)?,
    };
    if let BranchBuild::Branch(branch) = branch {
      branch_li.push(branch);
    }
  }

  Some(IndexMergePlan {
    table_id: scan.table_id,
    branch_li,
    estimated_row_cnt: merge_choice.cost.row_cnt,
    estimated_cost: merge_choice.cost.total_cost,
  })
}

fn build_secondary_branch(req: &BranchBuildReq<'_>, index: &IndexMeta) -> Option<BranchBuild> {
  let BranchBuildReq {
    plan,
    meta,
    eq_prefix_len,
    range_after_prefix,
    col_preds,
    filter,
    selectivity,
  } = *req;
  let base_prefix = index_prefix(meta.phys_table_id, index.index_id).ok()?;
  let mut prefix_buf = IndexKeyBuf::from_slice(&base_prefix);

  for &col_id in index.key_col_li.iter().take(eq_prefix_len) {
    let pred = col_preds
      .iter()
      .find(|p| p.col_id == col_id && p.class == PredClass::Eq)?;
    let datum = literal_datum(plan, pred.lit_expr, pred.col_ty)?;
    encode_key_col_into(datum.as_datum(), &mut prefix_buf).ok()?;
  }

  let matched_len = eq_prefix_len + usize::from(range_after_prefix);
  let key_col_li = index.key_col_li[..matched_len.min(index.key_col_li.len())].to_vec();

  let range_li = if !range_after_prefix {
    let start = prefix_buf.to_vec();
    let stop = prefix_end(&start).map_or(KeyBound::Unbounded, KeyBound::Excluded);
    vec![KeyRange::with_bound(KeyBound::Included(start), stop)]
  } else {
    let range_col = *index.key_col_li.get(eq_prefix_len)?;
    if !range_col_order_preserving(meta, range_col) {
      return None;
    }
    let prefix_vec = prefix_buf.to_vec();
    let mut lower = KeyBound::Included(prefix_vec.clone());
    let mut upper = prefix_end(&prefix_vec).map_or(KeyBound::Unbounded, KeyBound::Excluded);

    for pred in col_preds
      .iter()
      .filter(|p| p.col_id == range_col && p.class == PredClass::Range)
    {
      let (cand_lo, cand_hi) = encode_range_pred(plan, pred, &prefix_vec, false)?;
      lower = max_lower(lower, cand_lo);
      upper = min_upper(upper, cand_hi);
    }

    let Some(range_li) = non_empty_range_li(KeyRange::with_bound(lower, upper)) else {
      return Some(BranchBuild::Empty);
    };
    range_li
  };

  Some(BranchBuild::Branch(IndexMergeBranch {
    index_id: Some(index.index_id),
    key_col_li,
    filter: Some(filter),
    range_li,
    selectivity,
  }))
}

fn build_pk_branch(req: &BranchBuildReq<'_>) -> Option<BranchBuild> {
  let BranchBuildReq {
    plan,
    meta,
    eq_prefix_len,
    range_after_prefix,
    col_preds,
    filter,
    selectivity,
    ..
  } = *req;
  let pk_cols = meta.pk_col_li().ok()??;
  let matched_len = eq_prefix_len + usize::from(range_after_prefix);
  let key_col_li = pk_cols[..matched_len.min(pk_cols.len())].to_vec();
  // `TableStore::row_span` prepends `cached_row_prefix`, so PK branch bounds
  // stay bare handle bounds. A malformed primary-key descriptor has no
  // trustworthy key layout, so the branch is skipped rather than guessed.
  let int_handle = match meta.try_handle_kind() {
    Ok(HandleKind::IntHandle) => true,
    Ok(HandleKind::CommonHandle) => false,
    Ok(HandleKind::RowId) | Err(_) => return None,
  };

  if int_handle {
    // IntHandle table keys use raw big-endian `encode_i64` without type tags.
    if eq_prefix_len == 1 {
      let col_id = pk_cols[0];
      let pred = col_preds
        .iter()
        .find(|p| p.col_id == col_id && p.class == PredClass::Eq)?;
      let datum = literal_datum(plan, pred.lit_expr, pred.col_ty)?;
      let val = datum_as_i64(&datum)?;
      let start = encode_i64_arr(val).to_vec();
      let stop = prefix_end(&start).map_or(KeyBound::Unbounded, KeyBound::Excluded);
      return Some(BranchBuild::Branch(IndexMergeBranch {
        index_id: None,
        key_col_li,
        filter: Some(filter),
        range_li: vec![KeyRange::with_bound(KeyBound::Included(start), stop)],
        selectivity,
      }));
    }
    let range_col = pk_cols[0];
    let mut lower = KeyBound::Unbounded;
    let mut upper = KeyBound::Unbounded;
    for pred in col_preds
      .iter()
      .filter(|p| p.col_id == range_col && p.class == PredClass::Range)
    {
      let datum = literal_datum(plan, pred.lit_expr, pred.col_ty)?;
      let val = datum_as_i64(&datum)?;
      let raw = encode_i64_arr(val).to_vec();
      match pred.op {
        BinaryOp::Gt => match int_handle_successor(&raw) {
          Some(next) => lower = max_lower(lower, KeyBound::Included(next)),
          None => return Some(BranchBuild::Empty),
        },
        BinaryOp::Ge => lower = max_lower(lower, KeyBound::Included(raw)),
        BinaryOp::Lt => upper = min_upper(upper, KeyBound::Excluded(raw)),
        BinaryOp::Le => {
          let hi = int_handle_successor(&raw).map_or(KeyBound::Unbounded, KeyBound::Excluded);
          upper = min_upper(upper, hi);
        }
        _ => return None,
      }
    }
    let Some(range_li) = non_empty_range_li(KeyRange::with_bound(lower, upper)) else {
      return Some(BranchBuild::Empty);
    };
    return Some(BranchBuild::Branch(IndexMergeBranch {
      index_id: None,
      key_col_li,
      filter: Some(filter),
      range_li,
      selectivity,
    }));
  }

  let mut prefix_buf = IndexKeyBuf::new();
  for &col_id in pk_cols.iter().take(eq_prefix_len) {
    let pred = col_preds
      .iter()
      .find(|p| p.col_id == col_id && p.class == PredClass::Eq)?;
    let datum = literal_datum(plan, pred.lit_expr, pred.col_ty)?;
    encode_key_col_into(datum.as_datum(), &mut prefix_buf).ok()?;
  }

  let range_li = if !range_after_prefix {
    let start = prefix_buf.to_vec();
    let stop = prefix_end(&start).map_or(KeyBound::Unbounded, KeyBound::Excluded);
    vec![KeyRange::with_bound(KeyBound::Included(start), stop)]
  } else {
    let range_col = *pk_cols.get(eq_prefix_len)?;
    if !range_col_order_preserving(meta, range_col) {
      return None;
    }
    let prefix_vec = prefix_buf.to_vec();
    let mut lower = if prefix_vec.is_empty() {
      KeyBound::Unbounded
    } else {
      KeyBound::Included(prefix_vec.clone())
    };
    let mut upper = if prefix_vec.is_empty() {
      KeyBound::Unbounded
    } else {
      prefix_end(&prefix_vec).map_or(KeyBound::Unbounded, KeyBound::Excluded)
    };
    for pred in col_preds
      .iter()
      .filter(|p| p.col_id == range_col && p.class == PredClass::Range)
    {
      let (cand_lo, cand_hi) = encode_range_pred(plan, pred, &prefix_vec, true)?;
      lower = max_lower(lower, cand_lo);
      upper = min_upper(upper, cand_hi);
    }
    let Some(range_li) = non_empty_range_li(KeyRange::with_bound(lower, upper)) else {
      return Some(BranchBuild::Empty);
    };
    range_li
  };

  Some(BranchBuild::Branch(IndexMergeBranch {
    index_id: None,
    key_col_li,
    filter: Some(filter),
    range_li,
    selectivity,
  }))
}
