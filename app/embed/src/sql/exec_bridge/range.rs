//! Key range bounds and secondary-index selection.

use super::{prelude::*, *};

#[derive(Default)]
pub(super) struct RangeLimitHint {
  pub(super) start: Option<Vec<u8>>,
  pub(super) stop: Option<Vec<u8>>,
  pub(super) range_li: TableRangeLi,
  pub(super) limit: Option<u32>,
  pub(super) reverse: bool,
  pub(super) eq_prefix_len: usize,
  pub(super) has_range: bool,
  pub(super) matches_sort: bool,
}

pub(super) struct SecondaryIndexPick {
  pub(super) index: IndexMeta,
  pub(super) start: Vec<u8>,
  pub(super) stop: Vec<u8>,
  pub(super) reverse: bool,
  pub(super) limit: Option<u32>,
}

pub(crate) struct DmlSecondaryIndex {
  pub index: IndexMeta,
  pub start: Vec<u8>,
  pub stop: Vec<u8>,
}

pub(super) fn prefix_next(byte_li: &[u8]) -> Option<Vec<u8>> {
  let pos = byte_li.iter().rposition(|&b| b < 0xff)?;
  let mut out = byte_li[..=pos].to_vec();
  out[pos] = out[pos].saturating_add(1);
  Some(out)
}

/// Whether the index key encoding preserves PostgreSQL ordering.
///
/// JSONB keys use canonical text, which is exact for equality but not for
/// PostgreSQL's structural ordering, so range bound and ordered scans must
/// not rely on the index for it.
pub(super) fn index_key_order_preserving(ty: SqlType) -> bool {
  !matches!(ty, SqlType::Jsonb)
}

pub(super) fn datum_to_i64(val: &OwnedDatum) -> Option<i64> {
  match val {
    OwnedDatum::Int2(v) => Some(i64::from(*v)),
    OwnedDatum::Int4(v) => Some(i64::from(*v)),
    OwnedDatum::Int8(v) => Some(*v),
    _ => None,
  }
}

pub(super) fn node_consumer_li(plan: &PlanRef<'_>, target: PlanId) -> Vec<PlanId> {
  let mut out = Vec::new();
  for (idx, node) in plan.node_li.iter().enumerate() {
    let uses = match node {
      PlanNode::Filter { input, .. }
      | PlanNode::Project { input, .. }
      | PlanNode::Sort { input, .. }
      | PlanNode::Limit { input, .. }
      | PlanNode::Distinct { input, .. }
      | PlanNode::Lateral { input, .. }
      | PlanNode::CteRef(input) => *input == target,
      PlanNode::Aggregate(agg) => agg.input == target,
      PlanNode::Window(win) => win.input == target,
      PlanNode::Join(join) => join.left == target || join.right == target,
      PlanNode::SetOp { left, right, .. } => *left == target || *right == target,
      _ => false,
    };
    if uses && let Ok(idx_u32) = u32::try_from(idx) {
      out.push(PlanId(idx_u32));
    }
  }
  out
}

pub(super) struct ScanHintCtx<'a> {
  pub(super) plan: &'a PlanRef<'a>,
  pub(super) scan_id: PlanId,
  pub(super) pred_ctx: &'a ScanPredContext,
  pub(super) meta: &'a TableMeta,
  pub(super) projection: &'a [ColId],
  pub(super) slot: &'a SlotValue,
  /// Statement timestamp shared with the scan predicate collection.
  pub(super) now_micro: Option<i64>,
}

pub(super) type IndexScore = (usize, bool, bool);
pub(super) type DmlIndexScore = (usize, bool);

pub(super) fn resolve_scan_order_limit(
  ctx: &ScanHintCtx<'_>,
  key_col_li: &[ColId],
  fixed_prefix_len: usize,
) -> (bool, Option<u32>, bool) {
  let ScanHintCtx {
    plan,
    scan_id,
    pred_ctx,
    meta,
    projection,
    slot,
    now_micro,
  } = *ctx;
  let mut slot_map: Vec<Option<usize>> = (0..projection.len()).map(Some).collect();
  let mut cur = scan_id;
  let mut sort_matched: Option<bool> = None;
  let mut has_unmatched_sort = false;
  let mut limit_val: Option<u32> = None;

  loop {
    let consumer_li = node_consumer_li(plan, cur);
    let [next_id] = consumer_li.as_slice() else {
      break;
    };
    match plan.node(*next_id) {
      Some(PlanNode::Filter { .. }) => {
        cur = *next_id;
      }
      Some(PlanNode::Project { item_li, .. }) => {
        let Some(slice) = plan
          .project_item_li
          .get(item_li.start as usize..item_li.end as usize)
        else {
          break;
        };
        let mut next_map = Vec::with_capacity(slice.len());
        for item in slice {
          let mapped = unwrap_same_family_slot(plan, item.expr)
            .and_then(|(s, _)| slot_map.get(s).copied().flatten());
          next_map.push(mapped);
        }
        slot_map = next_map;
        cur = *next_id;
      }
      Some(PlanNode::Sort { key_li, .. }) => {
        let Some(slice) = plan
          .sort_key_li
          .get(key_li.start as usize..key_li.end as usize)
        else {
          has_unmatched_sort = true;
          break;
        };
        let mut dir_opt: Option<bool> = None;
        let mut expected_idx = fixed_prefix_len;
        let mut ok = !slice.is_empty();
        for key in slice {
          let Some(raw_slot) = unwrap_same_family_slot(plan, key.expr).map(|(s, _)| s) else {
            ok = false;
            break;
          };
          let Some(scan_slot) = slot_map.get(raw_slot).copied().flatten() else {
            ok = false;
            break;
          };
          let Some(&cid) = projection.get(scan_slot) else {
            ok = false;
            break;
          };
          if key_col_li[..fixed_prefix_len].contains(&cid) {
            continue;
          }
          if key_col_li.get(expected_idx) != Some(&cid) {
            ok = false;
            break;
          }
          let Some(col_meta) = meta.column(cid) else {
            ok = false;
            break;
          };
          let is_non_null = col_meta.not_null
            || pred_ctx.eq_li.iter().any(|(c, _)| *c == cid)
            || pred_ctx.range_li.iter().any(|(c, ..)| *c == cid);
          if !is_non_null || !index_key_order_preserving(col_meta.pg_type) {
            ok = false;
            break;
          }
          let key_desc = key.dir == SortDir::Desc;
          match dir_opt {
            Some(prev) if prev != key_desc => {
              ok = false;
              break;
            }
            Some(_) => {}
            None => dir_opt = Some(key_desc),
          }
          expected_idx = expected_idx.saturating_add(1);
        }
        if ok {
          sort_matched = Some(dir_opt.unwrap_or(false));
        } else {
          has_unmatched_sort = true;
        }
        cur = *next_id;
      }
      Some(PlanNode::Limit { limit, offset, .. }) => {
        if let Some(lim_expr) = limit
          && let Some(val) = eval_const_expr(plan, *lim_expr, slot, now_micro)
          && let Some(lim_i64) = datum_to_i64(&val)
          && lim_i64 >= 0
        {
          let off_i64 = match offset {
            Some(off_expr) => eval_const_expr(plan, *off_expr, slot, now_micro)
              .and_then(|v| datum_to_i64(&v))
              .unwrap_or(-1),
            None => 0,
          };
          if off_i64 >= 0
            && let Ok(total) = u32::try_from(lim_i64.saturating_add(off_i64))
          {
            limit_val = Some(total.max(1));
          }
        }
        break;
      }
      _ => break,
    }
  }
  if has_unmatched_sort {
    return (false, None, false);
  }
  let reverse = sort_matched.unwrap_or(false);
  let matches_sort = sort_matched.is_some();
  (reverse, limit_val, matches_sort)
}

pub(super) struct CompositeBound {
  pub(super) eq_prefix_len: usize,
  pub(super) has_range: bool,
  pub(super) every_bound_exact: bool,
  pub(super) upper_only_nullable: bool,
  pub(super) start: Option<Vec<u8>>,
  pub(super) stop: Option<Vec<u8>>,
  pub(super) range_li: TableRangeLi,
}

pub(super) fn build_composite_key_bound(
  base_prefix: &[u8],
  key_col_li: &[ColId],
  meta: &TableMeta,
  pred_ctx: &ScanPredContext,
  is_pk: bool,
) -> CompositeBound {
  let mut prefix = IndexKeyBuf::from_slice(base_prefix);
  let mut eq_prefix_len = 0usize;
  let mut every_bound_exact = true;
  for &cid in key_col_li {
    let Some((_, val)) = pred_ctx.eq_li.iter().find(|(c, _)| *c == cid) else {
      break;
    };
    let col_ty = meta.column(cid).map_or(SqlType::Unknown, |c| c.pg_type);
    if encode_pk_col_byte_li(val, col_ty, &mut prefix).is_some() {
      eq_prefix_len += 1;
    } else {
      every_bound_exact = false;
      break;
    }
  }
  if eq_prefix_len == key_col_li.len() {
    let start = Some(prefix.to_vec());
    let stop = if is_pk {
      let mut s = prefix.to_vec();
      s.push(0);
      Some(s)
    } else {
      prefix_next(&prefix)
    };
    return CompositeBound {
      eq_prefix_len,
      has_range: false,
      every_bound_exact,
      upper_only_nullable: false,
      start,
      stop,
      range_li: Vec::new(),
    };
  }
  let next_cid = key_col_li[eq_prefix_len];
  let next_ty = meta
    .column(next_cid)
    .map_or(SqlType::Unknown, |c| c.pg_type);
  let mut local_start: Option<Vec<u8>> = None;
  let mut local_stop: Option<Vec<u8>> = None;
  let mut has_range = false;
  for (cid, op, val) in &pred_ctx.range_li {
    if *cid != next_cid {
      continue;
    }
    if !index_key_order_preserving(next_ty) {
      every_bound_exact = false;
      continue;
    }
    let mut col_buf = prefix.clone();
    if encode_pk_col_byte_li(val, next_ty, &mut col_buf).is_none() {
      every_bound_exact = false;
      continue;
    }
    has_range = true;
    match op {
      BinaryOp::Ge => {
        let b = col_buf.to_vec();
        if local_start.as_ref().is_none_or(|prev| b > *prev) {
          local_start = Some(b);
        }
      }
      BinaryOp::Gt => {
        if let Some(b) = prefix_next(&col_buf) {
          if local_start.as_ref().is_none_or(|prev| b > *prev) {
            local_start = Some(b);
          }
        } else {
          every_bound_exact = false;
        }
      }
      BinaryOp::Lt => {
        let b = col_buf.to_vec();
        if local_stop.as_ref().is_none_or(|prev| b < *prev) {
          local_stop = Some(b);
        }
      }
      BinaryOp::Le => {
        if let Some(b) = prefix_next(&col_buf) {
          if local_stop.as_ref().is_none_or(|prev| b < *prev) {
            local_stop = Some(b);
          }
        } else {
          every_bound_exact = false;
        }
      }
      _ => {}
    }
  }

  let mut multi_li: TableRangeLi = Vec::new();
  if !has_range && let Some((_, val_li)) = pred_ctx.in_eq_li.iter().find(|(c, _)| *c == next_cid) {
    let last_col = eq_prefix_len + 1 == key_col_li.len();
    for val in val_li {
      let mut k = prefix.clone();
      if encode_pk_col_byte_li(val, next_ty, &mut k).is_none() {
        multi_li.clear();
        every_bound_exact = false;
        break;
      }
      let start_b = k.to_vec();
      let stop_b = if is_pk && last_col {
        let mut s = start_b.clone();
        s.push(0);
        Some(s)
      } else {
        prefix_next(&start_b)
      };
      multi_li.push((Some(start_b), stop_b));
    }
    if !multi_li.is_empty() {
      multi_li.sort();
      multi_li.dedup();
      has_range = true;
    }
  }

  let upper_only_nullable = local_start.is_none()
    && local_stop.is_some()
    && meta.column(next_cid).is_none_or(|c| !c.not_null);
  let prefix_start = (!prefix.is_empty()).then(|| prefix.to_vec());
  let prefix_stop = if prefix.is_empty() {
    None
  } else {
    prefix_next(&prefix)
  };
  let start = match (prefix_start, local_start) {
    (Some(p), Some(l)) => Some(p.max(l)),
    (Some(p), None) => Some(p),
    (None, l) => l,
  };
  let stop = match (prefix_stop, local_stop) {
    (Some(p), Some(l)) => Some(p.min(l)),
    (Some(p), None) => Some(p),
    (None, l) => l,
  };
  CompositeBound {
    eq_prefix_len,
    has_range,
    every_bound_exact,
    upper_only_nullable,
    start,
    stop,
    range_li: multi_li,
  }
}

pub(super) fn conjuncts_all_covered_by_key(
  ctx: &ScanHintCtx<'_>,
  key_col_li: &[ColId],
  covered_len: usize,
  has_or_eq: bool,
) -> bool {
  let ScanHintCtx {
    plan,
    pred_ctx,
    meta,
    projection,
    now_micro,
    ..
  } = *ctx;
  for conjunct in collect_conjunct_li(&plan.expr, &pred_ctx.direct_pred_li) {
    if has_or_eq
      && matches!(plan.expr.node(conjunct), Some(ExprNode::Or(..)))
      && let Some((s, _)) =
        collect_single_col_or_eq(plan, conjunct, 0, &SlotValue::default(), now_micro)
      && let Some(cid) = resolve_col_id(s as u32, meta, Some(projection))
      && key_col_li[..covered_len].contains(&cid)
    {
      continue;
    }
    let Some(ExprNode::Binary { op, left, right }) = plan.expr.node(conjunct) else {
      return false;
    };
    if !matches!(
      op,
      BinaryOp::Eq | BinaryOp::Ge | BinaryOp::Gt | BinaryOp::Le | BinaryOp::Lt
    ) {
      return false;
    }
    let cid = if let Some((s, _)) = unwrap_same_family_slot(plan, *left)
      && !expr_has_column(&plan.expr, *right)
    {
      resolve_col_id(s as u32, meta, Some(projection))
    } else if let Some((s, _)) = unwrap_same_family_slot(plan, *right)
      && !expr_has_column(&plan.expr, *left)
    {
      resolve_col_id(s as u32, meta, Some(projection))
    } else {
      None
    };
    let Some(cid) = cid else {
      return false;
    };
    if !key_col_li[..covered_len].contains(&cid) {
      return false;
    }
  }
  true
}

pub(super) fn extract_single_pk_bound(
  meta: &TableMeta,
  pk_col: ColId,
  pred_ctx: &ScanPredContext,
) -> CompositeBound {
  let Some(pk_meta) = meta.column(pk_col) else {
    return CompositeBound {
      eq_prefix_len: 0,
      has_range: false,
      every_bound_exact: false,
      upper_only_nullable: false,
      start: None,
      stop: None,
      range_li: Vec::new(),
    };
  };
  let is_int_pk = matches!(
    pk_meta.pg_type,
    SqlType::Int2 | SqlType::Int4 | SqlType::Int8
  );
  let is_text_pk = matches!(
    pk_meta.pg_type,
    SqlType::Text | SqlType::Varchar | SqlType::Char
  );
  let mut start: Option<Vec<u8>> = None;
  let mut stop: Option<Vec<u8>> = None;
  let mut every_bound_exact = true;
  let mut has_range = false;
  let mut eq_prefix_len = 0usize;

  if let Some((_, val)) = pred_ctx.eq_li.iter().find(|(c, _)| *c == pk_col) {
    let h = typed_handle_of(val, pk_meta.pg_type).encode_handle();
    let mut s = h.clone();
    s.push(0);
    eq_prefix_len = 1;
    start = Some(h);
    stop = Some(s);
  }
  for (cid, op, val) in &pred_ctx.range_li {
    if *cid != pk_col {
      continue;
    }
    if is_int_pk && let Some(num) = datum_to_i64(val) {
      has_range = true;
      match op {
        BinaryOp::Ge => {
          let bound = Handle::Int(num).encode_handle();
          if start.as_ref().is_none_or(|prev| bound > *prev) {
            start = Some(bound);
          }
        }
        BinaryOp::Gt => {
          if let Some(next) = num.checked_add(1) {
            let bound = Handle::Int(next).encode_handle();
            if start.as_ref().is_none_or(|prev| bound > *prev) {
              start = Some(bound);
            }
          } else {
            every_bound_exact = false;
          }
        }
        BinaryOp::Lt => {
          let bound = Handle::Int(num).encode_handle();
          if stop.as_ref().is_none_or(|prev| bound < *prev) {
            stop = Some(bound);
          }
        }
        BinaryOp::Le => {
          if let Some(next) = num.checked_add(1) {
            let bound = Handle::Int(next).encode_handle();
            if stop.as_ref().is_none_or(|prev| bound < *prev) {
              stop = Some(bound);
            }
          } else {
            every_bound_exact = false;
          }
        }
        _ => every_bound_exact = false,
      }
      continue;
    }
    if is_text_pk
      && let OwnedDatum::Text(text) = val
      && text.len() >= 4
      && !text.as_bytes().contains(&0)
      && matches!(op, BinaryOp::Ge | BinaryOp::Gt)
    {
      has_range = true;
      let bound = typed_handle_of(val, pk_meta.pg_type).encode_handle();
      if start.as_ref().is_none_or(|prev| bound > *prev) {
        start = Some(bound);
      }
      if *op == BinaryOp::Gt {
        every_bound_exact = false;
      }
      continue;
    }
    every_bound_exact = false;
  }
  let mut range_li: TableRangeLi = Vec::new();
  if eq_prefix_len == 0
    && !has_range
    && let Some((_, val_li)) = pred_ctx.in_eq_li.iter().find(|(c, _)| *c == pk_col)
  {
    for val in val_li {
      let h = typed_handle_of(val, pk_meta.pg_type).encode_handle();
      let mut s = h.clone();
      s.push(0);
      range_li.push((Some(h), Some(s)));
    }
    range_li.sort();
    range_li.dedup();
    has_range = !range_li.is_empty();
  }
  CompositeBound {
    eq_prefix_len,
    has_range,
    every_bound_exact,
    upper_only_nullable: false,
    start,
    stop,
    range_li,
  }
}

pub(super) fn extract_pk_range_and_limit_ctx(ctx: &ScanHintCtx<'_>) -> RangeLimitHint {
  let Some(pk_key_li) = pk_col_li(ctx.meta) else {
    let limit = if !ctx.pred_ctx.crossed_join && ctx.pred_ctx.direct_pred_li.is_empty() {
      resolve_scan_order_limit(ctx, &[], 0).1
    } else {
      None
    };
    return RangeLimitHint {
      limit,
      ..RangeLimitHint::default()
    };
  };
  let mut bound = if let [single_pk] = pk_key_li {
    extract_single_pk_bound(ctx.meta, *single_pk, ctx.pred_ctx)
  } else {
    build_composite_key_bound(&[], pk_key_li, ctx.meta, ctx.pred_ctx, true)
  };
  // The shared optimizer proves a predicate unsatisfiable when it returns no
  // range while every conjunct was SARGable. A zero-row limit then skips the
  // storage scan instead of re-deriving the contradiction locally.
  if let Some(first_pk) = pk_key_li.first()
    && let Some(slot) = ctx.projection.iter().position(|col| col == first_pk)
    && let Ok(slot) = u32::try_from(slot)
  {
    for filter in &ctx.pred_ctx.direct_pred_li {
      if let Ok(pruned) = OptimizerPipeline::<NoStatsCatalog, PgDialect>::scan_range(
        ctx.plan,
        Some(*filter),
        slot,
        ctx.meta.scope_id,
      ) && pruned.full
        && pruned.range_li.is_empty()
      {
        return RangeLimitHint {
          limit: Some(0),
          ..RangeLimitHint::default()
        };
      }
    }
  }
  if bound.eq_prefix_len == 0
    && !bound.has_range
    && bound.range_li.is_empty()
    && let Some(range_li) = extract_or_pk_range_li(
      &OrRangeCtx {
        target: PredTarget {
          plan: ctx.plan,
          meta: ctx.meta,
          projection: Some(ctx.projection),
          slot: ctx.slot,
          now_micro: ctx.now_micro,
        },
        pk_key_li,
        base_ctx: ctx.pred_ctx,
      },
      &ctx.pred_ctx.direct_pred_li,
    )
  {
    bound.range_li = range_li;
    bound.has_range = true;
    bound.every_bound_exact = false;
  }
  let covered_len = (bound.eq_prefix_len + usize::from(bound.has_range)).min(pk_key_li.len());
  let all_exact = bound.every_bound_exact
    && conjuncts_all_covered_by_key(ctx, pk_key_li, covered_len, !bound.range_li.is_empty());
  let (reverse, limit_opt, matches_sort) =
    if !ctx.pred_ctx.crossed_join && bound.range_li.len() <= 1 {
      resolve_scan_order_limit(ctx, pk_key_li, bound.eq_prefix_len.min(pk_key_li.len()))
    } else {
      (false, None, false)
    };
  let limit = if all_exact { limit_opt } else { None };
  RangeLimitHint {
    start: bound.start,
    stop: bound.stop,
    range_li: bound.range_li,
    limit,
    reverse,
    eq_prefix_len: bound.eq_prefix_len,
    has_range: bound.has_range,
    matches_sort,
  }
}

pub(super) fn build_index_lookup_hint(
  ctx: &ScanHintCtx<'_>,
  index: &IndexMeta,
) -> Option<SecondaryIndexPick> {
  build_index_lookup_hint_with(ctx, index, false)
}

fn build_index_lookup_hint_with(
  ctx: &ScanHintCtx<'_>,
  index: &IndexMeta,
  require_bounded: bool,
) -> Option<SecondaryIndexPick> {
  let base_prefix = index_prefix(ctx.meta.phys_table_id, index.index_id, ctx.meta.scope_id).ok()?;
  let bound = build_composite_key_bound(
    &base_prefix,
    &index.key_col_li,
    ctx.meta,
    ctx.pred_ctx,
    false,
  );
  if require_bounded && bound.eq_prefix_len == 0 && !(bound.has_range && bound.range_li.is_empty())
  {
    return None;
  }
  let covered_len =
    (bound.eq_prefix_len + usize::from(bound.has_range)).min(index.key_col_li.len());
  let all_exact = bound.every_bound_exact
    && !bound.upper_only_nullable
    && bound.range_li.is_empty()
    && conjuncts_all_covered_by_key(ctx, &index.key_col_li, covered_len, false);
  let (reverse, limit_opt, _matches_sort) =
    if !ctx.pred_ctx.crossed_join && bound.range_li.is_empty() {
      resolve_scan_order_limit(
        ctx,
        &index.key_col_li,
        bound.eq_prefix_len.min(index.key_col_li.len()),
      )
    } else {
      (false, None, false)
    };
  Some(SecondaryIndexPick {
    index: index.clone(),
    start: bound.start.unwrap_or(base_prefix),
    stop: bound.stop.unwrap_or_default(),
    reverse,
    limit: if all_exact { limit_opt } else { None },
  })
}

pub(super) fn select_best_secondary_index(
  ctx: &ScanHintCtx<'_>,
  pk_hint: &RangeLimitHint,
) -> Option<SecondaryIndexPick> {
  let pk_score = (
    pk_hint.eq_prefix_len,
    pk_hint.has_range,
    pk_hint.matches_sort,
  );
  let mut best: Option<(IndexScore, SecondaryIndexPick)> = None;
  for index in &ctx.meta.index_li {
    if !is_plain_btree(index) {
      continue;
    }
    let Ok(base_prefix) = index_prefix(ctx.meta.phys_table_id, index.index_id, ctx.meta.scope_id)
    else {
      continue;
    };
    let bound = build_composite_key_bound(
      &base_prefix,
      &index.key_col_li,
      ctx.meta,
      ctx.pred_ctx,
      false,
    );
    if !bound.range_li.is_empty() {
      continue;
    }
    let (reverse, limit_opt, matches_sort) = if !ctx.pred_ctx.crossed_join {
      resolve_scan_order_limit(
        ctx,
        &index.key_col_li,
        bound.eq_prefix_len.min(index.key_col_li.len()),
      )
    } else {
      (false, None, false)
    };
    let score = (bound.eq_prefix_len, bound.has_range, matches_sort);
    if score == (0, false, false) || score <= pk_score {
      continue;
    }
    let covered_len =
      (bound.eq_prefix_len + usize::from(bound.has_range)).min(index.key_col_li.len());
    let all_exact = bound.every_bound_exact
      && !bound.upper_only_nullable
      && conjuncts_all_covered_by_key(ctx, &index.key_col_li, covered_len, false);
    let pick = SecondaryIndexPick {
      index: index.clone(),
      start: bound.start.unwrap_or(base_prefix),
      stop: bound.stop.unwrap_or_default(),
      reverse,
      limit: if all_exact { limit_opt } else { None },
    };
    if best
      .as_ref()
      .is_none_or(|(best_score, _)| score > *best_score)
    {
      best = Some((score, pick));
    }
  }
  if best.is_none()
    && pk_score == (0, false, false)
    && (!ctx.pred_ctx.eq_li.is_empty() || !ctx.pred_ctx.range_li.is_empty())
  {
    let mut pred_li = Vec::with_capacity(ctx.pred_ctx.eq_li.len() + ctx.pred_ctx.range_li.len());
    for (col_id, _) in &ctx.pred_ctx.eq_li {
      pred_li.push(IndexPredicate::eq(*col_id));
    }
    for (col_id, ..) in &ctx.pred_ctx.range_li {
      pred_li.push(IndexPredicate::range(*col_id));
    }
    let probe = IndexProbe {
      pred_li: &pred_li,
      projection_li: ctx.projection,
      order_col_li: &[],
    };
    if let Some(choice) =
      OptimizerPipeline::<NoStatsCatalog, PgDialect>::select_index(ctx.meta, &probe)
      && (choice.eq_prefix_len > 0 || choice.range_after_prefix)
      && (
        choice.eq_prefix_len,
        choice.range_after_prefix,
        choice.ordered,
      ) > pk_score
    {
      return build_index_lookup_hint_with(ctx, choice.index, true);
    }
  }
  best.map(|(_, pick)| pick)
}
