//! Cached primary-key and unique-index point read fast path.
use core::mem::{replace, take};

use anydb_base::HandleKind;
use anydb_exec::predicate_holds_env;
use anydb_index::Error as IndexError;
use anydb_plan::StmtKind;
use anydb_spi_kv::KvStore;
use anydb_spi_tenant::TenantPlaneSpi;
use anydb_spi_type::KeyspaceId;
use anydb_sql_dialect::NoSysView;
use anydb_store::ReadShape;
use anydb_tuple::{
  INT_HANDLE_LEN, RowKeyAad, TupleBuf, decode_common_handle_index_value, record_prefix_arr,
};
use ordkey::encode_i64_arr;

use super::{prelude::*, *};
use crate::{engine::PRIV_SELECT, sql::diag::store_error_diag};

mod autocommit;
mod pk_probe;
mod plan;
mod probe_key;

pub(crate) use autocommit::{AutocommitSelectCtx, FastFlatOut, execute_point_select_autocommit};
use plan::{PointProbe, resolve_fast_limit, resolve_point_probe};
pub(crate) use plan::{
  PointSelectFastPlan, expr_needs_effect, has_slot_param, plain_pred, slots_within,
};
use probe_key::{PointKeySet, ProbeKeyBuf};

/// Projects a decoded row into output order without cloning untouched columns.
///
/// An identity projection moves the row through; distinct slots move each value
/// out of the row; a repeated slot falls back to cloning because the earlier
/// occurrence already consumed its value. A non-column item list is evaluated
/// against the intact row.
fn project_row(
  fast: &PointSelectFastPlan,
  plan: &PlanRef<'_>,
  mut row: DataRow,
  slot: &SlotValue,
  env: EvalEnv<'_, NoSysView>,
) -> PgResult<DataRow> {
  if let Some(expr_li) = &fast.item_expr_li {
    let mut out = Vec::with_capacity(expr_li.len());
    for &expr in expr_li {
      out.push(eval_expr_env(plan, expr, &row, slot, env).map_err(exec_diag)?);
    }
    return Ok(out);
  }
  if fast.is_identity_project {
    return Ok(row);
  }
  let distinct = if row.len() <= 64 {
    let mut bits = 0_u64;
    fast.project_slot_li.iter().all(|&i| {
      let ok = i < row.len() && (bits & (1_u64 << i)) == 0;
      bits |= 1_u64 << (i & 63);
      ok
    })
  } else {
    let mut seen = vec![false; row.len()];
    fast
      .project_slot_li
      .iter()
      .all(|&i| seen.get_mut(i).is_some_and(|f| !replace(f, true)))
  };
  let mut out = Vec::with_capacity(fast.project_slot_li.len());
  for &i in &fast.project_slot_li {
    out.push(if distinct {
      let cell = row
        .get_mut(i)
        .ok_or_else(|| internal("projected column index out of bounds"))?;
      replace(cell, OwnedDatum::Null)
    } else {
      row
        .get(i)
        .ok_or_else(|| internal("projected column index out of bounds"))?
        .clone()
    });
  }
  Ok(out)
}

/// Filter verdict of one decoded row.
enum RowVerdict {
  Keep(DataRow),
  Drop,
  Fallback,
}

fn filter_project_one(
  fast: &PointSelectFastPlan,
  plan_ref: &PlanRef<'_>,
  row: DataRow,
  slot: &SlotValue,
  env: EvalEnv<'_, NoSysView>,
  fallback_on_miss: bool,
) -> PgResult<RowVerdict> {
  for pred in &fast.pred_li {
    if !predicate_holds_env(plan_ref, *pred, &row, slot, env).map_err(exec_diag)? {
      return Ok(if fallback_on_miss {
        RowVerdict::Fallback
      } else {
        RowVerdict::Drop
      });
    }
  }
  Ok(RowVerdict::Keep(project_row(
    fast, plan_ref, row, slot, env,
  )?))
}

struct ProbeEvalCtx<'a> {
  fast: &'a PointSelectFastPlan,
  plan_ref: PlanRef<'a>,
  slot: &'a SlotValue,
  env: EvalEnv<'a, NoSysView>,
  limit: Option<usize>,
}

fn decode_filter_project_one(
  eval: &ProbeEvalCtx<'_>,
  keyspace_id: KeyspaceId,
  row_key: &[u8],
  raw: &[u8],
  fallback_on_miss: bool,
) -> PgResult<RowVerdict> {
  let aad = RowKeyAad::new(keyspace_id, row_key);
  let row = eval
    .fast
    .store
    .decode_projected(raw, &eval.fast.projection, aad)
    .map_err(store_error_diag)?;
  filter_project_one(
    eval.fast,
    &eval.plan_ref,
    row,
    eval.slot,
    eval.env,
    fallback_on_miss,
  )
}

fn decode_filter_project_batch(
  eval: &ProbeEvalCtx<'_>,
  keyspace_id: KeyspaceId,
  key_ref_li: &[&[u8]],
  raw_li: Vec<Option<Vec<u8>>>,
  fallback_on_miss: bool,
) -> PgResult<Option<Vec<DataRow>>> {
  let cap = eval.limit.map_or(raw_li.len(), |lim| lim.min(raw_li.len()));
  let mut out_li = Vec::with_capacity(cap);
  for (&row_key, raw) in key_ref_li.iter().zip(raw_li) {
    if eval.limit.is_some_and(|lim| out_li.len() >= lim) {
      break;
    }
    let Some(raw) = raw else {
      continue;
    };
    match decode_filter_project_one(eval, keyspace_id, row_key, &raw, fallback_on_miss)? {
      RowVerdict::Keep(row) => out_li.push(row),
      RowVerdict::Drop => {}
      RowVerdict::Fallback => return Ok(None),
    }
  }
  Ok(Some(out_li))
}

fn append_unique_row_key(
  buf: &mut impl TupleBuf,
  prefix: &[u8],
  idx_val: &[u8],
  handle_kind: HandleKind,
) -> PgResult<()> {
  buf.extend_from_slice(prefix);
  match handle_kind {
    HandleKind::IntHandle => {
      let (&raw, rest) = idx_val
        .split_first_chunk::<INT_HANDLE_LEN>()
        .ok_or_else(|| {
          store_error_diag(IndexError::CorruptEntry("integer unique value width").into())
        })?;
      if !rest.is_empty() {
        return Err(store_error_diag(
          IndexError::CorruptEntry("integer unique value width").into(),
        ));
      }
      buf.extend_from_slice(&encode_i64_arr(i64::from_be_bytes(raw)));
    }
    HandleKind::CommonHandle => {
      let raw =
        decode_common_handle_index_value(idx_val).map_err(|err| store_error_diag(err.into()))?;
      buf.extend_from_slice(raw);
    }
  }
  Ok(())
}

async fn execute_pk_probe<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static>(
  ctx: &BridgeCtx<'_, B, P>,
  eval: &ProbeEvalCtx<'_>,
  keys: PointKeySet,
) -> PgResult<Option<Vec<DataRow>>> {
  if keys.is_empty() {
    return Ok(Some(Vec::new()));
  }
  let mut txn = ctx.txn.lease().map_err(store_error_diag)?;
  let keyspace_id = txn.keyspace_id();
  txn
    .track_read(ReadShape::Point, eval.fast.store.meta().phys_table_id)
    .await
    .map_err(store_error_diag)?;
  if keys.len() == 1 {
    let key = keys
      .get(0)
      .ok_or_else(|| internal("point probe key missing"))?;
    let raw = if let Some((strength, policy)) = eval.fast.lock {
      txn
        .get_for_update_row(key, strength, policy)
        .await
        .map_err(store_error_diag)?
    } else {
      txn.get(key).await.map_err(store_error_diag)?
    };
    drop(txn);
    let Some(raw) = raw else {
      return Ok(Some(Vec::new()));
    };
    return match decode_filter_project_one(eval, keyspace_id, key, &raw, false)? {
      RowVerdict::Keep(row) => Ok(Some(vec![row])),
      RowVerdict::Drop => Ok(Some(Vec::new())),
      RowVerdict::Fallback => Ok(None),
    };
  }
  let mut key_ref_li: Vec<&[u8]> = Vec::with_capacity(keys.len());
  keys
    .collect_slices(&mut key_ref_li)
    .ok_or_else(|| internal("point probe key missing"))?;
  let raw_li = if let Some((strength, policy)) = eval.fast.lock {
    txn
      .batch_get_for_update_slices(&key_ref_li, strength, policy)
      .await
      .map_err(store_error_diag)?
  } else {
    txn
      .batch_get_slices(&key_ref_li)
      .await
      .map_err(store_error_diag)?
  };
  drop(txn);
  decode_filter_project_batch(eval, keyspace_id, &key_ref_li, raw_li, false)
}

async fn execute_unique_probe<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static>(
  ctx: &BridgeCtx<'_, B, P>,
  eval: &ProbeEvalCtx<'_>,
  keys: PointKeySet,
) -> PgResult<Option<Vec<DataRow>>> {
  if keys.is_empty() {
    return Ok(Some(Vec::new()));
  }
  let mut txn = ctx.txn.lease().map_err(store_error_diag)?;
  let keyspace_id = txn.keyspace_id();
  let meta = eval.fast.store.meta();
  txn
    .track_read(ReadShape::Predicate, meta.phys_table_id)
    .await
    .map_err(store_error_diag)?;
  let handle_kind = eval.fast.store.handle_layout().handle_kind();
  let prefix = record_prefix_arr(meta.phys_table_id);
  let fallback_on_miss = eval.fast.lock.is_some();
  if keys.len() == 1 {
    let single = keys
      .get(0)
      .ok_or_else(|| internal("unique probe key missing"))?;
    let Some(idx_val) = txn.get(single).await.map_err(store_error_diag)? else {
      return Ok(Some(Vec::new()));
    };
    let mut row_key = ProbeKeyBuf::new();
    append_unique_row_key(&mut row_key, &prefix, &idx_val, handle_kind)?;
    let raw = if let Some((strength, policy)) = eval.fast.lock {
      txn
        .get_for_update_row(row_key.as_slice(), strength, policy)
        .await
        .map_err(store_error_diag)?
    } else {
      txn
        .get(row_key.as_slice())
        .await
        .map_err(store_error_diag)?
    };
    drop(txn);
    let Some(raw) = raw else {
      return Ok(Some(Vec::new()));
    };
    return match decode_filter_project_one(
      eval,
      keyspace_id,
      row_key.as_slice(),
      &raw,
      fallback_on_miss,
    )? {
      RowVerdict::Keep(row) => Ok(Some(vec![row])),
      RowVerdict::Drop => Ok(Some(Vec::new())),
      RowVerdict::Fallback => Ok(None),
    };
  }
  let mut idx_ref_li: Vec<&[u8]> = Vec::with_capacity(keys.len());
  keys
    .collect_slices(&mut idx_ref_li)
    .ok_or_else(|| internal("unique probe key missing"))?;
  let idx_val_li = txn
    .batch_get_slices(&idx_ref_li)
    .await
    .map_err(store_error_diag)?;
  let mut row_key_buf = Vec::with_capacity(idx_val_li.len().saturating_mul(16));
  let mut row_key_span_li: Vec<(usize, usize)> = Vec::with_capacity(idx_val_li.len());
  for idx_val in idx_val_li.into_iter().flatten() {
    let start = row_key_buf.len();
    append_unique_row_key(&mut row_key_buf, &prefix, &idx_val, handle_kind)?;
    row_key_span_li.push((start, row_key_buf.len() - start));
  }
  if row_key_span_li.is_empty() {
    return Ok(Some(Vec::new()));
  }
  if let &[(start, len)] = row_key_span_li.as_slice() {
    let row_key = row_key_buf
      .get(start..start.saturating_add(len))
      .ok_or_else(|| internal("unique row key span missing"))?;
    let raw = if let Some((strength, policy)) = eval.fast.lock {
      txn
        .get_for_update_row(row_key, strength, policy)
        .await
        .map_err(store_error_diag)?
    } else {
      txn.get(row_key).await.map_err(store_error_diag)?
    };
    drop(txn);
    let Some(raw) = raw else {
      return Ok(Some(Vec::new()));
    };
    return match decode_filter_project_one(eval, keyspace_id, row_key, &raw, fallback_on_miss)? {
      RowVerdict::Keep(row) => Ok(Some(vec![row])),
      RowVerdict::Drop => Ok(Some(Vec::new())),
      RowVerdict::Fallback => Ok(None),
    };
  }
  let mut row_ref_li: Vec<&[u8]> = Vec::with_capacity(row_key_span_li.len());
  for &(start, len) in &row_key_span_li {
    row_ref_li.push(
      row_key_buf
        .get(start..start.saturating_add(len))
        .ok_or_else(|| internal("unique row key span missing"))?,
    );
  }
  let raw_li = if let Some((strength, policy)) = eval.fast.lock {
    txn
      .batch_get_for_update_slices(&row_ref_li, strength, policy)
      .await
      .map_err(store_error_diag)?
  } else {
    txn
      .batch_get_slices(&row_ref_li)
      .await
      .map_err(store_error_diag)?
  };
  drop(txn);
  decode_filter_project_batch(eval, keyspace_id, &row_ref_li, raw_li, fallback_on_miss)
}

/// Restores moved `param_li` back to the caller on every return or cancel path.
pub(super) struct ParamSlotGuard<'a> {
  pub(super) dst: &'a mut Vec<OwnedDatum>,
  pub(super) slot: SlotValue,
  pub(super) moved: bool,
}

impl<'a> ParamSlotGuard<'a> {
  pub(super) fn new(
    dst: &'a mut Vec<OwnedDatum>,
    has_param: bool,
    effect: Option<Rc<RefCell<EvalEffect>>>,
  ) -> Self {
    let moved = has_param && !dst.is_empty();
    let param_li = if moved { take(dst) } else { Vec::new() };
    Self {
      dst,
      slot: SlotValue {
        param_li,
        effect,
        ..SlotValue::default()
      },
      moved,
    }
  }
}

impl Drop for ParamSlotGuard<'_> {
  fn drop(&mut self) {
    if self.moved {
      *self.dst = take(&mut self.slot.param_li);
    }
  }
}

/// Executes a cached point select, or returns `None` when its parameters do
/// not resolve to a primary-key or unique-index point set.
pub(crate) async fn execute_point_select_fast<
  B: KvStore + Clone + 'static,
  P: TenantPlaneSpi + 'static,
>(
  ctx: &BridgeCtx<'_, B, P>,
  fast: &PointSelectFastPlan,
  plan: &Rc<PlanIr>,
  param_li: &mut Vec<OwnedDatum>,
) -> PgResult<Option<Vec<DataRow>>> {
  super::priv_check::check_one_table_priv(
    ctx.engine,
    ctx.auth,
    ctx.catalog.as_deref(),
    fast.store.meta(),
    PRIV_SELECT,
    ctx.backend_pid,
  )?;
  let Some(resolved_limit) = resolve_fast_limit(fast, param_li) else {
    return Ok(None);
  };
  if resolved_limit == Some(0) {
    return Ok(Some(Vec::new()));
  }
  let plan_ref = PlanIr::as_ref(plan);
  let effect = fast.needs_effect.then(|| Rc::clone(&ctx.effect));
  let guard = ParamSlotGuard::new(param_li, fast.has_param, effect);
  let Some(probe) = resolve_point_probe(&plan_ref, fast, &guard.slot, ctx.stmt_now_micro) else {
    return Ok(None);
  };
  let env: EvalEnv<'_, NoSysView> = EvalEnv {
    host: None,
    policy: dialect_policy::<PgDialect>(),
    now_micro: Some(ctx.stmt_now_micro),
    effect: fast.needs_effect.then_some(ctx.effect.as_ref()),
  };
  let out = {
    let eval = ProbeEvalCtx {
      fast,
      plan_ref,
      slot: &guard.slot,
      env,
      limit: resolved_limit,
    };
    match probe {
      PointProbe::Pk(keys) => execute_pk_probe(ctx, &eval, keys).await,
      PointProbe::UniqueIndex { keys, .. } => execute_unique_probe(ctx, &eval, keys).await,
    }
  };
  drop(guard);
  out
}

fn lock_label(strength: StoreLockStrength) -> &'static str {
  match strength {
    StoreLockStrength::Update => " (FOR UPDATE)",
    StoreLockStrength::NoKeyUpdate => " (FOR NO KEY UPDATE)",
    StoreLockStrength::Share => " (FOR SHARE)",
    StoreLockStrength::KeyShare => " (FOR KEY SHARE)",
  }
}

type ExplainOptPair = (Box<str>, Box<str>);

impl PointSelectFastPlan {
  /// Annotates plain-text `EXPLAIN` output with `PointGet` / `BatchPointGet`
  /// when the reachable plan qualifies for the point-access fast path.
  pub(crate) fn annotate_explain<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static>(
    ctx: &BridgeCtx<'_, B, P>,
    plan: &PlanIr,
    option_li: &[ExplainOptPair],
    inner_root: PlanId,
    param_li: &mut Vec<OwnedDatum>,
    rendered: String,
  ) -> String {
    annotate_explain_point_access(ctx, plan, option_li, inner_root, param_li, rendered)
  }
}

fn is_sort_explain_line(line: &str) -> bool {
  let trimmed = line.trim_start_matches(' ');
  let after_arrow = trimmed.strip_prefix("->  ").unwrap_or(trimmed);
  after_arrow == "Sort" || after_arrow.starts_with("Sort ")
}

fn strip_explain_indent(line: &str, dedent: usize, elided_root: &mut bool) -> String {
  let mut rest = line;
  let mut rem = dedent;
  while rem > 0 && rest.starts_with(' ') {
    rest = &rest[1..];
    rem -= 1;
  }
  if *elided_root && let Some(root_line) = rest.strip_prefix("->  ") {
    *elided_root = false;
    return root_line.to_owned();
  }
  rest.to_owned()
}

fn replace_scan_target(line: &str, table: &str, replacement: &str) -> Option<String> {
  let seq_target = format!("Seq Scan on {table}");
  if let Some(pos) = line.find(&seq_target) {
    let tail = &line[pos + seq_target.len()..];
    if tail.is_empty() || tail.starts_with(' ') {
      return Some(format!("{}{replacement}{tail}", &line[..pos]));
    }
  }
  let idx_prefix = format!("Index Scan on {table} using ");
  let idx_only_prefix = format!("Index Only Scan on {table} using ");
  for prefix in [&idx_prefix, &idx_only_prefix] {
    if let Some(pos) = line.find(prefix.as_str()) {
      let after_prefix = &line[pos + prefix.len()..];
      let suffix = after_prefix
        .find("  (")
        .or_else(|| after_prefix.find(" ("))
        .map_or("", |off| &after_prefix[off..]);
      return Some(format!("{}{replacement}{suffix}", &line[..pos]));
    }
  }
  None
}

fn apply_root_actual(line: String, actual: &str) -> String {
  if let Some(pos) = line.find(" (actual ") {
    format!("{}{actual}", &line[..pos])
  } else {
    format!("{line}{actual}")
  }
}

fn annotate_explain_point_access<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static>(
  ctx: &BridgeCtx<'_, B, P>,
  plan: &PlanIr,
  option_li: &[ExplainOptPair],
  inner_root: PlanId,
  param_li: &mut Vec<OwnedDatum>,
  rendered: String,
) -> String {
  let is_text = !option_li.iter().any(|(name, value)| {
    name.eq_ignore_ascii_case("format") && !value.eq_ignore_ascii_case("text")
  });
  let Some(catalog) = ctx.catalog.as_deref() else {
    return rendered;
  };
  if !is_text {
    return rendered;
  }
  let mut inner_plan = plan.clone().with_root(inner_root);
  inner_plan.stmt_kind = StmtKind::Select;
  let inner_rc = Rc::new(inner_plan);
  let Some(fast) = PointSelectFastPlan::build(&inner_rc, catalog, ctx.engine) else {
    return rendered;
  };
  if resolve_fast_limit(&fast, param_li).is_none() {
    return rendered;
  }
  let plan_ref = PlanIr::as_ref(&inner_rc);
  let effect = fast.needs_effect.then(|| Rc::clone(&ctx.effect));
  let guard = ParamSlotGuard::new(param_li, fast.has_param, effect);
  let Some(probe) = resolve_point_probe(&plan_ref, &fast, &guard.slot, ctx.stmt_now_micro) else {
    return rendered;
  };
  let table = fast.store.meta().name.as_str();
  let suffix = fast.lock.map_or("", |(strength, _)| lock_label(strength));
  let replacement = match probe {
    PointProbe::Pk(handle_li) if handle_li.is_empty() => return rendered,
    PointProbe::Pk(handle_li) if handle_li.len() > 1 => {
      format!(
        "BatchPointGet on {table} (keys={}){suffix}",
        handle_li.len()
      )
    }
    PointProbe::Pk(_) => format!("PointGet on {table}{suffix}"),
    PointProbe::UniqueIndex { keys, .. } if keys.is_empty() => return rendered,
    PointProbe::UniqueIndex { index_name, .. } => {
      format!("PointGet on {table} using {index_name}{suffix}")
    }
  };
  let elide_sort = fast.pk_sort_desc.is_some();
  let mut replaced = false;
  let mut dedent = 0_usize;
  let mut elided_root = false;
  let mut root_actual: Option<&str> = None;
  let mut skip_sort_detail = false;
  let mut out_li = Vec::new();
  for line in rendered.lines() {
    if !replaced && elide_sort {
      if is_sort_explain_line(line) {
        if !line.starts_with(' ') && !line.starts_with("->  ") {
          elided_root = true;
          root_actual = line.find(" (actual ").map(|pos| &line[pos..]);
        }
        dedent += 2;
        skip_sort_detail = true;
        continue;
      }
      if skip_sort_detail {
        if !line.contains("->  ") && line.starts_with(' ') {
          continue;
        }
        skip_sort_detail = false;
      }
    }
    if replaced && dedent > 0 && !line.starts_with(' ') {
      dedent = 0;
    }
    let was_promoted = elided_root;
    let adjusted = if dedent > 0 || elided_root {
      strip_explain_indent(line, dedent, &mut elided_root)
    } else {
      line.to_owned()
    };
    let mut next_line =
      if !replaced && let Some(updated) = replace_scan_target(&adjusted, table, &replacement) {
        replaced = true;
        updated
      } else {
        adjusted
      };
    if was_promoted
      && !elided_root
      && let Some(actual) = root_actual.take()
    {
      next_line = apply_root_actual(next_line, actual);
    }
    out_li.push(next_line);
  }
  if !replaced {
    return rendered;
  }
  out_li.join("\n")
}
