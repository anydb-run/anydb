//! Autocommit unlocked point-select fast path with direct flat encoding.

use core::cell::Cell;
use std::time::Instant;

use anydb_base::{Datum, HandleKind, apply_numeric_scale, now_instant};
use anydb_exec::predicate_holds_env;
use anydb_index::{Handle, decode_unique_value};
use anydb_pg_err::SQLSTATE_INTERNAL_ERROR;
use anydb_pg_proto::{
  FormatCode, TimeZoneSpec, pg_error,
  point_stat::{PointKind, PointStage, elapsed_micros, record_point_stage},
};
use anydb_spi_kv::{KvErr, KvStore, KvTxn};
use anydb_spi_tenant::TenantPlaneSpi;
use anydb_spi_type::{DeadlineMs, KeyspaceId, SqlType};
use anydb_sql_dialect::NoSysView;
use anydb_store::{DecodedCell, decode_v2_col_borrowed, default_value};
use anydb_tuple::{Error as TupleError, RowCell, RowKeyAad, RowV2, TupleBuf};
use hlc_clock::HlcTs;
use ordkey::encode_i64_arr;

use super::{
  ParamSlotGuard,
  plan::{PointProbe, PointSelectFastPlan, resolve_fast_limit, resolve_point_probe},
  probe_key::{PointKeySet, ProbeKeyBuf},
};
use crate::sql::{
  FLAT_NULL_START,
  diag::{check_deadline, store_error_diag},
  exec_bridge::{prelude::*, *},
  prelude::encode_row_cell_into,
};

struct OneRowCtx<'a> {
  keyspace_id: KeyspaceId,
  slot: &'a SlotValue,
  now_micro: i64,
  effect: Option<&'a RefCell<EvalEffect>>,
  covered: bool,
}

/// Reusable output buffers for direct flat encoding of autocommit point reads.
pub(crate) struct FastFlatOut<'a> {
  pub buf: &'a mut Vec<u8>,
  pub span_li: &'a mut Vec<(u32, u32)>,
  pub col_ty_li: &'a [SqlType],
  pub col_fmt_li: &'a [FormatCode],
  pub time_zone: Option<&'a TimeZoneSpec>,
}

/// Precomputed column mapping for streaming a `RowV2` frame straight into `FastFlatOut`.
pub(super) struct DirectFlatPlan {
  sorted_col_id_li: Vec<i64>,
  out_slot_li: Vec<(usize, usize)>,
  in_order: bool,
}

impl DirectFlatPlan {
  pub(super) fn build(
    meta: &TableMeta,
    projection: &[ColId],
    project_slot_li: &[usize],
  ) -> Option<Self> {
    if project_slot_li.is_empty() {
      return None;
    }
    let mut raw_out_li: Vec<(i64, usize)> = Vec::with_capacity(project_slot_li.len());
    let mut sorted_col_id_li: Vec<i64> = Vec::with_capacity(project_slot_li.len());
    for &proj_slot in project_slot_li {
      let col_id = *projection.get(proj_slot)?;
      let meta_idx = meta
        .column_li
        .binary_search_by_key(&col_id.get(), |col| col.col_id.get())
        .ok()?;
      let id = i64::from(col_id.get());
      raw_out_li.push((id, meta_idx));
      sorted_col_id_li.push(id);
    }
    sorted_col_id_li.sort_unstable();
    sorted_col_id_li.dedup();
    let mut out_slot_li: Vec<(usize, usize)> = Vec::with_capacity(raw_out_li.len());
    for (id, meta_idx) in raw_out_li {
      let cell_idx = sorted_col_id_li.binary_search(&id).ok()?;
      out_slot_li.push((cell_idx, meta_idx));
    }
    let in_order = out_slot_li.len() == sorted_col_id_li.len()
      && out_slot_li
        .iter()
        .enumerate()
        .all(|(out_idx, &(cell_idx, _))| out_idx == cell_idx);
    Some(Self {
      sorted_col_id_li,
      out_slot_li,
      in_order,
    })
  }
}

fn push_span(span_li: &mut Vec<(u32, u32)>, start: usize, len: usize) -> PgResult<()> {
  let start = u32::try_from(start)
    .map_err(|_| pg_error(SQLSTATE_INTERNAL_ERROR, "flat result exceeds 4 GiB"))?;
  let len =
    u32::try_from(len).map_err(|_| pg_error(SQLSTATE_INTERNAL_ERROR, "flat cell exceeds 4 GiB"))?;
  span_li.push((start, len));
  Ok(())
}

fn encode_flat_borrowed(out: &mut FastFlatOut<'_>, val: Datum<'_>, col_idx: usize) -> PgResult<()> {
  if val.is_null() {
    out.span_li.push((FLAT_NULL_START, 0));
    return Ok(());
  }
  let ty = out
    .col_ty_li
    .get(col_idx)
    .copied()
    .ok_or_else(|| internal("flat column type missing"))?;
  let fmt = out
    .col_fmt_li
    .get(col_idx)
    .copied()
    .ok_or_else(|| internal("flat column format missing"))?;
  let start = out.buf.len();
  encode_row_cell_into(out.buf, val, ty, fmt, out.time_zone)?;
  let len = out.buf.len() - start;
  push_span(out.span_li, start, len)
}

fn encode_flat_datum(out: &mut FastFlatOut<'_>, val: &OwnedDatum, col_idx: usize) -> PgResult<()> {
  encode_flat_borrowed(out, val.as_datum(), col_idx)
}

enum DirectVisitErr {
  Tuple(TupleError),
  Pg(Box<PgDiag>),
}

impl From<TupleError> for DirectVisitErr {
  fn from(err: TupleError) -> Self {
    Self::Tuple(err)
  }
}

fn encode_direct_cell(
  meta: &TableMeta,
  meta_idx: usize,
  cell: RowCell<'_>,
  out_idx: usize,
  out: &mut FastFlatOut<'_>,
) -> PgResult<()> {
  match cell {
    RowCell::Null => {
      out.span_li.push((FLAT_NULL_START, 0));
      Ok(())
    }
    RowCell::Absent => {
      let col_meta = meta
        .column_li
        .get(meta_idx)
        .ok_or_else(|| internal("projected column metadata missing"))?;
      let owned = apply_numeric_scale(
        default_value(col_meta).map_err(store_error_diag)?,
        col_meta.numeric_scale(),
      );
      encode_flat_datum(out, &owned, out_idx)
    }
    RowCell::Value(raw_val) => {
      let col_meta = meta
        .column_li
        .get(meta_idx)
        .ok_or_else(|| internal("projected column metadata missing"))?;
      let out_ty = out
        .col_ty_li
        .get(out_idx)
        .copied()
        .ok_or_else(|| internal("flat column type missing"))?;
      match decode_v2_col_borrowed(raw_val, col_meta).map_err(store_error_diag)? {
        DecodedCell::Borrowed(Datum::Text(text))
          if matches!(
            out_ty,
            SqlType::Text | SqlType::Varchar | SqlType::Char | SqlType::Name | SqlType::Unknown
          ) =>
        {
          let start = out.buf.len();
          out.buf.extend_from_slice(text.as_bytes());
          push_span(out.span_li, start, text.len())
        }
        DecodedCell::Borrowed(datum) => encode_flat_borrowed(out, datum, out_idx),
        DecodedCell::Owned(owned) => encode_flat_datum(out, &owned, out_idx),
      }
    }
  }
}

/// Streams a single authenticated Row v2 frame directly into `FastFlatOut`
/// without allocating `Vec<OwnedDatum>` or per-column `LocalHipStr` values.
fn encode_row_v2_direct_into_flat(
  fast: &PointSelectFastPlan,
  direct: &DirectFlatPlan,
  key: &[u8],
  raw: &[u8],
  keyspace_id: KeyspaceId,
  out: &mut FastFlatOut<'_>,
) -> PgResult<usize> {
  const STACK_CELL_CAP: usize = 32;
  let schema = fast.store.row_schema();
  let parsed = RowV2::parse_dense(raw, schema, RowKeyAad::new(keyspace_id, key))
    .map_err(|err| store_error_diag(err.into()))?;
  let meta = fast.store.meta();
  out.span_li.reserve(direct.out_slot_li.len());
  if direct.in_order {
    let mut out_idx = 0_usize;
    parsed
      .visit_dense_col_li::<DirectVisitErr, _>(schema, &direct.sorted_col_id_li, |_, cell| {
        let &(_, meta_idx) = direct
          .out_slot_li
          .get(out_idx)
          .ok_or_else(|| DirectVisitErr::Pg(internal("direct flat slot index out of bounds")))?;
        encode_direct_cell(meta, meta_idx, cell, out_idx, out).map_err(DirectVisitErr::Pg)?;
        out_idx += 1;
        Ok(())
      })
      .map_err(|err| match err {
        DirectVisitErr::Tuple(err) => store_error_diag(err.into()),
        DirectVisitErr::Pg(err) => err,
      })?;
    return Ok(1);
  }
  let need = direct.sorted_col_id_li.len();
  let mut stack = [RowCell::Absent; STACK_CELL_CAP];
  let mut heap: Vec<RowCell<'_>> = Vec::new();
  let cell_li: &mut [RowCell<'_>] = if need <= STACK_CELL_CAP {
    &mut stack[..need]
  } else {
    heap.resize(need, RowCell::Absent);
    &mut heap[..need]
  };
  let mut pos = 0_usize;
  parsed
    .visit_dense_col_li::<TupleError, _>(schema, &direct.sorted_col_id_li, |_, cell| {
      if let Some(slot) = cell_li.get_mut(pos) {
        *slot = cell;
      }
      pos += 1;
      Ok(())
    })
    .map_err(|err| store_error_diag(err.into()))?;

  for (out_idx, &(cell_idx, meta_idx)) in direct.out_slot_li.iter().enumerate() {
    let cell = cell_li
      .get(cell_idx)
      .copied()
      .ok_or_else(|| internal("direct flat cell index out of bounds"))?;
    encode_direct_cell(meta, meta_idx, cell, out_idx, out)?;
  }
  Ok(1)
}

fn encode_projected_into_flat(
  fast: &PointSelectFastPlan,
  plan_ref: &PlanRef<'_>,
  row: &[OwnedDatum],
  slot: &SlotValue,
  env: EvalEnv<'_, NoSysView>,
  out: &mut FastFlatOut<'_>,
) -> PgResult<()> {
  let col_cnt = out.col_ty_li.len();
  out.span_li.reserve(col_cnt);
  if let Some(expr_li) = &fast.item_expr_li {
    for (i, &expr) in expr_li.iter().enumerate() {
      let val = eval_expr_env(plan_ref, expr, row, slot, env).map_err(exec_diag)?;
      encode_flat_datum(out, &val, i)?;
    }
  } else if fast.is_identity_project {
    for i in 0..col_cnt {
      let val = row
        .get(i)
        .ok_or_else(|| internal("identity projected column missing"))?;
      encode_flat_datum(out, val, i)?;
    }
  } else {
    for (i, &si) in fast.project_slot_li.iter().enumerate() {
      let val = row
        .get(si)
        .ok_or_else(|| internal("projected column slot missing"))?;
      encode_flat_datum(out, val, i)?;
    }
  }
  Ok(())
}

fn emit_autocommit_row(
  fast: &PointSelectFastPlan,
  plan_ref: &PlanRef<'_>,
  key: &[u8],
  raw: &[u8],
  ctx: OneRowCtx<'_>,
  out: &mut FastFlatOut<'_>,
) -> PgResult<usize> {
  if ctx.covered
    && RowV2::is_dense_frame(raw)
    && let Some(direct) = &fast.direct_flat
    && direct.out_slot_li.len() == out.col_ty_li.len()
  {
    return encode_row_v2_direct_into_flat(fast, direct, key, raw, ctx.keyspace_id, out);
  }
  let row = fast
    .store
    .decode_projected(raw, &fast.projection, RowKeyAad::new(ctx.keyspace_id, key))
    .map_err(store_error_diag)?;
  let env: EvalEnv<'_, NoSysView> = EvalEnv {
    host: None,
    policy: dialect_policy::<PgDialect>(),
    now_micro: Some(ctx.now_micro),
    effect: ctx.effect,
  };
  if !ctx.covered {
    for pred in &fast.pred_li {
      if !predicate_holds_env(plan_ref, *pred, &row, ctx.slot, env).map_err(exec_diag)? {
        return Ok(0);
      }
    }
  }
  encode_projected_into_flat(fast, plan_ref, &row, ctx.slot, env, out)?;
  Ok(1)
}

/// Session facts the autocommit fast path needs before the bridge exists.
pub(crate) struct AutocommitSelectCtx<'a, B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static>
{
  /// Engine owning the storage backend.
  pub engine: &'a EngineCtx<B, P>,
  /// Effective session `timezone`, used by calendar predicates.
  pub time_zone: &'a str,
  /// Session slot receiving the executed point shape for wire attribution.
  pub point_kind: Option<&'a Cell<Option<PointKind>>>,
}

#[inline]
fn stage_micros(start: Instant, end: Instant) -> u64 {
  u64::try_from(end.saturating_duration_since(start).as_micros()).unwrap_or(u64::MAX)
}

fn budget_deadline(budget: TimeoutBudget) -> PgResult<Option<DeadlineMs>> {
  if budget.effective_deadline().is_some() {
    budget
      .effective_deadline_checked()
      .map_err(|err| Box::new(err.to_diag()))
  } else {
    Ok(None)
  }
}

/// Performs a single-key autocommit read at the latest visible snapshot.
async fn autocommit_get_one<B: KvStore + Clone + 'static>(
  backend: &B,
  key: &[u8],
  budget: TimeoutBudget,
) -> PgResult<Option<Vec<u8>>> {
  let deadline = budget_deadline(budget)?;
  backend
    .get(key, None, deadline)
    .await
    .map_err(|err| store_error_diag(err.into()))
}

/// Performs a multi-key autocommit batch read at the latest visible snapshot.
async fn autocommit_get_many<B: KvStore + Clone + 'static>(
  backend: &B,
  key_ref_li: &[&[u8]],
  budget: TimeoutBudget,
) -> PgResult<Vec<Option<Vec<u8>>>> {
  let deadline = budget_deadline(budget)?;
  backend
    .batch_get_unpinned_fast(key_ref_li, deadline)
    .await
    .map_err(|err| store_error_diag(err.into()))
}

struct AutocommitManyReq<'a, B: KvStore + Clone + 'static> {
  backend: &'a B,
  fast: &'a PointSelectFastPlan,
  plan: &'a Rc<PlanIr>,
  slot: &'a SlotValue,
  keyspace_id: KeyspaceId,
  stmt_now_micro: i64,
  effect: Option<&'a RefCell<EvalEffect>>,
  budget: TimeoutBudget,
  limit: Option<usize>,
  covered: bool,
  kind: PointKind,
}

impl<'a, B: KvStore + Clone + 'static> AutocommitManyReq<'a, B> {
  fn row_ctx(&self) -> OneRowCtx<'a> {
    OneRowCtx {
      keyspace_id: self.keyspace_id,
      slot: self.slot,
      now_micro: self.stmt_now_micro,
      effect: self.effect,
      covered: self.covered,
    }
  }
}

async fn execute_autocommit_many<B: KvStore + Clone + 'static>(
  req: AutocommitManyReq<'_, B>,
  keys: &PointKeySet,
  out: &mut FastFlatOut<'_>,
) -> PgResult<Option<usize>> {
  let mut key_ref_li: Vec<&[u8]> = Vec::with_capacity(keys.len());
  keys
    .collect_slices(&mut key_ref_li)
    .ok_or_else(|| internal("batch point probe key missing"))?;
  let kv_start = now_instant();
  let raw_li = autocommit_get_many(req.backend, &key_ref_li, req.budget).await?;
  let kv_end = now_instant();
  record_point_stage(
    req.kind,
    PointStage::KvRouteRpc,
    stage_micros(kv_start, kv_end),
  );
  let encode_start = kv_end;
  let max_rows = req.limit.map_or(raw_li.len(), |lim| lim.min(raw_li.len()));
  out
    .span_li
    .reserve(max_rows.saturating_mul(out.col_ty_li.len()));
  let plan_ref = PlanIr::as_ref(req.plan);
  let mut emitted = 0usize;
  for (key, raw) in key_ref_li.into_iter().zip(raw_li) {
    if req.limit.is_some_and(|lim| emitted >= lim) {
      break;
    }
    let Some(raw) = raw else { continue };
    emitted += emit_autocommit_row(req.fast, &plan_ref, key, &raw, req.row_ctx(), out)?;
  }
  record_point_stage(
    req.kind,
    PointStage::RowEncode,
    elapsed_micros(encode_start),
  );
  Ok(Some(emitted))
}

fn append_unique_handle_key(
  buf: &mut impl TupleBuf,
  prefix: &[u8],
  idx_val: &[u8],
  handle_kind: HandleKind,
) -> PgResult<()> {
  let handle =
    decode_unique_value(idx_val, handle_kind).map_err(|err| store_error_diag(err.into()))?;
  buf.extend_from_slice(prefix);
  match handle {
    Handle::Int(value) => buf.extend_from_slice(&encode_i64_arr(value)),
    Handle::Common(raw) => buf.extend_from_slice(&raw),
  }
  Ok(())
}

type UniqueManyRows = (Vec<u8>, Vec<(usize, usize)>, Vec<Option<Vec<u8>>>);

fn build_one_row_key(fast: &PointSelectFastPlan, idx_val: &[u8]) -> PgResult<ProbeKeyBuf> {
  let prefix = fast.store.row_prefix();
  let handle_kind = fast.store.handle_layout().handle_kind();
  let mut row_key = ProbeKeyBuf::new();
  append_unique_handle_key(&mut row_key, &prefix, idx_val, handle_kind)?;
  Ok(row_key)
}

fn build_unique_row_keys(
  fast: &PointSelectFastPlan,
  idx_val_li: Vec<Option<Vec<u8>>>,
) -> PgResult<(Vec<u8>, Vec<(usize, usize)>)> {
  let prefix = fast.store.row_prefix();
  let handle_kind = fast.store.handle_layout().handle_kind();
  let mut buf = Vec::with_capacity(idx_val_li.len().saturating_mul(16));
  let mut spans = Vec::with_capacity(idx_val_li.len());
  for idx_val in idx_val_li.into_iter().flatten() {
    let start = buf.len();
    append_unique_handle_key(&mut buf, &prefix, &idx_val, handle_kind)?;
    spans.push((start, buf.len() - start));
  }
  Ok((buf, spans))
}

fn collect_unique_row_refs<'a>(buf: &'a [u8], spans: &[(usize, usize)]) -> PgResult<Vec<&'a [u8]>> {
  spans
    .iter()
    .map(|&(s, len)| {
      buf
        .get(s..s.saturating_add(len))
        .ok_or_else(|| internal("unique row key span missing"))
    })
    .collect()
}

async fn unpinned_or_stale<B: KvStore>(
  backend: &B,
  keys: &[&[u8]],
  read_ts: HlcTs,
  dl: Option<DeadlineMs>,
) -> PgResult<Option<Vec<Option<Vec<u8>>>>> {
  match backend.batch_get_unpinned_at(keys, read_ts, dl).await {
    Ok(vals) => Ok(Some(vals)),
    Err(KvErr::SnapshotTooOld) => Ok(None),
    Err(err) => Err(kv_diag(err)),
  }
}

async fn unique_one_txn<B: KvStore + Clone + 'static>(
  req: &AutocommitManyReq<'_, B>,
  single: &[u8],
  dl: Option<DeadlineMs>,
) -> PgResult<Option<(ProbeKeyBuf, Vec<u8>)>> {
  let txn = req.backend.begin(dl).await.map_err(kv_diag)?;
  let read: PgResult<_> = async {
    let Some(idx_val) = txn.get(single, dl).await.map_err(kv_diag)? else {
      return Ok(None);
    };
    let row_key = build_one_row_key(req.fast, &idx_val)?;
    check_deadline(req.budget)?;
    let raw = txn.get(row_key.as_slice(), dl).await.map_err(kv_diag)?;
    Ok(raw.map(|raw| (row_key, raw)))
  }
  .await;
  let release = txn.rollback().await;
  let hit = read?;
  release.map_err(kv_diag)?;
  Ok(hit)
}

async fn unique_many_txn<B: KvStore + Clone + 'static>(
  req: &AutocommitManyReq<'_, B>,
  idx_ref_li: &[&[u8]],
  dl: Option<DeadlineMs>,
) -> PgResult<UniqueManyRows> {
  let txn = req.backend.begin(dl).await.map_err(kv_diag)?;
  let read: PgResult<_> = async {
    let idx_val_li = txn.batch_get(idx_ref_li, dl).await.map_err(kv_diag)?;
    let (buf, spans) = build_unique_row_keys(req.fast, idx_val_li)?;
    check_deadline(req.budget)?;
    let row_ref_li = collect_unique_row_refs(&buf, &spans)?;
    let raw_li = match row_ref_li.as_slice() {
      [] => Vec::new(),
      [single] => vec![txn.get(single, dl).await.map_err(kv_diag)?],
      _ => txn.batch_get(&row_ref_li, dl).await.map_err(kv_diag)?,
    };
    drop(row_ref_li);
    Ok((buf, spans, raw_li))
  }
  .await;
  let release = txn.rollback().await;
  let rows = read?;
  release.map_err(kv_diag)?;
  Ok(rows)
}

async fn execute_autocommit_unique_one<B: KvStore + Clone + 'static>(
  req: AutocommitManyReq<'_, B>,
  single: &[u8],
  out: &mut FastFlatOut<'_>,
) -> PgResult<Option<usize>> {
  let kv_start = now_instant();
  let dl = budget_deadline(req.budget)?;
  let mut hit_opt = None;
  if let Some(read_ts) = req.backend.snapshot_ts().map_err(kv_diag)?
    && let Some(idx_li) = unpinned_or_stale(req.backend, &[single], read_ts, dl).await?
  {
    if let Some(idx_val) = idx_li.into_iter().next().flatten() {
      let row_key = build_one_row_key(req.fast, &idx_val)?;
      check_deadline(req.budget)?;
      if let Some(raw_li) =
        unpinned_or_stale(req.backend, &[row_key.as_slice()], read_ts, dl).await?
      {
        hit_opt = Some(
          raw_li
            .into_iter()
            .next()
            .flatten()
            .map(|raw| (row_key, raw)),
        );
      }
    } else {
      hit_opt = Some(None);
    }
  }
  let hit = match hit_opt {
    Some(hit) => hit,
    None => {
      check_deadline(req.budget)?;
      unique_one_txn(&req, single, dl).await?
    }
  };
  let kv_end = now_instant();
  record_point_stage(
    req.kind,
    PointStage::KvRouteRpc,
    stage_micros(kv_start, kv_end),
  );
  let Some((row_key, raw)) = hit else {
    return Ok(Some(0));
  };
  let emitted = emit_autocommit_row(
    req.fast,
    &PlanIr::as_ref(req.plan),
    row_key.as_slice(),
    &raw,
    req.row_ctx(),
    out,
  )?;
  record_point_stage(req.kind, PointStage::RowEncode, elapsed_micros(kv_end));
  Ok(Some(emitted))
}

async fn execute_autocommit_unique<B: KvStore + Clone + 'static>(
  req: AutocommitManyReq<'_, B>,
  keys: &PointKeySet,
  out: &mut FastFlatOut<'_>,
) -> PgResult<Option<usize>> {
  if keys.is_empty() {
    return Ok(Some(0));
  }
  if keys.len() == 1 {
    let single = keys
      .get(0)
      .ok_or_else(|| internal("unique point probe key missing"))?;
    return execute_autocommit_unique_one(req, single, out).await;
  }
  let mut idx_ref_li = Vec::with_capacity(keys.len());
  keys
    .collect_slices(&mut idx_ref_li)
    .ok_or_else(|| internal("unique point probe key missing"))?;
  let kv_start = now_instant();
  let dl = budget_deadline(req.budget)?;
  let mut rows_opt = None;
  if let Some(read_ts) = req.backend.snapshot_ts().map_err(kv_diag)?
    && let Some(idx_val_li) = unpinned_or_stale(req.backend, &idx_ref_li, read_ts, dl).await?
  {
    let (buf, spans) = build_unique_row_keys(req.fast, idx_val_li)?;
    check_deadline(req.budget)?;
    if spans.is_empty() {
      rows_opt = Some((buf, spans, Vec::new()));
    } else {
      let row_ref_li = collect_unique_row_refs(&buf, &spans)?;
      let raw_opt = unpinned_or_stale(req.backend, &row_ref_li, read_ts, dl).await?;
      drop(row_ref_li);
      if let Some(raw_li) = raw_opt {
        rows_opt = Some((buf, spans, raw_li));
      }
    }
  }
  let (row_key_buf, row_key_span_li, raw_li) = match rows_opt {
    Some(rows) => rows,
    None => {
      check_deadline(req.budget)?;
      unique_many_txn(&req, &idx_ref_li, dl).await?
    }
  };
  let kv_end = now_instant();
  record_point_stage(
    req.kind,
    PointStage::KvRouteRpc,
    stage_micros(kv_start, kv_end),
  );
  let plan_ref = PlanIr::as_ref(req.plan);
  let mut emitted = 0usize;
  for ((start, len), raw) in row_key_span_li.into_iter().zip(raw_li) {
    if req.limit.is_some_and(|lim| emitted >= lim) {
      break;
    }
    let Some(raw) = raw else { continue };
    let key = row_key_buf
      .get(start..start.saturating_add(len))
      .ok_or_else(|| internal("unique row key span missing"))?;
    emitted += emit_autocommit_row(req.fast, &plan_ref, key, &raw, req.row_ctx(), out)?;
  }
  record_point_stage(req.kind, PointStage::RowEncode, elapsed_micros(kv_end));
  Ok(Some(emitted))
}

/// Encodes an unlocked point select directly into `out`. Only a unique-index
/// lookup needs a transaction to keep both reads on the same snapshot.
pub(crate) async fn execute_point_select_autocommit<
  B: KvStore + Clone + 'static,
  P: TenantPlaneSpi + 'static,
>(
  ctx: AutocommitSelectCtx<'_, B, P>,
  fast: &PointSelectFastPlan,
  plan: &Rc<PlanIr>,
  param_li: &mut Vec<OwnedDatum>,
  timing: (i64, TimeoutBudget),
  out: &mut FastFlatOut<'_>,
) -> PgResult<Option<usize>> {
  let (stmt_now_micro, budget) = timing;
  if fast.lock.is_some() {
    return Ok(None);
  }
  let probe_start = now_instant();
  let Some(resolved_limit) = resolve_fast_limit(fast, param_li) else {
    return Ok(None);
  };
  if resolved_limit == Some(0) {
    return Ok(Some(0));
  }
  let AutocommitSelectCtx {
    engine,
    time_zone,
    point_kind,
  } = ctx;
  let effect_cell = fast.needs_effect.then(|| {
    let mut effect = EvalEffect::default();
    effect.set_time_zone_name(time_zone);
    Rc::new(RefCell::new(effect))
  });
  let guard = ParamSlotGuard::new(param_li, fast.has_param, effect_cell.clone());
  let probe = resolve_point_probe(&PlanIr::as_ref(plan), fast, &guard.slot, stmt_now_micro);
  let Some(probe) = probe else {
    return Ok(None);
  };
  let kind = match &probe {
    PointProbe::Pk(keys) | PointProbe::UniqueIndex { keys, .. } => {
      if keys.len() > 1 {
        PointKind::In
      } else {
        PointKind::Eq
      }
    }
  };
  let stage_now = now_instant();
  record_point_stage(
    kind,
    PointStage::PlanProbe,
    stage_micros(probe_start, stage_now),
  );
  if let Some(cell) = point_kind {
    cell.set(Some(kind));
  }
  let backend = engine.kv_backend();
  let keyspace_id = engine.store.keyspace.id();
  let mk_req = |covered| AutocommitManyReq {
    backend: &backend,
    fast,
    plan,
    slot: &guard.slot,
    keyspace_id,
    stmt_now_micro,
    effect: effect_cell.as_deref(),
    budget,
    limit: resolved_limit,
    covered,
    kind,
  };
  let res = match probe {
    PointProbe::Pk(keys) => {
      if keys.is_empty() {
        Ok(Some(0))
      } else if keys.len() == 1 {
        let key = keys
          .get(0)
          .ok_or_else(|| internal("point probe key missing"))?;
        let kv_start = stage_now;
        let raw = autocommit_get_one(&backend, key, budget).await?;
        let kv_end = now_instant();
        record_point_stage(kind, PointStage::KvRouteRpc, stage_micros(kv_start, kv_end));
        if let Some(raw) = raw {
          let one = mk_req(fast.pred_covered_by_pk).row_ctx();
          let emitted = emit_autocommit_row(fast, &PlanIr::as_ref(plan), key, &raw, one, out)?;
          record_point_stage(kind, PointStage::RowEncode, elapsed_micros(kv_end));
          Ok(Some(emitted))
        } else {
          Ok(Some(0))
        }
      } else {
        execute_autocommit_many(mk_req(fast.pred_covered_by_pk), &keys, out).await
      }
    }
    PointProbe::UniqueIndex { keys, covered, .. } => {
      execute_autocommit_unique(mk_req(covered), &keys, out).await
    }
  };
  drop(guard);
  res
}
