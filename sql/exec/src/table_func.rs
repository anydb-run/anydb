//! Static set-returning table functions.
//!
//! Arguments are bound as [`ScalarExpr`] values and evaluated on every pull,
//! so one operator instance observes the current enclosing row of a `LATERAL`
//! join instead of being rebuilt per outer row.

use anydb_base::{OwnedDatum, SqlType};
use anydb_spi_kv::KvStore;
use anydb_plan::{PlanRef, TableFunc, TableFuncNode};
use anydb_sql_dialect::SqlDialect;

use crate::{
  checkpoint::checkpoint_tick,
  chunk::{DataChunk, DataRow, ensure_work_mem, row_work_mem_byte, take_row_slice},
  context::ExecContext,
  error::{Error, Result},
  eval::{SysViewHostSpi, eval_plugin_srf, eval_row_async},
  expr::ScalarExpr,
  operator::ExecutorMeta,
};

mod json;

pub use json::{
  json_each_col_li, json_each_col_li_tick, json_record_col_li, json_record_col_li_tick,
  jsonb_array_element_li, jsonb_array_element_li_tick, jsonb_each_col_li, jsonb_each_col_li_tick,
  jsonb_object_key_li, jsonb_object_key_li_tick,
};

/// Upper bound on rows produced by `generate_series`.
pub const SERIES_LIMIT: usize = 1_000_000;

/// Configuration of one [`TableFuncExec`].
pub struct TableFuncSpec {
  /// Table function family.
  pub func: TableFunc,
  /// Argument expressions, evaluated against the current enclosing row.
  pub arg_li: Vec<ScalarExpr>,
  /// Column definitions of a `json[b]_to_record[set]` call.
  pub col_def_li: Vec<(String, SqlType)>,
  /// Whether `WITH ORDINALITY` was present.
  pub ordinality: bool,
  /// Declared output width including the ordinality column.
  pub col_len: usize,
  /// Declared output types.
  pub out_ty: Vec<SqlType>,
  /// Registered extension SRF name when `func` is [`TableFunc::ExtSrf`].
  pub ext_name: Option<String>,
  /// Rows pre-evaluated by an asynchronous `LANGUAGE sql` SRF.
  pub sql_srf_row_li: Option<Vec<DataRow>>,
}

/// One static set-returning table function operator.
pub struct TableFuncExec {
  func: TableFunc,
  arg_li: Vec<ScalarExpr>,
  col_def_li: Vec<(String, SqlType)>,
  ordinality: bool,
  col_len: usize,
  out_ty: Vec<SqlType>,
  ext_name: Option<String>,
  sql_srf_row_li: Option<Vec<DataRow>>,
  /// Shaped rows waiting for a bounded pull.
  pending_row_li: Vec<DataRow>,
  /// Next row of the pending buffer.
  cursor: usize,
  emitted: bool,
}

impl TableFuncExec {
  /// Creates the operator.
  pub fn new(spec: TableFuncSpec) -> Self {
    Self {
      func: spec.func,
      arg_li: spec.arg_li,
      col_def_li: spec.col_def_li,
      ordinality: spec.ordinality,
      col_len: spec.col_len,
      out_ty: spec.out_ty,
      ext_name: spec.ext_name,
      sql_srf_row_li: spec.sql_srf_row_li,
      pending_row_li: Vec::new(),
      cursor: 0,
      emitted: false,
    }
  }

  /// Re-emits the function result on the next pull.
  pub fn reset(&mut self) {
    self.pending_row_li.clear();
    self.cursor = 0;
    self.emitted = false;
  }

  pub(crate) async fn next_chunk<D: SqlDialect, P: SysViewHostSpi, B: KvStore>(
    &mut self,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<Option<DataChunk>> {
    ctx.checkpoint().await?;
    loop {
      if let Some(row_li) = take_row_slice(&mut self.pending_row_li, &mut self.cursor) {
        return Ok(Some(DataChunk::from_row_iter(self.out_ty.clone(), row_li)?));
      }
      if self.emitted {
        return Ok(None);
      }
      self.emitted = true;
      let row_li = if self.func == TableFunc::ExtSrf {
        let raw_row_li = self.ext_srf_raw_li(ctx).await?;
        let base_col_li = self.col_len.max(1);
        let col_cnt = if self.ordinality {
          base_col_li.saturating_add(1)
        } else {
          base_col_li
        };
        shape_charged_srf_row_li(
          &mut self.out_ty,
          (base_col_li, col_cnt),
          self.ordinality,
          &raw_row_li,
          ctx.work_mem,
          ctx,
        )?
      } else {
        let mut eval_arg_li = Vec::with_capacity(self.arg_li.len());
        for expr in &self.arg_li {
          eval_arg_li.push(eval_row_async(ctx, |ctx| expr.eval_in(&[], ctx)).await?);
        }
        let src = builtin_row_src(self.func, &eval_arg_li, &self.col_def_li, ctx)?;
        let col_cnt = src
          .base_col_cnt()
          .saturating_add(usize::from(self.ordinality))
          .max(self.col_len);
        shape_charged_src_row_li(
          &mut self.out_ty,
          col_cnt,
          self.ordinality,
          src,
          ctx.work_mem,
          ctx,
        )?
      };
      // The result drains through bounded batches below; metering already
      // rejected it while it was being generated if it outgrew `work_mem`.
      self.pending_row_li = row_li;
    }
  }

  /// Resolves the raw result rows of one extension SRF call.
  ///
  /// A pre-evaluated `LANGUAGE sql` SRF replays its stored rows; a plugin SRF
  /// is invoked once and declares its output types on `out_ty`.
  async fn ext_srf_raw_li<D: SqlDialect, P: SysViewHostSpi, B: KvStore>(
    &mut self,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<Vec<DataRow>> {
    if let Some(row_li) = self.sql_srf_row_li.as_deref() {
      return Ok(row_li.to_vec());
    }
    let mut eval_arg_li = Vec::with_capacity(self.arg_li.len());
    for expr in &self.arg_li {
      eval_arg_li.push(eval_row_async(ctx, |ctx| expr.eval_in(&[], ctx)).await?);
    }
    let host = ctx.sys_host.as_deref().ok_or(Error::Invalid(
      "session context missing for extension set-returning function",
    ))?;
    let name = self.ext_name.as_deref().ok_or(Error::Invalid(
      "extension set-returning function has no name",
    ))?;
    let (func_def, raw_row_li) = eval_plugin_srf(host, name, &eval_arg_li)?;
    let out_col_ty_li: Vec<SqlType> = func_def
      .out_col_li
      .iter()
      .map(|col| SqlType::from_type_id(col.ty.type_id()).unwrap_or(SqlType::Unknown))
      .collect();
    let ret_ty = SqlType::from_type_id(func_def.ret_ty.type_id()).unwrap_or(SqlType::Unknown);
    self.out_ty = ext_srf_out_ty(
      self.col_len,
      self.ordinality,
      &out_col_ty_li,
      ret_ty,
    );
    Ok(raw_row_li)
  }
}

/// Incremental row source of one builtin table-function result.
///
/// The `Series` variants produce one value per pull, so metering rejects an
/// oversized series while it is still growing instead of after its whole lane
/// existed. The lane-based functions keep their materialized lanes, which the
/// argument datum bounds, and stream one row per pull out of them.
enum FuncRowSrc {
  /// Materialized lanes drained row by row.
  Lane {
    /// One value list per output column.
    col_li: Vec<Vec<OwnedDatum>>,
    /// Next row to read.
    row_idx: usize,
    /// Total row count, the longest lane length.
    row_cnt: usize,
  },
  /// Integer `generate_series` values produced on demand.
  SeriesInt {
    next: i64,
    stop: i64,
    step: i64,
    /// Values already produced.
    emitted: usize,
    /// Whether the integer arithmetic left the series domain.
    done: bool,
  },
  /// Float `generate_series` values produced on demand.
  SeriesFloat {
    next: f64,
    stop: f64,
    step: f64,
    emitted: usize,
    /// Whether the float arithmetic left the finite domain.
    done: bool,
  },
}

impl FuncRowSrc {
  /// Wraps materialized lanes, bounded by the longest lane.
  fn lane(col_li: Vec<Vec<OwnedDatum>>) -> Self {
    let row_cnt = col_li.iter().map(Vec::len).max().unwrap_or(0);
    Self::Lane {
      col_li,
      row_idx: 0,
      row_cnt,
    }
  }

  /// Produces the next base row, or `None` once the function is drained.
  fn next_row(&mut self) -> Option<Vec<OwnedDatum>> {
    match self {
      Self::Lane {
        col_li,
        row_idx,
        row_cnt,
      } => {
        if row_idx >= row_cnt {
          return None;
        }
        let row = col_li
          .iter()
          .map(|col| col.get(*row_idx).cloned().unwrap_or(OwnedDatum::Null))
          .collect();
        *row_idx = row_idx.saturating_add(1);
        Some(row)
      }
      Self::SeriesInt {
        next,
        stop,
        step,
        emitted,
        done,
      } => {
        if *done
          || *emitted >= SERIES_LIMIT
          || !((*step > 0 && *next <= *stop) || (*step < 0 && *next >= *stop))
        {
          return None;
        }
        let value = *next;
        *emitted = emitted.saturating_add(1);
        match value.checked_add(*step) {
          Some(value) => *next = value,
          None => *done = true,
        }
        Some(vec![OwnedDatum::Int8(value)])
      }
      Self::SeriesFloat {
        next,
        stop,
        step,
        emitted,
        done,
      } => {
        if *done
          || *emitted >= SERIES_LIMIT
          || !((*step > 0.0 && *next <= *stop) || (*step < 0.0 && *next >= *stop))
        {
          return None;
        }
        let value = *next;
        *emitted = emitted.saturating_add(1);
        let value_next = value + *step;
        if value_next.is_finite() {
          *next = value_next;
        } else {
          *done = true;
        }
        Some(vec![OwnedDatum::Float8(value)])
      }
    }
  }

  /// Column count of one base row before ordinality and padding.
  fn base_col_cnt(&self) -> usize {
    match self {
      Self::Lane { col_li, .. } => col_li.len(),
      Self::SeriesInt { .. } | Self::SeriesFloat { .. } => 1,
    }
  }
}

/// Builds the incremental row source of one builtin table function.
///
/// `generate_series` stays on demand; every other function materializes its
/// lanes, which the argument datum bounds, and the source streams rows out.
fn builtin_row_src<D: SqlDialect, P: SysViewHostSpi, B: KvStore>(
  func: TableFunc,
  arg_li: &[OwnedDatum],
  col_def_li: &[(String, SqlType)],
  ctx: &ExecContext<D, P, B>,
) -> Result<FuncRowSrc> {
  let col_li = match func {
    TableFunc::GenerateSeries => return series_row_src(arg_li),
    TableFunc::GenerateSubscripts => {
      vec![generate_subscripts_tick(arg_li, &mut |step| {
        ctx.tick(step)
      })?]
    }
    TableFunc::Unnest | TableFunc::RowsFrom => {
      let mut out = Vec::with_capacity(arg_li.len());
      for (arg_index, arg) in arg_li.iter().enumerate() {
        let mut tick = |step: usize| ctx.tick(arg_index.saturating_add(step));
        out.push(datum_element_li_tick(arg, &mut tick)?);
      }
      out
    }
    TableFunc::JsonbEach | TableFunc::JsonbEachText => {
      jsonb_each_col_li_tick(func, arg_li.first().cloned(), &mut |step| ctx.tick(step))?
    }
    TableFunc::JsonbArrayElements | TableFunc::JsonbArrayElementsText => {
      vec![jsonb_array_element_li_tick(
        func,
        arg_li.first().cloned(),
        &mut |step| ctx.tick(step),
      )?]
    }
    TableFunc::JsonbObjectKeys => vec![jsonb_object_key_li_tick(
      arg_li.first().cloned(),
      &mut |step| ctx.tick(step),
    )?],
    TableFunc::JsonEach => {
      json_each_col_li_tick(arg_li.first().cloned(), &mut |step| ctx.tick(step))?
    }
    TableFunc::JsonToRecord
    | TableFunc::JsonToRecordset
    | TableFunc::JsonbToRecord
    | TableFunc::JsonbToRecordset => {
      json_record_col_li_tick(func, arg_li.first().cloned(), col_def_li, &mut |step| {
        ctx.tick(step)
      })?
    }
    TableFunc::ExtSrf => {
      return Err(Error::Unsupported(
        "extension set-returning function reached the builtin table-function path",
      ));
    }
  };
  Ok(FuncRowSrc::lane(col_li))
}

/// Builds the on-demand `generate_series` source.
///
/// Any `NULL` argument yields an empty series, the series runs in the float
/// domain when any argument is a float or decimal, and a zero step is a query
/// error before the first value exists.
fn series_row_src(arg_li: &[OwnedDatum]) -> Result<FuncRowSrc> {
  if arg_li.is_empty() || arg_li.iter().any(OwnedDatum::is_null) {
    return Ok(FuncRowSrc::lane(Vec::new()));
  }
  if arg_li.iter().any(series_is_float) {
    let start = series_f64_bound(arg_li.first())?;
    let stop = series_f64_bound(arg_li.get(1))?;
    let step = arg_li
      .get(2)
      .map_or(Ok(1.0), |value| series_f64_bound(Some(value)))?;
    if step == 0.0 {
      return Err(Error::Invalid("step size cannot equal zero"));
    }
    return Ok(FuncRowSrc::SeriesFloat {
      next: start,
      stop,
      step,
      emitted: 0,
      done: false,
    });
  }
  let start = series_int_bound(arg_li.first())?;
  let stop = series_int_bound(arg_li.get(1))?;
  let step = arg_li
    .get(2)
    .map_or(Ok(1), |value| series_int_bound(Some(value)))?;
  if step == 0 {
    return Err(Error::Invalid("step size cannot equal zero"));
  }
  Ok(FuncRowSrc::SeriesInt {
    next: start,
    stop,
    step,
    emitted: 0,
    done: false,
  })
}

/// Folds one shaped row into the retained result, charging it against
/// `work_mem`.
///
/// Charging happens while the result is still being generated: once the
/// accumulated row weight exceeds the budget the call fails, so an oversized
/// function result never exists in full.
fn charge_shaped_row(
  row_li: &mut Vec<DataRow>,
  used_byte: &mut usize,
  limit_byte: usize,
  row: DataRow,
) -> Result<()> {
  *used_byte = used_byte.saturating_add(row_work_mem_byte(&row));
  ensure_work_mem(*used_byte, limit_byte)?;
  row_li.push(row);
  Ok(())
}

/// Shapes the whole builtin result row by row from its incremental source,
/// charging every retained row against `work_mem`.
fn shape_charged_src_row_li<D: SqlDialect, P: SysViewHostSpi, B: KvStore>(
  out_ty: &mut Vec<SqlType>,
  col_cnt: usize,
  ordinality: bool,
  mut src: FuncRowSrc,
  limit_byte: usize,
  ctx: &ExecContext<D, P, B>,
) -> Result<Vec<DataRow>> {
  ensure_out_len(out_ty, col_cnt);
  let mut row_li = Vec::new();
  let mut used_byte = 0usize;
  let mut row_idx = 0usize;
  while let Some(mut row) = src.next_row() {
    ctx.tick(row_idx)?;
    shape_src_row(out_ty, col_cnt, ordinality, row_idx, &mut row);
    charge_shaped_row(&mut row_li, &mut used_byte, limit_byte, row)?;
    row_idx = row_idx.saturating_add(1);
  }
  Ok(row_li)
}

/// Shapes one builtin source row: infers unknown column types from the first
/// typed value, appends ordinality and pads to the declared width.
fn shape_src_row(
  out_ty: &mut [SqlType],
  col_cnt: usize,
  ordinality: bool,
  row_idx: usize,
  row: &mut Vec<OwnedDatum>,
) {
  for (col_idx, value) in row.iter_mut().enumerate() {
    if let Some(ty) = out_ty.get_mut(col_idx)
      && *ty == SqlType::Unknown
      && let Some(found) = value.as_datum().sql_type()
    {
      *ty = found;
    }
  }
  if ordinality {
    if let Some(ty) = out_ty.get_mut(row.len()) {
      *ty = SqlType::Int8;
    }
    row.push(OwnedDatum::Int8(
      i64::try_from(row_idx + 1).unwrap_or(i64::MAX),
    ));
  }
  while row.len() < col_cnt {
    row.push(OwnedDatum::Null);
  }
}

/// Shapes the raw extension SRF rows to the declared width, charging every
/// retained row against `work_mem`.
fn shape_charged_srf_row_li<D: SqlDialect, P: SysViewHostSpi, B: KvStore>(
  out_ty: &mut Vec<SqlType>,
  col_span: (usize, usize),
  ordinality: bool,
  raw_row_li: &[DataRow],
  limit_byte: usize,
  ctx: &ExecContext<D, P, B>,
) -> Result<Vec<DataRow>> {
  let (base_col_li, col_cnt) = col_span;
  ensure_out_len(out_ty, col_cnt);
  let mut row_li = Vec::new();
  let mut used_byte = 0usize;
  for (row_idx, raw) in raw_row_li.iter().enumerate() {
    ctx.tick(row_idx)?;
    let mut row = Vec::with_capacity(col_cnt);
    for col_idx in 0..base_col_li {
      let val = raw.get(col_idx).cloned().unwrap_or(OwnedDatum::Null);
      if let Some(ty) = out_ty.get_mut(col_idx)
        && *ty == SqlType::Unknown
        && let Some(found) = val.as_datum().sql_type()
      {
        *ty = found;
      }
      row.push(val);
    }
    if ordinality {
      if let Some(ty) = out_ty.get_mut(base_col_li) {
        *ty = SqlType::Int8;
      }
      row.push(OwnedDatum::Int8(
        i64::try_from(row_idx + 1).unwrap_or(i64::MAX),
      ));
    }
    charge_shaped_row(&mut row_li, &mut used_byte, limit_byte, row)?;
  }
  Ok(row_li)
}

/// Grows the declared output types so every emitted column has an entry.
fn ensure_out_len(out_ty: &mut Vec<SqlType>, col_cnt: usize) {
  if out_ty.len() < col_cnt {
    out_ty.resize(col_cnt, SqlType::Unknown);
  }
}

impl ExecutorMeta for TableFuncExec {
  fn name(&self) -> &'static str {
    "TableFunc"
  }

  fn out_ty(&self) -> &[SqlType] {
    &self.out_ty
  }
}

/// Declared output types of one table function node.
pub fn table_func_out_ty(plan: &PlanRef<'_>, tf: &TableFuncNode) -> Vec<SqlType> {
  let arg_ty_li: Vec<SqlType> = plan
    .expr_ref_li
    .get(tf.arg_li.start as usize..tf.arg_li.end as usize)
    .map(|expr_li| {
      expr_li
        .iter()
        .map(|expr| plan.expr_ty(*expr).sql_type)
        .collect()
    })
    .unwrap_or_default();
  let mut out = match tf.func {
    // `generate_series` keeps the argument domain, defaulting to bigint.
    TableFunc::GenerateSeries => vec![match arg_ty_li.first().copied() {
      Some(SqlType::Timestamp) => SqlType::Timestamp,
      Some(SqlType::TimestampTz | SqlType::Date) => SqlType::TimestampTz,
      Some(SqlType::Numeric) => SqlType::Numeric,
      Some(SqlType::Float4) => SqlType::Float4,
      Some(SqlType::Float8) => SqlType::Float8,
      _ => SqlType::Int8,
    }],
    TableFunc::GenerateSubscripts => vec![SqlType::Int4],
    TableFunc::Unnest | TableFunc::RowsFrom => {
      let width = arg_ty_li.len().max(1);
      (0..width)
        .map(|index| {
          arg_ty_li
            .get(index)
            .and_then(|ty| ty.array_element())
            .unwrap_or(SqlType::Text)
        })
        .collect()
    }
    TableFunc::JsonbEach => vec![SqlType::Text, SqlType::Jsonb],
    TableFunc::JsonEach => vec![SqlType::Text, SqlType::Json],
    TableFunc::JsonbEachText => vec![SqlType::Text, SqlType::Text],
    TableFunc::JsonbArrayElements => vec![SqlType::Jsonb],
    TableFunc::JsonbArrayElementsText | TableFunc::JsonbObjectKeys => vec![SqlType::Text],
    TableFunc::JsonToRecord
    | TableFunc::JsonToRecordset
    | TableFunc::JsonbToRecord
    | TableFunc::JsonbToRecordset => tf
      .col_def_li
      .iter()
      .map(|(_, sql_type)| *sql_type)
      .collect(),
    // An extension SRF's column types live in the catalog, which the executor
    // compiler cannot read; the width is still known from the bound node.
    TableFunc::ExtSrf => vec![SqlType::Unknown; tf.col_len as usize],
  };
  if tf.ordinality {
    out.push(SqlType::Int8);
  }
  out
}

/// Declared output types of one pre-evaluated extension SRF.
pub fn ext_srf_out_ty(
  col_len: usize,
  ordinality: bool,
  out_col_ty_li: &[SqlType],
  ret_ty: SqlType,
) -> Vec<SqlType> {
  let base_col_li = col_len.max(1);
  let col_cnt = if ordinality {
    base_col_li.saturating_add(1)
  } else {
    base_col_li
  };
  let mut out_ty = vec![SqlType::Unknown; col_cnt];
  for (idx, ty) in out_ty.iter_mut().take(base_col_li).enumerate() {
    *ty = out_col_ty_li.get(idx).copied().unwrap_or(ret_ty);
  }
  if ordinality && let Some(last) = out_ty.last_mut() {
    *last = SqlType::Int8;
  }
  out_ty
}

/// Evaluates `generate_series(start, stop [, step])`.
///
/// Any `NULL` argument yields an empty series. The series runs in the float
/// domain when any argument is a float or decimal, and integer arithmetic
/// stops at the type boundary instead of saturating into repeated boundary
/// rows. The values come from the same on-demand `FuncRowSrc` the executor
/// drains, so this bulk form and the streamed form never diverge.
pub fn generate_series(arg_li: &[OwnedDatum]) -> Result<Vec<OwnedDatum>> {
  generate_series_tick(arg_li, &mut |step| checkpoint_tick(step))
}

/// Evaluates `generate_series` while polling `tick` on bounded steps.
pub fn generate_series_tick(
  arg_li: &[OwnedDatum],
  tick: &mut impl FnMut(usize) -> Result<()>,
) -> Result<Vec<OwnedDatum>> {
  let mut src = series_row_src(arg_li)?;
  let mut out = Vec::new();
  let mut row_idx = 0usize;
  while let Some(row) = src.next_row() {
    tick(row_idx)?;
    out.extend(row);
    row_idx = row_idx.saturating_add(1);
  }
  Ok(out)
}

/// Whether one datum routes the series into the float domain.
fn series_is_float(value: &OwnedDatum) -> bool {
  matches!(
    value,
    OwnedDatum::Float4(_) | OwnedDatum::Float8(_) | OwnedDatum::Numeric(_)
  )
}

/// Integer bound of one `generate_series` argument.
///
/// A missing trailing argument keeps its default, and a non-integer value is
/// a query error instead of a silent zero.
fn series_int_bound(arg: Option<&OwnedDatum>) -> Result<i64> {
  let Some(value) = arg else {
    return Ok(0);
  };
  series_int_of(value).ok_or_else(|| Error::Invalid("generate_series argument is not an integer"))
}

/// Exact integer of one integer datum, or `None` for every other shape.
///
/// An unsigned value beyond `i64::MAX` yields `None` instead of truncating.
fn series_int_of(value: &OwnedDatum) -> Option<i64> {
  match value {
    OwnedDatum::Int1(value) => Some(i64::from(*value)),
    OwnedDatum::Int2(value) => Some(i64::from(*value)),
    OwnedDatum::Int4(value) => Some(i64::from(*value)),
    OwnedDatum::Int8(value) => Some(*value),
    OwnedDatum::Uint1(value) => Some(i64::from(*value)),
    OwnedDatum::Uint2(value) => Some(i64::from(*value)),
    OwnedDatum::Uint4(value) => Some(i64::from(*value)),
    OwnedDatum::Uint8(value) => i64::try_from(*value).ok(),
    _ => None,
  }
}

/// Float bound of one series argument; integers widen into the float
/// series, and non-numbers are query errors.
fn series_f64_bound(arg: Option<&OwnedDatum>) -> Result<f64> {
  let Some(value) = arg else {
    return Ok(0.0);
  };
  if let Some(int_val) = series_int_of(value) {
    return Ok(int_val as f64);
  }
  match value {
    OwnedDatum::Float4(value) => Ok(f64::from(*value)),
    OwnedDatum::Float8(value) => Ok(*value),
    OwnedDatum::Numeric(decimal) => decimal
      .to_f64_lossy()
      .ok_or_else(|| Error::Invalid("generate_series numeric argument exceeds the float range")),
    _ => Err(Error::Invalid("generate_series argument is not numeric")),
  }
}

/// Evaluates `generate_subscripts(array, dimension)` over one array.
///
/// A `NULL` array or `NULL` dimension yields an empty set, and the dimension
/// stays an exact integer instead of folding `NULL` into a bound.
pub fn generate_subscripts(arg_li: &[OwnedDatum]) -> Result<Vec<OwnedDatum>> {
  generate_subscripts_tick(arg_li, &mut |step| checkpoint_tick(step))
}

/// Evaluates `generate_subscripts` while polling `tick` on bounded steps.
pub fn generate_subscripts_tick(
  arg_li: &[OwnedDatum],
  tick: &mut impl FnMut(usize) -> Result<()>,
) -> Result<Vec<OwnedDatum>> {
  let dimension = match arg_li.get(1) {
    None => 1,
    Some(OwnedDatum::Null) => return Ok(Vec::new()),
    // A non-integer or out-of-range dimension reads as zero, which the axis
    // check below rejects into an empty set.
    Some(value) => series_int_of(value).unwrap_or(0),
  };
  let Some(value) = arg_li.first() else {
    return Ok(Vec::new());
  };
  let (len, base) = match value {
    OwnedDatum::Null => return Ok(Vec::new()),
    OwnedDatum::Array(array) => {
      let view = array.as_ref();
      if dimension < 1 || dimension > view.ndim() as i64 {
        return Ok(Vec::new());
      }
      let axis = (dimension - 1) as usize;
      (
        view.dim_len(axis).unwrap_or(0) as usize,
        i64::from(view.lbound(axis).unwrap_or(1)),
      )
    }
    _ => {
      if dimension != 1 {
        return Ok(Vec::new());
      }
      (1, 1)
    }
  };
  let mut out = Vec::with_capacity(len);
  for offset in 0..len {
    tick(offset)?;
    let value = i64::try_from(offset)
      .ok()
      .and_then(|offset| base.checked_add(offset))
      .and_then(|index| i32::try_from(index).ok())
      .map(OwnedDatum::Int4)
      .ok_or(Error::Invalid("generate_subscripts result exceeds int4"))?;
    out.push(value);
  }
  Ok(out)
}

/// Reads one integer argument as `i64`.
pub fn datum_i64(value: &OwnedDatum) -> i64 {
  series_int_of(value).unwrap_or(0)
}

/// Expands one `unnest` argument into its elements.
///
/// The element list follows the argument's real shape: an array datum spreads
/// its elements, `NULL` spreads nothing, and every scalar spreads itself once.
/// A text value is a scalar even when it wears array braces, because the
/// function never guesses an array out of a non-array argument.
pub fn datum_element_li(value: &OwnedDatum) -> Result<Vec<OwnedDatum>> {
  datum_element_li_tick(value, &mut |step| checkpoint_tick(step))
}

/// Expands one `unnest` argument while polling `tick` on bounded steps.
pub fn datum_element_li_tick(
  value: &OwnedDatum,
  tick: &mut impl FnMut(usize) -> Result<()>,
) -> Result<Vec<OwnedDatum>> {
  if let OwnedDatum::Array(arr) = value {
    let aref = arr.as_ref();
    let mut out = Vec::with_capacity(aref.len());
    for idx in 0..aref.len() {
      tick(idx)?;
      out.push(aref.get_owned(idx).unwrap_or(OwnedDatum::Null));
    }
    return Ok(out);
  }
  if value.is_null() {
    Ok(Vec::new())
  } else {
    Ok(vec![value.clone()])
  }
}
