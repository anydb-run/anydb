//! Static set-returning table functions.
//!
//! Arguments are bound as [`ScalarExpr`] values and evaluated on every pull,
//! so one operator instance observes the current enclosing row of a `LATERAL`
//! join instead of being rebuilt per outer row.

use anydb_base::OwnedDatum;
use anydb_plan::{PlanRef, TableFunc, TableFuncNode};
use anydb_spi_kv::KvStore;
use anydb_spi_type::SqlType;
use anydb_sql_dialect::SqlDialect;

use crate::{
  chunk::{DataChunk, DataRow, ensure_work_mem, row_work_mem_byte, take_row_slice},
  context::ExecContext,
  error::{Error, Result},
  eval::{SysViewHostSpi, eval_plugin_srf, eval_row_async},
  expr::ScalarExpr,
  operator::ExecutorMeta,
};

mod builtin;
mod json;

use builtin::{FuncRowSrc, series_row_src};
pub use builtin::{
  datum_element_li, datum_element_li_tick, datum_i64, generate_series, generate_series_tick,
  generate_subscripts, generate_subscripts_tick,
};
pub use json::{
  json_each_col_li, json_each_col_li_tick, json_record_col_li, json_record_col_li_tick,
  jsonb_array_element_li, jsonb_array_element_li_tick, jsonb_each_col_li, jsonb_each_col_li_tick,
  jsonb_object_key_li, jsonb_object_key_li_tick,
};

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
    self.out_ty = ext_srf_out_ty(self.col_len, self.ordinality, &out_col_ty_li, ret_ty);
    Ok(raw_row_li)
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
    shape_src_row(out_ty, col_cnt, ordinality, row_idx, &mut row)?;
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
) -> Result<()> {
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
    let ordinal = row_idx
      .checked_add(1)
      .ok_or(Error::Invalid("ordinality exceeds bigint"))?;
    row.push(OwnedDatum::Int8(
      i64::try_from(ordinal).map_err(|_| Error::Invalid("ordinality exceeds bigint"))?,
    ));
  }
  while row.len() < col_cnt {
    row.push(OwnedDatum::Null);
  }
  Ok(())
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
      let ordinal = row_idx
        .checked_add(1)
        .ok_or(Error::Invalid("ordinality exceeds bigint"))?;
      row.push(OwnedDatum::Int8(
        i64::try_from(ordinal).map_err(|_| Error::Invalid("ordinality exceeds bigint"))?,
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
