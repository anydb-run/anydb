//! Static set-returning table functions.
//!
//! Arguments are bound as [`ScalarExpr`] values and evaluated on every pull,
//! so one operator instance observes the current enclosing row of a `LATERAL`
//! join instead of being rebuilt per outer row.

use anydb_base::{OwnedDatum, SqlType};
use anydb_kv::KvClient;
use anydb_plan::{PlanRef, TableFunc, TableFuncNode};
use anydb_sql_dialect::SqlDialect;
use hipstr::LocalHipStr;

use crate::{
  chunk::{DataChunk, DataRow},
  context::ExecContext,
  error::{Error, Result},
  eval::{SysViewHostSpi, eval_plugin_srf, eval_row_async},
  expr::ScalarExpr,
  operator::ExecutorMeta,
};

mod json;

pub use json::{
  json_each_col_li, json_record_col_li, jsonb_array_element_li, jsonb_each_col_li,
  jsonb_object_key_li,
};
use json::{split_top_level, unquote};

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
      emitted: false,
    }
  }

  /// Re-emits the function result on the next pull.
  pub fn reset(&mut self) {
    self.emitted = false;
  }

  pub(crate) async fn next_chunk<D: SqlDialect, P: SysViewHostSpi, B: KvClient>(
    &mut self,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<Option<DataChunk>> {
    ctx.checkpoint().await?;
    if self.emitted {
      return Ok(None);
    }
    self.emitted = true;
    if self.func == TableFunc::ExtSrf {
      return self.next_ext_srf(ctx).await;
    }
    let mut eval_arg_li = Vec::with_capacity(self.arg_li.len());
    for expr in &self.arg_li {
      eval_arg_li.push(eval_row_async(ctx, |ctx| expr.eval_in(&[], ctx)).await?);
    }
    let col_li: Vec<Vec<OwnedDatum>> = match self.func {
      TableFunc::GenerateSeries => vec![generate_series(&eval_arg_li)?],
      TableFunc::GenerateSubscripts => vec![generate_subscripts(&eval_arg_li)?],
      TableFunc::Unnest | TableFunc::RowsFrom => eval_arg_li.iter().map(datum_element_li).collect(),
      TableFunc::JsonbEach | TableFunc::JsonbEachText => {
        jsonb_each_col_li(self.func, eval_arg_li.first().cloned())?
      }
      TableFunc::JsonbArrayElements | TableFunc::JsonbArrayElementsText => {
        vec![jsonb_array_element_li(
          self.func,
          eval_arg_li.first().cloned(),
        )?]
      }
      TableFunc::JsonbObjectKeys => {
        vec![jsonb_object_key_li(eval_arg_li.first().cloned())?]
      }
      TableFunc::JsonEach => json_each_col_li(eval_arg_li.first().cloned())?,
      TableFunc::JsonToRecord
      | TableFunc::JsonToRecordset
      | TableFunc::JsonbToRecord
      | TableFunc::JsonbToRecordset => {
        json_record_col_li(self.func, eval_arg_li.first().cloned(), &self.col_def_li)?
      }
      TableFunc::ExtSrf => {
        return Err(Error::Unsupported(
          "extension set-returning function reached the builtin table-function path",
        ));
      }
    };
    let row_li = shape_col_li(&mut self.out_ty, self.col_len, self.ordinality, col_li);
    if row_li.is_empty() {
      return Ok(None);
    }
    Ok(Some(DataChunk::from_row_iter(self.out_ty.clone(), row_li)?))
  }

  /// Emits either the pre-evaluated SQL SRF rows or one plugin SRF call.
  async fn next_ext_srf<D: SqlDialect, P: SysViewHostSpi, B: KvClient>(
    &mut self,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<Option<DataChunk>> {
    if let Some(row_li) = self.sql_srf_row_li.as_deref() {
      let shaped = shape_srf_row_li(&mut self.out_ty, self.col_len, self.ordinality, row_li);
      if shaped.is_empty() {
        return Ok(None);
      }
      return Ok(Some(DataChunk::from_row_iter(self.out_ty.clone(), shaped)?));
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
    let out_col_ty_li: Vec<SqlType> = func_def.out_col_li.iter().map(|(_, ty)| *ty).collect();
    self.out_ty = ext_srf_out_ty(
      self.col_len,
      self.ordinality,
      &out_col_ty_li,
      func_def.ret_ty,
    );
    let shaped = shape_srf_row_li(&mut self.out_ty, self.col_len, self.ordinality, &raw_row_li);
    if shaped.is_empty() {
      return Ok(None);
    }
    Ok(Some(DataChunk::from_row_iter(self.out_ty.clone(), shaped)?))
  }
}

/// Shapes builtin column lanes into rows, appending ordinality and padding.
fn shape_col_li(
  out_ty: &mut Vec<SqlType>,
  col_len: usize,
  ordinality: bool,
  col_li: Vec<Vec<OwnedDatum>>,
) -> Vec<DataRow> {
  let row_cnt = col_li.iter().map(Vec::len).max().unwrap_or(0);
  let col_cnt = (col_li.len() + usize::from(ordinality)).max(col_len);
  ensure_out_len(out_ty, col_cnt);
  let mut row_li = Vec::with_capacity(row_cnt);
  for row_idx in 0..row_cnt {
    let mut row = Vec::with_capacity(col_cnt);
    for (col_idx, col) in col_li.iter().enumerate() {
      let val = col.get(row_idx).cloned().unwrap_or(OwnedDatum::Null);
      if let Some(ty) = out_ty.get_mut(col_idx)
        && *ty == SqlType::Unknown
        && let Some(found) = val.as_datum().sql_type()
      {
        *ty = found;
      }
      row.push(val);
    }
    if ordinality {
      if let Some(ty) = out_ty.get_mut(col_li.len()) {
        *ty = SqlType::Int8;
      }
      row.push(OwnedDatum::Int8(
        i64::try_from(row_idx + 1).unwrap_or(i64::MAX),
      ));
    }
    while row.len() < col_cnt {
      row.push(OwnedDatum::Null);
    }
    row_li.push(row);
  }
  row_li
}

/// Shapes raw set-returning rows into the declared width.
fn shape_srf_row_li(
  out_ty: &mut Vec<SqlType>,
  col_len: usize,
  ordinality: bool,
  raw_row_li: &[DataRow],
) -> Vec<DataRow> {
  let base_col_li = col_len.max(1);
  let col_cnt = if ordinality {
    base_col_li.saturating_add(1)
  } else {
    base_col_li
  };
  ensure_out_len(out_ty, col_cnt);
  let mut row_li = Vec::with_capacity(raw_row_li.len());
  for (row_idx, raw) in raw_row_li.iter().enumerate() {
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
    row_li.push(row);
  }
  row_li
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
pub fn generate_series(arg_li: &[OwnedDatum]) -> Result<Vec<OwnedDatum>> {
  let start = arg_li.first().map_or(0, datum_i64);
  let stop = arg_li.get(1).map_or(0, datum_i64);
  let step = arg_li.get(2).map_or(1, datum_i64);
  if step == 0 {
    return Err(Error::Invalid("step size cannot equal zero"));
  }
  let mut out = Vec::new();
  let mut value = start;
  while ((step > 0 && value <= stop) || (step < 0 && value >= stop)) && out.len() < SERIES_LIMIT {
    out.push(OwnedDatum::Int8(value));
    value = value.saturating_add(step);
  }
  Ok(out)
}

/// Evaluates `generate_subscripts(array, dimension)` over one array.
pub fn generate_subscripts(arg_li: &[OwnedDatum]) -> Result<Vec<OwnedDatum>> {
  let dimension = arg_li.get(1).map_or(1, datum_i64);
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
    OwnedDatum::Text(_) => {
      if dimension != 1 {
        return Ok(Vec::new());
      }
      (datum_element_li(value).len(), 1)
    }
    _ => {
      if dimension != 1 {
        return Ok(Vec::new());
      }
      (1, 1)
    }
  };
  (0..len)
    .map(|offset| {
      i64::try_from(offset)
        .ok()
        .and_then(|offset| base.checked_add(offset))
        .and_then(|index| i32::try_from(index).ok())
        .map(OwnedDatum::Int4)
        .ok_or(Error::Invalid("generate_subscripts result exceeds int4"))
    })
    .collect()
}

/// Reads one integer argument as `i64`.
pub fn datum_i64(value: &OwnedDatum) -> i64 {
  match value {
    OwnedDatum::Int1(value) => i64::from(*value),
    OwnedDatum::Int2(value) => i64::from(*value),
    OwnedDatum::Int4(value) => i64::from(*value),
    OwnedDatum::Int8(value) => *value,
    OwnedDatum::Uint1(value) => i64::from(*value),
    OwnedDatum::Uint2(value) => i64::from(*value),
    OwnedDatum::Uint4(value) => i64::from(*value),
    OwnedDatum::Uint8(value) => i64::try_from(*value).unwrap_or(i64::MAX),
    _ => 0,
  }
}

/// Expands one `unnest` argument into its elements.
pub fn datum_element_li(value: &OwnedDatum) -> Vec<OwnedDatum> {
  if let OwnedDatum::Array(arr) = value {
    let aref = arr.as_ref();
    return (0..aref.len())
      .map(|idx| aref.get_owned(idx).unwrap_or(OwnedDatum::Null))
      .collect();
  }
  let OwnedDatum::Text(text) = value else {
    return if value.is_null() {
      Vec::new()
    } else {
      vec![value.clone()]
    };
  };
  let raw = text.as_str();
  let Some(inner) = raw
    .strip_prefix('{')
    .and_then(|tail| tail.strip_suffix('}'))
  else {
    return vec![value.clone()];
  };
  split_top_level(inner, ',')
    .into_iter()
    .map(|part| {
      let trimmed = part.trim();
      if trimmed.eq_ignore_ascii_case("null") {
        OwnedDatum::Null
      } else {
        OwnedDatum::Text(LocalHipStr::from(unquote(trimmed)))
      }
    })
    .collect()
}
