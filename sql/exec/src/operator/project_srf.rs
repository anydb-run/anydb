use anydb_spi_plugin::{PluginFuncDef, PluginScope};

use crate::eval::{
  EvalEnv, EvalInput, SysEvalHost, eval_expr_offset_env, eval_expr_with_col_li_env,
  eval_expr_with_offset_env, eval_resolved_plugin_srf,
};

/// Pre-resolved extension set-returning function metadata cached across batches.
struct CachedUnnestSrf {
  fname: String,
  arg_li: Vec<ExprId>,
  func_def: Rc<PluginFuncDef>,
  scope: PluginScope,
}

fn resolve_unnest_srf_li<P: SysViewHostSpi>(
  item_li: &[ScalarExpr],
  host: Option<&SysEvalHost<P>>,
) -> Result<Vec<Option<CachedUnnestSrf>>> {
  let mut out = Vec::with_capacity(item_li.len());
  for item in item_li {
    let cached = (|| -> Result<Option<CachedUnnestSrf>> {
      let Some(ScalarExpr::Bound(bound)) = item.unnest_arg() else {
        return Ok(None);
      };
      let plan_ref = PlanIr::as_ref(&bound.plan);
      let Some(ExprNode::FuncCall { id, arg_li }) = plan_ref.expr.node(bound.expr) else {
        return Ok(None);
      };
      if !id.is_sys_func() {
        return Ok(None);
      }
      let Some(host) = host else {
        return Ok(None);
      };
      let fname = plan_ref.func_name(bound.expr).unwrap_or("");
      let arg_id_li = plan_ref
        .expr
        .arg_slice(arg_li.clone())
        .ok_or(Error::Invalid("function argument range out of bounds"))?;
      let is_plugin_srf = host
        .plugin_reg
        .as_ref()
        .is_some_and(|reg| reg.borrow().func_returns_set(fname, arg_id_li.len()));
      if !is_plugin_srf {
        return Ok(None);
      }
      let Some((func_def, scope)) = host.resolve_srf_cached(fname, arg_id_li.len()) else {
        return Ok(None);
      };
      Ok(Some(CachedUnnestSrf {
        fname: fname.to_owned(),
        arg_li: arg_id_li.to_vec(),
        func_def,
        scope,
      }))
    })()?;
    out.push(cached);
  }
  Ok(out)
}

/// Evaluates one cached extension SRF target using a caller-owned argument scratch buffer.
fn eval_cached_plugin_srf<'a, D: SqlDialect, P: SysViewHostSpi, B: KvStore>(
  cached: &CachedUnnestSrf,
  bound: &'a BoundScalar,
  row_input: (&'a [OwnedDatum], &'a [Datum<'a>], bool),
  eval_arg_li: &mut Vec<OwnedDatum>,
  ctx: &'a ExecContext<D, P, B>,
) -> Result<OwnedDatum> {
  let Some(host) = ctx.sys_host.as_deref() else {
    return Err(Error::Invalid(
      "extension set-returning function host is unavailable",
    ));
  };
  let plan_ref = PlanIr::as_ref(&bound.plan);
  let env = EvalEnv {
    host: Some(host),
    policy: ctx.policy(),
    now_micro: Some(ctx.now_micro),
    effect: ctx.effect().or_else(|| host.effect()),
  };
  eval_arg_li.clear();
  for &child in &cached.arg_li {
    eval_arg_li.push(eval_bound_srf_arg(
      &plan_ref,
      child,
      row_input,
      &bound.slot,
      env,
    )?);
  }
  let row_li = eval_resolved_plugin_srf(
    host,
    &cached.fname,
    &cached.func_def,
    cached.scope,
    eval_arg_li,
  )?;
  encode_plugin_srf_array(host, &cached.func_def, row_li)
}

/// Evaluates one child argument of a projection plugin SRF in scalar context.
fn eval_bound_srf_arg<'a, P: SysViewHostSpi>(
  plan: &'a PlanRef<'a>,
  expr: ExprId,
  row_input: (&'a [OwnedDatum], &'a [Datum<'a>], bool),
  slot: &'a SlotValue,
  env: EvalEnv<'a, P>,
) -> Result<OwnedDatum> {
  let (row, col_li, needs_row) = row_input;
  if !needs_row && let Some(scratch) = &slot.scratch {
    let mut scratch = scratch.borrow_mut();
    return eval_expr_with_col_li_env(
      plan,
      expr,
      row,
      col_li,
      &mut scratch,
      EvalInput::new(slot, env),
    );
  }
  match &slot.scratch {
    Some(scratch) => {
      let mut scratch = scratch.borrow_mut();
      eval_expr_with_offset_env(plan, expr, row, 0, &mut scratch, EvalInput::new(slot, env))
    }
    None => eval_expr_offset_env(plan, expr, row, 0, slot, env),
  }
}

/// Packs raw extension set-returning rows into a scalar or `record` array.
fn encode_plugin_srf_array<P: SysViewHostSpi>(
  host: &SysEvalHost<P>,
  func_def: &PluginFuncDef,
  row_li: Vec<Vec<OwnedDatum>>,
) -> Result<OwnedDatum> {
  let ret_ty = SqlType::from_type_id(func_def.ret_ty.type_id()).unwrap_or(SqlType::Unknown);
  let is_record = func_def.out_col_li.len() > 1
    || ret_ty == SqlType::Record
    || row_li.iter().any(|row| row.len() > 1);
  if is_record {
    let mut record_li = Vec::with_capacity(row_li.len());
    for row in row_li {
      record_li.push(encode_srf_record_row(host, func_def, row)?);
    }
    return Ok(OwnedDatum::Array(SqlArray::from_owned_slice(
      SqlType::Bytea,
      &record_li,
    )?));
  }
  let declared_ty = func_def.out_col_li.first().map_or(ret_ty, |col| {
    SqlType::from_type_id(col.ty.type_id()).unwrap_or(SqlType::Unknown)
  });
  let elem_li: Vec<OwnedDatum> = row_li
    .into_iter()
    .map(|mut row| {
      if row.is_empty() {
        OwnedDatum::Null
      } else {
        row.swap_remove(0)
      }
    })
    .collect();
  let elem_ty = srf_scalar_array_elem_ty(declared_ty, &elem_li);
  Ok(OwnedDatum::Array(SqlArray::from_owned_slice(
    elem_ty, &elem_li,
  )?))
}

/// Encodes one multi-column or `record` SRF row using `host.encode_record`.
fn encode_srf_record_row<P: SysViewHostSpi>(
  host: &SysEvalHost<P>,
  func_def: &PluginFuncDef,
  row: Vec<OwnedDatum>,
) -> Result<OwnedDatum> {
  if !func_def.out_col_li.is_empty() {
    let field_li: Vec<(SqlType, OwnedDatum)> = func_def
      .out_col_li
      .iter()
      .enumerate()
      .map(|(idx, col)| {
        let ty = SqlType::from_type_id(col.ty.type_id()).unwrap_or(SqlType::Unknown);
        (ty, row.get(idx).cloned().unwrap_or(OwnedDatum::Null))
      })
      .collect();
    return host.encode_record(&field_li);
  }
  if row.len() == 1 && matches!(row.first(), Some(OwnedDatum::Bytea(_) | OwnedDatum::Null)) {
    return Ok(row.into_iter().next().unwrap_or(OwnedDatum::Null));
  }
  let field_li: Vec<(SqlType, OwnedDatum)> = row
    .into_iter()
    .map(|val| (val.sql_type().unwrap_or(SqlType::Text), val))
    .collect();
  host.encode_record(&field_li)
}

/// Chooses the packed `SqlArray` element type for a single-column plugin SRF.
fn srf_scalar_array_elem_ty(declared: SqlType, item_li: &[OwnedDatum]) -> SqlType {
  if !matches!(
    declared,
    SqlType::Any
      | SqlType::AnyArray
      | SqlType::AnyElement
      | SqlType::AnyNonArray
      | SqlType::Unknown
      | SqlType::Void
      | SqlType::Trigger
  ) && !declared.is_array()
  {
    return declared;
  }
  item_li
    .iter()
    .find_map(OwnedDatum::sql_type)
    .filter(|ty| !ty.is_array() && *ty != SqlType::Record)
    .unwrap_or(SqlType::Text)
}

/// Decomposes one unnested array datum into its elements.
///
/// SQL `NULL` and non-array values produce no rows, matching PostgreSQL's
/// `unnest` on a null array.
pub fn unnest_item_li(value: OwnedDatum) -> Vec<OwnedDatum> {
  match value {
    OwnedDatum::Array(arr) => {
      let view = arr.as_ref();
      (0..view.len())
        .map(|idx| view.get_owned(idx).unwrap_or(OwnedDatum::Null))
        .collect()
    }
    _ => Vec::new(),
  }
}
