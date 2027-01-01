fn build_offset_col_li<'a>(
  row: &'a [OwnedDatum],
  col_offset: usize,
  max_col: Option<usize>,
  col_map: Option<&[u32]>,
) -> SmallVec<[Datum<'a>; LANE_INLINE_CNT]> {
  let Some(max) = max_col else {
    return SmallVec::new();
  };
  if let Some(map) = col_map {
    let mut col_li = SmallVec::new();
    col_li.resize(max.saturating_add(1), Datum::Null);
    for (idx, source) in map.iter().enumerate().take(max.saturating_add(1)) {
      if let Some(value) = row.get(*source as usize) {
        col_li[idx] = value.as_datum();
      }
    }
    return col_li;
  }
  if col_offset == 0 {
    let need = max.saturating_add(1).min(row.len());
    return row[..need].iter().map(OwnedDatum::as_datum).collect();
  }
  if max < col_offset {
    return SmallVec::new();
  }
  let need = max
    .saturating_add(1)
    .saturating_sub(col_offset)
    .min(row.len());
  let mut col_li = SmallVec::with_capacity(col_offset + need);
  col_li.resize(col_offset, Datum::Null);
  col_li.extend(row[..need].iter().map(OwnedDatum::as_datum));
  col_li
}

/// Evaluates one plan expression against `row` and its runtime slot.
///
/// `plan.slot_li` is materialized into the scalar kernel's parameter lane in
/// slot order, which is exactly how [`ExprNode::Param`] addresses it.
pub fn eval_expr<'a>(
  plan: &'a PlanRef<'a>,
  expr: ExprId,
  row: &'a [OwnedDatum],
  slot: &'a SlotValue,
) -> Result<OwnedDatum> {
  eval_expr_offset(plan, expr, row, 0, slot)
}

/// Evaluates one plan expression under `env`.
pub fn eval_expr_env<'a, P: SysViewHostSpi>(
  plan: &'a PlanRef<'a>,
  expr: ExprId,
  row: &'a [OwnedDatum],
  slot: &'a SlotValue,
  env: EvalEnv<'a, P>,
) -> Result<OwnedDatum> {
  eval_expr_offset_env(plan, expr, row, 0, slot, env)
}

/// Evaluates one plan expression against a right-side `row` whose columns start at `col_offset`.
pub fn eval_expr_offset<'a>(
  plan: &'a PlanRef<'a>,
  expr: ExprId,
  row: &'a [OwnedDatum],
  col_offset: usize,
  slot: &'a SlotValue,
) -> Result<OwnedDatum> {
  eval_expr_offset_env(
    plan,
    expr,
    row,
    col_offset,
    slot,
    EvalEnv::<NoSysView>::pg(),
  )
}

/// Evaluates a right-side row under `env`.
pub fn eval_expr_offset_env<'a, P: SysViewHostSpi>(
  plan: &'a PlanRef<'a>,
  expr: ExprId,
  row: &'a [OwnedDatum],
  col_offset: usize,
  slot: &'a SlotValue,
  env: EvalEnv<'a, P>,
) -> Result<OwnedDatum> {
  if let Some(fast) = eval_leaf_fast(
    plan,
    expr,
    EvalRowInput {
      row,
      col_offset,
      col_li: None,
    },
    slot,
    LeafCfg {
      cached_lit: None,
      empty_str_is_null: env.policy.empty_str_is_null,
    },
  )? {
    return Ok(fast);
  }
  if let Some(ExprNode::Cast { arg, to, type_mod }) = plan.expr.node(expr)
    && !cast_requires_sys(plan, *arg, *to)
    && let Some(inner) = eval_leaf_fast(
      plan,
      *arg,
      EvalRowInput {
        row,
        col_offset,
        col_li: None,
      },
      slot,
      LeafCfg {
        cached_lit: None,
        empty_str_is_null: env.policy.empty_str_is_null,
      },
    )?
  {
    return eval_synth_node(
      ExprNode::Cast {
        arg: *arg,
        to: *to,
        type_mod: *type_mod,
      },
      &[inner],
      env,
    );
  }
  if expr_max_slot(&plan.expr, expr).is_none() {
    let max_col = expr_max_col(&plan.expr, expr);
    let col_li = build_offset_col_li(
      row,
      col_offset,
      max_col,
      slot.col_map.as_ref().map(|map| map.as_slice()),
    );
    return eval_subtree(plan, expr, &col_li, &[], EvalInput::new(slot, env));
  }
  let mut scratch = EvalScratch::new(plan);
  eval_expr_with_offset_env(
    plan,
    expr,
    row,
    col_offset,
    &mut scratch,
    EvalInput::new(slot, env),
  )
}

/// Evaluates one expression to a boolean under SQL three-valued logic.
pub fn eval_bool(
  plan: &PlanRef<'_>,
  expr: ExprId,
  row: &[OwnedDatum],
  slot: &SlotValue,
) -> Result<Option<bool>> {
  eval_bool_env(plan, expr, row, slot, EvalEnv::<NoSysView>::pg())
}

/// Evaluates one expression to a boolean under `env`.
pub fn eval_bool_env<'a, P: SysViewHostSpi>(
  plan: &'a PlanRef<'a>,
  expr: ExprId,
  row: &'a [OwnedDatum],
  slot: &'a SlotValue,
  env: EvalEnv<'a, P>,
) -> Result<Option<bool>> {
  match eval_expr_env(plan, expr, row, slot, env)? {
    OwnedDatum::Bool(value) => Ok(Some(value)),
    OwnedDatum::Null => Ok(None),
    // A predicate slot must hold a boolean; silently treating an integer as
    // truthy would accept plans the binder rejects.
    other => {
      let ty = other.sql_type().map_or("unknown", SqlType::name);
      Err(Error::SysView(Box::new(SysViewError {
        sqlstate: "42804",
        message: format!("argument of WHERE must be type boolean, not type {ty}").into_boxed_str(),
      })))
    }
  }
}

/// Whether a predicate passes: only `TRUE` selects a row.
pub fn predicate_holds(
  plan: &PlanRef<'_>,
  expr: ExprId,
  row: &[OwnedDatum],
  slot: &SlotValue,
) -> Result<bool> {
  Ok(eval_bool(plan, expr, row, slot)?.unwrap_or(false))
}

/// Whether a predicate passes under `env`: only `TRUE` selects a row.
pub fn predicate_holds_env<'a, P: SysViewHostSpi>(
  plan: &'a PlanRef<'a>,
  expr: ExprId,
  row: &'a [OwnedDatum],
  slot: &'a SlotValue,
  env: EvalEnv<'a, P>,
) -> Result<bool> {
  Ok(eval_bool_env(plan, expr, row, slot, env)?.unwrap_or(false))
}

/// Balances [`SysViewHostSpi::begin_eval`] with `finish_eval` on every exit.
///
/// Early returns from `?` would otherwise leave the replay buffers enabled and
/// let a later statement observe values consumed by an abandoned evaluation.
struct EvalReplayGuard<P: SysViewHostSpi> {
  host: Option<Rc<SysEvalHost<P>>>,
}

impl<P: SysViewHostSpi> EvalReplayGuard<P> {
  fn new(host: Option<Rc<SysEvalHost<P>>>) -> Self {
    if let Some(host) = host.as_ref() {
      host.begin_eval();
    }
    Self { host }
  }
}

impl<P: SysViewHostSpi> Drop for EvalReplayGuard<P> {
  fn drop(&mut self) {
    if let Some(host) = self.host.as_ref() {
      host.finish_eval();
    }
  }
}

/// Evaluates one plan expression inside an async operator, cooperatively
/// waiting whenever [`Error::AdvisoryLockWait`] is returned.
pub async fn eval_expr_async<D: SqlDialect, P: SysViewHostSpi, B: ExecBackend>(
  plan: &PlanIr,
  expr: ExprId,
  row: &[OwnedDatum],
  slot: &SlotValue,
  scratch: &mut EvalScratch,
  ctx: &mut ExecContext<D, P, B>,
) -> Result<OwnedDatum> {
  eval_row_async(ctx, |ctx| {
    let plan_ref = PlanIr::as_ref(plan);
    let env = EvalEnv {
      host: ctx.sys_host.as_deref(),
      policy: ctx.policy(),
      now_micro: Some(ctx.now_micro),
      effect: ctx
        .effect()
        .or_else(|| ctx.sys_host.as_ref().and_then(|host| host.effect())),
    };
    eval_expr_with_env(&plan_ref, expr, row, slot, scratch, env)
  })
  .await
}

/// Scalar `reg*` catalog type carried by a cast source, if any.
fn reg_scalar_source(sql_type: SqlType) -> Option<SqlType> {
  matches!(
    sql_type,
    SqlType::Regclass
      | SqlType::Regnamespace
      | SqlType::Regtype
      | SqlType::Regproc
      | SqlType::Regprocedure
      | SqlType::Regrole
  )
  .then_some(sql_type)
}

/// Array `reg*[]` catalog type carried by a cast source, if any.
fn reg_array_source(sql_type: SqlType) -> Option<SqlType> {
  matches!(
    sql_type,
    SqlType::RegclassArray
      | SqlType::RegnamespaceArray
      | SqlType::RegtypeArray
      | SqlType::RegprocArray
      | SqlType::RegroleArray
  )
  .then_some(sql_type)
}

/// Renders one scalar `reg*` OID as its catalog name.
fn render_reg_scalar<P: SysViewHostSpi>(
  val: OwnedDatum,
  source: SqlType,
  host: &SysEvalHost<P>,
) -> Result<OwnedDatum> {
  match val {
    OwnedDatum::Null => Ok(OwnedDatum::Null),
    OwnedDatum::Oid(oid) => host
      .render_reg_name(source, oid)
      .map(|name| OwnedDatum::Text(name.into())),
    _ => Err(Error::Invalid("reg* value is not an OID")),
  }
}

/// Renders every element of a `reg*[]` array as text.
fn render_reg_array<P: SysViewHostSpi>(
  val: OwnedDatum,
  source: SqlType,
  to: SqlType,
  host: &SysEvalHost<P>,
) -> Result<OwnedDatum> {
  let out_elem = to
    .array_element()
    .ok_or(Error::Invalid("reg* array target type"))?;
  let in_elem = source
    .array_element()
    .ok_or(Error::Invalid("reg* array source type"))?;
  match val {
    OwnedDatum::Null => Ok(OwnedDatum::Null),
    OwnedDatum::Array(arr) => {
      let view = arr.as_ref();
      let (dim_li, lbound_li) = array_shape(view.ndim(), |idx| {
        (
          view.dim_len(idx).unwrap_or(0),
          view.lbound(idx).unwrap_or(1),
        )
      });
      let mut builder =
        SqlArrayBuilder::with_dim_li(out_elem, &dim_li, &lbound_li, view.has_null(), 0)?;
      for idx in 0..view.len() {
        match view.get_owned(idx).unwrap_or(OwnedDatum::Null) {
          OwnedDatum::Null => builder.push_null()?,
          OwnedDatum::Oid(oid) => {
            let name = host.render_reg_name(in_elem, oid)?;
            builder.push_datum(Datum::Text(name.as_str()))?;
          }
          OwnedDatum::Text(name) => builder.push_datum(Datum::Text(name.as_str()))?,
          _ => return Err(Error::Invalid("reg* value is not an OID")),
        }
      }
      Ok(OwnedDatum::Array(builder.finish()?))
    }
    OwnedDatum::Text(text) => {
      let parsed = parse_array_text(text.as_str())?;
      let has_null = parsed.item_li.iter().any(Option::is_none);
      let mut builder =
        SqlArrayBuilder::with_dim_li(out_elem, &parsed.dim_li, &parsed.lbound_li, has_null, 0)?;
      for item in parsed.item_li {
        match item {
          None => builder.push_null()?,
          Some(name) => builder.push_datum(Datum::Text(name.as_str()))?,
        }
      }
      Ok(OwnedDatum::Array(builder.finish()?))
    }
    _ => Err(Error::Invalid("reg* value is not an array")),
  }
}

/// Resolves one `reg*[]` array from text names or integer OIDs.
fn eval_reg_array_cast<P: SysViewHostSpi>(
  val: OwnedDatum,
  target: SqlType,
  host: &SysEvalHost<P>,
) -> Result<OwnedDatum> {
  let elem_ty = target
    .array_element()
    .ok_or(Error::Invalid("reg* array target type"))?;
  match val {
    OwnedDatum::Null => Ok(OwnedDatum::Null),
    OwnedDatum::Array(arr) => {
      let view = arr.as_ref();
      let (dim_li, lbound_li) = array_shape(view.ndim(), |idx| {
        (
          view.dim_len(idx).unwrap_or(0),
          view.lbound(idx).unwrap_or(1),
        )
      });
      let mut builder =
        SqlArrayBuilder::with_dim_li(elem_ty, &dim_li, &lbound_li, view.has_null(), 0)?;
      for idx in 0..view.len() {
        push_reg_elem(&mut builder, view.get_owned(idx), elem_ty, host)?;
      }
      Ok(OwnedDatum::Array(builder.finish()?))
    }
    OwnedDatum::Text(text) => {
      let parsed = parse_array_text(text.as_str())?;
      let has_null = parsed.item_li.iter().any(Option::is_none);
      let mut builder =
        SqlArrayBuilder::with_dim_li(elem_ty, &parsed.dim_li, &parsed.lbound_li, has_null, 0)?;
      for item in parsed.item_li {
        match item {
          None => builder.push_null()?,
          Some(name) => {
            builder.push_datum(Datum::Oid(resolve_reg_text(elem_ty, name.as_str(), host)?))?
          }
        }
      }
      Ok(OwnedDatum::Array(builder.finish()?))
    }
    _ => Err(Error::Invalid("cannot cast operand to reg* array")),
  }
}

/// Appends one resolved element to a `reg*[]` builder.
fn push_reg_elem<P: SysViewHostSpi>(
  builder: &mut SqlArrayBuilder,
  value: Option<OwnedDatum>,
  elem_ty: SqlType,
  host: &SysEvalHost<P>,
) -> Result<()> {
  match value.unwrap_or(OwnedDatum::Null) {
    OwnedDatum::Null => builder.push_null()?,
    OwnedDatum::Oid(oid) => builder.push_datum(Datum::Oid(oid))?,
    OwnedDatum::Uint1(value) => builder.push_datum(Datum::Oid(u32::from(value)))?,
    OwnedDatum::Uint2(value) => builder.push_datum(Datum::Oid(u32::from(value)))?,
    OwnedDatum::Uint4(value) => builder.push_datum(Datum::Oid(value))?,
    OwnedDatum::Int1(value) => builder.push_datum(Datum::Oid(oid_of_i64(i64::from(value))?))?,
    OwnedDatum::Int2(value) => builder.push_datum(Datum::Oid(oid_of_i64(i64::from(value))?))?,
    OwnedDatum::Int4(value) => builder.push_datum(Datum::Oid(oid_of_i64(i64::from(value))?))?,
    OwnedDatum::Int8(value) => builder.push_datum(Datum::Oid(oid_of_i64(value)?))?,
    OwnedDatum::Text(name) => {
      builder.push_datum(Datum::Oid(resolve_reg_text(elem_ty, name.as_str(), host)?))?
    }
    _ => return Err(Error::Invalid("reg* array element is not an OID")),
  }
  Ok(())
}

/// Resolves one catalog name to an OID for the `reg*[]` element type.
fn resolve_reg_text<P: SysViewHostSpi>(
  target: SqlType,
  text: &str,
  host: &SysEvalHost<P>,
) -> Result<u32> {
  match target {
    SqlType::Regnamespace => host.resolve_namespace_id(text),
    SqlType::Regclass => host.resolve_relation_id(text),
    SqlType::Regtype | SqlType::Regproc | SqlType::Regprocedure | SqlType::Regrole => {
      host.resolve_reg_id(target, text)
    }
    _ => Err(Error::Invalid("reg* array target type")),
  }
}

/// Converts one signed integer to an OID.
fn oid_of_i64(value: i64) -> Result<u32> {
  u32::try_from(value).map_err(|_| {
    Error::SysView(Box::new(SysViewError {
      sqlstate: "22003",
      message: "OID value is out of range".into(),
    }))
  })
}

/// Builds parallel dimension and lower-bound vectors.
fn array_shape(ndim: usize, mut dim_of: impl FnMut(usize) -> (i32, i32)) -> (Vec<i32>, Vec<i32>) {
  let mut dim_li = Vec::with_capacity(ndim);
  let mut lbound_li = Vec::with_capacity(ndim);
  for idx in 0..ndim {
    let (dim, lbound) = dim_of(idx);
    dim_li.push(dim);
    lbound_li.push(lbound);
  }
  (dim_li, lbound_li)
}
