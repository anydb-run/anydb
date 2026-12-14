use anydb_expr::{row_cmp_equal, row_cmp_step};
use anydb_plan::ir::{RECORD_FIELD_FUNC, ROW_CONSTRUCTOR_FUNC};

fn eval_node_sys<'a, P: SysViewHostSpi>(
  plan: &'a PlanRef<'a>,
  expr: ExprId,
  col_li: &[Datum<'a>],
  lane: &[Datum<'_>],
  env: EvalEnv<'a, P>,
  sys_flag_li: Option<&[bool]>,
) -> Result<OwnedDatum> {
  let ir = plan.expr;
  let has_sys = sys_flag_li
    .and_then(|flag_li| flag_li.get(expr.index()).copied())
    .unwrap_or_else(|| subtree_has_sys(plan, expr));
  if !has_sys {
    let ctx = bind_effect(
      EvalCtx::new(col_li, lane)
        .with_now_opt(env.now_micro)
        .with_policy(env.policy),
      env.effect,
    );
    return eval_row(&ir, expr, &ctx)
      .map(OwnedDatum::from)
      .map_err(Error::from);
  }
  let node = ir
    .node(expr)
    .ok_or(Error::Invalid("expression node out of range"))?;
  match node {
    ExprNode::FuncCall { id, arg_li } if id.is_sys_func() => {
      let arg_id_li = ir
        .arg_slice(arg_li.clone())
        .ok_or(Error::Invalid("function argument range out of bounds"))?;
      let mut eval_arg_li = Vec::with_capacity(arg_id_li.len());
      for child in arg_id_li {
        eval_arg_li.push(eval_node_sys(plan, *child, col_li, lane, env, sys_flag_li)?);
      }
      let host = env.host.ok_or(Error::Invalid(
        "session context is missing for system function",
      ))?;
      let fname = plan.func_name(expr).unwrap_or("");
      // A lowered row constructor carries heterogeneous fields, so only the
      // dialect host knows the type OIDs of its wire payload.
      if fname == ROW_CONSTRUCTOR_FUNC {
        let mut field_li = Vec::with_capacity(arg_id_li.len());
        for (id, value) in arg_id_li.iter().zip(eval_arg_li) {
          field_li.push((plan.expr_ty(*id).sql_type, value));
        }
        return host.encode_record(&field_li);
      }
      // A field read carries an encoded record and its zero-based index; only
      // the dialect host knows the wire layout of the payload.
      if fname == RECORD_FIELD_FUNC {
        return eval_record_field(host, &eval_arg_li, plan.expr_ty(expr).sql_type);
      }
      // Type introspection is rendered by the dialect host: a bare `NULL`
      // carries no runtime type, so the declared argument type is passed as the
      // fallback instead of falling back to the untyped `unknown`.
      if P::is_typeof_fn(fname) {
        let value = eval_arg_li.first().cloned().unwrap_or(OwnedDatum::Null);
        let fallback_ty = arg_id_li
          .first()
          .map_or(SqlType::Unknown, |id| plan.expr_ty(*id).sql_type);
        return host.eval_typeof(&value, fallback_ty);
      }
      let func_def = host.plugin_reg.as_ref().and_then(|reg| {
        let reg = reg.borrow();
        PluginCatalogView::new(&reg)
          .resolve_func(fname, eval_arg_li.len())
          .cloned()
      });
      if let Some(func_def) = func_def {
        let mut call_ctx = ExecPluginCallCtx { host };
        return func_def
          .eval_scalar(&eval_arg_li, &mut call_ctx)
          .map_err(plugin_diag_to_exec_err);
      }
      eval_builtin(host, fname, &eval_arg_li)
    }
    ExprNode::Cast {
      arg,
      to: to @ (SqlType::Regclass
      | SqlType::Regnamespace
      | SqlType::Regtype
      | SqlType::Regproc
      | SqlType::Regrole),
      ..
    } => {
      let val = eval_node_sys(plan, *arg, col_li, lane, env, sys_flag_li)?;
      let host = env
        .host
        .ok_or(Error::Invalid("session context is missing for reg* cast"))?;
      eval_reg_oid_cast(val, *to, host)
    }
    ExprNode::Cast {
      arg,
      to: SqlType::Text | SqlType::Varchar | SqlType::Name,
      ..
    } if reg_scalar_source(plan.expr_ty(*arg).sql_type).is_some() => {
      let source = reg_scalar_source(plan.expr_ty(*arg).sql_type)
        .ok_or(Error::Invalid("missing reg* source type"))?;
      let val = eval_node_sys(plan, *arg, col_li, lane, env, sys_flag_li)?;
      let host = env
        .host
        .ok_or(Error::Invalid("session context is missing for reg* render"))?;
      render_reg_scalar(val, source, host)
    }
    ExprNode::Cast {
      arg,
      to: to @ (SqlType::RegclassArray
      | SqlType::RegnamespaceArray
      | SqlType::RegtypeArray
      | SqlType::RegprocArray
      | SqlType::RegroleArray),
      ..
    } => {
      let val = eval_node_sys(plan, *arg, col_li, lane, env, sys_flag_li)?;
      let host = env
        .host
        .ok_or(Error::Invalid("session context is missing for reg* cast"))?;
      eval_reg_array_cast(val, *to, host)
    }
    ExprNode::Cast {
      arg,
      to: to @ (SqlType::TextArray | SqlType::VarcharArray | SqlType::NameArray),
      ..
    } if reg_array_source(plan.expr_ty(*arg).sql_type).is_some() => {
      let source = reg_array_source(plan.expr_ty(*arg).sql_type)
        .ok_or(Error::Invalid("missing reg* source type"))?;
      let val = eval_node_sys(plan, *arg, col_li, lane, env, sys_flag_li)?;
      let host = env
        .host
        .ok_or(Error::Invalid("session context is missing for reg* render"))?;
      render_reg_array(val, source, *to, host)
    }
    ExprNode::Cast {
      arg,
      to: SqlType::Text | SqlType::Varchar | SqlType::Name,
      ..
    } if plan.expr_ty(*arg).sql_type == SqlType::Record => {
      let value = eval_node_sys(plan, *arg, col_li, lane, env, sys_flag_li)?;
      let host = env
        .host
        .ok_or(Error::Invalid("session context is missing for record render"))?;
      match value {
        OwnedDatum::Null => Ok(OwnedDatum::Null),
        OwnedDatum::Bytea(payload) => Ok(OwnedDatum::Text(
          host.render_record_text(payload.as_slice())?.into(),
        )),
        OwnedDatum::Text(text) => Ok(OwnedDatum::Text(text)),
        _ => Err(Error::Invalid("composite row is not a record payload")),
      }
    }
    ExprNode::And(left, right) => {
      let left_val = datum_bool_opt(&eval_node_sys(plan, *left, col_li, lane, env, sys_flag_li)?)?;
      if left_val == Some(false) {
        return Ok(OwnedDatum::Bool(false));
      }
      let right_val = datum_bool_opt(&eval_node_sys(
        plan,
        *right,
        col_li,
        lane,
        env,
        sys_flag_li,
      )?)?;
      match (left_val, right_val) {
        (_, Some(false)) => Ok(OwnedDatum::Bool(false)),
        (Some(true), Some(true)) => Ok(OwnedDatum::Bool(true)),
        _ => Ok(OwnedDatum::Null),
      }
    }
    ExprNode::Or(left, right) => {
      let left_val = datum_bool_opt(&eval_node_sys(plan, *left, col_li, lane, env, sys_flag_li)?)?;
      if left_val == Some(true) {
        return Ok(OwnedDatum::Bool(true));
      }
      let right_val = datum_bool_opt(&eval_node_sys(
        plan,
        *right,
        col_li,
        lane,
        env,
        sys_flag_li,
      )?)?;
      match (left_val, right_val) {
        (_, Some(true)) => Ok(OwnedDatum::Bool(true)),
        (Some(false), Some(false)) => Ok(OwnedDatum::Bool(false)),
        _ => Ok(OwnedDatum::Null),
      }
    }
    ExprNode::Coalesce(range) => {
      let arg_id_li = ir
        .arg_slice(range.clone())
        .ok_or(Error::Invalid("COALESCE range out of bounds"))?;
      for child in arg_id_li {
        let val = eval_node_sys(plan, *child, col_li, lane, env, sys_flag_li)?;
        if !val.is_null() {
          return Ok(val);
        }
      }
      Ok(OwnedDatum::Null)
    }
    ExprNode::Case { when_li, default } => {
      let pair_li = ir
        .arg_slice(when_li.clone())
        .ok_or(Error::Invalid("CASE range out of bounds"))?;
      for pair in pair_li.as_chunks::<2>().0 {
        let cond = datum_bool_opt(&eval_node_sys(
          plan,
          pair[0],
          col_li,
          lane,
          env,
          sys_flag_li,
        )?)?;
        if cond == Some(true) {
          return eval_node_sys(plan, pair[1], col_li, lane, env, sys_flag_li);
        }
      }
      eval_node_sys(plan, *default, col_li, lane, env, sys_flag_li)
    }
    ExprNode::Unary { arg, .. } | ExprNode::Cast { arg, .. } | ExprNode::Not(arg) => {
      let val = eval_node_sys(plan, *arg, col_li, lane, env, sys_flag_li)?;
      eval_synth_node(node.clone(), &[val], env)
    }
    ExprNode::Binary { left, right, .. }
    | ExprNode::IsDistinct { left, right, .. }
    | ExprNode::NullIf(left, right) => {
      let left_val = eval_node_sys(plan, *left, col_li, lane, env, sys_flag_li)?;
      let right_val = eval_node_sys(plan, *right, col_li, lane, env, sys_flag_li)?;
      eval_synth_node(node.clone(), &[left_val, right_val], env)
    }
    ExprNode::FuncCall { id, arg_li } => {
      if let Some(op) = id.row_cmp_op() {
        let pair_li = ir
          .arg_slice(arg_li.clone())
          .ok_or(Error::Invalid("row comparison range out of bounds"))?;
        if pair_li.is_empty() || !pair_li.len().is_multiple_of(2) {
          return Err(Error::Invalid("row comparison requires operand pairs"));
        }
        // Evaluate one column pair at a time so a volatile operand runs at most
        // once and an earlier difference skips the remaining columns.
        for pair in pair_li.as_chunks::<2>().0 {
          let left = eval_node_sys(plan, pair[0], col_li, lane, env, sys_flag_li)?;
          let right = eval_node_sys(plan, pair[1], col_li, lane, env, sys_flag_li)?;
          let left = row_cmp_operand(left.as_datum(), env.policy.empty_str_is_null);
          let right = row_cmp_operand(right.as_datum(), env.policy.empty_str_is_null);
          if let Some(value) = row_cmp_step(op, left, right).map_err(Error::from)? {
            return Ok(OwnedDatum::from(value));
          }
        }
        return Ok(OwnedDatum::Bool(row_cmp_equal(op)));
      }
      let arg_id_li = ir
        .arg_slice(arg_li.clone())
        .ok_or(Error::Invalid("function argument range out of bounds"))?;
      let mut eval_arg_li = Vec::with_capacity(arg_id_li.len());
      for child in arg_id_li {
        eval_arg_li.push(eval_node_sys(plan, *child, col_li, lane, env, sys_flag_li)?);
      }
      eval_synth_node(node.clone(), &eval_arg_li, env)
    }
    _ => {
      let ctx = bind_effect(
        EvalCtx::new(col_li, lane)
          .with_now_opt(env.now_micro)
          .with_policy(env.policy),
        env.effect,
      );
      eval_row(&ir, expr, &ctx)
        .map(OwnedDatum::from)
        .map_err(Error::from)
    }
  }
}

/// Folds an empty text operand into `NULL` when the dialect treats `''` as `NULL`.
fn row_cmp_operand<'a>(value: Datum<'a>, empty_str_is_null: bool) -> Datum<'a> {
  if empty_str_is_null && matches!(value, Datum::Text("")) {
    Datum::Null
  } else {
    value
  }
}

fn build_offset_col_li<'a>(
  row: &'a [OwnedDatum],
  col_offset: usize,
  max_col: Option<usize>,
) -> SmallVec<[Datum<'a>; LANE_INLINE_CNT]> {
  let Some(max) = max_col else {
    return SmallVec::new();
  };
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
    let col_li = build_offset_col_li(row, col_offset, max_col);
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
        message: format!("argument of WHERE must be type boolean, not type {ty}")
          .into_boxed_str(),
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

/// Runs one row-level evaluation closure inside an async operator,
/// cooperatively waiting whenever [`Error::AdvisoryLockWait`] is returned and
/// reserving a distributed sequence value whenever [`Error::SequenceRefill`]
/// is returned.
pub async fn eval_row_async<D: SqlDialect, P: SysViewHostSpi, B: KvClient, T>(
  ctx: &mut ExecContext<D, P, B>,
  mut eval_fn: impl FnMut(&ExecContext<D, P, B>) -> Result<T>,
) -> Result<T> {
  let _guard = EvalReplayGuard::new(ctx.sys_host.clone());
  loop {
    ctx.checkpoint().await?;
    match eval_fn(ctx) {
      Ok(value) => return Ok(value),
      Err(Error::AdvisoryLockWait) => {
        let Some(host) = ctx.sys_host.clone() else {
          return Err(Error::AdvisoryLockWait);
        };
        ctx.race(host.wait_advisory()).await??;
        // Re-evaluating the expression must replay the advisory replies already
        // granted during the failed attempt instead of requesting them again.
        host.reset_eval_cursor();
      }
      Err(Error::SequenceRefill) => {
        let Some(host) = ctx.sys_host.clone() else {
          return Err(Error::SequenceRefill);
        };
        ctx.race(host.refill_sequence()).await??;
        // Re-evaluating the expression must replay the values already handed
        // out during the failed attempt instead of consuming the new ones.
        host.reset_eval_cursor();
      }
      Err(err) => return Err(err),
    }
  }
}

/// Evaluates every row of a batch with one checkpoint at the batch boundary.
///
/// Unlike [`eval_row_async`], the enclosing operator pays the cooperative wait
/// once per batch instead of once per row. A row that needs an advisory lock or
/// a sequence refill is retried under its own replay guard, so the wait and
/// replay semantics of the single-row helper are preserved.
pub async fn eval_batch_async<D: SqlDialect, P: SysViewHostSpi, B: KvClient>(
  ctx: &mut ExecContext<D, P, B>,
  row_cnt: usize,
  mut eval_row: impl FnMut(&ExecContext<D, P, B>, usize) -> Result<()>,
) -> Result<()> {
  ctx.checkpoint().await?;
  for row in 0..row_cnt {
    let _guard = EvalReplayGuard::new(ctx.sys_host.clone());
    loop {
      match eval_row(ctx, row) {
        Ok(()) => break,
        Err(Error::AdvisoryLockWait) => {
          let Some(host) = ctx.sys_host.clone() else {
            return Err(Error::AdvisoryLockWait);
          };
          ctx.race(host.wait_advisory()).await??;
          host.reset_eval_cursor();
        }
        Err(Error::SequenceRefill) => {
          let Some(host) = ctx.sys_host.clone() else {
            return Err(Error::SequenceRefill);
          };
          ctx.race(host.refill_sequence()).await??;
          host.reset_eval_cursor();
        }
        Err(err) => return Err(err),
      }
    }
  }
  Ok(())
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
pub async fn eval_expr_async<D: SqlDialect, P: SysViewHostSpi, B: KvClient>(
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
        (view.dim_len(idx).unwrap_or(0), view.lbound(idx).unwrap_or(1))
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
        (view.dim_len(idx).unwrap_or(0), view.lbound(idx).unwrap_or(1))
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
          Some(name) => builder.push_datum(Datum::Oid(resolve_reg_text(
            elem_ty,
            name.as_str(),
            host,
          )?))?,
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
    SqlType::Regtype | SqlType::Regproc | SqlType::Regrole => host.resolve_reg_id(target, text),
    _ => Err(Error::Invalid("reg* array target type")),
  }
}

/// Converts one signed integer to an OID.
fn oid_of_i64(value: i64) -> Result<u32> {
  u32::try_from(value).map_err(|_| Error::SysView(Box::new(SysViewError {
    sqlstate: "22003",
    message: "OID value is out of range".into(),
  })))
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
