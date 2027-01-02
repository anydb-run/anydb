use core::ops::Range;

use anydb_expr::{BinaryOp, row_cmp_equal, row_cmp_step};
use anydb_plan::ir::{RECORD_FIELD_FUNC, ROW_CONSTRUCTOR_FUNC};

/// Pending step on the heap work stack for [`eval_node_sys`].
enum SysTask {
  Eval(ExprId),
  SysFunc {
    expr: ExprId,
    arg_li: Range<u32>,
  },
  RegOidCast {
    to: SqlType,
  },
  RenderRegScalar {
    source: SqlType,
  },
  RegArrayCast {
    to: SqlType,
  },
  RenderRegArray {
    source: SqlType,
    to: SqlType,
  },
  RenderRecord,
  AndStep {
    right: ExprId,
  },
  AndCombine {
    left_val: Option<bool>,
  },
  OrStep {
    right: ExprId,
  },
  OrCombine {
    left_val: Option<bool>,
  },
  CoalesceStep {
    arg_li: Range<u32>,
    pos: usize,
  },
  CaseCond {
    when_li: Range<u32>,
    default: ExprId,
    pair_idx: usize,
  },
  RowCmpStep(RowCmpTask),
  PlainFunc {
    expr: ExprId,
    func_id: FuncId,
    arg_len: usize,
  },
  Synth {
    expr: ExprId,
    arg_len: usize,
  },
}

struct RowCmpTask {
  op: BinaryOp,
  arg_li: Range<u32>,
  pair_idx: usize,
}

/// Evaluates an expression tree containing session-aware (`sys`) subtrees iteratively
/// on a heap work stack so deep ASTs cannot overflow small thread stacks.
fn eval_node_sys<'a, P: SysViewHostSpi>(
  plan: &'a PlanRef<'a>,
  expr: ExprId,
  col_li: &[Datum<'a>],
  lane: &[Datum<'_>],
  env: EvalEnv<'a, P>,
  sys_flag_li: Option<&[bool]>,
) -> Result<OwnedDatum> {
  let ir = plan.expr;
  let root_has_sys = sys_flag_li
    .and_then(|flag_li| flag_li.get(expr.index()).copied())
    .unwrap_or_else(|| subtree_has_sys(plan, expr));
  if !root_has_sys {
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

  let mut task_li: Vec<SysTask> = vec![SysTask::Eval(expr)];
  let mut val_li: Vec<OwnedDatum> = Vec::new();
  while let Some(task) = task_li.pop() {
    match task {
      SysTask::Eval(id) => {
        let has_sys = sys_flag_li
          .and_then(|flag_li| flag_li.get(id.index()).copied())
          .unwrap_or_else(|| subtree_has_sys(plan, id));
        if !has_sys || !push_sys_node(plan, id, &mut task_li, &mut val_li)? {
          let ctx = bind_effect(
            EvalCtx::new(col_li, lane)
              .with_now_opt(env.now_micro)
              .with_policy(env.policy),
            env.effect,
          );
          val_li.push(
            eval_row(&ir, id, &ctx)
              .map(OwnedDatum::from)
              .map_err(Error::from)?,
          );
        }
      }
      other => step_sys_task(plan, env, other, &mut task_li, &mut val_li)?,
    }
  }
  val_li
    .pop()
    .ok_or(Error::Invalid("missing expression evaluation result"))
}

fn push_sys_node(
  plan: &PlanRef<'_>,
  expr: ExprId,
  task_li: &mut Vec<SysTask>,
  val_li: &mut Vec<OwnedDatum>,
) -> Result<bool> {
  let ir = plan.expr;
  let node = ir
    .node(expr)
    .ok_or(Error::Invalid("expression node out of range"))?;
  match node {
    ExprNode::FuncCall { id, arg_li } if id.is_sys_func() => {
      let arg_id_li = ir
        .arg_slice(arg_li.clone())
        .ok_or(Error::Invalid("function argument range out of bounds"))?;
      task_li.push(SysTask::SysFunc {
        expr,
        arg_li: arg_li.clone(),
      });
      for &child in arg_id_li.iter().rev() {
        task_li.push(SysTask::Eval(child));
      }
    }
    ExprNode::Cast {
      arg,
      to:
        to @ (SqlType::Regclass
        | SqlType::Regnamespace
        | SqlType::Regtype
        | SqlType::Regproc
        | SqlType::Regprocedure
        | SqlType::Regrole),
      ..
    } => {
      task_li.push(SysTask::RegOidCast { to: *to });
      task_li.push(SysTask::Eval(*arg));
    }
    ExprNode::Cast {
      arg,
      to: SqlType::Text | SqlType::Varchar | SqlType::Name,
      ..
    } if reg_scalar_source(plan.expr_ty(*arg).sql_type).is_some() => {
      let source = reg_scalar_source(plan.expr_ty(*arg).sql_type)
        .ok_or(Error::Invalid("missing reg* source type"))?;
      task_li.push(SysTask::RenderRegScalar { source });
      task_li.push(SysTask::Eval(*arg));
    }
    ExprNode::Cast {
      arg,
      to:
        to @ (SqlType::RegclassArray
        | SqlType::RegnamespaceArray
        | SqlType::RegtypeArray
        | SqlType::RegprocArray
        | SqlType::RegroleArray),
      ..
    } => {
      task_li.push(SysTask::RegArrayCast { to: *to });
      task_li.push(SysTask::Eval(*arg));
    }
    ExprNode::Cast {
      arg,
      to: to @ (SqlType::TextArray | SqlType::VarcharArray | SqlType::NameArray),
      ..
    } if reg_array_source(plan.expr_ty(*arg).sql_type).is_some() => {
      let source = reg_array_source(plan.expr_ty(*arg).sql_type)
        .ok_or(Error::Invalid("missing reg* source type"))?;
      task_li.push(SysTask::RenderRegArray { source, to: *to });
      task_li.push(SysTask::Eval(*arg));
    }
    ExprNode::Cast {
      arg,
      to: SqlType::Text | SqlType::Varchar | SqlType::Name,
      ..
    } if plan.expr_ty(*arg).sql_type == SqlType::Record => {
      task_li.push(SysTask::RenderRecord);
      task_li.push(SysTask::Eval(*arg));
    }
    ExprNode::And(left, right) => {
      task_li.push(SysTask::AndStep { right: *right });
      task_li.push(SysTask::Eval(*left));
    }
    ExprNode::Or(left, right) => {
      task_li.push(SysTask::OrStep { right: *right });
      task_li.push(SysTask::Eval(*left));
    }
    ExprNode::Coalesce(range) => {
      let arg_id_li = ir
        .arg_slice(range.clone())
        .ok_or(Error::Invalid("COALESCE range out of bounds"))?;
      if let Some(&first) = arg_id_li.first() {
        task_li.push(SysTask::CoalesceStep {
          arg_li: range.clone(),
          pos: 0,
        });
        task_li.push(SysTask::Eval(first));
      } else {
        val_li.push(OwnedDatum::Null);
      }
    }
    ExprNode::Case { when_li, default } => {
      let pair_li = ir
        .arg_slice(when_li.clone())
        .ok_or(Error::Invalid("CASE range out of bounds"))?;
      if let Some(first_pair) = pair_li.as_chunks::<2>().0.first() {
        task_li.push(SysTask::CaseCond {
          when_li: when_li.clone(),
          default: *default,
          pair_idx: 0,
        });
        task_li.push(SysTask::Eval(first_pair[0]));
      } else {
        task_li.push(SysTask::Eval(*default));
      }
    }
    ExprNode::Unary { arg, .. } | ExprNode::Cast { arg, .. } | ExprNode::Not(arg) => {
      task_li.push(SysTask::Synth { expr, arg_len: 1 });
      task_li.push(SysTask::Eval(*arg));
    }
    ExprNode::Binary { left, right, .. }
    | ExprNode::IsDistinct { left, right, .. }
    | ExprNode::NullIf(left, right) => {
      task_li.push(SysTask::Synth { expr, arg_len: 2 });
      task_li.push(SysTask::Eval(*right));
      task_li.push(SysTask::Eval(*left));
    }
    ExprNode::FuncCall { id, arg_li } => {
      if let Some(op) = id.row_cmp_op() {
        let pair_li = ir
          .arg_slice(arg_li.clone())
          .ok_or(Error::Invalid("row comparison range out of bounds"))?;
        if pair_li.is_empty() || !pair_li.len().is_multiple_of(2) {
          return Err(Error::Invalid("row comparison requires operand pairs"));
        }
        task_li.push(SysTask::RowCmpStep(RowCmpTask {
          op,
          arg_li: arg_li.clone(),
          pair_idx: 0,
        }));
        task_li.push(SysTask::Eval(pair_li[1]));
        task_li.push(SysTask::Eval(pair_li[0]));
        return Ok(true);
      }
      let arg_id_li = ir
        .arg_slice(arg_li.clone())
        .ok_or(Error::Invalid("function argument range out of bounds"))?;
      task_li.push(SysTask::PlainFunc {
        expr,
        func_id: *id,
        arg_len: arg_id_li.len(),
      });
      for &child in arg_id_li.iter().rev() {
        task_li.push(SysTask::Eval(child));
      }
    }
    _ => return Ok(false),
  }
  Ok(true)
}

fn step_sys_task<P: SysViewHostSpi>(
  plan: &PlanRef<'_>,
  env: EvalEnv<'_, P>,
  task: SysTask,
  task_li: &mut Vec<SysTask>,
  val_li: &mut Vec<OwnedDatum>,
) -> Result<()> {
  match task {
    SysTask::Eval(_) => {}
    SysTask::SysFunc { expr, arg_li } => {
      eval_sys_func_call(plan, expr, arg_li, env, val_li)?;
    }
    SysTask::RegOidCast { to } => {
      let val = val_li.pop().ok_or(Error::Invalid("missing cast operand"))?;
      let host = env
        .host
        .ok_or(Error::Invalid("session context is missing for reg* cast"))?;
      val_li.push(eval_reg_oid_cast(val, to, host)?);
    }
    SysTask::RenderRegScalar { source } => {
      let val = val_li
        .pop()
        .ok_or(Error::Invalid("missing render operand"))?;
      let host = env
        .host
        .ok_or(Error::Invalid("session context is missing for reg* render"))?;
      val_li.push(render_reg_scalar(val, source, host)?);
    }
    SysTask::RegArrayCast { to } => {
      let val = val_li.pop().ok_or(Error::Invalid("missing cast operand"))?;
      let host = env
        .host
        .ok_or(Error::Invalid("session context is missing for reg* cast"))?;
      val_li.push(eval_reg_array_cast(val, to, host)?);
    }
    SysTask::RenderRegArray { source, to } => {
      let val = val_li
        .pop()
        .ok_or(Error::Invalid("missing render operand"))?;
      let host = env
        .host
        .ok_or(Error::Invalid("session context is missing for reg* render"))?;
      val_li.push(render_reg_array(val, source, to, host)?);
    }
    SysTask::RenderRecord => {
      let value = val_li
        .pop()
        .ok_or(Error::Invalid("missing record operand"))?;
      let host = env.host.ok_or(Error::Invalid(
        "session context is missing for record render",
      ))?;
      let rendered = match value {
        OwnedDatum::Null => OwnedDatum::Null,
        OwnedDatum::Bytea(payload) => {
          OwnedDatum::Text(host.render_record_text(payload.as_slice())?.into())
        }
        OwnedDatum::Text(text) => OwnedDatum::Text(text),
        _ => return Err(Error::Invalid("composite row is not a record payload")),
      };
      val_li.push(rendered);
    }
    SysTask::AndStep { right } => {
      let left = val_li
        .pop()
        .ok_or(Error::Invalid("missing AND left operand"))?;
      let left_val = datum_bool_opt(&left)?;
      if left_val == Some(false) {
        val_li.push(OwnedDatum::Bool(false));
      } else {
        task_li.push(SysTask::AndCombine { left_val });
        task_li.push(SysTask::Eval(right));
      }
    }
    SysTask::AndCombine { left_val } => {
      let right = val_li
        .pop()
        .ok_or(Error::Invalid("missing AND right operand"))?;
      let right_val = datum_bool_opt(&right)?;
      val_li.push(match (left_val, right_val) {
        (_, Some(false)) => OwnedDatum::Bool(false),
        (Some(true), Some(true)) => OwnedDatum::Bool(true),
        _ => OwnedDatum::Null,
      });
    }
    SysTask::OrStep { right } => {
      let left = val_li
        .pop()
        .ok_or(Error::Invalid("missing OR left operand"))?;
      let left_val = datum_bool_opt(&left)?;
      if left_val == Some(true) {
        val_li.push(OwnedDatum::Bool(true));
      } else {
        task_li.push(SysTask::OrCombine { left_val });
        task_li.push(SysTask::Eval(right));
      }
    }
    SysTask::OrCombine { left_val } => {
      let right = val_li
        .pop()
        .ok_or(Error::Invalid("missing OR right operand"))?;
      let right_val = datum_bool_opt(&right)?;
      val_li.push(match (left_val, right_val) {
        (_, Some(true)) => OwnedDatum::Bool(true),
        (Some(false), Some(false)) => OwnedDatum::Bool(false),
        _ => OwnedDatum::Null,
      });
    }
    SysTask::CoalesceStep { arg_li, pos } => {
      let val = val_li
        .pop()
        .ok_or(Error::Invalid("missing COALESCE argument"))?;
      if !val.is_null() {
        val_li.push(val);
      } else {
        let arg_id_li = plan
          .expr
          .arg_slice(arg_li.clone())
          .ok_or(Error::Invalid("COALESCE range out of bounds"))?;
        let next = pos + 1;
        if let Some(&child) = arg_id_li.get(next) {
          task_li.push(SysTask::CoalesceStep { arg_li, pos: next });
          task_li.push(SysTask::Eval(child));
        } else {
          val_li.push(OwnedDatum::Null);
        }
      }
    }
    SysTask::CaseCond {
      when_li,
      default,
      pair_idx,
    } => {
      let cond_val = val_li
        .pop()
        .ok_or(Error::Invalid("missing CASE condition"))?;
      let cond = datum_bool_opt(&cond_val)?;
      let pair_li = plan
        .expr
        .arg_slice(when_li.clone())
        .ok_or(Error::Invalid("CASE range out of bounds"))?;
      let chunk_li = pair_li.as_chunks::<2>().0;
      if cond == Some(true) {
        let pair = chunk_li
          .get(pair_idx)
          .ok_or(Error::Invalid("CASE range out of bounds"))?;
        task_li.push(SysTask::Eval(pair[1]));
      } else {
        let next = pair_idx + 1;
        if let Some(pair) = chunk_li.get(next) {
          task_li.push(SysTask::CaseCond {
            when_li,
            default,
            pair_idx: next,
          });
          task_li.push(SysTask::Eval(pair[0]));
        } else {
          task_li.push(SysTask::Eval(default));
        }
      }
    }
    SysTask::RowCmpStep(step) => {
      step_row_cmp(&plan.expr, env.policy, step, task_li, val_li)?;
    }
    SysTask::PlainFunc {
      expr,
      func_id,
      arg_len,
    } => {
      eval_plain_func(plan, expr, func_id, arg_len, env, val_li)?;
    }
    SysTask::Synth { expr, arg_len } => {
      let node = plan
        .expr
        .node(expr)
        .ok_or(Error::Invalid("expression node out of range"))?;
      let start = val_li
        .len()
        .checked_sub(arg_len)
        .ok_or(Error::Invalid("missing expression arguments"))?;
      let out = eval_synth_node(node.clone(), &val_li[start..], env)?;
      val_li.truncate(start);
      val_li.push(out);
    }
  }
  Ok(())
}

fn eval_sys_func_call<P: SysViewHostSpi>(
  plan: &PlanRef<'_>,
  expr: ExprId,
  arg_li: Range<u32>,
  env: EvalEnv<'_, P>,
  val_li: &mut Vec<OwnedDatum>,
) -> Result<()> {
  let arg_id_li = plan
    .expr
    .arg_slice(arg_li)
    .ok_or(Error::Invalid("function argument range out of bounds"))?;
  let start = val_li
    .len()
    .checked_sub(arg_id_li.len())
    .ok_or(Error::Invalid("missing system function arguments"))?;
  let host = env.host.ok_or(Error::Invalid(
    "session context is missing for system function",
  ))?;
  let fname = plan.func_name(expr).unwrap_or("");
  // A lowered row constructor carries heterogeneous fields, so only the
  // dialect host knows the type OIDs of its wire payload.
  if fname == ROW_CONSTRUCTOR_FUNC {
    let mut field_li: SmallVec<[(SqlType, OwnedDatum); 8]> =
      SmallVec::with_capacity(arg_id_li.len());
    for (id, value) in arg_id_li.iter().zip(val_li.drain(start..)) {
      field_li.push((plan.expr_ty(*id).sql_type, value));
    }
    val_li.push(host.encode_record(&field_li)?);
    return Ok(());
  }
  // A field read carries an encoded record and its zero-based index; only
  // the dialect host knows the wire layout of the payload.
  if fname == RECORD_FIELD_FUNC {
    let out = eval_record_field(host, &val_li[start..], plan.expr_ty(expr).sql_type)?;
    val_li.truncate(start);
    val_li.push(out);
    return Ok(());
  }
  // Type introspection is rendered by the dialect host: a bare `NULL`
  // carries no runtime type, so the declared argument type is passed as the
  // fallback instead of falling back to the untyped `unknown`.
  if P::is_typeof_fn(fname) {
    let value = val_li.get(start).cloned().unwrap_or(OwnedDatum::Null);
    let fallback_ty = arg_id_li
      .first()
      .map_or(SqlType::Unknown, |id| plan.expr_ty(*id).sql_type);
    let out = host.eval_typeof(&value, fallback_ty)?;
    val_li.truncate(start);
    val_li.push(out);
    return Ok(());
  }
  // The binder cast every argument to the chosen overload, so the planned
  // argument types identify it exactly.
  let sig: SmallVec<[SqlType; 8]> = arg_id_li
    .iter()
    .map(|id| plan.expr_ty(*id).sql_type)
    .collect();
  if let Some((func_def, scope)) = host.resolve_func_typed_cached(fname, &sig) {
    let arg_slice = &val_li[start..];
    func_def
      .check_arity(arg_slice.len())
      .map_err(plugin_diag_to_exec_err)?;
    if func_def.returns_set {
      return Err(Error::Diag(Box::new(SqlDiag::new(
        SQLSTATE_FEATURE_NOT_SUPPORTED,
        format!(
          "set-returning function \"{}\" cannot be evaluated in scalar context",
          func_def.name
        ),
      ))));
    }
    let out = if func_def.strict && arg_slice.iter().any(OwnedDatum::is_null) {
      OwnedDatum::Null
    } else {
      host
        .provider
        .eval_plugin_scalar(fname, arg_slice, &func_def, scope)?
    };
    val_li.truncate(start);
    val_li.push(out);
    return Ok(());
  }
  let out = eval_builtin(host, fname, &val_li[start..])?;
  val_li.truncate(start);
  val_li.push(out);
  Ok(())
}

fn eval_plain_func<P: SysViewHostSpi>(
  plan: &PlanRef<'_>,
  expr: ExprId,
  func_id: FuncId,
  arg_len: usize,
  env: EvalEnv<'_, P>,
  val_li: &mut Vec<OwnedDatum>,
) -> Result<()> {
  let node = plan
    .expr
    .node(expr)
    .ok_or(Error::Invalid("expression node out of range"))?;
  let start = val_li
    .len()
    .checked_sub(arg_len)
    .ok_or(Error::Invalid("missing function arguments"))?;
  let out = if func_id.is_volatile()
    && let Some(host) = env.host
  {
    if let Some(value) = host.replay_volatile_builtin(func_id)? {
      value
    } else {
      let value = eval_synth_node(node.clone(), &val_li[start..], env)?;
      host.record_volatile_builtin(func_id, value.clone());
      value
    }
  } else {
    eval_synth_node(node.clone(), &val_li[start..], env)?
  };
  val_li.truncate(start);
  val_li.push(out);
  Ok(())
}

fn step_row_cmp(
  ir: &ExprIr<'_>,
  policy: EvalPolicy,
  step: RowCmpTask,
  task_li: &mut Vec<SysTask>,
  val_li: &mut Vec<OwnedDatum>,
) -> Result<()> {
  let right = val_li.pop().ok_or(Error::Invalid("missing row operand"))?;
  let left = val_li.pop().ok_or(Error::Invalid("missing row operand"))?;
  let left_d = row_cmp_operand(left.as_datum(), policy.empty_str_is_null);
  let right_d = row_cmp_operand(right.as_datum(), policy.empty_str_is_null);
  if let Some(value) = row_cmp_step(step.op, left_d, right_d).map_err(Error::from)? {
    val_li.push(OwnedDatum::from(value));
    return Ok(());
  }
  let pair_li = ir
    .arg_slice(step.arg_li.clone())
    .ok_or(Error::Invalid("row comparison range out of bounds"))?;
  let next = step.pair_idx + 1;
  if let Some(pair) = pair_li.as_chunks::<2>().0.get(next) {
    task_li.push(SysTask::RowCmpStep(RowCmpTask {
      op: step.op,
      arg_li: step.arg_li,
      pair_idx: next,
    }));
    task_li.push(SysTask::Eval(pair[1]));
    task_li.push(SysTask::Eval(pair[0]));
  } else {
    val_li.push(OwnedDatum::Bool(row_cmp_equal(step.op)));
  }
  Ok(())
}

/// Folds an empty text operand into `NULL` when the dialect treats `''` as `NULL`.
fn row_cmp_operand<'a>(value: Datum<'a>, empty_str_is_null: bool) -> Datum<'a> {
  if empty_str_is_null && matches!(value, Datum::Text("")) {
    Datum::Null
  } else {
    value
  }
}

impl<P: SysViewHostSpi> SysEvalHost<P> {
  /// Replays one volatile builtin outcome recorded at the active cursor.
  fn replay_volatile_builtin(&self, id: FuncId) -> Result<Option<OwnedDatum>> {
    self.provider.replay_volatile_scalar(id)
  }

  /// Records one volatile builtin outcome for the active replay frame.
  fn record_volatile_builtin(&self, id: FuncId, value: OwnedDatum) {
    self.provider.record_volatile_scalar(id, value);
  }
}
