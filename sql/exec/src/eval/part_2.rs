fn eval_leaf_fast(
  plan: &PlanRef<'_>,
  expr: ExprId,
  row: &[OwnedDatum],
  col_offset: usize,
  slot: &SlotValue,
  cached_lit: Option<&[Option<OwnedDatum>]>,
) -> Result<Option<OwnedDatum>> {
  let Some(node) = plan.expr.node(expr) else {
    return Ok(None);
  };
  let out = match node {
    ExprNode::Null => OwnedDatum::Null,
    ExprNode::Bool(v) => OwnedDatum::Bool(*v),
    ExprNode::Int1(v) => OwnedDatum::Int1(*v),
    ExprNode::Int2(v) => OwnedDatum::Int2(*v),
    ExprNode::Int4(v) => OwnedDatum::Int4(*v),
    ExprNode::Int8(v) => OwnedDatum::Int8(*v),
    ExprNode::Uint1(v) => OwnedDatum::Uint1(*v),
    ExprNode::Uint2(v) => OwnedDatum::Uint2(*v),
    ExprNode::Uint4(v) => OwnedDatum::Uint4(*v),
    ExprNode::Uint8(v) => OwnedDatum::Uint8(*v),
    ExprNode::Int128(v) => OwnedDatum::Int128(v.get()),
    ExprNode::Uint128(v) => OwnedDatum::Uint128(v.get()),
    ExprNode::Float4(v) => OwnedDatum::Float4(*v),
    ExprNode::Float8(v) => OwnedDatum::Float8(*v),
    ExprNode::Text(v) => OwnedDatum::Text((*v).into()),
    ExprNode::Bytea(v) => OwnedDatum::Bytea((*v).into()),
    ExprNode::Column(col_idx) => (*col_idx as usize)
      .checked_sub(col_offset)
      .and_then(|idx| row.get(idx))
      .cloned()
      .unwrap_or(OwnedDatum::Null),
    ExprNode::Param(slot_idx) => {
      let idx = *slot_idx as usize;
      let Some(entry) = plan.slot_li.get(idx) else {
        return Ok(Some(OwnedDatum::Null));
      };
      if let Slot::Literal(val) = entry {
        if let Some(cached) = cached_lit
          .and_then(|li| li.get(idx))
          .and_then(Option::as_ref)
        {
          cached.clone()
        } else {
          literal_datum(val, SqlType::Unknown)
        }
      } else {
        slot_owned(entry, None, slot)?
      }
    }
    _ => return Ok(None),
  };
  Ok(Some(out))
}

fn expr_max_slot(ir: &ExprIr<'_>, id: ExprId) -> Option<usize> {
  let node = ir.node(id)?;
  match node {
    ExprNode::Param(slot_idx) => Some(*slot_idx as usize),
    ExprNode::Unary { arg, .. } | ExprNode::Cast { arg, .. } | ExprNode::Not(arg) => {
      expr_max_slot(ir, *arg)
    }
    ExprNode::Binary { left, right, .. }
    | ExprNode::And(left, right)
    | ExprNode::Or(left, right)
    | ExprNode::IsDistinct { left, right, .. }
    | ExprNode::NullIf(left, right) => {
      match (expr_max_slot(ir, *left), expr_max_slot(ir, *right)) {
        (Some(a), Some(b)) => Some(a.max(b)),
        (a, b) => a.or(b),
      }
    }
    ExprNode::Case { when_li, default } => {
      let mut best = expr_max_slot(ir, *default);
      if let Some(arg_li) = ir.arg_slice(when_li.clone()) {
        for child in arg_li {
          if let Some(idx) = expr_max_slot(ir, *child) {
            best = Some(best.map_or(idx, |prev| prev.max(idx)));
          }
        }
      }
      best
    }
    ExprNode::Coalesce(range) | ExprNode::FuncCall { arg_li: range, .. } => {
      let mut best: Option<usize> = None;
      if let Some(arg_li) = ir.arg_slice(range.clone()) {
        for child in arg_li {
          if let Some(idx) = expr_max_slot(ir, *child) {
            best = Some(best.map_or(idx, |prev| prev.max(idx)));
          }
        }
      }
      best
    }
    _ => None,
  }
}

fn expr_max_col(ir: &ExprIr<'_>, id: ExprId) -> Option<usize> {
  let node = ir.node(id)?;
  match node {
    ExprNode::Column(col_idx) => Some(*col_idx as usize),
    ExprNode::Unary { arg, .. } | ExprNode::Cast { arg, .. } | ExprNode::Not(arg) => {
      expr_max_col(ir, *arg)
    }
    ExprNode::Binary { left, right, .. }
    | ExprNode::And(left, right)
    | ExprNode::Or(left, right)
    | ExprNode::IsDistinct { left, right, .. }
    | ExprNode::NullIf(left, right) => match (expr_max_col(ir, *left), expr_max_col(ir, *right)) {
      (Some(a), Some(b)) => Some(a.max(b)),
      (a, b) => a.or(b),
    },
    ExprNode::Case { when_li, default } => {
      let mut best = expr_max_col(ir, *default);
      if let Some(arg_li) = ir.arg_slice(when_li.clone()) {
        for child in arg_li {
          if let Some(idx) = expr_max_col(ir, *child) {
            best = Some(best.map_or(idx, |prev| prev.max(idx)));
          }
        }
      }
      best
    }
    ExprNode::Coalesce(range) | ExprNode::FuncCall { arg_li: range, .. } => {
      let mut best: Option<usize> = None;
      if let Some(arg_li) = ir.arg_slice(range.clone()) {
        for child in arg_li {
          if let Some(idx) = expr_max_col(ir, *child) {
            best = Some(best.map_or(idx, |prev| prev.max(idx)));
          }
        }
      }
      best
    }
    _ => None,
  }
}

/// Binds an optional session effect collector to a newly built context.
#[inline]
pub(crate) fn bind_effect<'a>(
  ctx: EvalCtx<'a>,
  effect: Option<&'a RefCell<EvalEffect>>,
) -> EvalCtx<'a> {
  match effect {
    Some(effect) => ctx.with_effect(effect),
    None => ctx,
  }
}

fn eval_subtree_with<'a, P: SysViewHostSpi>(
  plan: &'a PlanRef<'a>,
  expr: ExprId,
  input: (&[Datum<'a>], &[Datum<'_>]),
  regex: &RefCell<RegexStore>,
  has_sys: bool,
  args: EvalInput<'a, P>,
) -> Result<OwnedDatum> {
  let (col_li, lane) = input;
  if !has_sys {
    let ir: ExprIr<'a> = plan.expr;
    let ctx = bind_effect(
      EvalCtx::with_regex(col_li, lane, regex)
        .with_now_opt(args.env.now_micro)
        .with_policy(args.env.policy),
      args.env.effect,
    );
    return eval_row(&ir, expr, &ctx)
      .map(OwnedDatum::from)
      .map_err(Error::Expr);
  }
  eval_node_sys(plan, expr, col_li, lane, args.env, None)
}

fn eval_subtree<'a, P: SysViewHostSpi>(
  plan: &'a PlanRef<'a>,
  expr: ExprId,
  col_li: &[Datum<'a>],
  lane: &[Datum<'_>],
  args: EvalInput<'a, P>,
) -> Result<OwnedDatum> {
  if !subtree_has_sys(&plan.expr, expr) {
    let ir: ExprIr<'a> = plan.expr;
    let ctx = bind_effect(
      EvalCtx::new(col_li, lane)
        .with_now_opt(args.env.now_micro)
        .with_policy(args.env.policy),
      args.env.effect,
    );
    return eval_row(&ir, expr, &ctx)
      .map(OwnedDatum::from)
      .map_err(Error::Expr);
  }
  eval_node_sys(plan, expr, col_li, lane, args.env, None)
}

#[derive(Clone, Copy)]
struct EvalRowInput<'a> {
  row: &'a [OwnedDatum],
  col_offset: usize,
  col_li: Option<&'a [Datum<'a>]>,
}

/// Evaluates one plan expression against `row` reusing `scratch` buffers.
pub fn eval_expr_with<'a>(
  plan: &'a PlanRef<'a>,
  expr: ExprId,
  row: &'a [OwnedDatum],
  slot: &'a SlotValue,
  scratch: &mut EvalScratch,
) -> Result<OwnedDatum> {
  eval_expr_with_env(
    plan,
    expr,
    row,
    slot,
    scratch,
    EvalEnv::<NoSysViewProvider>::pg(),
  )
}

/// Evaluates one plan expression under `env`, reusing `scratch` buffers.
pub fn eval_expr_with_env<'a, P: SysViewHostSpi>(
  plan: &'a PlanRef<'a>,
  expr: ExprId,
  row: &'a [OwnedDatum],
  slot: &'a SlotValue,
  scratch: &mut EvalScratch,
  env: EvalEnv<'a, P>,
) -> Result<OwnedDatum> {
  let input = EvalRowInput {
    row,
    col_offset: 0,
    col_li: None,
  };
  eval_expr_inner(plan, expr, input, None, scratch, EvalInput::new(slot, env))
}

/// Evaluates one plan expression against `row` reusing both `scratch` and a
/// pre-built `col_li` datum view across multiple expressions on the same row.
pub fn eval_expr_with_col_li<'a>(
  plan: &'a PlanRef<'a>,
  expr: ExprId,
  row: &'a [OwnedDatum],
  col_li: &'a [Datum<'a>],
  slot: &'a SlotValue,
  scratch: &mut EvalScratch,
) -> Result<OwnedDatum> {
  eval_expr_with_col_li_env(
    plan,
    expr,
    row,
    col_li,
    scratch,
    EvalInput::new(slot, EvalEnv::<NoSysViewProvider>::pg()),
  )
}

/// Evaluates with a reused column view and an explicit environment.
pub fn eval_expr_with_col_li_env<'a, P: SysViewHostSpi>(
  plan: &'a PlanRef<'a>,
  expr: ExprId,
  row: &'a [OwnedDatum],
  col_li: &'a [Datum<'a>],
  scratch: &mut EvalScratch,
  args: EvalInput<'a, P>,
) -> Result<OwnedDatum> {
  let input = EvalRowInput {
    row,
    col_offset: 0,
    col_li: Some(col_li),
  };
  eval_expr_inner(plan, expr, input, None, scratch, args)
}

/// Evaluates one plan expression against a right-side `row` whose columns start at `col_offset`,
/// reusing `scratch` buffers.
pub fn eval_expr_with_offset<'a>(
  plan: &'a PlanRef<'a>,
  expr: ExprId,
  row: &'a [OwnedDatum],
  col_offset: usize,
  slot: &'a SlotValue,
  scratch: &mut EvalScratch,
) -> Result<OwnedDatum> {
  eval_expr_with_offset_env(
    plan,
    expr,
    row,
    col_offset,
    scratch,
    EvalInput::new(slot, EvalEnv::<NoSysViewProvider>::pg()),
  )
}

/// Evaluates a right-side row with an explicit environment.
pub fn eval_expr_with_offset_env<'a, P: SysViewHostSpi>(
  plan: &'a PlanRef<'a>,
  expr: ExprId,
  row: &'a [OwnedDatum],
  col_offset: usize,
  scratch: &mut EvalScratch,
  args: EvalInput<'a, P>,
) -> Result<OwnedDatum> {
  let input = EvalRowInput {
    row,
    col_offset,
    col_li: None,
  };
  eval_expr_inner(plan, expr, input, None, scratch, args)
}

/// Evaluates one plan expression with an overridden aggregate or window lane slice,
/// avoiding per-row cloning of [`SlotValue`].
pub(crate) fn eval_expr_with_lane<'a, P: SysViewHostSpi>(
  plan: &'a PlanRef<'a>,
  expr: ExprId,
  row: &'a [OwnedDatum],
  override_kind: LaneOverride<'_>,
  scratch: &mut EvalScratch,
  args: EvalInput<'a, P>,
) -> Result<OwnedDatum> {
  let input = EvalRowInput {
    row,
    col_offset: 0,
    col_li: None,
  };
  eval_expr_inner(plan, expr, input, Some(override_kind), scratch, args)
}

#[derive(Clone, Copy)]
pub(crate) enum LaneOverride<'a> {
  Agg(&'a [OwnedDatum]),
  Window(&'a [OwnedDatum]),
}

fn slot_owned_with_override(
  entry: &Slot,
  literal: Option<&OwnedDatum>,
  slot: &SlotValue,
  override_kind: Option<LaneOverride<'_>>,
) -> Result<OwnedDatum> {
  match (entry, override_kind) {
    (Slot::Aggregate(id), Some(LaneOverride::Agg(li))) => {
      Ok(li.get(*id as usize).cloned().unwrap_or(OwnedDatum::Null))
    }
    (Slot::Window(id), Some(LaneOverride::Window(li))) => {
      Ok(li.get(*id as usize).cloned().unwrap_or(OwnedDatum::Null))
    }
    _ => slot_owned(entry, literal, slot),
  }
}

fn eval_expr_inner<'a, P: SysViewHostSpi>(
  plan: &'a PlanRef<'a>,
  expr: ExprId,
  input: EvalRowInput<'a>,
  override_kind: Option<LaneOverride<'_>>,
  scratch: &mut EvalScratch,
  args: EvalInput<'a, P>,
) -> Result<OwnedDatum> {
  let EvalRowInput {
    row,
    col_offset,
    col_li: shared_col_li,
  } = input;
  scratch.sync(plan);
  if override_kind.is_none()
    && let Some(fast) = eval_leaf_fast(
      plan,
      expr,
      row,
      col_offset,
      args.slot,
      Some(&scratch.literal_li),
    )?
  {
    return Ok(fast);
  }
  if override_kind.is_none()
    && let Some(ExprNode::Cast { arg, to }) = plan.expr.node(expr)
    && *to != SqlType::Regclass
    && let Some(inner) = eval_leaf_fast(
      plan,
      *arg,
      row,
      col_offset,
      args.slot,
      Some(&scratch.literal_li),
    )?
  {
    let ctx = EvalCtx::new(&[], &[])
      .with_now_opt(args.env.now_micro)
      .with_policy(args.env.policy);
    return cast_datum(inner.as_datum(), *to, &ctx)
      .map(OwnedDatum::from)
      .map_err(Error::Expr);
  }
  let meta = scratch.meta_of(plan, expr);
  let built_col_li: SmallVec<[Datum<'a>; LANE_INLINE_CNT]>;
  let col_li: &[Datum<'a>] = match (shared_col_li, col_offset) {
    (Some(cols), 0) => match meta.max_col {
      None => &[],
      Some(max) => &cols[..max.saturating_add(1).min(cols.len())],
    },
    _ => {
      built_col_li = build_offset_col_li(row, col_offset, meta.max_col);
      &built_col_li
    }
  };
  let Some(max_slot) = meta.max_slot else {
    return eval_subtree_with(
      plan,
      expr,
      (col_li, &[]),
      &scratch.regex,
      meta.has_sys,
      args,
    );
  };
  let needed = max_slot
    .saturating_add(1)
    .max(args.slot.param_li.len())
    .min(plan.slot_li.len());
  let mut lane_owned: SmallVec<[OwnedDatum; LANE_INLINE_CNT]> = SmallVec::with_capacity(needed);
  for (entry, literal) in plan
    .slot_li
    .iter()
    .take(needed)
    .zip(&scratch.literal_li[..needed])
  {
    lane_owned.push(slot_owned_with_override(
      entry,
      literal.as_ref(),
      args.slot,
      override_kind,
    )?);
  }
  let lane: SmallVec<[Datum<'_>; LANE_INLINE_CNT]> =
    lane_owned.iter().map(OwnedDatum::as_datum).collect();
  if !meta.has_sys {
    let ir: ExprIr<'a> = plan.expr;
    let ctx = bind_effect(
      EvalCtx::with_regex(col_li, &lane, &scratch.regex)
        .with_now_opt(args.env.now_micro)
        .with_policy(args.env.policy),
      args.env.effect,
    );
    return eval_row(&ir, expr, &ctx)
      .map(OwnedDatum::from)
      .map_err(Error::Expr);
  }
  eval_node_sys(
    plan,
    expr,
    col_li,
    &lane,
    args.env,
    Some(&scratch.sys_flag_li),
  )
}

fn subtree_has_sys(ir: &ExprIr<'_>, id: ExprId) -> bool {
  let Some(node) = ir.node(id) else {
    return false;
  };
  if node_is_sys(node) {
    return true;
  }
  match node {
    ExprNode::Unary { arg, .. } | ExprNode::Cast { arg, .. } | ExprNode::Not(arg) => {
      subtree_has_sys(ir, *arg)
    }
    ExprNode::Binary { left, right, .. }
    | ExprNode::And(left, right)
    | ExprNode::Or(left, right)
    | ExprNode::IsDistinct { left, right, .. }
    | ExprNode::NullIf(left, right) => subtree_has_sys(ir, *left) || subtree_has_sys(ir, *right),
    ExprNode::Case { when_li, default } => {
      ir.arg_slice(when_li.clone())
        .is_some_and(|arg_li| arg_li.iter().any(|child| subtree_has_sys(ir, *child)))
        || subtree_has_sys(ir, *default)
    }
    ExprNode::Coalesce(range) | ExprNode::FuncCall { arg_li: range, .. } => ir
      .arg_slice(range.clone())
      .is_some_and(|arg_li| arg_li.iter().any(|child| subtree_has_sys(ir, *child))),
    _ => false,
  }
}

fn datum_bool_opt(datum: &OwnedDatum) -> Result<Option<bool>> {
  match datum {
    OwnedDatum::Null => Ok(None),
    OwnedDatum::Bool(flag) => Ok(Some(*flag)),
    other => match other.as_datum() {
      Datum::Int1(v) => Ok(Some(v != 0)),
      Datum::Int2(v) => Ok(Some(v != 0)),
      Datum::Int4(v) => Ok(Some(v != 0)),
      Datum::Int8(v) => Ok(Some(v != 0)),
      _ => {
        let ty = other.as_datum().sql_type().map_or("unknown", SqlType::name);
        Err(Error::SysView {
          sqlstate: "42804",
          message: format!("argument of AND must be type boolean, not type {ty}"),
        })
      }
    },
  }
}

fn eval_regclass_cast<P: SysViewHostSpi>(
  val: OwnedDatum,
  host: &SysEvalHost<P>,
) -> Result<OwnedDatum> {
  match val {
    OwnedDatum::Null => Ok(OwnedDatum::Null),
    OwnedDatum::Oid(v) => Ok(OwnedDatum::Oid(v)),
    OwnedDatum::Int1(v) => Ok(OwnedDatum::Oid(u32::try_from(v).unwrap_or(0))),
    OwnedDatum::Int2(v) => Ok(OwnedDatum::Oid(u32::try_from(v).unwrap_or(0))),
    OwnedDatum::Int4(v) => Ok(OwnedDatum::Oid(u32::try_from(v).unwrap_or(0))),
    OwnedDatum::Int8(v) => Ok(OwnedDatum::Oid(u32::try_from(v).unwrap_or(0))),
    OwnedDatum::Uint1(v) => Ok(OwnedDatum::Oid(u32::from(v))),
    OwnedDatum::Uint2(v) => Ok(OwnedDatum::Oid(u32::from(v))),
    OwnedDatum::Uint4(v) => Ok(OwnedDatum::Oid(v)),
    OwnedDatum::Uint8(v) => Ok(OwnedDatum::Oid(u32::try_from(v).unwrap_or(u32::MAX))),
    OwnedDatum::Text(name) => Ok(OwnedDatum::Oid(host.resolve_relation_id(name.as_str())?)),
    _ => Err(Error::Invalid("cannot cast operand to regclass")),
  }
}

fn eval_synth_node(
  node: ExprNode,
  child_val_li: &[OwnedDatum],
  policy: EvalPolicy,
) -> Result<OwnedDatum> {
  let child_len = u32::try_from(child_val_li.len())
    .map_err(|_| Error::Invalid("synthetic expression child count overflow"))?;
  let mut node_li = Vec::with_capacity(child_val_li.len() + 1);
  let mut arg_li = Vec::with_capacity(child_val_li.len());
  for idx in 0..child_len {
    node_li.push(ExprNode::Param(idx));
    arg_li.push(ExprId(idx));
  }
  let patched = match node {
    ExprNode::Unary { op, .. } => ExprNode::Unary { op, arg: ExprId(0) },
    ExprNode::Not(_) => ExprNode::Not(ExprId(0)),
    ExprNode::Cast { to, .. } => ExprNode::Cast { arg: ExprId(0), to },
    ExprNode::Binary { op, .. } => ExprNode::Binary {
      op,
      left: ExprId(0),
      right: ExprId(1),
    },
    ExprNode::IsDistinct { negated, .. } => ExprNode::IsDistinct {
      left: ExprId(0),
      right: ExprId(1),
      negated,
    },
    ExprNode::NullIf(..) => ExprNode::NullIf(ExprId(0), ExprId(1)),
    ExprNode::FuncCall { id, .. } => ExprNode::FuncCall {
      id,
      arg_li: 0..child_len,
    },
    other => other,
  };
  node_li.push(patched);
  let param_li: SmallVec<[Datum<'_>; 8]> = child_val_li.iter().map(OwnedDatum::as_datum).collect();
  let ir = ExprIr::new(&node_li, &arg_li);
  let ctx = EvalCtx::new(&[], &param_li).with_policy(policy);
  eval_row(&ir, ExprId(child_len), &ctx)
    .map(OwnedDatum::from)
    .map_err(Error::Expr)
}
