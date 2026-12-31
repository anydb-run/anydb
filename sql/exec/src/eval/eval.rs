/// Cached literal table and dialect rule of one fast leaf evaluation.
#[derive(Clone, Copy)]
pub(crate) struct LeafCfg<'a> {
  pub cached_lit: Option<&'a [Option<OwnedDatum>]>,
  pub empty_str_is_null: bool,
}

fn eval_leaf_fast(
  plan: &PlanRef<'_>,
  expr: ExprId,
  input: EvalRowInput<'_>,
  slot: &SlotValue,
  cfg: LeafCfg<'_>,
) -> Result<Option<OwnedDatum>> {
  let EvalRowInput {
    row,
    col_offset,
    col_li,
  } = input;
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
    ExprNode::Int128(v) => OwnedDatum::Int128(*v),
    ExprNode::Uint128(v) => OwnedDatum::Uint128(*v),
    ExprNode::Float4(v) => OwnedDatum::Float4(*v),
    ExprNode::Float8(v) => OwnedDatum::Float8(*v),
    ExprNode::Text(v) => OwnedDatum::Text((*v).into()),
    ExprNode::Bytea(v) => OwnedDatum::Bytea((*v).into()),
    ExprNode::Column(col_idx) => {
      match col_li {
        // A lane-backed evaluation must read the borrowed column view: the
        // caller leaves `row` empty to avoid materializing an owning row.
        Some(col_li) if col_offset == 0 => col_li
          .get(*col_idx as usize)
          .copied()
          .map(Datum::into_owned)
          .unwrap_or(OwnedDatum::Null),
        _ => {
          let idx = match slot.col_map.as_ref().map(|map| map.as_slice()) {
            Some(map) => map.get(*col_idx as usize).copied().map(|col| col as usize),
            None => (*col_idx as usize).checked_sub(col_offset),
          };
          idx
            .and_then(|idx| row.get(idx))
            .cloned()
            .unwrap_or(OwnedDatum::Null)
        }
      }
    }
    ExprNode::Param(slot_idx) => {
      let idx = *slot_idx as usize;
      let Some(entry) = plan.slot_li.get(idx) else {
        return Ok(Some(OwnedDatum::Null));
      };
      if let Slot::Literal(val) = entry {
        if let Some(cached) = cfg
          .cached_lit
          .and_then(|li| li.get(idx))
          .and_then(Option::as_ref)
        {
          cached.clone()
        } else {
          val
            .to_datum()
            .ok_or(Error::Invalid("invalid plan literal"))?
        }
      } else {
        slot_owned(entry, None, slot)?
      }
    }
    _ => return Ok(None),
  };
  // Oracle folds the empty string to `NULL` for every leaf source, including
  // literal parameters and scan columns, not only for `Text` expression nodes.
  let out = if cfg.empty_str_is_null
    && matches!(&out, OwnedDatum::Text(text) if text.as_str().is_empty())
  {
    OwnedDatum::Null
  } else {
    out
  };
  Ok(Some(out))
}

/// Recursion bound of one composite expression walk.
///
/// Plan IR is a flat arena, but a malformed or self-referential child chain
/// would still recurse without bound. The guard keeps a corrupt arena from
/// exhausting the worker stack.
pub(crate) const EXPR_MAX_DEPTH: usize = 512;

fn expr_max_slot(ir: &ExprIr<'_>, id: ExprId) -> Option<usize> {
  expr_max_slot_at(ir, id, 0)
}

fn expr_max_slot_at(ir: &ExprIr<'_>, id: ExprId, depth: usize) -> Option<usize> {
  if depth > EXPR_MAX_DEPTH {
    return None;
  }
  let node = ir.node(id)?;
  let next = depth.saturating_add(1);
  match node {
    ExprNode::Param(slot_idx) => Some(*slot_idx as usize),
    ExprNode::Unary { arg, .. } | ExprNode::Cast { arg, .. } | ExprNode::Not(arg) => {
      expr_max_slot_at(ir, *arg, next)
    }
    ExprNode::Binary { left, right, .. }
    | ExprNode::And(left, right)
    | ExprNode::Or(left, right)
    | ExprNode::IsDistinct { left, right, .. }
    | ExprNode::NullIf(left, right) => match (
      expr_max_slot_at(ir, *left, next),
      expr_max_slot_at(ir, *right, next),
    ) {
      (Some(a), Some(b)) => Some(a.max(b)),
      (a, b) => a.or(b),
    },
    ExprNode::Case { when_li, default } => {
      let mut best = expr_max_slot_at(ir, *default, next);
      if let Some(arg_li) = ir.arg_slice(when_li.clone()) {
        for child in arg_li {
          if let Some(idx) = expr_max_slot_at(ir, *child, next) {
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
          if let Some(idx) = expr_max_slot_at(ir, *child, next) {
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
  expr_max_col_at(ir, id, 0)
}

fn expr_max_col_at(ir: &ExprIr<'_>, id: ExprId, depth: usize) -> Option<usize> {
  if depth > EXPR_MAX_DEPTH {
    return None;
  }
  let node = ir.node(id)?;
  let next = depth.saturating_add(1);
  match node {
    ExprNode::Column(col_idx) => Some(*col_idx as usize),
    ExprNode::Unary { arg, .. } | ExprNode::Cast { arg, .. } | ExprNode::Not(arg) => {
      expr_max_col_at(ir, *arg, next)
    }
    ExprNode::Binary { left, right, .. }
    | ExprNode::And(left, right)
    | ExprNode::Or(left, right)
    | ExprNode::IsDistinct { left, right, .. }
    | ExprNode::NullIf(left, right) => match (
      expr_max_col_at(ir, *left, next),
      expr_max_col_at(ir, *right, next),
    ) {
      (Some(a), Some(b)) => Some(a.max(b)),
      (a, b) => a.or(b),
    },
    ExprNode::Case { when_li, default } => {
      let mut best = expr_max_col_at(ir, *default, next);
      if let Some(arg_li) = ir.arg_slice(when_li.clone()) {
        for child in arg_li {
          if let Some(idx) = expr_max_col_at(ir, *child, next) {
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
          if let Some(idx) = expr_max_col_at(ir, *child, next) {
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
  eval_input: EvalInput<'a, P>,
) -> Result<OwnedDatum> {
  let (col_li, lane) = input;
  if !has_sys {
    let ir: ExprIr<'a> = plan.expr;
    let ctx = bind_effect(
      EvalCtx::with_regex(col_li, lane, regex)
        .with_now_opt(eval_input.env.now_micro)
        .with_policy(eval_input.env.policy),
      eval_input.env.effect,
    );
    return eval_row(&ir, expr, &ctx)
      .map(OwnedDatum::from)
      .map_err(Error::from);
  }
  eval_node_sys(plan, expr, col_li, lane, eval_input.env, None)
}

fn eval_subtree<'a, P: SysViewHostSpi>(
  plan: &'a PlanRef<'a>,
  expr: ExprId,
  col_li: &[Datum<'a>],
  lane: &[Datum<'_>],
  eval_input: EvalInput<'a, P>,
) -> Result<OwnedDatum> {
  if !subtree_has_sys(plan, expr) {
    let ir: ExprIr<'a> = plan.expr;
    let ctx = bind_effect(
      EvalCtx::new(col_li, lane)
        .with_now_opt(eval_input.env.now_micro)
        .with_policy(eval_input.env.policy),
      eval_input.env.effect,
    );
    return eval_row(&ir, expr, &ctx)
      .map(OwnedDatum::from)
      .map_err(Error::from);
  }
  eval_node_sys(plan, expr, col_li, lane, eval_input.env, None)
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
  eval_expr_with_env(plan, expr, row, slot, scratch, EvalEnv::<NoSysView>::pg())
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
    EvalInput::new(slot, EvalEnv::<NoSysView>::pg()),
  )
}

/// Evaluates with a reused column view and an explicit environment.
pub fn eval_expr_with_col_li_env<'a, P: SysViewHostSpi>(
  plan: &'a PlanRef<'a>,
  expr: ExprId,
  row: &'a [OwnedDatum],
  col_li: &'a [Datum<'a>],
  scratch: &mut EvalScratch,
  eval_input: EvalInput<'a, P>,
) -> Result<OwnedDatum> {
  let input = EvalRowInput {
    row,
    col_offset: 0,
    col_li: Some(col_li),
  };
  eval_expr_inner(plan, expr, input, None, scratch, eval_input)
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
    EvalInput::new(slot, EvalEnv::<NoSysView>::pg()),
  )
}

/// Evaluates a right-side row with an explicit environment.
pub fn eval_expr_with_offset_env<'a, P: SysViewHostSpi>(
  plan: &'a PlanRef<'a>,
  expr: ExprId,
  row: &'a [OwnedDatum],
  col_offset: usize,
  scratch: &mut EvalScratch,
  eval_input: EvalInput<'a, P>,
) -> Result<OwnedDatum> {
  let input = EvalRowInput {
    row,
    col_offset,
    col_li: None,
  };
  eval_expr_inner(plan, expr, input, None, scratch, eval_input)
}

/// Evaluates one plan expression with an overridden aggregate or window lane slice,
/// avoiding per-row cloning of [`SlotValue`].
pub(crate) fn eval_expr_with_lane<'a, P: SysViewHostSpi>(
  plan: &'a PlanRef<'a>,
  expr: ExprId,
  row: &'a [OwnedDatum],
  override_kind: LaneOverride<'_>,
  scratch: &mut EvalScratch,
  eval_input: EvalInput<'a, P>,
) -> Result<OwnedDatum> {
  let input = EvalRowInput {
    row,
    col_offset: 0,
    col_li: None,
  };
  eval_expr_inner(plan, expr, input, Some(override_kind), scratch, eval_input)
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
  eval_input: EvalInput<'a, P>,
) -> Result<OwnedDatum> {
  let EvalRowInput {
    row,
    col_offset,
    col_li: shared_col_li,
  } = input;
  scratch.sync_for(plan, eval_input.slot.plan_seq);
  if override_kind.is_none()
    && let Some(fast) = eval_leaf_fast(
      plan,
      expr,
      EvalRowInput {
        row,
        col_offset,
        col_li: shared_col_li,
      },
      eval_input.slot,
      LeafCfg {
        cached_lit: Some(&scratch.literal_li),
        empty_str_is_null: eval_input.env.policy.empty_str_is_null,
      },
    )?
  {
    return Ok(fast);
  }
  if override_kind.is_none()
    && let Some(ExprNode::Cast { arg, to, type_mod }) = plan.expr.node(expr)
    && !cast_requires_sys(plan, *arg, *to)
    && let Some(inner) = eval_leaf_fast(
      plan,
      *arg,
      EvalRowInput {
        row,
        col_offset,
        col_li: shared_col_li,
      },
      eval_input.slot,
      LeafCfg {
        cached_lit: Some(&scratch.literal_li),
        empty_str_is_null: eval_input.env.policy.empty_str_is_null,
      },
    )?
  {
    let ctx = EvalCtx::new(&[], &[])
      .with_now_opt(eval_input.env.now_micro)
      .with_policy(eval_input.env.policy);
    return cast_datum_mod(inner.as_datum(), *to, *type_mod, &ctx)
      .map(OwnedDatum::from)
      .map_err(Error::from);
  }
  let meta = scratch.meta_of(plan, expr);
  let built_col_li: SmallVec<[Datum<'a>; LANE_INLINE_CNT]>;
  let col_li: &[Datum<'a>] = match (shared_col_li, col_offset) {
    (Some(col_slice), 0) => match meta.max_col {
      None => &[],
      Some(max) => &col_slice[..max.saturating_add(1).min(col_slice.len())],
    },
    _ => {
      built_col_li = build_offset_col_li(
        row,
        col_offset,
        meta.max_col,
        eval_input.slot.col_map.as_ref().map(|map| map.as_slice()),
      );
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
      eval_input,
    );
  };
  let needed = max_slot
    .saturating_add(1)
    .max(eval_input.slot.param_li.len())
    .min(plan.slot_li.len());
  let slot_li = &plan.slot_li[..needed];
  let literal_li = &scratch.literal_li[..needed];
  // Literal, parameter, aggregate and window slots borrow directly from the
  // plan or the slot value; only shared subquery and outer-row cells need an
  // owned copy because their `RefCell` borrow cannot outlive this expression.
  let borrowed = override_kind.is_none()
    && eval_input.slot.subquery_shared.is_none()
    && eval_input.slot.outer_shared.is_none();
  let mut lane_owned: SmallVec<[OwnedDatum; LANE_INLINE_CNT]> = SmallVec::new();
  let lane: SmallVec<[Datum<'_>; LANE_INLINE_CNT]> = if borrowed {
    slot_li
      .iter()
      .zip(literal_li)
      .map(|(entry, literal)| slot_datum(entry, literal.as_ref(), eval_input.slot))
      .collect::<Result<_>>()?
  } else {
    lane_owned.reserve(needed);
    for (entry, literal) in slot_li.iter().zip(literal_li) {
      lane_owned.push(slot_owned_with_override(
        entry,
        literal.as_ref(),
        eval_input.slot,
        override_kind,
      )?);
    }
    lane_owned.iter().map(OwnedDatum::as_datum).collect()
  };
  if !meta.has_sys {
    let ir: ExprIr<'a> = plan.expr;
    let ctx = bind_effect(
      EvalCtx::with_regex(col_li, &lane, &scratch.regex)
        .with_now_opt(eval_input.env.now_micro)
        .with_policy(eval_input.env.policy),
      eval_input.env.effect,
    );
    return eval_row(&ir, expr, &ctx)
      .map(OwnedDatum::from)
      .map_err(Error::from);
  }
  eval_node_sys(
    plan,
    expr,
    col_li,
    &lane,
    eval_input.env,
    Some(&scratch.sys_flag_li),
  )
}

fn subtree_has_sys(plan: &PlanRef<'_>, id: ExprId) -> bool {
  subtree_has_sys_at(plan, id, 0)
}

fn subtree_has_sys_at(plan: &PlanRef<'_>, id: ExprId, depth: usize) -> bool {
  if depth > EXPR_MAX_DEPTH {
    return false;
  }
  let ir = plan.expr;
  let Some(node) = ir.node(id) else {
    return false;
  };
  if node_is_sys(plan, node) {
    return true;
  }
  let next = depth.saturating_add(1);
  match node {
    ExprNode::Unary { arg, .. } | ExprNode::Cast { arg, .. } | ExprNode::Not(arg) => {
      subtree_has_sys_at(plan, *arg, next)
    }
    ExprNode::Binary { left, right, .. }
    | ExprNode::And(left, right)
    | ExprNode::Or(left, right)
    | ExprNode::IsDistinct { left, right, .. }
    | ExprNode::NullIf(left, right) => {
      subtree_has_sys_at(plan, *left, next) || subtree_has_sys_at(plan, *right, next)
    }
    ExprNode::Case { when_li, default } => {
      ir.arg_slice(when_li.clone()).is_some_and(|arg_li| {
        arg_li
          .iter()
          .any(|child| subtree_has_sys_at(plan, *child, next))
      }) || subtree_has_sys_at(plan, *default, next)
    }
    ExprNode::Coalesce(range) | ExprNode::FuncCall { arg_li: range, .. } => {
      ir.arg_slice(range.clone()).is_some_and(|arg_li| {
        arg_li
          .iter()
          .any(|child| subtree_has_sys_at(plan, *child, next))
      })
    }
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
        Err(Error::SysView(Box::new(SysViewError {
          sqlstate: "42804",
          message: format!("argument of AND must be type boolean, not type {ty}").into_boxed_str(),
        })))
      }
    },
  }
}

/// Evaluates a session-aware `regclass` or `regnamespace` cast against `host`.
pub fn eval_reg_oid_cast<P: SysViewHostSpi>(
  val: OwnedDatum,
  target: SqlType,
  host: &SysEvalHost<P>,
) -> Result<OwnedDatum> {
  match val {
    OwnedDatum::Null => Ok(OwnedDatum::Null),
    OwnedDatum::Oid(v) => Ok(OwnedDatum::Oid(v)),
    OwnedDatum::Int1(v) => oid_from_i64(i64::from(v)),
    OwnedDatum::Int2(v) => oid_from_i64(i64::from(v)),
    OwnedDatum::Int4(v) => oid_from_i64(i64::from(v)),
    OwnedDatum::Int8(v) => oid_from_i64(v),
    OwnedDatum::Uint1(v) => Ok(OwnedDatum::Oid(u32::from(v))),
    OwnedDatum::Uint2(v) => Ok(OwnedDatum::Oid(u32::from(v))),
    OwnedDatum::Uint4(v) => Ok(OwnedDatum::Oid(v)),
    OwnedDatum::Uint8(v) => u32::try_from(v)
      .map(OwnedDatum::Oid)
      .map_err(|_| oid_out_of_range()),
    OwnedDatum::Text(name) => {
      let oid = match target {
        SqlType::Regnamespace => host.resolve_namespace_id(name.as_str())?,
        SqlType::Regclass => host.resolve_relation_id(name.as_str())?,
        SqlType::Regtype | SqlType::Regproc | SqlType::Regprocedure | SqlType::Regrole => {
          host.resolve_reg_id(target, name.as_str())?
        }
        _ => host.resolve_relation_id(name.as_str())?,
      };
      Ok(OwnedDatum::Oid(oid))
    }
    _ => Err(Error::Invalid("cannot cast operand to reg* OID type")),
  }
}

/// Converts a signed integer to an OID, rejecting negative and overflowing
/// values instead of silently wrapping them.
fn oid_from_i64(value: i64) -> Result<OwnedDatum> {
  u32::try_from(value)
    .map(OwnedDatum::Oid)
    .map_err(|_| oid_out_of_range())
}

fn oid_out_of_range() -> Error {
  Error::SysView(Box::new(SysViewError {
    sqlstate: "22003",
    message: "OID value is out of range".into(),
  }))
}

fn eval_synth_node<P: SysViewHostSpi>(
  node: ExprNode,
  child_val_li: &[OwnedDatum],
  env: EvalEnv<'_, P>,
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
    ExprNode::Cast { to, type_mod, .. } => ExprNode::Cast {
      arg: ExprId(0),
      to,
      type_mod,
    },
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
  // Preserve the statement timestamp and effect collector: a synthetic node
  // such as `now()` or a volatile function must observe the same session state
  // as the plan expression it replaces.
  let ctx = bind_effect(
    EvalCtx::new(&[], &param_li)
      .with_now_opt(env.now_micro)
      .with_policy(env.policy),
    env.effect,
  );
  eval_row(&ir, ExprId(child_len), &ctx)
    .map(OwnedDatum::from)
    .map_err(Error::from)
}
