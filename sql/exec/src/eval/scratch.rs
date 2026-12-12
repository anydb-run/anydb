impl EvalScratch {
  /// Builds a scratch buffer sized for `plan` with no owner identity.
  pub fn new(plan: &PlanRef<'_>) -> Self {
    Self::with_owner(plan, 0)
  }

  /// Builds a scratch buffer owned by the plan identified by `owner_seq`.
  pub(crate) fn with_owner(plan: &PlanRef<'_>, owner_seq: u64) -> Self {
    let mut scratch = Self {
      owner_seq,
      ..Self::default()
    };
    scratch.rebuild(plan);
    scratch
  }

  /// Refreshes a scratch when the plan changed shape.
  ///
  /// The owner identity is kept; callers that reuse one scratch across
  /// separately allocated plans must use [`Self::sync_for`] instead.
  pub fn sync(&mut self, plan: &PlanRef<'_>) {
    if self.node_cnt == plan.expr.node_li().len()
      && self.slot_cnt == plan.slot_li.len()
      && self.root == plan.root.0
    {
      return;
    }
    self.rebuild(plan);
  }

  /// Refreshes a scratch when it is evaluated against a different plan owner.
  ///
  /// The monotonic `owner_seq` replaces the raw arena pointer as the identity
  /// of a plan, so a heap address reused by an unrelated `PlanIr` never keeps
  /// a stale literal table alive.
  pub fn sync_for(&mut self, plan: &PlanRef<'_>, owner_seq: u64) {
    if self.owner_seq == owner_seq
      && self.node_cnt == plan.expr.node_li().len()
      && self.slot_cnt == plan.slot_li.len()
      && self.root == plan.root.0
    {
      return;
    }
    self.owner_seq = owner_seq;
    self.rebuild(plan);
  }

  fn rebuild(&mut self, plan: &PlanRef<'_>) {
    let node_li = plan.expr.node_li();
    self.node_cnt = node_li.len();
    self.slot_cnt = plan.slot_li.len();
    self.root = plan.root.0;
    self.has_sys_expr = node_li.iter().any(|node| node_is_sys(plan, node));
    self.sys_flag_li = compute_sys_flag_li(plan);
    self.meta_map.clear();
    // Every cached literal belongs to the previous plan, so always rebuild it.
    self.literal_li.clear();
    self.literal_li.reserve(plan.slot_li.len());
    for entry in plan.slot_li {
      self.literal_li.push(match entry {
        Slot::Literal(value) => Some(literal_datum(value, SqlType::Unknown)),
        _ => None,
      });
    }
  }

  fn meta_of(&mut self, plan: &PlanRef<'_>, expr: ExprId) -> ExprScanMeta {
    if let Some(&meta) = self.meta_map.get(&expr.0) {
      return meta;
    }
    let meta = ExprScanMeta {
      max_col: expr_max_col(&plan.expr, expr),
      max_slot: expr_max_slot(&plan.expr, expr),
      has_sys: self.has_sys_expr && subtree_has_sys(plan, expr),
    };
    self.meta_map.insert(expr.0, meta);
    meta
  }

  /// Borrows the temporary lane buffer, resizing to fit an aggregate or window lane.
  pub(crate) fn lane_buf_mut(&mut self) -> &mut Vec<OwnedDatum> {
    &mut self.lane_override_li
  }
}

fn compute_sys_flag_li(plan: &PlanRef<'_>) -> Vec<bool> {
  let node_cnt = plan.expr.node_li().len();
  let mut flag_li = vec![false; node_cnt];
  let mut state_li = vec![0_u8; node_cnt];
  for index in 0..node_cnt {
    if let Ok(raw) = u32::try_from(index) {
      compute_sys_flag(plan, ExprId(raw), &mut flag_li, &mut state_li, 0);
    }
  }
  flag_li
}

fn compute_sys_flag(
  plan: &PlanRef<'_>,
  id: ExprId,
  flag_li: &mut [bool],
  state_li: &mut [u8],
  depth: usize,
) -> bool {
  let index = id.index();
  if index >= flag_li.len() || depth > EXPR_MAX_DEPTH {
    return false;
  }
  match state_li.get(index).copied().unwrap_or(2) {
    2 => return flag_li.get(index).copied().unwrap_or(false),
    1 => return false,
    _ => {}
  }
  if let Some(state) = state_li.get_mut(index) {
    *state = 1;
  }
  let ir = plan.expr;
  let Some(node) = ir.node(id) else {
    if let Some(state) = state_li.get_mut(index) {
      *state = 2;
    }
    return false;
  };
  let next = depth.saturating_add(1);
  let mut child_any = |child_li: &[ExprId]| {
    child_li
      .iter()
      .any(|child| compute_sys_flag(plan, *child, flag_li, state_li, next))
  };
  let result = node_is_sys(plan, node)
    || match node {
      ExprNode::Unary { arg, .. } | ExprNode::Cast { arg, .. } | ExprNode::Not(arg) => {
        compute_sys_flag(plan, *arg, flag_li, state_li, next)
      }
      ExprNode::Binary { left, right, .. }
      | ExprNode::And(left, right)
      | ExprNode::Or(left, right)
      | ExprNode::IsDistinct { left, right, .. }
      | ExprNode::NullIf(left, right) => {
        compute_sys_flag(plan, *left, flag_li, state_li, next)
          || compute_sys_flag(plan, *right, flag_li, state_li, next)
      }
      ExprNode::Case { when_li, default } => {
        ir.arg_slice(when_li.clone()).is_some_and(&mut child_any)
          || compute_sys_flag(plan, *default, flag_li, state_li, next)
      }
      ExprNode::Coalesce(range) | ExprNode::FuncCall { arg_li: range, .. } => {
        ir.arg_slice(range.clone()).is_some_and(&mut child_any)
      }
      _ => false,
    };
  if let Some(flag) = flag_li.get_mut(index) {
    *flag = result;
  }
  if let Some(state) = state_li.get_mut(index) {
    *state = 2;
  }
  result
}

/// Whether `node` needs the session-aware evaluator.
fn node_is_sys(plan: &PlanRef<'_>, node: &ExprNode) -> bool {
  match node {
    ExprNode::FuncCall { id, .. } if id.is_sys_func() => true,
    ExprNode::Cast { arg, to, .. } => cast_requires_sys(plan, *arg, *to),
    _ => false,
  }
}

/// Whether a cast resolves or renders a `reg*` catalog name at runtime.
fn cast_requires_sys(plan: &PlanRef<'_>, arg: ExprId, to: SqlType) -> bool {
  let source = plan.expr_ty(arg).sql_type;
  // A composite row renders its field text only in the session host.
  if source == SqlType::Record
    && matches!(to, SqlType::Text | SqlType::Varchar | SqlType::Name)
  {
    return true;
  }
  if reg_catalog_source(source).is_some()
    && matches!(
      to,
      SqlType::Text
        | SqlType::Varchar
        | SqlType::Name
        | SqlType::TextArray
        | SqlType::VarcharArray
        | SqlType::NameArray
    )
  {
    return true;
  }
  matches!(
    to,
    SqlType::Regclass
      | SqlType::Regtype
      | SqlType::Regproc
      | SqlType::Regnamespace
      | SqlType::Regrole
      | SqlType::RegclassArray
      | SqlType::RegtypeArray
      | SqlType::RegprocArray
      | SqlType::RegnamespaceArray
      | SqlType::RegroleArray
  )
}

/// `reg*` scalar or array type, used by both the sys classifier and evaluator.
fn reg_catalog_source(sql_type: SqlType) -> Option<SqlType> {
  matches!(
    sql_type,
    SqlType::Regclass
      | SqlType::Regtype
      | SqlType::Regproc
      | SqlType::Regnamespace
      | SqlType::Regrole
      | SqlType::RegclassArray
      | SqlType::RegtypeArray
      | SqlType::RegprocArray
      | SqlType::RegnamespaceArray
      | SqlType::RegroleArray
  )
  .then_some(sql_type)
}
