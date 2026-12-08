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
    self.has_sys_expr = node_li.iter().any(node_is_sys);
    self.sys_flag_li = compute_sys_flag_li(&plan.expr);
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
      has_sys: self.has_sys_expr && subtree_has_sys(&plan.expr, expr),
    };
    self.meta_map.insert(expr.0, meta);
    meta
  }

  /// Borrows the temporary lane buffer, resizing to fit an aggregate or window lane.
  pub(crate) fn lane_buf_mut(&mut self) -> &mut Vec<OwnedDatum> {
    &mut self.lane_override_li
  }
}
