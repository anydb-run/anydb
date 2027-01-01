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
    self.sys_flag_li = if self.has_sys_expr {
      compute_sys_flag_li(plan)
    } else {
      vec![false; node_li.len()]
    };
    self.meta_map.clear();
    // Every cached literal belongs to the previous plan, so always rebuild it.
    self.literal_li.clear();
    self.literal_li.reserve(plan.slot_li.len());
    for entry in plan.slot_li {
      self.literal_li.push(match entry {
        Slot::Literal(value) => value.to_datum(),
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
  let ir = plan.expr;
  let node_li = ir.node_li();
  let node_cnt = node_li.len();
  let mut flag_li = vec![false; node_cnt];
  let mut state_li = vec![0_u8; node_cnt];
  let mut stack: Vec<usize> = Vec::new();
  for start in 0..node_cnt {
    if state_li[start] != 0 {
      continue;
    }
    stack.push(start);
    while let Some(&index) = stack.last() {
      match state_li[index] {
        0 => {
          state_li[index] = 1;
          let node = &node_li[index];
          if node_is_sys(plan, node) {
            flag_li[index] = true;
            state_li[index] = 2;
            stack.pop();
            continue;
          }
          any_expr_child(&ir, node, |child| {
            let child_idx = child.index();
            if child_idx < node_cnt && state_li[child_idx] == 0 {
              stack.push(child_idx);
            }
            false
          });
        }
        1 => {
          let node = &node_li[index];
          flag_li[index] = any_expr_child(&ir, node, |child| {
            flag_li.get(child.index()).copied().unwrap_or(false)
          });
          state_li[index] = 2;
          stack.pop();
        }
        _ => {
          stack.pop();
        }
      }
    }
  }
  flag_li
}

/// Whether `node` needs the session-aware evaluator.
fn node_is_sys(plan: &PlanRef<'_>, node: &ExprNode) -> bool {
  match node {
    ExprNode::FuncCall { id, .. } if id.is_sys_func() || id.is_volatile() => true,
    ExprNode::Cast { arg, to, .. } => cast_requires_sys(plan, *arg, *to),
    _ => false,
  }
}

/// Whether a cast resolves or renders a `reg*` catalog name at runtime.
fn cast_requires_sys(plan: &PlanRef<'_>, arg: ExprId, to: SqlType) -> bool {
  let source = plan.expr_ty(arg).sql_type;
  // A composite row renders its field text only in the session host.
  if source == SqlType::Record && matches!(to, SqlType::Text | SqlType::Varchar | SqlType::Name) {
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
      | SqlType::Regprocedure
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
      | SqlType::Regprocedure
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
