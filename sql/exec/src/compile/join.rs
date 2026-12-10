impl<D: SqlDialect, P: SysViewHostSpi, L: LeafBuilder + 'static> Compiler<D, P, L> {
  fn build_window(&mut self, window: WindowNode) -> Result<PhysExec> {
    let child = self.build(window.input)?;
    let out_ty = child.schema().to_vec();
    let plan_ref = PlanIr::as_ref(&self.plan);
    let window_ref_li = plan_ref
      .window_ref_li
      .get(window.window_li.start as usize..window.window_li.end as usize)
      .ok_or(Error::Invalid("window range is out of range"))?
      .to_vec();
    let mut item_li = Vec::with_capacity(window_ref_li.len());
    for index in &window_ref_li {
      item_li.push(
        plan_ref
          .window_item_li
          .get(*index as usize)
          .cloned()
          .ok_or(Error::Invalid("window item is out of range"))?,
      );
    }
    let mut spec_li = Vec::with_capacity(item_li.len());
    let mut result_ty = out_ty.clone();
    // A window over an aggregate reads the aggregate results from the columns
    // its input operator appends, not from the runtime aggregate lane.
    let lane = self.lane_info(window.input);
    for item in item_li {
      let partition_col_li = self.column_slot_li(item.partition_li.start, item.partition_li.end)?;
      let order_key_li = self.window_order_li(item.order_li.start, item.order_li.end)?;
      let frame = self.frame_spec(item.frame)?;
      let (func, ty) = self.window_func(item, &lane)?;
      spec_li.push(WindowSpec {
        partition_col_li,
        order_key_li,
        func,
        frame,
      });
      result_ty.push(ty);
    }
    let base = window.input_col_len as usize;
    let mut exec = PhysExec::Window(Box::new(
      WindowExec::new(Box::new(child), spec_li, base, result_ty).with_dialect::<D>(),
    ));
    if let Some(qualify) = window.qualify {
      let pred = self.lane_pred(qualify, SlotLane::Window, base, window_ref_li);
      let corr_li = self.correlated_subquery_li(from_ref(&qualify));
      if corr_li.is_empty() {
        let out_ty = exec.schema().to_vec();
        exec = PhysExec::Filter(FilterExec::new(Box::new(exec), pred, out_ty));
      } else {
        exec = self.wrap_correlated_filter(exec, pred, corr_li);
      }
    }
    Ok(exec)
  }

  /// Lowers a join whose right input is a correlated `LATERAL` subplan.
  ///
  /// The subplan is rebuilt for every left row against a shared slot cell that
  /// receives the outer row, so `Slot::OuterRef` resolves to that row.
  fn build_lateral_join(&mut self, join: JoinNode, right: PlanId, depth: u16) -> Result<PhysExec> {
    if depth > 1 {
      return Err(Error::Unsupported("nested LATERAL binding"));
    }
    let kind = match join.kind {
      AstJoinKind::Inner => JoinKind::Inner,
      AstJoinKind::Left => JoinKind::Left,
      AstJoinKind::Cross => JoinKind::Cross,
      AstJoinKind::Right | AstJoinKind::Full => {
        return Err(Error::Unsupported(
          "LATERAL on the nullable side of an outer join",
        ));
      }
    };
    let left = self.build(join.left)?;
    let mut out_ty = left.schema().to_vec();
    // Build once to learn the right-side schema; this template is discarded.
    let template = self.build(right)?;
    let right_width = template.schema().len();
    out_ty.extend_from_slice(template.schema());
    let outer: OuterRowCell = Rc::new(RefCell::new(Vec::new()));
    let plan = Rc::clone(&self.plan);
    let leaf = Rc::clone(&self.leaf);
    let builder_outer = Rc::clone(&outer);
    let on = join.on;
    let param_li = self.param_li.clone();
    let sys_host = self.sys_host.clone();
    let cte_state = self.cte_state.clone();
    let sequence_state = self.sequence_state.clone();
    let spill = SpillCfg {
      dir: self.spill_dir.clone(),
      work_mem: self.spill_work_mem,
      dag_stat: self.dag_stat.clone(),
    };
    let factory: LateralFactory = Box::new(move || {
      let mut compiler = Compiler::<D, P, L>::with_outer(
        Rc::clone(&plan),
        Rc::clone(&leaf),
        Rc::clone(&builder_outer),
        SharedCfg {
          param_li: param_li.clone(),
          sys_host: sys_host.clone(),
          cte_state: cte_state.clone(),
          spill: spill.clone(),
          sequence_state: sequence_state.clone(),
        },
      );
      let child = compiler.build(right)?;
      let child = compiler.wrap_subquery(right, child)?;
      let pred = on.map(|expr| compiler.pred(expr));
      Ok((Box::new(child), pred))
    });
    Ok(PhysExec::LateralJoin(Box::new(LateralJoinExec::new(
      Box::new(left),
      factory,
      outer,
      kind,
      out_ty,
      right_width,
    ))))
  }

  /// Lowers a recursive CTE to work-table iteration.
  fn build_recursive(
    &mut self,
    seed: PlanId,
    step: PlanId,
    all: bool,
    id: PlanId,
  ) -> Result<PhysExec> {
    let seed = self.build(seed)?;
    let out_ty = seed.schema().to_vec();
    let delta = Rc::new(RefCell::new(Vec::new()));
    let plan = Rc::clone(&self.plan);
    let leaf = Rc::clone(&self.leaf);
    let step_delta = Rc::clone(&delta);
    let step_ty = out_ty.clone();
    let param_li = self.param_li.clone();
    let sys_host = self.sys_host.clone();
    let cte_state = self.cte_state.clone();
    let sequence_state = self.sequence_state.clone();
    let spill = SpillCfg {
      dir: self.spill_dir.clone(),
      work_mem: self.spill_work_mem,
      dag_stat: self.dag_stat.clone(),
    };
    let factory: RecursiveFactory = Box::new(move || {
      let mut compiler = Compiler::<D, P, L>::with_recursive(
        Rc::clone(&plan),
        Rc::clone(&leaf),
        Rc::clone(&step_delta),
        id,
        step_ty.clone(),
        SharedCfg {
          param_li: param_li.clone(),
          sys_host: sys_host.clone(),
          cte_state: cte_state.clone(),
          spill: spill.clone(),
          sequence_state: sequence_state.clone(),
        },
      );
      compiler.cte_state = cte_state.clone();
      compiler.sys_host = sys_host.clone();
      let child = compiler.build(step)?;
      compiler.wrap_subquery(step, child).map(Box::new)
    });
    Ok(PhysExec::RecursiveCte(Box::new(RecursiveCteExec::new(
      Box::new(seed),
      factory,
      all,
      out_ty,
      delta,
    ))))
  }

  fn build_join(&mut self, join: JoinNode) -> Result<PhysExec> {
    if matches!(join.kind, AstJoinKind::Inner | AstJoinKind::Cross) {
      return self.build_join_with_filter(join, Vec::new());
    }
    if let Some(PlanNode::Lateral { input, depth }) = self.plan.node(join.right).cloned() {
      return self.build_lateral_join(join, input, depth);
    }
    let left = self.build(join.left)?;
    let right = self.build(join.right)?;
    let mut out_ty = left.schema().to_vec();
    out_ty.extend_from_slice(right.schema());
    let kind = match join.kind {
      AstJoinKind::Inner => JoinKind::Inner,
      AstJoinKind::Left => JoinKind::Left,
      AstJoinKind::Right => JoinKind::Right,
      AstJoinKind::Full => JoinKind::Full,
      AstJoinKind::Cross => JoinKind::Cross,
    };
    let ((build_key_li, probe_key_li), residual_li) = match join.on {
      Some(expr) => self.equi_key_li(&[expr], left.schema().len())?,
      None => ((Vec::new(), Vec::new()), Vec::new()),
    };
    let mut exec = HashJoinExec::new(
      Box::new(right),
      Box::new(left),
      build_key_li,
      probe_key_li,
      kind,
      out_ty,
    )
    .with_work_mem(self.spill_budget(HASH_JOIN_WORK_MEM))
    .with_spill(self.spill_manager(HASH_JOIN_WORK_MEM))
    .with_probe_spill(self.spill_manager(HASH_JOIN_WORK_MEM));
    // The residual conjuncts are evaluated on `left || right`, the layout the
    // binder used for the `ON` expression.
    if !residual_li.is_empty() {
      let pred_li = residual_li.iter().map(|expr| self.pred(*expr)).collect();
      exec = exec.with_residual(Predicate::And(pred_li));
    }
    Ok(PhysExec::HashJoin(Box::new(exec)))
  }

  /// Builds an inner or cross join with an enclosing `WHERE` filter folded in,
  /// pushing left-only conjuncts down and promoting equi-join conjuncts into
  /// hash keys.
  fn build_join_with_filter(
    &mut self,
    join: JoinNode,
    mut extra_pred_li: Vec<ExprId>,
  ) -> Result<PhysExec> {
    if let Some(PlanNode::Lateral { input, depth }) = self.plan.node(join.right).cloned() {
      let mut exec = self.build_lateral_join(join, input, depth)?;
      if !extra_pred_li.is_empty() {
        let out_ty = exec.schema().to_vec();
        let pred_li = extra_pred_li
          .into_iter()
          .map(|expr| self.pred(expr))
          .collect();
        exec = PhysExec::Filter(FilterExec::new(
          Box::new(exec),
          Predicate::And(pred_li),
          out_ty,
        ));
      }
      return Ok(exec);
    }
    if let Some(on) = join.on {
      extra_pred_li.push(on);
    }
    let mut conjunct_li = Vec::new();
    {
      let plan_ref = PlanIr::as_ref(&self.plan);
      let mut stack = extra_pred_li;
      while let Some(id) = stack.pop() {
        match plan_ref.expr.node(id) {
          Some(ExprNode::And(left, right)) => {
            stack.push(*right);
            stack.push(*left);
          }
          Some(_) => conjunct_li.push(id),
          None => return Err(Error::Invalid("join predicate is out of range")),
        }
      }
    }

    let (left, join_conjunct_li) = if let Some(left_len) = self.plan_width(join.left)
      && let Some(PlanNode::Join(left_join)) = self.plan.node(join.left).cloned()
      && matches!(left_join.kind, AstJoinKind::Inner | AstJoinKind::Cross)
      && !matches!(
        self.plan.node(left_join.right),
        Some(PlanNode::Lateral { .. })
      ) {
      let (left_only_li, rest_li) = self.partition_left_conjunct_li(&conjunct_li, left_len);
      (
        self.build_join_with_filter(left_join, left_only_li)?,
        rest_li,
      )
    } else {
      let child = self.build(join.left)?;
      let left_len = child.schema().len();
      let (left_only_li, rest_li) = self.partition_left_conjunct_li(&conjunct_li, left_len);
      let left = if left_only_li.is_empty() {
        child
      } else {
        let out_ty = child.schema().to_vec();
        let pred_li = left_only_li
          .into_iter()
          .map(|expr| self.pred(expr))
          .collect();
        PhysExec::Filter(FilterExec::new(
          Box::new(child),
          Predicate::And(pred_li),
          out_ty,
        ))
      };
      (left, rest_li)
    };

    let mut right = self.build(join.right)?;
    let left_len = left.schema().len();
    let (right_only_li, join_conjunct_li) =
      self.partition_right_conjunct_li(&join_conjunct_li, left_len);
    if !is_plain_unbounded_scan(&left)
      && as_pk_lookup_target(&right).is_some()
      && let Some(pk_join) = self.try_build_pk_lookup_join(PkLookupBuildReq {
        inner: &right,
        inner_offset: left_len,
        outer_offset: 0,
        inner_only_li: &right_only_li,
        join_conjunct_li: &join_conjunct_li,
        swap_output: false,
        out_ty: combined_out_ty(&left, &right),
      })?
    {
      return finish_pk_lookup_join(left, right, pk_join);
    }
    if !right_only_li.is_empty() {
      let out_ty = right.schema().to_vec();
      let pred_li = right_only_li
        .iter()
        .map(|expr| Predicate::col_offset(self.expr(*expr), left_len))
        .collect();
      right = PhysExec::Filter(FilterExec::new(
        Box::new(right),
        Predicate::And(pred_li),
        out_ty,
      ));
    }
    if as_pk_lookup_target(&left).is_some()
      && !is_plain_unbounded_scan(&right)
      && let Some(pk_join) = self.try_build_pk_lookup_join(PkLookupBuildReq {
        inner: &left,
        inner_offset: 0,
        outer_offset: left_len,
        inner_only_li: &[],
        join_conjunct_li: &join_conjunct_li,
        swap_output: true,
        out_ty: combined_out_ty(&left, &right),
      })?
    {
      return finish_pk_lookup_join(right, left, pk_join);
    }
    let mut out_ty = left.schema().to_vec();
    out_ty.extend_from_slice(right.schema());
    let ((build_key_li, probe_key_li), residual_li) =
      self.equi_key_li(&join_conjunct_li, left_len)?;
    let kind = if !build_key_li.is_empty() || !residual_li.is_empty() {
      JoinKind::Inner
    } else {
      match join.kind {
        AstJoinKind::Inner => JoinKind::Inner,
        AstJoinKind::Cross => JoinKind::Cross,
        _ => JoinKind::Inner,
      }
    };
    let mut exec = HashJoinExec::new(
      Box::new(right),
      Box::new(left),
      build_key_li,
      probe_key_li,
      kind,
      out_ty,
    )
    .with_work_mem(self.spill_budget(HASH_JOIN_WORK_MEM))
    .with_spill(self.spill_manager(HASH_JOIN_WORK_MEM))
    .with_probe_spill(self.spill_manager(HASH_JOIN_WORK_MEM));
    if !residual_li.is_empty() {
      let pred_li = residual_li.iter().map(|expr| self.pred(*expr)).collect();
      exec = exec.with_residual(Predicate::And(pred_li));
    }
    Ok(PhysExec::HashJoin(Box::new(exec)))
  }

  fn partition_left_conjunct_li(
    &self,
    conjunct_li: &[ExprId],
    left_len: usize,
  ) -> (Vec<ExprId>, Vec<ExprId>) {
    let plan_ref = PlanIr::as_ref(&self.plan);
    let mut left_only_li = Vec::new();
    let mut rest_li = Vec::new();
    for &expr in conjunct_li {
      let uses_right = walk_expr_slot(&plan_ref, expr, |col| (col as usize) >= left_len, |_| false);
      if !uses_right && self.correlated_subquery_li(&[expr]).is_empty() {
        left_only_li.push(expr);
      } else {
        rest_li.push(expr);
      }
    }
    (left_only_li, rest_li)
  }

  fn partition_right_conjunct_li(
    &self,
    conjunct_li: &[ExprId],
    left_len: usize,
  ) -> (Vec<ExprId>, Vec<ExprId>) {
    let plan_ref = PlanIr::as_ref(&self.plan);
    let mut right_only_li = Vec::new();
    let mut rest_li = Vec::new();
    for &expr in conjunct_li {
      let uses_left = walk_expr_slot(&plan_ref, expr, |col| (col as usize) < left_len, |_| false);
      let uses_right = walk_expr_slot(&plan_ref, expr, |col| (col as usize) >= left_len, |_| false);
      if !uses_left && uses_right && self.correlated_subquery_li(&[expr]).is_empty() {
        right_only_li.push(expr);
      } else {
        rest_li.push(expr);
      }
    }
    (right_only_li, rest_li)
  }

  fn try_build_pk_lookup_join(&self, req: PkLookupBuildReq<'_>) -> Result<Option<PkLookupJoinCfg>> {
    let Some(table_scan) = as_pk_lookup_target(req.inner) else {
      return Ok(None);
    };
    let Some(meta) = table_scan.single_meta() else {
      return Ok(None);
    };
    let Some(pk_col_li) = pk_col_li(meta) else {
      return Ok(None);
    };
    let inner_proj = table_scan.projection();
    let inner_width = inner_proj.len();
    let mut pk_slot_li: Vec<usize> = Vec::with_capacity(pk_col_li.len());
    for &pk_cid in pk_col_li {
      let Some(slot_pos) = inner_proj.iter().position(|cid| *cid == pk_cid) else {
        return Ok(None);
      };
      pk_slot_li.push(slot_pos);
    }
    if pk_slot_li.is_empty() {
      return Ok(None);
    }

    let plan_ref = PlanIr::as_ref(&self.plan);
    let slot_val = SlotValue {
      param_li: self.param_li.clone(),
      ..SlotValue::default()
    };
    let outer_range = if req.swap_output {
      req.outer_offset..usize::MAX
    } else {
      0..req.inner_offset
    };
    let inner_end = req.inner_offset.saturating_add(inner_width);
    let mut source_li: Vec<Option<PkKeySource>> = vec![None; pk_col_li.len()];

    for &pred_expr in req.inner_only_li.iter().chain(req.join_conjunct_li.iter()) {
      let Some(ExprNode::Binary {
        op: BinaryOp::Eq,
        left,
        right,
      }) = plan_ref.expr.node(pred_expr)
      else {
        continue;
      };
      let side_li = [(*left, *right), (*right, *left)];
      for (lhs, rhs) in side_li {
        let Some(inner_joint_slot) = unwrap_same_family_slot(&plan_ref, lhs) else {
          continue;
        };
        if inner_joint_slot < req.inner_offset || inner_joint_slot >= inner_end {
          continue;
        }
        let local_slot = inner_joint_slot - req.inner_offset;
        let Some(&inner_cid) = inner_proj.get(local_slot) else {
          continue;
        };
        let Some(pk_idx) = pk_col_li.iter().position(|cid| *cid == inner_cid) else {
          continue;
        };
        if let Some(other_joint_slot) = unwrap_same_family_slot(&plan_ref, rhs)
          && outer_range.contains(&other_joint_slot)
        {
          let outer_slot = other_joint_slot - req.outer_offset;
          source_li[pk_idx] = Some(PkKeySource::OuterCol(outer_slot));
          break;
        }
        if !walk_expr_slot(&plan_ref, rhs, |_| true, |_| false)
          && let Ok(val) = eval_expr_env(&plan_ref, rhs, &[], &slot_val, self.env())
          && !val.is_null()
        {
          source_li[pk_idx].get_or_insert(PkKeySource::Const(val));
          break;
        }
      }
    }

    let mut pk_source_li = Vec::with_capacity(pk_col_li.len());
    let mut has_outer = false;
    for src_opt in source_li {
      let Some(src) = src_opt else {
        return Ok(None);
      };
      if matches!(src, PkKeySource::OuterCol(_)) {
        has_outer = true;
      }
      pk_source_li.push(src);
    }
    if !has_outer {
      return Ok(None);
    }

    let inner_right_residual = if req.inner_only_li.is_empty() {
      None
    } else {
      let li = req
        .inner_only_li
        .iter()
        .map(|expr| Predicate::col_offset(self.expr(*expr), req.inner_offset))
        .collect();
      Some(Predicate::And(li))
    };
    let join_residual = if req.join_conjunct_li.is_empty() {
      None
    } else {
      let li = req
        .join_conjunct_li
        .iter()
        .map(|expr| self.pred(*expr))
        .collect();
      Some(Predicate::And(li))
    };

    Ok(Some(PkLookupJoinCfg {
      projection: Vec::new(),
      pk_source_li,
      inner_scan_residual: None,
      inner_right_residual,
      join_residual,
      swap_output: req.swap_output,
      out_ty: req.out_ty,
    }))
  }

  fn plan_width(&self, id: PlanId) -> Option<usize> {
    if let Some(hierarchy) = self.plan.hierarchy_of(id) {
      return Some(hierarchy.out_width());
    }
    if let Some(sequence) = self.plan.sequence_of(id) {
      return self
        .plan_width(sequence.input)
        .map(|width| width.saturating_add(sequence.width()));
    }
    let node = self.plan.node(id)?;
    match node {
      PlanNode::SingleRow => Some(0),
      PlanNode::Scan(scan) => {
        Some((scan.col_li.end - scan.col_li.start) as usize + scan.sys_col_li.len())
      }
      PlanNode::IndexScan(scan) => Some((scan.col_li.end - scan.col_li.start) as usize),
      PlanNode::Values(node) => Some(node.col_len as usize),
      PlanNode::TableFunc(tf) => Some(tf.col_len as usize),
      PlanNode::Filter { input, .. }
      | PlanNode::Limit { input, .. }
      | PlanNode::Distinct { input, .. }
      | PlanNode::Sort { input, .. }
      | PlanNode::Lateral { input, .. }
      | PlanNode::CteRef(input) => self.plan_width(*input),
      PlanNode::Project { item_li, .. } => Some((item_li.end - item_li.start) as usize),
      PlanNode::Aggregate(agg) => Some(
        (agg.group_li.end - agg.group_li.start) as usize
          + (agg.agg_li.end - agg.agg_li.start) as usize,
      ),
      PlanNode::Window(win) => {
        Some(win.input_col_len as usize + (win.window_li.end - win.window_li.start) as usize)
      }
      PlanNode::Join(join) => Some(self.plan_width(join.left)? + self.plan_width(join.right)?),
      PlanNode::SetOp { left, .. } => self.plan_width(*left),
      PlanNode::ViewScan(_)
      | PlanNode::SysViewScan(_)
      | PlanNode::Insert(_)
      | PlanNode::Update(_)
      | PlanNode::Delete(_)
      | PlanNode::Merge(_)
      | PlanNode::Copy(_)
      | PlanNode::Ddl(_)
      | PlanNode::Explain(_) => None,
    }
  }

  /// Splits conjunctive `ON` predicates into hash keys and residual filters.
  ///
  /// An equality between columns of the two inputs becomes a hash key; every
  /// other conjunct, including an equality that does not span both sides, is
  /// returned as a residual predicate rather than rejected.
  fn equi_key_li(
    &self,
    root_li: &[anydb_expr::ExprId],
    left_len: usize,
  ) -> Result<(KeyPairLi, Vec<anydb_expr::ExprId>)> {
    let plan_ref = PlanIr::as_ref(&self.plan);
    let mut build_key_li = Vec::new();
    let mut probe_key_li = Vec::new();
    let mut residual_li = Vec::new();
    let mut stack: Vec<ExprId> = root_li.iter().rev().copied().collect();
    while let Some(id) = stack.pop() {
      let node = plan_ref
        .expr
        .node(id)
        .ok_or(Error::Invalid("join predicate is out of range"))?;
      match node {
        ExprNode::And(left, right) => {
          stack.push(*right);
          stack.push(*left);
        }
        ExprNode::Binary {
          op: BinaryOp::Eq,
          left,
          right,
        } => match (column_of(&plan_ref, *left), column_of(&plan_ref, *right)) {
          (Some(left_col), Some(right_col)) => match (left_col < left_len, right_col < left_len) {
            (true, false) => {
              probe_key_li.push(ScalarExpr::Col(left_col));
              build_key_li.push(ScalarExpr::Col(right_col - left_len));
            }
            (false, true) => {
              probe_key_li.push(ScalarExpr::Col(right_col));
              build_key_li.push(ScalarExpr::Col(left_col - left_len));
            }
            _ => residual_li.push(id),
          },
          _ => residual_li.push(id),
        },
        _ => residual_li.push(id),
      }
    }
    Ok(((build_key_li, probe_key_li), residual_li))
  }

  fn window_func(
    &self,
    item: WindowItem,
    lane: &Option<LaneInfo>,
  ) -> Result<(WindowFuncSpec, SqlType)> {
    match item.func {
      WindowFunc::RowNumber => Ok((WindowFuncSpec::RowNumber, SqlType::Int8)),
      WindowFunc::Rank => Ok((WindowFuncSpec::Rank, SqlType::Int8)),
      WindowFunc::DenseRank => Ok((WindowFuncSpec::DenseRank, SqlType::Int8)),
      WindowFunc::PercentRank => Ok((WindowFuncSpec::PercentRank, SqlType::Float8)),
      WindowFunc::CumeDist => Ok((WindowFuncSpec::CumeDist, SqlType::Float8)),
      WindowFunc::Ntile => {
        let arg = item
          .arg
          .ok_or(Error::Invalid("ntile requires an argument"))?;
        let raw = self.int_const(arg)?;
        if raw <= 0 {
          return Err(Error::InvalidArgument(
            "argument of ntile must be greater than zero",
          ));
        }
        let bucket = u32::try_from(raw).unwrap_or(u32::MAX);
        Ok((WindowFuncSpec::Ntile(bucket), SqlType::Int8))
      }
      WindowFunc::Lag | WindowFunc::Lead => {
        let arg_expr = item
          .arg
          .ok_or(Error::Invalid("lag/lead requires an argument"))?;
        let arg = column_of(&PlanIr::as_ref(&self.plan), arg_expr)
          .ok_or(Error::Unsupported("lag/lead over a non-column"))?;
        let offset = self.offset_value(item.offset, true)?;
        let default = match item.default {
          Some(expr) => {
            let slot = SlotValue {
              param_li: self.param_li.clone(),
              ..SlotValue::default()
            };
            Some(eval_expr_env(
              &PlanIr::as_ref(&self.plan),
              expr,
              &[],
              &slot,
              self.env(),
            )?)
          }
          None => None,
        };
        let ty = self.plan.as_ref().expr_ty(arg_expr).sql_type;
        let spec = if item.func == WindowFunc::Lag {
          WindowFuncSpec::Lag {
            arg,
            offset,
            default,
          }
        } else {
          WindowFuncSpec::Lead {
            arg,
            offset,
            default,
          }
        };
        Ok((spec, ty))
      }
      WindowFunc::Aggregate(func) => {
        let ty = match item.arg {
          Some(arg) => agg_out_ty(func, Some(self.plan.as_ref().expr_ty(arg).sql_type)),
          None => agg_out_ty(func, None),
        };
        if let Some(arg) = item.arg
          && let Some(second) = item.offset
        {
          Ok((
            WindowFuncSpec::AggregatePairExpr(
              func,
              self.window_arg(arg, lane),
              self.window_arg(second, lane),
            ),
            ty,
          ))
        } else if let Some(arg) = item.arg
          && let Some(col) = column_of(&PlanIr::as_ref(&self.plan), arg)
        {
          Ok((WindowFuncSpec::Aggregate(func, col), ty))
        } else {
          Ok((
            WindowFuncSpec::AggregateExpr(func, item.arg.map(|expr| self.window_arg(expr, lane))),
            ty,
          ))
        }
      }
    }
  }

  /// Binds one window argument, reading aggregate results from input columns
  /// when the window sits above an aggregate.
  fn window_arg(&self, expr: ExprId, lane: &Option<LaneInfo>) -> ScalarExpr {
    let bound = self.expr(expr);
    match lane {
      Some((lane, base, index_li)) => {
        ScalarExpr::lane_bound(bound, *lane, *base, index_li.clone())
      }
      None => bound,
    }
  }

  fn frame_spec(&self, frame: Option<WindowFrame>) -> Result<Option<FrameSpec>> {
    let Some(frame) = frame else {
      return Ok(None);
    };
    let spec = FrameSpec {
      unit: frame.unit,
      start: self.frame_bound(frame.start)?,
      end: frame.end.map(|bound| self.frame_bound(bound)).transpose()?,
      exclusion: frame.exclusion,
    };
    validate_frame(spec)?;
    Ok(Some(spec))
  }
}
