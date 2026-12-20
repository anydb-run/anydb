impl<D: SqlDialect, P: SysViewHostSpi, L, B: KvClient> Compiler<D, P, L, B>
where
  L: LeafBuilder<B>,
{
  fn build_window(&mut self, window: WindowNode) -> Result<PhysExec<B>> {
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
      if let Some(frame) = frame {
        // Only an offset `RANGE` frame inspects the ordering types.
        let order_ty_li = if frame.has_range_offset() {
          self.window_order_type_li(item.order_li.start, item.order_li.end)?
        } else {
          Vec::new()
        };
        validate_frame(frame, &order_key_li, &order_ty_li)?;
      }
      let (func, ty) = self.window_func(&item, &lane)?;
      let filter = item
        .filter
        .map(|expr| Predicate::Bound(self.window_arg(expr, &lane)));
      spec_li.push(WindowSpec {
        partition_col_li,
        order_key_li,
        func,
        filter,
        frame,
      });
      result_ty.push(ty);
    }
    let base = window.input_col_len as usize;
    let mut exec = PhysExec::<B>::Window(Box::new(
      WindowExec::new(Box::new(child), spec_li, base, result_ty).with_dialect::<D>(),
    ));
    if let Some(qualify) = window.qualify {
      let pred = self.lane_pred(qualify, SlotLane::Window, base, window_ref_li);
      let corr_li = self.correlated_subquery_li(from_ref(&qualify));
      if corr_li.is_empty() {
        let out_ty = exec.schema().to_vec();
        exec = PhysExec::<B>::Filter(FilterExec::new(Box::new(exec), pred, out_ty));
      } else {
        exec = self.wrap_correlated_filter(exec, pred, corr_li)?;
      }
    }
    Ok(exec)
  }

  /// Lowers a join whose right input is a correlated `LATERAL` subplan.
  ///
  /// The subplan is compiled once against a shared slot cell that receives the
  /// current left row, so `Slot::OuterRef` resolves at evaluation time. Each
  /// iteration only resets the pipeline and replaces the cell contents.
  fn build_lateral_join(&mut self, join: JoinNode, right: PlanId, depth: u16) -> Result<PhysExec<B>> {
    if depth > 1 {
      return Err(Error::Unsupported("nested LATERAL binding"));
    }
    let kind = match join.kind {
      AstJoinKind::Inner => JoinKind::Inner,
      AstJoinKind::Left => JoinKind::Left,
      AstJoinKind::Cross => JoinKind::Cross,
      AstJoinKind::Right
      | AstJoinKind::Full
      | AstJoinKind::Semi
      | AstJoinKind::AntiSemi
      | AstJoinKind::LeftOuterSemi
      | AstJoinKind::AntiLeftOuterSemi => {
        return Err(Error::Unsupported(
          "LATERAL on the nullable side of an outer join",
        ));
      }
    };
    let left = self.build(join.left)?;
    let mut out_ty = left.schema().to_vec();
    let outer: OuterRowCell = Rc::new(RefCell::new(Vec::new()));
    let mut compiler = Compiler::<D, P, L, B>::with_outer(
      Rc::clone(&self.plan),
      Rc::clone(&self.leaf),
      Rc::clone(&outer),
      SharedCfg {
        param_li: self.param_li.clone(),
        sys_host: self.sys_host.clone(),
        effect: self.effect.clone(),
        cte_state: self.cte_state.clone(),
        spill: SpillCfg {
          dir: self.spill_dir.clone(),
          work_mem: self.spill_work_mem,
          dag_stat: self.dag_stat.clone(),
        },
        sequence_state: self.sequence_state.clone(),
      },
    );
    let child = compiler.build(right)?;
    let child = compiler.wrap_subquery(right, child)?;
    let right_width = child.schema().len();
    out_ty.extend_from_slice(child.schema());
    let on = join.on.map(|expr| compiler.pred(expr));
    Ok(PhysExec::<B>::LateralJoin(Box::new(LateralJoinExec::new(
      Box::new(left),
      Box::new(child),
      on,
      outer,
      LateralJoinCfg {
        kind,
        out_ty,
        right_width,
      },
    ))))
  }

  /// Lowers a recursive CTE to work-table iteration.
  fn build_recursive(
    &mut self,
    seed: PlanId,
    step: PlanId,
    all: bool,
    id: PlanId,
  ) -> Result<PhysExec<B>> {
    let seed = self.build(seed)?;
    let out_ty = seed.schema().to_vec();
    let delta = Rc::new(RefCell::new(Vec::new()));
    let mut compiler = Compiler::<D, P, L, B>::with_recursive(
      Rc::clone(&self.plan),
      Rc::clone(&self.leaf),
      Rc::clone(&delta),
      id,
      out_ty.clone(),
      SharedCfg {
        param_li: self.param_li.clone(),
        sys_host: self.sys_host.clone(),
        effect: self.effect.clone(),
        cte_state: self.cte_state.clone(),
        spill: SpillCfg {
          dir: self.spill_dir.clone(),
          work_mem: self.spill_work_mem,
          dag_stat: self.dag_stat.clone(),
        },
        sequence_state: self.sequence_state.clone(),
      },
    );
    let child = compiler.build(step)?;
    let child = compiler.wrap_subquery(step, child)?;
    Ok(PhysExec::<B>::RecursiveCte(Box::new(RecursiveCteExec::new(
      Box::new(seed),
      Box::new(child),
      all,
      out_ty,
      delta,
    ))))
  }

  fn build_join(&mut self, join: JoinNode) -> Result<PhysExec<B>> {
    if matches!(join.kind, AstJoinKind::Inner | AstJoinKind::Cross) {
      return self.build_join_with_filter(join, Vec::new());
    }
    if let Some(PlanNode::Lateral { input, depth }) = self.plan.node(join.right).cloned() {
      return self.build_lateral_join(join, input, depth);
    }
    let left = self.build(join.left)?;
    let right = self.build(join.right)?;
    let mut out_ty = left.schema().to_vec();
    if !join.kind.emits_left_only() && !join.kind.is_outer_semi() {
      out_ty.extend_from_slice(right.schema());
    } else if join.kind.is_outer_semi() {
      out_ty.push(SqlType::Bool);
    }
    // A `LEFT JOIN` whose inner side is a primary-key prefix lookup keeps every
    // unmatched outer row with NULL inner columns. Only this orientation is
    // valid: swapping sides would change which relation is preserved.
    if join.kind == AstJoinKind::Left
      && let Some(on) = join.on
    {
      let plan_ref = PlanIr::as_ref(&self.plan);
      let mut conjunct_li = Vec::new();
      let mut stack = vec![on];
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
      let left_len = left.schema().len();
      if !is_plain_unbounded_scan(&left)
        && as_pk_lookup_target(&right).is_some()
        && let Some(pk_join) = self.try_build_pk_lookup_join(PkLookupBuildReq {
          inner: &right,
          inner_offset: left_len,
          outer_offset: 0,
          inner_only_li: &[],
          join_conjunct_li: &conjunct_li,
          swap_output: false,
          left_join: true,
          out_ty: combined_out_ty(&left, &right),
        })?
      {
        return finish_pk_lookup_join(left, right, pk_join);
      }
    }
    let kind = match join.kind {
      AstJoinKind::Inner => JoinKind::Inner,
      AstJoinKind::Left => JoinKind::Left,
      AstJoinKind::Right => JoinKind::Right,
      AstJoinKind::Full => JoinKind::Full,
      AstJoinKind::Cross => JoinKind::Cross,
      AstJoinKind::Semi => JoinKind::Semi,
      AstJoinKind::AntiSemi => JoinKind::Anti,
      AstJoinKind::LeftOuterSemi | AstJoinKind::AntiLeftOuterSemi => {
        return Err(Error::Unsupported(
          "left outer semi hash join is not implemented",
        ));
      }
    };
    let ((build_key_li, probe_key_li), residual_li) = match join.on {
      Some(expr) => self.equi_key_li(&[expr], left.schema().len())?,
      None => ((Vec::new(), Vec::new()), Vec::new()),
    };
    let semi_opt = matches!(join.kind, AstJoinKind::Semi | AstJoinKind::AntiSemi)
      .then(|| self.try_build_semi_partial_agg(join.right, left.schema(), right.schema(), &build_key_li, &residual_li))
      .transpose()?.flatten();
    let (build_exec, build_keys, residual_pred) = semi_opt.unwrap_or_else(|| (
      Box::new(right), build_key_li,
      (!residual_li.is_empty()).then(|| Predicate::And(residual_li.iter().map(|e| self.pred(*e)).collect())),
    ));
    let mut exec = HashJoinExec::new(build_exec, Box::new(left), build_keys, probe_key_li, kind, out_ty)
      .with_work_mem(self.spill_budget(HASH_JOIN_WORK_MEM))
      .with_spill(self.spill_manager(HASH_JOIN_WORK_MEM))
      .with_probe_spill(self.spill_manager(HASH_JOIN_WORK_MEM));
    if let Some(pred) = residual_pred { exec = exec.with_residual(pred); }
    Ok(PhysExec::<B>::HashJoin(Box::new(exec)))
  }

  /// Builds an inner or cross join with an enclosing `WHERE` filter folded in,
  /// pushing left-only conjuncts down and promoting equi-join conjuncts into
  /// hash keys.
  fn build_join_with_filter(
    &mut self,
    join: JoinNode,
    mut extra_pred_li: Vec<ExprId>,
  ) -> Result<PhysExec<B>> {
    if let Some(PlanNode::Lateral { input, depth }) = self.plan.node(join.right).cloned() {
      let mut exec = self.build_lateral_join(join, input, depth)?;
      if !extra_pred_li.is_empty() {
        let out_ty = exec.schema().to_vec();
        let pred_li = extra_pred_li
          .into_iter()
          .map(|expr| self.pred(expr))
          .collect();
        exec = PhysExec::<B>::Filter(FilterExec::new(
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
        PhysExec::<B>::Filter(FilterExec::new(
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
        left_join: false,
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
      right = PhysExec::<B>::Filter(FilterExec::new(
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
        left_join: false,
        out_ty: combined_out_ty(&left, &right),
      })?
    {
      return finish_pk_lookup_join(right, left, pk_join);
    }
    let mut out_ty = left.schema().to_vec();
    if !join.kind.emits_left_only() && !join.kind.is_outer_semi() {
      out_ty.extend_from_slice(right.schema());
    } else if join.kind.is_outer_semi() {
      out_ty.push(SqlType::Bool);
    }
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
    Ok(PhysExec::<B>::HashJoin(Box::new(exec)))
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

  fn try_build_pk_lookup_join(
    &self,
    req: PkLookupBuildReq<'_, B>,
  ) -> Result<Option<PkLookupJoinCfg>> {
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

    // Only a non-empty prefix of the primary key can drive a range lookup.
    // Missing trailing components select every suffix under the prefix; any
    // source after a gap is not addressable as a contiguous prefix.
    let prefix_len = source_li
      .iter()
      .position(Option::is_none)
      .unwrap_or(source_li.len());
    if prefix_len == 0 || source_li[prefix_len..].iter().any(Option::is_some) {
      return Ok(None);
    }
    let mut pk_source_li = Vec::with_capacity(prefix_len);
    let mut has_outer = false;
    for src_opt in source_li.into_iter().take(prefix_len) {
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
      left_join: req.left_join,
      inner_width,
      out_ty: req.out_ty,
    }))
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
    item: &WindowItem,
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
      WindowFunc::FirstValue | WindowFunc::LastValue => {
        let arg_expr = item
          .arg
          .ok_or(Error::Invalid("first_value/last_value requires an argument"))?;
        let ty = self.plan.as_ref().expr_ty(arg_expr).sql_type;
        let arg = self.window_arg(arg_expr, lane);
        let spec = if item.func == WindowFunc::FirstValue {
          WindowFuncSpec::FirstValue(arg)
        } else {
          WindowFuncSpec::LastValue(arg)
        };
        Ok((spec, ty))
      }
      WindowFunc::NthValue => {
        let arg_expr = item
          .arg
          .ok_or(Error::Invalid("nth_value requires an argument"))?;
        let offset_expr = item
          .offset
          .ok_or(Error::Invalid("nth_value requires an offset"))?;
        let ty = self.plan.as_ref().expr_ty(arg_expr).sql_type;
        Ok((
          WindowFuncSpec::NthValue {
            arg: self.window_arg(arg_expr, lane),
            offset: self.window_arg(offset_expr, lane),
          },
          ty,
        ))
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

  fn window_order_type_li(&self, start: u32, end: u32) -> Result<Vec<SqlType>> {
    let plan_ref = PlanIr::as_ref(&self.plan);
    let key_li = plan_ref
      .sort_key_li
      .get(start as usize..end as usize)
      .ok_or(Error::Invalid("window order range is out of range"))?;
    Ok(
      key_li
        .iter()
        .map(|key| plan_ref.expr_ty(key.expr).sql_type)
        .collect(),
    )
  }

  fn frame_spec(&self, frame: Option<WindowFrame>) -> Result<Option<FrameSpec>> {
    let Some(frame) = frame else {
      return Ok(None);
    };
    Ok(Some(FrameSpec {
      unit: frame.unit,
      start: self.frame_bound(frame.start)?,
      end: frame.end.map(|bound| self.frame_bound(bound)).transpose()?,
      exclusion: frame.exclusion,
    }))
  }
}
