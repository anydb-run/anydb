type CleanScanBuild<B> = (PhysExec<B>, Option<PkScanPart<B>>);

impl<D: SqlDialect, P: SysViewHostSpi, L, B: KvClient> Compiler<D, P, L, B>
where
  L: LeafBuilder<B>,
{
  /// Builds the per-row correlated plan set of one DML statement.
  ///
  /// The subquery references are collected from `id` and its clauses and the
  /// result is attached through `with_correlated` on the DML executor. A
  /// statement without a correlated DML subquery returns `None`.
  pub fn build_dml_correlated(&mut self, id: PlanId) -> Result<Option<DmlCorrelatedSubquery<B>>> {
    let corr_li = {
      let plan_ref = PlanIr::as_ref(&self.plan);
      dml_correlated_subquery_li(&plan_ref, id)
    };
    if corr_li.is_empty() {
      return Ok(None);
    }
    let (plan_li, outer) = self.build_correlated_plan_li(&dedupe_subquery_li(corr_li))?;
    Ok(Some(DmlCorrelatedSubquery::new(
      plan_li,
      outer,
      Rc::clone(&self.subquery_shared),
    )))
  }

  fn build_correlated_plan_li(
    &mut self,
    corr_li: &[SubqueryRef],
  ) -> Result<CorrelatedPlanBuild<B>> {
    let outer: OuterRowCell = Rc::new(RefCell::new(Vec::new()));
    let mut plan_li = Vec::with_capacity(corr_li.len());
    for reference in corr_li {
      if !self.correlated_set.contains(&reference.plan) {
        self.correlated_set.insert(reference.plan);
      }
      let mode = match self.try_build_decorrelated(reference, &outer) {
        Ok(Some(mode)) => mode,
        _ => {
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
          let sub_plan_id = reference.plan;
          let child = compiler.build(sub_plan_id)?;
          let child = compiler.wrap_subquery(sub_plan_id, child)?;
          CorrelatedExecMode::PerRow(Box::new(child))
        }
      };
      let left_li: Vec<ScalarExpr> = self
        .plan
        .expr_arg_li
        .get(reference.left_li.start as usize..reference.left_li.end as usize)
        .map(|slice| slice.iter().map(|&expr| self.expr(expr)).collect())
        .unwrap_or_default();
      let cacheable = matches!(
        (&mode, reference.kind),
        (
          CorrelatedExecMode::PerRow(_),
          SubqueryKind::Scalar | SubqueryKind::Exists | SubqueryKind::Array
        )
      ) && !plan_uses_outer(&PlanIr::as_ref(&self.plan), reference.plan);
      plan_li.push(CorrelatedSubqueryPlan {
        kind: reference.kind,
        left_li,
        elem_ty: reference.elem_ty,
        mode,
        index: reference.plan.index(),
        cacheable,
        cached: None,
      });
    }
    Ok((plan_li, outer))
  }

  fn outer_key_expr(&self, expr: ExprId, outer: &OuterRowCell) -> OuterKeyExpr {
    let plan_ref = PlanIr::as_ref(&self.plan);
    if let Some(ExprNode::Param(slot)) = plan_ref.expr.node(expr)
      && let Some(Slot::OuterRef(reference)) = plan_ref.slot_li.get(*slot as usize)
      && reference.depth == 1
    {
      return OuterKeyExpr::Col(reference.col_slot as usize);
    }
    let subquery_shared =
      expr_has_subquery(&plan_ref, expr).then(|| Rc::clone(&self.subquery_shared));
    let slot = SlotValue {
      param_li: self.param_li.clone(),
      scratch: Some(Rc::clone(&self.scratch)),
      plan_seq: self.plan_seq,
      subquery_shared,
      outer_shared: Some(Rc::clone(outer)),
      ..SlotValue::default()
    };
    OuterKeyExpr::Expr(ScalarExpr::Bound(Box::new(BoundScalar {
      plan: Rc::clone(&self.plan),
      expr,
      slot: Rc::new(slot),
    })))
  }

  fn build_decorrelated_inner(
    &mut self,
    filter_root: PlanId,
    outer: &OuterRowCell,
  ) -> Result<Option<DecorrelatedInner<B>>> {
    let Some((inner, inner_key_li, outer_key_li, ..)) =
      self.build_decorrelated_inner_with_ty(filter_root, outer, false, false)?
    else {
      return Ok(None);
    };
    Ok(Some((inner, inner_key_li, outer_key_li)))
  }

  /// Builds one scan leaf whose filter carries only the inner-local conjuncts.
  ///
  /// The returned plan keeps those conjuncts on the scan node so the leaf
  /// applies the same pushdown decision as an ordinary scan, while correlated
  /// keys and residual predicates stay outside it. When more than one local
  /// conjunct remains, a fresh conjunction is appended to a cloned plan and
  /// the leaf is told to resolve residuals against that clone.
  fn build_clean_scan_with_filter(
    &mut self,
    scan_id: PlanId,
    local_pred_li: &[ExprId],
    want_pk_part: bool,
  ) -> Result<CleanScanBuild<B>> {
    let mut clean_plan = self.plan.as_ref().clone();
    let filter = match local_pred_li {
      [] => None,
      [single] => Some(*single),
      [first, rest @ ..] => {
        let mut acc = *first;
        for &pred in rest {
          let mut ty = clean_plan.expr_ty(acc);
          ty.nullable = ty.nullable || clean_plan.expr_ty(pred).nullable;
          acc = clean_plan.push_expr(ExprNode::And(acc, pred), ty)?;
        }
        Some(acc)
      }
    };
    match clean_plan.node_mut(scan_id) {
      Some(PlanNode::Scan(scan)) => scan.filter = filter,
      Some(PlanNode::IndexScan(scan)) => scan.filter = filter,
      _ => return Err(Error::Invalid("decorrelated inner leaf is not a scan")),
    }
    let extended = clean_plan.expr_node_li.len() > self.plan.expr_node_li.len();
    let clean_rc = Rc::new(clean_plan);
    let clean_ref = PlanIr::as_ref(&clean_rc);
    let (built, pk_part) = if extended {
      let orig = Rc::clone(&self.plan);
      let mut leaf = self.leaf.borrow_mut();
      leaf.sync_plan(&clean_rc);
      let built = leaf.build_leaf(&clean_ref, scan_id);
      let pk_part = if want_pk_part {
        leaf.build_pk_scan_part(&clean_ref, scan_id)
      } else {
        Ok(None)
      };
      leaf.sync_plan(&orig);
      drop(leaf);
      (built?, pk_part?)
    } else {
      let mut leaf = self.leaf.borrow_mut();
      let built = leaf.build_leaf(&clean_ref, scan_id)?;
      let pk_part = if want_pk_part {
        leaf.build_pk_scan_part(&clean_ref, scan_id)?
      } else {
        None
      };
      (built, pk_part)
    };
    let built = built
      .map(PhysExec::from)
      .ok_or(Error::Unsupported("plan node needs a storage leaf"))?;
    Ok((built, pk_part))
  }

  fn build_decorrelated_inner_with_ty(
    &mut self,
    filter_root: PlanId,
    outer: &OuterRowCell,
    allow_residual: bool,
    want_pk_part: bool,
  ) -> Result<Option<DecorrelatedInnerTyped<B>>> {
    let plan_rc = Rc::clone(&self.plan);
    let plan_ref = PlanIr::as_ref(&plan_rc);

    if let Some(PlanNode::Project { input, item_li }) = plan_ref.node(filter_root) {
      if self.lane_info(*input).is_some() {
        return Ok(None);
      }
      let Some(item_slice) = plan_ref
        .project_item_li
        .get(item_li.start as usize..item_li.end as usize)
      else {
        return Ok(None);
      };
      let mut proj_expr_li = Vec::with_capacity(item_slice.len());
      let mut out_ty = Vec::with_capacity(item_slice.len());
      for item in item_slice {
        if expr_uses_outer(&plan_ref, item.expr)
          || !self.correlated_subquery_li(&[item.expr]).is_empty()
          || plan_ref.is_set_returning(item.expr)
        {
          return Ok(None);
        }
        let expr = self.project_expr(item.expr);
        if expr.unnest_arg().is_some() {
          return Ok(None);
        }
        proj_expr_li.push(expr);
        out_ty.push(plan_ref.expr_ty(item.expr).sql_type);
      }
      let Some((base_exec, base_inner_key_li, outer_key_li, corr_ty_li, residual, base_probe)) =
        self.build_decorrelated_inner_with_ty(*input, outer, allow_residual, want_pk_part)?
      else {
        return Ok(None);
      };
      let base_width = proj_expr_li.len();
      let identity = item_slice.len() == base_exec.schema().len()
        && item_slice.iter().enumerate().all(|(idx, item)| {
          matches!(plan_ref.expr.node(item.expr), Some(ExprNode::Column(col)) if *col as usize == idx)
        });
      if residual.is_some() && !identity {
        return Ok(None);
      }
      let inner_key_li: Vec<ScalarExpr> = (0..base_inner_key_li.len())
        .map(|idx| ScalarExpr::Col(base_width + idx))
        .collect();
      proj_expr_li.extend(base_inner_key_li);
      out_ty.extend_from_slice(&corr_ty_li);
      let proj = PhysExec::<B>::Project(ProjectExec::new(base_exec, proj_expr_li, out_ty));
      return Ok(Some((
        Box::new(proj),
        inner_key_li,
        outer_key_li,
        corr_ty_li,
        residual,
        identity.then_some(base_probe).flatten(),
      )));
    }

    let mut cur = filter_root;
    let mut filter_pred_li = Vec::new();
    while let Some(PlanNode::Filter { input, pred }) = plan_ref.node(cur) {
      filter_pred_li.push(*pred);
      cur = *input;
    }
    let mut scan_had_filter = false;
    if filter_pred_li.is_empty() {
      match plan_ref.node(cur) {
        Some(PlanNode::Scan(scan)) if scan.filter.is_some() => {
          if let Some(pred) = scan.filter {
            filter_pred_li.push(pred);
            scan_had_filter = true;
          }
        }
        Some(PlanNode::IndexScan(scan)) if scan.filter.is_some() => {
          if let Some(pred) = scan.filter {
            filter_pred_li.push(pred);
            scan_had_filter = true;
          }
        }
        _ => {}
      }
    }
    if filter_pred_li.is_empty() || (!scan_had_filter && plan_uses_outer(&plan_ref, cur)) {
      return Ok(None);
    }
    let mut stack = filter_pred_li;
    let mut conjunct_li = Vec::new();
    while let Some(id) = stack.pop() {
      match plan_ref.expr.node(id) {
        Some(ExprNode::And(left, right)) => {
          stack.push(*right);
          stack.push(*left);
        }
        Some(_) => conjunct_li.push(id),
        None => return Ok(None),
      }
    }
    let mut corr_pair_li = Vec::new();
    let mut residual_li = Vec::new();
    let mut local_pred_li = Vec::new();
    for expr in conjunct_li {
      if !self.correlated_subquery_li(&[expr]).is_empty() {
        return Ok(None);
      }
      if !expr_uses_outer(&plan_ref, expr) {
        local_pred_li.push(expr);
        continue;
      }
      let binary = match plan_ref.expr.node(expr) {
        Some(ExprNode::Binary {
          op: BinaryOp::Eq,
          left,
          right,
        }) => Some((*left, *right)),
        _ => None,
      };
      let Some((left, right)) = binary else {
        if allow_residual && expr_reads_inner_col(&plan_ref, expr) {
          residual_li.push(expr);
          continue;
        }
        return Ok(None);
      };
      let left_outer = expr_uses_outer(&plan_ref, left);
      let right_outer = expr_uses_outer(&plan_ref, right);
      let (inner_expr, outer_expr) = if !left_outer
        && right_outer
        && self.correlated_subquery_li(&[left]).is_empty()
        && expr_only_outer_depth1(&plan_ref, right)
      {
        (left, right)
      } else if left_outer
        && !right_outer
        && self.correlated_subquery_li(&[right]).is_empty()
        && expr_only_outer_depth1(&plan_ref, left)
      {
        (right, left)
      } else if allow_residual && expr_reads_inner_col(&plan_ref, expr) {
        residual_li.push(expr);
        continue;
      } else {
        return Ok(None);
      };
      corr_pair_li.push((inner_expr, outer_expr));
    }
    if corr_pair_li.is_empty() {
      return Ok(None);
    }

    let clean_scan = match plan_ref.node(cur) {
      Some(PlanNode::Scan(scan)) => {
        scan_had_filter || (scan.filter.is_none() && !local_pred_li.is_empty())
      }
      Some(PlanNode::IndexScan(scan)) => {
        scan_had_filter || (scan.filter.is_none() && !local_pred_li.is_empty())
      }
      _ => false,
    };
    let mut pk_part = None;
    let inner_exec = if clean_scan {
      let (inner_exec, part) =
        self.build_clean_scan_with_filter(cur, &local_pred_li, want_pk_part)?;
      pk_part = part.filter(|part| {
        let width = part.projection.len();
        !local_pred_li
          .iter()
          .any(|&expr| walk_expr_slot(&plan_ref, expr, |col| col as usize >= width, |_| false))
      });
      inner_exec
    } else if let Some(PlanNode::Join(join)) = plan_ref.node(cur).cloned()
      && matches!(join.kind, AstJoinKind::Inner | AstJoinKind::Cross)
      && !matches!(plan_ref.node(join.right), Some(PlanNode::Lateral { .. }))
      && !local_pred_li.is_empty()
      && self.correlated_subquery_li(&local_pred_li).is_empty()
    {
      self.build_join_with_filter(join, local_pred_li)?
    } else {
      let base = self.build(cur)?;
      let base = self.wrap_subquery(cur, base)?;
      if local_pred_li.is_empty() {
        base
      } else {
        let out_ty = base.schema().to_vec();
        let pred_li = local_pred_li.iter().map(|e| self.pred(*e)).collect();
        PhysExec::<B>::Filter(FilterExec::new(
          Box::new(base),
          Predicate::And(pred_li),
          out_ty,
        ))
      }
    };
    if want_pk_part && pk_part.is_none() && matches!(plan_ref.node(cur), Some(PlanNode::Scan(_))) {
      pk_part = self.leaf.borrow_mut().build_pk_scan_part(&plan_ref, cur)?;
    }

    let mut inner_key_li = Vec::with_capacity(corr_pair_li.len());
    let mut outer_key_li = Vec::with_capacity(corr_pair_li.len());
    let mut corr_ty_li = Vec::with_capacity(corr_pair_li.len());
    for (inner_expr, outer_expr) in corr_pair_li {
      inner_key_li.push(self.expr(inner_expr));
      outer_key_li.push(self.outer_key_expr(outer_expr, outer));
      corr_ty_li.push(plan_ref.expr_ty(inner_expr).sql_type);
    }
    let residual = if residual_li.is_empty() {
      None
    } else {
      let Some(residual) = self.compile_residual_predicate(&residual_li, outer, &inner_exec)?
      else {
        return Ok(None);
      };
      Some(residual)
    };
    let prefix_probe = if want_pk_part {
      pk_part.and_then(|part| {
        let width = part.projection.len();
        if residual.as_ref().is_some_and(|residual| {
          residual
            .payload_li
            .iter()
            .any(|expr| !matches!(expr, ScalarExpr::Col(col) if *col < width))
        }) {
          return None;
        }
        let (outer_li, point_key) =
          self.pk_prefix_probe_plan(&part, &inner_key_li, &outer_key_li)?;
        Some(PkExistsProbe::new(
          part.store,
          part.txn,
          part.projection,
          part.residual,
          outer_li,
          point_key,
        ))
      })
    } else {
      None
    };
    Ok(Some((
      Box::new(inner_exec),
      inner_key_li,
      outer_key_li,
      corr_ty_li,
      residual,
      prefix_probe,
    )))
  }

  /// Recognizes an inner scan whose equality correlation keys cover a leading
  /// primary-key prefix, returning the reordered outer key sources and whether
  /// the full primary key is covered.
  fn pk_prefix_probe_plan(
    &self,
    pk_part: &PkScanPart<B>,
    inner_key_li: &[ScalarExpr],
    outer_key_li: &[OuterKeyExpr],
  ) -> Option<(Vec<OuterKeyExpr>, bool)> {
    let meta = pk_part.store.meta();
    let pk_col_li = pk_col_li(meta)?;
    if inner_key_li.is_empty() || inner_key_li.len() != outer_key_li.len() {
      return None;
    }
    let mut source_li: Vec<Option<OuterKeyExpr>> = vec![None; pk_col_li.len()];
    for (inner_expr, outer_key) in inner_key_li.iter().zip(outer_key_li) {
      let slot = direct_col_slot(inner_expr)?;
      let cid = *pk_part.projection.get(slot)?;
      let pk_idx = pk_col_li.iter().position(|pk| *pk == cid)?;
      if source_li[pk_idx].is_some() {
        return None;
      }
      source_li[pk_idx] = Some(outer_key.clone());
    }
    let prefix_len = source_li
      .iter()
      .position(Option::is_none)
      .unwrap_or(pk_col_li.len());
    if prefix_len == 0 || source_li[prefix_len..].iter().any(Option::is_some) {
      return None;
    }
    let outer_li = source_li
      .into_iter()
      .take(prefix_len)
      .collect::<Option<Vec<_>>>()?;
    Some((outer_li, prefix_len == pk_col_li.len()))
  }

  /// Builds the residual predicate and compact payload for a decorrelated
  /// `EXISTS` whose inner filter has comparisons other than plain equality.
  fn compile_residual_predicate(
    &self,
    residual_li: &[ExprId],
    outer: &OuterRowCell,
    inner_exec: &PhysExec<B>,
  ) -> Result<Option<DecorrelatedResidual>> {
    if residual_li.is_empty() {
      return Ok(None);
    }
    let plan_ref = PlanIr::as_ref(&self.plan);
    let mut columns = Vec::new();
    for &expr in residual_li {
      if !expr_reads_inner_col(&plan_ref, expr) {
        return Ok(None);
      }
      walk_expr_slot(
        &plan_ref,
        expr,
        |col| {
          columns.push(col);
          false
        },
        |_| false,
      );
    }
    columns.sort_unstable();
    columns.dedup();
    let Some(&max_col) = columns.last() else {
      return Ok(None);
    };
    if columns
      .iter()
      .any(|&col| col as usize >= inner_exec.schema().len())
    {
      return Ok(None);
    }
    let mut col_map = vec![0_u32; max_col as usize + 1];
    let mut payload_li = Vec::with_capacity(columns.len());
    for (index, &col) in columns.iter().enumerate() {
      let Ok(payload_idx) = u32::try_from(index) else {
        return Ok(None);
      };
      col_map[col as usize] = payload_idx;
      payload_li.push(ScalarExpr::Col(col as usize));
    }
    let col_map = Rc::new(col_map);
    let mut pred_li = Vec::with_capacity(residual_li.len());
    for &expr in residual_li {
      let slot = SlotValue {
        param_li: self.param_li.clone(),
        scratch: Some(Rc::clone(&self.scratch)),
        plan_seq: self.plan_seq,
        outer_shared: Some(Rc::clone(outer)),
        col_map: Some(Rc::clone(&col_map)),
        ..SlotValue::default()
      };
      pred_li.push(Predicate::Bound(ScalarExpr::Bound(Box::new(BoundScalar {
        plan: Rc::clone(&self.plan),
        expr,
        slot: Rc::new(slot),
      }))));
    }
    let predicate = match pred_li.len() {
      0 => return Ok(None),
      1 => pred_li.remove(0),
      _ => Predicate::And(pred_li),
    };
    Ok(Some(DecorrelatedResidual {
      payload_li,
      predicate,
    }))
  }

  fn build_decorrelated_in(
    &mut self,
    reference: &SubqueryRef,
    outer: &OuterRowCell,
  ) -> Result<Option<CorrelatedExecMode<B>>> {
    let expected_width = if reference.kind == SubqueryKind::In {
      1
    } else {
      reference.left_li.len()
    };
    if expected_width == 0 || reference.left_li.len() != expected_width || expected_width > 64 {
      return Ok(None);
    }
    let plan_rc = Rc::clone(&self.plan);
    let plan_ref = PlanIr::as_ref(&plan_rc);

    if !plan_uses_outer(&plan_ref, reference.plan) {
      let mut compiler = Compiler::<D, P, L, B>::with_outer(
        Rc::clone(&self.plan),
        Rc::clone(&self.leaf),
        Rc::clone(outer),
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
      let child = compiler.build(reference.plan)?;
      let child = compiler.wrap_subquery(reference.plan, child)?;
      if child.schema().len() < expected_width {
        return Ok(None);
      }
      let inner_val_li = (0..expected_width).map(ScalarExpr::Col).collect();
      let spill_schema = child.schema()[..expected_width].to_vec();
      return Ok(Some(CorrelatedExecMode::HashIn(Box::new(DecorrelatedIn {
        inner: Some(Box::new(child)),
        inner_corr_key_li: Vec::new(),
        outer_corr_key_li: Vec::new(),
        inner_val_li,
        spill_schema,
        work_mem: self.spill_budget(IN_WORK_MEM),
        spill: Some(self.spill_manager(IN_WORK_MEM)),
        state: None,
      }))));
    }

    if plan_has_deep_outer(&plan_ref, reference.plan) {
      return Ok(None);
    }

    let mut cur = reference.plan;
    loop {
      match plan_ref.node(cur) {
        Some(PlanNode::Sort { input, key_li }) => {
          let Some(key_slice) = plan_ref
            .sort_key_li
            .get(key_li.start as usize..key_li.end as usize)
          else {
            return Ok(None);
          };
          if !key_slice
            .iter()
            .all(|key| column_of(&plan_ref, key.expr).is_some())
          {
            return Ok(None);
          }
          cur = *input;
        }
        Some(PlanNode::Distinct { input, on_li }) if on_li.start == on_li.end => {
          cur = *input;
        }
        _ => break,
      }
    }

    let mut proj_vals: Option<ProjectedValSpec> = None;
    if let Some(PlanNode::Project { input, item_li }) = plan_ref.node(cur) {
      if self.lane_info(*input).is_some() {
        return Ok(None);
      }
      let Some(item_slice) = plan_ref
        .project_item_li
        .get(item_li.start as usize..item_li.end as usize)
      else {
        return Ok(None);
      };
      if item_slice.len() != expected_width {
        return Ok(None);
      }
      let mut val_expr_li = Vec::with_capacity(expected_width);
      let mut val_ty_li = Vec::with_capacity(expected_width);
      for item in item_slice {
        if expr_uses_outer(&plan_ref, item.expr)
          || !self.correlated_subquery_li(&[item.expr]).is_empty()
          || plan_ref.is_set_returning(item.expr)
        {
          return Ok(None);
        }
        let expr = self.project_expr(item.expr);
        if expr.unnest_arg().is_some() {
          return Ok(None);
        }
        val_expr_li.push(expr);
        val_ty_li.push(plan_ref.expr_ty(item.expr).sql_type);
      }
      proj_vals = Some(ProjectedValSpec {
        expr_li: val_expr_li,
        ty_li: val_ty_li,
      });
      cur = *input;
    }

    let Some((inner, inner_corr_key_li, outer_corr_key_li, mut spill_schema, ..)) =
      self.build_decorrelated_inner_with_ty(cur, outer, false, false)?
    else {
      return Ok(None);
    };
    let (inner_val_li, val_ty_li) = match proj_vals {
      Some(spec) => (spec.expr_li, spec.ty_li),
      None => {
        if inner.schema().len() < expected_width {
          return Ok(None);
        }
        (
          (0..expected_width).map(ScalarExpr::Col).collect(),
          inner.schema()[..expected_width].to_vec(),
        )
      }
    };
    spill_schema.extend(val_ty_li);
    Ok(Some(CorrelatedExecMode::HashIn(Box::new(DecorrelatedIn {
      inner: Some(inner),
      inner_corr_key_li,
      outer_corr_key_li,
      inner_val_li,
      spill_schema,
      work_mem: self.spill_budget(IN_WORK_MEM),
      spill: Some(self.spill_manager(IN_WORK_MEM)),
      state: None,
    }))))
  }

  fn build_decorrelated_quantified(
    &mut self,
    reference: &SubqueryRef,
    outer: &OuterRowCell,
    op_code: i32,
    all: bool,
  ) -> Result<Option<CorrelatedExecMode<B>>> {
    if reference
      .left_li
      .end
      .saturating_sub(reference.left_li.start)
      != 1
    {
      return Ok(None);
    }
    if (op_code == 0 && !all) || (op_code == 1 && all) {
      return self.build_decorrelated_in(reference, outer);
    }
    if !(0..=13).contains(&op_code) {
      return Ok(None);
    }
    let plan_rc = Rc::clone(&self.plan);
    let plan_ref = PlanIr::as_ref(&plan_rc);

    if !plan_uses_outer(&plan_ref, reference.plan) {
      let mut compiler = Compiler::<D, P, L, B>::with_outer(
        Rc::clone(&self.plan),
        Rc::clone(&self.leaf),
        Rc::clone(outer),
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
      let child = compiler.build(reference.plan)?;
      let child = compiler.wrap_subquery(reference.plan, child)?;
      if child.schema().is_empty() {
        return Ok(None);
      }
      return Ok(Some(CorrelatedExecMode::HashQuantified(Box::new(
        DecorrelatedQuantified {
          inner: Some(Box::new(child)),
          inner_corr_key_li: Vec::new(),
          outer_corr_key_li: Vec::new(),
          inner_val: ScalarExpr::Col(0),
          elem_ty: reference.elem_ty,
          op_code,
          all,
          work_mem: self.spill_budget(IN_WORK_MEM),
          state: None,
        },
      ))));
    }

    if plan_has_deep_outer(&plan_ref, reference.plan) {
      return Ok(None);
    }

    let mut cur = reference.plan;
    loop {
      match plan_ref.node(cur) {
        Some(PlanNode::Sort { input, key_li }) => {
          let Some(key_slice) = plan_ref
            .sort_key_li
            .get(key_li.start as usize..key_li.end as usize)
          else {
            return Ok(None);
          };
          if !key_slice
            .iter()
            .all(|key| column_of(&plan_ref, key.expr).is_some())
          {
            return Ok(None);
          }
          cur = *input;
        }
        Some(PlanNode::Distinct { input, on_li }) if on_li.start == on_li.end => {
          cur = *input;
        }
        _ => break,
      }
    }

    let mut proj_val: Option<ScalarExpr> = None;
    if let Some(PlanNode::Project { input, item_li }) = plan_ref.node(cur) {
      if self.lane_info(*input).is_some() {
        return Ok(None);
      }
      let Some(item_slice) = plan_ref
        .project_item_li
        .get(item_li.start as usize..item_li.end as usize)
      else {
        return Ok(None);
      };
      let [item] = item_slice else {
        return Ok(None);
      };
      if expr_uses_outer(&plan_ref, item.expr)
        || !self.correlated_subquery_li(&[item.expr]).is_empty()
        || plan_ref.is_set_returning(item.expr)
      {
        return Ok(None);
      }
      let expr = self.project_expr(item.expr);
      if expr.unnest_arg().is_some() {
        return Ok(None);
      }
      proj_val = Some(expr);
      cur = *input;
    }

    let Some((inner, inner_corr_key_li, outer_corr_key_li, ..)) =
      self.build_decorrelated_inner_with_ty(cur, outer, false, false)?
    else {
      return Ok(None);
    };
    let inner_val = match proj_val {
      Some(expr) => expr,
      None => {
        if inner.schema().is_empty() {
          return Ok(None);
        }
        ScalarExpr::Col(0)
      }
    };
    Ok(Some(CorrelatedExecMode::HashQuantified(Box::new(
      DecorrelatedQuantified {
        inner: Some(inner),
        inner_corr_key_li,
        outer_corr_key_li,
        inner_val,
        elem_ty: reference.elem_ty,
        op_code,
        all,
        work_mem: self.spill_budget(IN_WORK_MEM),
        state: None,
      },
    ))))
  }
}
