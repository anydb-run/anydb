/// Default memory budget of one window partition.
const WINDOW_WORK_MEM: usize = 64 * 1024 * 1024;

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
      WindowExec::new(Box::new(child), spec_li, base, result_ty)
        .with_dialect::<D>()
        .with_work_mem(self.spill_budget(WINDOW_WORK_MEM))
        .with_spill(self.spill_manager(WINDOW_WORK_MEM)),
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
  fn build_lateral_join(
    &mut self,
    join: JoinNode,
    right: PlanId,
    depth: u16,
  ) -> Result<PhysExec<B>> {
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
        reorder_report: self.reorder_report.clone(),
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
        reorder_report: self.reorder_report.clone(),
      },
    );
    let child = compiler.build(step)?;
    let child = compiler.wrap_subquery(step, child)?;
    Ok(PhysExec::<B>::RecursiveCte(Box::new(
      RecursiveCteExec::new(Box::new(seed), Box::new(child), all, out_ty, delta),
    )))
  }

  /// Whether the planner selected primary-key lookup join for `join_id`.
  fn allow_pk_lookup(&self, join_id: PlanId) -> bool {
    match self.reorder_report.as_deref() {
      Some(report) if report.join_kind_li.contains_key(&join_id) => {
        report.index_join_li.contains(&join_id)
      }
      _ => true,
    }
  }

  /// Unwraps one or more pure `Filter` nodes over a plain `Scan` for PK lookup.
  ///
  /// Returns `(scan_id, filter_pred_li)` ordered bottom-up so evaluation order
  /// matches the original stacked `FilterExec` pipeline.
  fn unwrap_pk_lookup_filter_scan(&self, mut id: PlanId) -> Option<(PlanId, Vec<ExprId>)> {
    let plan_ref = PlanIr::as_ref(&self.plan);
    let mut filter_pred_li = Vec::new();
    let mut steps = 0usize;
    while steps < self.plan.node_li.len() {
      steps = steps.saturating_add(1);
      if self.plan.cte_of(id).is_some_and(|cte| cte.materialized)
        || self.plan.hierarchy_of(id).is_some()
        || self.plan.sequence_of(id).is_some()
        || self.prebuilt_leaf.contains_key(&id)
      {
        return None;
      }
      match self.plan.node(id)? {
        PlanNode::Filter { input, pred } => {
          let has_sub_or_outer = walk_expr_slot(
            &plan_ref,
            *pred,
            |_| false,
            |entry| matches!(entry, Slot::Subquery(_) | Slot::OuterRef(_)),
          );
          if has_sub_or_outer || plan_ref.is_set_returning(*pred) {
            return None;
          }
          filter_pred_li.push(*pred);
          id = *input;
        }
        PlanNode::Scan(_) if self.plan.sample_of(id).is_none() => {
          if filter_pred_li.is_empty() {
            return None;
          }
          filter_pred_li.reverse();
          return Some((id, filter_pred_li));
        }
        _ => return None,
      }
    }
    None
  }

  /// Combines inner-local filter expressions into a single conjunction predicate.
  fn combine_filter_pred_li(&self, filter_pred_li: &[ExprId]) -> Option<Predicate> {
    match filter_pred_li {
      [] => None,
      [single] => Some(self.pred(*single)),
      many => Some(Predicate::And(
        many.iter().map(|expr| self.pred(*expr)).collect(),
      )),
    }
  }

  fn build_join(&mut self, join_id: PlanId, join: JoinNode) -> Result<PhysExec<B>> {
    if matches!(join.kind, AstJoinKind::Inner | AstJoinKind::Cross) {
      return self.build_join_with_filter(join_id, join, Vec::new());
    }
    if let Some(PlanNode::Lateral { input, depth }) = self.plan.node(join.right).cloned() {
      return self.build_lateral_join(join, input, depth);
    }
    let left = self.build(join.left)?;
    // A `LEFT`, `SEMI`, or `ANTI SEMI` join whose right side is a primary-key
    // prefix lookup probes the inner table in deduplicated multi-range batches.
    // Only this orientation is valid: swapping sides would change semantics.
    let build_left = matches!(join.kind, AstJoinKind::Semi | AstJoinKind::AntiSemi)
      && self
        .reorder_report
        .as_deref()
        .is_some_and(|report| report.semi_build_left_li.contains(&join_id));
    let pk_kind = if build_left {
      None
    } else {
      match join.kind {
        AstJoinKind::Left => Some(JoinKind::Left),
        AstJoinKind::Semi => Some(JoinKind::Semi),
        AstJoinKind::AntiSemi => Some(JoinKind::Anti),
        _ => None,
      }
    };
    let unwrapped_filter_scan =
      if pk_kind.is_some() && join.on.is_some() && self.allow_pk_lookup(join_id) {
        self.unwrap_pk_lookup_filter_scan(join.right)
      } else {
        None
      };
    let (mut right, filter_pred_li) = match unwrapped_filter_scan {
      Some((scan_id, pred_li)) => (self.build(scan_id)?, pred_li),
      None => (self.build(join.right)?, Vec::new()),
    };
    let mut out_ty = left.schema().to_vec();
    if !join.kind.emits_left_only() && !join.kind.is_outer_semi() {
      out_ty.extend_from_slice(right.schema());
    } else if join.kind.is_outer_semi() {
      out_ty.push(SqlType::Bool);
    }
    if let Some(pk_kind) = pk_kind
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
      let pk_out_ty = if matches!(pk_kind, JoinKind::Semi | JoinKind::Anti) {
        left.schema().to_vec()
      } else {
        combined_out_ty(&left, &right)
      };
      if self.allow_pk_lookup(join_id)
        && as_pk_lookup_target(&right).is_some()
        && let Some(mut pk_join) = self.try_build_pk_lookup_join(PkLookupBuildReq {
          inner: &right,
          inner_offset: left_len,
          outer_offset: 0,
          inner_only_li: &[],
          join_conjunct_li: &conjunct_li,
          swap_output: false,
          join_kind: pk_kind,
          out_ty: pk_out_ty,
        })?
      {
        if let Some(filter_pred) = self.combine_filter_pred_li(&filter_pred_li) {
          pk_join.inner_right_residual = match pk_join.inner_right_residual.take() {
            Some(existing) => Some(Predicate::And(vec![existing, filter_pred])),
            None => Some(filter_pred),
          };
        }
        return finish_pk_lookup_join(left, right, pk_join, pk_kind);
      }
    }
    if let Some(filter_pred) = self.combine_filter_pred_li(&filter_pred_li) {
      let right_out_ty = right.schema().to_vec();
      right = PhysExec::<B>::Filter(FilterExec::new(Box::new(right), filter_pred, right_out_ty));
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
    let raw_residual = (!residual_li.is_empty())
      .then(|| Predicate::And(residual_li.iter().map(|e| self.pred(*e)).collect()));
    let semi_opt = (!build_left && matches!(join.kind, AstJoinKind::Semi | AstJoinKind::AntiSemi))
      .then(|| {
        self.try_build_semi_partial_agg(
          join.right,
          left.schema(),
          right.schema(),
          &build_key_li,
          &residual_li,
        )
      })
      .transpose()?
      .flatten();
    let (build_exec, probe_exec, build_keys, probe_keys, exec_kind, residual_pred) = if build_left {
      let left_len = left.schema().len();
      let right_len = right.schema().len();
      let mut col_map = Vec::with_capacity(left_len.saturating_add(right_len));
      for index in 0..left_len {
        col_map.push(
          u32::try_from(right_len.saturating_add(index))
            .map_err(|_| Error::Invalid("join width exceeds residual column map"))?,
        );
      }
      for index in 0..right_len {
        col_map.push(
          u32::try_from(index)
            .map_err(|_| Error::Invalid("join width exceeds residual column map"))?,
        );
      }
      let col_map = Rc::new(col_map);
      let residual_pred = raw_residual
        .map(|pred| self.remap_predicate_col_map(pred, Rc::clone(&col_map)));
      let flipped = match join.kind {
        AstJoinKind::Semi => JoinKind::RightSemi,
        AstJoinKind::AntiSemi => JoinKind::RightAnti,
        _ => kind,
      };
      (
        Box::new(left),
        Box::new(right),
        probe_key_li,
        build_key_li,
        flipped,
        residual_pred,
      )
    } else {
      let (build_exec, build_keys, residual_pred) =
        semi_opt.unwrap_or_else(|| (Box::new(right), build_key_li, raw_residual));
      (
        build_exec,
        Box::new(left),
        build_keys,
        probe_key_li,
        kind,
        residual_pred,
      )
    };
    let mut exec = HashJoinExec::new(
      build_exec,
      probe_exec,
      build_keys,
      probe_keys,
      exec_kind,
      out_ty,
    )
    .with_work_mem(self.spill_budget(HASH_JOIN_WORK_MEM))
    .with_spill(self.spill_manager(HASH_JOIN_WORK_MEM))
    .with_probe_spill(self.spill_manager(HASH_JOIN_WORK_MEM));
    if let Some(hint) = self
      .reorder_report
      .as_deref()
      .and_then(|report| report.runtime_filter_li.get(&join_id))
    {
      exec = exec.with_collation_is_binary(hint.collation_is_binary);
    }
    if let Some(pred) = residual_pred {
      exec = exec.with_residual(pred);
    }
    Ok(PhysExec::<B>::HashJoin(Box::new(exec)))
  }

  /// Remaps residual expression columns from `left || right` to `probe || build`.
  fn remap_predicate_col_map(
    &self,
    pred: Predicate,
    col_map: Rc<Vec<u32>>,
  ) -> Predicate {
    fn remap_scalar(expr: ScalarExpr, col_map: &Rc<Vec<u32>>) -> ScalarExpr {
      match expr {
        ScalarExpr::Col(col) => ScalarExpr::Col(
          col_map
            .get(col)
            .copied()
            .and_then(|mapped| usize::try_from(mapped).ok())
            .unwrap_or(col),
        ),
        ScalarExpr::Bound(mut bound) => {
          let mut slot = (*bound.slot).clone();
          slot.col_map = Some(Rc::clone(col_map));
          bound.slot = Rc::new(slot);
          ScalarExpr::Bound(bound)
        }
        ScalarExpr::ColOffset { inner, offset } => ScalarExpr::ColOffset {
          inner: Box::new(remap_scalar(*inner, col_map)),
          offset,
        },
        other => other,
      }
    }
    match pred {
      Predicate::Always(value) => Predicate::Always(value),
      Predicate::IsNull(expr) => Predicate::IsNull(remap_scalar(expr, &col_map)),
      Predicate::IsNotNull(expr) => Predicate::IsNotNull(remap_scalar(expr, &col_map)),
      Predicate::Eq(left, right) => {
        Predicate::Eq(remap_scalar(left, &col_map), remap_scalar(right, &col_map))
      }
      Predicate::Ne(left, right) => {
        Predicate::Ne(remap_scalar(left, &col_map), remap_scalar(right, &col_map))
      }
      Predicate::Lt(left, right) => {
        Predicate::Lt(remap_scalar(left, &col_map), remap_scalar(right, &col_map))
      }
      Predicate::Le(left, right) => {
        Predicate::Le(remap_scalar(left, &col_map), remap_scalar(right, &col_map))
      }
      Predicate::Gt(left, right) => {
        Predicate::Gt(remap_scalar(left, &col_map), remap_scalar(right, &col_map))
      }
      Predicate::Ge(left, right) => {
        Predicate::Ge(remap_scalar(left, &col_map), remap_scalar(right, &col_map))
      }
      Predicate::In {
        expr,
        value_li,
        negated,
      } => Predicate::In {
        expr: remap_scalar(expr, &col_map),
        value_li: value_li
          .into_iter()
          .map(|value| remap_scalar(value, &col_map))
          .collect(),
        negated,
      },
      Predicate::And(pred_li) => Predicate::And(
        pred_li
          .into_iter()
          .map(|pred| self.remap_predicate_col_map(pred, Rc::clone(&col_map)))
          .collect(),
      ),
      Predicate::Or(pred_li) => Predicate::Or(
        pred_li
          .into_iter()
          .map(|pred| self.remap_predicate_col_map(pred, Rc::clone(&col_map)))
          .collect(),
      ),
      Predicate::Not(inner) => {
        Predicate::Not(Box::new(self.remap_predicate_col_map(*inner, col_map)))
      }
      Predicate::Bound(expr) => Predicate::Bound(remap_scalar(expr, &col_map)),
    }
  }

  /// Builds an inner or cross join with an enclosing `WHERE` filter folded in,
  /// pushing left-only conjuncts down and promoting equi-join conjuncts into
  /// hash keys.
  fn build_join_with_filter(
    &mut self,
    join_id: PlanId,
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
        self.build_join_with_filter(join.left, left_join, left_only_li)?,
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
    let allow_pk = self.allow_pk_lookup(join_id);
    if allow_pk
      && as_pk_lookup_target(&right).is_some()
      && let Some(pk_join) = self.try_build_pk_lookup_join(PkLookupBuildReq {
        inner: &right,
        inner_offset: left_len,
        outer_offset: 0,
        inner_only_li: &right_only_li,
        join_conjunct_li: &join_conjunct_li,
        swap_output: false,
        join_kind: JoinKind::Inner,
        out_ty: combined_out_ty(&left, &right),
      })?
    {
      return finish_pk_lookup_join(left, right, pk_join, JoinKind::Inner);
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
    if allow_pk
      && as_pk_lookup_target(&left).is_some()
      && let Some(pk_join) = self.try_build_pk_lookup_join(PkLookupBuildReq {
        inner: &left,
        inner_offset: 0,
        outer_offset: left_len,
        inner_only_li: &[],
        join_conjunct_li: &join_conjunct_li,
        swap_output: true,
        join_kind: JoinKind::Inner,
        out_ty: combined_out_ty(&left, &right),
      })?
    {
      return finish_pk_lookup_join(right, left, pk_join, JoinKind::Inner);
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
    if let Some(hint) = self
      .reorder_report
      .as_deref()
      .and_then(|report| report.runtime_filter_li.get(&join_id))
    {
      exec = exec.with_collation_is_binary(hint.collation_is_binary);
    }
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
      left_join: req.join_kind == JoinKind::Left,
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
}
