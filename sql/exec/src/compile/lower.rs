impl<D: SqlDialect, P: SysViewHostSpi, L: LeafBuilder + 'static> Compiler<D, P, L> {
  /// Creates a compiler over one bound plan.
  pub fn new(plan: &PlanIr, leaf: Rc<RefCell<L>>) -> Self {
    Self::new_rc(Rc::new(plan.clone()), leaf)
  }

  /// Creates a compiler sharing an existing `Rc<PlanIr>` without cloning it.
  pub fn new_rc(plan: Rc<PlanIr>, leaf: Rc<RefCell<L>>) -> Self {
    let (scratch, plan_seq) = scratch_of(&plan);
    Self {
      scratch,
      plan_seq,
      plan,
      leaf,
      subquery_shared: Rc::new(RefCell::new(Vec::new())),
      outer_shared: None,
      delta: None,
      recursive_id: None,
      recursive_ty: Vec::new(),
      param_li: Vec::new(),
      correlated_set: HashSet::default(),
      cte_state: HashMap::default(),
      sys_host: None,
      spill_dir: None,
      spill_work_mem: 0,
      dag_stat: None,
      sequence_state: None,
      _dialect: PhantomData,
    }
  }

  /// Attaches bound query parameters for `$1..$N` slots.
  pub fn with_param_li(mut self, param_li: Vec<OwnedDatum>) -> Self {
    self.param_li = param_li;
    self
  }

  /// Attaches rows already materialized by data-modifying CTEs.
  pub fn with_cte_state(mut self, cte_state: CteStateMap) -> Self {
    self.cte_state = cte_state;
    self
  }

  /// Attaches the session and catalog context used by system functions and `::regclass`.
  pub fn with_sys_host(mut self, sys_host: Rc<SysEvalHost<P>>) -> Self {
    self.sys_host = Some(sys_host);
    self
  }

  /// Sets the directory external operators spill into.
  pub fn with_spill_dir(mut self, spill_dir: PathBuf) -> Self {
    self.spill_dir = Some(spill_dir);
    self
  }

  /// Sets the spill threshold; zero falls back to the executor `work_mem`.
  pub const fn with_spill_work_mem(mut self, spill_work_mem: usize) -> Self {
    self.spill_work_mem = spill_work_mem;
    self
  }

  /// Attaches the shared DAG runtime counter sink.
  pub fn with_dag_stat(mut self, dag_stat: Rc<RefCell<DagRuntimeStat>>) -> Self {
    self.dag_stat = Some(dag_stat);
    self
  }

  /// Attaches the session sequence state shared across statements.
  pub fn with_sequence_state(mut self, state: Rc<RefCell<SequenceState>>) -> Self {
    self.sequence_state = Some(state);
    self
  }

  /// Directory external operators spill into.
  #[inline]
  pub fn spill_dir(&self) -> Option<&Path> {
    self.spill_dir.as_deref()
  }

  /// Spill threshold configured for this compiler.
  #[inline]
  pub const fn spill_work_mem(&self) -> usize {
    self.spill_work_mem
  }

  /// Shared DAG runtime counter sink.
  #[inline]
  pub fn dag_stat(&self) -> Option<&Rc<RefCell<DagRuntimeStat>>> {
    self.dag_stat.as_ref()
  }

  /// Effective spill threshold, falling back to one operator default.
  fn spill_budget(&self, default_work_mem: usize) -> usize {
    if self.spill_work_mem == 0 {
      default_work_mem
    } else {
      self.spill_work_mem
    }
  }

  /// Builds a file-backed spill device for one external operator.
  ///
  /// Without an explicit directory the system temporary directory is used, so
  /// a blocking operator never falls back to unbounded in-memory materialization
  /// just because the session did not configure a spill path.
  fn spill_manager(&self, default_work_mem: usize) -> SpillManager<SpillBackend> {
    let work_mem = self.spill_budget(default_work_mem);
    let dir = self
      .spill_dir
      .clone()
      .unwrap_or_else(env::temp_dir);
    SpillManager::new(SpillBackend::Hio(HioSpillDevice::new(dir)), work_mem)
  }

  /// Evaluation environment used for compile-time constant folding.
  fn env(&self) -> EvalEnv<'_, P> {
    EvalEnv {
      host: self.sys_host.as_deref(),
      policy: dialect_policy::<D>(),
      now_micro: None,
      effect: self.sys_host.as_ref().and_then(|host| host.effect()),
    }
  }

  /// Compiler whose expressions read one shared enclosing-row stack.
  fn with_outer(
    plan: Rc<PlanIr>,
    leaf: Rc<RefCell<L>>,
    outer: OuterRowCell,
    shared: SharedCfg<P>,
  ) -> Self {
    let (scratch, plan_seq) = scratch_of(&plan);
    Self {
      scratch,
      plan_seq,
      plan,
      leaf,
      subquery_shared: Rc::new(RefCell::new(Vec::new())),
      outer_shared: Some(outer),
      delta: None,
      recursive_id: None,
      recursive_ty: Vec::new(),
      param_li: shared.param_li,
      correlated_set: HashSet::default(),
      cte_state: shared.cte_state,
      sys_host: shared.sys_host,
      spill_dir: shared.spill.dir,
      spill_work_mem: shared.spill.work_mem,
      dag_stat: shared.spill.dag_stat,
      sequence_state: shared.sequence_state,
      _dialect: PhantomData,
    }
  }

  /// Compiler whose recursive reference reads the current work table.
  fn with_recursive(
    plan: Rc<PlanIr>,
    leaf: Rc<RefCell<L>>,
    delta: Rc<RefCell<Vec<DataRow>>>,
    recursive_id: PlanId,
    recursive_ty: Vec<SqlType>,
    shared: SharedCfg<P>,
  ) -> Self {
    let (scratch, plan_seq) = scratch_of(&plan);
    Self {
      scratch,
      plan_seq,
      plan,
      leaf,
      subquery_shared: Rc::new(RefCell::new(Vec::new())),
      outer_shared: None,
      delta: Some(delta),
      recursive_id: Some(recursive_id),
      recursive_ty,
      param_li: shared.param_li,
      correlated_set: HashSet::default(),
      cte_state: shared.cte_state,
      sys_host: shared.sys_host,
      spill_dir: shared.spill.dir,
      spill_work_mem: shared.spill.work_mem,
      dag_stat: shared.spill.dag_stat,
      sequence_state: shared.sequence_state,
      _dialect: PhantomData,
    }
  }

  /// Lowers the plan root.
  pub fn build_root(mut self) -> Result<PhysExec> {
    let root = self.plan.root();
    let exec = self.build(root)?;
    self.wrap_subquery(root, exec)
  }

  /// Executes every pre-bound non-correlated subquery reachable from `root`
  /// once and publishes the scalar results into [`Self::subquery_shared`].
  fn wrap_subquery(&mut self, root: PlanId, input: PhysExec) -> Result<PhysExec> {
    let mut ref_li = Vec::new();
    {
      let plan_ref = PlanIr::as_ref(&self.plan);
      collect_plan_subquery_li(&plan_ref, root, &mut ref_li);
      ref_li.retain(|item| !self.correlated_set.contains(&item.plan));
    }
    if ref_li.is_empty() {
      return Ok(input);
    }
    let out_ty = input.schema().to_vec();
    let mut plan_li = Vec::with_capacity(ref_li.len());
    for reference in ref_li {
      let child = self.build(reference.plan)?;
      let child = self.wrap_subquery(reference.plan, child)?;
      let left_li: Vec<ScalarExpr> = self
        .plan
        .expr_arg_li
        .get(reference.left_li.start as usize..reference.left_li.end as usize)
        .map(|slice| slice.iter().map(|&expr| self.expr(expr)).collect())
        .unwrap_or_default();
      plan_li.push(SubqueryPlan {
        kind: reference.kind,
        left_li,
        elem_ty: reference.elem_ty,
        child: Box::new(child),
        index: reference.plan.index(),
      });
    }
    Ok(PhysExec::Subquery(SubqueryExec::new(
      Box::new(input),
      plan_li,
      Rc::clone(&self.subquery_shared),
      out_ty,
    )))
  }

  /// Wraps a filter whose predicate carries correlated subqueries.
  fn wrap_correlated_filter(
    &mut self,
    input: PhysExec,
    pred: Predicate,
    corr_li: Vec<SubqueryRef>,
  ) -> PhysExec {
    let out_ty = input.schema().to_vec();
    let (plan_li, outer) = self.build_correlated_plan_li(&dedupe_subquery_li(corr_li));
    PhysExec::CorrelatedSubquery(Box::new(CorrelatedSubqueryExec::new(
      CorrelatedSubquerySpec {
        out_ty,
        input: Box::new(input),
        mode: CorrelatedMode::Filter(Box::new(pred)),
        plan_li,
        outer,
        parent_outer: self.outer_shared.clone(),
        subquery: Rc::clone(&self.subquery_shared),
      },
    )))
  }

  fn build(&mut self, id: PlanId) -> Result<PhysExec> {
    // Dialect side tables replace the carrier node before ordinary lowering.
    if let Some(hierarchy) = self.plan.hierarchy_of(id).cloned() {
      return self.build_hierarchy_exec(&hierarchy);
    }
    if let Some(sequence) = self.plan.sequence_of(id).cloned() {
      return self.build_sequence_exec(&sequence);
    }
    // Non-recursive CTE references reuse the CTE plan directly, so detect a
    // data-modifying root before any ordinary lowering.
    if let Some(out_ty) = self
      .plan
      .dml_cte_li
      .iter()
      .find_map(|(cte_id, ty_li)| (*cte_id == id).then(|| ty_li.clone()))
    {
      let state = {
        let entry = self
          .cte_state
          .entry(id)
          .or_insert_with(|| Rc::new(RefCell::new(None)));
        Rc::clone(entry)
      };
      if state.borrow().is_none() {
        return Err(Error::Unsupported(
          "data-modifying CTE was not executed before the main query",
        ));
      }
      return Ok(PhysExec::Cte(CteExec::new(None, state, out_ty)));
    }
    if self.recursive_id == Some(id) {
      let delta = self
        .delta
        .clone()
        .ok_or(Error::Invalid("recursive work table is missing"))?;
      return Ok(PhysExec::Delta(DeltaExec::new(
        delta,
        self.recursive_ty.clone(),
      )));
    }
    let node = self
      .plan
      .node(id)
      .cloned()
      .ok_or(Error::UnresolvedSlot("plan node"))?;
    match node {
      PlanNode::SingleRow => Ok(PhysExec::SingleRow(SingleRowExec::new(Vec::new()))),
      PlanNode::Values(node) => {
        let plan = PlanIr::as_ref(&self.plan);
        let expr_li = plan
          .expr_ref_li
          .get(node.item_li.start as usize..node.item_li.end as usize)
          .ok_or(Error::Invalid("VALUES range is out of range"))?;
        let col_len = node.col_len as usize;
        let out_ty: Vec<SqlType> = expr_li
          .iter()
          .take(col_len)
          .map(|expr| plan.expr_ty(*expr).sql_type)
          .collect();
        let mut expr_row_li: Vec<Vec<ScalarExpr>> = Vec::new();
        for row in expr_li.chunks(col_len.max(1)) {
          let mut out = Vec::with_capacity(row.len());
          for expr in row {
            out.push(self.expr(*expr));
          }
          expr_row_li.push(out);
        }
        Ok(PhysExec::Values(ValuesExec::from_expr_li(
          out_ty,
          expr_row_li,
        )))
      }
      PlanNode::Filter { input, pred } => {
        if self.correlated_subquery_li(&[pred]).is_empty()
          && let Some(PlanNode::Join(join)) = self.plan.node(input).cloned()
          && matches!(join.kind, AstJoinKind::Inner | AstJoinKind::Cross)
          && !matches!(self.plan.node(join.right), Some(PlanNode::Lateral { .. }))
        {
          return self.build_join_with_filter(join, vec![pred]);
        }
        let child = self.build(input)?;
        let out_ty = child.schema().to_vec();
        let corr_li = self.correlated_subquery_li(&[pred]);
        if !corr_li.is_empty() {
          let (plan_li, outer) = self.build_correlated_plan_li(&corr_li);
          return Ok(PhysExec::CorrelatedSubquery(Box::new(
            CorrelatedSubqueryExec::new(CorrelatedSubquerySpec {
              out_ty,
              input: Box::new(child),
              mode: CorrelatedMode::Filter(Box::new(self.pred(pred))),
              plan_li,
              outer,
              parent_outer: self.outer_shared.clone(),
              subquery: Rc::clone(&self.subquery_shared),
            }),
          )));
        }
        Ok(PhysExec::Filter(FilterExec::new(
          Box::new(child),
          self.pred(pred),
          out_ty,
        )))
      }
      PlanNode::Project { input, item_li } => {
        let child = self.build(input)?;
        let plan_ref = PlanIr::as_ref(&self.plan);
        let item_slice = plan_ref
          .project_item_li
          .get(item_li.start as usize..item_li.end as usize)
          .ok_or(Error::Invalid("projection range is out of range"))?
          .to_vec();
        let out_ty = self.item_out_ty(&item_slice);
        let lane = self.lane_info(input);
        let proj_expr_li: Vec<ExprId> = item_slice.iter().map(|item| item.expr).collect();
        let corr_li = self.correlated_subquery_li(&proj_expr_li);
        let expr_li: Vec<ScalarExpr> = item_slice
          .iter()
          .map(|item| {
            let expr = self.project_expr(item.expr);
            if expr.unnest_arg().is_some() {
              // A set-returning projection never reads aggregate lanes; the
              // projection operator expands it before any lane is appended.
              return expr;
            }
            match &lane {
              Some((lane, base, index_li)) => {
                ScalarExpr::lane_bound(expr, *lane, *base, index_li.clone())
              }
              None => expr,
            }
          })
          .collect();
        if !corr_li.is_empty() {
          let (plan_li, outer) = self.build_correlated_plan_li(&corr_li);
          return Ok(PhysExec::CorrelatedSubquery(Box::new(
            CorrelatedSubqueryExec::new(CorrelatedSubquerySpec {
              out_ty,
              input: Box::new(child),
              mode: CorrelatedMode::Project(expr_li),
              plan_li,
              outer,
              parent_outer: self.outer_shared.clone(),
              subquery: Rc::clone(&self.subquery_shared),
            }),
          )));
        }
        Ok(PhysExec::Project(ProjectExec::new(
          Box::new(child),
          expr_li,
          out_ty,
        )))
      }
      PlanNode::Limit {
        input,
        limit,
        offset,
      } => {
        let limit = match limit {
          Some(expr) => match self.int_const_opt(expr)? {
            Some(value) => usize::try_from(value)
              .map_err(|_| Error::InvalidLimit("LIMIT must not be negative"))?,
            None => usize::MAX,
          },
          None => usize::MAX,
        };
        let offset = match offset {
          Some(expr) => match self.int_const_opt(expr)? {
            Some(value) => usize::try_from(value)
              .map_err(|_| Error::InvalidOffset("OFFSET must not be negative"))?,
            None => 0,
          },
          None => 0,
        };
        // `LIMIT n OFFSET m` directly above a sort becomes a bounded top-(n+m)
        // heap; the offset is skipped afterwards without holding more rows.
        if limit != usize::MAX
          && let Some(PlanNode::Sort { input, key_li }) = self.plan.node(input).cloned()
        {
          let child = self.build(input)?;
          let out_ty = child.schema().to_vec();
          let key_slice = PlanIr::as_ref(&self.plan)
            .sort_key_li
            .get(key_li.start as usize..key_li.end as usize)
            .ok_or(Error::Invalid("sort range is out of range"))?
            .to_vec();
          let mut spec_li = Vec::with_capacity(key_slice.len());
          for key in key_slice {
            spec_li.push(self.sort_key_spec(key)?);
          }
          let top = limit.saturating_add(offset);
          let sort = PhysExec::Sort(
            SortedExec::new(Box::new(child), out_ty.clone(), spec_li)
              .with_dialect::<D>()
              .with_limit(top)
              .with_work_mem(self.spill_budget(SORT_WORK_MEM)),
          );
          if offset == 0 {
            return Ok(sort);
          }
          return Ok(PhysExec::Limit(LimitExec::new(
            Box::new(sort),
            out_ty,
            limit,
            offset,
          )));
        }
        let child = self.build(input)?;
        let out_ty = child.schema().to_vec();
        Ok(PhysExec::Limit(LimitExec::new(
          Box::new(child),
          out_ty,
          limit,
          offset,
        )))
      }
      PlanNode::Distinct { input, on_li } => {
        let child = self.build(input)?;
        let out_ty = child.schema().to_vec();
        let key_col_li = if on_li.start == on_li.end {
          (0..out_ty.len()).collect()
        } else {
          self.column_slot_li(on_li.start, on_li.end)?
        };
        Ok(PhysExec::Distinct(
          DistinctExec::new(Box::new(child), out_ty, key_col_li)
            .with_work_mem(self.spill_budget(DISTINCT_WORK_MEM))
            .with_spill(self.spill_manager(DISTINCT_WORK_MEM)),
        ))
      }
      PlanNode::Sort { input, key_li } => {
        let child = self.build(input)?;
        let out_ty = child.schema().to_vec();
        let key_slice = PlanIr::as_ref(&self.plan)
          .sort_key_li
          .get(key_li.start as usize..key_li.end as usize)
          .ok_or(Error::Invalid("sort range is out of range"))?
          .to_vec();
        let mut spec_li = Vec::with_capacity(key_slice.len());
        for key in key_slice {
          spec_li.push(self.sort_key_spec(key)?);
        }
        Ok(PhysExec::Sort(
          SortedExec::new(Box::new(child), out_ty, spec_li)
            .with_dialect::<D>()
            .with_work_mem(self.spill_budget(SORT_WORK_MEM))
            .with_spill(self.spill_manager(SORT_WORK_MEM)),
        ))
      }
      PlanNode::Aggregate(agg) => self.build_aggregate(agg),
      PlanNode::Window(window) => self.build_window(window),
      PlanNode::Join(join) => self.build_join(join),
      PlanNode::SetOp {
        op,
        all,
        left,
        right,
      } => {
        let recursive_ref = PlanIr::as_ref(&self.plan).recursive_cte_ref(id);
        if let Some(reference) = recursive_ref {
          return self.build_recursive(left, right, all, reference);
        }
        let left = Box::new(self.build(left)?);
        let right = Box::new(self.build(right)?);
        let out_ty = left.schema().to_vec();
        Ok(PhysExec::SetOp(SetOpExec::new(
          left, right, op, all, out_ty,
        )))
      }
      PlanNode::Lateral { input, .. } => self.build(input),
      PlanNode::CteRef(inner) => {
        // A recursive CTE points back at itself, so lower it to a work-table
        // iteration instead of walking the cyclic plan graph.
        if let Some(PlanNode::SetOp {
          op: SetOpKind::Union,
          all,
          left,
          right,
        }) = self.plan.node(inner).cloned()
          && subtree_contains(&self.plan, right, id)
        {
          return self.build_recursive(left, right, all, id);
        }
        // A data-modifying CTE runs once in the session before the main
        // query; every reference replays the same buffered `RETURNING` rows.
        if let Some(out_ty) = self
          .plan
          .dml_cte_li
          .iter()
          .find_map(|(cte_id, ty_li)| (*cte_id == inner).then(|| ty_li.clone()))
        {
          let state = {
            let entry = self
              .cte_state
              .entry(inner)
              .or_insert_with(|| Rc::new(RefCell::new(None)));
            Rc::clone(entry)
          };
          let child = if state.borrow().is_some() {
            None
          } else {
            Some(Box::new(self.build(inner)?))
          };
          return Ok(PhysExec::Cte(CteExec::new(child, state, out_ty)));
        }
        self.build(inner)
      }
      _ => {
        let plan = Rc::clone(&self.plan);
        let plan_ref = PlanIr::as_ref(&plan);
        self
          .leaf
          .borrow_mut()
          .build_leaf_with_outer(&plan_ref, id, self.outer_shared.as_ref())?
          .map(PhysExec::from)
          .ok_or(Error::Unsupported("plan node needs a storage leaf"))
      }
    }
  }

  fn build_aggregate(&mut self, agg: AggregateNode) -> Result<PhysExec> {
    let mut child = self.build(agg.input)?;
    let child_width = child.schema().len();
    // Aggregate arguments, FILTER predicates and non-column grouping
    // expressions may contain correlated subqueries. Their results are
    // projected as extra input columns behind one `CorrelatedSubqueryExec`,
    // then the aggregate specs read those columns instead of re-evaluating
    // the subquery without a populated shared cell.
    let (group_expr_li, extra_expr_li, extra_ty_li, arg_extra_li, delim_extra_li, filter_extra_li) = {
      let plan_ref = PlanIr::as_ref(&self.plan);
      let group_expr_li = plan_ref
        .expr_ref_li
        .get(agg.group_li.start as usize..agg.group_li.end as usize)
        .ok_or(Error::Invalid("grouping range is out of range"))?
        .to_vec();
      let agg_ref_li = plan_ref
        .agg_ref_li
        .get(agg.agg_li.start as usize..agg.agg_li.end as usize)
        .ok_or(Error::Invalid("aggregate range is out of range"))?
        .to_vec();
      let mut extra_expr_li = Vec::new();
      let mut extra_ty_li = Vec::new();
      for expr in &group_expr_li {
        if column_of(&plan_ref, *expr).is_none() {
          extra_expr_li.push(*expr);
          extra_ty_li.push(plan_ref.expr_ty(*expr).sql_type);
        }
      }
      let group_extra_cnt = extra_expr_li.len();
      let base = child_width.saturating_add(group_extra_cnt);
      let mut arg_extra_li = Vec::with_capacity(agg_ref_li.len());
      let mut delim_extra_li = Vec::with_capacity(agg_ref_li.len());
      let mut filter_extra_li = Vec::with_capacity(agg_ref_li.len());
      let mut pos = base;
      for index in &agg_ref_li {
        let item = plan_ref
          .agg_item_li
          .get(*index as usize)
          .ok_or(Error::Invalid("aggregate item is out of range"))?;
        let entry = item
          .arg
          .filter(|expr| !self.correlated_subquery_li(from_ref(expr)).is_empty())
          .map(|expr| {
            let entry = (expr, pos);
            pos = pos.saturating_add(1);
            entry
          });
        arg_extra_li.push(entry);
      }
      for index in &agg_ref_li {
        let item = plan_ref
          .agg_item_li
          .get(*index as usize)
          .ok_or(Error::Invalid("aggregate item is out of range"))?;
        let entry = item
          .delim
          .filter(|expr| !self.correlated_subquery_li(from_ref(expr)).is_empty())
          .map(|expr| {
            let entry = (expr, pos);
            pos = pos.saturating_add(1);
            entry
          });
        delim_extra_li.push(entry);
      }
      for index in &agg_ref_li {
        let item = plan_ref
          .agg_item_li
          .get(*index as usize)
          .ok_or(Error::Invalid("aggregate item is out of range"))?;
        let entry = item
          .filter
          .filter(|expr| !self.correlated_subquery_li(from_ref(expr)).is_empty())
          .map(|expr| {
            let entry = (expr, pos);
            pos = pos.saturating_add(1);
            entry
          });
        filter_extra_li.push(entry);
      }
      (
        group_expr_li,
        extra_expr_li,
        extra_ty_li,
        arg_extra_li,
        delim_extra_li,
        filter_extra_li,
      )
    };
    let mut group_col_li = Vec::with_capacity(group_expr_li.len());
    let mut extra_pos = 0;
    for expr in &group_expr_li {
      if let Some(col) = column_of(&PlanIr::as_ref(&self.plan), *expr) {
        group_col_li.push(col);
      } else {
        group_col_li.push(child_width.saturating_add(extra_pos));
        extra_pos = extra_pos.saturating_add(1);
      }
    }
    // A non-column grouping expression or an aggregate operand carrying a
    // correlated subquery is evaluated once and appended as a new column.
    let append_cnt = extra_expr_li
      .len()
      .saturating_add(arg_extra_li.iter().filter(|entry| entry.is_some()).count())
      .saturating_add(
        delim_extra_li
          .iter()
          .filter(|entry| entry.is_some())
          .count(),
      )
      .saturating_add(
        filter_extra_li
          .iter()
          .filter(|entry| entry.is_some())
          .count(),
      );
    if append_cnt > 0 {
      let mut item_li = Vec::with_capacity(child_width.saturating_add(append_cnt));
      for col in 0..child_width {
        item_li.push(ScalarExpr::Col(col));
      }
      for expr in &extra_expr_li {
        item_li.push(self.expr(*expr));
      }
      for (expr, _) in arg_extra_li.iter().flatten() {
        item_li.push(self.expr(*expr));
      }
      for (expr, _) in delim_extra_li.iter().flatten() {
        item_li.push(self.expr(*expr));
      }
      for (expr, _) in filter_extra_li.iter().flatten() {
        item_li.push(self.expr(*expr));
      }
      let mut out_ty = child.schema().to_vec();
      out_ty.extend(extra_ty_li);
      for (expr, _) in arg_extra_li.iter().flatten() {
        out_ty.push(PlanIr::as_ref(&self.plan).expr_ty(*expr).sql_type);
      }
      for (expr, _) in delim_extra_li.iter().flatten() {
        out_ty.push(PlanIr::as_ref(&self.plan).expr_ty(*expr).sql_type);
      }
      for (expr, _) in filter_extra_li.iter().flatten() {
        out_ty.push(PlanIr::as_ref(&self.plan).expr_ty(*expr).sql_type);
      }
      let mut corr_li = Vec::new();
      for expr in &extra_expr_li {
        corr_li.extend(self.correlated_subquery_li(from_ref(expr)));
      }
      for (expr, _) in arg_extra_li.iter().flatten() {
        corr_li.extend(self.correlated_subquery_li(from_ref(expr)));
      }
      for (expr, _) in delim_extra_li.iter().flatten() {
        corr_li.extend(self.correlated_subquery_li(from_ref(expr)));
      }
      for (expr, _) in filter_extra_li.iter().flatten() {
        corr_li.extend(self.correlated_subquery_li(from_ref(expr)));
      }
      if corr_li.is_empty() {
        child = PhysExec::Project(ProjectExec::new(Box::new(child), item_li, out_ty));
      } else {
        let (plan_li, outer) = self.build_correlated_plan_li(&dedupe_subquery_li(corr_li));
        child = PhysExec::CorrelatedSubquery(Box::new(CorrelatedSubqueryExec::new(
          CorrelatedSubquerySpec {
            out_ty,
            input: Box::new(child),
            mode: CorrelatedMode::Project(item_li),
            plan_li,
            outer,
            parent_outer: self.outer_shared.clone(),
            subquery: Rc::clone(&self.subquery_shared),
          },
        )));
      }
    }
    let mut out_ty: Vec<SqlType> = group_col_li
      .iter()
      .map(|col| {
        child
          .schema()
          .get(*col)
          .copied()
          .unwrap_or(SqlType::Unknown)
      })
      .collect();
    let (agg_ref_li, mut spec_li, agg_ty_li) = self.compile_agg_spec(&agg)?;
    for (pos, spec) in spec_li.iter_mut().enumerate() {
      if let Some(Some((_, col))) = arg_extra_li.get(pos) {
        spec.arg = Some(ScalarExpr::Col(*col));
      }
      if let Some(Some((_, col))) = delim_extra_li.get(pos) {
        spec.delim = Some(ScalarExpr::Col(*col));
      }
      if let Some(Some((_, col))) = filter_extra_li.get(pos) {
        spec.filter = Some(Predicate::Bound(ScalarExpr::Col(*col)));
      }
    }
    out_ty.extend(agg_ty_li);
    let grouping_set_li: Vec<Vec<usize>> = agg
      .grouping_set_li
      .iter()
      .map(|set| {
        set
          .iter()
          .filter_map(|pos| group_col_li.get(*pos as usize).copied())
          .collect()
      })
      .collect();
    let group_cnt = group_col_li.len();
    let mut exec = PhysExec::Aggregate(
      AggregateExec::new(Box::new(child), group_col_li, grouping_set_li, spec_li, out_ty)
        .with_work_mem(self.spill_budget(AGG_WORK_MEM))
        .with_spill(self.spill_manager(AGG_WORK_MEM)),
    );
    if let Some(having) = agg.having {
      let pred = self.lane_pred(having, SlotLane::Aggregate, group_cnt, agg_ref_li);
      let corr_li = self.correlated_subquery_li(from_ref(&having));
      if corr_li.is_empty() {
        let out_ty = exec.schema().to_vec();
        exec = PhysExec::Filter(FilterExec::new(Box::new(exec), pred, out_ty));
      } else {
        exec = self.wrap_correlated_filter(exec, pred, corr_li);
      }
    }
    Ok(exec)
  }
}
