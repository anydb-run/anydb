// Compiler construction, configuration and subquery wrapping.

use anydb_plan::opt::limit_pushdown::{has_pushdown_candidate, push_limit_down};

impl<D: SqlDialect, P: SysViewHostSpi, L, B: KvClient> Compiler<D, P, L, B>
where
  L: LeafBuilder<B>,
{
  /// Creates a compiler over one bound plan.
  pub fn new(plan: &PlanIr, leaf: Rc<RefCell<L>>) -> Self {
    Self::new_rc(Rc::new(plan.clone()), leaf)
  }

  /// Creates a compiler sharing an existing `Rc<PlanIr>` without cloning it.
  pub fn new_rc(plan: Rc<PlanIr>, leaf: Rc<RefCell<L>>) -> Self {
    let (scratch, plan_seq) = scratch_of(&plan);
    let mut cte_state: CteStateMap = HashMap::default();
    for cte in &plan.cte_li {
      if cte.materialized {
        cte_state.insert(cte.body, Rc::new(RefCell::new(None)));
      }
    }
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
      cte_state,
      sys_host: None,
      effect: None,
      spill_dir: None,
      spill_work_mem: 0,
      dag_stat: None,
      sequence_state: None,
      prebuilt_leaf: HashMap::default(),
      reorder_report: None,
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
    self.ensure_cte_state();
    self
  }

  /// Allocates shared row buffers for every materialized CTE of this plan.
  ///
  /// Child compilers clone `cte_state`, so the cells must exist before any
  /// subplan is built or references in different subplans would not share.
  fn ensure_cte_state(&mut self) {
    let plan = Rc::clone(&self.plan);
    for cte in &plan.cte_li {
      if cte.materialized {
        self
          .cte_state
          .entry(cte.body)
          .or_insert_with(|| Rc::new(RefCell::new(None)));
      }
    }
  }

  /// Attaches the session and catalog context used by system functions and `::regclass`.
  pub fn with_sys_host(mut self, sys_host: Rc<SysEvalHost<P>>) -> Self {
    self.sys_host = Some(sys_host);
    self
  }

  /// Attaches the session effect collector carrying the statement time zone.
  pub fn with_effect(mut self, effect: Rc<RefCell<EvalEffect>>) -> Self {
    self.effect = Some(effect);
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
  pub fn with_sequence_state(mut self, state: Rc<RefCell<SequenceState<B>>>) -> Self {
    self.sequence_state = Some(state);
    self
  }

  /// Attaches planner join-algorithm and runtime-filter decisions for this plan.
  pub fn with_reorder_report(mut self, report: Rc<ReorderReport>) -> Self {
    self.reorder_report = Some(report);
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
    let dir = self.spill_dir.clone().unwrap_or_else(env::temp_dir);
    SpillManager::new(SpillBackend::Hio(HioSpillDevice::new(dir)), work_mem)
  }

  /// Evaluation environment used for compile-time constant folding.
  fn env(&self) -> EvalEnv<'_, P> {
    EvalEnv {
      host: self.sys_host.as_deref(),
      policy: dialect_policy::<D>(),
      now_micro: None,
      effect: self
        .effect
        .as_deref()
        .or_else(|| self.sys_host.as_ref().and_then(|host| host.effect())),
    }
  }

  /// Compiler whose expressions read one shared enclosing-row stack.
  fn with_outer(
    plan: Rc<PlanIr>,
    leaf: Rc<RefCell<L>>,
    outer: OuterRowCell,
    shared: SharedCfg<P, B>,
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
      effect: shared.effect,
      spill_dir: shared.spill.dir,
      spill_work_mem: shared.spill.work_mem,
      dag_stat: shared.spill.dag_stat,
      sequence_state: shared.sequence_state,
      prebuilt_leaf: HashMap::default(),
      reorder_report: shared.reorder_report,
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
    shared: SharedCfg<P, B>,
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
      effect: shared.effect,
      spill_dir: shared.spill.dir,
      spill_work_mem: shared.spill.work_mem,
      dag_stat: shared.spill.dag_stat,
      sequence_state: shared.sequence_state,
      prebuilt_leaf: HashMap::default(),
      reorder_report: shared.reorder_report,
      _dialect: PhantomData,
    }
  }

  /// Lowers the plan root.
  pub fn build_root(mut self) -> Result<PhysExec<B>> {
    self.prepare_decorrelation();
    self.apply_limit_pushdown();
    let root = self.plan.root();
    let exec = self.build(root)?;
    self.wrap_subquery(root, exec)
  }

  /// Lowers one subtree of the plan.
  pub fn build_subtree(mut self, root: PlanId) -> Result<PhysExec<B>> {
    self.prepare_decorrelation();
    self.apply_limit_pushdown();
    let exec = self.build(root)?;
    self.wrap_subquery(root, exec)
  }

  fn apply_limit_pushdown(&mut self) {
    if !has_pushdown_candidate(&self.plan) {
      return;
    }
    let plan = Rc::make_mut(&mut self.plan);
    if push_limit_down(plan) {
      (self.scratch, self.plan_seq) = scratch_of(&self.plan);
      self.sync_leaf_plan();
    }
  }

  fn prepare_decorrelation(&mut self) {
    let has_quantified_array = self.plan.expr_node_li.iter().any(|node| {
      matches!(
        node,
        ExprNode::FuncCall {
          id: FuncId::ArrayAnyOp | FuncId::ArrayAllOp,
          ..
        }
      )
    }) && self.plan.slot_li.iter().any(|slot| {
      matches!(
        slot,
        Slot::Subquery(reference) if reference.kind == SubqueryKind::Array
      )
    });
    if has_quantified_array && decorrelate_subqueries(Rc::make_mut(&mut self.plan)) {
      (self.scratch, self.plan_seq) = scratch_of(&self.plan);
      self.sync_leaf_plan();
    }
  }

  /// Tells the leaf builder which plan owns the current expression nodes.
  fn sync_leaf_plan(&mut self) {
    let plan = Rc::clone(&self.plan);
    self.leaf.borrow_mut().sync_plan(&plan);
  }

  /// Executes every pre-bound non-correlated subquery reachable from `root`
  /// once and publishes the scalar results into [`Self::subquery_shared`].
  fn wrap_subquery(&mut self, root: PlanId, input: PhysExec<B>) -> Result<PhysExec<B>> {
    let mut ref_li = Vec::new();
    {
      let plan_ref = PlanIr::as_ref(&self.plan);
      collect_plan_subquery_li(&plan_ref, root, &mut ref_li);
      // A subquery inside a DML clause reads the locked target row through
      // `OuterRef`, so it must never be pre-evaluated once before the
      // statement. Marking it correlated excludes it from `wrap_subquery` and
      // lets the executor build it into `DmlCorrelatedSubquery`.
      for reference in dml_correlated_subquery_li(&plan_ref, root) {
        self.correlated_set.insert(reference.plan);
      }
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
    Ok(PhysExec::<B>::Subquery(Box::new(SubqueryExec::new(
      Box::new(input),
      plan_li,
      Rc::clone(&self.subquery_shared),
      out_ty,
    ))))
  }

  /// Wraps a filter whose predicate carries correlated subqueries.
  fn wrap_correlated_filter(
    &mut self,
    input: PhysExec<B>,
    pred: Predicate,
    corr_li: Vec<SubqueryRef>,
  ) -> Result<PhysExec<B>> {
    let out_ty = input.schema().to_vec();
    let (plan_li, outer) = self.build_correlated_plan_li(&dedupe_subquery_li(corr_li))?;
    Ok(PhysExec::<B>::CorrelatedSubquery(Box::new(
      CorrelatedSubqueryExec::new(CorrelatedSubquerySpec {
        out_ty,
        input: Box::new(input),
        mode: CorrelatedMode::Filter(Box::new(pred)),
        plan_li,
        outer,
        parent_outer: self.outer_shared.clone(),
        subquery: Rc::clone(&self.subquery_shared),
      }),
    )))
  }

  /// Physical output order of a built scan leaf, when it is one of the
  /// ordered scan shapes. Partition unions, DAG rewrites, point lookups and
  /// materialized chunks expose no guaranteed order.
  fn exec_scan_order(exec: &PhysExec<B>) -> Option<ScanOrder> {
    let PhysExec::Scan(scan) = exec else {
      return None;
    };
    match &**scan {
      ScanExec::Table(table) => table.scan_order(),
      ScanExec::IndexLookUp(lookup) => lookup.scan_order(),
      _ => None,
    }
  }

  /// Verifies that the actual built physical path produces the requested
  /// order before lowering removes a blocking sort or a top-N heap.
  ///
  /// The leaf builder may choose a secondary index while building the scan,
  /// so the order claim checked here is the one of the path that was actually
  /// built, bound to the resolved sort contract of the plan chain.
  fn runtime_ordered_input(&mut self, contract: &SortContract) -> Result<bool> {
    if contract.is_guaranteed() {
      return Ok(true);
    }
    let Some(leaf) = contract.leaf_opt() else {
      return Ok(false);
    };
    // An index-merge plan wraps the leaf only on its normal lowering path, so
    // prebuilding the raw scan here would also drop the merge wrapper.
    if self.plan.index_merge_of(leaf).is_some() {
      return Ok(false);
    }
    if let Some(built) = self.prebuilt_leaf.get(&leaf) {
      return Ok(
        Self::exec_scan_order(built).is_some_and(|order| contract.accepts(&order)),
      );
    }
    let built = self.build_raw(leaf)?;
    let ordered = Self::exec_scan_order(&built).is_some_and(|order| contract.accepts(&order));
    self.prebuilt_leaf.insert(leaf, built);
    Ok(ordered)
  }

  /// Verifies that the actual built physical path emits identical grouping keys
  /// contiguously before lowering an `Aggregate` to `O(1)` streaming mode.
  fn runtime_ordered_group_input(&mut self, contract: &GroupOrderContract) -> Result<bool> {
    if contract.is_guaranteed() {
      return Ok(true);
    }
    let Some(leaf) = contract.leaf_opt() else {
      return Ok(false);
    };
    if self.plan.index_merge_of(leaf).is_some() {
      return Ok(false);
    }
    if let Some(built) = self.prebuilt_leaf.get(&leaf) {
      return Ok(
        Self::exec_scan_order(built).is_some_and(|order| contract.accepts(&order)),
      );
    }
    let built = self.build_raw(leaf)?;
    let ordered = Self::exec_scan_order(&built).is_some_and(|order| contract.accepts(&order));
    self.prebuilt_leaf.insert(leaf, built);
    Ok(ordered)
  }
}
