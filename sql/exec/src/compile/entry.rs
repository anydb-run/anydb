/// Default memory budget of the external sort.
const SORT_WORK_MEM: usize = 8 * 1024 * 1024;
/// Default memory budget of a hash join build side.
const HASH_JOIN_WORK_MEM: usize = 64 * 1024 * 1024;
/// Default memory budget of a hash aggregation.
const AGG_WORK_MEM: usize = 64 * 1024 * 1024;
/// Default memory budget of a duplicate removal.
const DISTINCT_WORK_MEM: usize = 64 * 1024 * 1024;
/// Default memory budget of a decorrelated `IN` / `ROW IN` probe index.
const IN_WORK_MEM: usize = 64 * 1024 * 1024;

/// Join key expressions for the build and probe sides.
type KeyPairLi = (Vec<ScalarExpr>, Vec<ScalarExpr>);

/// Slot lane, first appended column and item index per lane position.
type LaneInfo = (SlotLane, usize, Vec<u32>);

/// Spill and statistics settings forwarded to a rebuilt subplan compiler.
#[derive(Clone, Default)]
pub(crate) struct SpillCfg {
  /// Directory external operators spill into.
  pub dir: Option<PathBuf>,
  /// Spill threshold; zero falls back to the executor `work_mem`.
  pub work_mem: usize,
  /// Shared DAG runtime counter sink.
  pub dag_stat: Option<Rc<RefCell<DagRuntimeStat>>>,
}

/// Session state shared by a compiler and every subplan it rebuilds.
pub(crate) struct SharedCfg<P: SysViewHostSpi, B: KvClient = TiKvClient> {
  /// Bound query parameters forwarded to runtime expression slots.
  pub param_li: Vec<OwnedDatum>,
  /// System-view host for system functions and `::regclass`.
  pub sys_host: Option<Rc<SysEvalHost<P>>>,
  /// Materialized rows of data-modifying CTEs shared across references.
  pub cte_state: CteStateMap,
  /// Spill and statistics settings.
  pub spill: SpillCfg,
  /// Session sequence state shared across statements and subplans.
  pub sequence_state: Option<Rc<RefCell<SequenceState<B>>>>,
  /// Session effect collector carrying the statement time zone.
  pub effect: Option<Rc<RefCell<EvalEffect>>>,
  /// Planner join-algorithm and runtime-filter decisions for this plan.
  pub reorder_report: Option<Rc<ReorderReport>>,
}

/// Build context of one DML leaf.
///
/// A data-modifying node binds its target row as depth-1 `OuterRef`s and may
/// carry subqueries that must run per locked row, so the leaf builder needs
/// both the enclosing-row stack and the shared subquery cell.
pub struct LeafBuildCtx<'a, B: KvClient = TiKvClient> {
  /// Enclosing-row stack of a correlated subplan.
  pub outer: Option<&'a OuterRowCell>,
  /// Shared results read by subquery slots of the leaf expressions.
  pub subquery_shared: &'a SubqueryCell,
  /// Correlated subqueries to re-evaluate per locked row.
  pub dml_correlated: Option<DmlCorrelatedSubquery<B>>,
}

/// Pre-aggregated inner scan and its wire partial-aggregate layout.
pub type ExistsPartialAggLeaf<B = TiKvClient> = (Box<PhysExec<B>>, PartialAggLayout);

/// Raw parts of one base-table scan eligible for batched primary-key probing.
pub struct PkScanPart<B: KvClient = TiKvClient> {
  /// Table store scanned by the probe.
  pub store: TableStore,
  /// Transaction shared with the statement.
  pub txn: Rc<Mutex<SqlTxn<B>>>,
  /// Projected columns in inner slot order.
  pub projection: Vec<ColId>,
  /// Local filter left on the scan after correlation stripping.
  pub residual: Option<Predicate>,
}

/// Builds one storage-backed or DML leaf.
///
/// Returning `None` asks the compiler to report the node as unsupported.
/// Implementations are static: the compiler is generic over the builder type
/// instead of carrying a boxed closure.
pub trait LeafBuilder<B: KvClient = TiKvClient> {
  /// Builds the leaf for `id`, or `None` when `id` is not a storage leaf.
  fn build_leaf(&mut self, plan: &PlanRef<'_>, id: PlanId) -> Result<Option<Box<PhysExec<B>>>>;

  /// Builds raw base-table scan parts for batched primary-key probing.
  ///
  /// Returns `None` when `id` is not an unpartitioned base-table scan or the
  /// builder cannot expose raw storage parts. Correlated `EXISTS` probes use
  /// these parts to scan outer key prefixes without rerunning the leaf plan.
  fn build_pk_scan_part(
    &mut self,
    _plan: &PlanRef<'_>,
    _id: PlanId,
  ) -> Result<Option<PkScanPart<B>>> {
    Ok(None)
  }

  /// Builds the leaf with the enclosing-row stack of a correlated subplan.
  ///
  /// Builders that evaluate expressions eagerly (for example set-returning
  /// table functions) override this to bind depth-1 `OuterRef`s. A builder
  /// that only reads storage ignores the extra context.
  fn build_leaf_with_outer(
    &mut self,
    plan: &PlanRef<'_>,
    id: PlanId,
    _outer: Option<&OuterRowCell>,
  ) -> Result<Option<Box<PhysExec<B>>>> {
    self.build_leaf(plan, id)
  }

  /// Builds a data-modifying leaf together with its per-row subquery plans.
  ///
  /// The default forwards only the enclosing-row stack, so a builder without
  /// DML support keeps its existing behaviour and the plain
  /// [`Self::build_leaf_with_outer`] path stays unchanged.
  fn build_leaf_with_ctx(
    &mut self,
    plan: &PlanRef<'_>,
    id: PlanId,
    ctx: LeafBuildCtx<'_, B>,
  ) -> Result<Option<Box<PhysExec<B>>>> {
    self.build_leaf_with_outer(plan, id, ctx.outer)
  }

  /// Replaces the bound plan whose expression tree leaves resolve against.
  ///
  /// The compiler may clone its plan to append pushed predicates. A leaf that
  /// evaluates residual predicates eagerly keeps the latest plan so newly
  /// appended expression nodes remain addressable.
  fn sync_plan(&mut self, _plan: &Rc<PlanIr>) {}

  /// Returns the partial aggregate layout when the TiKV leaf for `scan_id`
  /// already aggregated its input.
  ///
  /// The compiler consumes this to lower the local `Aggregate` above the scan
  /// as a merge of partial states instead of a raw aggregate over partial rows.
  fn partial_agg_layout(&self, _scan_id: PlanId) -> Option<PartialAggLayout> {
    None
  }

  /// Builds a pre-aggregated base-table scan for a decorrelated `EXISTS` subquery.
  ///
  /// `plan` carries only inner-local filter predicates on `scan_id`. Returning
  /// `Some((exec, layout))` replaces the raw inner scan with `GROUP BY` keys
  /// (for residual-free `EXISTS`) or `GROUP BY` keys plus `MIN`/`MAX` of the
  /// `<>`-compared column (for single-column `inner_col <> outer_col`).
  fn build_exists_partial_agg_leaf(
    &mut self,
    _plan: &PlanRef<'_>,
    _scan_id: PlanId,
    _spec: &ExistsPartialAggSpec,
  ) -> Result<Option<ExistsPartialAggLeaf<B>>> {
    Ok(None)
  }
}

impl<F, B: KvClient> LeafBuilder<B> for F
where
  F: FnMut(&PlanRef<'_>, PlanId) -> Result<Option<Box<PhysExec<B>>>>,
{
  #[inline]
  fn build_leaf(&mut self, plan: &PlanRef<'_>, id: PlanId) -> Result<Option<Box<PhysExec<B>>>> {
    self(plan, id)
  }
}

/// Compiles one plan with caller-provided leaf construction.
///
/// The leaf is shared so a correlated `LATERAL` or a recursive CTE can rebuild
/// its subplan once per iteration.
pub fn compile<D: SqlDialect, P: SysViewHostSpi, L: LeafBuilder>(
  plan: &PlanIr,
  leaf: Rc<RefCell<L>>,
) -> Result<PhysExec> {
  compile_rc::<D, P, L>(Rc::new(plan.clone()), leaf)
}

/// Compiles one plan for an explicit KV client type.
pub fn compile_as<D: SqlDialect, P: SysViewHostSpi, B: KvClient, L: LeafBuilder<B>>(
  plan: &PlanIr,
  leaf: Rc<RefCell<L>>,
) -> Result<PhysExec<B>> {
  compile_rc_as::<D, P, B, L>(Rc::new(plan.clone()), leaf)
}

/// Compiles one shared [`PlanIr`] without cloning the plan tree.
pub fn compile_rc<D: SqlDialect, P: SysViewHostSpi, L: LeafBuilder>(
  plan: Rc<PlanIr>,
  leaf: Rc<RefCell<L>>,
) -> Result<PhysExec> {
  compile_rc_as::<D, P, TiKvClient, L>(plan, leaf)
}

/// Compiles one shared plan for an explicit KV client type.
pub fn compile_rc_as<D: SqlDialect, P: SysViewHostSpi, B: KvClient, L: LeafBuilder<B>>(
  plan: Rc<PlanIr>,
  leaf: Rc<RefCell<L>>,
) -> Result<PhysExec<B>> {
  Compiler::<D, P, L, B>::new_rc(plan, leaf).build_root()
}

type CompiledAggSpec = (Vec<u32>, Vec<AggSpec>, Vec<SqlType>);
type DecorrelatedInner<B> = (Box<PhysExec<B>>, Vec<ScalarExpr>, Vec<OuterKeyExpr>);

/// Materialized rows of one data-modifying CTE shared across references.
pub type CteRowState = Rc<RefCell<Option<Vec<DataRow>>>>;
/// Data-modifying CTE plan to buffered rows.
pub type CteStateMap = HashMap<PlanId, CteRowState>;

/// Plan-to-physical lowering state.
pub struct Compiler<D: SqlDialect, P: SysViewHostSpi, L, B: KvClient = TiKvClient>
where
  L: LeafBuilder<B>,
{
  plan: Rc<PlanIr>,
  leaf: Rc<RefCell<L>>,
  /// Reusable evaluation buffers shared by every expression of this plan.
  scratch: Rc<RefCell<EvalScratch>>,
  /// Monotonic identity of this plan's scratch, immune to heap reuse.
  plan_seq: u64,
  /// Subquery results shared by every expression of this plan.
  subquery_shared: SubqueryCell,
  /// Enclosing rows shared by a rebuilt correlated subplan.
  outer_shared: Option<OuterRowCell>,
  /// Work table of a recursive CTE step.
  delta: Option<Rc<RefCell<Vec<DataRow>>>>,
  /// Recursive CTE reference that lowers to the work-table leaf.
  recursive_id: Option<PlanId>,
  /// Output types of the recursive work table.
  recursive_ty: Vec<SqlType>,
  /// Bound query parameters forwarded to runtime expression slots.
  param_li: Vec<OwnedDatum>,
  /// Subquery plan IDs lowered to per-row correlated execution.
  correlated_set: HashSet<PlanId>,
  /// Materialized rows of data-modifying CTEs shared across references.
  cte_state: CteStateMap,
  /// Optional system-view host for system functions and `::regclass`.
  sys_host: Option<Rc<SysEvalHost<P>>>,
  /// Session effect collector, independent of the system-view host so ordinary
  /// table queries still see the session time zone.
  effect: Option<Rc<RefCell<EvalEffect>>>,
  /// Directory external operators spill into; `None` keeps runs in memory.
  spill_dir: Option<PathBuf>,
  /// Spill threshold; zero falls back to the executor `work_mem`.
  spill_work_mem: usize,
  /// Shared DAG runtime counter sink.
  dag_stat: Option<Rc<RefCell<DagRuntimeStat>>>,
  /// Session sequence state shared across statements and subplans.
  sequence_state: Option<Rc<RefCell<SequenceState<B>>>>,
  /// Leaf executors pre-built during compile-time property checks (such as
  /// `runtime_ordered_input`) so single-consumption leaf builders are called once.
  prebuilt_leaf: HashMap<PlanId, PhysExec<B>>,
  /// Planner join-algorithm and runtime-filter decisions for this plan.
  reorder_report: Option<Rc<ReorderReport>>,
  /// Compile-time dialect marker.
  _dialect: PhantomData<D>,
}

/// Builds a literal table together with a fresh monotonic plan identity.
fn scratch_of(plan: &PlanIr) -> (Rc<RefCell<EvalScratch>>, u64) {
  let plan_seq = next_plan_seq();
  let scratch = EvalScratch::with_owner(&PlanIr::as_ref(plan), plan_seq);
  (Rc::new(RefCell::new(scratch)), plan_seq)
}

impl<D: SqlDialect, P: SysViewHostSpi, L, B: KvClient> Compiler<D, P, L, B>
where
  L: LeafBuilder<B>,
{
  /// Reads one shared enclosing-row stack for a root plan that is itself a
  /// correlated subquery.
  #[must_use]
  pub fn with_outer_shared(mut self, outer: OuterRowCell) -> Self {
    self.outer_shared = Some(outer);
    self
  }
}
