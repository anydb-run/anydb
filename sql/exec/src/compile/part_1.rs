/// Join key expressions for the build and probe sides.
type KeyPairLi = (Vec<ScalarExpr>, Vec<ScalarExpr>);

/// Slot lane, first appended column and item index per lane position.
type LaneInfo = (SlotLane, usize, Vec<u32>);

/// Builds one storage-backed or DML leaf.
///
/// Returning `None` asks the compiler to report the node as unsupported.
pub type LeafFn = dyn FnMut(&PlanRef<'_>, PlanId) -> Result<Option<Box<PhysExec>>>;

/// Compiles one plan with caller-provided leaf construction.
///
/// The leaf is shared so a correlated `LATERAL` or a recursive CTE can rebuild
/// its subplan once per iteration.
pub fn compile(plan: &PlanIr, leaf: Rc<RefCell<LeafFn>>) -> Result<PhysExec> {
  compile_rc(Rc::new(plan.clone()), leaf)
}

/// Compiles one shared [`PlanIr`] without cloning the plan tree.
pub fn compile_rc(plan: Rc<PlanIr>, leaf: Rc<RefCell<LeafFn>>) -> Result<PhysExec> {
  Compiler::<PgDialect, NoSysViewProvider>::new_rc(plan, leaf).build_root()
}

type CompiledAggSpec = (Vec<u32>, Vec<AggSpec>, Vec<SqlType>);
type DecorrelatedInner = (Box<PhysExec>, Vec<ScalarExpr>, Vec<OuterKeyExpr>);

/// Materialized rows of one data-modifying CTE shared across references.
pub type CteRowState = Rc<RefCell<Option<Vec<DataRow>>>>;
/// Data-modifying CTE plan to buffered rows.
pub type CteStateMap = HashMap<PlanId, CteRowState>;

/// Plan-to-physical lowering state.
pub struct Compiler<D: SqlDialect = PgDialect, P: SysViewHostSpi = NoSysViewProvider> {
  plan: Rc<PlanIr>,
  leaf: Rc<RefCell<LeafFn>>,
  /// Reusable evaluation buffers shared by every expression of this plan.
  scratch: Rc<RefCell<EvalScratch>>,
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
  /// Compile-time dialect marker.
  _dialect: PhantomData<D>,
}

/// Builds a literal table for one plan.
fn scratch_of(plan: &PlanIr) -> Rc<RefCell<EvalScratch>> {
  Rc::new(RefCell::new(EvalScratch::new(&PlanIr::as_ref(plan))))
}
