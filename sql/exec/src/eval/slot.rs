/// Scalar subquery results shared by one compiled plan.
pub type SubqueryCell = Rc<RefCell<Vec<OwnedDatum>>>;

/// Enclosing rows shared by a correlated subplan.
pub type OuterRowCell = Rc<RefCell<Vec<Vec<OwnedDatum>>>>;

/// Values a row can supply to the runtime slot of one expression.
#[derive(Debug, Clone, Default)]
pub struct SlotValue {
  /// Bound query parameters, indexed by parameter id.
  pub param_li: Vec<OwnedDatum>,
  /// Aggregate results, indexed by aggregate-item id.
  pub agg_li: Vec<OwnedDatum>,
  /// Window results, indexed by window-item id.
  pub window_li: Vec<OwnedDatum>,
  /// Enclosing-scope rows, outermost last.
  pub outer_li: Vec<Vec<OwnedDatum>>,
  /// Scalar results of subqueries, indexed by subquery reference.
  pub subquery_li: Vec<OwnedDatum>,
  /// Subquery results shared by every expression compiled from one plan.
  pub subquery_shared: Option<SubqueryCell>,
  /// Enclosing rows shared by a correlated subplan.
  pub outer_shared: Option<OuterRowCell>,
  /// Maps logical expression column indexes onto a compact payload row.
  ///
  /// Hash-decorrelated subqueries with residual predicates store only the
  /// inner columns those predicates read; evaluation reads the original
  /// column index through this map instead of rebuilding the expression.
  pub col_map: Option<Rc<Vec<u32>>>,
  /// Reusable evaluation buffers shared by one compiled plan.
  pub scratch: Option<Rc<RefCell<EvalScratch>>>,
  /// Monotonic identity of the plan owning `scratch`, or zero for an
  /// ad-hoc expression whose scratch is not reused across plans.
  pub plan_seq: u64,
  /// Session effect collector carrying the statement time zone, so a
  /// constant-folding evaluation outside `ExecContext` still sees it.
  pub effect: Option<Rc<RefCell<EvalEffect>>>,
}

impl PartialEq for SlotValue {
  fn eq(&self, other: &Self) -> bool {
    self.param_li == other.param_li
      && self.agg_li == other.agg_li
      && self.window_li == other.window_li
      && self.outer_li == other.outer_li
      && self.subquery_li == other.subquery_li
      && self.subquery_shared == other.subquery_shared
      && self.outer_shared == other.outer_shared
      && self.col_map == other.col_map
      && self.scratch == other.scratch
      && self.plan_seq == other.plan_seq
    // `effect` carries session state, not identity: two otherwise equal slots
    // stay equal across a `SET TIME ZONE` between statements.
  }
}

impl SlotValue {
  /// Borrows one parameter.
  pub fn param(&self, id: u32) -> &OwnedDatum {
    self.param_li.get(id as usize).unwrap_or(&OwnedDatum::Null)
  }
}

/// Converts one bound literal into an owned datum.
pub fn literal_datum(value: &BoundValue) -> OwnedDatum {
  match value {
    BoundValue::Text(text) => OwnedDatum::Text(text.clone().into()),
    BoundValue::Bytea(raw) => OwnedDatum::Bytea(raw.clone().into()),
    BoundValue::Numeric(text) => match BigDecimal::from_str(text) {
      Ok(decimal) => OwnedDatum::Numeric(SqlDecimal::finite(decimal)),
      Err(_) => OwnedDatum::Text(text.clone().into()),
    },
    BoundValue::Date(day) => OwnedDatum::Date(*day),
    BoundValue::Timestamp(micro) => {
      OwnedDatum::timestamp_micros(*micro).unwrap_or(OwnedDatum::Null)
    }
    BoundValue::Interval(interval) => OwnedDatum::Interval(*interval),
  }
}

/// Resolves one runtime slot to a datum borrowed from the slot values.
fn slot_datum<'a>(
  entry: &'a Slot,
  literal: Option<&'a OwnedDatum>,
  slot: &'a SlotValue,
) -> Result<Datum<'a>> {
  match entry {
    Slot::Literal(_) => Ok(literal.map_or(Datum::Null, OwnedDatum::as_datum)),
    Slot::Param(id) => Ok(slot.param(*id).as_datum()),
    Slot::Aggregate(id) => Ok(
      slot
        .agg_li
        .get(*id as usize)
        .map_or(Datum::Null, OwnedDatum::as_datum),
    ),
    Slot::Window(id) => Ok(
      slot
        .window_li
        .get(*id as usize)
        .map_or(Datum::Null, OwnedDatum::as_datum),
    ),
    Slot::Subquery(reference) => Ok(
      slot
        .subquery_li
        .get(reference.plan.index())
        .map_or(Datum::Null, OwnedDatum::as_datum),
    ),
    Slot::OuterRef(reference) => {
      let depth = usize::from(reference.depth.saturating_sub(1));
      Ok(
        slot
          .outer_li
          .get(depth)
          .or_else(|| slot.outer_li.last())
          .and_then(|row| row.get(reference.col_slot as usize))
          .map_or(Datum::Null, OwnedDatum::as_datum),
      )
    }
  }
}

/// Expands one plan slot table into the kernel's slot-aligned constant vector.
///
/// `core/expr` reads `ExprNode::Param(slot)` as a direct index into the
/// constant vector, while plan IR stores global slot ids that bound literals
/// share. The vector therefore holds one entry per slot with every literal
/// expanded in place; a caller that passes bare parameters instead silently
/// reads the wrong value whenever a literal occupies an earlier slot.
///
/// On success the expanded values live in `out` and the returned view borrows
/// them until `out` changes again. `None` means the plan references a slot
/// kind the caller cannot resolve here, so the caller must keep the per-row
/// scalar path.
pub(crate) fn slot_aligned_param_li<'a>(
  slot: &'a SlotValue,
  plan: &PlanRef<'_>,
  out: &'a mut Vec<OwnedDatum>,
) -> Option<Vec<Datum<'a>>> {
  let resolvable = |entry: &Slot| matches!(entry, Slot::Literal(_) | Slot::Param(_));
  if !plan.slot_li.iter().all(resolvable) {
    return None;
  }
  out.clear();
  out.extend(plan.slot_li.iter().map(|entry| match entry {
    Slot::Literal(value) => literal_datum(value),
    Slot::Param(id) => slot.param(*id).clone(),
    _ => OwnedDatum::Null,
  }));
  Some(out.iter().map(OwnedDatum::as_datum).collect())
}

/// Resolves one slot into an owned datum, consulting shared state first.
fn slot_owned(entry: &Slot, literal: Option<&OwnedDatum>, slot: &SlotValue) -> Result<OwnedDatum> {
  match entry {
    Slot::Subquery(reference) => {
      if let Some(shared) = &slot.subquery_shared {
        return Ok(
          shared
            .borrow()
            .get(reference.plan.index())
            .cloned()
            .unwrap_or(OwnedDatum::Null),
        );
      }
      Ok(
        slot
          .subquery_li
          .get(reference.plan.index())
          .cloned()
          .unwrap_or(OwnedDatum::Null),
      )
    }
    Slot::OuterRef(reference) => {
      if slot.outer_li.is_empty()
        && let Some(shared) = &slot.outer_shared
      {
        let depth = usize::from(reference.depth.saturating_sub(1));
        let stack = shared.borrow();
        return Ok(
          stack
            .get(depth)
            .or_else(|| stack.last())
            .and_then(|row| row.get(reference.col_slot as usize))
            .cloned()
            .unwrap_or(OwnedDatum::Null),
        );
      }
      Ok(OwnedDatum::from(slot_datum(entry, literal, slot)?))
    }
    _ => Ok(OwnedDatum::from(slot_datum(entry, literal, slot)?)),
  }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
struct ExprScanMeta {
  max_col: Option<usize>,
  max_slot: Option<usize>,
  has_sys: bool,
}

/// Reusable buffers for per-row expression evaluation.
///
/// The literal table and per-expression scan metadata only change when the
/// operator is recompiled, and [`RegexStore`] stays warm across every row.
#[derive(Debug, Clone, Default)]
pub struct EvalScratch {
  literal_li: Vec<Option<OwnedDatum>>,
  has_sys_expr: bool,
  node_cnt: usize,
  slot_cnt: usize,
  root: u32,
  /// Monotonic identity of the plan that owns this scratch.
  owner_seq: u64,
  sys_flag_li: Vec<bool>,
  regex: RefCell<RegexStore>,
  meta_map: HashMap<u32, ExprScanMeta>,
  lane_override_li: Vec<OwnedDatum>,
}

impl PartialEq for EvalScratch {
  fn eq(&self, other: &Self) -> bool {
    self.literal_li == other.literal_li
      && self.has_sys_expr == other.has_sys_expr
      && self.node_cnt == other.node_cnt
      && self.owner_seq == other.owner_seq
  }
}

thread_local! {
  /// Next monotonic plan identity used to invalidate a reused scratch.
  ///
  /// A raw arena pointer is not a stable identity: a later `PlanIr` can reuse
  /// the same heap address, which would make a stale literal table look valid.
  /// Execution is thread-per-core, so a cell suffices.
  static NEXT_PLAN_SEQ: Cell<u64> = const { Cell::new(1) };
}

/// Allocates a fresh plan identity that is never reused on this core.
pub(crate) fn next_plan_seq() -> u64 {
  NEXT_PLAN_SEQ.with(|seq| {
    let value = seq.get();
    seq.set(value.saturating_add(1));
    value
  })
}

/// Reads one field of an encoded composite row through the dialect host.
///
/// A `NULL` record yields `NULL` for every field, matching PostgreSQL
/// `ExecEvalFieldSelect`. The zero-based index and the declared field type are
/// forwarded so the host validates the wire payload against the plan.
fn eval_record_field<P: SysViewHostSpi>(
  host: &SysEvalHost<P>,
  arg_li: &[OwnedDatum],
  target_ty: SqlType,
) -> Result<OwnedDatum> {
  let [record, index] = arg_li else {
    return Err(Error::Invalid(
      "record field requires a composite row and a zero-based index",
    ));
  };
  if record.is_null() {
    return Ok(OwnedDatum::Null);
  }
  let OwnedDatum::Int4(index) = index else {
    return Err(Error::Invalid("record field index must be int4"));
  };
  let index =
    usize::try_from(*index).map_err(|_| Error::Invalid("record field index is negative"))?;
  let OwnedDatum::Bytea(payload) = record else {
    return Err(Error::Invalid("composite row is not a record payload"));
  };
  host.decode_record_field(payload.as_slice(), index, target_ty)
}
