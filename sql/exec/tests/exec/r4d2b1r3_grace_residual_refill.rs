//! r4d2b1r3: streaming observation regressions of the executor.
//!
//! Pins the review round: a row-`IN` probe evaluates its volatile left tuple
//! once per outer row instead of once per candidate batch, a table-function
//! result is metered while it is generated instead of after its lanes were
//! materialized, and a Grace join residual that reports `SequenceRefill`
//! reserves the missing value and replays the handout instead of failing the
//! join.

use core::cell::{Cell, RefCell};
use std::{collections::VecDeque, env, error, fs, process, rc::Rc, vec::IntoIter};

use anydb_base::{OwnedDatum, SchemaId, SqlArray, TimeoutBudget};
use anydb_exec::{
  BoundScalar, DEFAULT_CHUNK_ROW_CNT, DataRow, DeltaExec, Error as ExecError, ExecContext,
  ExecutorMeta, HashJoinExec, HioSpillDevice, JoinKind, PhysExec, Predicate, Result as ExecResult,
  ScalarExpr, SpillManager, SubqueryCell, SubqueryExec, SubqueryPlan, SysEvalHost, SysViewHostSpi,
  TableFuncExec, TableFuncSpec, ValuesExec,
};
use anydb_expr::{ExprNode, FuncId};
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_plan::{ExprTy, PlanIr, SubqueryKind, TableFunc};
use anydb_spi_type::SqlType;
use anydb_sql_dialect::{NoSysView, PgDialect, SysViewProviderSpi};
use hio::Runtime;

type TestResult = Result<(), Box<dyn error::Error>>;

fn int(value: i64) -> OwnedDatum {
  OwnedDatum::Int8(value)
}

fn values(row_li: Vec<DataRow>) -> Box<PhysExec<ScopedMemKvStore>> {
  Box::new(PhysExec::Values(ValuesExec::new(
    vec![SqlType::Int8],
    row_li,
  )))
}

fn hio_spill(work_mem: usize) -> SpillManager<HioSpillDevice> {
  let root = env::temp_dir().join(format!("anydb-exec-spill-{}", process::id()));
  fs::create_dir_all(&root).ok();
  SpillManager::new(HioSpillDevice::new(root), work_mem)
}

/// Sequence-counting session host backing the volatile and refill scenarios.
///
/// `row_seq` hands out one increasing value per call. `nextval` implements the
/// cooperative refill protocol: a drained queue reports `SequenceRefill`,
/// `refill_sequence` queues the next reserved value, and the eval replay
/// buffer returns the values of the failed attempt before the queue is touched
/// again.
struct MockSeqHost {
  /// Next value of the `row_seq` counter.
  seq_next: Cell<i64>,
  /// Values queued by refill reservations, consumed in arrival order.
  queued: RefCell<VecDeque<i64>>,
  /// Values handed out during the current retryable evaluation.
  replay: RefCell<Vec<i64>>,
  /// Replayed values the current evaluation already consumed.
  cursor: Cell<usize>,
  /// Every value handed out by a queue pop, in order.
  handed: RefCell<Vec<i64>>,
  /// Values served by successive refill reservations.
  refill_value_li: Vec<i64>,
  /// Next refill reservation to serve.
  refill_cursor: Cell<usize>,
  /// Number of refill reservations.
  refill_cnt: Cell<usize>,
}

impl MockSeqHost {
  /// Builds the host with a pre-queued batch and one value per reservation.
  fn new(queued_li: Vec<i64>, refill_value_li: Vec<i64>) -> Self {
    Self {
      seq_next: Cell::new(1),
      queued: RefCell::new(queued_li.into()),
      replay: RefCell::default(),
      cursor: Cell::new(0),
      handed: RefCell::default(),
      refill_value_li,
      refill_cursor: Cell::new(0),
      refill_cnt: Cell::new(0),
    }
  }
}

impl SysViewProviderSpi for MockSeqHost {
  fn is_system_schema(_schema: &str) -> bool {
    false
  }
  fn implicit_system_schema() -> Option<&'static str> {
    None
  }
  fn system_schema_id() -> SchemaId {
    SchemaId::new(0)
  }
  fn system_schema_name() -> &'static str {
    ""
  }
  fn is_system_relation(_schema: &str, _name: &str) -> bool {
    false
  }
  fn is_billing_view(_view_id: u32) -> bool {
    false
  }
  fn is_org_scope_view(_view_id: u32) -> bool {
    false
  }
  fn is_readonly_system_id(_id: u32) -> bool {
    false
  }
}

impl SysViewHostSpi for MockSeqHost {
  type ScanCursor = IntoIter<DataRow>;

  fn eval_builtin(&self, name: &str, _arg_li: &[OwnedDatum]) -> ExecResult<OwnedDatum> {
    if name == "row_seq" {
      let value = self.seq_next.get();
      self.seq_next.set(value.saturating_add(1));
      return Ok(OwnedDatum::Int8(value));
    }
    if name == "nextval" {
      // Replay first: the failed attempt's handouts must not re-consume.
      let replay = self.replay.borrow_mut();
      let cursor = self.cursor.get();
      if let Some(value) = replay.get(cursor).copied() {
        self.cursor.set(cursor.saturating_add(1));
        return Ok(OwnedDatum::Int8(value));
      }
      drop(replay);
      let Some(value) = self.queued.borrow_mut().pop_front() else {
        return Err(ExecError::SequenceRefill);
      };
      self.replay.borrow_mut().push(value);
      self.cursor.set(cursor.saturating_add(1));
      self.handed.borrow_mut().push(value);
      return Ok(OwnedDatum::Int8(value));
    }
    Ok(OwnedDatum::Null)
  }

  fn resolve_relation_id(&self, _text: &str) -> ExecResult<u32> {
    Ok(0)
  }

  fn resolve_namespace_id(&self, _text: &str) -> ExecResult<u32> {
    Err(ExecError::Invalid("regnamespace resolution is unavailable"))
  }

  fn resolve_reg_id(&self, _target: SqlType, _text: &str) -> ExecResult<u32> {
    Err(ExecError::Invalid("reg* name resolution is unavailable"))
  }

  fn render_reg_name(&self, _target: SqlType, _oid: u32) -> ExecResult<String> {
    Err(ExecError::Invalid("reg* rendering is unavailable"))
  }

  fn encode_record(&self, _field_li: &[(SqlType, OwnedDatum)]) -> ExecResult<OwnedDatum> {
    Err(ExecError::Invalid("composite rows are unsupported"))
  }

  fn render_record_text(&self, _payload: &[u8]) -> ExecResult<String> {
    Err(ExecError::Invalid("composite rows are unsupported"))
  }

  fn setting(&self, _name: &str) -> Option<String> {
    None
  }

  fn open_scan(&self, _view_id: u32, _key_opt: Option<u32>) -> ExecResult<Self::ScanCursor> {
    Ok(Vec::new().into_iter())
  }

  fn sync_plugin_guc(&self, _name: &str, _value: &str) {}

  fn eval_typeof(&self, _value: &OwnedDatum, _fallback_ty: SqlType) -> ExecResult<OwnedDatum> {
    Ok(OwnedDatum::Null)
  }

  async fn wait_advisory(&self) -> ExecResult<()> {
    Ok(())
  }

  async fn refill_sequence(&self) -> ExecResult<()> {
    self.refill_cnt.set(self.refill_cnt.get().saturating_add(1));
    let cursor = self.refill_cursor.get();
    self.refill_cursor.set(cursor.saturating_add(1));
    if let Some(value) = self.refill_value_li.get(cursor).copied() {
      self.queued.borrow_mut().push_back(value);
    }
    Ok(())
  }

  fn begin_eval(&self) {
    self.replay.borrow_mut().clear();
    self.cursor.set(0);
  }

  fn reset_eval_cursor(&self) {
    self.cursor.set(0);
  }

  fn finish_eval(&self) {
    self.replay.borrow_mut().clear();
    self.cursor.set(0);
  }
}

/// One bound call of an argument-less session builtin.
fn sys_call_expr(name: &str) -> ScalarExpr {
  let mut plan = PlanIr::new();
  let call = plan
    .push_expr(
      ExprNode::FuncCall {
        id: FuncId::ExtFunc,
        arg_li: 0..0,
      },
      ExprTy {
        sql_type: SqlType::Int8,
        nullable: false,
      },
    )
    .expect("push call");
  plan.set_func_name(call, name).expect("set func name");
  ScalarExpr::Bound(Box::new(BoundScalar {
    plan: Rc::new(plan),
    expr: call,
    slot: Rc::new(Default::default()),
  }))
}

/// One row-`IN` plan whose candidates drain through several batches.
fn row_in_plan(
  left: ScalarExpr,
  candidate_li: Vec<DataRow>,
  index: usize,
) -> SubqueryPlan<ScopedMemKvStore> {
  SubqueryPlan {
    kind: SubqueryKind::RowIn,
    left_li: vec![left],
    elem_ty: SqlType::Unknown,
    child: Box::new(PhysExec::Delta(DeltaExec::new(
      Rc::new(RefCell::new(candidate_li)),
      vec![SqlType::Int8],
    ))),
    index,
  }
}

/// Drains one subquery pre-pass over a single outer row and reads the slots.
async fn subquery_slot_li<P: SysViewHostSpi>(
  plan_li: Vec<SubqueryPlan<ScopedMemKvStore>>,
  ctx: &mut ExecContext<PgDialect, P, ScopedMemKvStore>,
) -> ExecResult<Vec<OwnedDatum>> {
  let shared = SubqueryCell::default();
  let mut exec = PhysExec::Subquery(Box::new(SubqueryExec::new(
    values(vec![vec![int(0)]]),
    plan_li,
    Rc::clone(&shared),
    vec![SqlType::Int8],
  )));
  while exec.next_chunk(ctx).await?.is_some() {}
  Ok(shared.borrow().clone())
}

#[test]
fn row_in_probe_evaluates_a_volatile_left_tuple_once() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let host = Rc::new(SysEvalHost::new(MockSeqHost::new(Vec::new(), Vec::new())));
    // The candidates drain as a 1 024-row batch plus a 1-row batch, and only
    // the second batch holds the tuple the first evaluation produced. A probe
    // that re-evaluated the volatile operand per batch would hand out a new
    // counter value there and miss the match.
    let mut candidate_li = vec![vec![int(0)]; DEFAULT_CHUNK_ROW_CNT];
    candidate_li.push(vec![int(1)]);
    let plan = row_in_plan(sys_call_expr("row_seq"), candidate_li, 0);
    let mut ctx =
      ExecContext::<PgDialect, MockSeqHost, ScopedMemKvStore>::new_in(TimeoutBudget::empty())
        .with_sys_host(Rc::clone(&host));
    let slot_li = subquery_slot_li(vec![plan], &mut ctx).await?;
    assert_eq!(
      slot_li[0],
      OwnedDatum::Bool(true),
      "the first handed value matches in the second batch"
    );
    assert_eq!(
      host.provider.seq_next.get(),
      2,
      "the volatile left operand was evaluated exactly once"
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

/// Drains one operator, returning every row and the per-pull batch sizes.
async fn drain_with_batch_li(
  exec: &mut PhysExec<ScopedMemKvStore>,
  ctx: &mut ExecContext<PgDialect, NoSysView, ScopedMemKvStore>,
) -> ExecResult<(Vec<DataRow>, Vec<usize>)> {
  let mut row_li = Vec::new();
  let mut batch_size_li = Vec::new();
  while let Some(chunk) = exec.next_chunk(ctx).await? {
    let row_li_of_batch = chunk.row_iter().collect::<Vec<_>>();
    batch_size_li.push(row_li_of_batch.len());
    row_li.extend(row_li_of_batch);
  }
  Ok((row_li, batch_size_li))
}

#[test]
fn table_func_series_streams_ordinality_and_inferred_types() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let spec = TableFuncSpec {
      func: TableFunc::GenerateSeries,
      arg_li: vec![ScalarExpr::Const(int(1)), ScalarExpr::Const(int(1_500))],
      col_def_li: Vec::new(),
      ordinality: true,
      col_len: 1,
      out_ty: vec![SqlType::Unknown],
      ext_name: None,
      sql_srf_row_li: None,
    };
    let mut exec = PhysExec::TableFunc(Box::new(TableFuncExec::new(spec)));
    let mut ctx =
      ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new_in(TimeoutBudget::empty());
    let (row_li, batch_size_li) = drain_with_batch_li(&mut exec, &mut ctx).await?;
    assert_eq!(row_li.len(), 1_500, "the whole series drains");
    assert_eq!(row_li.first(), Some(&vec![int(1), int(1)]));
    assert_eq!(row_li.last(), Some(&vec![int(1_500), int(1_500)]));
    assert!(
      batch_size_li
        .iter()
        .all(|size| *size <= DEFAULT_CHUNK_ROW_CNT),
      "every batch stays bounded: {batch_size_li:?}"
    );
    // The declared `Unknown` column inferred its type from the first value,
    // and the ordinality column is bigint, exactly as before.
    assert_eq!(exec.out_ty(), &[SqlType::Int8, SqlType::Int8]);
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn table_func_unnest_drains_ragged_lanes_with_padding() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let item_li: Vec<OwnedDatum> = (1..=3).map(int).collect();
    let array = OwnedDatum::Array(SqlArray::from_owned_slice(SqlType::Int8, &item_li)?);
    let spec = TableFuncSpec {
      func: TableFunc::Unnest,
      arg_li: vec![ScalarExpr::Const(array), ScalarExpr::Const(int(7))],
      col_def_li: Vec::new(),
      ordinality: false,
      col_len: 1,
      out_ty: vec![SqlType::Unknown, SqlType::Unknown],
      ext_name: None,
      sql_srf_row_li: None,
    };
    let mut exec = PhysExec::TableFunc(Box::new(TableFuncExec::new(spec)));
    let mut ctx =
      ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new_in(TimeoutBudget::empty());
    let (row_li, _) = drain_with_batch_li(&mut exec, &mut ctx).await?;
    // The longer lane decides the row count and the shorter lane pads.
    assert_eq!(
      row_li,
      vec![
        vec![int(1), int(7)],
        vec![int(2), OwnedDatum::Null],
        vec![int(3), OwnedDatum::Null],
      ]
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn table_func_sql_srf_fails_fast_while_shaping_over_work_mem() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    // Wide text payloads push the real row weight past a 64-byte budget long
    // before the row count does, so shaping must charge every row and fail
    // fast instead of retaining the whole payload.
    let wide = OwnedDatum::Text("y".repeat(100).into());
    let raw_row_li: Vec<DataRow> = (0..30).map(|_| vec![wide.clone()]).collect();
    let spec = TableFuncSpec {
      func: TableFunc::ExtSrf,
      arg_li: Vec::new(),
      col_def_li: Vec::new(),
      ordinality: false,
      col_len: 1,
      out_ty: vec![SqlType::Unknown],
      ext_name: None,
      sql_srf_row_li: Some(raw_row_li),
    };
    let mut ctx =
      ExecContext::<PgDialect, NoSysView, ScopedMemKvStore>::new_in(TimeoutBudget::empty())
        .with_work_mem(64);
    let mut exec = PhysExec::TableFunc(Box::new(TableFuncExec::new(spec)));
    let err = exec.next_chunk(&mut ctx).await.expect_err("over budget");
    assert!(
      matches!(err, ExecError::WorkMemExceeded),
      "srf shaping charges real rows: {err:?}"
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}

#[test]
fn grace_residual_refills_sequence_and_replays_the_failed_handout() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    // The session queue starts with 100 and every refill reservation queues
    // 300, then 400, then 500. The first probe row consumes 100, fails its
    // second `nextval`, reserves 300 and must replay 100 instead of popping
    // again; the second row reserves twice the same way. A probe without
    // replay would pop 300 against column zero and drop the row.
    let host = Rc::new(SysEvalHost::new(MockSeqHost::new(
      vec![100],
      vec![300, 400, 500],
    )));
    let build = values(vec![vec![int(7)]]);
    let probe = Box::new(PhysExec::Values(ValuesExec::new(
      vec![SqlType::Int8, SqlType::Int8, SqlType::Int8],
      vec![
        vec![int(100), int(300), int(7)],
        vec![int(400), int(500), int(7)],
      ],
    )));
    let nextval = sys_call_expr("nextval");
    let residual = Predicate::And(vec![
      Predicate::Eq(nextval.clone(), ScalarExpr::Col(0)),
      Predicate::Eq(nextval, ScalarExpr::Col(1)),
    ]);
    let mut exec = PhysExec::HashJoin(Box::new(
      HashJoinExec::new(
        build,
        probe,
        vec![ScalarExpr::Col(0)],
        vec![ScalarExpr::Col(2)],
        JoinKind::Inner,
        vec![SqlType::Int8, SqlType::Int8, SqlType::Int8, SqlType::Int8],
      )
      .with_work_mem(1)
      .with_spill(hio_spill(1))
      .with_probe_spill(hio_spill(1))
      .with_residual(residual),
    ));
    let mut ctx =
      ExecContext::<PgDialect, MockSeqHost, ScopedMemKvStore>::new_in(TimeoutBudget::empty())
        .with_sys_host(Rc::clone(&host));
    let mut row_li = Vec::new();
    while let Some(chunk) = exec.next_chunk(&mut ctx).await? {
      row_li.extend(chunk.row_iter());
    }
    assert_eq!(
      row_li,
      vec![
        vec![int(100), int(300), int(7), int(7)],
        vec![int(400), int(500), int(7), int(7)],
      ],
      "both probe rows survive their refills"
    );
    assert_eq!(host.provider.refill_cnt.get(), 3, "one refill per miss");
    assert_eq!(
      *host.provider.handed.borrow(),
      vec![100, 300, 400, 500],
      "a replayed call consumes no extra value"
    );
    Ok::<(), Box<dyn error::Error>>(())
  }))?;
  Ok(())
}
