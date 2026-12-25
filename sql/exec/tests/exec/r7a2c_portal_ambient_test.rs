//! r7a2c: a resumed portal republishes its current ExecContext budget and abort.

use core::{
  cell::RefCell,
  future::Future,
  pin::Pin,
  task::{Context, Poll},
};
use std::{
  error,
  rc::Rc,
  time::{Duration, Instant},
  vec::IntoIter,
};

use anydb_base::{OwnedDatum, SchemaId, SqlType, TimeoutBudget};
use anydb_exec::{
  BoundScalar, DEFAULT_CHUNK_ROW_CNT, DataChunk, DataRow, Error as ExecError, ExecContext,
  PhysExec, ProjectExec, ScalarExpr, SlotValue, SortKeySpec, SortedExec, SyncCheckpoint,
  SysEvalHost, SysViewHostSpi, ValuesExec,
};
use anydb_expr::{ExprId, ExprNode, FuncId};
use anydb_mock_kv::spi::ScopedMemKvStore;
use anydb_plan::{ExprTy, PlanIr};
use anydb_spi_plugin::{PluginFuncDef, PluginScope};
use anydb_spi_type::SqlType as SpiSqlType;
use anydb_sql_dialect::{PgDialect, SysViewProviderSpi};
use hio::{
  MockRuntime,
  rt::tuning::{preempt_slice_ns, set_preempt_slice_ns},
};
use hio_sync::{AbortSource, AbortToken};

use crate::plugin_reg::TestPluginRegistry;

type TestResult = Result<(), Box<dyn error::Error>>;
type ChunkResult = Result<Option<DataChunk>, ExecError>;

#[derive(Clone)]
struct ProbeSnapshot {
  deadline: Option<Instant>,
  abort: Option<AbortToken>,
}

thread_local! {
  static PROBE_SNAPSHOT: RefCell<Option<ProbeSnapshot>> = const { RefCell::new(None) };
  static PROBE_LOG: RefCell<Vec<ProbeSnapshot>> = const { RefCell::new(Vec::new()) };
}

struct AmbientHost;

impl SysViewProviderSpi for AmbientHost {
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

impl SysViewHostSpi for AmbientHost {
  type ScanCursor = IntoIter<DataRow>;

  fn eval_builtin(&self, _name: &str, _arg_li: &[OwnedDatum]) -> Result<OwnedDatum, ExecError> {
    Err(ExecError::Invalid("unexpected builtin"))
  }

  fn resolve_relation_id(&self, _text: &str) -> Result<u32, ExecError> {
    Err(ExecError::Invalid("no relation"))
  }

  fn resolve_namespace_id(&self, _text: &str) -> Result<u32, ExecError> {
    Err(ExecError::Invalid("no namespace"))
  }

  fn resolve_reg_id(&self, _target: SqlType, _text: &str) -> Result<u32, ExecError> {
    Err(ExecError::Invalid("no reg"))
  }

  fn render_reg_name(&self, _target: SqlType, _oid: u32) -> Result<String, ExecError> {
    Err(ExecError::Invalid("no reg"))
  }

  fn encode_record(&self, _field_li: &[(SqlType, OwnedDatum)]) -> Result<OwnedDatum, ExecError> {
    Err(ExecError::Invalid("no record"))
  }

  fn render_record_text(&self, _payload: &[u8]) -> Result<String, ExecError> {
    Err(ExecError::Invalid("no record"))
  }

  fn setting(&self, _name: &str) -> Option<String> {
    None
  }

  fn open_scan(&self, _view_id: u32, _key_opt: Option<u32>) -> Result<Self::ScanCursor, ExecError> {
    Ok(Vec::new().into_iter())
  }

  fn sync_plugin_guc(&self, _name: &str, _value: &str) {}

  fn eval_typeof(&self, value: &OwnedDatum, fallback_ty: SqlType) -> Result<OwnedDatum, ExecError> {
    let ty = value.sql_type().unwrap_or(fallback_ty);
    Ok(OwnedDatum::Text(ty.name().into()))
  }

  fn eval_plugin_scalar(
    &self,
    name: &str,
    _arg_li: &[OwnedDatum],
    _func_def: &PluginFuncDef,
    _scope: PluginScope,
  ) -> Result<OwnedDatum, ExecError> {
    match name {
      "ambient_probe" => ambient_probe(),
      "ambient_log_probe" => ambient_log_probe(),
      _ => Err(ExecError::Invalid("unexpected plugin scalar")),
    }
  }

  async fn wait_advisory(&self) -> Result<(), ExecError> {
    Ok(())
  }

  async fn refill_sequence(&self) -> Result<(), ExecError> {
    Err(ExecError::SequenceRefill)
  }

  fn begin_eval(&self) {}

  fn reset_eval_cursor(&self) {}

  fn finish_eval(&self) {}
}

fn ambient_probe() -> Result<OwnedDatum, ExecError> {
  let snapshot = SyncCheckpoint::current().map(|checkpoint| ProbeSnapshot {
    deadline: checkpoint.budget().stmt_deadline,
    abort: checkpoint.abort(),
  });
  PROBE_SNAPSHOT.with(|slot| *slot.borrow_mut() = snapshot);
  Ok(OwnedDatum::Int8(1))
}

fn take_snapshot() -> Option<ProbeSnapshot> {
  PROBE_SNAPSHOT.with(|slot| slot.borrow_mut().take())
}

fn ambient_log_probe() -> Result<OwnedDatum, ExecError> {
  if let Some(snapshot) = SyncCheckpoint::current().map(|checkpoint| ProbeSnapshot {
    deadline: checkpoint.budget().stmt_deadline,
    abort: checkpoint.abort(),
  }) {
    PROBE_LOG.with(|slot| slot.borrow_mut().push(snapshot));
  }
  Ok(OwnedDatum::Int8(1))
}

fn take_log() -> Vec<ProbeSnapshot> {
  PROBE_LOG.with(|slot| slot.borrow_mut().drain(..).collect())
}

fn probe_expr() -> Result<ScalarExpr, Box<dyn error::Error>> {
  let mut plan = PlanIr::new();
  let call: ExprId = plan.push_expr(
    ExprNode::FuncCall {
      id: FuncId::ExtFunc,
      arg_li: 0..0,
    },
    ExprTy {
      sql_type: SqlType::Int8,
      nullable: false,
    },
  )?;
  plan.set_func_name(call, "ambient_probe")?;
  Ok(ScalarExpr::Bound(Box::new(BoundScalar {
    plan: Rc::new(plan),
    expr: call,
    slot: Rc::new(SlotValue::default()),
  })))
}

fn probe_registry() -> Rc<RefCell<TestPluginRegistry>> {
  Rc::new(RefCell::new(TestPluginRegistry::new(
    vec![
      PluginFuncDef::static_scalar("ambient_probe", &[], SpiSqlType::Int8),
      PluginFuncDef::static_scalar("ambient_log_probe", &[], SpiSqlType::Int8),
    ],
    PluginScope::default(),
  )))
}

fn log_probe_expr() -> Result<ScalarExpr, Box<dyn error::Error>> {
  let mut plan = PlanIr::new();
  let call: ExprId = plan.push_expr(
    ExprNode::FuncCall {
      id: FuncId::ExtFunc,
      arg_li: 0..0,
    },
    ExprTy {
      sql_type: SqlType::Int8,
      nullable: false,
    },
  )?;
  plan.set_func_name(call, "ambient_log_probe")?;
  Ok(ScalarExpr::Bound(Box::new(BoundScalar {
    plan: Rc::new(plan),
    expr: call,
    slot: Rc::new(SlotValue::default()),
  })))
}

struct Alternating<'a> {
  future_a: Pin<Box<dyn Future<Output = ChunkResult> + 'a>>,
  future_b: Pin<Box<dyn Future<Output = ChunkResult> + 'a>>,
  out_a: Option<ChunkResult>,
  out_b: Option<ChunkResult>,
}

impl Future for Alternating<'_> {
  type Output = (ChunkResult, ChunkResult);

  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    let this = self.get_mut();
    if this.out_a.is_none() {
      if let Poll::Ready(out) = this.future_a.as_mut().poll(cx) {
        this.out_a = Some(out);
      }
      assert!(
        SyncCheckpoint::current().is_none(),
        "polling A must not leave its ambient slot on the thread"
      );
    }
    if this.out_b.is_none() {
      if let Poll::Ready(out) = this.future_b.as_mut().poll(cx) {
        this.out_b = Some(out);
      }
      assert!(
        SyncCheckpoint::current().is_none(),
        "polling B must not leave its ambient slot on the thread"
      );
    }
    match (this.out_a.take(), this.out_b.take()) {
      (Some(a), Some(b)) => Poll::Ready((a, b)),
      (a, b) => {
        this.out_a = a;
        this.out_b = b;
        cx.waker().wake_by_ref();
        Poll::Pending
      }
    }
  }
}

#[test]
fn resumed_portal_republishes_current_budget_and_abort_to_ambient() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let row_li: Vec<DataRow> = (0..3_072i64)
      .map(|value| vec![OwnedDatum::Int8(value)])
      .collect();
    let sorted = SortedExec::new(
      Box::new(PhysExec::Values(ValuesExec::new(
        vec![SqlType::Int8],
        row_li,
      ))),
      vec![SqlType::Int8],
      vec![SortKeySpec::asc(0)],
    );
    let project = ProjectExec::new(
      Box::new(PhysExec::Sort(Box::new(sorted))),
      vec![probe_expr()?],
      vec![SqlType::Int8],
    );
    let mut exec = PhysExec::Project(project);

    let host = Rc::new(SysEvalHost::new(AmbientHost).with_plugin_reg(probe_registry()));
    let initial_source = AbortSource::new();
    let initial_deadline = Instant::now() + Duration::from_secs(30);
    let mut ctx = ExecContext::<PgDialect, AmbientHost, ScopedMemKvStore>::new_in(
      TimeoutBudget::new(Some(initial_deadline), None, None),
    )
    .with_abort(initial_source.token())
    .with_sys_host(Rc::clone(&host))
    .with_max_row(Some(DEFAULT_CHUNK_ROW_CNT));

    let initial_chunk = exec
      .pull_portal(&mut ctx)
      .await?
      .ok_or("initial portal pull must return rows")?;
    assert_eq!(initial_chunk.row_len(), DEFAULT_CHUNK_ROW_CNT);
    assert!(SyncCheckpoint::current().is_none());
    assert!(exec.pull_portal(&mut ctx).await?.is_none());
    assert!(ctx.suspended, "the portal must suspend at max_row");
    assert!(SyncCheckpoint::current().is_none());

    let initial = take_snapshot().ok_or("initial portal pull did not reach the probe")?;
    assert_eq!(initial.deadline, Some(initial_deadline));
    assert!(
      initial
        .abort
        .as_ref()
        .is_some_and(|token| !token.is_aborted()),
      "initial ambient abort must be active"
    );

    let resume_source = AbortSource::new();
    let resume_deadline = Instant::now() + Duration::from_secs(60);
    ctx.budget = TimeoutBudget::new(Some(resume_deadline), None, None);
    ctx.abort = Some(resume_source.token());
    ctx.resume(Some(DEFAULT_CHUNK_ROW_CNT));

    let resumed_chunk = exec
      .pull_portal(&mut ctx)
      .await?
      .ok_or("resumed portal pull must return rows")?;
    assert_eq!(resumed_chunk.row_len(), DEFAULT_CHUNK_ROW_CNT);
    assert!(
      take_snapshot().is_none(),
      "draining the suspended buffer must not evaluate new rows"
    );
    assert!(exec.pull_portal(&mut ctx).await?.is_none());
    assert!(ctx.suspended, "the resumed portal must suspend again");
    assert!(SyncCheckpoint::current().is_none());

    let resumed = take_snapshot().ok_or("resumed portal pull did not reach the probe")?;
    assert_eq!(resumed.deadline, Some(resume_deadline));
    assert!(
      resumed
        .abort
        .as_ref()
        .is_some_and(|token| token.is_aborted() == resume_source.token().is_aborted()),
      "resumed ambient abort must track the new statement token"
    );
    resume_source.abort();
    assert!(
      resumed
        .abort
        .as_ref()
        .is_some_and(|token| token.is_aborted()),
      "resumed ambient abort must observe the new statement token"
    );
    assert!(!initial_source.token().is_aborted());
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

fn log_probe_exec() -> Result<PhysExec<ScopedMemKvStore>, Box<dyn error::Error>> {
  let values = ValuesExec::new(vec![SqlType::Int8], vec![vec![OwnedDatum::Int8(1)]]);
  let project = ProjectExec::new(
    Box::new(PhysExec::Values(values)),
    vec![log_probe_expr()?],
    vec![SqlType::Int8],
  );
  Ok(PhysExec::Project(project))
}

#[test]
fn active_contexts_alternating_polls_keep_own_ambient_across_yield() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    drop(take_log());
    let mut exec_a = log_probe_exec()?;
    let mut exec_b = log_probe_exec()?;
    let host_a = Rc::new(SysEvalHost::new(AmbientHost).with_plugin_reg(probe_registry()));
    let host_b = Rc::new(SysEvalHost::new(AmbientHost).with_plugin_reg(probe_registry()));
    let source_a = AbortSource::new();
    let source_b = AbortSource::new();
    let deadline_a = Instant::now() + Duration::from_secs(30);
    let deadline_b = Instant::now() + Duration::from_secs(60);
    let mut ctx_a = ExecContext::<PgDialect, AmbientHost, ScopedMemKvStore>::new_in(
      TimeoutBudget::new(Some(deadline_a), None, None),
    )
    .with_abort(source_a.token())
    .with_sys_host(Rc::clone(&host_a));
    let mut ctx_b = ExecContext::<PgDialect, AmbientHost, ScopedMemKvStore>::new_in(
      TimeoutBudget::new(Some(deadline_b), None, None),
    )
    .with_abort(source_b.token())
    .with_sys_host(Rc::clone(&host_b));

    let future_a: Pin<Box<dyn Future<Output = ChunkResult> + '_>> =
      Box::pin(exec_a.pull_portal(&mut ctx_a));
    let future_b: Pin<Box<dyn Future<Output = ChunkResult> + '_>> =
      Box::pin(exec_b.pull_portal(&mut ctx_b));
    let prev = preempt_slice_ns();
    set_preempt_slice_ns(0);
    let outcome = Alternating {
      future_a,
      future_b,
      out_a: None,
      out_b: None,
    }
    .await;
    set_preempt_slice_ns(prev);
    let (out_a, out_b) = outcome;
    let chunk_a = out_a?.ok_or("context A must emit its chunk")?;
    let chunk_b = out_b?.ok_or("context B must emit its chunk")?;
    assert_eq!(chunk_a.row_len(), 1);
    assert_eq!(chunk_b.row_len(), 1);

    let log = take_log();
    assert_eq!(
      log.len(),
      2,
      "both active contexts must evaluate their probe once"
    );
    assert_eq!(log[0].deadline, Some(deadline_a));
    assert_eq!(log[1].deadline, Some(deadline_b));
    let token_a = log[0]
      .abort
      .clone()
      .ok_or("context A must see its abort token")?;
    let token_b = log[1]
      .abort
      .clone()
      .ok_or("context B must see its abort token")?;
    source_a.abort();
    assert!(token_a.is_aborted(), "context A must observe its own token");
    assert!(
      !token_b.is_aborted(),
      "context B must not observe A's token"
    );
    source_b.abort();
    assert!(token_b.is_aborted(), "context B must observe its own token");
    assert!(SyncCheckpoint::current().is_none());
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
