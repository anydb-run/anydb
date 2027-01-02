//! Single-core worker invoker managing guarded core slots, secret sync, and trigger dispatch.

use core::{
  cell::{Cell, RefCell},
  future::Future,
  mem,
  slice::from_ref,
  time::Duration,
};
use std::rc::Rc;

use anydb_spi_cron::{CronAction, CronErr, CronExecOutcome, CronJobMeta, CronResult};
use anydb_spi_kv::{CdcSource, KvStore};
use anydb_spi_obj::ObjStore;
use anydb_spi_type::Epoch;
use anydb_spi_worker::{
  BundleLoader, FnPath, ScheduledEvent, TriggerEvent, TriggerOutcome, WorkerBundle, WorkerErr,
  WorkerReq, WorkerRes, WorkerResult,
};
use anydb_worker_trigger::{WorkerInvoker, outcome_pad};
use hio_exec::{ColdStack, cold_pin, cold_stack, timeout};

use super::{
  secrets::WorkerSecretHolder,
  slot::{CoreOpGate, CoreSlot, SlotGuard, SlotMode, WorkerCoreFactory, WorkerCoreRunner},
};
use crate::{server::cron_router::WorkerCronInvoker, worker_deploy::WorkerDeployService};

// Construct and box deep worker futures off the caller stack in debug builds.
#[cfg_attr(debug_assertions, inline(never))]
#[cfg_attr(not(debug_assertions), inline)]
fn cold_fut<F, Fut>(make: F) -> ColdStack<Fut>
where
  F: FnOnce() -> Fut,
  Fut: Future,
{
  cold_stack(make())
}

/// Trigger outcome code recorded when a cancelled invocation may have committed.
const COMMIT_UNKNOWN_CODE: &str = "COMMIT_OUTCOME_UNKNOWN";
/// Trigger outcome summary recorded for an abandoned in-flight commit.
const COMMIT_UNKNOWN_MSG: &str = "commit outcome unknown after worker timeout";

pub(super) fn retry_batch(code: &str, msg: impl Into<Box<str>>, len: usize) -> Vec<TriggerOutcome> {
  let msg = msg.into();
  vec![
    TriggerOutcome::Retry {
      code: Box::from(code),
      msg
    };
    len
  ]
}

fn reject_batch(code: &str, msg: impl Into<Box<str>>, len: usize) -> Vec<TriggerOutcome> {
  let msg = msg.into();
  vec![
    TriggerOutcome::Reject {
      code: Box::from(code),
      msg
    };
    len
  ]
}

pub(super) fn err_state(msg: &str) -> WorkerErr {
  WorkerErr::InvalidState(Box::from(msg))
}

/// Classification of one guarded core invocation under the execution budget.
enum CoreCall<T> {
  /// The core returned normally, so its slot may be reused.
  Done(T),
  /// The budget expired with no abandoned commit.
  Timeout,
  /// A cancelled or failed invocation may have abandoned a commit.
  CommitUnknown,
}

pub(super) struct WorkerdInvoker<
  B: KvStore + Clone + 'static,
  O: ObjStore + Clone + 'static,
  F: WorkerCoreFactory,
> {
  pub(super) backend: B,
  pub(super) factory: F,
  pub(super) core: RefCell<CoreSlot<F>>,
  pub(super) loader: WorkerDeployService<B, O>,
  pub(super) secrets: WorkerSecretHolder,
  pub(super) core_build_cnt: Cell<u64>,
  pub(super) peak_live_core_cnt: Cell<usize>,
  pub(super) exec_timeout: Cell<Duration>,
}

impl<B: KvStore + Clone + 'static, O: ObjStore + Clone + 'static, F: WorkerCoreFactory>
  WorkerdInvoker<B, O, F>
{
  async fn borrow_core(&self) -> Result<SlotGuard<'_, F>, String> {
    let slot = mem::replace(&mut *self.core.borrow_mut(), CoreSlot::Busy);
    let mut guard = match slot {
      CoreSlot::Ready { core, gate } => {
        return Ok(SlotGuard {
          slot: &self.core,
          core: Some(core),
          gate: Some(gate),
          mode: SlotMode::Ready,
        });
      }
      CoreSlot::Busy => return Err(String::from("worker core unavailable")),
      CoreSlot::Empty => SlotGuard {
        slot: &self.core,
        core: None,
        gate: None,
        mode: SlotMode::Empty,
      },
      CoreSlot::Retiring { core, gate } => {
        let mut retiring = SlotGuard {
          slot: &self.core,
          core: Some(core),
          gate: Some(Rc::clone(&gate)),
          mode: SlotMode::Retire,
        };
        gate.wait_idle().await;
        drop(retiring.core.take());
        drop(retiring.gate.take());
        retiring.mode = SlotMode::Empty;
        retiring
      }
    };
    let (core, gate) = self.factory.build().map_err(|err| err.to_string())?;
    let built = self.core_build_cnt.get().saturating_add(1);
    self.core_build_cnt.set(built);
    let peak = self.peak_live_core_cnt.get().max(1);
    self.peak_live_core_cnt.set(peak);
    guard.core = Some(core);
    guard.gate = Some(gate);
    guard.mode = SlotMode::Ready;
    Ok(guard)
  }

  pub(super) fn evict_pending_on_ready_core(&self) {
    let Ok(mut slot) = self.core.try_borrow_mut() else {
      return;
    };
    let CoreSlot::Ready { ref mut core, .. } = *slot else {
      return;
    };
    for (tid, name) in self.secrets.drain_evict() {
      let _ = core.evict_bundle(tid, &name);
    }
  }

  pub(super) async fn sync_secrets_on_epoch(&self, cur_epoch: Epoch) -> WorkerResult<usize> {
    if !self.secrets.mark_epoch(cur_epoch) {
      return Ok(0);
    }
    let changed = self.secrets.sync_loaded_on_epoch(&self.backend).await?;
    self.secrets.mark_epoch_synced(cur_epoch);
    self.evict_pending_on_ready_core();
    Ok(changed)
  }

  pub(super) async fn poll_secret_cdc(&self) -> WorkerResult<usize>
  where
    B: CdcSource,
  {
    let changed = self.secrets.poll_cdc(&self.backend).await?;
    self.evict_pending_on_ready_core();
    Ok(changed)
  }

  async fn prepare_guard(
    &self,
    path: &FnPath,
  ) -> Result<(WorkerBundle, SlotGuard<'_, F>), (&'static str, String)> {
    let pinned = match path.version {
      Some(_) => path.clone(),
      None => {
        let m = self
          .loader
          .load_current(path.tenant_id.get(), &path.module)
          .await
          .map_err(|e| ("BUNDLE_LOAD_FAILED", e))?
          .ok_or((
            "BUNDLE_LOAD_FAILED",
            String::from("worker bundle is not deployed"),
          ))?;
        let mut next = path.clone();
        next.version = Some(m.etag_str().into_boxed_str());
        next
      }
    };
    let loaded = self.loader.load_bundle(&pinned).await;
    let mut bundle = loaded.map_err(|e| ("BUNDLE_LOAD_FAILED", e.to_string()))?;
    self
      .secrets
      .prepare_bundle_secrets(&self.backend, &mut bundle)
      .await
      .map_err(|e| ("SECRET_LOAD_FAILED", e.to_string()))?;
    let mut guard = self.borrow_core().await.map_err(|e| ("ENGINE_BUSY", e))?;
    if let Some(core) = guard.core.as_mut() {
      if self.secrets.take_evict(pinned.tenant_id, &pinned.module) {
        let _ = core.evict_bundle(pinned.tenant_id, &pinned.module);
      }
      core
        .prepare_bundle(&bundle)
        .map_err(|err| ("BINDING_FAILED", err.to_string()))?;
    }
    if let Some(gate) = guard.gate.as_ref() {
      // A fresh invocation never inherits a predecessor's abandoned-commit mark.
      let _ = gate.take_commit_unknown();
    }
    guard.mode = SlotMode::Armed;
    Ok((bundle, guard))
  }

  /// Runs one core future under the per-invocation execution budget.
  async fn timed<T, Fut>(&self, fut: Fut) -> WorkerResult<T>
  where
    Fut: Future<Output = WorkerResult<T>>,
  {
    match timeout(self.exec_timeout.get(), fut).await {
      Ok(res) => res,
      Err(_) => Err(WorkerErr::Timeout),
    }
  }

  /// Settles one invocation result, keeping the slot armed on an unknown commit.
  /// Only completed invocations without an abandoned commit return the slot to
  /// [`SlotMode::Ready`]; the others stay armed so [`SlotGuard::drop`] retires the core.
  fn settle_invocation<T>(
    guard: &mut SlotGuard<'_, F>,
    res: WorkerResult<T>,
  ) -> CoreCall<WorkerResult<T>> {
    // An abandoned COMMIT may already be durable, so replaying it risks duplicates.
    let gate = guard.gate.as_ref();
    if gate.is_some_and(|gate| gate.take_commit_unknown()) {
      return CoreCall::CommitUnknown;
    }
    if matches!(res, Err(WorkerErr::Timeout)) {
      return CoreCall::Timeout;
    }
    guard.mode = SlotMode::Ready;
    CoreCall::Done(res)
  }

  pub(super) async fn trigger_batch(
    &self,
    path: &FnPath,
    event_li: &[TriggerEvent],
  ) -> Vec<TriggerOutcome> {
    let (bundle, mut guard) = match cold_pin(|| self.prepare_guard(path)).await {
      Ok(pair) => pair,
      Err((code, msg)) => return retry_batch(code, msg, event_li.len()),
    };
    let len = event_li.len();
    let res = match guard.core.as_mut() {
      Some(core) => {
        self
          .timed(cold_pin(|| core.call_trigger_batch(&bundle, event_li)))
          .await
      }
      None => Err(err_state("worker core missing")),
    };
    match Self::settle_invocation(&mut guard, res) {
      CoreCall::Done(Ok(out_li)) => outcome_pad(out_li, len),
      CoreCall::Done(Err(err)) => retry_batch("ENGINE_ERROR", err.to_string(), len),
      CoreCall::Timeout => retry_batch("EXEC_TIMEOUT", WorkerErr::Timeout.to_string(), len),
      CoreCall::CommitUnknown => reject_batch(COMMIT_UNKNOWN_CODE, COMMIT_UNKNOWN_MSG, len),
    }
  }

  pub(super) async fn fetch(&self, path: &FnPath, req: WorkerReq) -> Result<WorkerRes, String> {
    let (bundle, mut guard) = cold_pin(|| self.prepare_guard(path))
      .await
      .map_err(|(_, e)| e)?;
    let res = match guard.core.as_mut() {
      Some(core) => self.timed(cold_fut(|| core.call_fetch(&bundle, req))).await,
      None => Err(err_state("worker core missing")),
    };
    match Self::settle_invocation(&mut guard, res) {
      CoreCall::Done(res) => res.map_err(|err| err.to_string()),
      CoreCall::Timeout => Err(WorkerErr::Timeout.to_string()),
      CoreCall::CommitUnknown => Err(String::from(COMMIT_UNKNOWN_MSG)),
    }
  }

  pub(super) async fn scheduled(
    &self,
    job: &CronJobMeta,
    fire_sec: i64,
  ) -> CronResult<CronExecOutcome> {
    let CronAction::WorkerFn { target, payload } = &job.action else {
      return Err(CronErr::InvalidExpr(Box::from(
        "db cron action unsupported in worker runtime",
      )));
    };
    let (module_part, ver) = match target.rsplit_once('@') {
      Some((m, v)) if !v.is_empty() => (m, Some(v)),
      _ => (target.as_ref(), None),
    };
    let module = module_part
      .strip_suffix("/__scheduled")
      .unwrap_or(module_part);
    let path = FnPath::parse_single(job.tenant_id, module, ver)
      .map_err(|err| CronErr::InvalidExpr(err.to_string().into()))?;
    let (bundle, mut guard) = cold_pin(|| self.prepare_guard(&path))
      .await
      .map_err(|(_, m)| CronErr::Target(m.into()))?;
    let event = ScheduledEvent {
      cron: job.expr.clone(),
      scheduled_time_ms: u64::try_from(fire_sec).map_or(0, |sec| sec.saturating_mul(1000)),
      payload: payload.clone(),
    };
    let res = match guard.core.as_mut() {
      Some(core) => {
        self
          .timed(cold_pin(|| core.call_scheduled(&bundle, &event)))
          .await
      }
      None => Err(err_state("worker core missing")),
    };
    match Self::settle_invocation(&mut guard, res) {
      CoreCall::Done(Ok(())) => Ok(CronExecOutcome {
        job_pid: 0,
        return_message: Box::from("worker ok"),
      }),
      CoreCall::Done(Err(err)) => Err(CronErr::Target(err.to_string().into())),
      CoreCall::Timeout => Err(CronErr::Target(WorkerErr::Timeout.to_string().into())),
      CoreCall::CommitUnknown => Err(CronErr::Target(Box::from(COMMIT_UNKNOWN_MSG))),
    }
  }
}

pub(super) type SharedInvoker<B, O, F> = Option<Rc<WorkerdInvoker<B, O, F>>>;

impl<B: KvStore + Clone + 'static, O: ObjStore + Clone + 'static, F: WorkerCoreFactory>
  WorkerCronInvoker for Rc<WorkerdInvoker<B, O, F>>
{
  async fn execute_worker(&self, job: &CronJobMeta, fire_sec: i64) -> CronResult<CronExecOutcome> {
    cold_pin(|| self.scheduled(job, fire_sec)).await
  }
}

pub(super) struct RuntimeRef<
  B: KvStore + Clone + 'static,
  O: ObjStore + Clone + 'static,
  F: WorkerCoreFactory,
>(pub(super) SharedInvoker<B, O, F>);

impl<B: KvStore + Clone + 'static, O: ObjStore + Clone + 'static, F: WorkerCoreFactory> Clone
  for RuntimeRef<B, O, F>
{
  fn clone(&self) -> Self {
    Self(self.0.as_ref().map(Rc::clone))
  }
}

impl<B: KvStore + Clone + 'static, O: ObjStore + Clone + 'static, F: WorkerCoreFactory>
  WorkerInvoker for RuntimeRef<B, O, F>
{
  async fn invoke_trigger(&self, path: &FnPath, event: &TriggerEvent) -> TriggerOutcome {
    self
      .invoke_trigger_batch(path, from_ref(event))
      .await
      .remove(0)
  }
  async fn invoke_trigger_batch(
    &self,
    path: &FnPath,
    event_li: &[TriggerEvent],
  ) -> Vec<TriggerOutcome> {
    match &self.0 {
      Some(inv) => cold_pin(|| inv.trigger_batch(path, event_li)).await,
      None => retry_batch("WORKER_DISABLED", "worker role disabled", event_li.len()),
    }
  }
}
