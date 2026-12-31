//! Per-core subscription run registry and worker coordination helpers.

use core::{any::Any, cell::Cell, pin::pin, time::Duration};
use std::rc::{Rc, Weak};

use anydb_base::{DatabaseId, now_instant};
use anydb_spi_kv::KvStore;
use anydb_spi_tenant::{SessionIdentity, TenantPlaneSpi};
use hio_exec::timeout;
use hio_sync::{Notified, Notify};
use hipstr::LocalHipStr;

use super::*;

/// Maximum time a stale or dropped subscription worker may take to unwind
/// when no tighter caller deadline is supplied.
const DEFAULT_STOP_WAIT: Duration = Duration::from_secs(5);

pub(super) struct EngineRegistration {
  pub(super) weak: Weak<dyn Any>,
  pub(super) auth_li: HashMap<(OrgId, DatabaseId), SessionIdentity>,
}

/// Single-core completion signal that wakes every waiter immediately on worker exit.
pub(crate) struct DoneSignal {
  done: Cell<bool>,
  wake: Notify,
}

impl DoneSignal {
  fn new() -> Self {
    Self {
      done: Cell::new(false),
      wake: Notify::new(),
    }
  }

  /// Marks the worker finished and wakes all waiters in the same turn.
  pub(super) fn mark_done(&self) {
    self.done.set(true);
    self.wake.notify_waiter_li();
  }

  fn is_done(&self) -> bool {
    self.done.get()
  }

  fn notified(&self) -> Notified<'_> {
    self.wake.notified()
  }
}

pub(crate) type DoneFlag = Rc<DoneSignal>;
type RunDoneMap = HashMap<u64, DoneFlag>;
pub(super) type EngineLookup<B, P> = (Option<Rc<EngineCtx<B, P>>>, Option<SessionIdentity>);
pub(super) type StoppedRuns = (Vec<u32>, Vec<DoneFlag>);
pub(super) type LaunchTarget<'a> = (OrgId, DatabaseId, &'a SubscriptionEntry);
pub(super) type WorkerRun = (u64, AbortToken, DoneFlag);

thread_local! {
  static NEXT_SUB_RUN_SEQ: Cell<u32> = const { Cell::new(0) };
  pub(super) static SUB_RUN_DONE: RefCell<RunDoneMap> =
    RefCell::new(HashMap::default());
}

/// Registered engine handle and per-database auth of inbound subscriptions.
///
/// The registration belongs to one engine core, so two engines sharing a
/// thread never resolve each other's handle even when a heap address is reused.
#[derive(Default)]
pub(crate) struct SubEngineRegistry {
  inner: RefCell<Option<EngineRegistration>>,
}

impl SubEngineRegistry {
  /// Registers `engine_rc` and the auth context it launches subscriptions with.
  pub(crate) fn register<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static>(
    &self,
    engine_rc: &Rc<EngineCtx<B, P>>,
    auth: &SessionIdentity,
  ) {
    let erased: Rc<dyn Any> = engine_rc.clone();
    let weak = Rc::downgrade(&erased);
    let mut slot = self.inner.borrow_mut();
    let entry = slot.get_or_insert_with(|| EngineRegistration {
      weak: weak.clone(),
      auth_li: HashMap::default(),
    });
    entry.weak = weak;
    let auth_key = (
      OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
    );
    entry.auth_li.insert(auth_key, auth.clone());
  }

  /// Resolves the registered engine handle and auth context of one database.
  pub(crate) fn lookup<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static>(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
  ) -> EngineLookup<B, P> {
    let resolved = {
      let slot = self.inner.borrow();
      slot.as_ref().map(|entry| {
        entry
          .weak
          .upgrade()
          .map(|any| (any, entry.auth_li.get(&(org_id, db_id)).cloned()))
      })
    };
    match resolved {
      Some(Some((any, auth))) => match any.downcast::<EngineCtx<B, P>>() {
        Ok(engine_rc) => (Some(engine_rc), auth),
        Err(_) => (None, None),
      },
      // The registered engine is gone, so the stale handle is dropped.
      Some(None) => {
        *self.inner.borrow_mut() = None;
        (None, None)
      }
      None => (None, None),
    }
  }

  /// Drops the registration of this core.
  pub(crate) fn clear(&self) {
    *self.inner.borrow_mut() = None;
  }
}

/// Packs one subscription generation and run sequence into a registration id.
fn next_sub_run_id(pg_oid: u32) -> u64 {
  let seq = NEXT_SUB_RUN_SEQ.with(|cell| {
    let next = cell.get().wrapping_add(1).max(1);
    cell.set(next);
    next
  });
  (u64::from(pg_oid) << 32) | u64::from(seq)
}

/// Generation stored in the high half of a worker registration id.
pub(super) fn subscription_run_oid(run_id: u64) -> u32 {
  (run_id >> 32) as u32
}

/// Per-core lease owner base derived from node and worker core ids.
pub(super) fn subscription_owner_raw<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static>(
  engine: &EngineCtx<B, P>,
) -> [u8; 16] {
  let mut raw = engine.node_owner_raw();
  let core_id = u32::try_from(engine.cluster.core_id.get()).unwrap_or(u32::MAX);
  raw[4..8].copy_from_slice(&core_id.to_be_bytes());
  raw
}

/// Registers one worker generation in the local abort map.
pub(super) fn register_in_map(
  map: &Rc<RefCell<SubAbortMap>>,
  org_id: OrgId,
  db_id: DatabaseId,
  pg_oid: u32,
  name: &str,
) -> (u64, AbortToken, DoneFlag) {
  let key = (org_id, db_id, LocalHipStr::from(name));
  let mut map = map.borrow_mut();
  if let Some((_, prev)) = map.remove(&key) {
    prev.abort();
  }
  let run_id = next_sub_run_id(pg_oid);
  let source = AbortSource::new();
  let token = source.token();
  let done = Rc::new(DoneSignal::new());
  SUB_RUN_DONE.with(|done_map| {
    done_map.borrow_mut().insert(run_id, Rc::clone(&done));
  });
  map.insert(key, (run_id, source));
  (run_id, token, done)
}

/// Waits until one aborted local subscription worker has observed its stop and
/// left its transaction/cleanup paths.
pub(super) async fn wait_worker_done(done: &DoneFlag, budget: TimeoutBudget) -> Result<()> {
  let start = now_instant();
  let max_wait = budget
    .remaining_dur(start)
    .map_or(DEFAULT_STOP_WAIT, |rem| rem.min(DEFAULT_STOP_WAIT));
  loop {
    if done.is_done() {
      return Ok(());
    }
    let mut notified = pin!(done.notified());
    let _ = notified.as_mut().enable();
    if done.is_done() {
      return Ok(());
    }
    let now = now_instant();
    let elapsed = now.saturating_duration_since(start);
    if budget.expired_kind(now).is_some() || elapsed >= max_wait {
      return Err(Error::Config(Box::new(String::from(
        "timed out waiting for subscription worker to stop",
      ))));
    }
    let rem = max_wait.saturating_sub(elapsed);
    let _ = timeout(rem, notified).await;
  }
}
