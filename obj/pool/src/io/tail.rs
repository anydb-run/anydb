//! Bounded, version-guarded async tail completion for quorum-confirmed EC shard writes.

use core::{
  cell::{Ref, RefCell},
  future::{Future, poll_fn},
  pin::pin,
  task::Poll,
  time::Duration,
};
use std::rc::{Rc, Weak};

use anydb_spi_obj::{ObjErr, ObjKey, ObjMeta, ObjResult, ObjStore};
use anydb_spi_type::{PoolId, SetId};
use ec_stripe::EcProfile;
use hio_exec::{sleep, try_now_ns, try_spawn_local};
use hio_sync::Notify;

use crate::{
  cluster::{ClusterState, PoolCluster},
  error::PoolErr,
  gc::ExtentPinGuard,
  hedged::{
    ClockMark, InFlightTailWrite, TailCancelToken, WriteQuorumOutcome, WriteTailGate,
    WriteTailTaskGuard,
  },
  types::{WriteDurabilityPlan, verify_confirmed_fault_domain_budget},
};

pub(super) struct TailHandoffReq {
  pub(super) key: ObjKey,
  pub(super) pool_id: PoolId,
  pub(super) set_id: SetId,
  pub(super) version: u64,
  pub(super) tail_cancel: Rc<TailCancelToken>,
}

struct TailTaskCtx {
  key: ObjKey,
  pool_id: PoolId,
  set_id: SetId,
  version: u64,
  tail_cancel: Rc<TailCancelToken>,
  hard_timeout: Duration,
  shutdown_notify: Rc<Notify>,
  _pin_guard: ExtentPinGuard,
  _task_guard: WriteTailTaskGuard,
}

enum TailExit {
  Done { any_failed: bool },
  Aborted,
}

pub(super) struct SettledWriteQuorum<Fut> {
  pub(super) sync_ok: bool,
  pub(super) margin: u8,
  pub(super) sync_abandoned: bool,
  pub(super) tail_writes: Vec<InFlightTailWrite<Fut>>,
}

pub(super) fn settle_write_quorum_outcome<Fut>(
  outcome: WriteQuorumOutcome<Fut>,
  profile: EcProfile,
  durability: &WriteDurabilityPlan,
  attempted_all: bool,
  saw_cancelled: bool,
) -> Result<SettledWriteQuorum<Fut>, (PoolErr, bool)> {
  let domains: Vec<&str> = durability.domain_li.iter().map(Box::as_ref).collect();
  match outcome {
    WriteQuorumOutcome::Confirmed {
      confirmed_slots,
      sync_failed,
      tail_writes,
    } => {
      let sync_abandoned = saw_cancelled;
      let margin = verify_confirmed_fault_domain_budget(
        profile,
        &domains,
        &confirmed_slots,
        durability.fault_budget,
        durability.meta_fault_tolerance,
      )
      .map_err(|err| (err, sync_abandoned || !tail_writes.is_empty()))?;
      Ok(SettledWriteQuorum {
        sync_ok: attempted_all && !sync_failed,
        margin,
        sync_abandoned,
        tail_writes,
      })
    }
    WriteQuorumOutcome::Fatal {
      err,
      abandoned_inflight,
    } => {
      let abandoned_inflight =
        abandoned_inflight || saw_cancelled || matches!(err, ObjErr::Cancelled);
      Err((PoolErr::Obj(err), abandoned_inflight))
    }
    WriteQuorumOutcome::QuorumImpossible {
      succeeded,
      confirmed_slots,
      abandoned_inflight,
    } => {
      let _ = &confirmed_slots;
      let abandoned_inflight = abandoned_inflight || saw_cancelled;
      let needed = durability.needed;
      let refined = if succeeded >= needed {
        succeeded.saturating_add(1).min(durability.domain_li.len())
      } else {
        needed
      };
      let err = PoolErr::WriteQuorumFailed {
        needed: needed.max(refined),
        succeeded,
      };
      Err((err, abandoned_inflight))
    }
  }
}

async fn run_write_tail_task<B, M, Fut>(
  weak: Weak<RefCell<ClusterState<B, M>>>,
  ctx: TailTaskCtx,
  mut tail_slots: Vec<Option<InFlightTailWrite<Fut>>>,
) where
  B: ObjStore + Clone + 'static,
  M: ObjStore + Clone + 'static,
  Fut: Future<Output = ObjResult<ObjMeta>> + 'static,
{
  let mut remaining_cnt = tail_slots.len();
  let elapsed_since_start = tail_slots
    .iter()
    .flatten()
    .map(|item| item.started.elapsed(ClockMark::now()))
    .max()
    .unwrap_or(Duration::ZERO);
  let rem_hard = ctx.hard_timeout.saturating_sub(elapsed_since_start);
  let timer_ready = try_now_ns().is_ok();
  let mut hard_sleep = pin!(timer_ready.then(|| sleep(rem_hard)));
  let shutdown_notify = Rc::clone(&ctx.shutdown_notify);
  let mut shutdown_fut = pin!(shutdown_notify.notified());
  let tail_cancel = Rc::clone(&ctx.tail_cancel);
  let mut cancel_fut = pin!(tail_cancel.notified());
  let mut any_failed = false;

  let outcome = poll_fn(|cx| {
    if weak.strong_count() == 0 || tail_cancel.is_cancelled() {
      return Poll::Ready(TailExit::Aborted);
    }
    if shutdown_fut.as_mut().poll(cx).is_ready() || cancel_fut.as_mut().poll(cx).is_ready() {
      return Poll::Ready(TailExit::Aborted);
    }

    let now = ClockMark::now();
    for slot in &mut tail_slots {
      let Some(item) = slot.as_mut() else {
        continue;
      };
      if let Poll::Ready(res) = item.fut.as_mut().poll(cx) {
        let done = slot.take();
        remaining_cnt -= 1;
        if let Some(done_item) = done {
          let Some(state) = weak.upgrade() else {
            return Poll::Ready(TailExit::Aborted);
          };
          let cluster = PoolCluster { state };
          match res {
            Ok(_) => cluster.record_drive_ok(&done_item.endpoint, done_item.started.elapsed(now)),
            Err(_) => {
              cluster.record_drive_err(&done_item.endpoint);
              any_failed = true;
            }
          }
        }
      }
    }

    if remaining_cnt == 0 {
      return Poll::Ready(TailExit::Done { any_failed });
    }

    if let Some(sleep_fut) = hard_sleep.as_mut().as_pin_mut()
      && sleep_fut.poll(cx).is_ready()
    {
      let Some(state) = weak.upgrade() else {
        return Poll::Ready(TailExit::Aborted);
      };
      let cluster = PoolCluster { state };
      for slot in &mut tail_slots {
        if let Some(timed_out) = slot.take() {
          cluster.record_drive_slow(&timed_out.endpoint);
          any_failed = true;
        }
      }
      return Poll::Ready(TailExit::Done { any_failed });
    }

    Poll::Pending
  })
  .await;

  if let TailExit::Done { any_failed: true } = outcome {
    ctx.tail_cancel.mark_failed();
    if ctx.tail_cancel.is_committed()
      && !ctx.tail_cancel.is_cancelled()
      && let Some(state) = weak.upgrade()
    {
      let cluster = PoolCluster { state };
      let obsolete = matches!(
        cluster
          .is_extent_live(&ctx.key, ctx.pool_id, ctx.set_id, ctx.version)
          .await,
        Ok(false)
      );
      if !obsolete {
        cluster.enqueue_repair_durable_or_mem(&ctx.key).await;
      }
    }
  }
}

impl<B, M> PoolCluster<B, M> {
  /// Returns the number of slow-drive shard writes currently running in async tail tasks.
  #[must_use]
  pub fn inflight_write_tail_cnt(&self) -> usize {
    self.state.borrow().write_tails.borrow().inflight_writes
  }

  /// Waits until all currently spawned async write tail completion tasks have finished.
  pub async fn drain_write_tails(&self) {
    loop {
      let notify = {
        let st = self.state.borrow();
        let g: Ref<'_, WriteTailGate> = st.write_tails.borrow();
        if g.inflight_writes == 0 {
          return;
        }
        Rc::clone(&g.idle_notify)
      };
      notify.notified().await;
    }
  }
}

impl<B: ObjStore + Clone + 'static, M: ObjStore + Clone + 'static> PoolCluster<B, M> {
  pub(super) fn handoff_write_tails<Fut: Future<Output = ObjResult<ObjMeta>> + 'static>(
    &self,
    req: TailHandoffReq,
    tail_writes: Vec<InFlightTailWrite<Fut>>,
  ) -> bool {
    if tail_writes.is_empty() {
      return true;
    }
    let endpoints: Vec<Box<str>> = tail_writes.iter().map(|w| w.endpoint.clone()).collect();
    let acquired = {
      let st = self.state.borrow();
      WriteTailTaskGuard::try_acquire(&st.write_tails, tail_writes.len())
    };
    let Some((task_guard, shutdown_notify)) = acquired else {
      drop(tail_writes);
      for ep in &endpoints {
        self.record_drive_slow(ep);
      }
      return false;
    };
    let pin_guard = self.pin_extent(&req.key, req.pool_id, req.set_id, req.version);
    let hard_timeout = self.write_tail_hard_timeout();
    let weak = Rc::downgrade(&self.state);
    let tail_slots: Vec<Option<InFlightTailWrite<Fut>>> =
      tail_writes.into_iter().map(Some).collect();
    let ctx = TailTaskCtx {
      key: req.key,
      pool_id: req.pool_id,
      set_id: req.set_id,
      version: req.version,
      tail_cancel: req.tail_cancel,
      hard_timeout,
      shutdown_notify,
      _pin_guard: pin_guard,
      _task_guard: task_guard,
    };
    if let Ok(handle) = try_spawn_local(run_write_tail_task(weak, ctx, tail_slots)) {
      handle.detach();
      true
    } else {
      for ep in &endpoints {
        self.record_drive_slow(ep);
      }
      false
    }
  }
}
