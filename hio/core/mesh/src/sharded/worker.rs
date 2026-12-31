//! Thread entry point of one shard: driver construction, two-phase startup and
//! the run loop.

use core::{
  any::type_name,
  future::poll_fn,
  num::NonZeroU64,
  result::Result as CoreResult,
  sync::atomic::{AtomicBool, Ordering},
  task::Poll,
};
use std::{rc::Rc, sync::Arc};

use hio_exec::Executor;
use hio_queue::CachePad;
use hio_trait::{IoDriver, IoResult};

use super::{
  done::{DoneGuard, DoneSignal},
  slot::ShardSlotGuard,
  startup::{FailGuard, StartupPhase, StartupSync, StartupVerdict},
};
use crate::{spawn::SpawnInbox, wake_slot::WakeSlot};

/// Maximum jobs dispatched from one shard inbox in one loop turn.
const DISPATCH_BATCH: usize = 8;

/// Everything one shard thread needs.
///
/// Grouping the startup handles keeps the thread entry point to one argument and
/// makes the ownership transfer across the thread boundary explicit.
pub(super) struct WorkerCtx<A, DF, En, Init> {
  /// Identifier shared by every shard of one [`crate::Sharded`] container.
  pub(super) sharded_id: u64,
  /// Dense index of the owning core.
  pub(super) core_idx: usize,
  /// Core argument moved onto the owning thread.
  pub(super) arg: A,
  /// Driver factory shared with the sibling shards.
  pub(super) driver_fn: Arc<DF>,
  /// Guard installer shared with the sibling shards.
  pub(super) enter_fn: Arc<En>,
  /// Shard constructor shared with the sibling shards.
  pub(super) init: Arc<Init>,
  /// Two-phase startup rendezvous shared with the coordinator.
  pub(super) startup: Arc<StartupSync>,
  /// Shutdown flag shared by every shard thread.
  pub(super) stop_flag: Arc<AtomicBool>,
  /// Job inboxes, one per shard; this thread drains only [`Self::core_idx`].
  pub(super) inbox_li: Arc<[Arc<SpawnInbox>]>,
  /// Waker slots used to re-poll the shard loops, padded so cross-core wakes
  /// never share a cache line between adjacent slots.
  pub(super) wake_li: Arc<[CachePad<WakeSlot>]>,
  /// Shutdown completion signals observed by `stop`, padded for the same
  /// false-sharing reason as [`WorkerCtx::wake_li`].
  pub(super) done_li: Arc<[CachePad<DoneSignal>]>,
  /// Timer-wheel tick every shard executor uses.
  pub(super) tick_ns: NonZeroU64,
}

impl<A, DF, En, Init> WorkerCtx<A, DF, En, Init> {
  /// Runs one shard thread from driver construction to loop exit.
  pub(super) fn run<D, E, T, G>(self)
  where
    A: Send + 'static,
    D: IoDriver + 'static,
    DF: Fn(usize, A) -> IoResult<Rc<D>> + Send + Sync + 'static,
    En: Fn(&Rc<D>) -> G + Send + Sync + 'static,
    G: 'static,
    Init: Fn(usize) -> CoreResult<T, E> + Send + Sync + 'static,
    E: Send + 'static,
    T: 'static,
  {
    let WorkerCtx {
      sharded_id,
      core_idx,
      arg,
      driver_fn,
      enter_fn,
      init,
      startup,
      stop_flag,
      inbox_li,
      wake_li,
      done_li,
      tick_ns,
    } = self;

    // Declared first so it drops last: `done` then means the service and the
    // executor are already released, and an unwind still publishes it.
    let _done = DoneGuard::new(&done_li[core_idx]);

    let mut driver_guard = FailGuard::new(&startup, StartupPhase::Driver);
    let driver = match driver_fn(core_idx, arg) {
      Ok(driver) => driver,
      // Leaving now drops `driver_guard`, which aborts the rendezvous and wakes
      // the coordinator and every sibling still waiting on it.
      Err(e) => {
        // The driver error is an `IoError`, so its kind and value are kept as
        // the classified cause of the startup failure.
        startup.record_io_err(format!("driver init failed on core {core_idx}: {e}"), e);
        return;
      }
    };
    // Installed before the executor exists and dropped after it, so the guard
    // covers `init`, every `invoke_on` and the teardown that follows them.
    let _enter_guard = enter_fn(&driver);
    let exec = Executor::with_tick_ns(driver, tick_ns);

    // Phase 1: report the built executor and wait for the coordinator's verdict.
    // The driver was already built, so this only releases the thread into the
    // service phase once every sibling reported ready.
    {
      let mut state = startup.lock();
      state.phase1_ready += 1;
      StartupSync::notify_all(&mut state);
      while !state.phase1_done && !state.phase1_failed {
        state = startup.wait(state);
      }
      if state.phase1_failed {
        driver_guard.disarm();
        return;
      }
    }
    driver_guard.disarm();

    // Phase 2: build the `!Send` service on this thread and run until stopped.
    let mut settle_guard = FailGuard::new(&startup, StartupPhase::Service);
    let inbox = Arc::clone(&inbox_li[core_idx]);
    exec.block_on(async move {
      let svc = match init(core_idx) {
        Ok(svc) => svc,
        // Leaving now drops `settle_guard`, which aborts the rendezvous and
        // wakes the coordinator and every sibling still waiting on it. The
        // error type carries no `Display` bound, so only its type is reported.
        Err(_) => {
          startup.record_err(format!(
            "service init failed on core {core_idx}: {}",
            type_name::<E>()
          ));
          return;
        }
      };
      let svc = Rc::new(svc);
      let _slot = ShardSlotGuard::enter(sharded_id, svc);

      let mut announced = false;
      let worker_fut = poll_fn(|cx| {
        // Re-register on every poll; `register` short-circuits on `will_wake`,
        // so the steady poll costs no clone or store.
        wake_li[core_idx].register(cx.waker());
        if !announced {
          announced = true;
          // The registration above precedes the readiness publish, so a wake
          // issued once `start_with_arg` returns always reaches this loop.
          let mut state = startup.lock();
          state.phase2_ready += 1;
          StartupSync::notify_all(&mut state);
          while state.verdict == StartupVerdict::Pending {
            state = startup.wait(state);
          }
          if state.verdict != StartupVerdict::Run {
            return Poll::Ready(());
          }
          settle_guard.disarm();
        }
        // Dispatch one bounded batch per turn so a backlog cannot monopolize
        // the shard thread. A full batch may leave more work queued, so wake
        // this loop again instead of draining without yielding.
        let drained = inbox.drain(DISPATCH_BATCH);
        if stop_flag.load(Ordering::Acquire) {
          // Final drain. `stop` owns the container, so no producer can enqueue
          // after the flag is published. Drain every earlier job in bounded
          // batches; running them on the executor or dropping them with it
          // returns each in-flight slot. A push that raced the drain above
          // still happens-before the release store of the flag, so this
          // acquire load makes it visible here.
          while inbox.drain(DISPATCH_BATCH) > 0 {}
          return Poll::Ready(());
        }
        if drained == DISPATCH_BATCH {
          cx.waker().wake_by_ref();
        }
        Poll::Pending
      });
      worker_fut.await;
    });
  }
}
