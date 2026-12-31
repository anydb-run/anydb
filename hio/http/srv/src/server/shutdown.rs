//! Shutdown coordination and per-core connection admission helpers.

use core::cell::{Cell, RefCell};
use std::rc::Rc;

use hio_exec::select;
use hio_signal::ShutdownFlag;
use hio_sync::{AbortToken, MAX_PERMIT, Notify, Semaphore};

use super::DEFAULT_GLOBAL_MAX_CONN;

struct GlobalConnSlot {
  sem: Rc<Semaphore>,
  limit_li: RefCell<Vec<(u64, usize)>>,
  next_id: Cell<u64>,
}

thread_local! {
  static GLOBAL_CONN_GATE: GlobalConnSlot = GlobalConnSlot {
    sem: Rc::new(Semaphore::new(DEFAULT_GLOBAL_MAX_CONN)),
    limit_li: RefCell::new(Vec::new()),
    next_id: Cell::new(1),
  };
}

/// Active global connection limit registration on the current core.
pub(crate) struct GlobalConnLease {
  id: u64,
  pub(crate) sem: Rc<Semaphore>,
}

impl GlobalConnLease {
  /// Registers `limit` on the core-global connection semaphore and restores it on drop.
  pub(crate) fn acquire(limit: usize) -> Self {
    let limit = limit.clamp(1, MAX_PERMIT);
    GLOBAL_CONN_GATE.with(|gate| {
      let id = gate.next_id.get();
      gate.next_id.set(id.wrapping_add(1).max(1));
      // Compute the effective limit before updating the semaphore, so a waker
      // that re-enters the thread-local gate never observes a borrow.
      let effective = {
        let mut limit_li = gate.limit_li.borrow_mut();
        limit_li.push((id, limit));
        limit_li
          .iter()
          .map(|&(_, l)| l)
          .min()
          .unwrap_or(DEFAULT_GLOBAL_MAX_CONN)
      };
      gate.sem.update_limit(effective);
      Self {
        id,
        sem: Rc::clone(&gate.sem),
      }
    })
  }
}

impl Drop for GlobalConnLease {
  fn drop(&mut self) {
    GLOBAL_CONN_GATE.with(|gate| {
      let effective = {
        let mut limit_li = gate.limit_li.borrow_mut();
        limit_li.retain(|&(id, _)| id != self.id);
        limit_li
          .iter()
          .map(|&(_, l)| l)
          .min()
          .unwrap_or(DEFAULT_GLOBAL_MAX_CONN)
      };
      gate.sem.update_limit(effective);
    });
  }
}

/// Returns whether either the process shutdown latch or cooperative abort token tripped.
#[inline]
pub(crate) fn is_shutdown_hit(flag: Option<&ShutdownFlag>, abort: Option<&AbortToken>) -> bool {
  flag.is_some_and(ShutdownFlag::hit) || abort.is_some_and(AbortToken::is_aborted)
}

/// Resolves when the latch, cooperative abort token, or server stop notify triggers.
pub(crate) async fn wait_shutdown(
  flag: Option<ShutdownFlag>,
  abort: Option<AbortToken>,
  notify: Rc<Notify>,
) {
  match (flag, abort) {
    (Some(flag), Some(abort)) => {
      let _ = select(select(flag.wait(), abort.aborted()), notify.notified()).await;
    }
    (Some(flag), None) => {
      let _ = select(flag.wait(), notify.notified()).await;
    }
    (None, Some(abort)) => {
      let _ = select(abort.aborted(), notify.notified()).await;
    }
    (None, None) => notify.notified().await,
  }
}
