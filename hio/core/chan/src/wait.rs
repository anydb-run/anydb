//! Wait registries: stack-pinned async and blocking nodes, plus inline `SingleWait`.

use core::{
  cell::Cell,
  sync::atomic::{AtomicU8, AtomicU64, Ordering},
};
use std::thread_local;

use hio_queue::barrier;

pub use crate::wait_multi::MultiWait;

mod dummy;
mod node;
mod reg;
mod single;

pub use dummy::DummyWait;
pub use node::{BlockNode, WaitNode};
pub(crate) use node::{WaitHandle, node_waker, replace_wait_handle};
pub use reg::WaitReg;
pub use single::SingleWait;

pub(crate) const NODE_INIT: u8 = 0;
pub(crate) const NODE_WAIT: u8 = 1;
pub(crate) const NODE_WOKEN: u8 = 2;
pub(crate) const NODE_CLOSED: u8 = 3;

/// Probes a waiter-state byte using the endpoint's Dekker ordering mode.
#[inline]
pub(crate) fn probe_wait_u8(local: bool, sc: bool, st: &AtomicU8) -> u8 {
  if local {
    st.load(Ordering::Acquire)
  } else if sc {
    barrier::sc_probe_u8(st)
  } else {
    barrier::light_probe_u8(st)
  }
}

/// Probes a waiter-state byte after a queue push that already executed its synchronizing RMW.
#[inline]
pub(crate) fn probe_wait_u8_after_rmw(local: bool, sc: bool, st: &AtomicU8) -> u8 {
  if local {
    st.load(Ordering::Acquire)
  } else if sc {
    barrier::sc_probe_after_rmw_u8(st)
  } else {
    barrier::light_probe_after_rmw_u8(st)
  }
}

/// Probes `st` for any wake-requiring bit after running the hot half of the
/// end's wake protocol.
///
/// This delegates to [`probe_wait_u8`] so the ordering matches the end's mode:
/// an asymmetric end runs `light_probe_u8` (the `light_barrier` here pairs with
/// the parked waiter's `heavy_barrier`), an SC end runs `sc_probe_u8` (closing
/// the Dekker `StoreLoad` edge with `sc_edge` semantics, which also lets ARM64
/// `+rcpc` drop redundant fences), and a local end just does an `Acquire` load
/// because it has no peer thread.
#[inline]
pub(crate) fn probe_has_waiter(st: &AtomicU8, local: bool, sc: bool, mask: u8) -> bool {
  (probe_wait_u8(local, sc, st) & mask) != 0
}

/// Process-unique non-zero thread identifier cached in TLS for same-core wake detection.
#[inline]
pub(crate) fn current_tid() -> u64 {
  static NEXT_TID: AtomicU64 = AtomicU64::new(1);
  thread_local! {
    static LOCAL_TID: Cell<u64> = const { Cell::new(0) };
  }
  LOCAL_TID.with(|cell| {
    let tid = cell.get();
    if tid != 0 {
      return tid;
    }
    let next = NEXT_TID.fetch_add(1, Ordering::Relaxed);
    cell.set(next);
    next
  })
}
