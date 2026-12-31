//! `hio_exec` runtime specializations: 4KB timing-wheel zero-alloc timeouts and 1Hz spare reclaim.

#![cfg(feature = "rt")]

use core::time::Duration;
use std::{
  rc::Rc,
  sync::{Arc, Weak},
};

use hio_exec::{ExecError, ReclaimId, ReclaimSlot, sleep};
use hio_queue::{MpmcSeg, MpmcShardSeg, MpscSeg, MpscShardSeg, SpscSeg};
use hio_trait::ReclaimHook;

use crate::{flavor::Flavor, shared::ChanShared};

/// Trait implemented by segmented queues supporting idle chunk reclamation.
pub trait TrimSpare {
  /// Frees cached spare blocks and returns count freed.
  fn trim_spare(&self) -> usize;
}

impl<T> TrimSpare for SpscSeg<T> {
  #[inline]
  fn trim_spare(&self) -> usize {
    SpscSeg::trim_spare(self)
  }
}

impl<T> TrimSpare for MpscSeg<T> {
  #[inline]
  fn trim_spare(&self) -> usize {
    MpscSeg::trim_spare(self)
  }
}

impl<T> TrimSpare for MpscShardSeg<T> {
  #[inline]
  fn trim_spare(&self) -> usize {
    MpscShardSeg::trim_spare(self)
  }
}

impl<T> TrimSpare for MpmcSeg<T> {
  #[inline]
  fn trim_spare(&self) -> usize {
    MpmcSeg::trim_spare(self)
  }
}

impl<T> TrimSpare for MpmcShardSeg<T> {
  #[inline]
  fn trim_spare(&self) -> usize {
    MpmcShardSeg::trim_spare(self)
  }
}

struct SegReclaimHook<F: Flavor>
where
  F::Queue: TrimSpare,
{
  shared: Weak<ChanShared<F>>,
  /// Registration removed by the tick that finds the queue gone.
  registration: ReclaimSlot,
}

impl<F: Flavor> ReclaimHook for SegReclaimHook<F>
where
  F::Queue: TrimSpare,
{
  fn on_reclaim(&self, _now_ns: u64) {
    if let Some(shared) = self.shared.upgrade() {
      let _ = shared.inner.queue().trim_spare();
    } else {
      self.registration.disarm();
    }
  }
}

/// Registers a 1 Hz reclaim hook on the current `hio_exec` context to release idle blocks.
pub(crate) fn register_shared_reclaim<F: Flavor + 'static>(
  shared: &Arc<ChanShared<F>>,
) -> Result<ReclaimId, ExecError>
where
  F::Queue: TrimSpare,
{
  let hook = Rc::new(SegReclaimHook {
    shared: Arc::downgrade(shared),
    registration: ReclaimSlot::new(),
  });
  hook
    .registration
    .arm(Rc::clone(&hook) as Rc<dyn ReclaimHook>)
}

/// Zero-heap-allocation sleep helper wrapping `hio_exec::sleep(dur)` for `*_with_timer` futures.
#[inline]
pub(crate) async fn wait_wheel(dur: Duration) {
  let _ = sleep(dur).await;
}
