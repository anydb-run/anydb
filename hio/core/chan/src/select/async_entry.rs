//! Asynchronous selector entry points.

#[cfg(feature = "rt")]
use core::time::Duration;
use core::{
  future::{Future, poll_fn},
  mem::MaybeUninit,
  task::Poll,
};
use std::sync::Arc;

use super::{core::Select, token::SelectToken};
#[cfg(feature = "spin-stats")]
use crate::spin_stat::{
  record_sel_async_pending, record_sel_async_poll, record_sel_async_self_wake,
  record_sel_into_async,
};
use crate::{
  error::{RecvErr, RecvTimeoutErr},
  sel_state::{SelArmedGuard, SelAsyncGuard},
  stream::race_timer,
};
#[cfg(feature = "rt")]
use crate::{rt::wait_wheel, ui_wake::ChanUiGate};

impl<'a> Select<'a> {
  /// Asynchronously selects the next ready channel with zero per-poll heap allocations.
  pub async fn select_async(&mut self) -> Result<SelectToken<'a>, RecvErr> {
    // An immediately ready selection must not pay the two `Arc` clones and
    // drops that the arm/disarm guard needs, nor build the token twice.
    let mut out = MaybeUninit::<SelectToken<'a>>::uninit();
    #[cfg(feature = "spin-stats")]
    record_sel_into_async();
    if self.try_select_into(out.as_mut_ptr()) {
      // SAFETY: a successful probe initialized every field.
      return Ok(unsafe { out.assume_init() });
    }
    if !self.settle_closed() {
      return Err(RecvErr::Closed);
    }
    let state = Arc::clone(&self.state);
    let _disarm = SelAsyncGuard::new(Arc::clone(&state));
    let mut sel = SelArmedGuard::new(self);
    poll_fn(|cx| {
      #[cfg(feature = "spin-stats")]
      {
        record_sel_async_poll();
        record_sel_into_async();
      }
      if sel.get().try_select_into(out.as_mut_ptr()) {
        // SAFETY: a successful probe initialized every field.
        return Poll::Ready(Ok(unsafe { out.assume_init_read() }));
      }
      if !sel.get().settle_closed() {
        return Poll::Ready(Err(RecvErr::Closed));
      }
      // Arm and recheck; `arm_async` publishes the wait state, fences, and
      // then probes the bitmap and every slot, so a producer that raced the
      // registration is caught there. A pre-arm spin ladder buys a shorter
      // latency on the rare cross-thread handoff but repeats the same probe
      // on every miss, and a miss is the normal case when the producer runs
      // on this same thread.
      sel.set_armed(true);
      if state.arm_async(cx.waker(), sel.get().sc_all(), || {
        sel.get().has_ready_post_barrier()
      }) {
        #[cfg(feature = "spin-stats")]
        record_sel_async_self_wake();
        cx.waker().wake_by_ref();
      }
      #[cfg(feature = "spin-stats")]
      record_sel_async_pending();
      Poll::Pending
    })
    .await
  }

  /// Asynchronously selects racing against `timer`.
  pub async fn select_with_timer<'t, TF>(
    &mut self,
    timer: TF,
  ) -> Result<SelectToken<'a>, RecvTimeoutErr>
  where
    TF: Future<Output = ()> + 't,
  {
    let state = Arc::clone(&self.state);
    race_timer(
      self.select_async(),
      timer,
      |res| res.map_err(|RecvErr::Closed| RecvTimeoutErr::Closed),
      |_| {
        // The raced future drops with this call, and its guard disarms every
        // channel; disarm here too so the timeout path never leaves them armed.
        state.disarm_async();
        Err(RecvTimeoutErr::Timeout)
      },
    )
    .await
  }

  /// Asynchronously selects racing against `hio_exec`'s 4KB timing wheel (`#[cfg(feature = "rt")]`).
  #[cfg(feature = "rt")]
  pub async fn select_timeout_async(
    &mut self,
    dur: Duration,
  ) -> Result<SelectToken<'a>, RecvTimeoutErr> {
    self.select_with_timer(wait_wheel(dur)).await
  }

  /// Binds a coalesced UI wake adapter firing once per frame when any selected channel wakes (`#[cfg(feature = "rt")]`).
  #[cfg(feature = "rt")]
  pub fn bind_ui_wake<A: hio_trait::UiWakeAdapter + 'static>(&self, adapter: A) -> Arc<ChanUiGate> {
    self.state.bind_ui(adapter)
  }
}
