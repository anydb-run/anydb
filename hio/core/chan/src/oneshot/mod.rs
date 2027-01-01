//! Reference-count-free oneshot channel on a `Box` kernel owned by whichever side finishes last.
//!
//! Built directly on [`hio_queue::OneshotKernel`], adding kernel pooling (`OneshotPool`),
//! `hio_exec` fast waker dispatch, UI wake hooks, and `hio_chan` error types.

#[cfg(feature = "rt")]
use core::mem::replace;
use core::{
  cell::UnsafeCell,
  future::Future,
  num::NonZeroUsize,
  pin::Pin,
  task::{Context, Poll, Waker},
  time::Duration,
};
use std::{sync::Arc, time::Instant};

use hio_queue::{
  MpmcRing, OneshotExt, OneshotKernel, OneshotWaker, RawOneshotTx, RawQueue, RxCore,
  oneshot_from_kernel,
};

#[cfg(feature = "rt")]
use crate::rt::wait_wheel;
#[cfg(feature = "rt")]
use crate::ui_wake::{ChanUiGate, UiWakeHook};
use crate::{
  error::{RecvErr, RecvTimeoutErr, SendErr, TryRecvErr},
  shared::deadline_after,
  stream::race_timer,
  wait::{WaitHandle, replace_wait_handle},
};

impl OneshotWaker for WaitHandle {
  #[inline]
  fn replace(slot: &mut Option<Self>, waker: &Waker) -> Option<Self> {
    replace_wait_handle(slot, waker)
  }

  #[inline]
  fn wake(self) {
    WaitHandle::wake(self);
  }
}

/// Recycled kernel pool ring shared by [`OneshotPool`] and [`ColdData`].
type PoolRing<T> = Arc<MpmcRing<Box<OneshotKernel<T, WaitHandle, ColdExt<T>>>>>;

/// Recycled kernel pool handle stored in [`ColdData`].
type KernelPool<T> = Option<PoolRing<T>>;

/// Rarely needed pool and UI hook sidecar boxed outside the inline kernel frame.
struct ColdData<T: Send> {
  pool: KernelPool<T>,
  #[cfg(feature = "rt")]
  ui_hook: Option<UiWakeHook>,
}

/// Cold extension cell stored inside [`OneshotKernel`].
struct ColdExt<T: Send>(UnsafeCell<Option<Box<ColdData<T>>>>);

impl<T: Send> Default for ColdExt<T> {
  #[inline]
  fn default() -> Self {
    Self(UnsafeCell::new(None))
  }
}

// SAFETY: `ColdExt` is only mutated under `OS_LOCK` or when exclusively owned on reset/release.
unsafe impl<T: Send> Send for ColdExt<T> {}
// SAFETY: concurrent accesses serialize on `OS_LOCK`.
unsafe impl<T: Send> Sync for ColdExt<T> {}

#[cfg(feature = "rt")]
type UiWakeToken = Arc<dyn hio_trait::UiWakeAdapter>;
#[cfg(not(feature = "rt"))]
type UiWakeToken = ();

// SAFETY: non-pooled channels pass `cold == false` with `ColdExt(UnsafeCell::new(None))`,
// leaving no allocation or `Drop` state while `OS_COLD` stays clear; `arm_cold_ui` and
// `OneshotPool::channel` always set `OS_COLD` whenever `ColdData` is populated.
unsafe impl<T: Send> OneshotExt<T, WaitHandle> for ColdExt<T> {
  const HAS_EXT: bool = true;
  type UiWake = UiWakeToken;

  #[inline]
  fn arm_ui(&self) {
    #[cfg(feature = "rt")]
    // SAFETY: called under `OS_LOCK` while the kernel is live.
    if let Some(hook) = unsafe { (*self.0.get()).as_deref() }.and_then(|c| c.ui_hook.as_ref()) {
      hook.arm();
    }
  }

  #[inline]
  fn reset_ui(&self) {
    #[cfg(feature = "rt")]
    // SAFETY: called under `OS_LOCK` while the kernel is live.
    if let Some(hook) = unsafe { (*self.0.get()).as_deref() }.and_then(|c| c.ui_hook.as_ref()) {
      hook.reset_idle();
    }
  }

  #[inline]
  fn take_ui_wake(&self) -> Option<Self::UiWake> {
    #[cfg(feature = "rt")]
    {
      // SAFETY: called under `OS_LOCK` while the kernel is live.
      unsafe { (*self.0.get()).as_deref() }
        .and_then(|c| c.ui_hook.as_ref())
        .and_then(UiWakeHook::try_take_wake)
    }
    #[cfg(not(feature = "rt"))]
    {
      None
    }
  }

  #[inline]
  fn fire_ui_wake(wake: Self::UiWake) {
    #[cfg(feature = "rt")]
    wake.wake_ui();
    #[cfg(not(feature = "rt"))]
    let _ = wake;
  }

  #[cold]
  #[inline(never)]
  fn release(mut kernel: Box<OneshotKernel<T, WaitHandle, Self>>) {
    let ring = kernel
      .ext_mut()
      .0
      .get_mut()
      .as_deref_mut()
      .and_then(|c| c.pool.take());
    if let Some(ring) = ring {
      kernel.reset_for_reuse();
      if let Some(cold) = kernel.ext_mut().0.get_mut().as_deref_mut() {
        cold.pool = None;
        #[cfg(feature = "rt")]
        {
          cold.ui_hook = None;
        }
      }
      // SAFETY: the MPMC pool admits any producer.
      drop(unsafe { ring.try_push(kernel) });
    }
  }
}

/// Constructs a oneshot pair `(OneshotTx<T>, OneshotRx<T>)`.
#[inline]
pub fn channel<T: Send>() -> (OneshotTx<T>, OneshotRx<T>) {
  let (raw, core) = oneshot_from_kernel(
    Box::new(OneshotKernel::new_with_ext(ColdExt::default())),
    false,
  );
  (OneshotTx { raw }, OneshotRx { core })
}

/// Optional reusable kernel pool eliminating heap allocation across repeated RPC responses.
pub struct OneshotPool<T: Send> {
  pool: PoolRing<T>,
}

impl<T: Send> OneshotPool<T> {
  /// Creates a pool caching up to `cap` reusable oneshot kernels.
  pub fn new(cap: NonZeroUsize) -> Self {
    Self {
      pool: Arc::new(MpmcRing::new(cap.get())),
    }
  }

  /// Acquires a pooled or freshly allocated oneshot channel pair.
  pub fn channel(&self) -> (OneshotTx<T>, OneshotRx<T>) {
    // SAFETY: the MPMC pool admits any consumer.
    let mut kernel = match unsafe { self.pool.try_pop() } {
      Some(k) => k,
      None => Box::new(OneshotKernel::new_with_ext(ColdExt::default())),
    };
    let pool_handle = Some(Arc::clone(&self.pool));
    if let Some(cold) = kernel.ext_mut().0.get_mut().as_deref_mut() {
      cold.pool = pool_handle;
    } else {
      *kernel.ext_mut().0.get_mut() = Some(Box::new(ColdData {
        pool: pool_handle,
        #[cfg(feature = "rt")]
        ui_hook: None,
      }));
    }
    let (raw, core) = oneshot_from_kernel(kernel, true);
    (OneshotTx { raw }, OneshotRx { core })
  }

  /// Returns the number of reusable kernels currently cached in the pool.
  #[inline]
  pub fn cached_len(&self) -> usize {
    self.pool.len()
  }

  /// Drops cached kernels until at most `keep` remain, returning how many were dropped.
  pub fn trim_to(&self, keep: usize) -> usize {
    let mut dropped = 0usize;
    while self.pool.len() > keep {
      // SAFETY: the MPMC pool admits any consumer.
      let Some(kernel) = (unsafe { self.pool.try_pop() }) else {
        break;
      };
      drop(kernel);
      dropped += 1;
    }
    dropped
  }
}

impl<T: Send> Clone for OneshotPool<T> {
  fn clone(&self) -> Self {
    Self {
      pool: Arc::clone(&self.pool),
    }
  }
}

/// Single-use oneshot sender executing a single atomic RMW on an uncontended send.
pub struct OneshotTx<T: Send> {
  raw: RawOneshotTx<T, WaitHandle, ColdExt<T>>,
}

impl<T: Send> OneshotTx<T> {
  /// Sends `val` with a single atomic RMW; returns `Err(SendErr(val))` if receiver already dropped.
  #[inline]
  pub fn send(self, val: T) -> Result<(), SendErr<T>> {
    self.raw.send(val).map_err(SendErr)
  }

  /// Returns `true` if the paired receiver was dropped before receiving.
  #[inline]
  pub fn is_closed(&self) -> bool {
    self.raw.is_closed()
  }
}

/// Single-use hybrid blocking/async oneshot receiver.
pub struct OneshotRx<T: Send> {
  core: RxCore<T, WaitHandle, ColdExt<T>>,
}

impl<T: Send> OneshotRx<T> {
  /// Non-blocking check consuming the value on arrival with a single `Acquire` load on hit.
  #[inline(always)]
  pub fn try_recv(&mut self) -> Result<T, TryRecvErr> {
    self.core.try_recv()
  }

  /// Blocks via adaptive backoff + Futex until value arrives or sender drops.
  #[inline]
  pub fn recv(mut self) -> Result<T, RecvErr> {
    match self.core.recv_deadline(None) {
      Ok(val) => Ok(val),
      Err(RecvTimeoutErr::Closed | RecvTimeoutErr::Timeout) => Err(RecvErr::Closed),
    }
  }

  /// Blocks until value arrives, sender drops, or `dur` elapses.
  #[inline]
  pub fn recv_timeout(&mut self, dur: Duration) -> Result<T, RecvTimeoutErr> {
    self
      .core
      .recv_deadline(Some(deadline_after(Instant::now(), dur)))
  }

  /// Races async reception against `timer`, remaining retryable if `Timeout` is returned.
  pub async fn recv_with_timer<'a, TF>(&'a mut self, timer: TF) -> Result<T, RecvTimeoutErr>
  where
    TF: Future<Output = ()> + 'a,
  {
    race_timer(
      Pin::new(&mut *self),
      timer,
      |res| res.map_err(|RecvErr::Closed| RecvTimeoutErr::Closed),
      |_| Err(RecvTimeoutErr::Timeout),
    )
    .await
  }

  /// Races async reception against `hio_exec`'s 4KB timing wheel (`#[cfg(feature = "rt")]`).
  #[cfg(feature = "rt")]
  pub async fn recv_timeout_async(&mut self, dur: Duration) -> Result<T, RecvTimeoutErr> {
    self.recv_with_timer(wait_wheel(dur)).await
  }

  /// Binds a coalesced UI wake adapter notified when the sender sends or drops (`#[cfg(feature = "rt")]`).
  #[cfg(feature = "rt")]
  pub fn bind_ui_wake<A: hio_trait::UiWakeAdapter + 'static>(&self, adapter: A) -> Arc<ChanUiGate> {
    let (hook, gate) = UiWakeHook::new(adapter);
    hook.arm();
    let mut spare = Some(Box::new(ColdData {
      pool: None,
      ui_hook: Some(hook),
    }));
    let old = self.core.arm_cold_ui(|ext| {
      // SAFETY: `arm_cold_ui` holds `OS_LOCK` exclusively while the kernel is open.
      unsafe {
        let cold = &mut *ext.0.get();
        if let Some(existing) = cold.as_deref_mut() {
          let incoming = spare.as_deref_mut().and_then(|c| c.ui_hook.take());
          replace(&mut existing.ui_hook, incoming)
        } else {
          *cold = spare.take();
          None
        }
      }
    });
    drop(old);
    drop(spare);
    gate
  }
}

impl<T: Send> Future for OneshotRx<T> {
  type Output = Result<T, RecvErr>;

  #[inline]
  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    self.get_mut().core.poll_async(cx)
  }
}

impl<T: Send> Drop for OneshotRx<T> {
  fn drop(&mut self) {
    self.core.retire_on_drop();
  }
}

#[cfg(test)]
mod tests {
  use super::*;

  #[test]
  fn oneshot_pool_cached_len_and_trim_to() {
    let pool = OneshotPool::<usize>::new(NonZeroUsize::new(8).expect("nonzero"));
    assert_eq!(pool.cached_len(), 0);

    for i in 0..6 {
      let (tx, rx) = pool.channel();
      tx.send(i).expect("send");
      assert_eq!(rx.recv().expect("recv"), i);
    }
    // Single-threaded round-trip recycles the single kernel into the ring;
    // keep multiple channels live simultaneously to populate >1 cached kernel.
    assert_eq!(pool.cached_len(), 1);
    let pairs: Vec<_> = (0..6).map(|_| pool.channel()).collect();
    for (i, (tx, rx)) in pairs.into_iter().enumerate() {
      tx.send(i).expect("send");
      assert_eq!(rx.recv().expect("recv"), i);
    }
    assert_eq!(pool.cached_len(), 6);

    assert_eq!(pool.trim_to(2), 4);
    assert_eq!(pool.cached_len(), 2);

    assert_eq!(pool.trim_to(5), 0);
    assert_eq!(pool.cached_len(), 2);

    assert_eq!(pool.trim_to(0), 2);
    assert_eq!(pool.cached_len(), 0);

    // Pool stays reusable after draining to zero.
    let (tx, rx) = pool.channel();
    tx.send(42).expect("send");
    assert_eq!(rx.recv().expect("recv"), 42);
    assert_eq!(pool.cached_len(), 1);
  }
}
