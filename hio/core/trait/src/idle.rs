//! Backend contract for parking connected sockets outside the main loop.
//!
//! A batch idle watch detaches quiet connections from the loop that served
//! them, keeps them alive in a private one-shot poller, and re-adopts them on
//! demand. This trait is the narrow slice of a backend that operation needs:
//! creating the private poller, translating sockets in and out of their parked
//! handle, and draining readiness. The generic state machine that uses it lives
//! beside `hio_slab`'s page slab, so a backend never depends on the protocol
//! layer above it.

use core::future::Future;

use crate::{Domain, IoError, IoResult, TcpDriver};

/// Maximum native events one [`IdlePoll::idle_drain`] call moves per batch.
pub const IDLE_DRAIN_CAP: usize = 64;

/// Fresh private poller handle plus its bookkeeping state.
pub type IdlePollNew<S, P> = IoResult<(S, P)>;

/// Result of detaching a socket; the untouched socket comes back on failure.
pub type IdleDetachResult<S, P> = Result<P, (S, IoError)>;

/// Generation-checked handle naming one parked connection.
///
/// The raw word is opaque to a backend: it is produced by the batch watch and
/// only ever compared or fed back to the driver that issued it.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub struct IdleKey(u64);

impl IdleKey {
  /// Packs the handle into one 64-bit word.
  #[inline]
  pub const fn to_u64(self) -> u64 {
    self.0
  }

  /// Unpacks a word previously written by [`IdleKey::to_u64`].
  #[inline]
  pub const fn from_u64(raw: u64) -> Self {
    Self(raw)
  }
}

/// Readiness event reported by an idle batch watch wait.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct IdleEvent {
  /// Handle of the parked connection that became readable or hung up.
  pub key: IdleKey,
  /// Whether the peer closed its write direction or reset the connection.
  pub hup: bool,
}

/// Outcome of parking an idle handle: either the assigned [`IdleKey`] or the
/// untouched handle alongside an error.
pub type IdleParkResult<Sock, Out = IdleKey> = Result<Out, (Sock, IoError)>;

/// Outcome of asynchronous idle parking, carrying `None` in the error payload
/// when a settled handle was consumed before reattachment failed.
pub type IdleParkMaybeResult<Sock, T> = IdleParkResult<Option<(Sock, T)>>;

/// Batch wait and fast inline I/O contract over idle sockets driven by a single
/// event-loop driver.
pub trait IdlePollDriver: TcpDriver {
  /// Batch watch set holding parked sockets and inline caller metadata `T`.
  type IdleSet<T>;

  /// Creates an empty batch watch set on this driver.
  fn idle_set_new<T>(&self) -> IoResult<Self::IdleSet<T>>;

  /// Number of live parked connections inside `set`.
  fn idle_len<T>(set: &Self::IdleSet<T>) -> usize;

  /// Backing slab page count currently allocated by `set`.
  fn idle_page_cnt<T>(set: &Self::IdleSet<T>) -> usize;

  /// Parks `sock` with caller metadata `meta`, returning both untouched alongside
  /// any backend failure.
  fn idle_park<T>(
    &self,
    set: &mut Self::IdleSet<T>,
    sock: Self::Sock,
    meta: T,
  ) -> IdleParkResult<(Self::Sock, T)>;

  /// Parks `sock` asynchronously after settling any cancelled in-flight operations.
  ///
  /// Backends whose detach is synchronous simply forward to [`IdlePollDriver::idle_park`].
  /// Returns `None` in the error payload only when re-attaching a settled
  /// descriptor fails after consuming the underlying handle.
  fn idle_park_settled<'a, T>(
    &'a self,
    set: &'a mut Self::IdleSet<T>,
    sock: Self::Sock,
    meta: T,
  ) -> impl Future<Output = IdleParkMaybeResult<Self::Sock, T>> + use<'a, Self, T> {
    let res = self
      .idle_park(set, sock, meta)
      .map_err(|(pair, err)| (Some(pair), err));
    async move { res }
  }

  /// Borrows caller metadata associated with `key`, if still live.
  fn idle_get<T>(set: &Self::IdleSet<T>, key: IdleKey) -> Option<&T>;

  /// Mutably borrows caller metadata associated with `key`, if still live.
  fn idle_get_mut<T>(set: &mut Self::IdleSet<T>, key: IdleKey) -> Option<&mut T>;

  /// Issues one non-blocking read on parked `key`, or reports `WouldBlock`.
  fn idle_try_recv<T>(
    &self,
    set: &mut Self::IdleSet<T>,
    key: IdleKey,
    buf: &mut [u8],
  ) -> IoResult<usize>;

  /// Issues one non-blocking write on parked `key`, or reports `WouldBlock`.
  fn idle_try_send<T>(
    &self,
    set: &mut Self::IdleSet<T>,
    key: IdleKey,
    buf: &[u8],
  ) -> IoResult<usize>;

  /// Re-arms one-shot readiness on parked `key` after inline handling.
  fn idle_rearm<T>(&self, set: &mut Self::IdleSet<T>, key: IdleKey) -> IoResult<()>;

  /// Removes `key` from `set` and returns a driver socket ready for full async I/O
  /// alongside its caller metadata `T`.
  fn idle_unpark<T>(&self, set: &mut Self::IdleSet<T>, key: IdleKey) -> IoResult<(Self::Sock, T)>;

  /// Closes `key` and releases its descriptor and metadata without re-adopting it.
  fn idle_close<T>(&self, set: &mut Self::IdleSet<T>, key: IdleKey) -> Option<T>;

  /// Releases completely empty slab pages back to the allocator and returns how
  /// many pages were freed.
  fn idle_reclaim<T>(&self, set: &mut Self::IdleSet<T>) -> usize;

  /// Whether at least one empty slab page exceeds the steady-state headroom budget.
  fn idle_has_reclaim<T>(set: &Self::IdleSet<T>) -> bool;

  /// Re-arms one-shot readiness on all `key_li` entries, continuing past errors
  /// and returning the first error encountered.
  fn idle_rearm_batch<T>(&self, set: &mut Self::IdleSet<T>, key_li: &[IdleKey]) -> IoResult<()>;

  /// Closes every live entry in `key_li`, passing each entry's metadata to `on_meta`,
  /// and returns the number of live connections closed.
  fn idle_close_batch<T>(
    &self,
    set: &mut Self::IdleSet<T>,
    key_li: &[IdleKey],
    on_meta: impl FnMut(T),
  ) -> usize;

  /// Waits until at least one parked connection becomes readable or hangs up.
  fn idle_wait<'a, T>(
    &'a self,
    set: &'a mut Self::IdleSet<T>,
    out: &'a mut [IdleEvent],
  ) -> impl Future<Output = IoResult<usize>> + use<'a, Self, T>;
}

/// Poller contract implemented by a backend that supports the idle batch watch.
///
/// Keys passed to the poller are opaque `u64` values owned by the caller; a
/// backend only stores and reports them back.
pub trait IdlePoll: TcpDriver {
  /// Backend-specific poller bookkeeping.
  ///
  /// Zero-sized on Linux, where `epoll` keeps no per-set state, and a queued
  /// re-arm batch on macOS, where changes are submitted with the next drain.
  type PollState;

  /// Handle of a connection detached from the main loop while it stays parked.
  type Parked;

  /// Whether the kernel drops a fired one-shot interest on its own
  /// (`kqueue` with `EV_ONESHOT`).
  const AUTO_DEL_ON_FIRE: bool;

  /// Creates the private poller descriptor adopted as a driver socket, plus its
  /// bookkeeping state.
  ///
  /// # Errors
  ///
  /// Reports a failed poller creation or adoption.
  fn idle_poll_new(&self) -> IdlePollNew<Self::Sock, Self::PollState>;

  /// Checks poller ownership before removing an entry for reattachment.
  ///
  /// Backends with driver-local identifiers must reject a foreign poller
  /// before the set transfers ownership of its parked socket and metadata.
  ///
  /// # Errors
  ///
  /// Returns an error if this driver cannot use the poller.
  #[inline]
  fn idle_check_poll(&self, _poll: &Self::Sock) -> IoResult<()> {
    Ok(())
  }

  /// Address family of `sock` without issuing a syscall.
  fn idle_sock_domain(&self, sock: &Self::Sock) -> Domain;

  /// Detaches `sock` from the main loop and returns its parked handle.
  ///
  /// # Errors
  ///
  /// Returns the untouched socket alongside the backend failure.
  fn idle_detach(&self, sock: Self::Sock) -> IdleDetachResult<Self::Sock, Self::Parked>;

  /// Waits for cancelled in-flight operations on `sock` to finish settling before detaching.
  ///
  /// Default implementation forwards directly to [`IdlePoll::idle_detach`].
  fn idle_settle_detach<'a>(
    &'a self,
    sock: Self::Sock,
  ) -> impl Future<Output = IdleDetachResult<Self::Sock, Self::Parked>> + use<'a, Self> {
    let res = self.idle_detach(sock);
    async move { res }
  }

  /// Re-attaches a parked handle to the main loop.
  ///
  /// # Errors
  ///
  /// Reports a handle whose descriptor was already taken by a close.
  fn idle_attach(&self, parked: Self::Parked, domain: Domain) -> IoResult<Self::Sock>;

  /// Arms one-shot readability for `sock` on the private poller under `key`.
  ///
  /// # Errors
  ///
  /// Reports a rejected registration.
  fn idle_watch(
    &self,
    poll: &Self::Sock,
    state: &mut Self::PollState,
    sock: &Self::Sock,
    key: u64,
  ) -> IoResult<()>;

  /// Removes any interest in a socket that never finished parking.
  ///
  /// A failed detach hands the live socket back, so the registration made for
  /// it must be dropped by descriptor instead of by parked handle.
  fn idle_unwatch_sock(&self, poll: &Self::Sock, state: &mut Self::PollState, sock: &Self::Sock);

  /// Re-arms one-shot readability for an already parked handle.
  ///
  /// Returns `true` when the change is queued for the next drain instead of
  /// being submitted immediately.
  ///
  /// # Errors
  ///
  /// Reports a rejected registration.
  fn idle_rewatch(
    &self,
    poll: &Self::Sock,
    state: &mut Self::PollState,
    parked: &Self::Parked,
    key: u64,
  ) -> IoResult<bool>;

  /// Re-arms one-shot readiness for a batch of parked handles.
  ///
  /// Processes the entire slice and returns the first backend error encountered.
  fn idle_rewatch_batch(
    &self,
    poll: &Self::Sock,
    state: &mut Self::PollState,
    item_li: &[(&Self::Parked, u64)],
    out_queued: &mut [bool],
  ) -> IoResult<()> {
    let mut first_err = None;
    for ((parked, key), queued) in item_li.iter().zip(out_queued.iter_mut()) {
      match self.idle_rewatch(poll, state, parked, *key) {
        Ok(q) => *queued = q,
        Err(err) => {
          *queued = false;
          if first_err.is_none() {
            first_err = Some(err);
          }
        }
      }
    }
    if let Some(err) = first_err {
      Err(err)
    } else {
      Ok(())
    }
  }

  /// Cancels a queued, unsubmitted re-arm for `parked`.
  ///
  /// Returns `true` when such a queued change was dropped, so no explicit
  /// delete syscall is needed.
  fn idle_cancel_queued(&self, state: &mut Self::PollState, parked: &Self::Parked) -> bool;

  /// Cancels queued, unsubmitted re-arms for a batch of parked handles.
  fn idle_cancel_queued_batch(&self, state: &mut Self::PollState, parked_li: &[&Self::Parked]) {
    for parked in parked_li {
      let _ = self.idle_cancel_queued(state, parked);
    }
  }

  /// Removes any live interest in `parked` from the private poller.
  fn idle_unwatch(&self, poll: &Self::Sock, state: &mut Self::PollState, parked: &Self::Parked);

  /// Drains up to `max_cnt` ready events without blocking.
  ///
  /// `max_cnt` is at most [`IDLE_DRAIN_CAP`]; a backend bounds its scratch
  /// array by that constant.
  ///
  /// `on_event` receives the opaque key and whether the peer hung up.
  ///
  /// # Errors
  ///
  /// Reports a failed wait or drain.
  fn idle_drain(
    &self,
    poll: &Self::Sock,
    state: &mut Self::PollState,
    max_cnt: usize,
    on_event: impl FnMut(u64, bool),
  ) -> IoResult<usize>;

  /// Releases spare capacity held by `state`.
  fn idle_release(&self, state: &mut Self::PollState);

  /// Monotonic nanoseconds that smooth the page-reclaim watermark.
  ///
  /// Only the difference between two readings matters, so the origin is
  /// irrelevant.
  fn idle_now_ns(&self) -> u64;

  /// Clears cached read readiness on the private poller and reports whether any
  /// cached bit was dropped.
  fn idle_clear_read_ready(&self, poll: &Self::Sock) -> bool;

  /// Issues one non-blocking receive on a parked handle.
  ///
  /// # Errors
  ///
  /// Reports [`crate::ErrorKind::WouldBlock`] when no bytes are queued.
  fn idle_recv(&self, parked: &mut Self::Parked, buf: &mut [u8]) -> IoResult<usize>;

  /// Issues one non-blocking send on a parked handle.
  ///
  /// # Errors
  ///
  /// Reports [`crate::ErrorKind::WouldBlock`] when the send buffer is full.
  fn idle_send(&self, parked: &Self::Parked, buf: &[u8]) -> IoResult<usize>;
}
