//! Socket handles and the cross-thread endpoint release queue.

use std::{
  cell::RefCell,
  fmt::{Debug, Formatter, Result as FmtResult},
  future::{poll_fn, ready},
  marker::PhantomData,
  pin::Pin,
  rc::Rc,
  thread::{self, ThreadId},
};

use hio_queue::SharedMpscSeg;
use hio_trait::{
  AsKtlsFd, BufResult, Domain, IoResult, SockCfg, SockType, TXT_FOREIGN_SOCK, foreign_handle,
};

use crate::driver::{MockDriver, MockInner, wake_all};

/// Endpoints released by unbound handles dropped on any thread.
///
/// A handle may move to another thread before it is adopted, so the queue is
/// shared rather than thread-local: `Drop` only appends a bare endpoint id and
/// the owning driver reclaims it on its next loop step.
pub(crate) type ReleaseQueue = SharedMpscSeg<u64>;

/// Creates the release queue of one driver.
pub(crate) fn new_release_queue() -> ReleaseQueue {
  SharedMpscSeg::new()
}

/// Records an accepted handle dropped before adoption.
fn note_release(queue: &ReleaseQueue, ep_id: u64) {
  queue.push(ep_id);
}

/// Takes every endpoint reported since the previous drain.
pub(crate) fn drain_released(queue: &ReleaseQueue) -> Vec<u64> {
  let mut ep_li = Vec::new();
  // SAFETY: the mock loop owns the single consumer of its release queue.
  while let Some(ep_id) = unsafe { queue.try_pop() } {
    ep_li.push(ep_id);
  }
  ep_li
}

/// Handle opened by a driver but not yet registered on a loop.
#[derive(Debug)]
pub struct MockUnboundSock {
  pub(crate) driver_id: u64,
  pub(crate) ep_id: Option<u64>,
  pub(crate) domain: Domain,
  pub(crate) ty: SockType,
  pub(crate) cfg: SockCfg,
  pub(crate) owner_tid: ThreadId,
  pub(crate) adopted: bool,
  /// Endpoint release queue of the owning driver, shared across threads.
  release: ReleaseQueue,
}

impl MockUnboundSock {
  /// Builds a handle for a socket that no loop owns yet.
  pub(crate) fn local(
    driver_id: u64,
    domain: Domain,
    ty: SockType,
    cfg: SockCfg,
    release: ReleaseQueue,
  ) -> Self {
    Self {
      driver_id,
      ep_id: None,
      domain,
      ty,
      cfg,
      owner_tid: thread::current().id(),
      adopted: false,
      release,
    }
  }

  /// Builds a handle around an accepted endpoint of this driver.
  pub(crate) fn accepted(
    driver_id: u64,
    ep_id: u64,
    domain: Domain,
    ty: SockType,
    cfg: SockCfg,
    release: ReleaseQueue,
  ) -> Self {
    Self {
      driver_id,
      ep_id: Some(ep_id),
      domain,
      ty,
      cfg,
      owner_tid: thread::current().id(),
      adopted: false,
      release,
    }
  }
}

impl Drop for MockUnboundSock {
  fn drop(&mut self) {
    if self.adopted {
      return;
    }
    let Some(ep_id) = self.ep_id else {
      return;
    };
    // Linear ownership crosses threads: an accepted handle dropped anywhere must
    // still release its endpoint, so the id is queued unconditionally and the
    // owning driver reclaims it on the next step.
    note_release(&self.release, ep_id);
  }
}

/// Socket handle registered on one driver.
///
/// The handle keeps the driver state alive, so dropping it releases the endpoint
/// even when no executor runs the close future, matching the platform backends
/// whose handle closes its descriptor on drop.
pub struct MockSock {
  ep_id: u64,
  /// State of the driver that owns the endpoint.
  owner: Rc<RefCell<MockInner>>,
  _not_send: PhantomData<*mut ()>,
}

impl MockSock {
  #[inline]
  pub(crate) fn new(ep_id: u64, owner: Rc<RefCell<MockInner>>) -> Self {
    Self {
      ep_id,
      owner,
      _not_send: PhantomData,
    }
  }

  /// Endpoint numbers are meaningful only in the fabric that created them.
  #[inline]
  pub(crate) fn id_for(&self, driver: &MockDriver) -> IoResult<u64> {
    if Rc::ptr_eq(&self.owner, driver.inner()) {
      Ok(self.ep_id)
    } else {
      Err(foreign_handle(TXT_FOREIGN_SOCK))
    }
  }

  /// Keep directly submitted operations movable until they are polled.
  /// A rejected operation returns its buffer without registering a slot.
  #[inline]
  pub(crate) fn with_buf<B, T, F, G>(
    &self,
    driver: &MockDriver,
    buf: B,
    submit: G,
  ) -> impl Future<Output = BufResult<T, B>> + use<B, T, F, G>
  where
    F: Future<Output = BufResult<T, B>> + Unpin,
    G: FnOnce(u64, B) -> F,
  {
    let mut pending = match self.id_for(driver) {
      Ok(id) => Ok(submit(id, buf)),
      Err(err) => Err(ready((Err(err), buf))),
    };
    poll_fn(move |cx| match &mut pending {
      Ok(fut) => Pin::new(fut).poll(cx),
      Err(fut) => Pin::new(fut).poll(cx),
    })
  }

  /// Multi-step operations may use a pinned async block.
  #[inline]
  pub(crate) fn with_async_buf<B, T, F, G>(
    &self,
    driver: &MockDriver,
    buf: B,
    submit: G,
  ) -> impl Future<Output = BufResult<T, B>> + use<B, T, F, G>
  where
    F: Future<Output = BufResult<T, B>>,
    G: FnOnce(u64, B) -> F,
  {
    let pending = match self.id_for(driver) {
      Ok(id) => Ok(submit(id, buf)),
      Err(err) => Err((err, buf)),
    };
    async move {
      match pending {
        Ok(fut) => fut.await,
        Err((err, buf)) => (Err(err), buf),
      }
    }
  }

  /// Only an empty or blocked socket may return `None`.
  #[inline]
  pub(crate) fn try_io<T>(
    &self,
    driver: &MockDriver,
    op: impl FnOnce(u64) -> Option<IoResult<T>>,
  ) -> Option<IoResult<T>> {
    match self.id_for(driver) {
      Ok(id) => op(id),
      Err(err) => Some(Err(err)),
    }
  }
}

impl Drop for MockSock {
  fn drop(&mut self) {
    let waker_li = {
      let mut inner = self.owner.borrow_mut();
      inner.close_ep(self.ep_id);
      inner.take_read_waker_li()
    };
    wake_all(waker_li);
  }
}

/// The fabric lives in memory, so it never carries a kernel TLS offload.
impl AsKtlsFd for MockSock {}

impl Debug for MockSock {
  fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
    f.debug_struct("MockSock")
      .field("ep_id", &self.ep_id)
      .finish()
  }
}
