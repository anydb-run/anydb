//! Single-core zero-allocation latest-value broadcast channel (`Watch`).
//!
//! Producers overwrite a shared slot in place while bumping a monotonic version
//! counter. Slow consumers automatically skip intermediate values and always
//! observe the newest state via [`Watch::borrow`] or
//! [`WatchRx::borrow_and_update`]. Waiters link stack-pinned `WaiterNode`
//! entries into a wait chain through a stack-pinned drain cursor, so a
//! broadcast allocates zero heap memory and remains safe when a waker
//! destructor re-enters the channel.

use alloc::rc::Rc;
use core::{
  cell::{Cell, Ref, RefCell},
  fmt::{Debug, Formatter, Result as FmtResult},
  future::Future,
  mem::replace,
  ops::Deref,
  pin::Pin,
  ptr::NonNull,
  task::{Context, Poll},
};

use hio_slab::IntrusiveList;

use crate::{
  error::WatchClosed,
  waiter::{self, Enqueue, Settle, WaiterNode, WaiterState, unlink_node},
};

/// Creates a connected single-core [`WatchTx`] / [`WatchRx`] pair seeded with `init`.
///
/// The initial value starts at version `0` and is treated as already seen by the
/// returned [`WatchRx`] so the first [`WatchRx::changed`] call waits for an update
/// or channel closure.
#[inline]
pub fn channel<T>(init: T) -> (WatchTx<T>, WatchRx<T>) {
  let inner = Rc::new(Watch::new_managed(init));
  let rx = WatchRx {
    seen: Cell::new(0),
    inner: Rc::clone(&inner),
  };
  let tx = WatchTx { inner };
  (tx, rx)
}

/// Shared single-core latest-value broadcast container.
///
/// May be embedded directly in a struct without `Rc`, or shared through
/// [`channel`] as a [`WatchTx`] / [`WatchRx`] pair.
pub struct Watch<T> {
  /// Latest stored value.
  val: RefCell<T>,
  /// Monotonically incremented on every committed state update.
  version: Cell<u64>,
  /// Whether the watch has been closed to further updates.
  closed: Cell<bool>,
  /// `true` while [`Watch::notify_all`] owns a drain cursor.
  drain_active: Cell<bool>,
  /// Another broadcast happened during an active drain round.
  pending_broadcast: Cell<bool>,
  /// Live [`WatchTx`] handle count when managed by [`channel`].
  tx_cnt: Cell<usize>,
  /// Pinned waiters observing version advances or closure.
  waiter_li: RefCell<IntrusiveList<WaiterNode>>,
}

impl<T> Watch<T> {
  /// Creates a standalone watch holding `init` at version `0`.
  #[inline]
  pub const fn new(init: T) -> Self {
    Self::with_tx(init, 0)
  }

  /// Creates a channel-managed watch initialized with one active [`WatchTx`].
  #[inline]
  const fn new_managed(init: T) -> Self {
    Self::with_tx(init, 1)
  }

  /// Shared `const` initializer with caller-specified sender refcount.
  #[inline]
  const fn with_tx(init: T, tx_cnt: usize) -> Self {
    Self {
      val: RefCell::new(init),
      version: Cell::new(0),
      closed: Cell::new(false),
      drain_active: Cell::new(false),
      pending_broadcast: Cell::new(false),
      tx_cnt: Cell::new(tx_cnt),
      waiter_li: RefCell::new(IntrusiveList::new()),
    }
  }

  /// Returns the current monotonic update version.
  #[inline]
  pub fn version(&self) -> u64 {
    self.version.get()
  }

  /// Returns `true` once [`Watch::close`] has run or every [`WatchTx`] dropped.
  #[inline]
  pub fn is_closed(&self) -> bool {
    self.closed.get()
  }

  /// Borrows the latest value without altering any receiver's seen version.
  #[inline]
  pub fn borrow(&self) -> WatchRef<'_, T> {
    WatchRef {
      guard: self.val.borrow(),
      version: self.version.get(),
      has_changed: false,
    }
  }

  /// Replaces the stored value, increments the version, and wakes all waiters.
  ///
  /// The old value is dropped before waking waiters and outside the `RefCell`
  /// borrow so a destructor may inspect this watch without conflicting.
  #[inline]
  pub fn send(&self, val: T) -> Result<(), WatchClosed> {
    let old = self.swap_value(val)?;
    drop(old);
    self.notify_all();
    Ok(())
  }

  /// Replaces the stored value, wakes all waiters, and returns the previous value.
  #[inline]
  pub fn send_replace(&self, val: T) -> Result<T, WatchClosed> {
    let old = self.swap_value(val)?;
    self.notify_all();
    Ok(old)
  }

  /// Mutates the stored value in place, increments the version, and wakes all waiters.
  #[inline]
  pub fn send_modify(&self, f: impl FnOnce(&mut T)) -> Result<(), WatchClosed> {
    let _ = self.send_if_modified(|val| {
      f(val);
      true
    })?;
    Ok(())
  }

  /// Conditionally mutates the stored value in place.
  ///
  /// Wakes waiters and increments the version only when `f` returns `true`.
  /// Returns `Ok(true)` if notified, or `Ok(false)` if unchanged.
  pub fn send_if_modified(&self, f: impl FnOnce(&mut T) -> bool) -> Result<bool, WatchClosed> {
    if self.closed.get() {
      return Err(WatchClosed);
    }
    let modified = {
      let mut slot = self.val.borrow_mut();
      let modified = f(&mut slot);
      if modified {
        self.bump_version();
      }
      modified
    };
    if modified {
      self.notify_all();
    }
    Ok(modified)
  }

  /// Marks the watch closed and wakes every queued waiter.
  ///
  /// Waiters with an unseen version still observe [`Ok(())`](Ok) first before a
  /// subsequent wait yields [`WatchClosed`].
  pub fn close(&self) {
    if !self.closed.replace(true) {
      self.notify_all();
    }
  }

  /// Returns a future waiting until `version != seen.get()` or the watch closes.
  ///
  /// On ready [`Ok(())`](Ok), `seen` is updated to the latest version observed.
  #[inline]
  pub fn changed<'a>(&'a self, seen: &'a Cell<u64>) -> WatchChangedFut<'a, T> {
    WatchChangedFut {
      watch: self,
      seen,
      waiter: WaiterNode::new(),
    }
  }

  /// Swaps the stored value under a tight mutable borrow and advances the version.
  #[inline]
  fn swap_value(&self, val: T) -> Result<T, WatchClosed> {
    if self.closed.get() {
      return Err(WatchClosed);
    }
    let mut slot = self.val.borrow_mut();
    let old = replace(&mut *slot, val);
    self.bump_version();
    Ok(old)
  }

  #[inline]
  fn bump_version(&self) {
    self.version.set(self.version.get().wrapping_add(1));
  }

  /// Broadcasts to all waiters queued at entry using a pinned drain cursor.
  fn notify_all(&self) {
    waiter::notify_all(&self.waiter_li, &self.drain_active, &self.pending_broadcast);
  }
}

impl<T: Default> Default for Watch<T> {
  #[inline]
  fn default() -> Self {
    Self::new(T::default())
  }
}

impl<T: Debug> Debug for Watch<T> {
  fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
    f.debug_struct("Watch")
      .field("version", &self.version.get())
      .field("closed", &self.closed.get())
      .finish_non_exhaustive()
  }
}

/// Producer handle returned by [`channel`].
///
/// Cloning shares the same underlying watch; dropping the last [`WatchTx`]
/// closes the watch automatically.
pub struct WatchTx<T> {
  inner: Rc<Watch<T>>,
}

impl<T> WatchTx<T> {
  /// Replaces the stored value and wakes all subscribed receivers.
  #[inline]
  pub fn send(&self, val: T) -> Result<(), WatchClosed> {
    self.inner.send(val)
  }

  /// Replaces the stored value, wakes all receivers, and returns the prior value.
  #[inline]
  pub fn send_replace(&self, val: T) -> Result<T, WatchClosed> {
    self.inner.send_replace(val)
  }

  /// Mutates the stored value in place and notifies all receivers.
  #[inline]
  pub fn send_modify(&self, f: impl FnOnce(&mut T)) -> Result<(), WatchClosed> {
    self.inner.send_modify(f)
  }

  /// Conditionally mutates the stored value and notifies only if `f` returns `true`.
  #[inline]
  pub fn send_if_modified(&self, f: impl FnOnce(&mut T) -> bool) -> Result<bool, WatchClosed> {
    self.inner.send_if_modified(f)
  }

  /// Borrows the latest stored value.
  #[inline]
  pub fn borrow(&self) -> WatchRef<'_, T> {
    self.inner.borrow()
  }

  /// Creates a new [`WatchRx`] initialized with the current version as seen.
  #[inline]
  pub fn subscribe(&self) -> WatchRx<T> {
    WatchRx {
      seen: Cell::new(self.inner.version.get()),
      inner: Rc::clone(&self.inner),
    }
  }

  /// Returns `true` if the watch has been explicitly closed.
  #[inline]
  pub fn is_closed(&self) -> bool {
    self.inner.is_closed()
  }

  /// Closes the watch immediately without waiting for all [`WatchTx`] clones to drop.
  #[inline]
  pub fn close(&self) {
    self.inner.close();
  }
}

impl<T> Clone for WatchTx<T> {
  #[inline]
  fn clone(&self) -> Self {
    self.inner.tx_cnt.set(self.inner.tx_cnt.get() + 1);
    Self {
      inner: Rc::clone(&self.inner),
    }
  }
}

impl<T> Drop for WatchTx<T> {
  #[inline]
  fn drop(&mut self) {
    let rem = self.inner.tx_cnt.get().saturating_sub(1);
    self.inner.tx_cnt.set(rem);
    if rem == 0 {
      self.inner.close();
    }
  }
}

impl<T: Debug> Debug for WatchTx<T> {
  fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
    f.debug_struct("WatchTx")
      .field("version", &self.inner.version.get())
      .field("closed", &self.inner.closed.get())
      .finish()
  }
}

/// Subscriber handle returned by [`channel`] or [`WatchTx::subscribe`].
pub struct WatchRx<T> {
  /// Last version observed by this receiver.
  seen: Cell<u64>,
  inner: Rc<Watch<T>>,
}

impl<T> WatchRx<T> {
  /// Borrows the current value without marking changes as seen.
  #[inline]
  pub fn borrow(&self) -> WatchRef<'_, T> {
    let ver = self.inner.version.get();
    WatchRef {
      guard: self.inner.val.borrow(),
      version: ver,
      has_changed: ver != self.seen.get(),
    }
  }

  /// Borrows the current value and marks its version as seen.
  #[inline]
  pub fn borrow_and_update(&mut self) -> WatchRef<'_, T> {
    let ver = self.inner.version.get();
    let changed = ver != self.seen.replace(ver);
    WatchRef {
      guard: self.inner.val.borrow(),
      version: ver,
      has_changed: changed,
    }
  }

  /// Returns whether a newer value has been sent since the last observation.
  ///
  /// Returns `Err(WatchClosed)` once closed with no unseen version pending.
  #[inline]
  pub fn has_changed(&self) -> Result<bool, WatchClosed> {
    if self.inner.version.get() != self.seen.get() {
      Ok(true)
    } else if self.inner.closed.get() {
      Err(WatchClosed)
    } else {
      Ok(false)
    }
  }

  /// Waits until a new value is sent (relative to this receiver's last seen
  /// version) or the watch closes.
  #[inline]
  pub fn changed(&mut self) -> WatchChangedFut<'_, T> {
    self.inner.changed(&self.seen)
  }

  /// Awaits updates until `pred` returns `true` for the latest value.
  ///
  /// Evaluates `pred` on the current value first and marks it seen before
  /// waiting on subsequent changes.
  pub async fn wait_until(&mut self, mut pred: impl FnMut(&T) -> bool) -> Result<(), WatchClosed> {
    loop {
      {
        let cur = self.borrow_and_update();
        if pred(&cur) {
          return Ok(());
        }
      }
      self.changed().await?;
    }
  }
}

impl<T> Clone for WatchRx<T> {
  #[inline]
  fn clone(&self) -> Self {
    Self {
      seen: Cell::new(self.seen.get()),
      inner: Rc::clone(&self.inner),
    }
  }
}

impl<T: Debug> Debug for WatchRx<T> {
  fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
    f.debug_struct("WatchRx")
      .field("seen", &self.seen.get())
      .field("version", &self.inner.version.get())
      .field("closed", &self.inner.closed.get())
      .finish()
  }
}

/// Shared borrow guard for the latest value stored in a [`Watch`].
pub struct WatchRef<'a, T> {
  guard: Ref<'a, T>,
  version: u64,
  has_changed: bool,
}

impl<T> WatchRef<'_, T> {
  /// Returns the version associated with this borrowed snapshot.
  #[inline]
  pub fn version(&self) -> u64 {
    self.version
  }

  /// Returns `true` if this snapshot was newer than the receiver's previously seen version.
  #[inline]
  pub fn has_changed(&self) -> bool {
    self.has_changed
  }
}

impl<T> Deref for WatchRef<'_, T> {
  type Target = T;

  #[inline]
  fn deref(&self) -> &Self::Target {
    &self.guard
  }
}

impl<T: Debug> Debug for WatchRef<'_, T> {
  fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
    f.debug_struct("WatchRef")
      .field("val", &*self.guard)
      .field("version", &self.version)
      .field("has_changed", &self.has_changed)
      .finish()
  }
}

/// Zero-allocation future returned by [`Watch::changed`] and [`WatchRx::changed`].
#[must_use = "futures do nothing unless awaited or polled"]
pub struct WatchChangedFut<'a, T> {
  watch: &'a Watch<T>,
  seen: &'a Cell<u64>,
  waiter: WaiterNode,
}

impl<T> WatchChangedFut<'_, T> {
  /// Evaluates version / closure readiness without mutating `waiter`.
  #[inline]
  fn probe(&self) -> Settle<Result<(), WatchClosed>> {
    let ver = self.watch.version.get();
    if ver != self.seen.get() {
      self.seen.set(ver);
      return Settle::Ready(Ok(()));
    }
    if self.watch.closed.get() {
      return Settle::Ready(Err(WatchClosed));
    }
    Settle::Pending
  }
}

impl<T> Debug for WatchChangedFut<'_, T> {
  fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
    f.debug_struct("WatchChangedFut")
      .field("state", &self.waiter.state.get())
      .finish()
  }
}

impl<T> Future for WatchChangedFut<'_, T> {
  type Output = Result<(), WatchClosed>;

  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    // Shared borrow keeps Tree Borrows sound while the intrusive list holds our raw node.
    let this = self.as_ref().get_ref();
    let watch = this.watch;
    match this.waiter.state.get() {
      WaiterState::NotifiedAll => {
        this.waiter.state.set(WaiterState::Idle);
        drop(this.waiter.waker.take());
        if let Settle::Ready(res) = this.probe() {
          return Poll::Ready(res);
        }
      }
      WaiterState::Queued => {
        if !this
          .waiter
          .poll_queued(cx, || this.waiter.state.get().is_settled())
        {
          // Still check direct version changes even if an earlier wake stayed unsettled.
          if let Settle::Ready(res) = this.probe() {
            let waiter = NonNull::from(&this.waiter);
            // SAFETY: `this.waiter` is pinned inside `self` for as long as it can stay linked.
            unsafe { unlink_node(waiter, &this.waiter.state, &watch.waiter_li) };
            drop(this.waiter.waker.take());
            return Poll::Ready(res);
          }
          return Poll::Pending;
        }
        this.waiter.state.set(WaiterState::Idle);
        drop(this.waiter.waker.take());
        if let Settle::Ready(res) = this.probe() {
          return Poll::Ready(res);
        }
      }
      _ => {}
    }

    // SAFETY: `this.waiter` stays pinned inside `self` while linked into `watch.waiter_li`.
    match unsafe {
      this.waiter.enqueue(
        cx,
        || this.probe(),
        || {},
        |cloned| {
          // SAFETY: covered by enclosing `unsafe` block; `WaiterNode` is pinned.
          this
            .waiter
            .link(NonNull::from(&this.waiter), &watch.waiter_li, Some(cloned));
        },
      )
    } {
      Enqueue::Ready(res, waker) => {
        drop(waker);
        Poll::Ready(res)
      }
      Enqueue::Queued => Poll::Pending,
    }
  }
}

impl<T> Drop for WatchChangedFut<'_, T> {
  fn drop(&mut self) {
    let this = &*self;
    if this.waiter.state.get() == WaiterState::Queued {
      let waiter = NonNull::from(&this.waiter);
      // SAFETY: `this.waiter` remained pinned while linked into `this.watch.waiter_li`.
      unsafe { unlink_node(waiter, &this.waiter.state, &this.watch.waiter_li) };
    }
    drop(this.waiter.waker.take());
  }
}
