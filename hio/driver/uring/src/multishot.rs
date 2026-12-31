#![cfg(all(target_os = "linux", any(feature = "tcp", feature = "uds")))]

//! Shared state machine of the multishot managed receive pumps.
//!
//! A stream receive and a datagram `recvmsg` queue different payloads -- one
//! hands out blocks the kernel selected from a provided ring, the other copies
//! every datagram into a pooled rental -- but they park callers on one kernel
//! entry, join or open that entry on the first poll, and retire it through the
//! same bookkeeping. This module owns that skeleton; [`crate::recvm`] and
//! [`crate::udp::recvmsg`] supply the entry and the caller outcome through
//! [`MultiShotEntry`] and [`MultiShotPump`].

use std::{
  cell::{Cell, RefCell},
  collections::VecDeque,
  future::Future,
  marker::PhantomData,
  pin::Pin,
  rc::Rc,
  task::{Context, Poll, Waker},
};

use hio_slab::{GenSlab, ReadyKey, Slab};

#[cfg(feature = "tcp")]
use crate::uring::abi::{IORING_CQE_BUFFER_SHIFT, IORING_CQE_F_BUF_MORE, IORING_CQE_F_BUFFER};
use crate::{
  net::SharedFd,
  uring::{
    DriverInner,
    abi::{IORING_CQE_F_MORE, Sqe},
    inner::FdEntry,
  },
  waiter::MultiWaker,
};

mod reap;
pub(crate) use reap::*;

/// One decoded completion of a multishot receive.
///
/// The two flags this backend inspects are split out so the bit layout is
/// covered by a unit test instead of only by a live kernel.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct RecvCqe {
  /// Whether the entry stays armed after this completion.
  pub(crate) more: bool,
  /// Whether the selected block was only partially consumed and keeps serving
  /// later completions.
  #[cfg(feature = "tcp")]
  pub(crate) buf_more: bool,
  /// Block the kernel selected, when it selected one.
  #[cfg(feature = "tcp")]
  pub(crate) bid: Option<u16>,
}

/// Decodes the flags of one multishot receive completion.
#[inline]
pub(crate) fn decode_cqe(flag: u32) -> RecvCqe {
  RecvCqe {
    more: flag & IORING_CQE_F_MORE != 0,
    #[cfg(feature = "tcp")]
    buf_more: flag & IORING_CQE_F_BUF_MORE != 0,
    #[cfg(feature = "tcp")]
    bid: (flag & IORING_CQE_F_BUFFER != 0).then_some((flag >> IORING_CQE_BUFFER_SHIFT) as u16),
  }
}

/// Action the close path takes on one entry.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum DropState {
  /// Nothing is in the kernel, so the entry retires immediately.
  Retire,
  /// The kernel still owns the entry, so one cancel must be queued.
  Cancel,
  /// The kernel still owns the entry and a cancel is already in flight.
  Wait,
}

/// Classifies the entry for the close path and records a queued cancel.
#[inline]
pub(crate) fn close_state(armed: bool, cancelling: &mut bool) -> DropState {
  if !armed {
    DropState::Retire
  } else if *cancelling {
    DropState::Wait
  } else {
    *cancelling = true;
    DropState::Cancel
  }
}

/// State every multishot entry shares.
///
/// The descriptor, its fixed-table index, the parked-caller list and the arm
/// flags move here unchanged, so every protocol keeps only its payload queue
/// and its completion parse.
pub(crate) struct MultiShotState {
  /// Descriptor the entry serves, dropped once the handle closes.
  pub(crate) fd: Option<SharedFd>,
  /// Fixed-table index of the descriptor, when it owns one.
  pub(crate) fixed_idx: Option<u32>,
  /// Callers parked for the next outcome.
  pub(crate) waker: MultiWaker,
  /// Whether the multishot entry is currently in the ring.
  pub(crate) armed: bool,
  /// Whether the kernel rejected the multishot form for this handle.
  pub(crate) retired: bool,
  /// Whether the entry waits for the completion of our own cancel.
  pub(crate) cancelling: bool,
  /// Whether the handle closed and the entry waits for its last completion.
  pub(crate) closing: bool,
  /// Raw OS error that ended this handle, reported by later polls.
  pub(crate) terminal: Option<i32>,
}

impl MultiShotState {
  /// Wraps a fresh descriptor and its fixed-table index.
  #[inline]
  pub(crate) fn new(fd: SharedFd, fixed_idx: Option<u32>) -> Self {
    Self {
      fd: Some(fd),
      fixed_idx,
      waker: MultiWaker::new(),
      armed: false,
      retired: false,
      cancelling: false,
      closing: false,
      terminal: None,
    }
  }

  /// Marks the entry as closed and takes its descriptor reference.
  #[inline]
  fn close(&mut self) -> Option<SharedFd> {
    self.closing = true;
    self.fd.take()
  }

  /// Classifies the entry for the close path.
  #[inline]
  fn drop_state(&mut self) -> DropState {
    close_state(self.armed, &mut self.cancelling)
  }
}

/// One protocol's multishot entry, as the shared skeleton sees it.
///
/// The implementation keeps its own payload, ready queue and extra flags; the
/// skeleton only names the operations it drives.
pub(crate) trait MultiShotEntry: 'static {
  /// One queued outcome a caller may take.
  type Item;
  /// Value the caller's future resolves to.
  type Outcome;

  /// Whether the entry leaves its slab as soon as the handle closes, even
  /// while the kernel still holds its request.
  ///
  /// An accept entry retires this way: its callers fall back to the
  /// single-shot accept and a landed descriptor the kernel already opened
  /// belongs to nobody.
  const RETIRE_ON_CLOSE: bool = false;

  /// Whether a successful completion owns a descriptor instead of payload
  /// bytes, so a completion that reaches no entry must close it.
  const OWNS_LANDED_FD: bool = false;

  /// Shared entry state.
  fn state(&self) -> &MultiShotState;

  /// Mutable shared entry state.
  fn state_mut(&mut self) -> &mut MultiShotState;

  /// Queue of outcomes no caller has taken yet.
  fn item_queue(&self) -> &VecDeque<Self::Item>;

  /// Mutable queue of outcomes no caller has taken yet.
  fn item_queue_mut(&mut self) -> &mut VecDeque<Self::Item>;

  /// Whether this entry serves `fd`; a protocol with an auxiliary ring
  /// extends the check with its own identity.
  #[inline]
  fn entry_serves(&self, fd: &SharedFd) -> bool {
    self
      .state()
      .fd
      .as_ref()
      .is_some_and(|cur| cur.eq_slot(fd.slot()))
  }

  /// Whether the connection closed and the entry waits for its last completion.
  #[inline]
  fn entry_closing(&self) -> bool {
    self.state().closing
  }

  /// Takes the next queued item, if a caller has not taken it yet.
  #[inline]
  fn take_item(&mut self) -> Option<Self::Item> {
    self.item_queue_mut().pop_front()
  }

  /// Outcome an idle poll reports, or `None` to park.
  fn idle(&self) -> Option<Self::Outcome>;

  /// Whether the entry needs an arm entry in the ring.
  fn arm_wanted(&self) -> bool;

  /// Waker list of the callers parked on this entry.
  #[inline]
  fn parked_waker(&mut self) -> &mut MultiWaker {
    &mut self.state_mut().waker
  }

  /// Marks the entry as closed and takes its descriptor reference.
  #[inline]
  fn begin_close(&mut self) -> Option<SharedFd> {
    self.state_mut().close()
  }

  /// Drops the queued items and moves every parked waker into `out`.
  fn clear_ready(&mut self, out: &mut Vec<Waker>) {
    self.item_queue_mut().clear();
    self.state_mut().waker.drain(out);
  }

  /// Classifies the entry for the close path.
  #[inline]
  fn close_state(&mut self) -> DropState {
    self.state_mut().drop_state()
  }

  /// Builds the arm entry, or `None` when the descriptor is already gone.
  fn build_arm(&mut self, key: ReadyKey) -> Option<Sqe>;

  /// Records that the arm entry reached the ring.
  #[inline]
  fn set_armed(&mut self) {
    self.state_mut().armed = true;
  }

  /// Wraps one queued item into the caller outcome.
  fn wrap_item(item: Self::Item) -> Self::Outcome;

  /// Whether this entry is still armed in the kernel.
  #[inline]
  fn armed(&self) -> bool {
    self.state().armed
  }

  /// Clears both arm flags because the kernel reported the entry's last
  /// completion.
  #[inline]
  fn clear_arm(&mut self) {
    let state = self.state_mut();
    state.armed = false;
    state.cancelling = false;
  }

  /// Whether a backpressure cancel is in flight.
  #[inline]
  fn cancelling(&self) -> bool {
    self.state().cancelling
  }

  /// Records a queued backpressure cancel.
  #[inline]
  fn mark_cancelling(&mut self) {
    self.state_mut().cancelling = true;
  }

  /// Queues one outcome for the next caller.
  #[inline]
  fn push_item(&mut self, item: Self::Item) {
    self.item_queue_mut().push_back(item);
  }

  /// Number of outcomes no caller has taken yet.
  #[inline]
  fn ready_len(&self) -> usize {
    self.item_queue().len()
  }

  /// Whether the entry delivered its last outcome and holds no kernel work.
  ///
  /// A finished entry has no arm in the kernel, no cancel in flight, an empty
  /// queue and only terminal outcomes left, so it can leave its slab and
  /// release the descriptor and block ring it kept alive.
  fn finished(&self) -> bool;

  /// Marks the entry as unable to arm again for this handle.
  ///
  /// The retired state reaches the caller through [`Self::idle`], so nothing is
  /// queued: a synthetic item would outlive the last caller and keep the
  /// descriptor pinned to the slab.
  fn retire(&mut self);

  /// Records the per-socket error that ends this entry.
  ///
  /// The error reaches the caller through [`Self::idle`], so nothing is queued.
  fn set_terminal(&mut self, code: i32);

  /// Recycles the block of a completion that reaches no caller.
  fn discard_completion(&mut self, bid: Option<u16>, res: i32, buf_more: bool);

  /// Turns one successful completion into a queued item.
  ///
  /// The entry updates its own flags; the shared skeleton only queues the item,
  /// drains parked callers and retires the form on [`Completion::FormRejected`].
  fn take_completion(
    &mut self,
    bid: Option<u16>,
    res: i32,
    more: bool,
    buf_more: bool,
  ) -> Completion<Self::Item>;

  /// Retires the entry after a completion proved its block ring ran dry.
  ///
  /// Every parked caller reads the retirement from `idle` and falls back to the
  /// single-shot entry, so nothing is queued for one caller to consume.
  fn on_enobuf(&mut self) -> bool;
}

/// Outcome of one successful multishot completion.
pub(crate) enum Completion<T> {
  /// A queued item to hand to a caller.
  Item(T),
  /// The entry can no longer serve this handle although the kernel may still
  /// hold it, so it retires and, if still armed, one cancel is queued.
  #[cfg(feature = "tcp")]
  Retire,
  /// The completion proved the multishot form is unavailable for the loop, so
  /// the entry retires and the loop stops arming the form.
  #[cfg(all(feature = "udp", feature = "tcp"))]
  FormRejected,
}

/// Retires an entry and cancels a request the kernel may still hold.
///
/// A protocol retires without ending the kernel request when a selected block
/// cannot be served; leaving that request armed would keep competing with the
/// single-shot fallback for the same socket. One cancel is queued unless the
/// entry is already disarmed or a cancel is in flight. The retired entry keeps
/// re-arming blocked until the terminal completion clears the arm flags.
#[cfg(feature = "tcp")]
#[inline]
fn retire_armed<E: MultiShotEntry>(entry: &mut E, cancel_tag: u64, cancel_li: &mut Vec<u64>) {
  entry.retire();
  if entry.armed() && !entry.cancelling() {
    entry.mark_cancelling();
    cancel_li.push(cancel_tag);
  }
}

/// One protocol's driver-side operations the shared skeleton drives.
pub(crate) trait MultiShotPump: 'static {
  /// Entry type owned by the protocol.
  type Entry: MultiShotEntry<Outcome = Self::Outcome>;
  /// Value the caller's future resolves to.
  type Outcome;
  /// Protocol input the shared skeleton carries but does not inspect, such as
  /// a provided buffer ring. A protocol without one uses `()`.
  type Aux: Clone + Unpin;

  /// Whether the loop retired the multishot form for every handle.
  fn form_off(inner: &DriverInner) -> bool;

  /// Outcome a caller observes when the form is off and no entry can open.
  fn off_outcome() -> Option<Self::Outcome>;

  /// Resolves the entry of `fd`, preferring the handle cache.
  fn resolve(inner: &DriverInner, cached: u64, fd: &SharedFd, aux: &Self::Aux) -> Option<ReadyKey>;

  /// Whether another pool already owns an entry of `fd`.
  fn entry_holds(inner: &DriverInner, fd: &SharedFd) -> bool;

  /// Stores a new entry and queues its arm.
  ///
  /// The error carries the parked callers of an entry this protocol retired
  /// while opening, which the waiter wakes before reporting the failure.
  fn open(
    inner: &mut DriverInner,
    fd: SharedFd,
    fixed_idx: Option<u32>,
    aux: Self::Aux,
  ) -> Result<ReadyKey, Vec<Waker>>;

  /// Queues the arm of `key` for the next pump.
  fn queue_arm(inner: &mut DriverInner, key: ReadyKey);

  /// Looks up one entry under the driver borrow.
  fn entry_mut(inner: &mut DriverInner, key: ReadyKey) -> Option<&mut Self::Entry>;

  /// Removes one entry from the protocol slab.
  fn take(inner: &mut DriverInner, key: ReadyKey) -> Option<Self::Entry>;

  /// Packs `key` into the identifier a handle caches.
  fn pack(key: ReadyKey) -> u64;

  /// Whether a queued item lets the entry arm again.
  fn arm_on_pop(entry: &Self::Entry, off: bool) -> bool;

  /// Arm decision and optional outcome when nothing is queued.
  fn empty(entry: &mut Self::Entry, off: bool) -> (bool, Option<Self::Outcome>);

  /// Outcome reported when another pool owns the entry.
  fn busy_outcome() -> Self::Outcome;

  /// Outcome reported when opening the entry failed.
  #[inline]
  fn open_failed_outcome() -> Self::Outcome {
    Self::busy_outcome()
  }

  /// Outcome reported when the entry disappeared under the caller.
  fn closed_outcome() -> Self::Outcome;

  /// Removes one parked caller from its entry, outside the driver borrow.
  fn unpark(driver: &Rc<RefCell<DriverInner>>, key: ReadyKey, token: u64);

  /// Decodes the entry key of one completion identifier.
  fn completion_key(user_data: u64) -> ReadyKey;

  /// Encodes `key` into the identifier a backpressure cancel names.
  fn cancel_key(key: ReadyKey) -> u64;
}

/// Future that yields the next outcome of one handle's multishot entry.
///
/// The first poll joins (or opens) the entry, every later poll either takes a
/// queued outcome or parks on the entry. Dropping this future leaves the armed
/// entry alive, so data the kernel already selected still reaches the next
/// caller instead of being lost.
pub(crate) struct MultiShotWait<'a, P: MultiShotPump> {
  /// Loop that owns the handle and its entries.
  driver: &'a Rc<RefCell<DriverInner>>,
  /// Descriptor shared with the handle.
  fd: SharedFd,
  /// Fixed-table index of the handle, when it owns one.
  fixed_idx: Option<u32>,
  /// Protocol input the shared skeleton carries across polls.
  aux: P::Aux,
  /// Handle-cached entry identifier, so a later future resolves in O(1).
  cache: &'a Cell<u64>,
  /// Whether this future already created or joined the entry.
  joined: bool,
  /// Slot key of the entry this future joined.
  key: Option<ReadyKey>,
  /// Token of this caller's waker in the entry, removed when it is dropped.
  pub(crate) parked: Option<u64>,
  /// Protocol marker; both markers are zero-sized and never pinned themselves.
  protocol: PhantomData<fn() -> P>,
}

impl<'a, P: MultiShotPump> MultiShotWait<'a, P> {
  /// Builds a wait for the next outcome of `fd`.
  #[inline]
  pub(crate) fn new(
    driver: &'a Rc<RefCell<DriverInner>>,
    fd: SharedFd,
    fixed_idx: Option<u32>,
    aux: P::Aux,
    cache: &'a Cell<u64>,
  ) -> Self {
    Self {
      driver,
      fd,
      fixed_idx,
      aux,
      cache,
      joined: false,
      key: None,
      parked: None,
      protocol: PhantomData,
    }
  }
}

impl<P: MultiShotPump> Future for MultiShotWait<'_, P> {
  type Output = P::Outcome;

  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    let this = self.get_mut();
    let mut inner = this.driver.borrow_mut();
    let off = P::form_off(&inner);
    let key = match this.key {
      Some(key) => key,
      None => match P::resolve(&inner, this.cache.get(), &this.fd, &this.aux) {
        Some(key) => key,
        None if !this.joined => {
          // The retired form forbids a new entry, but an entry a rejection
          // stranded is resolved above and drained before the caller falls
          // back, so its queued outcome and descriptor reference never leak.
          if off && let Some(out) = P::off_outcome() {
            return Poll::Ready(out);
          }
          // A second pool may already have armed this handle; two multishot
          // entries on one descriptor would compete for the same stream.
          if P::entry_holds(&inner, &this.fd) {
            return Poll::Ready(P::busy_outcome());
          }
          this.joined = true;
          let fd = this.fd.clone_in(&mut inner);
          match P::open(&mut inner, fd, this.fixed_idx, this.aux.clone()) {
            Ok(key) => {
              this.cache.set(P::pack(key));
              key
            }
            Err(wake_li) => {
              drop(inner);
              for waker in wake_li {
                waker.wake();
              }
              return Poll::Ready(P::open_failed_outcome());
            }
          }
        }
        // A close removed the entry while this caller was parked.
        None => return Poll::Ready(P::closed_outcome()),
      },
    };
    this.key = Some(key);
    let (arm, ready) = {
      let Some(entry) = P::entry_mut(&mut inner, key) else {
        this.parked = None;
        return Poll::Ready(P::closed_outcome());
      };
      if entry.entry_closing() {
        this.parked = None;
        return Poll::Ready(P::closed_outcome());
      }
      match entry.take_item() {
        Some(item) => (
          P::arm_on_pop(entry, off),
          Some(<P::Entry as MultiShotEntry>::wrap_item(item)),
        ),
        None => match entry.idle() {
          Some(out) => (false, Some(out)),
          None => P::empty(entry, off),
        },
      }
    };
    // Queue the re-arm before returning an item: a drained item can be the
    // last queued outcome of an entry a backpressure cancel disarmed, and
    // returning first would leave that entry unarmed with no arm pending.
    if arm {
      P::queue_arm(&mut inner, key);
    }
    if let Some(out) = ready {
      if let Some(token) = this.parked.take()
        && let Some(entry) = P::entry_mut(&mut inner, key)
      {
        entry.parked_waker().remove(token);
      }
      prune_finished::<P>(&mut inner, key);
      return Poll::Ready(out);
    }
    let Some(entry) = P::entry_mut(&mut inner, key) else {
      this.parked = None;
      return Poll::Ready(P::closed_outcome());
    };
    entry.parked_waker().park_next(&mut this.parked, cx.waker());
    Poll::Pending
  }
}

impl<P: MultiShotPump> Drop for MultiShotWait<'_, P> {
  fn drop(&mut self) {
    let Some(token) = self.parked.take() else {
      return;
    };
    let Some(key) = self.key else {
      return;
    };
    P::unpark(self.driver, key, token);
  }
}

/// Resolves the entry of `fd` in `slab`, preferring the cached key.
///
/// The handle cache answers the steady-state join, while the descriptor slot
/// names the entry for a fresh caller and for the close path. Both are O(1), so
/// a loop with many connections never scans the slab.
#[inline]
pub(crate) fn resolve_entry<E: MultiShotEntry>(
  slab: &GenSlab<E>,
  fd_slab: &Slab<FdEntry>,
  cached: u64,
  key_of: impl Fn(u64) -> Option<ReadyKey>,
  fd: &SharedFd,
  serves: impl Fn(&E) -> bool,
) -> Option<ReadyKey> {
  if cached != 0
    && let Some(key) = key_of(cached)
    && slab.get(key).is_some_and(&serves)
  {
    return Some(key);
  }
  let key = key_of(fd_slab.get(fd.slot())?.multi_udata)?;
  slab.get(key).is_some_and(serves).then_some(key)
}

/// Removes a finished entry from `slab`, releasing its descriptor and ring.
///
/// The entry clears its slot's multishot tag, so the next poll of the same
/// handle opens a fresh entry instead of joining a dead one. Only an entry with
/// no parked caller is removed here; a parked caller observes the terminal
/// outcome first and removes the entry on its own poll.
pub(crate) fn prune_entry<E: MultiShotEntry>(
  slab: &mut GenSlab<E>,
  fd_slab: &mut Slab<FdEntry>,
  key: ReadyKey,
  multi_udata: u64,
) {
  let Some(entry) = slab.get_mut(key) else {
    return;
  };
  if !entry.finished() || !entry.parked_waker().is_empty() {
    return;
  }
  let slot = entry.state().fd.as_ref().map(SharedFd::slot);
  let Some(mut entry) = slab.remove(key) else {
    return;
  };
  release_pruned(&mut entry, slot, fd_slab, multi_udata);
}

/// Releases the descriptor and multishot tag of one removed finished entry.
fn release_pruned<E: MultiShotEntry>(
  entry: &mut E,
  slot: Option<u32>,
  fd_slab: &mut Slab<FdEntry>,
  multi_udata: u64,
) {
  if let Some(fd) = entry.begin_close() {
    drop(fd.release_in(fd_slab));
  }
  if let Some(slot) = slot
    && let Some(fd_entry) = fd_slab.get_mut(slot)
    && fd_entry.multi_udata == multi_udata
  {
    fd_entry.multi_udata = 0;
  }
}

/// Removes a finished entry through the pump's slab access.
#[inline]
pub(crate) fn prune_finished<P: MultiShotPump>(inner: &mut DriverInner, key: ReadyKey) {
  let multi_udata = P::pack(key);
  let slot = {
    let Some(entry) = P::entry_mut(inner, key) else {
      return;
    };
    if !entry.finished() || !entry.parked_waker().is_empty() {
      return;
    }
    entry.state().fd.as_ref().map(SharedFd::slot)
  };
  let Some(mut entry) = P::take(inner, key) else {
    return;
  };
  release_pruned(&mut entry, slot, &mut inner.fd_slab, multi_udata);
}

/// Stores a new entry and queues its arm.
#[cfg(feature = "tcp")]
#[inline]
pub(crate) fn open_entry<E>(
  slab: &mut GenSlab<E>,
  need_arm_li: &mut Vec<ReadyKey>,
  entry: E,
) -> ReadyKey {
  let key = slab.insert(entry);
  need_arm_li.push(key);
  key
}

/// Removes the entry bound to `slot` and hands back its parked wakers.
///
/// An armed entry stays listed until the kernel reports its last completion, so
/// teardown never unregisters the provided ring under a live request. A disarmed
/// entry retires at once, because no completion can arrive to retire it.
pub(crate) fn drop_entry<E: MultiShotEntry>(
  slab: &mut GenSlab<E>,
  fd_slab: &mut Slab<FdEntry>,
  cancel_li: &mut Vec<u64>,
  slot: u32,
  key_of: impl Fn(u64) -> Option<ReadyKey>,
  cancel_key: impl Fn(ReadyKey) -> u64,
) -> Vec<Waker> {
  let Some(fd_entry) = fd_slab.get_mut(slot) else {
    return Vec::new();
  };
  // Validate before clearing: a slot carries at most one tag, so a decoder
  // that rejects it belongs to another pump and must leave the tag for that
  // pump's own `drop_entry` call.
  let Some(key) = key_of(fd_entry.multi_udata) else {
    return Vec::new();
  };
  fd_entry.multi_udata = 0;
  let Some(entry) = slab.get_mut(key) else {
    return Vec::new();
  };
  let mut out = Vec::new();
  if let Some(fd) = entry.begin_close() {
    // The reference leaves the entry here, inside the driver borrow, so it is
    // released into the slot table instead of dropping re-entrantly.
    drop(fd.release_in(fd_slab));
  }
  entry.clear_ready(&mut out);
  if E::RETIRE_ON_CLOSE {
    // The protocol retires at once; a live request still needs its cancel, and
    // its terminal completion then finds no entry to deliver to.
    if entry.armed() && !entry.cancelling() {
      cancel_li.push(cancel_key(key));
    }
    slab.remove(key);
    return out;
  }
  match entry.close_state() {
    DropState::Cancel => cancel_li.push(cancel_key(key)),
    DropState::Retire => {
      slab.remove(key);
    }
    DropState::Wait => {}
  }
  out
}
