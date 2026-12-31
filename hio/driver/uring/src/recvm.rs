#![cfg(all(target_os = "linux", feature = "tcp"))]

//! Multishot managed receives over a provided buffer ring.
//!
//! `IORING_RECV_MULTISHOT` submits one receive entry per connection and keeps it
//! armed while the kernel selects blocks from the pool's provided buffer ring,
//! so a sustained stream no longer pays one submission per read. Every
//! completion either carries a selected block (`IORING_CQE_F_BUFFER` + buffer
//! id) or reports that the entry ended.
//!
//! The entry lives in the driver instead of inside one future: it survives a
//! dropped caller, queues the blocks it already received and parks fresh
//! callers on its own waker list. A kernel without the multishot form retires
//! the entry once, and a full queue pauses it with an explicit cancel, exactly
//! like the multishot accept pump.

use std::{
  cell::RefCell,
  collections::VecDeque,
  future::Future,
  io,
  pin::Pin,
  rc::Rc,
  task::{Context, Poll, Waker},
};

use hio_slab::ReadyKey;
use hio_trait::{IoError, IoResult, TXT_POOL_EMPTY};

use crate::{
  bufring::PbufRing,
  multishot::{
    Completion, MultiShotEntry, MultiShotPump, MultiShotState, MultiShotWait, drop_entry,
    open_entry, prune_finished, pump_entry_li, resolve_entry,
  },
  net::{SharedFd, UringManagedBuf},
  uring::{DriverInner, MULTI_READY_MAX, abi::Sqe},
  waiter::release_parked,
  wake::{UDATA_RECV_BASE, UDATA_RECV_MAX},
};

/// Message returned when a completion selected a block the ring cannot hand out.
pub(crate) const TXT_RECV_BUF: &str = "the kernel selected an unknown provided buffer";

/// Packs one slot key into the receive identifier range.
#[inline]
pub(crate) fn recv_udata(key: ReadyKey) -> u64 {
  UDATA_RECV_BASE | key.encode()
}

/// Unpacks a receive identifier written by [`recv_udata`].
#[inline]
fn recv_key(user_data: u64) -> ReadyKey {
  ReadyKey::decode(user_data & !UDATA_RECV_BASE)
}

/// Resolves a receive identifier to its slot key, rejecting any value outside
/// the receive range.
#[inline]
fn recv_key_of(user_data: u64) -> Option<ReadyKey> {
  (UDATA_RECV_BASE..=UDATA_RECV_MAX)
    .contains(&user_data)
    .then(|| recv_key(user_data))
}

/// What one managed receive produced.
pub(crate) enum RecvItem {
  /// The kernel wrote into a block the ring handed out.
  Buf(UringManagedBuf),
  /// The peer closed its half of the stream.
  Eof,
  /// This kernel cannot select a block for this connection.
  Unsupported,
  /// Any other terminal failure.
  Err(IoError),
}

/// One multishot receive entry owned by a connection and pool.
pub(crate) struct MultiRecv {
  /// Shared descriptor and arm flags.
  pub(crate) state: MultiShotState,
  /// Ring the kernel selects blocks from.
  pub(crate) pbuf: Rc<PbufRing>,
  /// Blocks and terminal outcomes no caller has taken yet.
  pub(crate) ready_li: VecDeque<RecvItem>,
  /// Whether the stream reached its end, so no further entry is needed.
  pub(crate) eof: bool,
  /// Whether a settle-detach paused this entry until its cancel lands.
  ///
  /// The entry stays armed and keeps its descriptor reference while paused, so
  /// a payload the kernel already read is never discarded; only an explicit
  /// resume may arm it again.
  pub(crate) detaching: bool,
}

impl MultiRecv {
  /// Whether the stream reached its end, so no further entry is needed.
  #[inline]
  pub(crate) fn is_armed(&self) -> bool {
    self.state.armed
  }

  /// Whether buffered data, EOF or a terminal error awaits consumption by the reader.
  #[inline]
  pub(crate) fn has_unread_outcome(&self) -> bool {
    !self.ready_li.is_empty() || self.eof || self.state.terminal.is_some()
  }

  /// Whether the entry still needs an arm entry in the ring.
  #[inline]
  fn wants_arm(&self) -> bool {
    let state = &self.state;
    state.fd.is_some()
      && !state.armed
      && !state.retired
      && !state.cancelling
      && !state.closing
      && !self.detaching
      && !self.eof
      && state.terminal.is_none()
      && self.ready_li.len() < MULTI_READY_MAX
  }

  /// Outcome a poll reports when no queued item remains.
  ///
  /// `None` means the caller parks and waits for the next completion.
  fn idle_item(&self) -> Option<RecvItem> {
    if self.eof {
      Some(RecvItem::Eof)
    } else if self.state.retired {
      Some(RecvItem::Unsupported)
    } else {
      self
        .state
        .terminal
        .map(|code| RecvItem::Err(IoError::from(io::Error::from_raw_os_error(code))))
    }
  }
}

impl MultiShotEntry for MultiRecv {
  type Item = RecvItem;
  type Outcome = MultiRecvOutcome;

  #[inline]
  fn state(&self) -> &MultiShotState {
    &self.state
  }

  #[inline]
  fn state_mut(&mut self) -> &mut MultiShotState {
    &mut self.state
  }

  #[inline]
  fn item_queue(&self) -> &VecDeque<RecvItem> {
    &self.ready_li
  }

  #[inline]
  fn item_queue_mut(&mut self) -> &mut VecDeque<RecvItem> {
    &mut self.ready_li
  }

  #[inline]
  fn idle(&self) -> Option<MultiRecvOutcome> {
    self.idle_item().map(MultiRecvOutcome::Item)
  }

  #[inline]
  fn arm_wanted(&self) -> bool {
    self.wants_arm()
  }

  #[inline]
  fn finished(&self) -> bool {
    let state = &self.state;
    state.fd.is_some()
      && !state.armed
      && !state.cancelling
      && !state.closing
      && self.ready_li.is_empty()
      && (self.eof || state.retired || state.terminal.is_some())
  }

  fn build_arm(&mut self, key: ReadyKey) -> Option<Sqe> {
    let state = &self.state;
    let fd = state.fd.as_ref()?;
    let len = self.pbuf.buf_len().min(i32::MAX as u32);
    Some(
      Sqe::prep_recv_select_multi(fd.as_raw_fd(), self.pbuf.bgid(), len, 0, recv_udata(key))
        .with_maybe_fixed(state.fixed_idx),
    )
  }

  #[inline]
  fn wrap_item(item: RecvItem) -> MultiRecvOutcome {
    MultiRecvOutcome::Item(item)
  }

  #[inline]
  fn retire(&mut self) {
    // `idle_item` reports the retirement, and a queued item would outlive the
    // caller and pin the descriptor while the cancel is in flight.
    self.state.retired = true;
  }

  #[inline]
  fn set_terminal(&mut self, code: i32) {
    // The state keeps the error until the next caller takes it, so no queued
    // item may outlive that caller and pin the descriptor to the slab.
    self.state.terminal = Some(code);
  }

  fn discard_completion(&mut self, bid: Option<u16>, res: i32, buf_more: bool) {
    if let Some(bid) = bid {
      // The ring still tracks the kernel cursor for an incremental block, and a
      // window a caller took before the close defers the recycle.
      self.pbuf.discard_selected(bid, res as usize, buf_more);
    }
  }

  fn take_completion(
    &mut self,
    bid: Option<u16>,
    res: i32,
    _more: bool,
    buf_more: bool,
  ) -> Completion<RecvItem> {
    let item = match bid {
      Some(bid) => {
        // An incremental ring keeps the block after a partial completion and
        // only returns it on the last one. A small payload is handed out as a
        // zero-copy window into the block and a larger one as a private copy,
        // so the caller never observes bytes the kernel will overwrite.
        let buf = self.pbuf.take_selected(bid, res as usize, buf_more);
        match buf {
          Some(buf) => RecvItem::Buf(buf),
          None => RecvItem::Err(IoError::from(io::Error::other(TXT_RECV_BUF))),
        }
      }
      // A clean end of stream selects no block and is a terminal outcome, not
      // a per-caller item: retire it like any other end so every parked caller
      // reads `Eof` from `idle_item` and the last one prunes the entry.
      None if res == 0 => {
        self.eof = true;
        return Completion::Retire;
      }
      // Data without a selected block cannot be handed out from this ring, so
      // the entry retires and cancels its kernel request before the caller
      // falls back to the single-shot entry.
      None => return Completion::Retire,
    };
    Completion::Item(item)
  }

  fn on_enobuf(&mut self) -> bool {
    // Publish a spare block first so a transient `-ENOBUFS` lets the next turn
    // re-arm the multishot receive instead of retiring permanently. Only retire
    // and fall back when no spare identifier or backing block remains.
    if self.pbuf.refill_on_enobuf() {
      return false;
    }
    self.state.retired = true;
    true
  }
}

/// What one parked managed receive caller observed.
pub(crate) enum MultiRecvOutcome {
  /// One outcome of the connection's multishot entry.
  Item(RecvItem),
  /// Another pool already owns the entry of this connection.
  Busy,
  /// The connection closed while the caller was parked.
  Closed,
}

impl DriverInner {
  /// Publishes every pending provided-ring tail before the next arm.
  ///
  /// Blocks returned by dropped managed buffers may still be unpublished; one
  /// tail store per turn covers the whole burst, and a loop without a pending
  /// tail pays no weak-upgrade walk at all.
  pub(crate) fn flush_pbuf_tail(&self) {
    if self.pbuf_tail_dirty.get() > 0 {
      for weak in &self.pbuf_ring_li {
        if let Some(pbuf) = weak.upgrade() {
          pbuf.flush_tail();
        }
      }
    }
  }

  /// Stores a multishot receive entry for one connection and queues its arm.
  fn open_multi_recv(
    &mut self,
    fd: SharedFd,
    fixed_idx: Option<u32>,
    pbuf: Rc<PbufRing>,
  ) -> ReadyKey {
    let slot = fd.slot();
    let key = open_entry(
      &mut self.recv_slab,
      &mut self.recv_need_arm_li,
      MultiRecv {
        state: MultiShotState::new(fd, fixed_idx),
        pbuf,
        ready_li: VecDeque::new(),
        eof: false,
        detaching: false,
      },
    );
    self.set_fd_multi(slot, recv_udata(key));
    key
  }

  /// Returns the live `MultiRecv` slot key attached to `slot`, if any.
  #[inline]
  pub(crate) fn active_multi_recv_key(&self, slot: u32) -> Option<ReadyKey> {
    let key = recv_key_of(self.fd_multi(slot))?;
    self.recv_slab.get(key).is_some().then_some(key)
  }

  /// Whether buffered data, EOF or a terminal error sits inside `slot`'s `MultiRecv`.
  #[inline]
  pub(crate) fn multi_recv_has_unread(&self, slot: u32) -> bool {
    let Some(key) = recv_key_of(self.fd_multi(slot)) else {
      return false;
    };
    self
      .recv_slab
      .get(key)
      .is_some_and(MultiRecv::has_unread_outcome)
  }

  /// Whether `slot` still has an armed `MultiRecv` in the ring.
  #[inline]
  pub(crate) fn multi_recv_armed(&self, slot: u32) -> bool {
    let Some(key) = recv_key_of(self.fd_multi(slot)) else {
      return false;
    };
    self.recv_slab.get(key).is_some_and(MultiRecv::is_armed)
  }

  /// Whether a settle-detach may stop waiting on `slot`'s `MultiRecv`.
  ///
  /// The caller also has to handle the `ref_cnt` condition of a socket without
  /// a multishot entry; this only reports the entry's own readiness.
  #[inline]
  pub(crate) fn multi_recv_settled(&self, slot: u32) -> bool {
    let Some(key) = recv_key_of(self.fd_multi(slot)) else {
      return false;
    };
    self
      .recv_slab
      .get(key)
      .is_some_and(|entry| !entry.is_armed() || entry.has_unread_outcome())
  }

  /// Pauses `slot`'s armed `MultiRecv` and queues one cancel without closing it.
  ///
  /// Returns whether an armed entry was paused. The entry keeps its descriptor
  /// reference, so the socket cannot be detached until the kernel reports the
  /// cancel; a payload the kernel already read into a provided block stays
  /// queued for the next managed receive instead of being discarded.
  pub(crate) fn pause_multi_recv_for_detach(&mut self, slot: u32) -> bool {
    let Some(key) = recv_key_of(self.fd_multi(slot)) else {
      return false;
    };
    let Some(entry) = self.recv_slab.get_mut(key) else {
      return false;
    };
    if !entry.is_armed() {
      return false;
    }
    entry.detaching = true;
    if !entry.state.cancelling {
      entry.state.cancelling = true;
      self.cancel_li.push(recv_udata(key));
    }
    true
  }

  /// Resumes `slot`'s `MultiRecv` after a settle-detach released or abandoned it.
  ///
  /// The entry arms again when a caller still wants it, so a returned
  /// `WouldBlock` or a dropped settle future never leaves it frozen.
  pub(crate) fn resume_multi_recv_after_detach(&mut self, slot: u32) {
    let Some(key) = recv_key_of(self.fd_multi(slot)) else {
      return;
    };
    let Some(entry) = self.recv_slab.get_mut(key) else {
      return;
    };
    if !entry.detaching {
      return;
    }
    entry.detaching = false;
    if entry.wants_arm() {
      self.recv_need_arm_li.push(key);
    }
  }

  /// Removes every entry of `slot`, cancels its kernel operation and hands back
  /// its parked wakers so the caller wakes them outside this borrow.
  pub(crate) fn drop_multi_recv(&mut self, slot: u32) -> Vec<Waker> {
    drop_entry(
      &mut self.recv_slab,
      &mut self.fd_slab,
      &mut self.cancel_li,
      slot,
      recv_key_of,
      recv_udata,
    )
  }

  /// Arms every multishot receive entry the dirty queue still names.
  pub(crate) fn pump_multi_recv(&mut self) -> IoResult<()> {
    self.flush_pbuf_tail();
    pump_entry_li(
      &mut self.recv_slab,
      &mut self.recv_need_arm_li,
      &mut self.ring,
    )
  }
}

/// Future that yields the next outcome of one connection's multishot entry.
///
/// The first poll joins (or opens) the entry, every later poll either takes a
/// queued outcome or parks on the entry. Dropping this future leaves the armed
/// entry alive, so a block the kernel already selected still reaches the next
/// caller instead of being lost.
pub(crate) type MultiRecvWait<'a> = MultiShotWait<'a, RecvPump>;

/// Stream-receive protocol the shared multishot skeleton drives.
pub(crate) struct RecvPump;

impl MultiShotPump for RecvPump {
  type Entry = MultiRecv;
  type Outcome = MultiRecvOutcome;
  type Aux = Rc<PbufRing>;

  #[inline]
  fn form_off(inner: &DriverInner) -> bool {
    inner.recv_multi_off
  }

  #[inline]
  fn off_outcome() -> Option<MultiRecvOutcome> {
    Some(MultiRecvOutcome::Item(RecvItem::Unsupported))
  }

  #[inline]
  fn resolve(
    inner: &DriverInner,
    cached: u64,
    fd: &SharedFd,
    pbuf: &Rc<PbufRing>,
  ) -> Option<ReadyKey> {
    resolve_entry(
      &inner.recv_slab,
      &inner.fd_slab,
      cached,
      recv_key_of,
      fd,
      |entry| entry.entry_serves(fd) && Rc::ptr_eq(&entry.pbuf, pbuf),
    )
  }

  #[inline]
  fn entry_holds(inner: &DriverInner, fd: &SharedFd) -> bool {
    (UDATA_RECV_BASE..=UDATA_RECV_MAX).contains(&inner.fd_multi(fd.slot()))
  }

  #[inline]
  fn open(
    inner: &mut DriverInner,
    fd: SharedFd,
    fixed_idx: Option<u32>,
    pbuf: Rc<PbufRing>,
  ) -> Result<ReadyKey, Vec<Waker>> {
    Ok(inner.open_multi_recv(fd, fixed_idx, pbuf))
  }

  #[inline]
  fn queue_arm(inner: &mut DriverInner, key: ReadyKey) {
    inner.recv_need_arm_li.push(key);
  }

  #[inline]
  fn entry_mut(inner: &mut DriverInner, key: ReadyKey) -> Option<&mut MultiRecv> {
    inner.recv_slab.get_mut(key)
  }

  #[inline]
  fn take(inner: &mut DriverInner, key: ReadyKey) -> Option<MultiRecv> {
    inner.recv_slab.remove(key)
  }

  #[inline]
  fn pack(key: ReadyKey) -> u64 {
    recv_udata(key)
  }

  #[inline]
  fn arm_on_pop(entry: &MultiRecv, off: bool) -> bool {
    !off && entry.arm_wanted()
  }

  #[inline]
  fn empty(_entry: &mut MultiRecv, off: bool) -> (bool, Option<MultiRecvOutcome>) {
    // A retired form is reported to every parked caller through `idle`, so a
    // caller with nothing queued falls back instead of re-arming the entry.
    (
      false,
      off.then_some(MultiRecvOutcome::Item(RecvItem::Unsupported)),
    )
  }

  #[inline]
  fn busy_outcome() -> MultiRecvOutcome {
    MultiRecvOutcome::Busy
  }

  #[inline]
  fn closed_outcome() -> MultiRecvOutcome {
    MultiRecvOutcome::Closed
  }

  fn unpark(driver: &Rc<RefCell<DriverInner>>, key: ReadyKey, token: u64) {
    release_parked(
      driver,
      key,
      token,
      |inner, key| {
        inner
          .recv_slab
          .get_mut(key)
          .map(|entry| &mut entry.state.waker)
      },
      prune_finished::<RecvPump>,
    );
  }

  #[inline]
  fn completion_key(user_data: u64) -> ReadyKey {
    recv_key(user_data)
  }

  #[inline]
  fn cancel_key(key: ReadyKey) -> u64 {
    recv_udata(key)
  }
}

/// Non-destructive readiness wait over an active `MultiRecv` entry.
///
/// Completes as soon as the entry holds unread data, EOF, a terminal error, or
/// is retired/closed, without popping items or cancelling the multishot arm.
pub(crate) struct MultiRecvReadyWait<'a> {
  /// Driver cell owning the `MultiRecv` slab.
  driver: &'a Rc<RefCell<DriverInner>>,
  /// Live `MultiRecv` key observed at wait creation.
  key: ReadyKey,
  /// Waiter token assigned while parked on `entry.state.waker`.
  token: Option<u64>,
}

impl<'a> MultiRecvReadyWait<'a> {
  /// Creates a readiness wait attached to `key`.
  #[inline]
  pub(crate) const fn new(driver: &'a Rc<RefCell<DriverInner>>, key: ReadyKey) -> Self {
    Self {
      driver,
      key,
      token: None,
    }
  }
}

impl Future for MultiRecvReadyWait<'_> {
  type Output = IoResult<()>;

  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    let this = self.get_mut();
    let mut inner = this.driver.borrow_mut();
    let Some(entry) = inner.recv_slab.get_mut(this.key) else {
      this.token = None;
      return Poll::Ready(Ok(()));
    };
    if entry.has_unread_outcome() || entry.state.retired || entry.state.closing {
      if let Some(token) = this.token.take() {
        entry.state.waker.remove(token);
      }
      return Poll::Ready(Ok(()));
    }
    let needs_arm = entry.arm_wanted();
    entry.state.waker.park_next(&mut this.token, cx.waker());
    if needs_arm {
      inner.recv_need_arm_li.push(this.key);
      if let Err(err) = inner.pump_multi_recv() {
        return Poll::Ready(Err(err));
      }
    }
    Poll::Pending
  }
}

impl Drop for MultiRecvReadyWait<'_> {
  fn drop(&mut self) {
    if let Some(token) = self.token.take() {
      RecvPump::unpark(self.driver, self.key, token);
    }
  }
}

/// Resolves an empty managed read, keeping the pool alive and counted.
pub(crate) fn empty_buf(pbuf: &PbufRing) -> IoResult<UringManagedBuf> {
  pbuf
    .empty_buf()
    .ok_or_else(|| IoError::from(io::Error::other(TXT_POOL_EMPTY)))
}
