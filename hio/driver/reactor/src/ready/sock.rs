//! Cached readiness of one socket.

use std::{
  cell::{Cell, RefCell},
  io, mem,
  net::SocketAddr,
  os::fd::{AsRawFd, OwnedFd, RawFd},
  task::{Context, Poll, Waker},
};

#[cfg(feature = "tcp")]
use hio_buf::SizeClass;
#[cfg(all(target_os = "linux", feature = "udp"))]
use hio_posix::udp::UdpAux;
use hio_slab::ReadyKey;
use hio_trait::{Domain, IoError, IoResult, SockType};

#[cfg(feature = "tcp")]
use super::bit::{CLASS_TIER_DEFAULT, CLASS_TIER_MASK, SHORT_READ_MIN, SHORT_READ_STEP};
use super::{
  bit::{
    ERR_SIDE_RD, ERR_SIDE_WR, RD_ASSUMED, RD_EOF, RD_ERR, RD_READY, READ_KERNEL_MASK, ReadyEvent,
    WR_READY,
  },
  waker::{WaitSide, WakerLi},
};

/// Single-core readiness of one socket.
///
/// The handle lives on its loop thread and owns its cached bits, so a hot path
/// reads the mask straight from the handle instead of borrowing the driver or
/// walking a table. The loop keeps one weak slot per key only to resolve a
/// kernel event back to this state. The value is `!Send + !Sync` through the
/// cell and waker containers it holds.
pub struct SockReady {
  /// Cached readiness bits.
  pub(crate) mask: Cell<u8>,
  /// Readable byte count reported by the last readiness event.
  pub(crate) rd_hint: Cell<u32>,
  /// Descriptor the readiness belongs to, used to size a managed receive.
  pub(crate) fd: Cell<RawFd>,
  /// Descriptor the handle owns, taken away by a close.
  owned_fd: Cell<Option<OwnedFd>>,
  /// Address family the socket was opened with.
  domain: Domain,
  /// Transport kind the socket was opened with.
  sock_type: SockType,
  /// Whether this is an `AF_INET6` socket operating in dual-stack mode.
  dual_stack_v6: Cell<bool>,
  /// Loop key of this socket, used to modify its interest.
  pub(crate) key: Cell<ReadyKey>,
  /// Set once the kernel accepted the registration of this socket.
  pub(crate) registered: Cell<bool>,
  /// Whether the writable interest is currently armed.
  pub(crate) wr_armed: Cell<bool>,
  /// Error code of an interest change the kernel rejected, together with the
  /// sides that have not reported it yet.
  ///
  /// Both parked sides observe the failure, and each one consumes only its own
  /// bit, so a rejected change wakes the reader and the writer instead of
  /// letting the first poll swallow the error. A side that never polls keeps
  /// its bit, so its first later poll still reports the rejected change rather
  /// than trusting an interest of unknown state.
  pub(crate) interest_err: Cell<Option<(i32, u8)>>,
  /// Low three bits hold the `SizeClass` discriminant; upper bits count consecutive short reads.
  #[cfg(feature = "tcp")]
  pub(crate) rd_class: Cell<u8>,
  /// Cached Linux UDP segmentation-offload probe state.
  ///
  /// The value is shared with every Linux backend, so the probe and its sticky
  /// states answer identically whether the socket is driven by the readiness
  /// loop or the completion loop.
  #[cfg(all(target_os = "linux", feature = "udp"))]
  pub(crate) gso_aux: UdpAux,
  /// Peer of a connected datagram socket, or `None` while unconnected.
  ///
  /// [`crate::udp::udp_connect`] keeps it exact, so a batched send validates
  /// its destinations without a `getpeername` per call. A caller that connects
  /// the bare descriptor through `AsRawFd` bypasses the cache, so such a socket
  /// must go through [`crate::udp::udp_connect`] to keep the validation exact.
  pub(crate) peer: Cell<Option<SocketAddr>>,
  /// Set once the handle is closed; a parked waiter reports `EBADF`.
  pub(crate) closed: Cell<bool>,
  /// Tasks parked on the readable side.
  pub(crate) rd_waker: RefCell<WakerLi>,
  /// Tasks parked on the writable side.
  pub(crate) wr_waker: RefCell<WakerLi>,
}

impl SockReady {
  /// Single initialization path for both public constructors.
  #[inline]
  fn build(owned_fd: Option<OwnedFd>, raw_fd: RawFd, domain: Domain, sock_type: SockType) -> Self {
    Self {
      mask: Cell::new(WR_READY | RD_ASSUMED),
      rd_hint: Cell::new(0),
      fd: Cell::new(raw_fd),
      owned_fd: Cell::new(owned_fd),
      domain,
      sock_type,
      dual_stack_v6: Cell::new(false),
      key: Cell::new(ReadyKey::new(0, 0)),
      registered: Cell::new(false),
      wr_armed: Cell::new(false),
      interest_err: Cell::new(None),
      #[cfg(feature = "tcp")]
      rd_class: Cell::new(CLASS_TIER_DEFAULT),
      #[cfg(all(target_os = "linux", feature = "udp"))]
      gso_aux: UdpAux::new(),
      peer: Cell::new(None),
      closed: Cell::new(false),
      rd_waker: RefCell::new(WakerLi::default()),
      wr_waker: RefCell::new(WakerLi::default()),
    }
  }

  /// State of a freshly adopted socket.
  ///
  /// Write readiness is assumed, because a fresh socket normally accepts a
  /// first byte; read readiness is only assumed for the plain read path, while
  /// the managed receive waits for the kernel byte hint.
  #[inline]
  pub fn new(fd: OwnedFd, domain: Domain, sock_type: SockType) -> Self {
    let raw_fd = fd.as_raw_fd();
    Self::build(Some(fd), raw_fd, domain, sock_type)
  }

  /// Readiness state without an owning descriptor.
  ///
  /// A table-only view has no descriptor to report and no interest to change,
  /// which keeps diagnostics and tests free of a live socket.
  #[inline]
  pub fn detached(domain: Domain, sock_type: SockType) -> Self {
    Self::build(None, -1, domain, sock_type)
  }

  /// Peer cached for a connected datagram socket.
  #[inline]
  pub(crate) fn cached_peer(&self) -> Option<SocketAddr> {
    self.peer.get()
  }

  /// Records the peer a datagram socket is fixed to, or clears it.
  #[inline]
  pub(crate) fn set_cached_peer(&self, peer: Option<SocketAddr>) {
    self.peer.set(peer);
  }

  /// Records the loop key assigned at adoption.
  #[inline]
  pub(crate) fn set_key(&self, key: ReadyKey) {
    self.key.set(key);
  }

  /// Loop key of this socket.
  #[inline]
  pub fn key(&self) -> ReadyKey {
    self.key.get()
  }

  /// Descriptor of this socket, or `-1` once closed.
  #[inline]
  pub fn raw_fd(&self) -> RawFd {
    self.fd.get()
  }

  /// Address family of this socket.
  #[inline]
  pub fn domain(&self) -> Domain {
    self.domain
  }

  /// Transport kind of this socket.
  #[inline]
  pub fn sock_type(&self) -> SockType {
    self.sock_type
  }

  /// Whether this socket is dual-stack IPv6 (`IPV6_V6ONLY == 0`).
  #[inline]
  pub fn is_dual_stack_v6(&self) -> bool {
    self.dual_stack_v6.get()
  }

  /// Records whether this socket is dual-stack IPv6 (`IPV6_V6ONLY == 0`).
  #[inline]
  pub fn set_dual_stack_v6(&self, dual_stack_v6: bool) {
    self.dual_stack_v6.set(dual_stack_v6);
  }

  /// Whether segmentation offload was disabled or left stuck for this socket.
  #[cfg(all(target_os = "linux", feature = "udp"))]
  #[inline]
  pub(crate) fn gso_disabled(&self) -> bool {
    self.gso_aux.gso_disabled()
  }

  /// Takes the owning descriptor, leaving this state without one.
  #[inline]
  pub(crate) fn take_fd(&self) -> Option<OwnedFd> {
    let fd = self.owned_fd.take();
    self.fd.set(-1);
    fd
  }

  /// Whether the kernel already accepted this socket's registration.
  #[inline]
  pub fn registered(&self) -> bool {
    self.registered.get()
  }

  /// Records that the kernel accepted this socket's registration.
  #[inline]
  pub fn set_registered(&self, registered: bool) {
    self.registered.set(registered);
  }

  /// Whether the kernel currently holds this socket's writable interest.
  #[inline]
  pub fn write_armed(&self) -> bool {
    self.wr_armed.get()
  }

  /// Records that the kernel accepted the writable interest.
  #[inline]
  pub fn mark_write_armed(&self) {
    self.wr_armed.set(true);
  }

  /// Clears the armed flag after the interest was dropped for this socket.
  #[inline]
  pub fn mark_write_disarmed(&self) {
    self.wr_armed.set(false);
  }

  /// Clears cached readiness after the kernel rejected an interest change.
  ///
  /// A rejected `EPOLL_CTL_MOD` leaves the interest the kernel actually holds
  /// unknown, so no cached ready bit may be trusted: every bit is dropped and the
  /// armed flag is cleared, which makes the next arm re-issue the
  /// kernel change instead of trusting a mode the kernel never applied. The next
  /// poll of either side then reports `code` instead of parking on a bit the
  /// kernel never armed or treating the failure as readiness.
  pub fn note_interest_error(&self, code: i32, out: &mut Vec<Waker>) {
    self.mask.set(0);
    self.wr_armed.set(false);
    self
      .interest_err
      .set(Some((code, ERR_SIDE_RD | ERR_SIDE_WR)));
    self.take_waker(out);
  }

  /// Drops the cached readiness a retry proved stale after an `EAGAIN`.
  ///
  /// `clear_read` names the consuming side's retry mask. An `EAGAIN` proves no
  /// error and no end of stream are pending right now, so the `RD_ERR`/`RD_EOF`
  /// bits that mask keeps would otherwise satisfy the next readiness probe and
  /// spin on repeated `EAGAIN` without ever parking.
  #[inline]
  pub(crate) fn note_eagain(&self, clear_read: u8) {
    self.clear(clear_read | RD_ERR | RD_EOF);
  }

  /// Size class the next managed read rents.
  #[cfg(feature = "tcp")]
  #[inline]
  pub(crate) fn rd_size_class(&self) -> SizeClass {
    match self.rd_class.get() & CLASS_TIER_MASK {
      0 => SizeClass::K1,
      1 => SizeClass::K2,
      2 => SizeClass::K4,
      3 => SizeClass::K16,
      _ => SizeClass::K64,
    }
  }

  /// Updates the size class after one managed read.
  ///
  /// A block filled to its whole capacity upgrades one tier, because the peer
  /// probably has at least that much queued. A run of short reads below one K1
  /// block steps the tier back down; any middle-sized read resets the run
  /// without changing the tier. `EAGAIN` never reaches this method, so a park
  /// always holds the current tier.
  #[cfg(feature = "tcp")]
  pub(crate) fn note_recv_class(&self, read: usize, cap: usize) {
    let raw = self.rd_class.get();
    let tier = raw & CLASS_TIER_MASK;
    if read != 0 && read == cap {
      self
        .rd_class
        .set(tier.saturating_add(1).min(SizeClass::K64 as u8));
      return;
    }
    if read != 0 && read < SizeClass::K1.block_size() {
      let short = raw >> 3;
      if short + 1 >= SHORT_READ_MIN {
        self.rd_class.set(tier.saturating_sub(1));
      } else {
        self.rd_class.set(tier | ((short + 1) * SHORT_READ_STEP));
      }
      return;
    }
    // A middle-sized read or end of stream proves nothing about the class, so
    // keep the tier and break the short run.
    self.rd_class.set(tier);
  }

  /// Whether any bit of `mask` is cached.
  #[inline]
  pub fn has(&self, mask: u8) -> bool {
    self.mask.get() & mask != 0
  }

  /// Drops every bit of `mask` from the cache.
  #[inline]
  pub fn clear(&self, mask: u8) {
    self.mask.set(self.mask.get() & !mask);
  }

  /// Whether a rejected interest change still owes the readable side an error.
  ///
  /// A cached ready bit would let a speculative read run first, so the read
  /// path asks this before it trusts the bit and skips the poll.
  #[cfg(feature = "tcp")]
  #[inline]
  pub(crate) fn rd_interest_err(&self) -> bool {
    self
      .interest_err
      .get()
      .is_some_and(|(_, side)| side & ERR_SIDE_RD != 0)
  }

  /// Returns the readable byte count of the last event without clearing it.
  #[cfg(any(feature = "tcp", feature = "uds"))]
  #[inline]
  pub fn peek_rd_hint(&self) -> u32 {
    self.rd_hint.get()
  }

  /// Takes the readable byte count of the last event, leaving zero behind.
  #[cfg(any(feature = "tcp", feature = "uds"))]
  #[inline]
  pub fn take_rd_hint(&self) -> u32 {
    self.rd_hint.replace(0)
  }

  /// Stores a remaining readable byte estimate after a partial stream read.
  #[cfg(any(feature = "tcp", feature = "uds"))]
  #[inline]
  pub fn set_rd_hint(&self, hint: u32) {
    self.rd_hint.set(hint);
  }

  /// Applies one readiness report and moves every woken waiter into `out`.
  ///
  /// A readable report supersedes the optimistic read bit: only a byte count
  /// the kernel actually reported may size a managed receive. `write_mask`
  /// names the bits that satisfy a writer. A peer read half-close says nothing
  /// about the local write side, so `RD_EOF` is not part of it on any backend;
  /// a write-side end of stream arrives as `writable` together with `RD_ERR`.
  pub fn on_event(&self, ev: ReadyEvent, write_mask: u8, out: &mut Vec<Waker>) {
    let mut hit_mask = 0;
    if ev.readable {
      self.mask.set(self.mask.get() & !RD_ASSUMED);
      hit_mask |= RD_READY;
    }
    if ev.writable {
      hit_mask |= WR_READY;
    }
    if ev.eof {
      hit_mask |= RD_EOF;
    }
    if ev.err {
      hit_mask |= RD_ERR;
    }
    self.mask.set(self.mask.get() | hit_mask);
    if let Some(hint) = ev.hint {
      self.rd_hint.set(hint);
    }
    if hit_mask & READ_KERNEL_MASK != 0 {
      self.rd_waker.borrow_mut().take_all(out);
    }
    if hit_mask & write_mask != 0 {
      self.wr_waker.borrow_mut().take_all(out);
    }
  }

  /// Marks a rejected change and moves every released waiter into `out`.
  pub fn on_error(&self, out: &mut Vec<Waker>) {
    self.mask.set(self.mask.get() | RD_ERR);
    self.take_waker(out);
  }

  /// Marks the handle closed and moves every parked waiter into `out`.
  ///
  /// The owning loop calls this when it is destroyed: no kernel readiness can
  /// ever be delivered again, so every remaining handle observes `EBADF` on its
  /// next poll instead of parking forever on a dead owner.
  pub fn mark_closed(&self, out: &mut Vec<Waker>) {
    self.closed.set(true);
    self.take_waker(out);
  }

  /// Moves every parked waiter of both sides into `out`.
  pub fn take_waker(&self, out: &mut Vec<Waker>) {
    self.rd_waker.borrow_mut().take_all(out);
    self.wr_waker.borrow_mut().take_all(out);
  }

  /// Waiter list of one side.
  #[inline]
  fn waker_li(&self, side: WaitSide) -> &RefCell<WakerLi> {
    match side {
      WaitSide::Read => &self.rd_waker,
      WaitSide::Write => &self.wr_waker,
    }
  }

  /// Creates a cancellation credential for one readable wait.
  ///
  /// The credential names this socket, so dropping it removes whatever waker
  /// its wait parked here last.
  pub(crate) fn read_wait(&self) -> WaitCred<'_> {
    WaitCred::new(self, WaitSide::Read)
  }

  /// Creates a cancellation credential for one writable wait.
  pub(crate) fn write_wait(&self) -> WaitCred<'_> {
    WaitCred::new(self, WaitSide::Write)
  }

  /// Polls one side of the socket.
  fn poll_side(
    &self,
    cx: &mut Context<'_>,
    mask: u8,
    side: u8,
    waker: &RefCell<WakerLi>,
  ) -> Poll<IoResult<u8>> {
    if self.closed.get() {
      return Poll::Ready(Err(IoError::closed()));
    }
    // A rejected interest change is reported once to each side: the first poll
    // of a side consumes that side's bit, while the other side still receives
    // the failure instead of parking on a descriptor the kernel never armed.
    if let Some((code, side_mask)) = self.interest_err.get()
      && side_mask & side != 0
    {
      let left = side_mask & !side;
      self.interest_err.set((left != 0).then_some((code, left)));
      return Poll::Ready(Err(IoError::from(io::Error::from_raw_os_error(code))));
    }
    let cur = self.mask.get();
    if cur & mask != 0 {
      return Poll::Ready(Ok(cur));
    }
    // The park merges into the entry it matches and never drops a waker under
    // the borrow, so its destructor cannot re-enter this socket here.
    waker.borrow_mut().park(cx.waker());
    Poll::Pending
  }

  /// Polls one side under a cancellation credential.
  ///
  /// A pending poll keeps one entry named by the credential generation, so a
  /// repeated poll refreshes that entry instead of adding another. A ready or
  /// failed poll clears the credential at once, and dropping the credential
  /// removes the entry with its waker released after the borrow ends.
  fn poll_side_cred(
    &self,
    cx: &mut Context<'_>,
    mask: u8,
    cred: &mut WaitCred<'_>,
  ) -> Poll<IoResult<u8>> {
    let side = match cred.side {
      WaitSide::Read => ERR_SIDE_RD,
      WaitSide::Write => ERR_SIDE_WR,
    };
    if self.closed.get() {
      cred.clear();
      return Poll::Ready(Err(IoError::closed()));
    }
    if let Some((code, side_mask)) = self.interest_err.get()
      && side_mask & side != 0
    {
      let left = side_mask & !side;
      self.interest_err.set((left != 0).then_some((code, left)));
      cred.clear();
      return Poll::Ready(Err(IoError::from(io::Error::from_raw_os_error(code))));
    }
    let cur = self.mask.get();
    if cur & mask != 0 {
      cred.clear();
      return Poll::Ready(Ok(cur));
    }
    let replaced = {
      let mut waker = self.waker_li(cred.side).borrow_mut();
      waker.update_or_park(&mut cred.generation, cx.waker())
    };
    // A replaced waker leaves the borrow before its destructor can re-enter.
    drop(replaced);
    Poll::Pending
  }

  /// Polls the readable side for any bit of `mask`.
  #[inline]
  pub fn poll_read(&self, cx: &mut Context<'_>, mask: u8) -> Poll<IoResult<u8>> {
    self.poll_side(cx, mask, ERR_SIDE_RD, &self.rd_waker)
  }

  /// Polls the writable side.
  #[inline]
  pub fn poll_write(&self, cx: &mut Context<'_>, write_mask: u8) -> Poll<IoResult<u8>> {
    self.poll_side(cx, write_mask, ERR_SIDE_WR, &self.wr_waker)
  }
}

/// Cancellation credential for one readiness wait.
///
/// The wait future holds this value for its whole lifetime. Every pending poll
/// stores the credential generation beside the parked waker, and completion or
/// drop removes exactly that entry, so a cancelled wait releases its waker at
/// once instead of waiting for the next kernel event.
pub(crate) struct WaitCred<'a> {
  /// Socket whose waiter list holds the entry.
  ready: &'a SockReady,
  /// Side of the wait this credential belongs to.
  side: WaitSide,
  /// Generation of the parked entry, or zero before the first park.
  generation: u64,
}

impl<'a> WaitCred<'a> {
  /// Creates an unregistered credential bound to one side.
  fn new(ready: &'a SockReady, side: WaitSide) -> Self {
    Self {
      ready,
      side,
      generation: 0,
    }
  }

  /// Polls the readable side under this credential.
  pub(crate) fn poll_read(&mut self, cx: &mut Context<'_>, mask: u8) -> Poll<IoResult<u8>> {
    let ready = self.ready;
    ready.poll_side_cred(cx, mask, self)
  }

  /// Polls the writable side under this credential.
  pub(crate) fn poll_write(&mut self, cx: &mut Context<'_>, write_mask: u8) -> Poll<IoResult<u8>> {
    let ready = self.ready;
    ready.poll_side_cred(cx, write_mask, self)
  }

  /// Removes the parked entry named by this credential, if any.
  fn clear(&mut self) {
    if self.generation == 0 {
      return;
    }
    let generation = mem::replace(&mut self.generation, 0);
    let removed = {
      let mut waker = self.ready.waker_li(self.side).borrow_mut();
      waker.remove(generation)
    };
    // The removed waker leaves the borrow before its destructor can re-enter.
    drop(removed);
  }
}

impl Drop for WaitCred<'_> {
  fn drop(&mut self) {
    self.clear();
  }
}
