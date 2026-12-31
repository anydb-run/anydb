#![cfg(all(target_os = "linux", feature = "tcp"))]

//! Managed provided-buffer receives and kernel zero-copy sends.
//!
//! A managed receive carries `IOSQE_BUFFER_SELECT`, so the kernel takes its
//! block from the pool's provided buffer ring and reports the selected
//! identifier in the completion flags. An exhausted ring surfaces as
//! `-ENOBUFS`; the driver publishes one spare block and retries, which keeps the
//! connection alive and the error invisible to the caller.
//!
//! A send of at least [`SEND_ZC_MIN_LEN`] bytes uses `IORING_OP_SEND_ZC`. Its
//! first completion reports the queued byte count, and the notification that
//! follows proves the device finished reading the buffer. The owner token is
//! therefore held until that second completion, even when the future is dropped
//! in between. A kernel that rejects the entry degrades to the plain send path
//! once per core.

use std::{
  cell::{Cell, RefCell},
  io,
  mem::MaybeUninit,
  rc::Rc,
};

use hio_posix::MAX_RW_LEN;
use hio_slab::SlotKey;
use hio_trait::{BufResult, IoBuf, IoError, IoResult, TXT_POOL_EMPTY, TcpDriver};
use libc::MSG_NOSIGNAL;

use crate::{
  bufring::PbufRing,
  cancel::{BufRawGuard, CTX_BYTE_CNT, OpFuture, UringOp, complete_send},
  multishot::decode_cqe,
  net::{SharedFd, UringBufPool, UringManagedBuf, UringSock},
  recvm::{MultiRecvOutcome, MultiRecvWait, RecvItem, empty_buf},
  uring::{
    DriverInner, UringDriver,
    abi::{
      Sqe,
      op_code::{OP_RECV, OP_SEND_ZC},
    },
  },
};

/// Smallest payload that makes the zero-copy entry worthwhile.
///
/// Kept above `hio_h2`'s 4 KiB frame-coalescing threshold so small merged
/// frames stay on the plain send path and avoid page-pinning plus dual CQEs.
const SEND_ZC_MIN_LEN: usize = 16 * 1024;

/// This core's `IORING_OP_SEND_ZC` support has not been asked yet.
const ZC_UNKNOWN: u8 = 0;
/// The kernel accepts the zero-copy entry.
const ZC_OK: u8 = 1;
/// The kernel rejected the entry; never ask again on this core.
const ZC_OFF: u8 = 2;

/// Initial consecutive large-send skips after `-ENOMEM` before probing again.
const ZC_BACKOFF_BASE_SKIP: u32 = 4;
/// Maximum exponent applied to [`ZC_BACKOFF_BASE_SKIP`] (`4 << 6 = 256`).
const ZC_BACKOFF_MAX_SHIFT: u8 = 6;

/// Core-local capability and `-ENOMEM` cooldown state for zero-copy sends.
#[derive(Clone, Copy)]
pub(crate) struct SendZcGate {
  /// Probed kernel support (`ZC_UNKNOWN`, `ZC_OK`, or `ZC_OFF`).
  cap: u8,
  /// Current exponential backoff exponent (`0` when healthy).
  backoff_shift: u8,
  /// Whether one post-cooldown probe is currently in flight on this core.
  probing: bool,
  /// Remaining eligible large sends skipped before the next zero-copy probe.
  skip_rem: u32,
  /// Cumulative `-ENOMEM` fallbacks observed on this core.
  enomem_cnt: u64,
  /// Cumulative eligible large sends bypassed during active cooldowns.
  cooldown_skip_cnt: u64,
}

impl SendZcGate {
  /// Initial unprobed core state.
  pub(crate) const fn new() -> Self {
    Self {
      cap: ZC_UNKNOWN,
      backoff_shift: 0,
      probing: false,
      skip_rem: 0,
      enomem_cnt: 0,
      cooldown_skip_cnt: 0,
    }
  }
}

/// Scope guard clearing `SendZcGate::probing` if an in-flight probe drops
/// early or ends in a non-`-ENOMEM` error.
struct ProbeGuard<'a>(Option<&'a Cell<SendZcGate>>);

impl<'a> ProbeGuard<'a> {
  /// Arms the guard when `active` is true.
  #[inline]
  fn new(gate: &'a Cell<SendZcGate>, active: bool) -> Self {
    Self(active.then_some(gate))
  }

  /// Disarms the guard after the probe settles explicitly.
  #[inline]
  fn disarm(&mut self) {
    self.0 = None;
  }
}

impl Drop for ProbeGuard<'_> {
  #[inline]
  fn drop(&mut self) {
    if let Some(cell) = self.0 {
      let mut gate = cell.get();
      gate.probing = false;
      cell.set(gate);
    }
  }
}

/// Checks whether this driver should attempt `IORING_OP_SEND_ZC` for this call.
///
/// Returns `Some(recovering)` when zero-copy should be submitted (`recovering`
/// is true only for the single in-flight probe after a cooldown window), or
/// `None` when disabled, cooling down, or a probe is already in flight. Healthy
/// calls pay a single `Cell::get` read with no writes.
#[inline]
fn send_zc_try_arm(driver: &UringDriver) -> Option<bool> {
  let cell = &driver.send_zc_gate;
  let mut gate = cell.get();
  match gate.cap {
    ZC_OFF => None,
    ZC_UNKNOWN => {
      let ok = driver.supports_op(OP_SEND_ZC);
      gate.cap = if ok { ZC_OK } else { ZC_OFF };
      cell.set(gate);
      ok.then_some(false)
    }
    _ => {
      if gate.probing {
        gate.cooldown_skip_cnt = gate.cooldown_skip_cnt.saturating_add(1);
        cell.set(gate);
        return None;
      }
      if gate.skip_rem > 0 {
        gate.skip_rem -= 1;
        gate.cooldown_skip_cnt = gate.cooldown_skip_cnt.saturating_add(1);
        cell.set(gate);
        return None;
      }
      if gate.backoff_shift > 0 {
        gate.probing = true;
        cell.set(gate);
        return Some(true);
      }
      Some(false)
    }
  }
}

/// Permanently disables `IORING_OP_SEND_ZC` on this driver after `EINVAL`/`EOPNOTSUPP`.
#[cold]
fn disable_send_zc(cell: &Cell<SendZcGate>) {
  let mut gate = cell.get();
  gate.cap = ZC_OFF;
  gate.backoff_shift = 0;
  gate.probing = false;
  gate.skip_rem = 0;
  cell.set(gate);
}

/// Advances the exponential `-ENOMEM` cooldown window after a failed zero-copy send.
#[cold]
fn note_send_zc_enomem(cell: &Cell<SendZcGate>, recovering: bool) {
  let mut gate = cell.get();
  gate.enomem_cnt = gate.enomem_cnt.saturating_add(1);
  if recovering {
    gate.probing = false;
  } else if gate.backoff_shift > 0 || gate.skip_rem > 0 || gate.probing {
    // Another failure in the same healthy wave already armed cooldown;
    // preserve that window instead of saturating `backoff_shift` in one burst.
    cell.set(gate);
    return;
  }
  let shift = gate.backoff_shift.min(ZC_BACKOFF_MAX_SHIFT);
  gate.skip_rem = ZC_BACKOFF_BASE_SKIP << shift;
  gate.backoff_shift = shift.saturating_add(1).min(ZC_BACKOFF_MAX_SHIFT);
  cell.set(gate);
}

/// Clears the cooldown state once a post-cooldown `IORING_OP_SEND_ZC` probe succeeds.
#[cold]
fn reset_send_zc_backoff(cell: &Cell<SendZcGate>) {
  let mut gate = cell.get();
  gate.probing = false;
  gate.backoff_shift = 0;
  gate.skip_rem = 0;
  cell.set(gate);
}

impl UringDriver {
  /// Whether `IORING_OP_SEND_ZC` is currently enabled on this driver.
  #[inline]
  pub fn send_zc_enabled(&self) -> bool {
    self.send_zc_gate.get().cap == ZC_OK
  }

  /// Whether a post-cooldown `IORING_OP_SEND_ZC` probe is currently in flight on this driver.
  #[inline]
  pub fn send_zc_probing(&self) -> bool {
    self.send_zc_gate.get().probing
  }

  /// Zero-copy sends on this driver rejected with `-ENOMEM` that fell back to plain send.
  #[inline]
  pub fn send_zc_enomem_cnt(&self) -> u64 {
    self.send_zc_gate.get().enomem_cnt
  }

  /// Eligible large sends on this driver bypassed during an `-ENOMEM` cooldown window.
  #[inline]
  pub fn send_zc_cooldown_skip_cnt(&self) -> u64 {
    self.send_zc_gate.get().cooldown_skip_cnt
  }

  /// Remaining eligible large sends skipped before the next zero-copy probe.
  #[inline]
  pub fn send_zc_cooldown_rem(&self) -> u32 {
    self.send_zc_gate.get().skip_rem
  }

  /// Zero-copy send SQEs this loop submitted to the kernel.
  #[inline]
  pub fn send_zc_submit_cnt(&self) -> u64 {
    self.inner.borrow().ring.sq_submitted.send_zc
  }

  /// Zero-copy send CQEs (including notifications) this loop reaped.
  #[inline]
  pub fn send_zc_complete_cnt(&self) -> u64 {
    self.inner.borrow().send_zc_complete_cnt
  }
}

/// Result of one provided-buffer receive.
enum RecvOutcome {
  /// The kernel selected a block and wrote `res` bytes into it.
  Buf(UringManagedBuf),
  /// The ring published no block when the receive was submitted.
  Enobufs,
  /// The kernel cannot select from this ring, or reported no selection.
  Unsupported,
  /// Any other failure.
  Err(IoError),
}

/// Receive that lets the kernel pick a block from buffer group `bgid`.
struct RecvSelectOp {
  /// Connected descriptor, shared with the handle.
  fd: SharedFd,
  /// Fixed-table index of the socket, when it owns one.
  fixed_idx: Option<u32>,
  /// Ring the selected block comes from.
  pbuf: Rc<PbufRing>,
}

impl UringOp for RecvSelectOp {
  type Raw = (Rc<PbufRing>, SharedFd);
  type Output = RecvOutcome;

  #[inline]
  fn kind(&self) -> u8 {
    OP_RECV
  }

  #[inline]
  fn aux(&self) -> u16 {
    self.pbuf.bgid()
  }

  fn submit_in(
    self,
    _driver: &Rc<RefCell<DriverInner>>,
    _inner: &mut DriverInner,
    key: SlotKey,
    _slot_ctx_ptr: *mut [MaybeUninit<u8>; CTX_BYTE_CNT],
  ) -> (Sqe, Self::Raw) {
    let len = self.pbuf.buf_len().min(MAX_RW_LEN as u32);
    let sqe = Sqe::prep_recv_select(self.fd.as_raw_fd(), self.pbuf.bgid(), len, 0, key.encode())
      .with_maybe_fixed(self.fixed_idx);
    (sqe, (self.pbuf, self.fd))
  }

  unsafe fn complete(raw: Self::Raw, res: i32, cqe_flag: u32) -> Self::Output {
    let (pbuf, fd) = raw;
    // The completion proves the kernel finished with the descriptor.
    drop(fd);
    if res == -libc::ENOBUFS {
      return RecvOutcome::Enobufs;
    }
    if res == -libc::EINVAL || res == -libc::EOPNOTSUPP {
      return RecvOutcome::Unsupported;
    }
    if res < 0 {
      return RecvOutcome::Err(IoError::from(io::Error::from_raw_os_error(-res)));
    }
    let flags = decode_cqe(cqe_flag);
    let Some(bid) = flags.bid else {
      // A graceful end of stream selects no block, so it is reported as an
      // empty managed buffer instead of reaching the plain receive path.
      if res == 0 {
        return match pbuf.empty_buf() {
          Some(buf) => RecvOutcome::Buf(buf),
          None => RecvOutcome::Err(io::Error::other(TXT_POOL_EMPTY).into()),
        };
      }
      // A completion with data but no selected block cannot be satisfied from
      // the ring, so the plain receive path finishes the call.
      return RecvOutcome::Unsupported;
    };
    // A small payload is handed out as a zero-copy window into the block and a
    // larger one as a private copy; the ring owns the incremental lifecycle.
    let buf = pbuf.take_selected(bid, res as usize, flags.buf_more);
    match buf {
      Some(buf) => RecvOutcome::Buf(buf),
      None => RecvOutcome::Err(io::Error::other(TXT_POOL_EMPTY).into()),
    }
  }

  #[inline]
  fn fail(self, err: IoError) -> Self::Output {
    RecvOutcome::Err(err)
  }

  fn drop_completed(raw: Self::Raw, res: i32, cqe_flag: u32) {
    let (pbuf, _fd) = raw;
    let flags = decode_cqe(cqe_flag);
    if res >= 0
      && let Some(bid) = flags.bid
    {
      // The future vanished before harvesting the selected block. A continuing
      // completion only advances the shared cursor; a terminal one retires the
      // block, waiting for any window a previous completion handed out.
      pbuf.discard_selected(bid, res as usize, flags.buf_more);
    }
  }
}

/// Sends one contiguous buffer with kernel zero-copy semantics.
struct SendZcOp<B: IoBuf> {
  /// Connected descriptor, shared with the handle.
  fd: SharedFd,
  /// Fixed-table index of the socket, when it owns one.
  fixed_idx: Option<u32>,
  /// Registered buffer slot containing the payload, when one does.
  buf_index: Option<u16>,
  /// Source buffer, held until the notification completes.
  buf: B,
}

impl<B: IoBuf> UringOp for SendZcOp<B> {
  type Raw = (BufRawGuard<B>, SharedFd);
  type Output = BufResult<usize, B>;

  #[inline]
  fn kind(&self) -> u8 {
    OP_SEND_ZC
  }

  fn submit_in(
    self,
    _driver: &Rc<RefCell<DriverInner>>,
    _inner: &mut DriverInner,
    key: SlotKey,
    _slot_ctx_ptr: *mut [MaybeUninit<u8>; CTX_BYTE_CNT],
  ) -> (Sqe, Self::Raw) {
    let (raw, ptr, len) = self.buf.into_raw();
    let len = len.min(MAX_RW_LEN) as u32;
    let sqe = match self.buf_index {
      // A registered slot lets the kernel pin the page once for every send that
      // stays inside it instead of pinning the payload per transfer.
      Some(buf_index) => Sqe::prep_send_zc_fixed(
        self.fd.as_raw_fd(),
        ptr,
        len,
        MSG_NOSIGNAL,
        buf_index,
        key.encode(),
      ),
      None => Sqe::prep_send_zc(self.fd.as_raw_fd(), ptr, len, MSG_NOSIGNAL, key.encode()),
    }
    .with_maybe_fixed(self.fixed_idx);
    // SAFETY: `raw` is the token of the matching split call and is un-restored.
    (sqe, (unsafe { BufRawGuard::new(raw) }, self.fd))
  }

  unsafe fn complete(raw: Self::Raw, res: i32, _cqe_flag: u32) -> Self::Output {
    // SAFETY: the notification that lands here proves the kernel finished with
    // both the descriptor and the buffer, so the trait's contract holds.
    unsafe { complete_send(raw, res) }
  }

  #[inline]
  fn fail(self, err: IoError) -> Self::Output {
    (Err(err), self.buf)
  }
}

/// Receives one block from the pool's provided buffer ring.
///
/// A connection keeps one multishot receive entry while its pool stays alive,
/// so a sustained stream pays one submission instead of one per read. A kernel
/// that rejects the multishot form, or a ring that runs dry, degrades to the
/// single-shot `IOSQE_BUFFER_SELECT` path for the call that observed it.
pub(crate) async fn tcp_recv_managed(
  driver: &UringDriver,
  sock: &UringSock,
  pool: &UringBufPool,
) -> IoResult<UringManagedBuf> {
  let (fd, fixed_idx) = driver.sock_target_rc(sock)?;
  let Some(pbuf) = pool.ensure_pbuf_ring() else {
    return recv_direct(driver, sock, pool).await;
  };
  if !pbuf.is_active() {
    return recv_direct(driver, sock, pool).await;
  }
  // Blocks returned since the last turn become visible before the entry is
  // armed again, so a burst of drops costs one tail store.
  pbuf.flush_tail();
  let wait = MultiRecvWait::new(
    &driver.inner,
    fd.clone(),
    fixed_idx,
    Rc::clone(&pbuf),
    sock.multi_slot(),
  )
  .await;
  match wait {
    MultiRecvOutcome::Item(RecvItem::Buf(buf)) => Ok(buf),
    MultiRecvOutcome::Item(RecvItem::Eof) => empty_buf(&pbuf),
    MultiRecvOutcome::Item(RecvItem::Unsupported) => {
      // The loop retired the multishot form when a completion rejected it, so
      // this call goes straight to the single-shot entry.
      recv_select_loop(driver, sock, pool, fd, fixed_idx, pbuf).await
    }
    MultiRecvOutcome::Item(RecvItem::Err(err)) => Err(err),
    // Another pool already owns the connection's multishot entry.
    MultiRecvOutcome::Busy => recv_select_loop(driver, sock, pool, fd, fixed_idx, pbuf).await,
    MultiRecvOutcome::Closed => Err(IoError::closed()),
  }
}

/// Receives one block through the single-shot entry, refilling a dry ring.
async fn recv_select_loop(
  driver: &UringDriver,
  sock: &UringSock,
  pool: &UringBufPool,
  fd: SharedFd,
  fixed_idx: Option<u32>,
  pbuf: Rc<PbufRing>,
) -> IoResult<UringManagedBuf> {
  loop {
    pbuf.flush_tail();
    let op = RecvSelectOp {
      fd: fd.clone(),
      fixed_idx,
      pbuf: Rc::clone(&pbuf),
    };
    match OpFuture::new(&driver.inner, op).await {
      RecvOutcome::Buf(buf) => return Ok(buf),
      RecvOutcome::Enobufs => {
        if pbuf.refill_on_enobuf() {
          continue;
        }
        // The ring cannot grow any further, so the plain path serves the call
        // instead of surfacing the kernel error.
        return recv_direct(driver, sock, pool).await;
      }
      RecvOutcome::Unsupported => return recv_direct(driver, sock, pool).await,
      RecvOutcome::Err(err) => return Err(err),
    }
  }
}

/// Receives into a buffer rented directly from the pool.
async fn recv_direct(
  driver: &UringDriver,
  sock: &UringSock,
  pool: &UringBufPool,
) -> IoResult<UringManagedBuf> {
  let buf = pool.acquire()?;
  match driver.tcp_recv(sock, buf).await {
    (Ok(_), buf) => Ok(buf),
    (Err(err), _) => Err(err),
  }
}

/// Sends `buf`, using the zero-copy entry when the payload is large enough.
pub(crate) async fn tcp_send_zc<B: IoBuf>(
  driver: &UringDriver,
  sock: &UringSock,
  buf: B,
) -> BufResult<usize, B> {
  let (fd, fixed_idx) = match driver.sock_target_rc(sock) {
    Ok(target) => target,
    Err(err) => return (Err(err), buf),
  };
  if buf.buf_len() < SEND_ZC_MIN_LEN {
    return driver.tcp_send(sock, buf).await;
  }
  let Some(recovering) = send_zc_try_arm(driver) else {
    return driver.tcp_send(sock, buf).await;
  };
  let mut probe_guard = ProbeGuard::new(&driver.send_zc_gate, recovering);
  let buf_index = driver.send_buf_index(buf.as_init().as_ptr(), buf.buf_len());
  let op = SendZcOp {
    fd,
    fixed_idx,
    buf_index,
    buf,
  };
  match OpFuture::new(&driver.inner, op).await {
    (Err(err), buf) if matches!(err.raw_os_error(), Some(libc::EINVAL | libc::EOPNOTSUPP)) => {
      // The kernel does not know the entry after all; stop trying on this
      // driver and carry the same payload on the plain send path.
      probe_guard.disarm();
      disable_send_zc(&driver.send_zc_gate);
      driver.tcp_send(sock, buf).await
    }
    (Err(err), buf) if err.raw_os_error() == Some(libc::ENOMEM) => {
      // Locked-memory quota or pinned-page pressure rejected this zero-copy send;
      // enter exponential cooldown on this driver and fall back to plain send.
      probe_guard.disarm();
      note_send_zc_enomem(&driver.send_zc_gate, recovering);
      driver.tcp_send(sock, buf).await
    }
    out => {
      if recovering && out.0.is_ok() {
        probe_guard.disarm();
        reset_send_zc_backoff(&driver.send_zc_gate);
      }
      out
    }
  }
}
