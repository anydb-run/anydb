#![cfg(all(target_os = "linux", any(feature = "fs", feature = "tcp")))]

//! One vectored operation skeleton for streams and positional file I/O.
//!
//! A send, a receive, a positional write and a positional read differ only in
//! how the vector decomposes, which `sqe` carries it, which descriptor owner
//! keeps it alive and whether the entry names a file offset. Naming those in
//! [`VecDir`] and [`VecFd`] lets one [`VecOp`] own the submission, cancellation
//! and completion path for every direction.

#[cfg(feature = "fs")]
use std::os::fd::AsRawFd;
use std::{
  cell::RefCell,
  marker::PhantomData,
  mem::MaybeUninit,
  os::fd::{OwnedFd, RawFd},
  rc::Rc,
};

use hio_posix::MAX_IOV_CNT;
use hio_slab::SlotKey;
use hio_trait::{BufResult, IoError, IoSliceMutRaw, IoSliceRaw, IoVecBuf, IoVecBufMut};
use libc::iovec;

#[cfg(feature = "tcp")]
use crate::net::SharedFd;
use crate::{
  cancel::{CTX_BYTE_CNT, UringOp, VecMutRawGuard, VecRawGuard, res_len},
  scratch::{IovPool, IovTable, PooledIov, PooledIovMut, stage_iov},
  uring::{
    DriverInner,
    abi::{Sqe, op_code},
  },
};

/// Descriptor owner a vectored direction retains through its completion.
pub(crate) trait VecFd: 'static {
  /// Token that keeps the descriptor alive until the completion.
  type Raw: 'static;

  /// Retains the descriptor and returns its token plus the raw descriptor.
  fn arm(self, driver: &Rc<RefCell<DriverInner>>, inner: &mut DriverInner) -> (Self::Raw, RawFd);

  /// Releases resources from `raw` while the driver state is borrowed.
  fn release_in(raw: &mut Self::Raw, inner: &mut DriverInner) -> Option<OwnedFd>;

  /// Prepares a vectored write entry for this descriptor kind.
  fn prep_write(fd: RawFd, iov: *const iovec, iov_cnt: u32, off: u64, user_data: u64) -> Sqe;

  /// Prepares a vectored read entry for this descriptor kind.
  fn prep_read(fd: RawFd, iov: *const iovec, iov_cnt: u32, off: u64, user_data: u64) -> Sqe;
}

#[cfg(feature = "tcp")]
pub(crate) struct SockFd {
  pub(crate) slot: u32,
  pub(crate) raw_fd: RawFd,
}

#[cfg(feature = "tcp")]
impl VecFd for SockFd {
  type Raw = SharedFd;

  #[inline]
  fn arm(self, driver: &Rc<RefCell<DriverInner>>, inner: &mut DriverInner) -> (SharedFd, RawFd) {
    (
      SharedFd::retain(driver, inner, self.slot, self.raw_fd),
      self.raw_fd,
    )
  }

  #[inline]
  fn release_in(raw: &mut SharedFd, inner: &mut DriverInner) -> Option<OwnedFd> {
    raw.take_release_in(inner)
  }

  #[inline]
  fn prep_write(fd: RawFd, iov: *const iovec, iov_cnt: u32, _off: u64, user_data: u64) -> Sqe {
    Sqe::prep_writev(fd, iov, iov_cnt, user_data)
  }

  #[inline]
  fn prep_read(fd: RawFd, iov: *const iovec, iov_cnt: u32, _off: u64, user_data: u64) -> Sqe {
    Sqe::prep_readv(fd, iov, iov_cnt, user_data)
  }
}

/// Descriptor already owned by a file handle.
#[cfg(feature = "fs")]
pub(crate) struct FileFd(pub(crate) Rc<OwnedFd>);

#[cfg(feature = "fs")]
impl VecFd for FileFd {
  type Raw = Rc<OwnedFd>;

  #[inline]
  fn arm(
    self,
    _driver: &Rc<RefCell<DriverInner>>,
    _inner: &mut DriverInner,
  ) -> (Rc<OwnedFd>, RawFd) {
    let raw_fd = self.0.as_raw_fd();
    (self.0, raw_fd)
  }

  #[inline]
  fn release_in(_raw: &mut Rc<OwnedFd>, _inner: &mut DriverInner) -> Option<OwnedFd> {
    None
  }

  #[inline]
  fn prep_write(fd: RawFd, iov: *const iovec, iov_cnt: u32, off: u64, user_data: u64) -> Sqe {
    Sqe::prep_writev_at(fd, iov, iov_cnt, off, user_data)
  }

  #[inline]
  fn prep_read(fd: RawFd, iov: *const iovec, iov_cnt: u32, off: u64, user_data: u64) -> Sqe {
    Sqe::prep_readv_at(fd, iov, iov_cnt, off, user_data)
  }
}

/// One vectored direction's buffer operations, as the shared op drives them.
pub(crate) trait VecDir<B>: 'static {
  /// Owner token of one decomposed vector.
  type Raw;
  /// Restore guard that re-owns the token until completion.
  type Guard;
  /// Scatter/gather table the vector stages into.
  type Iov: IovPool;
  /// Descriptor owner this direction retains.
  type Fd: VecFd;

  /// Opcode reported to the slot bookkeeping.
  const KIND: u8;
  /// Segment count of the vector before it is decomposed.
  fn seg_cnt(buf: &B) -> usize;

  /// Decomposes `buf` into the staged table entries.
  fn into_vec(buf: B, dst_li: &mut [<Self::Iov as IovPool>::Entry]) -> (Self::Raw, usize);

  /// Arms a restore guard around one un-restored token.
  ///
  /// # Safety
  /// `raw` must come from one matching decomposition of a `B` that has not
  /// been restored yet.
  unsafe fn guard(raw: Self::Raw) -> Self::Guard;

  /// Rebuilds the vector without running the drop guard.
  ///
  /// # Safety
  /// `guard` owns an un-restored token of this direction.
  unsafe fn restore(guard: Self::Guard) -> B;

  /// Applies the completion's transferred length to a rebuilt vector.
  fn finish(buf: &mut B, res: i32);

  /// Prepares the vectored entry for this direction.
  fn prep(fd: RawFd, iov: *const iovec, iov_cnt: u32, off: u64, user_data: u64) -> Sqe;
}

/// Sends one scatter/gather vector.
pub(crate) struct WriteDir<F>(PhantomData<F>);

impl<B: IoVecBuf, F: VecFd> VecDir<B> for WriteDir<F> {
  type Raw = B::Raw;
  type Guard = VecRawGuard<B>;
  type Iov = PooledIov;
  type Fd = F;
  const KIND: u8 = op_code::OP_WRITEV;

  #[inline]
  fn seg_cnt(buf: &B) -> usize {
    buf.vec_len()
  }

  #[inline]
  fn into_vec(buf: B, dst_li: &mut [IoSliceRaw]) -> (B::Raw, usize) {
    buf.into_raw_vec(dst_li)
  }

  #[inline]
  unsafe fn guard(raw: B::Raw) -> VecRawGuard<B> {
    // SAFETY: forwarded from this method's contract.
    unsafe { VecRawGuard::new(raw) }
  }

  #[inline]
  unsafe fn restore(guard: VecRawGuard<B>) -> B {
    // SAFETY: forwarded from this method's contract.
    unsafe { guard.into_vec() }
  }

  #[inline]
  fn finish(_buf: &mut B, _res: i32) {}

  #[inline]
  fn prep(fd: RawFd, iov: *const iovec, iov_cnt: u32, off: u64, user_data: u64) -> Sqe {
    F::prep_write(fd, iov, iov_cnt, off, user_data)
  }
}

/// Receives into one scatter/gather vector.
pub(crate) struct ReadDir<F>(PhantomData<F>);

impl<B: IoVecBufMut, F: VecFd> VecDir<B> for ReadDir<F> {
  type Raw = B::Raw;
  type Guard = VecMutRawGuard<B>;
  type Iov = PooledIovMut;
  type Fd = F;
  const KIND: u8 = op_code::OP_READV;

  #[inline]
  fn seg_cnt(buf: &B) -> usize {
    buf.vec_len()
  }

  #[inline]
  fn into_vec(buf: B, dst_li: &mut [IoSliceMutRaw]) -> (B::Raw, usize) {
    buf.into_raw_mut_vec(dst_li)
  }

  #[inline]
  unsafe fn guard(raw: B::Raw) -> VecMutRawGuard<B> {
    // SAFETY: forwarded from this method's contract.
    unsafe { VecMutRawGuard::new(raw) }
  }

  #[inline]
  unsafe fn restore(guard: VecMutRawGuard<B>) -> B {
    // SAFETY: forwarded from this method's contract.
    unsafe { guard.into_vec() }
  }

  #[inline]
  fn finish(buf: &mut B, res: i32) {
    if res >= 0 {
      // SAFETY: the kernel filled `res` bytes across the offered entries, which
      // cannot exceed the vector capacity it was given.
      unsafe { buf.set_vec_len(res as usize) };
    }
  }

  #[inline]
  fn prep(fd: RawFd, iov: *const iovec, iov_cnt: u32, off: u64, user_data: u64) -> Sqe {
    F::prep_read(fd, iov, iov_cnt, off, user_data)
  }
}

/// Sends or receives one scatter/gather vector.
pub(crate) struct VecOp<B: 'static, D: VecDir<B>> {
  /// Descriptor owner the completion releases.
  fd: D::Fd,
  /// Fixed-table index of the descriptor, when it owns one.
  fixed_idx: Option<u32>,
  /// File offset, ignored by a direction without one.
  off: u64,
  /// Source or destination vector.
  buf: B,
  /// Segment count captured before the vector is decomposed.
  seg_cnt: usize,
  /// Whether the kernel copies submission-time pointers, which makes the slot
  /// context a valid place for the inline table.
  use_inline: bool,
  /// Direction marker; zero-sized and never stored itself.
  dir: PhantomData<D>,
}

impl<B: 'static, D: VecDir<B>> VecOp<B, D> {
  /// Captures the geometry the submission needs.
  #[inline]
  pub(crate) fn new(fd: D::Fd, off: u64, fixed_idx: Option<u32>, buf: B, use_inline: bool) -> Self {
    let seg_cnt = D::seg_cnt(&buf);
    // The entry point rejects a vector beyond the kernel table, so the count
    // stages whole and never falls out of the kernel's per-request bound.
    Self {
      fd,
      fixed_idx,
      off,
      buf,
      seg_cnt,
      use_inline,
      dir: PhantomData,
    }
  }
}

impl<B: 'static, D: VecDir<B>> UringOp for VecOp<B, D> {
  type Raw = (D::Guard, IovTable<D::Iov>, <D::Fd as VecFd>::Raw);
  type Output = BufResult<usize, B>;

  /// The entry points at the slot context only when the table is inline.
  #[inline]
  fn uses_slot_ctx(raw: &Self::Raw) -> bool {
    matches!(raw.1, IovTable::Inline)
  }

  #[inline]
  fn kind(&self) -> u8 {
    D::KIND
  }

  fn submit_in(
    self,
    driver: &Rc<RefCell<DriverInner>>,
    inner: &mut DriverInner,
    key: SlotKey,
    slot_ctx_ptr: *mut [MaybeUninit<u8>; CTX_BYTE_CNT],
  ) -> (Sqe, Self::Raw) {
    let Self {
      fd,
      fixed_idx,
      off,
      buf,
      seg_cnt,
      use_inline,
      ..
    } = self;
    let (owner, raw_fd) = fd.arm(driver, inner);
    let pool = inner.scratch.clone();
    // The whole vector stages in one pass: inline in the slot context up to the
    // overlay, pooled through `IOV_BUF_LEN`, and one heap table beyond.
    let (guard, table, written) = stage_iov::<D::Iov, _>(
      pool,
      seg_cnt.min(MAX_IOV_CNT),
      use_inline,
      slot_ctx_ptr,
      |dst_li| {
        let (raw, written) = D::into_vec(buf, dst_li);
        // SAFETY: `raw` is the token of the matching decomposition call and is un-restored.
        (unsafe { D::guard(raw) }, written)
      },
    );
    let sqe = D::prep(
      raw_fd,
      table.table_ptr(slot_ctx_ptr),
      written as u32,
      off,
      key.encode(),
    )
    .with_maybe_fixed(fixed_idx);
    (sqe, (guard, table, owner))
  }

  #[inline]
  fn release_in(raw: &mut Self::Raw, inner: &mut DriverInner) -> Option<OwnedFd> {
    <D::Fd as VecFd>::release_in(&mut raw.2, inner)
  }

  unsafe fn complete(raw: Self::Raw, res: i32, _cqe_flag: u32) -> Self::Output {
    let (guard, table, fd) = raw;
    // The completion proves the kernel finished with the descriptor.
    drop(fd);
    // The completion proves the kernel no longer reads the table.
    drop(table);
    // SAFETY: `guard` owns the token of one un-restored decomposition on this
    // vector, and this is its only restore.
    let mut buf = unsafe { D::restore(guard) };
    D::finish(&mut buf, res);
    (res_len(res), buf)
  }

  #[inline]
  fn fail(self, err: IoError) -> Self::Output {
    (Err(err), self.buf)
  }
}

/// Sends one scatter/gather vector over a socket.
#[cfg(feature = "tcp")]
pub(crate) type SocketWriteVecOp<B> = VecOp<B, WriteDir<SockFd>>;

/// Receives one scatter/gather vector over a socket.
#[cfg(feature = "tcp")]
pub(crate) type SocketReadVecOp<B> = VecOp<B, ReadDir<SockFd>>;

/// Writes one scatter/gather vector at a file offset.
#[cfg(feature = "fs")]
pub(crate) type FileWriteVecOp<B> = VecOp<B, WriteDir<FileFd>>;

/// Reads one scatter/gather vector at a file offset.
#[cfg(feature = "fs")]
pub(crate) type FileReadVecOp<B> = VecOp<B, ReadDir<FileFd>>;
