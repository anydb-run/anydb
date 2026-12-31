//! Timeout operation that hands its buffer back.

use hio_posix::time::MAX_KTIME_SEC;

use super::*;

/// Relative timeout that hands its buffer back when it expires.
pub(crate) struct TimeoutOp<B: IoBuf> {
  /// Relative deadline.
  dur: Duration,
  /// Buffer kept alive for the whole wait.
  buf: B,
}

impl<B: IoBuf> TimeoutOp<B> {
  /// Builds a timeout around `buf`.
  #[inline]
  pub(crate) fn new(dur: Duration, buf: B) -> Self {
    Self { dur, buf }
  }
}

// The deadline is written into the slot context, so both its size and its
// alignment must match what the slab hands out: the context is at offset zero
// of an `InFlightSlot`, which is far more aligned than a `KernelTimespec`.
const _: () = assert!(size_of::<KernelTimespec>() <= CTX_BYTE_CNT);
const _: () = assert!(align_of::<KernelTimespec>() <= align_of::<InFlightSlot>());

impl<B: IoBuf> UringOp for TimeoutOp<B> {
  type Raw = BufRawGuard<B>;
  type Output = BufResult<(), B>;

  /// The entry points at the deadline stored in the slot context.
  #[inline]
  fn uses_slot_ctx(_raw: &Self::Raw) -> bool {
    true
  }

  #[inline]
  fn kind(&self) -> u8 {
    op_code::OP_TIMEOUT
  }

  fn submit_in(
    self,
    _driver: &Rc<RefCell<DriverInner>>,
    _inner: &mut DriverInner,
    key: SlotKey,
    slot_ctx_ptr: *mut [MaybeUninit<u8>; CTX_BYTE_CNT],
  ) -> (Sqe, Self::Raw) {
    let Self { dur, buf } = self;
    // The slot context is pinned inside the slab for as long as the slot is
    // live, so the deadline needs no separate allocation. It is copied as
    // bytes, exactly like the inline scatter/gather tables, so the context is
    // never viewed through a more-aligned pointer.
    let ts = KernelTimespec {
      // The kernel widens `tv_sec` into an s64 nanosecond ktime, so the second
      // count is clamped below that product instead of wrapping into a
      // negative deadline that expires immediately.
      tv_sec: dur.as_secs().min(MAX_KTIME_SEC) as i64,
      tv_nsec: i64::from(dur.subsec_nanos()),
    };
    // SAFETY: the layout assertions above prove the context is large and
    // aligned enough for one `KernelTimespec`. The pinned slot keeps the value
    // at this address until the kernel has consumed the entry, and the drop
    // path preserves the context while the entry is still unpublished, so every
    // read the kernel performs targets a live deadline.
    unsafe {
      ptr::copy_nonoverlapping(
        (&raw const ts).cast::<u8>(),
        slot_ctx_ptr.cast::<u8>(),
        size_of::<KernelTimespec>(),
      );
    }
    let (raw, _ptr, _len) = buf.into_raw();
    // The deadline address travels as the integer the kernel reads, so the
    // byte-typed context is never reinterpreted as a more-aligned pointer.
    let sqe = Sqe::prep_timeout(slot_ctx_ptr.addr() as u64, key.encode());
    // SAFETY: `raw` came from the matching split call of this operation and is
    // un-restored here.
    (sqe, unsafe { BufRawGuard::new(raw) })
  }

  unsafe fn complete(raw: Self::Raw, res: i32, _cqe_flag: u32) -> BufResult<(), B> {
    // SAFETY: `raw` owns the token from one un-restored `into_raw` on this
    // buffer, and this is its only restore.
    let buf = unsafe { raw.into_buf() };
    let out = if res == -libc::ETIME || res >= 0 {
      // `-ETIME` is the deadline expiring; a non-negative result means another
      // completion ended the wait inside the deadline.
      Ok(())
    } else {
      Err(IoError::from(io::Error::from_raw_os_error(-res)))
    };
    (out, buf)
  }

  #[inline]
  fn fail(self, err: IoError) -> BufResult<(), B> {
    (Err(err), self.buf)
  }
}
