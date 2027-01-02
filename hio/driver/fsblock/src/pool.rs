//! Lazily started disk pool shared by the readiness backends.
//!
//! A readiness loop cannot drive an ordinary file asynchronously, so file work is
//! handed to one worker thread that the pool starts on the first operation of a
//! loop and joins when the loop goes away. A pure network loop therefore owns no disk
//! thread and no ring memory at all.
//!
//! The core and the worker meet through two 128 B aligned single-producer,
//! single-consumer rings. The core pushes a job, and the worker answers with a
//! completion the core drains on its own thread: the buffers a job borrows stay
//! on the core, because only the core ever drops or recycles a slot. A job whose
//! future went away is short-circuited through its per-slot cancel flag, and the
//! payload of a dropped future is parked beside its slot so that it still drops
//! on the core that owns it, outside every state borrow.
//!
//! Ownership transfer is complete only once the worker stopped. Teardown joins
//! the worker before the core state is released, and the one path that cannot
//! wait — a blocking disk call still inside the kernel past `DROP_JOIN_WAIT` —
//! detaches the worker and deliberately leaks every parked payload instead of
//! releasing buffers, descriptors and slots that the detached worker may still
//! touch. The leak is the contract that keeps detaching safe; it is bounded to
//! that abnormal teardown path and never happens on a normal join.

#[cfg(feature = "test-support")]
use core::ptr;
use core::{
  cell::UnsafeCell,
  ffi::CStr,
  future::Future,
  pin::Pin,
  slice,
  sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering},
  task::{Context, Poll, Waker},
};
use std::{
  any::Any,
  cell::RefCell,
  collections::VecDeque,
  ffi::CString,
  io,
  mem::{align_of, forget, offset_of, size_of, take},
  os::{
    fd::{OwnedFd, RawFd},
    unix::ffi::OsStrExt,
  },
  panic::{AssertUnwindSafe, catch_unwind},
  path::Path,
  ptr::NonNull,
  rc::Rc,
  sync::Arc,
  thread::{self, JoinHandle},
  time::{Duration, Instant},
};

use hio_posix::{
  err::{cancelled_error, invalid_input, iov_limit_err, range_error, retry_eintr_size},
  fs::{MAX_OFF, TXT_PATH_NUL, open_file, path_to_cstring},
};
use hio_queue::{Backoff, CoalescedWake, RawQueue, SpscRing, park::Doorbell};
use hio_slab::{CompleteAction, PagedSlab, SlotKey, SlotState};
use hio_trait::{AuxDrain, IoError, IoResult, IoSliceMutRaw, IoSliceRaw, RemoteWake};
#[cfg(target_os = "macos")]
use libc::pthread_self;
use libc::{c_int, c_uint, c_void, off_t, pread, preadv, pwrite, pwritev, write, writev};

use crate::worker_exit::{WorkerExitGuard, join_worker_exit};

/// Object-safe view of the loop wake handle.
///
/// `RemoteWake` requires `Clone`, so it cannot be a trait object. The pool only
/// needs the wake operation, and this internal trait exposes exactly that while
/// every [`RemoteWake`] implementor gains it for free.
trait WakeSignal: Send + Sync + 'static {
  /// Interrupts the owning loop.
  fn wake(&self) -> IoResult<()>;
}

impl<T: RemoteWake> WakeSignal for T {
  #[inline]
  fn wake(&self) -> IoResult<()> {
    RemoteWake::wake(self)
  }
}

/// Job slots of one ring.
///
/// Every slot is usable at once: the free/occupied test is
/// `tail.wrapping_sub(head) < RING_CAP`, so the ring never wastes a slot on a
/// dummy empty entry, and its capacity matches the `256` bits of `ring_free`.
const RING_CAP: usize = 256;

/// `u64` words of the free-ring bitmap.
const RING_WORD_CNT: usize = RING_CAP / u64::BITS as usize;

/// Capacity an idle pool keeps before it returns a buffer to the allocator.
const IDLE_BUF_CAP: usize = 64;

/// Operation tag a pool slot carries, kept clear of the driver's own tags.
const KIND_FS: u8 = 0;

/// Capacity of the inline buffer of an open path, NUL included.
const INLINE_PATH_CAP: usize = 256;

/// Segments an inline scatter/gather table holds before spilling to the heap.
pub(crate) const INLINE_IOV_CAP: usize = 8;

/// Message returned when a count-taking job is answered with a descriptor.
const TXT_OPENED_NO_CNT: &str = "operation returned a descriptor";

/// Message returned when a disk task left no result in its slot.
const TXT_TASK_ABORTED: &str = "disk task aborted";

/// Message returned when a disk job panicked.
const TXT_WORKER_PANIC: &str = "disk worker panicked";

/// Opens at or below this latency in nanoseconds arm core-thread inline opens.
pub(super) const INLINE_OPEN_FAST_NS: u64 = 1_000_000;

/// Consecutive slow inline opens after which inline opens retire on this pool.
pub(super) const SLOW_OPEN_STREAK: u8 = 3;

/// Nanoseconds elapsed since `start`, saturating at `u64::MAX`.
#[inline]
pub(super) fn elapsed_ns(start: Instant) -> u64 {
  start.elapsed().as_nanos().min(u64::MAX as u128) as u64
}

/// Path of an open, kept inline while it fits and on the heap otherwise.
///
/// The inline buffer spares the common short path a second allocation; the
/// value itself is boxed by the job when pushed to a worker ring so the job stays
/// inside a single cache line.
pub(crate) struct OpenPath {
  /// First `len` bytes form the NUL-terminated path; the tail is stale after
  /// recycling, so only `buf[..len]` may be read.
  buf: [u8; INLINE_PATH_CAP],
  /// Byte count including the NUL terminator; zero for a heap path.
  len: u16,
  /// Heap copy of a path that does not fit the inline buffer.
  heap: Option<CString>,
}

impl OpenPath {
  /// Allocates an unencoded buffer, ready for [`Self::fill`].
  pub(crate) const fn empty() -> Self {
    Self {
      buf: [0; INLINE_PATH_CAP],
      len: 0,
      heap: None,
    }
  }

  /// Encodes `path` into this value, reusing the storage it already owns.
  ///
  /// Only the path bytes and one NUL terminator are written, so a recycled
  /// buffer never pays to zero the unused tail of the inline table.
  pub(crate) fn fill(&mut self, path: &Path) -> IoResult<()> {
    let raw = path.as_os_str().as_bytes();
    if raw.len() < INLINE_PATH_CAP {
      if raw.contains(&0) {
        return Err(invalid_input(TXT_PATH_NUL));
      }
      // A recycled buffer may still own the heap copy of its previous path.
      self.heap = None;
      let end = raw.len();
      self.buf[..end].copy_from_slice(raw);
      self.buf[end] = 0;
      // The path fits and its NUL terminator occupies the byte after it.
      self.len = (end + 1) as u16;
      return Ok(());
    }
    self.heap = Some(path_to_cstring(path)?);
    self.len = 0;
    Ok(())
  }

  /// NUL-terminated view handed to `open`.
  #[inline]
  pub(crate) fn as_c_str(&self) -> &CStr {
    let Some(cstr) = &self.heap else {
      // SAFETY: `fill` copied a path without interior NUL into `buf[..len - 1]`
      // and wrote the terminator at index `len - 1`, so the first `len` bytes
      // form one NUL-terminated C string.
      return unsafe { CStr::from_bytes_with_nul_unchecked(&self.buf[..self.len as usize]) };
    };
    cstr.as_c_str()
  }
}

/// Segment table of a scatter/gather transfer.
///
/// The table is layout-identical to `libc::iovec`, so the buffer's decomposition
/// writes it in place and the kernel reads it without a second copy.
pub(crate) struct IovSet {
  /// Segments in use.
  len: usize,
  /// Whether the active table is the spill vector.
  on_heap: bool,
  /// Segments stored inside the table.
  inline: [IoSliceMutRaw; INLINE_IOV_CAP],
  /// Segments beyond the inline table, kept allocated for reuse.
  spill: Vec<IoSliceMutRaw>,
}

const _: () = assert!(size_of::<IoSliceMutRaw>() == size_of::<libc::iovec>());
const _: () = assert!(align_of::<IoSliceMutRaw>() == align_of::<libc::iovec>());
const _: () = assert!(offset_of!(IoSliceMutRaw, ptr) == offset_of!(libc::iovec, iov_base));
const _: () = assert!(offset_of!(IoSliceMutRaw, len) == offset_of!(libc::iovec, iov_len));
const _: () = assert!(size_of::<IoSliceRaw>() == size_of::<libc::iovec>());
const _: () = assert!(align_of::<IoSliceRaw>() == align_of::<libc::iovec>());
const _: () = assert!(offset_of!(IoSliceRaw, ptr) == offset_of!(libc::iovec, iov_base));
const _: () = assert!(offset_of!(IoSliceRaw, len) == offset_of!(libc::iovec, iov_len));

impl IovSet {
  /// Allocates an empty segment table, ready for [`Self::prepare`].
  const fn empty() -> Self {
    Self {
      len: 0,
      on_heap: false,
      inline: [IoSliceMutRaw::EMPTY; INLINE_IOV_CAP],
      spill: Vec::new(),
    }
  }

  /// Reserves `cnt` writable segments and returns them for the caller to fill.
  pub(crate) fn prepare(&mut self, cnt: usize) -> &mut [IoSliceMutRaw] {
    self.len = cnt;
    self.on_heap = cnt > INLINE_IOV_CAP;
    if self.on_heap {
      self.spill.resize(cnt, IoSliceMutRaw::EMPTY);
      &mut self.spill[..]
    } else {
      self.spill.clear();
      &mut self.inline[..cnt]
    }
  }

  /// Reserves `cnt` readable segments for a scatter write.
  pub(crate) fn prepare_const(&mut self, cnt: usize) -> &mut [IoSliceRaw] {
    let ptr = self.prepare(cnt).as_mut_ptr().cast::<IoSliceRaw>();
    // SAFETY: both entry types are `repr(C)` with one pointer and one `usize`
    // length, and `prepare` just reserved `cnt` writable entries.
    unsafe { slice::from_raw_parts_mut(ptr, cnt) }
  }

  /// Narrows the table to the segments the buffer actually produced.
  #[inline]
  pub(crate) fn truncate(&mut self, len: usize) {
    self.len = len;
  }

  /// Caps the table at `max` total bytes, shortening the crossing segment.
  ///
  /// The single-buffer path truncates a transfer at the kernel limit and
  /// reports a short count, so a vector must do the same instead of letting
  /// `preadv`/`pwritev` reject the whole batch.
  pub(crate) fn cap_total(&mut self, max: usize) {
    let mut total = 0;
    for slot in 0..self.len {
      let entry = if self.on_heap {
        &mut self.spill[slot]
      } else {
        &mut self.inline[slot]
      };
      if total + entry.len > max {
        entry.len = max - total;
        self.len = slot + 1;
        return;
      }
      total += entry.len;
    }
  }

  /// First segment of the table.
  #[inline]
  fn as_ptr(&self) -> *const libc::iovec {
    let ptr = if self.on_heap {
      self.spill.as_ptr()
    } else {
      self.inline.as_ptr()
    };
    ptr.cast::<libc::iovec>()
  }

  /// Number of segments.
  #[inline]
  fn len(&self) -> usize {
    self.len
  }
}

// SAFETY: the inline table holds raw segment addresses that are dereferenced
// only by the worker while the operation whose owner keeps the buffers alive is
// in flight. Returning the table to the core through `DoneJob` only moves the
// addresses back; nothing reads through them until the next `prepare` overwrites
// the used entries, which never happens on the worker.
unsafe impl Send for IovSet {}

/// One file operation the pool executes off the core.
///
/// The struct is opaque and deliberately neither `Copy` nor `Clone`: the raw
/// pointer variants are reachable only through their `unsafe` constructors, so
/// safe code cannot forge a dangling buffer or a stale descriptor.
pub struct FsOp {
  /// Concrete operation the worker runs.
  kind: FsOpKind,
}

/// Private shape of an [`FsOp`].
enum FsOpKind {
  /// Runs an owned closure that reports a byte count or a `()`/`bool` result
  /// encoded as one, so the outcome carries the result without a result slot.
  Task(Box<dyn FnOnce() -> IoResult<usize> + Send>),
  /// Opens a path and hands the descriptor back to the core.
  ///
  /// The encoded path sits behind one pointer so a job stays inside a single
  /// cache line; the box returns to the pool once the worker ran the open.
  Open {
    /// Encoded path.
    path: Box<OpenPath>,
    /// `O_*` flags of the open.
    flag: c_int,
    /// Creation mode, consulted only with a creation flag.
    mode: c_uint,
    /// Whether the descriptor must bypass the unified cache.
    direct: bool,
    /// Whether the descriptor only turns the page-cache hint off.
    no_cache: bool,
  },
  /// Closes an owned descriptor on the worker.
  Close(OwnedFd),
  /// Reads into `ptr` from `off`.
  ReadAt {
    /// Descriptor the read targets.
    fd: RawFd,
    /// Writable destination of `len` bytes.
    ptr: *mut u8,
    /// Byte count requested.
    len: usize,
    /// Absolute file offset.
    off: u64,
  },
  /// Writes from `ptr` at `off`.
  WriteAt {
    /// Descriptor the write targets.
    fd: RawFd,
    /// Readable source of `len` bytes.
    ptr: *const u8,
    /// Byte count requested.
    len: usize,
    /// Absolute file offset.
    off: u64,
  },
  /// Appends the bytes at `ptr` to the end of the file.
  WriteAppend {
    /// Descriptor the write targets.
    fd: RawFd,
    /// Readable source of `len` bytes.
    ptr: *const u8,
    /// Byte count requested.
    len: usize,
  },
  /// Scatters a read across `iov` from `off`.
  ///
  /// The segment table sits behind one pointer so a job stays inside a single
  /// cache line; the box returns to the pool once the worker ran the read.
  ReadvAt {
    /// Descriptor the read targets.
    fd: RawFd,
    /// Segments the read fills.
    iov: Box<IovSet>,
    /// Absolute file offset.
    off: u64,
  },
  /// Gathers a write from `iov` at `off`.
  WritevAt {
    /// Descriptor the write targets.
    fd: RawFd,
    /// Segments the write reads.
    iov: Box<IovSet>,
    /// Absolute file offset.
    off: u64,
  },
  /// Gathers an append write from `iov` at the end of the file.
  ///
  /// `writev` honours the `O_APPEND` flag of `fd`, unlike `pwritev`, whose
  /// offset argument makes XNU drop the append semantics.
  WritevAppend {
    /// Descriptor the write targets.
    fd: RawFd,
    /// Segments the write reads.
    iov: Box<IovSet>,
  },
}

impl FsOp {
  /// Builds an operation that runs `f` on the worker and reports its count.
  ///
  /// The result travels in the job outcome, so no result slot is allocated.
  pub fn task(f: impl FnOnce() -> IoResult<usize> + Send + 'static) -> Self {
    Self {
      kind: FsOpKind::Task(Box::new(f)),
    }
  }

  /// Builds an open that returns the descriptor of `path`.
  ///
  /// The path and the flags are settled here, so the caller's path lifetime
  /// never reaches the worker and a short path avoids the heap entirely. When
  /// the pool already runs, an idle path buffer is reused without starting it;
  /// the first file operation still starts the pool lazily.
  pub fn open_with_pool(
    pool: Option<&FsPool>,
    path: &Path,
    flag: c_int,
    mode: c_uint,
    direct: bool,
    no_cache: bool,
  ) -> IoResult<Self> {
    let mut slot = pool.map_or_else(|| Box::new(OpenPath::empty()), FsPool::take_path_box);
    slot.fill(path)?;
    Ok(Self {
      kind: FsOpKind::Open {
        path: slot,
        flag,
        mode,
        direct,
        no_cache,
      },
    })
  }

  /// Builds a close that releases `fd` on the worker.
  ///
  /// The worker closes the descriptor because the release can block on a
  /// network file system. A job cancelled while still staged drops the
  /// descriptor on the owning core during staging cleanup; a job already queued
  /// in the ring and skipped through the cancel flag drops it in `worker_loop`.
  /// Neither path leaks the descriptor.
  pub fn close(fd: OwnedFd) -> Self {
    Self {
      kind: FsOpKind::Close(fd),
    }
  }

  /// Builds a positional scatter read.
  ///
  /// # Safety
  ///
  /// Once the operation is submitted to [`FsPool::submit`], `fd` must name a
  /// live file descriptor that is not closed or reused for another file, and
  /// every segment must describe `len` writable bytes that stay valid and
  /// exclusively accessible until the matching [`FsFuture`] resolves or, when
  /// the future is cancelled early, until its orphan owner is released: a
  /// teardown that detaches the worker leaks that owner instead of freeing
  /// it, so the segments outlive the detached call.
  pub(crate) unsafe fn readv_at(fd: RawFd, iov: Box<IovSet>, off: u64) -> Self {
    Self {
      kind: FsOpKind::ReadvAt { fd, iov, off },
    }
  }

  /// Builds a positional scatter write.
  ///
  /// # Safety
  ///
  /// Once the operation is submitted to [`FsPool::submit`], `fd` must name a
  /// live file descriptor that is not closed or reused for another file, and
  /// every segment must describe `len` readable bytes that stay valid and
  /// exclusively accessible until the matching [`FsFuture`] resolves or, when
  /// the future is cancelled early, until its orphan owner is released: a
  /// teardown that detaches the worker leaks that owner instead of freeing
  /// it, so the segments outlive the detached call.
  pub(crate) unsafe fn writev_at(fd: RawFd, iov: Box<IovSet>, off: u64) -> Self {
    Self {
      kind: FsOpKind::WritevAt { fd, iov, off },
    }
  }

  /// Builds an append scatter write.
  ///
  /// `writev` honours the `O_APPEND` flag of `fd`, unlike `pwritev`, whose
  /// offset argument makes XNU drop the append semantics.
  ///
  /// # Safety
  ///
  /// Once the operation is submitted to [`FsPool::submit`] or
  /// [`FsPool::submit_batch`], `fd` must name a live file descriptor that is
  /// not closed or reused for another file, and every segment must describe
  /// readable bytes that stay valid and exclusively accessible until the
  /// matching [`FsFuture`] resolves or, when the future is cancelled early,
  /// until its orphan owner is released: a teardown that detaches the worker
  /// leaks that owner instead of freeing it, so the segments outlive the
  /// detached call.
  pub(crate) unsafe fn writev_append(fd: RawFd, iov: Box<IovSet>) -> Self {
    Self {
      kind: FsOpKind::WritevAppend { fd, iov },
    }
  }

  /// Builds a positional read.
  ///
  /// # Safety
  ///
  /// Once the operation is submitted to [`FsPool::submit`] or
  /// [`FsPool::submit_batch`], `fd` must name a live file descriptor that is
  /// not closed or reused for another file, and `ptr..ptr + len` must stay
  /// valid, writable and exclusively accessible (no concurrent alias) until
  /// the matching [`FsFuture`] resolves or, when the future is cancelled
  /// early, until its orphan owner is released: a teardown that detaches the
  /// worker leaks that owner instead of freeing it, so the buffer outlives the
  /// detached call.
  pub unsafe fn read_at(fd: RawFd, ptr: *mut u8, len: usize, off: u64) -> Self {
    Self {
      kind: FsOpKind::ReadAt { fd, ptr, len, off },
    }
  }

  /// Builds a positional write.
  ///
  /// # Safety
  ///
  /// Once the operation is submitted to [`FsPool::submit`] or
  /// [`FsPool::submit_batch`], `fd` must name a live file descriptor that is
  /// not closed or reused for another file, and `ptr..ptr + len` must stay
  /// valid, readable and exclusively accessible (no concurrent alias) until
  /// the matching [`FsFuture`] resolves or, when the future is cancelled
  /// early, until its orphan owner is released: a teardown that detaches the
  /// worker leaks that owner instead of freeing it, so the buffer outlives the
  /// detached call.
  pub unsafe fn write_at(fd: RawFd, ptr: *const u8, len: usize, off: u64) -> Self {
    Self {
      kind: FsOpKind::WriteAt { fd, ptr, len, off },
    }
  }

  /// Builds an append write.
  ///
  /// `write` honours the `O_APPEND` flag of `fd`, unlike `pwrite`, whose offset
  /// argument makes XNU drop the append semantics.
  ///
  /// # Safety
  ///
  /// Once the operation is submitted to [`FsPool::submit`] or
  /// [`FsPool::submit_batch`], `fd` must name a live file descriptor that is
  /// not closed or reused for another file, and `ptr..ptr + len` must stay
  /// valid, readable and exclusively accessible (no concurrent alias) until
  /// the matching [`FsFuture`] resolves or, when the future is cancelled
  /// early, until its orphan owner is released: a teardown that detaches the
  /// worker leaks that owner instead of freeing it, so the buffer outlives the
  /// detached call.
  pub unsafe fn write_append(fd: RawFd, ptr: *const u8, len: usize) -> Self {
    Self {
      kind: FsOpKind::WriteAppend { fd, ptr, len },
    }
  }
}

// SAFETY: the raw pointers describe buffers owned by a `!Send` payload that the
// submitting future or its in-flight slot keeps alive on the main core until
// the matching completion is drained, the worker is joined, or a detached
// teardown leaks that payload, which keeps the described bytes valid for as long
// as the worker can reach them. The worker only touches the described bytes for
// the duration of the call, so moving the operation itself to the worker moves
// no owned `!Send` value.
unsafe impl Send for FsOp {}

/// Result of one executed operation.
pub enum FsOutcome {
  /// The operation completed with a byte or element count.
  Ok(usize),
  /// The operation produced an owned descriptor and its measured latency.
  ///
  /// Only a successful open carries this duration, so the core arms inline
  /// opens from the exact sample of that open and a failure never arms them.
  Opened(OwnedFd, u64),
  /// The operation failed.
  Err(IoError),
  /// The future was dropped before the worker could start the operation.
  Cancelled,
}

impl FsOutcome {
  /// Byte or element count of a completed operation.
  ///
  /// An operation that answers with a descriptor drops it and reports a
  /// protocol error, because no count-taking caller ever submits one.
  pub fn into_cnt(self) -> IoResult<usize> {
    match self {
      Self::Ok(n) => Ok(n),
      Self::Opened(..) => Err(io::Error::other(TXT_OPENED_NO_CNT).into()),
      Self::Err(err) => Err(err),
      Self::Cancelled => Err(cancelled_error()),
    }
  }
}

/// Heap slot one blocking task writes its result into.
type SlotCell<T> = UnsafeCell<Option<IoResult<T>>>;

/// Owns the heap slot one blocking task writes its result into.
///
/// The box lives on the core and is reclaimed exactly once, either by
/// `SlotOwner::take_result` after a normal completion or by its own drop when
/// the future was cancelled and the slot was parked in the orphan list. A
/// teardown that detaches the worker leaks this owner instead: the detached call
/// still writes the pointee, so the box must outlive it.
struct SlotOwner<T>(Option<NonNull<SlotCell<T>>>);

/// `Send` view of the heap slot handed to a worker closure.
///
/// The wrapper carries no ownership: the matching `SlotOwner` on the core
/// keeps the allocation alive, and the worker is the only side that writes the
/// pointee while the core cannot observe it.
struct SlotWritePtr<T>(NonNull<SlotCell<T>>);

// SAFETY: the pointer only reaches the worker, which writes the slot while the
// core cannot observe it, and `T: Send` keeps the stored result movable across
// the thread boundary.
unsafe impl<T: Send> Send for SlotWritePtr<T> {}

impl<T> SlotWritePtr<T> {
  /// Publishes the worker's result into the slot the core keeps alive.
  ///
  /// # Safety
  /// Only the worker may call this, and only while the core cannot observe the
  /// pointee.
  unsafe fn write(self, val: IoResult<T>) {
    // SAFETY: the caller guarantees exclusive access for the duration of the
    // call, so the assignment touches no live borrow.
    unsafe { *self.0.as_ref().get() = Some(val) };
  }
}

impl<T> SlotOwner<T> {
  /// Reclaims the boxed slot and returns the result the worker stored.
  fn take_result(&mut self) -> Option<IoResult<T>> {
    let ptr = self.0.take()?;
    // SAFETY: the pointer came from `Box::into_raw` of this exact slot and is
    // reclaimed here exactly once; the worker published its result before the
    // owning future completed.
    let slot = unsafe { *Box::from_raw(ptr.as_ptr()) };
    slot.into_inner()
  }
}

impl<T> Drop for SlotOwner<T> {
  fn drop(&mut self) {
    let Some(ptr) = self.0.take() else {
      return;
    };
    // SAFETY: `take_result` did not run, so the box is still owned here and is
    // released exactly once. A staged operation that never reached the worker
    // is gen-skipped by `pump_staging` before it can touch the pointer; every
    // other path released the box only after the completion was drained or after
    // the worker was joined. A teardown that detached the worker never reaches
    // this drop at all, because the pool leaks the parked owner instead.
    drop(unsafe { Box::from_raw(ptr.as_ptr()) });
  }
}

/// Caps synthetic segment lengths with `IovSet::cap_total` for white-box tests.
#[cfg(feature = "test-support")]
#[doc(hidden)]
pub fn __cap_iov_lens(lens: &[usize], cap: usize) -> Vec<usize> {
  let mut set = IovSet::empty();
  for (slot, &len) in set.prepare(lens.len()).iter_mut().zip(lens) {
    slot.ptr = ptr::null_mut();
    slot.len = len;
  }
  set.cap_total(cap);
  let slice = if set.on_heap {
    &set.spill[..set.len()]
  } else {
    &set.inline[..set.len()]
  };
  slice.iter().map(|entry| entry.len).collect()
}

pub use fut::FsFuture;
pub use loop_pool::LoopFsPool;
pub use state::{FsPool, detached_worker_cnt};

mod fut;
mod job;
mod loop_pool;
mod state;
mod worker;
