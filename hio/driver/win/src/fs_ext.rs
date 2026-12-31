#![cfg(all(target_os = "windows", feature = "fs"))]

//! Extended Windows file operations implementing [`FsExtDriver`].
//!
//! Direct unbuffered handles aligned to the 4 KiB system page boundary use native
//! `ReadFileScatter` / `WriteFileGather` via a single overlapped request, while
//! buffered or unaligned scatter/gather vectors run sequentially across slices on
//! the driver's completion port without intermediate allocation. A direct handle
//! still enforces the kernel's alignment rules in that fallback, so an unaligned
//! slice of such a handle reports the transfer error instead of being buffered.

use std::{
  cell::RefCell,
  fs,
  future::Future,
  io, mem,
  os::windows::{
    fs as win_fs,
    io::{AsRawHandle, FromRawHandle, OwnedHandle, RawHandle},
  },
  path::{Path, PathBuf},
  ptr,
  rc::Rc,
};

use hio_trait::{
  BufResult, FsExtDriver, IoError, IoResult, IoSliceMutRaw, IoSliceRaw, IoVecBuf, IoVecBufMut,
  PathOwned, PathView,
};
use windows_sys::Win32::{
  Foundation::{
    ERROR_HANDLE_EOF, ERROR_IO_PENDING, ERROR_LOCK_VIOLATION, FILETIME, HANDLE,
    INVALID_HANDLE_VALUE,
  },
  Storage::FileSystem::{
    BY_HANDLE_FILE_INFORMATION, FILE_FLAG_BACKUP_SEMANTICS, FILE_SEGMENT_ELEMENT,
    FILE_WRITE_ATTRIBUTES, GetFileInformationByHandle, LOCKFILE_EXCLUSIVE_LOCK,
    LOCKFILE_FAIL_IMMEDIATELY, LockFileEx, OPEN_EXISTING, ReadFile, ReadFileScatter,
    SetFileCompletionNotificationModes, SetFileTime, UnlockFileEx, WriteFile, WriteFileGather,
  },
  System::{
    IO::{GetOverlappedResult, OVERLAPPED},
    Threading::CreateEventW,
  },
};

use crate::{
  fs::{
    FileOv, MAX_OFF, MAX_RW_LEN, NOTIFY_MODE, NS_PER_TICK, UNIX_EPOCH_TICK, WinFile, invalid_input,
    range_error, submit_file_ov,
  },
  handle::open_handle,
  iocp::WinDriver,
  key::SLOT_COMPLETION_KEY,
  offload::OffloadHandle,
  path::path_view_to_wide,
  raw_guard::{IoVecBufMutOwner, IoVecBufOwner, RawGuard, RawOwner, guard_new, guard_restore},
  slice_table::{INLINE_IOV_CNT, iov_dst},
};

/// Page size the scatter/gather page table is built from.
const WIN_PAGE_SIZE: usize = 4096;

/// Mask of the low bits a page-aligned address or length must leave clear.
const WIN_PAGE_MASK: usize = WIN_PAGE_SIZE - 1;

/// Message returned when an adopted handle is not a valid one.
const TXT_INVALID_HANDLE: &str = "invalid Windows file handle";

/// Maximum reusable page-element tables kept per loop thread.
const PAGE_TABLE_POOL_MAX: usize = 8;

thread_local! {
  /// Reusable page-element vectors of the direct scatter/gather path.
  static PAGE_TABLE_POOL: RefCell<Vec<Vec<FILE_SEGMENT_ELEMENT>>> =
    const { RefCell::new(Vec::new()) };
}

/// Page-element table that returns its allocation to the thread-local pool.
struct PageTable {
  /// Elements the kernel reads until the overlapped request completes.
  elem_li: Vec<FILE_SEGMENT_ELEMENT>,
}

impl PageTable {
  /// Takes one recycled vector, or allocates a fresh one when the pool is empty.
  fn new() -> Self {
    let elem_li = PAGE_TABLE_POOL.with(|pool| {
      let Ok(mut pool) = pool.try_borrow_mut() else {
        return Vec::new();
      };
      match pool.pop() {
        Some(elem_li) => elem_li,
        None => Vec::new(),
      }
    });
    Self { elem_li }
  }

  /// Kernel-visible base address of the page elements.
  #[inline]
  fn as_ptr(&self) -> *const FILE_SEGMENT_ELEMENT {
    self.elem_li.as_ptr()
  }
}

impl Drop for PageTable {
  fn drop(&mut self) {
    let elem_li = mem::take(&mut self.elem_li);
    PAGE_TABLE_POOL.with(|pool| {
      if let Ok(mut pool) = pool.try_borrow_mut()
        && pool.len() < PAGE_TABLE_POOL_MAX
      {
        pool.push(elem_li);
      }
    });
  }
}

/// Resolves the path `src` names for the directory probe behind `fs_symlink`.
///
/// A relative link target is relative to the directory that holds the link,
/// not to the process working directory, so the probe joins it onto the parent
/// of `dst`. The original `src` still reaches the link creation call unchanged,
/// so the stored target stays relative.
fn symlink_probe_path(src: &Path, dst: &Path) -> PathBuf {
  if src.is_relative()
    && let Some(parent) = dst.parent()
    && !parent.as_os_str().is_empty()
  {
    return parent.join(src);
  }
  src.to_path_buf()
}

/// Converts signed nanoseconds since the Unix epoch to one `FILETIME` value.
fn ns_to_filetime(ns: i64) -> FILETIME {
  // `div_euclid` floors toward the past, so a time before the epoch keeps its
  // sign instead of being truncated up to the next whole tick.
  let tick = (i128::from(ns).div_euclid(NS_PER_TICK) + i128::from(UNIX_EPOCH_TICK)).max(0) as u64;
  FILETIME {
    dwLowDateTime: tick as u32,
    dwHighDateTime: (tick >> 32) as u32,
  }
}

/// Builds the page table `ReadFileScatter` / `WriteFileGather` expects.
///
/// Every non-empty segment must start and end on a system page boundary, and
/// the resulting byte count must fit the 32-bit count and stay inside the
/// signed file offset. `None` sends the caller to the per-segment fallback.
fn build_page_li(
  off: u64,
  seg_li: impl Iterator<Item = (*mut u8, usize)>,
) -> Option<(PageTable, u32)> {
  if off & (WIN_PAGE_MASK as u64) != 0 {
    return None;
  }
  let mut table = PageTable::new();
  table.elem_li.clear();
  let mut total = 0usize;
  for (base, len) in seg_li {
    let base = base.addr();
    if len == 0 {
      continue;
    }
    if base & WIN_PAGE_MASK != 0 || len & WIN_PAGE_MASK != 0 {
      return None;
    }
    total = total.checked_add(len)?;
    if total > u32::MAX as usize {
      return None;
    }
    let mut addr = base;
    for _ in 0..len / WIN_PAGE_SIZE {
      table.elem_li.push(FILE_SEGMENT_ELEMENT {
        Alignment: addr as u64,
      });
      addr += WIN_PAGE_SIZE;
    }
  }
  if total == 0 || off.checked_add(total as u64)? > MAX_OFF {
    return None;
  }
  table.elem_li.push(FILE_SEGMENT_ELEMENT { Alignment: 0 });
  Some((table, total as u32))
}

/// One segment of a scatter/gather vector.
///
/// Both slice flavours expose the same address and length, so the sequential
/// fallback serves reads and writes from one loop.
trait Seg {
  /// Base pointer and length of this entry.
  fn parts(&self) -> (*mut u8, usize);
}

impl Seg for IoSliceRaw {
  #[inline]
  fn parts(&self) -> (*mut u8, usize) {
    (self.ptr.cast_mut(), self.len)
  }
}

impl Seg for IoSliceMutRaw {
  #[inline]
  fn parts(&self) -> (*mut u8, usize) {
    (self.ptr, self.len)
  }
}

/// Issues one positional `ReadFile` into `ptr`.
fn read_seg(handle: HANDLE, ptr: *mut u8, len: u32, ov: *mut OVERLAPPED) -> IoResult<u32> {
  let mut got = 0u32;
  // SAFETY: `ptr` names `len` writable bytes kept alive by the payload, and
  // `ov` is the overlay of the slot just allocated.
  let ok = unsafe { ReadFile(handle, ptr, len, &raw mut got, ov) };
  if ok != 0 {
    Ok(got)
  } else {
    Err(IoError::from(io::Error::last_os_error()))
  }
}

/// Issues one positional `WriteFile` from `ptr`.
fn write_seg(handle: HANDLE, ptr: *mut u8, len: u32, ov: *mut OVERLAPPED) -> IoResult<u32> {
  let mut got = 0u32;
  // SAFETY: `ptr` names `len` readable bytes kept alive by the payload, and
  // `ov` is the overlay of the slot just allocated.
  let ok = unsafe { WriteFile(handle, ptr, len, &raw mut got, ov) };
  if ok != 0 {
    Ok(got)
  } else {
    Err(IoError::from(io::Error::last_os_error()))
  }
}

/// Runs one positional transfer per non-empty segment, preserving a short
/// transfer exactly where the kernel stopped.
///
/// `append` writes ignore the offset and every offset check; a positional
/// transfer keeps each request inside the signed file offset and the 32-bit
/// kernel count. The buffer token travels through every request, so a
/// cancellation abandons it with the request instead of dropping the vector
/// while the kernel still touches it.
struct SegCtx<'a, O: RawOwner> {
  driver: &'a WinDriver,
  file_rc: Rc<OwnedHandle>,
  hold: RawGuard<O::Raw>,
  off: u64,
  append: bool,
  skip_iocp: bool,
}

async fn seg_loop<S, O, F>(
  mut ctx: SegCtx<'_, O>,
  slice_li: &[S],
  call: F,
) -> (IoResult<usize>, O::Owner)
where
  S: Seg,
  O: RawOwner,
  O::Raw: 'static,
  O::Owner: 'static,
  F: Fn(HANDLE, *mut u8, u32, *mut OVERLAPPED) -> IoResult<u32>,
{
  let handle = ctx.file_rc.as_raw_handle();
  let mut total = 0usize;
  let mut cur_off = ctx.off;
  'seg: for seg in slice_li {
    let (base, len) = seg.parts();
    let mut done = 0usize;
    while done < len {
      let mut chunk = (len - done).min(MAX_RW_LEN);
      if !ctx.append {
        if cur_off >= MAX_OFF {
          break 'seg;
        }
        chunk = chunk.min(usize::try_from(MAX_OFF - cur_off).unwrap_or(usize::MAX));
      }
      let chunk32 = chunk as u32;
      // SAFETY: `done` stays below `len`, so the pointer remains inside the
      // allocation the original slice names.
      let chunk_ptr = unsafe { base.add(done) };
      let slot_off = if ctx.append { u64::MAX } else { cur_off };
      let (res, (hold_back, _)) = submit_file_ov(
        ctx.driver,
        FileOv {
          handle,
          slot_off,
          len: chunk32,
          skip_iocp: ctx.skip_iocp,
        },
        (ctx.hold, Rc::clone(&ctx.file_rc)),
        |ov| call(handle, chunk_ptr, chunk32, ov),
      )
      .await;
      ctx.hold = hold_back;
      match res {
        Ok(0) => break 'seg,
        Ok(n) => {
          let n = n.min(chunk);
          total = total.saturating_add(n);
          done += n;
          if !ctx.append {
            cur_off = cur_off.saturating_add(n as u64);
          }
          if n < chunk {
            break 'seg;
          }
        }
        Err(err) if err.raw_os_error() == Some(ERROR_HANDLE_EOF as i32) => break 'seg,
        // A partially transferred vector is a short success, matching what the
        // kernel would have reported for one large request.
        Err(_) if total > 0 => return (Ok(total), guard_restore::<O>(ctx.hold)),
        Err(err) => return (Err(err), guard_restore::<O>(ctx.hold)),
      }
    }
  }
  (Ok(total), guard_restore::<O>(ctx.hold))
}

/// Runs one byte-range lock or unlock on an overlapped handle and waits for
/// the kernel to release the stack `OVERLAPPED` before returning.
///
/// A lock on an overlapped handle can still pend even with
/// `LOCKFILE_FAIL_IMMEDIATELY`, for example on an SMB redirector or behind a
/// file system filter, and the kernel then holds the `OVERLAPPED` pointer.
/// The wait runs on the calling offload worker, so the event loop never blocks.
/// A successful call still queues a completion packet carrying this stack
/// address, but the harvester validates slot addresses and ignores it, so the
/// event handle needs no low-bit IOCP suppression.
fn lock_ov(handle: HANDLE, off: u64, call: impl FnOnce(&mut OVERLAPPED) -> i32) -> io::Result<u32> {
  // SAFETY: an unnamed, initially non-signaled automatic-reset event.
  let event = unsafe { CreateEventW(ptr::null(), 0, 0, ptr::null()) };
  if event.is_null() {
    return Err(io::Error::last_os_error());
  }
  // SAFETY: `event` was just created and is uniquely owned here.
  let event = unsafe { OwnedHandle::from_raw_handle(event) };
  // SAFETY: all-zero is a valid `OVERLAPPED`; offset and event are set below.
  let mut ov = unsafe { mem::zeroed::<OVERLAPPED>() };
  ov.Anonymous.Anonymous.Offset = off as u32;
  ov.Anonymous.Anonymous.OffsetHigh = (off >> 32) as u32;
  ov.hEvent = event.as_raw_handle();
  if call(&mut ov) != 0 {
    return Ok(0);
  }
  let err = io::Error::last_os_error();
  if err.raw_os_error() != Some(ERROR_IO_PENDING as i32) {
    return Err(err);
  }
  let mut got = 0;
  // SAFETY: `ov` and `event` outlive this blocking wait, which runs on the
  // offload worker; the kernel detaches from `ov` before it returns.
  if unsafe { GetOverlappedResult(handle, &raw const ov, &raw mut got, 1) } == 0 {
    Err(io::Error::last_os_error())
  } else {
    Ok(got)
  }
}

impl FsExtDriver for WinDriver {
  type RawHandle = RawHandle;

  unsafe fn file_from_raw(&self, raw: Self::RawHandle) -> IoResult<Self::File> {
    if raw.is_null() || raw == INVALID_HANDLE_VALUE {
      return Err(invalid_input(TXT_INVALID_HANDLE));
    }
    // SAFETY: probing handle validity before wrapping into `OwnedHandle`.
    let mut info = unsafe { mem::zeroed::<BY_HANDLE_FILE_INFORMATION>() };
    // SAFETY: caller transferred ownership of a handle to be validated here.
    if unsafe { GetFileInformationByHandle(raw, &raw mut info) } == 0 {
      return Err(IoError::from(io::Error::last_os_error()));
    }
    // SAFETY: validated exclusive handle ownership transferred by caller.
    let owned = unsafe { OwnedHandle::from_raw_handle(raw) };
    let handle = owned.as_raw_handle();
    self.associate_handle(handle, SLOT_COMPLETION_KEY)?;
    // SAFETY: handle is live and associated with this loop's completion port.
    let skip_iocp = unsafe { SetFileCompletionNotificationModes(handle, NOTIFY_MODE) } != 0;
    Ok(WinFile::new(
      owned,
      false,
      false,
      skip_iocp,
      Rc::downgrade(self.inner()),
    ))
  }

  fn file_readv_at<'a, B: IoVecBufMut>(
    &'a self,
    file: &'a Self::File,
    buf: B,
    off: u64,
  ) -> impl Future<Output = BufResult<usize, B>> + use<'a, B> {
    let target = self.file_target(file);
    let direct = file.direct;
    let skip_iocp = file.skip_iocp;
    async move {
      let file_rc = match target {
        Ok(rc) => rc,
        Err(err) => return (Err(err), buf),
      };
      if off > MAX_OFF {
        return (Err(range_error()), buf);
      }
      let seg_cnt = buf.vec_len();
      if seg_cnt == 0 || buf.total_cap() == 0 {
        return (Ok(0), buf);
      }
      let mut stack = [IoSliceMutRaw::EMPTY; INLINE_IOV_CNT];
      let mut heap_li = None;
      let dst = iov_dst(seg_cnt, &mut stack, &mut heap_li);
      let (raw, wrote) = buf.into_raw_mut_vec(&mut *dst);
      let slice_li = &dst[..wrote];
      let hold = guard_new::<IoVecBufMutOwner<B>>(raw);

      if direct && let Some((elem_li, total)) = build_page_li(off, slice_li.iter().map(Seg::parts))
      {
        let handle = file_rc.as_raw_handle();
        let elem_ptr = elem_li.as_ptr();
        // The element table, the vector token and the handle all travel in the
        // payload, so a cancellation keeps the kernel's inputs alive.
        let (res, (hold, ..)) = submit_file_ov(
          self,
          FileOv {
            handle,
            slot_off: off,
            len: total,
            skip_iocp,
          },
          (hold, elem_li, file_rc),
          |ov| {
            // SAFETY: `elem_ptr` names the page elements kept alive by the
            // payload, and `ov` is the overlay of the slot just allocated.
            let ok = unsafe { ReadFileScatter(handle, elem_ptr, total, ptr::null(), ov) };
            if ok != 0 {
              Ok(0)
            } else {
              Err(IoError::from(io::Error::last_os_error()))
            }
          },
        )
        .await;
        let mut out_buf = guard_restore::<IoVecBufMutOwner<B>>(hold);
        let res = res.map(|n| n.min(total as usize));
        return match res {
          Ok(n) => {
            // SAFETY: the kernel initialized `n` bytes across `out_buf`.
            unsafe { out_buf.set_vec_len(n) };
            (Ok(n), out_buf)
          }
          Err(err) if err.raw_os_error() == Some(ERROR_HANDLE_EOF as i32) => {
            // SAFETY: no byte of the vector was filled.
            unsafe { out_buf.set_vec_len(0) };
            (Ok(0), out_buf)
          }
          Err(err) => (Err(err), out_buf),
        };
      }

      let ctx = SegCtx {
        driver: self,
        file_rc,
        hold,
        off,
        append: false,
        skip_iocp,
      };
      let (res, mut out_buf) =
        seg_loop::<IoSliceMutRaw, IoVecBufMutOwner<B>, _>(ctx, slice_li, read_seg).await;
      if let Ok(n) = res {
        // SAFETY: `n` bytes were filled sequentially across `out_buf`.
        unsafe { out_buf.set_vec_len(n) };
      }
      (res, out_buf)
    }
  }

  fn file_writev_at<'a, B: IoVecBuf>(
    &'a self,
    file: &'a Self::File,
    buf: B,
    off: u64,
  ) -> impl Future<Output = BufResult<usize, B>> + use<'a, B> {
    let target = self.file_target(file);
    let append = file.append;
    let direct = file.direct;
    let skip_iocp = file.skip_iocp;
    async move {
      let file_rc = match target {
        Ok(rc) => rc,
        Err(err) => return (Err(err), buf),
      };
      // An appending handle places every write at the end and ignores the offset.
      if !append && off > MAX_OFF {
        return (Err(range_error()), buf);
      }
      let seg_cnt = buf.vec_len();
      if seg_cnt == 0 || buf.total_len() == 0 {
        return (Ok(0), buf);
      }
      let mut stack = [IoSliceRaw::EMPTY; INLINE_IOV_CNT];
      let mut heap_li = None;
      let dst = iov_dst(seg_cnt, &mut stack, &mut heap_li);
      let (raw, wrote) = buf.into_raw_vec(&mut *dst);
      let slice_li = &dst[..wrote];
      let hold = guard_new::<IoVecBufOwner<B>>(raw);

      if direct
        && !append
        && let Some((elem_li, total)) = build_page_li(off, slice_li.iter().map(Seg::parts))
      {
        let handle = file_rc.as_raw_handle();
        let elem_ptr = elem_li.as_ptr();
        let (res, (hold, ..)) = submit_file_ov(
          self,
          FileOv {
            handle,
            slot_off: off,
            len: total,
            skip_iocp,
          },
          (hold, elem_li, file_rc),
          |ov| {
            // SAFETY: `elem_ptr` names the page elements kept alive by the
            // payload, and `ov` is the overlay of the slot just allocated.
            let ok = unsafe { WriteFileGather(handle, elem_ptr, total, ptr::null(), ov) };
            if ok != 0 {
              Ok(0)
            } else {
              Err(IoError::from(io::Error::last_os_error()))
            }
          },
        )
        .await;
        return (
          res.map(|n| n.min(total as usize)),
          guard_restore::<IoVecBufOwner<B>>(hold),
        );
      }

      let ctx = SegCtx {
        driver: self,
        file_rc,
        hold,
        off,
        append,
        skip_iocp,
      };
      seg_loop::<IoSliceRaw, IoVecBufOwner<B>, _>(ctx, slice_li, write_seg).await
    }
  }

  async fn file_try_lock_range(
    &self,
    file: &Self::File,
    off: u64,
    len: u64,
    exclusive: bool,
  ) -> IoResult<bool> {
    let valid = off.checked_add(len).is_some_and(|end| end <= MAX_OFF);
    let file_rc = self.file_target(file)?;
    if !valid {
      return Err(range_error());
    }
    let handle = OffloadHandle::new(&file_rc);
    let offload = self.offload()?;
    offload
      .run_blocking_with(file_rc, move || {
        let handle = handle.raw();
        let flag = LOCKFILE_FAIL_IMMEDIATELY
          | if exclusive {
            LOCKFILE_EXCLUSIVE_LOCK
          } else {
            0
          };
        let len_lo = len as u32;
        let len_hi = (len >> 32) as u32;
        match lock_ov(handle, off, |ov| {
          // SAFETY: `handle` stays pinned by `file_rc`, and `ov` outlives the call.
          unsafe { LockFileEx(handle, flag, 0, len_lo, len_hi, ov) }
        }) {
          Ok(_) => Ok(true),
          Err(err) => {
            let err = IoError::from(err);
            // A pending lock reports the violation once it finally completes.
            if err.raw_os_error() == Some(ERROR_LOCK_VIOLATION as i32) {
              Ok(false)
            } else {
              Err(err)
            }
          }
        }
      })
      .await
      .0
  }

  async fn file_unlock_range(&self, file: &Self::File, off: u64, len: u64) -> IoResult<()> {
    let valid = off.checked_add(len).is_some_and(|end| end <= MAX_OFF);
    let file_rc = self.file_target(file)?;
    if !valid {
      return Err(range_error());
    }
    let handle = OffloadHandle::new(&file_rc);
    let offload = self.offload()?;
    offload
      .run_blocking_with(file_rc, move || {
        let handle = handle.raw();
        lock_ov(handle, off, |ov| {
          // SAFETY: `handle` stays pinned by `file_rc`, and `ov` outlives the call.
          unsafe { UnlockFileEx(handle, 0, len as u32, (len >> 32) as u32, ov) }
        })
        .map(|_| ())
        .map_err(IoError::from)
      })
      .await
      .0
  }

  async fn fs_read_link(&self, path: PathView<'_>) -> IoResult<PathOwned> {
    let owned = path.to_path_buf();
    let offload = self.offload()?;
    offload
      .run_blocking(move || {
        fs::read_link(&owned)
          .map(|path| PathOwned::from(path.as_path()))
          .map_err(IoError::from)
      })
      .await
  }

  async fn fs_symlink(&self, src: PathView<'_>, dst: PathView<'_>) -> IoResult<()> {
    let src = src.to_path_buf();
    let dst = dst.to_path_buf();
    let offload = self.offload()?;
    offload
      .run_blocking(move || {
        let is_dir = fs::metadata(symlink_probe_path(&src, &dst)).is_ok_and(|m| m.is_dir());
        if is_dir {
          win_fs::symlink_dir(&src, &dst).map_err(IoError::from)
        } else {
          win_fs::symlink_file(&src, &dst).map_err(IoError::from)
        }
      })
      .await
  }

  async fn fs_hard_link(&self, src: PathView<'_>, dst: PathView<'_>) -> IoResult<()> {
    let src = src.to_path_buf();
    let dst = dst.to_path_buf();
    let offload = self.offload()?;
    offload
      .run_blocking(move || fs::hard_link(&src, &dst).map_err(IoError::from))
      .await
  }

  async fn fs_set_time(
    &self,
    path: PathView<'_>,
    atime_ns: Option<i64>,
    mtime_ns: Option<i64>,
  ) -> IoResult<()> {
    let wide = path_view_to_wide(path)?;
    let offload = self.offload()?;
    offload
      .run_blocking(move || {
        let owned = open_handle(
          &wide,
          FILE_WRITE_ATTRIBUTES,
          OPEN_EXISTING,
          FILE_FLAG_BACKUP_SEMANTICS,
        )?;
        let at = atime_ns.map(ns_to_filetime);
        let mt = mtime_ns.map(ns_to_filetime);
        let at_ptr = at.as_ref().map_or(ptr::null(), ptr::from_ref);
        let mt_ptr = mt.as_ref().map_or(ptr::null(), ptr::from_ref);
        // SAFETY: `owned` stays live across `SetFileTime`.
        if unsafe { SetFileTime(owned.as_raw_handle(), ptr::null(), at_ptr, mt_ptr) } == 0 {
          Err(IoError::from(io::Error::last_os_error()))
        } else {
          Ok(())
        }
      })
      .await
  }
}
