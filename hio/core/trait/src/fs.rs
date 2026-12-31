//! File contract: open options, positional transfers, durability and metadata.
//!
//! A storage engine needs more than open, read and write. It asks whether the
//! device accepts unbuffered transfers, it reserves space before a write, it
//! drops the page cache behind a buffered read, it flushes a directory entry
//! after a rename, and it needs three levels of durability. All of that is named
//! here so one implementation serves every platform without a caller-side gate.
//!
//! Every path parameter has its own lifetime, separate from the driver borrow.
//! A caller may therefore build a path in a short-lived local and pass it to an
//! operation without extending the driver borrow to match it.

use alloc::{rc::Rc, vec::Vec};
use core::future::Future;

use crate::{
  BufResult, ErrorKind, IoBuf, IoBufMut, IoDriver, IoError, IoResult, IoSliceRaw, IoVecBuf,
  IoVecBufMut, PathOwned, PathView, TXT_APPEND_TRUNCATE, TXT_NO_ACCESS, TXT_WRITE_REQUIRED,
  TcpDriver,
};

/// Options applied while a file is opened.
///
/// The default requests no access at all; a caller opts into each capability so
/// a mistyped open never silently gains write access. `mode` is only consulted
/// when the file is created, and the operating system may still apply its own
/// mask on top of it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OpenOpt {
  /// Grant read access.
  pub read: bool,
  /// Grant write access.
  pub write: bool,
  /// Create the file when it does not exist.
  pub create: bool,
  /// Create the file and fail when it already exists.
  pub create_new: bool,
  /// Truncate an existing file to zero length.
  pub truncate: bool,
  /// Place every write at the current end of the file.
  pub append: bool,
  /// Request unbuffered transfers.
  ///
  /// A backend that cannot honour the request fails the open instead of
  /// silently buffering, so a caller's fallback path is always reachable.
  pub direct: bool,
  /// Keep the operating-system page cache out of the buffered path.
  ///
  /// A backend without a cache hint ignores the flag; the data stays correct,
  /// only the memory footprint differs.
  pub no_cache: bool,
  /// Permission bits applied when the file is created.
  pub mode: u32,
}

impl OpenOpt {
  /// Default permission bits for a newly created file.
  const DEFAULT_MODE: u32 = 0o666;

  /// Validates the access and creation combination.
  ///
  /// The rules match `std::fs::OpenOptions`: at least one of read, write or
  /// append must be granted, creation or truncation needs write or append, and
  /// append cannot be combined with truncate. Every backend calls this before
  /// translating the options, so one invalid combination is rejected the same
  /// way whichever driver serves the open.
  #[inline]
  pub fn validate(&self) -> IoResult<()> {
    if !self.read && !self.write && !self.append {
      return Err(IoError::invalid_input(TXT_NO_ACCESS));
    }
    if (self.create || self.create_new || self.truncate) && !(self.write || self.append) {
      return Err(IoError::invalid_input(TXT_WRITE_REQUIRED));
    }
    if self.append && self.truncate {
      return Err(IoError::invalid_input(TXT_APPEND_TRUNCATE));
    }
    Ok(())
  }

  /// Options that request no access, with the default creation mode.
  #[inline]
  pub const fn new() -> Self {
    Self {
      read: false,
      write: false,
      create: false,
      create_new: false,
      truncate: false,
      append: false,
      direct: false,
      no_cache: false,
      mode: Self::DEFAULT_MODE,
    }
  }

  /// Selects read access.
  #[inline]
  pub const fn with_read(mut self, enabled: bool) -> Self {
    self.read = enabled;
    self
  }

  /// Selects write access.
  #[inline]
  pub const fn with_write(mut self, enabled: bool) -> Self {
    self.write = enabled;
    self
  }

  /// Selects creation of a missing file.
  #[inline]
  pub const fn with_create(mut self, enabled: bool) -> Self {
    self.create = enabled;
    self
  }

  /// Selects exclusive creation.
  #[inline]
  pub const fn with_create_new(mut self, enabled: bool) -> Self {
    self.create_new = enabled;
    self
  }

  /// Selects truncation of an existing file.
  #[inline]
  pub const fn with_truncate(mut self, enabled: bool) -> Self {
    self.truncate = enabled;
    self
  }

  /// Selects append placement for every write.
  #[inline]
  pub const fn with_append(mut self, enabled: bool) -> Self {
    self.append = enabled;
    self
  }

  /// Selects unbuffered transfers.
  #[inline]
  pub const fn with_direct(mut self, enabled: bool) -> Self {
    self.direct = enabled;
    self
  }

  /// Selects the page-cache-free buffered path.
  #[inline]
  pub const fn with_no_cache(mut self, enabled: bool) -> Self {
    self.no_cache = enabled;
    self
  }

  /// Sets the permission bits used at creation time.
  #[inline]
  pub const fn with_mode(mut self, mode: u32) -> Self {
    self.mode = mode;
    self
  }
}

impl Default for OpenOpt {
  #[inline]
  fn default() -> Self {
    Self::new()
  }
}

/// Durability level requested from a file flush.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum SyncMode {
  /// Flush file content, without promising that metadata reached the device.
  Data,
  /// Flush content and metadata before returning.
  Barrier,
  /// Flush through the device write cache, the strictest of the three.
  ///
  /// A backend whose strongest flush is weaker performs it and reports success;
  /// the level is a request for the best guarantee the device offers.
  Full,
}

/// Access pattern hint for a file range.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Advise {
  /// Drop cached pages for the range, freeing memory for other data.
  DontNeed,
  /// Expect the range to be read front to back once.
  Sequential,
  /// Expect the range to be read in no particular order.
  Random,
}

/// Metadata of one file or directory.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct FileStat {
  /// Size in bytes.
  pub size: u64,
  /// Whether the entry is a regular file.
  pub is_file: bool,
  /// Whether the entry is a directory.
  pub is_dir: bool,
  /// Modification time in nanoseconds since the Unix epoch.
  ///
  /// The value is signed because a backend may report a time before the epoch on
  /// a file system that allows it.
  pub mtime_ns: i64,
  /// Creation (birth) time in nanoseconds since the Unix epoch when supported.
  pub birthtime_ns: Option<i64>,
  /// Last access time in nanoseconds since the Unix epoch.
  pub atime_ns: i64,
  /// Last metadata change time in nanoseconds since the Unix epoch.
  pub ctime_ns: i64,
  /// Inode or stable file identifier on the underlying volume.
  pub ino: u64,
  /// POSIX mode bits and file type mask.
  pub mode: u32,
  /// Hard link count.
  pub nlink: u64,
}

/// One directory entry.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DirEntry {
  /// Entry name, relative to the directory that produced it.
  pub name: PathOwned,
  /// Whether the entry is a regular file.
  pub is_file: bool,
  /// Whether the entry is a directory.
  pub is_dir: bool,
}

impl DirEntry {
  /// Entry name as text, or `None` when it is not valid UTF-8.
  #[inline]
  pub fn name_str(&self) -> Option<&str> {
    self.name.to_str()
  }
}

/// File and file-system operations layered on top of [`IoDriver`].
///
/// The handle type is opaque so a backend can keep a descriptor, a shared
/// registration slot or a plain mock token. Closing consumes the handle, which
/// makes a use-after-close a compile-time error rather than a runtime one.
pub trait FsDriver: IoDriver + Sized {
  /// Open file handle owned by the driver.
  type File: 'static;

  /// Opens `path` with `opt`.
  ///
  /// Unbuffered opens follow [`crate::Cap::direct_io`]; a capability claim may
  /// still fail for a particular device, which is why this call is fallible.
  fn file_open<'a, 'b>(
    &'a self,
    path: PathView<'b>,
    opt: OpenOpt,
  ) -> impl Future<Output = IoResult<Self::File>> + use<'a, 'b, Self>;

  /// Reads at `off`, returning how many bytes arrived.
  ///
  /// A short transfer is a normal completion, not an error: `Ok(n)` may hold any
  /// count up to the capacity of `buf`, and `Ok(0)` reports the end of the file.
  /// The buffer comes back with those `n` bytes as its initialized prefix, so its
  /// visible length must equal the returned count; a consumer that needs a fixed
  /// number of bytes either resizes its window to the count or issues another
  /// read, and it is never allowed to assume the whole capacity was filled.
  fn file_read_at<'a, B: IoBufMut>(
    &'a self,
    file: &'a Self::File,
    buf: B,
    off: u64,
  ) -> impl Future<Output = BufResult<usize, B>> + use<'a, Self, B>;

  /// Writes at `off`, returning how many bytes were accepted.
  ///
  /// A short write is a normal completion, not an error: `Ok(n)` accepts the first
  /// `n` bytes of the initialized prefix and the caller resumes at `off + n` for
  /// the rest. Rewriting a span that already reached the file is idempotent, so a
  /// caller may also resubmit the whole span after a failure.
  fn file_write_at<'a, B: IoBuf>(
    &'a self,
    file: &'a Self::File,
    buf: B,
    off: u64,
  ) -> impl Future<Output = BufResult<usize, B>> + use<'a, Self, B>;

  /// Flushes `file` at the requested durability level.
  fn file_sync<'a>(
    &'a self,
    file: &'a Self::File,
    mode: SyncMode,
  ) -> impl Future<Output = IoResult<()>> + use<'a, Self>;

  /// Truncates or extends `file` to `len` bytes.
  fn file_set_len<'a>(
    &'a self,
    file: &'a Self::File,
    len: u64,
  ) -> impl Future<Output = IoResult<()>> + use<'a, Self>;

  /// Reserves storage for `len` bytes from `off` without extending the file.
  fn file_alloc<'a>(
    &'a self,
    file: &'a Self::File,
    off: u64,
    len: u64,
  ) -> impl Future<Output = IoResult<()>> + use<'a, Self>;

  /// Applies an access pattern hint to `len` bytes from `off`.
  fn file_advise<'a>(
    &'a self,
    file: &'a Self::File,
    off: u64,
    len: u64,
    mode: Advise,
  ) -> impl Future<Output = IoResult<()>> + use<'a, Self>;

  /// Reads metadata of an open `file`.
  fn file_stat<'a>(
    &'a self,
    file: &'a Self::File,
  ) -> impl Future<Output = IoResult<FileStat>> + use<'a, Self>;

  /// Queries the usable byte capacity of `file`.
  ///
  /// The default reports the logical size from [`Self::file_stat`], which is
  /// correct for regular files. A backend that serves block devices overrides
  /// this to run the device query off the event loop.
  fn file_block_size_byte<'a>(
    &'a self,
    file: &'a Self::File,
  ) -> impl Future<Output = IoResult<u64>> + use<'a, Self> {
    async move {
      let st = self.file_stat(file).await?;
      Ok(st.size)
    }
  }

  /// Queries the logical sector size of `file` in bytes.
  ///
  /// The default reports the 4 KiB base sector after consulting metadata, so a
  /// backend that cannot describe a device falls back to the common page size.
  fn file_logical_sector_byte<'a>(
    &'a self,
    file: &'a Self::File,
  ) -> impl Future<Output = IoResult<u32>> + use<'a, Self> {
    async move {
      let _ = self.file_stat(file).await?;
      Ok(4096)
    }
  }

  /// Discards or punches a hole over `[offset, offset + len)` of `file`.
  ///
  /// The default reports [`ErrorKind::Unsupported`]; a backend that can issue
  /// the underlying device or file-system primitive overrides this and runs it
  /// asynchronously.
  fn file_discard_range<'a>(
    &'a self,
    file: &'a Self::File,
    offset: u64,
    len: u64,
  ) -> impl Future<Output = IoResult<()>> + use<'a, Self> {
    async move {
      let _ = (file, offset, len);
      Err(IoError::new(ErrorKind::Unsupported))
    }
  }

  /// Releases a file handle.
  ///
  /// The handle is consumed, so a later use cannot reach a released descriptor.
  fn file_close<'a>(
    &'a self,
    file: Self::File,
  ) -> impl Future<Output = IoResult<()>> + use<'a, Self>;

  /// Releases `file` synchronously when a wrapper is dropped without calling
  /// [`Self::file_close`].
  ///
  /// The default drops the handle, which is all a backend needs when its handle
  /// closes on `Drop`. A backend that keeps a registration slot or a shared
  /// descriptor table overrides this to release that state on the calling
  /// thread, so a tight open-and-drop loop never has to schedule an async
  /// close on the loop.
  #[inline]
  fn file_drop(&self, file: Self::File) {
    drop(file);
  }

  /// Reads metadata of `path` without opening it as a file.
  fn fs_stat<'a, 'b>(
    &'a self,
    path: PathView<'b>,
  ) -> impl Future<Output = IoResult<FileStat>> + use<'a, 'b, Self>;

  /// Creates one directory.
  fn fs_mkdir<'a, 'b>(
    &'a self,
    path: PathView<'b>,
  ) -> impl Future<Output = IoResult<()>> + use<'a, 'b, Self>;

  /// Creates a directory together with any missing parent.
  fn fs_mkdir_all<'a, 'b>(
    &'a self,
    path: PathView<'b>,
  ) -> impl Future<Output = IoResult<()>> + use<'a, 'b, Self>;

  /// Removes one file.
  fn fs_unlink<'a, 'b>(
    &'a self,
    path: PathView<'b>,
  ) -> impl Future<Output = IoResult<()>> + use<'a, 'b, Self>;

  /// Removes one empty directory.
  fn fs_rmdir<'a, 'b>(
    &'a self,
    path: PathView<'b>,
  ) -> impl Future<Output = IoResult<()>> + use<'a, 'b, Self>;

  /// Renames `src` to `dst`, replacing an existing target.
  ///
  /// The two paths have independent lifetimes, so a caller may rename from a
  /// long-lived location onto a freshly built destination.
  fn fs_rename<'a, 'b, 'c>(
    &'a self,
    src: PathView<'b>,
    dst: PathView<'c>,
  ) -> impl Future<Output = IoResult<()>> + use<'a, 'b, 'c, Self>;

  /// Flushes a directory entry so a creation or rename survives a crash.
  fn fs_sync_dir<'a, 'b>(
    &'a self,
    path: PathView<'b>,
  ) -> impl Future<Output = IoResult<()>> + use<'a, 'b, Self>;

  /// Lists `path` in the order the backend returns entries.
  fn fs_read_dir<'a, 'b>(
    &'a self,
    path: PathView<'b>,
  ) -> impl Future<Output = IoResult<Vec<DirEntry>>> + use<'a, 'b, Self>;
}

/// Bridge from a file wrapper to the driver that owns it.
///
/// A wrapper stores a handle beside its driver, and this trait hands both out so
/// a generic helper never needs to name the concrete file type.
pub trait AsDriverFile<D: FsDriver> {
  /// Driver that owns the wrapped handle.
  fn driver(&self) -> &Rc<D>;

  /// Wrapped file handle.
  fn driver_file(&self) -> &D::File;
}

/// Directory entry returned by single-pass bulk enumeration.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BulkDirEntry {
  /// Entry name relative to the listed directory.
  pub name: PathOwned,
  /// Logical size in bytes (0 for directories or unknown).
  pub size: u64,
  /// Modification time in nanoseconds since the Unix epoch.
  pub mtime_ns: i64,
  /// Creation (birth) time in nanoseconds since the Unix epoch when available.
  pub birthtime_ns: Option<i64>,
  /// Inode or filesystem object identifier.
  pub ino: u64,
  /// POSIX permissions and mode bits.
  pub mode: u32,
  /// Whether the entry is a regular file.
  pub is_file: bool,
  /// Whether the entry is a directory.
  pub is_dir: bool,
  /// Whether the entry is a symbolic link.
  pub is_symlink: bool,
}

/// Filesystem volume capabilities and space metrics.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Hash)]
pub struct VolumeInfo {
  /// True when filename lookups ignore ASCII/Unicode case on this mount.
  pub case_insensitive: bool,
  /// Preferred transfer block size in bytes.
  pub block_size: u64,
  /// Total capacity of the volume in bytes.
  pub total_byte: u64,
  /// Available capacity to unprivileged callers in bytes.
  pub avail_byte: u64,
}

/// Extended file metadata, raw adoption, scatter-gather I/O, locking and link operations.
pub trait FsExtDriver: FsDriver {
  /// Native open descriptor or handle transferable between processes.
  type RawHandle: Copy;

  /// Whether this driver can pin a contiguous arena as fixed buffers.
  ///
  /// The default follows the driver's own capability claim. A caller asks this
  /// before registering an arena, because a backend that does not pin buffers
  /// rejects [`Self::register_buf_li`] and every transfer must stay on the
  /// ordinary path.
  #[inline]
  fn fixed_buf(&self) -> bool {
    IoDriver::cap(self).fixed_buf
  }

  /// Registers `buf_li` as the fixed buffers of this driver.
  ///
  /// The default reports [`ErrorKind::Unsupported`], so a backend that has not
  /// opted in keeps rejecting the call instead of silently accepting a
  /// registration it would ignore.
  ///
  /// # Safety
  ///
  /// Every buffer in `buf_li` must stay valid, and neither be freed nor
  /// reallocated, until [`Self::unregister_buf_li`] returns or the driver is
  /// dropped. The kernel writes through a registered buffer during a fixed
  /// read, so the range must not be treated as immutable while a transfer is
  /// in flight.
  unsafe fn register_buf_li(&self, buf_li: &[IoSliceRaw]) -> IoResult<()> {
    let _ = buf_li;
    Err(IoError::new(ErrorKind::Unsupported))
  }

  /// Drops the fixed-buffer registration of this driver.
  ///
  /// The default is a no-op, matching the registration a backend that never
  /// accepted one cannot hold.
  ///
  /// # Safety
  ///
  /// No transfer may still reference a registered buffer. A fixed transfer
  /// that was cancelled keeps its range valid until its completion is reaped,
  /// so the caller must wait for that completion before unregistering.
  unsafe fn unregister_buf_li(&self) -> IoResult<()> {
    Ok(())
  }

  /// Adopts a pre-opened native file handle without re-opening the path.
  ///
  /// # Safety
  ///
  /// `raw` must be an open descriptor whose exclusive ownership moves into the
  /// driver on success; invalid descriptors must be rejected without closing
  /// unrelated handles.
  unsafe fn file_from_raw(&self, raw: Self::RawHandle) -> IoResult<Self::File>;

  /// Scatter-gather positional read into `buf` at offset `off`.
  fn file_readv_at<'a, B: IoVecBufMut>(
    &'a self,
    file: &'a Self::File,
    buf: B,
    off: u64,
  ) -> impl Future<Output = BufResult<usize, B>> + use<'a, Self, B>;

  /// Scatter-gather positional write from `buf` at offset `off`.
  fn file_writev_at<'a, B: IoVecBuf>(
    &'a self,
    file: &'a Self::File,
    buf: B,
    off: u64,
  ) -> impl Future<Output = BufResult<usize, B>> + use<'a, Self, B>;

  /// Attempts a non-blocking byte-range advisory lock; returns `Ok(false)` on conflict.
  fn file_try_lock_range<'a>(
    &'a self,
    file: &'a Self::File,
    off: u64,
    len: u64,
    exclusive: bool,
  ) -> impl Future<Output = IoResult<bool>> + use<'a, Self>;

  /// Releases a previously held byte-range lock on `[off, off + len)`.
  fn file_unlock_range<'a>(
    &'a self,
    file: &'a Self::File,
    off: u64,
    len: u64,
  ) -> impl Future<Output = IoResult<()>> + use<'a, Self>;

  /// Reads the target of symbolic link `path`.
  fn fs_read_link<'a, 'b>(
    &'a self,
    path: PathView<'b>,
  ) -> impl Future<Output = IoResult<PathOwned>> + use<'a, 'b, Self>;

  /// Creates a symbolic link at `dst` pointing to `src`.
  fn fs_symlink<'a, 'b, 'c>(
    &'a self,
    src: PathView<'b>,
    dst: PathView<'c>,
  ) -> impl Future<Output = IoResult<()>> + use<'a, 'b, 'c, Self>;

  /// Creates a hard link at `dst` referring to existing `src`.
  fn fs_hard_link<'a, 'b, 'c>(
    &'a self,
    src: PathView<'b>,
    dst: PathView<'c>,
  ) -> impl Future<Output = IoResult<()>> + use<'a, 'b, 'c, Self>;

  /// Sets access and modification timestamps (`atime_ns`, `mtime_ns`) in nanoseconds
  /// without following trailing symbolic links.
  fn fs_set_time<'a, 'b>(
    &'a self,
    path: PathView<'b>,
    atime_ns: Option<i64>,
    mtime_ns: Option<i64>,
  ) -> impl Future<Output = IoResult<()>> + use<'a, 'b, Self>;
}

/// Single-pass bulk directory scan and mount capability contract.
pub trait FsBulkDirDriver: FsDriver {
  /// Enumerates entries and attributes of directory `path` in minimal kernel calls.
  fn fs_read_dir_bulk<'a, 'b>(
    &'a self,
    path: PathView<'b>,
  ) -> impl Future<Output = IoResult<Vec<BulkDirEntry>>> + use<'a, 'b, Self>;

  /// Queries case sensitivity and block capacity of the volume hosting `path`.
  fn fs_volume_info<'a, 'b>(
    &'a self,
    path: PathView<'b>,
  ) -> impl Future<Output = IoResult<VolumeInfo>> + use<'a, 'b, Self>;
}

/// Zero-copy file-to-socket transfer.
///
/// Kept as one trait over both halves so a send-file loop is written once and
/// works with any backend that combines a stream transport and a file system.
pub trait SendFileDriver: TcpDriver + FsDriver {
  /// Transfers `len` bytes from `file` starting at `off` to the stream `sock`.
  ///
  /// Returns how many bytes were transferred. A backend may use a kernel
  /// send-file call or an explicit read and write loop; the contract only fixes
  /// the source range and the destination handle.
  fn send_file_raw<'a>(
    &'a self,
    file: &'a Self::File,
    sock: &'a Self::Sock,
    off: u64,
    len: u64,
  ) -> impl Future<Output = IoResult<u64>> + use<'a, Self>;
}
