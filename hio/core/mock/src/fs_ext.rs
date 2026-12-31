//! Extended file metadata adoption, range locking and link simulation ([`FsExtDriver`]).

use hio_trait::{
  BufResult, FsExtDriver, IoResult, IoSliceMutRaw, IoSliceRaw, IoVecBuf, IoVecBufMut, OpenOpt,
  PathOwned, PathView,
};

use crate::{
  driver::{MockDriver, OpData},
  ext::VecDir,
  fs::MockFile,
};

/// Shrinks the exposed length of `slice_li` to at most `cap` bytes in order.
///
/// Entries beyond the prefix keep their address but expose zero bytes, so a
/// backend skips them without touching memory the fault must not modify.
fn cap_li<T>(slice_li: &mut [T], cap: usize, len_mut: impl Fn(&mut T) -> &mut usize) {
  let mut left = cap;
  for entry in slice_li {
    let len = len_mut(entry);
    let take = (*len).min(left);
    *len = take;
    left -= take;
  }
}

/// Vector buffer wrapper that exposes at most `cap` bytes to one transfer.
///
/// It forwards the owner token of `inner` untouched, so cancellation and
/// restoration keep working exactly as for the wrapped buffer.
struct VecCapBuf<B> {
  inner: B,
  cap: usize,
}

// SAFETY: `Raw` forwards the token of `B` unchanged, `into_raw_vec` still
// decomposes every element with `B::into_raw_vec`, and `from_raw` rebuilds `B`
// from exactly one such token. Clamping only shrinks lengths of entries that
// were already written into `dst_li`.
unsafe impl<B: IoVecBuf> IoVecBuf for VecCapBuf<B> {
  type Raw = B::Raw;

  #[inline]
  fn vec_len(&self) -> usize {
    self.inner.vec_len()
  }

  #[inline]
  fn total_len(&self) -> usize {
    // Report only what the clamped slices expose: `into_raw_vec` already
    // shrank them to `cap`, so an untruncated total would make the driver
    // measure a transfer longer than it can observe.
    self.inner.total_len().min(self.cap)
  }

  fn into_raw_vec(self, dst_li: &mut [IoSliceRaw]) -> (Self::Raw, usize) {
    let Self { inner, cap } = self;
    let (raw, wrote) = inner.into_raw_vec(dst_li);
    if let Some(table) = dst_li.get_mut(..wrote) {
      cap_li(table, cap, |entry| &mut entry.len);
    }
    (raw, wrote)
  }

  /// # Safety
  /// Inherits the contract of the corresponding trait method.
  #[inline]
  unsafe fn from_raw(raw: Self::Raw) -> Self {
    // SAFETY: forwarded from this method's contract.
    let inner = unsafe { B::from_raw(raw) };
    Self {
      inner,
      cap: usize::MAX,
    }
  }
}

// SAFETY: `Raw` forwards the token of `B` unchanged, `into_raw_mut_vec` still
// decomposes every element with `B::into_raw_mut_vec`, `from_raw` rebuilds `B`
// from exactly one such token, and `set_vec_len` delegates to `B`, which
// honours `SetLen::set_len` per element. Clamping only shrinks lengths of
// entries that were already written into `dst_li`.
unsafe impl<B: IoVecBufMut> IoVecBufMut for VecCapBuf<B> {
  type Raw = B::Raw;

  #[inline]
  fn vec_len(&self) -> usize {
    self.inner.vec_len()
  }

  #[inline]
  fn total_cap(&self) -> usize {
    // Same reasoning as `total_len`: `into_raw_mut_vec` already shrank the
    // exposed slices to `cap`.
    self.inner.total_cap().min(self.cap)
  }

  fn into_raw_mut_vec(self, dst_li: &mut [IoSliceMutRaw]) -> (Self::Raw, usize) {
    let Self { inner, cap } = self;
    let (raw, wrote) = inner.into_raw_mut_vec(dst_li);
    if let Some(table) = dst_li.get_mut(..wrote) {
      cap_li(table, cap, |entry| &mut entry.len);
    }
    (raw, wrote)
  }

  /// # Safety
  /// Inherits the contract of the corresponding trait method.
  #[inline]
  unsafe fn from_raw(raw: Self::Raw) -> Self {
    // SAFETY: forwarded from this method's contract.
    let inner = unsafe { B::from_raw(raw) };
    Self {
      inner,
      cap: usize::MAX,
    }
  }

  /// # Safety
  /// Inherits the contract of the corresponding trait method.
  #[inline]
  unsafe fn set_vec_len(&mut self, len: usize) {
    // SAFETY: `len` stays within the cap reported by `total_cap`, and the
    // caller forwards the initialization invariant of this method.
    unsafe { self.inner.set_vec_len(len) };
  }
}

impl FsExtDriver for MockDriver {
  type RawHandle = u64;

  unsafe fn file_from_raw(&self, raw: Self::RawHandle) -> IoResult<Self::File> {
    let id = self.inner().borrow_mut().fs.file_from_raw(raw)?;
    Ok(MockFile::new(self, id))
  }

  async fn file_readv_at<B: IoVecBufMut>(
    &self,
    file: &Self::File,
    buf: B,
    off: u64,
  ) -> BufResult<usize, B> {
    let file_id = match file.id_for(self) {
      Ok(id) => id,
      Err(err) => return (Err(err), buf),
    };
    // Roll the fault lazily: a future dropped before its first poll must not
    // advance the RNG or bump the fault counters.
    let cap = self.vec_fault_cap(VecDir::Read, buf.total_cap());
    let (res, buf) = self
      .future_vec_read_with(VecCapBuf { inner: buf, cap }, move |slice_li| {
        OpData::FileReadVec {
          file_id,
          off,
          slice_li,
        }
      })
      .await;
    (res, buf.inner)
  }

  async fn file_writev_at<B: IoVecBuf>(
    &self,
    file: &Self::File,
    buf: B,
    off: u64,
  ) -> BufResult<usize, B> {
    let file_id = match file.id_for(self) {
      Ok(id) => id,
      Err(err) => return (Err(err), buf),
    };
    // Roll the fault lazily: a future dropped before its first poll must not
    // advance the RNG or bump the fault counters.
    let cap = self.vec_fault_cap(VecDir::Write, buf.total_len());
    let (res, buf) = self
      .future_vec_write_with(VecCapBuf { inner: buf, cap }, move |slice_li| {
        OpData::FileWriteVec {
          file_id,
          off,
          slice_li,
        }
      })
      .await;
    (res, buf.inner)
  }

  async fn file_try_lock_range(
    &self,
    file: &Self::File,
    off: u64,
    len: u64,
    exclusive: bool,
  ) -> IoResult<bool> {
    self
      .future_plain(OpData::FileTryLock {
        file_id: file.id_for(self)?,
        off,
        len,
        exclusive,
      })
      .await?
      .into_bool()
  }

  async fn file_unlock_range(&self, file: &Self::File, off: u64, len: u64) -> IoResult<()> {
    self
      .future_plain(OpData::FileUnlock {
        file_id: file.id_for(self)?,
        off,
        len,
      })
      .await?
      .into_unit()
  }

  async fn fs_read_link(&self, path: PathView<'_>) -> IoResult<PathOwned> {
    self
      .future_plain(OpData::ReadLink {
        path: path.to_path_buf(),
      })
      .await?
      .into_link()
  }

  async fn fs_symlink(&self, src: PathView<'_>, dst: PathView<'_>) -> IoResult<()> {
    self
      .future_plain(OpData::Symlink {
        src: src.to_path_buf(),
        dst: dst.to_path_buf(),
      })
      .await?
      .into_unit()
  }

  async fn fs_hard_link(&self, src: PathView<'_>, dst: PathView<'_>) -> IoResult<()> {
    self
      .future_plain(OpData::HardLink {
        src: src.to_path_buf(),
        dst: dst.to_path_buf(),
      })
      .await?
      .into_unit()
  }

  async fn fs_set_time(
    &self,
    path: PathView<'_>,
    atime_ns: Option<i64>,
    mtime_ns: Option<i64>,
  ) -> IoResult<()> {
    self
      .future_plain(OpData::SetTime {
        path: path.to_path_buf(),
        atime_ns,
        mtime_ns,
      })
      .await?
      .into_unit()
  }
}

impl MockDriver {
  /// Creates/opens `path` and returns a single-use mock raw handle for [`FsExtDriver::file_from_raw`].
  pub fn register_raw_file(&self, path: PathView<'_>, opt: OpenOpt) -> IoResult<u64> {
    let path = path.to_path_buf();
    self.inner().borrow_mut().fs.register_raw_file(&path, opt)
  }

  /// Rolls the vector-transfer fault of `dir` and returns the prefix to honour.
  ///
  /// A torn write keeps only the prefix that reached the medium before a
  /// simulated power loss, while a short transfer keeps the prefix the kernel
  /// accepted before returning early. Both expose the same byte cap, and a
  /// zero-byte request is never truncated.
  pub(crate) fn vec_fault_cap(&self, dir: VecDir, total: usize) -> usize {
    if total == 0 {
      return 0;
    }
    let mut inner = self.inner().borrow_mut();
    let cfg = inner.ext_cfg;
    let pct = match dir {
      VecDir::Read => cfg.vec_short_read_pct,
      VecDir::Write => cfg.vec_short_write_pct,
    };
    let mut cap = total;
    let mut short_hit = false;
    if inner.chaos.roll_pct(pct) {
      cap = inner.chaos.short_len(cfg.vec_short_max_len).min(cap);
      short_hit = cap < total;
    }
    let mut torn_hit = false;
    if dir == VecDir::Write && inner.chaos.roll_pct(cfg.torn_write_pct) {
      let torn = inner.chaos.short_len(cfg.vec_short_max_len).min(cap);
      torn_hit = torn < cap;
      cap = torn;
    }
    if short_hit {
      match dir {
        VecDir::Read => inner.ext_stat.vec_short_read_cnt += 1,
        VecDir::Write => inner.ext_stat.vec_short_write_cnt += 1,
      }
    }
    if torn_hit {
      inner.ext_stat.torn_write_cnt += 1;
    }
    cap
  }
}
