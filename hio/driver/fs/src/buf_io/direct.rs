//! Sector-aligned writer for a file opened with unbuffered transfers.

use core::fmt::{Debug, Formatter, Result as FmtResult};

use hio_buf::{AlignedBuf, Slice, io_align};
use hio_trait::{ErrorKind, FsDriver, IoError, IoResult};

use super::{StageSink, retry_buf, retry_interrupted, write_staged};
use crate::{
  error::{FsError, Result},
  file::File,
};

/// How the unused tail of the last sector is completed before it is written.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum FlushMode {
  /// Fill the unused tail with zeros.
  ///
  /// This never reads the device, so it is the faster of the two, but it
  /// overwrites whatever the file held past the logical end of the stream.
  #[default]
  ZeroPad,
  /// Read the stored sector and keep the bytes past the logical end.
  ///
  /// One extra read is issued per partial flush, and the data already stored in
  /// that sector stays untouched. A writer in this mode therefore keeps the
  /// stored length of its last sector instead of trimming it.
  ReadModifyWrite,
}

/// Appends arbitrary byte slices to a file opened for unbuffered transfers.
///
/// A direct transfer must start at a sector boundary, span whole sectors and
/// come from an aligned address. The writer keeps one sector-sized aligned
/// buffer, so a caller appends slices of any length and only whole sectors ever
/// reach the device: the buffer is copied into, never reallocated, and a full
/// sector is written as soon as it fills.
///
/// [`DirectBufWriter::flush`] completes a partially filled sector according to
/// the [`FlushMode`] and keeps the logical position, so the writer stays usable
/// afterwards. [`DirectBufWriter::close`] flushes, optionally trims the padding
/// past the logical end and closes the handle; dropping the writer instead
/// discards the staged bytes.
///
/// A transfer cancelled while the staging sector is in flight takes the sector
/// with it; later calls then report the loss instead of publishing bytes nobody
/// wrote.
pub struct DirectBufWriter<D: FsDriver> {
  /// Open file the sectors are written to.
  file: File<D>,
  /// Staging sector, always `sector` bytes long and owned here between calls.
  buf: Option<AlignedBuf>,
  /// Sector borrowed for read-modify-write, created on first use.
  rmw: Option<AlignedBuf>,
  /// How a partial tail sector is completed.
  mode: FlushMode,
  /// Bytes per sector.
  sector: usize,
  /// Logical bytes handed to the writer.
  pos: u64,
  /// Bytes of the current sector already staged; `pos % sector`, or `sector`
  /// while a whole sector waits to be written.
  tail: usize,
  /// Flush through the device write cache after every change.
  sync: bool,
  /// Trim the padding past `pos` on every flush.
  exact: bool,
  /// Whether bytes were staged since the last flush.
  dirty: bool,
  /// Whether a committed write still owes its trim or sync.
  finalize: bool,
}

impl<D: FsDriver> DirectBufWriter<D> {
  /// Wraps `file` with one direct-I/O granularity as the sector.
  #[inline]
  pub fn new(file: File<D>) -> Self {
    Self::build(file, io_align())
  }

  /// Wraps `file` with an explicit sector size.
  ///
  /// # Errors
  ///
  /// Returns [`FsError::InvalidSectorSize`] when `sector` is not a power of two
  /// of at least [`io_align`], the granularity an unbuffered transfer needs on
  /// a host whose base page exceeds 4KB.
  pub fn with_sector(file: File<D>, sector: usize) -> Result<Self> {
    if !sector.is_power_of_two() || sector < io_align() {
      return Err(FsError::InvalidSectorSize(sector));
    }
    Ok(Self::build(file, sector))
  }

  /// Builds a writer around an already validated sector size.
  fn build(file: File<D>, sector: usize) -> Self {
    Self {
      file,
      buf: Some(AlignedBuf::with_zeroed(sector)),
      rmw: None,
      mode: FlushMode::ZeroPad,
      sector,
      pos: 0,
      tail: 0,
      sync: false,
      exact: false,
      dirty: false,
      finalize: false,
    }
  }

  /// Bytes per sector.
  #[inline]
  pub fn sector(&self) -> usize {
    self.sector
  }

  /// Logical bytes handed to the writer.
  #[inline]
  pub fn pos(&self) -> u64 {
    self.pos
  }

  /// Bytes staged in the partially filled sector.
  #[inline]
  pub fn buffered_len(&self) -> usize {
    self.tail
  }

  /// Wrapped file.
  #[inline]
  pub fn file(&self) -> &File<D> {
    &self.file
  }

  /// Selects how a partially filled sector is completed.
  #[inline]
  pub fn flush_mode(&mut self, mode: FlushMode) -> &mut Self {
    self.mode = mode;
    self
  }

  /// Selects whether every flush ends with a durable sync.
  #[inline]
  pub fn sync_on_flush(&mut self, enabled: bool) -> &mut Self {
    self.sync = enabled;
    self
  }

  /// Selects whether every flush trims the padding past the logical position.
  ///
  /// Without it the file keeps the zero or stale bytes of the last sector up to
  /// its end; with it the reported size matches the bytes the caller wrote. The
  /// trim only applies to [`FlushMode::ZeroPad`], because read-modify-write
  /// exists to keep the stored bytes past the logical end.
  #[inline]
  pub fn exact_len(&mut self, enabled: bool) -> &mut Self {
    self.exact = enabled;
    self
  }

  /// Gives the file back without flushing the staged sector.
  #[inline]
  pub fn into_inner(self) -> File<D> {
    self.file
  }

  /// Mutable view of the whole staging sector.
  ///
  /// A sector lost with a cancelled transfer is reported instead of indexed
  /// past; a present block always spans exactly one sector.
  fn stage_mut(&mut self) -> IoResult<&mut [u8]> {
    match self.buf.as_mut() {
      Some(buf) => Ok(buf.as_mut_slice()),
      None => Err(IoError::new(ErrorKind::InvalidData)),
    }
  }

  /// Appends `data` to the stream.
  ///
  /// The slice is copied into the staged sector, and a full sector is written
  /// as soon as it fills, so the call allocates nothing after construction. A
  /// failed sector write leaves that sector staged, so the bytes handed to this
  /// call must not be handed to it again; a later call retries the sector first.
  ///
  /// # Errors
  ///
  /// Returns the driver's failure unchanged.
  pub async fn write(&mut self, data: &[u8]) -> IoResult<()> {
    write_staged(self, data).await
  }

  /// Commits the staged bytes, completing the partial sector if necessary.
  ///
  /// The logical position is unchanged, so a later [`DirectBufWriter::write`]
  /// continues inside the same sector and rewrites it with the new bytes.
  ///
  /// # Errors
  ///
  /// Returns the read, write, truncation or sync failure unchanged.
  pub async fn flush(&mut self) -> IoResult<()> {
    // The staged sector is cleared as soon as it reaches the file, while the
    // trailing trim and sync stay owed in `finalize`, so a retry never writes
    // the sector again but still finishes the work that failed.
    if self.dirty && self.tail == self.sector {
      let base = self.pos - self.sector as u64;
      self.write_sector(base).await?;
      self.tail = 0;
      self.dirty = false;
      self.finalize = true;
    } else if self.dirty {
      if self.tail > 0 {
        let base = self.pos - self.tail as u64;
        match self.mode {
          FlushMode::ZeroPad => {
            let tail = self.tail;
            self.stage_mut()?[tail..].fill(0);
            self.write_sector(base).await?;
          }
          FlushMode::ReadModifyWrite => self.read_modify_write(base).await?,
        }
      }
      // Whole sectors written eagerly left nothing staged, but their trim and
      // sync are still owed.
      self.dirty = false;
      self.finalize = true;
    }
    if self.finalize {
      if self.exact && self.mode == FlushMode::ZeroPad {
        retry_interrupted(async || self.file.set_len(self.pos).await).await?;
      }
      if self.sync {
        retry_interrupted(async || self.file.sync_all().await).await?;
      }
      self.finalize = false;
    }
    Ok(())
  }

  /// Flushes, then closes the handle.
  ///
  /// # Errors
  ///
  /// Returns the flush failure first, and the close failure when the flush
  /// succeeded.
  pub async fn close(mut self) -> IoResult<()> {
    let flushed = self.flush().await;
    let closed = self.file.close().await;
    flushed?;
    closed
  }

  /// Writes the whole staged sector, which starts at aligned offset `base`.
  ///
  /// A short write is legal for a positional transfer: the bytes that landed are
  /// already correct, and rewriting the rest of the same sector at its own offset
  /// is idempotent, so the remaining span is resubmitted from the first byte the
  /// device did not accept.
  ///
  /// # Errors
  ///
  /// Returns [`std::io::ErrorKind::Other`] when the device accepts no byte, the
  /// driver failure unchanged. Every failure leaves the sector staged, so a
  /// later call retries it.
  async fn write_sector(&mut self, base: u64) -> IoResult<()> {
    let Some(buf) = self.buf.take() else {
      return Err(IoError::new(ErrorKind::InvalidData));
    };
    let mut view = match Slice::new_keep(buf, 0, self.sector) {
      Ok(view) => view,
      Err((_, buf)) => {
        self.buf = Some(buf);
        return Err(IoError::new(ErrorKind::InvalidData));
      }
    };
    // Bytes the device already accepted, and where the next slice starts.
    let mut done = 0usize;
    loop {
      // An interrupted write accepted no byte, so the same view is retried by
      // the helper without rebuilding a slice.
      let (res, back) = retry_buf(
        async |view| self.file.write_at(view, base + done as u64).await,
        view,
      )
      .await;
      match res {
        Ok(cnt) => {
          if cnt == 0 {
            self.buf = Some(back.into_inner());
            return Err(IoError::new(ErrorKind::Other));
          }
          done += cnt;
          if done == self.sector {
            self.buf = Some(back.into_inner());
            return Ok(());
          }
          // A partial write leaves the tail of the same sector: keep the staged
          // bytes and hand the device only the span it did not take.
          let buf = back.into_inner();
          view = match Slice::new_keep(buf, done, self.sector) {
            Ok(view) => view,
            Err((_, buf)) => {
              self.buf = Some(buf);
              return Err(IoError::new(ErrorKind::InvalidData));
            }
          };
        }
        Err(err) => {
          self.buf = Some(back.into_inner());
          return Err(err);
        }
      }
    }
  }

  /// Completes the partial sector at `base` from the stored one.
  async fn read_modify_write(&mut self, base: u64) -> IoResult<()> {
    // The staged bytes are read before the file, so a sector lost with a
    // cancelled transfer is reported without a wasted device read.
    if self.buf.is_none() {
      return Err(IoError::new(ErrorKind::InvalidData));
    }
    let mut scratch = self
      .rmw
      .take()
      .unwrap_or_else(|| AlignedBuf::with_zeroed(self.sector));
    let mut got = 0usize;
    // A short read resumes at the first byte the device did not deliver, and an
    // interrupted one retries the same span without another allocation.
    while got < self.sector {
      let view = match Slice::new_mut_keep(scratch, got, self.sector) {
        Ok(view) => view,
        Err((_, scratch)) => {
          self.rmw = Some(scratch);
          return Err(IoError::new(ErrorKind::InvalidData));
        }
      };
      // An interrupted read accepted no byte, so the same span is retried.
      let (res, back) = retry_buf(
        async |view| self.file.read_at(view, base + got as u64).await,
        view,
      )
      .await;
      scratch = back.into_inner();
      match res {
        Ok(0) => break,
        Ok(cnt) => got += cnt,
        Err(err) => {
          self.rmw = Some(scratch);
          return Err(err);
        }
      }
    }
    let tail = self.tail;
    // Bytes below `tail` are the caller's own, so only the stored bytes past the
    // tail are kept; everything past the stored end becomes padding.
    let keep = got.max(tail);
    let buf = self.stage_mut()?;
    if keep > tail {
      buf[tail..keep].copy_from_slice(&scratch.as_slice()[tail..keep]);
    }
    buf[keep..].fill(0);
    self.rmw = Some(scratch);
    self.write_sector(base).await
  }
}

/// Stages into the fixed sector of the direct writer.
impl<D: FsDriver> StageSink for DirectBufWriter<D> {
  fn free(&mut self) -> IoResult<usize> {
    match self.buf.as_ref() {
      Some(_) => Ok(self.sector - self.tail),
      // A sector lost with a cancelled transfer is reported instead of indexed
      // past.
      None => Err(IoError::new(ErrorKind::InvalidData)),
    }
  }

  fn stage(&mut self, src: &[u8]) -> IoResult<usize> {
    let tail = self.tail;
    let take = (self.sector - tail).min(src.len());
    let end = tail + take;
    self.stage_mut()?[tail..end].copy_from_slice(&src[..take]);
    self.tail = end;
    self.pos += take as u64;
    self.dirty = true;
    Ok(take)
  }

  async fn flush_full(&mut self) -> IoResult<()> {
    debug_assert_eq!(self.tail, self.sector);
    let base = self.pos - self.sector as u64;
    self.write_sector(base).await?;
    self.tail = 0;
    Ok(())
  }
}

/// Reports the transfer state without requiring the backend handle to be
/// printable.
impl<D: FsDriver> Debug for DirectBufWriter<D> {
  fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
    f.debug_struct("DirectBufWriter")
      .field("sector", &self.sector)
      .field("pos", &self.pos)
      .field("buffered_len", &self.tail)
      .field("mode", &self.mode)
      .field("dirty", &self.dirty)
      .finish()
  }
}
