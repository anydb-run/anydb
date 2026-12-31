//! Sequential writer that stages bytes in one pooled block.

use alloc::rc::Rc;
use core::{
  fmt::{Debug, Formatter, Result as FmtResult},
  ptr,
};

use hio_buf::{BufPool, PooledBuf, SizeClass, Slice};
use hio_trait::{ErrorKind, FsDriver, IoBufMut, IoError, IoResult};

use super::{StageSink, retry_buf, write_staged};
use crate::file::File;

/// Sequential writer that stages bytes in one pooled block.
///
/// The block is borrowed from [`BufPool`] on the first write and released as soon
/// as a flush empties it, so a handle that stopped writing holds no buffer. The
/// staged bytes are handed to the file when the block fills and on every
/// [`FileBufWriter::flush`], which means a partial block may reach the file with
/// a length the device does not require; pair this writer with a buffered file,
/// and use [`super::DirectBufWriter`] for an unbuffered one.
///
/// A transfer cancelled while the block is in flight takes the staged bytes with
/// it; the next write or flush reports the loss instead of publishing memory that
/// was never filled.
pub struct FileBufWriter<D: FsDriver> {
  /// File the bytes are written to.
  file: File<D>,
  /// Pool the block is borrowed from.
  pool: Rc<BufPool>,
  /// Size class of the borrowed block.
  class: SizeClass,
  /// Block holding the staged bytes, if one is live.
  buf: Option<PooledBuf>,
  /// File offset of the staged block.
  pos: u64,
  /// Bytes staged in the block.
  fill: usize,
}

impl<D: FsDriver> FileBufWriter<D> {
  /// Stages bytes for `file` in 64KB blocks of `pool`.
  #[inline]
  pub fn new(file: File<D>, pool: Rc<BufPool>) -> Self {
    Self::with_class(file, pool, SizeClass::K64)
  }

  /// Stages bytes for `file` in blocks of `class`.
  #[inline]
  pub fn with_class(file: File<D>, pool: Rc<BufPool>, class: SizeClass) -> Self {
    Self {
      file,
      pool,
      class,
      buf: None,
      pos: 0,
      fill: 0,
    }
  }

  /// Wrapped file.
  #[inline]
  pub fn file(&self) -> &File<D> {
    &self.file
  }

  /// File offset of the staged block.
  #[inline]
  pub fn pos(&self) -> u64 {
    self.pos
  }

  /// Bytes staged and not yet handed to the file.
  #[inline]
  pub fn buffered_len(&self) -> usize {
    self.fill
  }

  /// Appends `data` to the stream, staging it in the pooled block.
  ///
  /// # Errors
  ///
  /// Returns the write failure unchanged.
  pub async fn write_all(&mut self, data: &[u8]) -> IoResult<()> {
    write_staged(self, data).await
  }

  /// Hands every staged byte to the file.
  ///
  /// # Errors
  ///
  /// Returns the write failure unchanged, and [`std::io::ErrorKind::BrokenPipe`] when
  /// the staged block left with a cancelled transfer.
  pub async fn flush(&mut self) -> IoResult<()> {
    while self.fill > 0 {
      self.flush_block().await?;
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

  /// Releases the block that holds no staged byte.
  #[inline]
  pub fn release_idle(&mut self) {
    if self.fill == 0 {
      self.buf = None;
    }
  }

  /// Writes the staged prefix and releases the block once it is empty.
  async fn flush_block(&mut self) -> IoResult<()> {
    let Some(buf) = self.buf.take() else {
      if self.fill == 0 {
        return Ok(());
      }
      // The block left with a cancelled transfer, so the staged bytes are gone
      // and the stream cannot continue from them.
      self.fill = 0;
      return Err(IoError::new(ErrorKind::BrokenPipe));
    };
    if self.fill == 0 {
      return Ok(());
    }
    let stage = self.fill;
    // The staged prefix never exceeds the block it was allocated in, so the
    // slice cannot fall outside that block.
    let view = match Slice::new_keep(buf, 0, stage) {
      Ok(view) => view,
      Err((_, buf)) => {
        self.buf = Some(buf);
        return Err(IoError::new(ErrorKind::InvalidData));
      }
    };
    // An interrupted write accepted no byte, so the helper keeps every staged
    // byte and submits the same view again without a new block.
    let (res, back) = retry_buf(async |view| self.file.write_at(view, self.pos).await, view).await;
    let mut buf = back.into_inner();
    let cnt = match res {
      Ok(cnt) => cnt,
      Err(err) => {
        // The block still holds every staged byte, so a later flush retries it.
        self.buf = Some(buf);
        return Err(err);
      }
    };
    if cnt == 0 {
      self.buf = Some(buf);
      return Err(IoError::new(ErrorKind::Other));
    }
    self.pos += cnt as u64;
    self.fill = stage - cnt;
    if self.fill == 0 {
      return Ok(());
    }
    // A short write leaves the tail staged; moving it to the front keeps the
    // block usable for the next submission.
    buf.as_mut_slice().copy_within(cnt..stage, 0);
    self.buf = Some(buf);
    Ok(())
  }
}

/// Stages into the pooled block of the buffered writer.
impl<D: FsDriver> StageSink for FileBufWriter<D> {
  fn free(&mut self) -> IoResult<usize> {
    // A live block always backs staged bytes; anything else means the block left
    // with a transfer that never returned. The lost bytes are dropped here, so
    // the loss is reported exactly once and the next call stages into a fresh
    // block instead of stalling on a buffer nobody owns any more.
    if self.buf.is_none() && self.fill > 0 {
      self.fill = 0;
      return Err(IoError::new(ErrorKind::BrokenPipe));
    }
    Ok(self.class.block_size() - self.fill)
  }

  fn stage(&mut self, src: &[u8]) -> IoResult<usize> {
    let class = self.class;
    let pool = &self.pool;
    // `free` has already dropped the bytes of a lost block, so a missing block
    // here always starts empty.
    let buf = self.buf.get_or_insert_with(|| pool.alloc(class));
    let cap = class.block_size();
    let take = (cap - self.fill).min(src.len());
    let end = self.fill + take;
    // SAFETY: the copy below only touches `self.fill..end`, and that range is
    // published by `set_len`, so the visible prefix stays initialized.
    let head = unsafe { buf.as_uninit()[self.fill..end].as_mut_ptr().cast::<u8>() };
    // SAFETY: `src` holds `take` readable bytes, and `head` starts `take`
    // writable bytes inside the block, which only this `&mut self` borrow can
    // reach, so the two ranges never overlap. The copy initializes exactly the
    // bytes in `self.fill..end`, the bytes below `self.fill` were initialized by
    // the previous copies, and `end` never exceeds the block capacity, so
    // publishing that length exposes only initialized bytes.
    unsafe {
      ptr::copy_nonoverlapping(src.as_ptr(), head, take);
      buf.set_len(end);
    }
    self.fill = end;
    Ok(take)
  }

  async fn flush_full(&mut self) -> IoResult<()> {
    debug_assert_eq!(self.fill, self.class.block_size());
    self.flush_block().await
  }
}

/// Reports the staging state without requiring the backend handle to be
/// printable.
impl<D: FsDriver> Debug for FileBufWriter<D> {
  fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
    f.debug_struct("FileBufWriter")
      .field("pos", &self.pos)
      .field("buffered_len", &self.fill)
      .finish()
  }
}
