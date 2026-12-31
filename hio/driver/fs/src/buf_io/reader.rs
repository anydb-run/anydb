//! Sequential reader that borrows one pooled block at a time.

use alloc::rc::Rc;
use core::fmt::{Debug, Formatter, Result as FmtResult};

use hio_buf::{BufPool, PooledBuf, SizeClass};
use hio_trait::{ErrorKind, FsDriver, IoError, IoResult};

use super::retry_buf;
use crate::file::File;

/// Sequential reader that borrows one pooled block at a time.
///
/// The block is taken from [`BufPool`] on the first read that needs bytes and
/// released as soon as its last byte is consumed, so an idle handle holds no
/// buffer. [`FileBufReader::release_idle`] returns a live window to its pool as
/// well; the bytes it held are read again when the caller resumes.
pub struct FileBufReader<D: FsDriver> {
  /// File the bytes are read from.
  file: File<D>,
  /// Pool the blocks are borrowed from.
  pool: Rc<BufPool>,
  /// Size class of the borrowed block.
  class: SizeClass,
  /// Block holding the current window, if one is live.
  buf: Option<PooledBuf>,
  /// Bytes of the window already handed out.
  pos: usize,
  /// File offset just past the window.
  off: u64,
  /// Whether the file reported end of input.
  eof: bool,
}

impl<D: FsDriver> FileBufReader<D> {
  /// Reads `file` through 64KB blocks of `pool`.
  #[inline]
  pub fn new(file: File<D>, pool: Rc<BufPool>) -> Self {
    Self::with_class(file, pool, SizeClass::K64)
  }

  /// Reads `file` through blocks of `class`.
  pub fn with_class(file: File<D>, pool: Rc<BufPool>, class: SizeClass) -> Self {
    Self {
      file,
      pool,
      class,
      buf: None,
      pos: 0,
      off: 0,
      eof: false,
    }
  }

  /// Wrapped file.
  #[inline]
  pub fn file(&self) -> &File<D> {
    &self.file
  }

  /// Bytes already returned by [`FileBufReader::read`].
  #[inline]
  pub fn pos(&self) -> u64 {
    let pending = self.buf.as_ref().map_or(0, |buf| buf.len() - self.pos);
    self.off - pending as u64
  }

  /// Whether the file reported end of input.
  #[inline]
  pub fn is_eof(&self) -> bool {
    self.eof
  }

  /// Borrows the bytes that are ready without consuming them.
  ///
  /// An empty window reports end of input. The window holds exactly the bytes one
  /// read produced, so a short read yields a short window instead of an error.
  ///
  /// # Errors
  ///
  /// Returns the read failure unchanged.
  pub async fn fill_buf(&mut self) -> IoResult<&[u8]> {
    if self.buf.as_ref().is_some_and(|buf| self.pos < buf.len()) {
      return Ok(self.window());
    }
    // A drained block goes back to its pool before another one is taken.
    self.buf = None;
    self.pos = 0;
    if self.eof {
      return Ok(&[]);
    }
    let buf = self.pool.alloc(self.class);
    // An interrupted read accepted no byte, so the helper retries the same block
    // instead of returning it to the pool and borrowing another one.
    let (res, back) = retry_buf(async |buf| self.file.read_at(buf, self.off).await, buf).await;
    let cnt = res?;
    if cnt == 0 {
      self.eof = true;
      return Ok(&[]);
    }
    // A short read is a legal completion, so the window is the delivered prefix
    // instead of the whole block. The driver publishes the delivered prefix as
    // the buffer's visible length, so trimming to the count never grows it.
    let mut buf = back;
    buf.truncate(cnt);
    self.off += cnt as u64;
    self.buf = Some(buf);
    Ok(self.window())
  }

  /// Retires `amt` bytes from the front of the last window.
  ///
  /// A window that is fully retired releases its block immediately.
  pub fn consume(&mut self, amt: usize) {
    let len = self.buf.as_ref().map_or(0, PooledBuf::len);
    self.pos = self.pos.saturating_add(amt).min(len);
    if self.pos >= len {
      self.buf = None;
      self.pos = 0;
    }
  }

  /// Copies ready bytes into `dst`, returning how many were produced.
  ///
  /// # Errors
  ///
  /// Returns the read failure unchanged.
  pub async fn read(&mut self, dst: &mut [u8]) -> IoResult<usize> {
    if dst.is_empty() {
      return Ok(0);
    }
    let take = {
      let window = self.fill_buf().await?;
      let take = window.len().min(dst.len());
      dst[..take].copy_from_slice(&window[..take]);
      take
    };
    self.consume(take);
    Ok(take)
  }

  /// Fills `dst` completely.
  ///
  /// # Errors
  ///
  /// Returns [`std::io::ErrorKind::UnexpectedEof`] when the file ends first, and the
  /// read failure unchanged.
  pub async fn read_exact(&mut self, dst: &mut [u8]) -> IoResult<()> {
    let mut filled = 0usize;
    while filled < dst.len() {
      let cnt = self.read(&mut dst[filled..]).await?;
      if cnt == 0 {
        return Err(IoError::from(ErrorKind::UnexpectedEof));
      }
      filled += cnt;
    }
    Ok(())
  }

  /// Returns the window to its pool, including the bytes not handed out yet.
  ///
  /// The file offset is rewound by those bytes, so the next read produces them
  /// again; nothing is lost and an idle handle holds no block.
  #[inline]
  pub fn release_idle(&mut self) {
    if let Some(buf) = self.buf.take() {
      let unread = buf.len() - self.pos;
      self.off -= unread as u64;
      self.pos = 0;
    }
  }

  /// Releases the block and closes the file.
  ///
  /// # Errors
  ///
  /// Returns the close failure unchanged.
  pub async fn close(mut self) -> IoResult<()> {
    self.buf = None;
    self.file.close().await
  }

  /// Bytes of the current window that were not handed out yet.
  #[inline]
  fn window(&self) -> &[u8] {
    match self.buf.as_ref() {
      Some(buf) => {
        debug_assert!(self.pos <= buf.len());
        &buf.as_slice()[self.pos..]
      }
      None => &[],
    }
  }
}

/// Reports the window state without requiring the backend handle to be
/// printable.
impl<D: FsDriver> Debug for FileBufReader<D> {
  fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
    f.debug_struct("FileBufReader")
      .field("pos", &self.pos())
      .field("eof", &self.eof)
      .finish()
  }
}
