//! Managed window copy helpers layered on the stream combinators.

use core::ptr::copy_nonoverlapping;

use hio_trait::{AsyncReadManaged, AsyncWriteRent, ErrorKind, IoBufMut, IoError, IoResult};

use super::WriteRentExt;
use crate::{BufPool, LocalBufMut, SizeClass};

/// Largest chunk one managed window is copied through.
const COPY_CHUNK_MAX: usize = SizeClass::K64.block_size();

/// Copies every read window of `reader` into `writer`.
///
/// One [`LocalBufMut`] stage is allocated on the first window and reused for
/// the whole transfer. It starts at the first window size instead of the full
/// 64 KiB clamp and is upgraded only when a later window is larger. The window
/// prefix is copied into the stage and retired through
/// [`AsyncReadManaged::consume`] before the write is submitted, so the write
/// never borrows the reader's ring and a cancelled future never reads a
/// retired window.
///
/// # Errors
///
/// Returns the transport failure of either side, or a stage allocation error.
/// The byte count is the number of bytes accepted by `writer`.
pub async fn copy_managed<R, W>(reader: &mut R, writer: &mut W) -> IoResult<u64>
where
  R: AsyncReadManaged,
  W: AsyncWriteRent,
{
  copy_managed_with(reader, writer, |want| {
    LocalBufMut::try_with_cap(want).map_err(IoError::from)
  })
  .await
}

/// Copies every read window of `reader` into `writer` through `pool`.
///
/// One [`crate::PooledBuf`] is borrowed on the first window and reused for the whole
/// transfer. It starts at the smallest size class that holds the window and is
/// upgraded at most to [`SizeClass::K64`] when a later window is larger. A
/// cancelled or failed call drops the buffer, which returns its block to the
/// pool immediately.
///
/// # Errors
///
/// Returns the transport failure of either side, or [`ErrorKind::InvalidInput`]
/// when a window cannot be served by any size class.
pub async fn copy_managed_pooled<R, W>(
  reader: &mut R,
  writer: &mut W,
  pool: &BufPool,
) -> IoResult<u64>
where
  R: AsyncReadManaged,
  W: AsyncWriteRent,
{
  copy_managed_with(reader, writer, |want| {
    pool
      .alloc_for(want)
      .ok_or_else(|| IoError::new(ErrorKind::InvalidInput))
  })
  .await
}

/// Copies every read window through one reusable stage supplied by `acquire`.
///
/// The stage is retained across windows and replaced only when it cannot hold
/// the next chunk, so a transfer pays at most one allocation per growth step.
async fn copy_managed_with<R, W, S>(
  reader: &mut R,
  writer: &mut W,
  mut acquire: impl FnMut(usize) -> IoResult<S>,
) -> IoResult<u64>
where
  R: AsyncReadManaged,
  W: AsyncWriteRent,
  S: IoBufMut,
{
  let mut stage_slot: Option<S> = None;
  let mut total = 0u64;
  loop {
    let win = reader.fill_buf().await?;
    if win.is_empty() {
      return Ok(total);
    }
    let chunk_len = win.len().min(COPY_CHUNK_MAX);
    // Reject an overflow before touching the window, so a failed count never
    // consumes bytes the caller could not account for.
    let next_total = total
      .checked_add(chunk_len as u64)
      .ok_or_else(|| IoError::new(ErrorKind::InvalidData))?;
    let mut stage = match stage_slot.take() {
      Some(stage) if stage.buf_cap() >= chunk_len => stage,
      _ => acquire(chunk_len)?,
    };
    // SAFETY: the copy below initializes exactly `0..chunk_len` and `set_len`
    // publishes that same range, so the visible prefix stays initialized.
    let head = unsafe { stage.as_uninit().as_mut_ptr().cast::<u8>() };
    // SAFETY: the stage holds at least `chunk_len` writable bytes at its base
    // and the window holds `chunk_len` readable bytes in a separate allocation,
    // so the ranges never overlap.
    unsafe { copy_nonoverlapping(win.as_ptr(), head, chunk_len) };
    // SAFETY: the copy initialized exactly the first `chunk_len` bytes of the
    // stage, and `chunk_len` never exceeds its capacity.
    unsafe { stage.set_len(chunk_len) };
    reader.consume(chunk_len);
    let (res, stage) = writer.write_all(stage).await;
    stage_slot = Some(stage);
    res?;
    total = next_total;
  }
}
