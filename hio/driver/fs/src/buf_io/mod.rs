//! Sector-aligned direct writer and pooled buffered streams.
//!
//! The direct writer and the two pooled streams share the interruptible-transfer
//! retry and the staging loop, so those live here while each writer keeps its own
//! buffer strategy in a child module.

mod direct;
mod reader;
mod writer;

pub use direct::{DirectBufWriter, FlushMode};
use hio_trait::{ErrorKind, IoResult};
pub use reader::FileBufReader;
pub use writer::FileBufWriter;

/// Retries a completion that hands its buffer back while the kernel reports an
/// interruption.
///
/// An interrupted transfer accepted no byte, so the buffer comes back and the
/// same call is issued again without a new allocation.
pub(crate) async fn retry_buf<T, B, F>(mut op: F, buf: B) -> (IoResult<T>, B)
where
  F: AsyncFnMut(B) -> (IoResult<T>, B),
{
  let mut buf = buf;
  loop {
    let (res, back) = op(buf).await;
    match res {
      Err(err) if err.kind() == ErrorKind::Interrupted => buf = back,
      res => return (res, back),
    }
  }
}

/// Retries an interruptible completion that moves no buffer.
pub(crate) async fn retry_interrupted<F>(mut op: F) -> IoResult<()>
where
  F: AsyncFnMut() -> IoResult<()>,
{
  loop {
    match op().await {
      Err(err) if err.kind() == ErrorKind::Interrupted => {}
      res => return res,
    }
  }
}

/// Staging sink that turns a stream of slices into whole-buffer transfers.
///
/// Both writers stage bytes into a buffer and hand every full buffer to the
/// file, so the loop that walks the caller's slices lives in [`write_staged`]
/// and a writer only supplies the staging medium.
trait StageSink {
  /// Bytes accepted before the next flush, or the error of a lost buffer.
  ///
  /// A sink that can recover reports a lost buffer exactly once, dropping the
  /// bytes that went with it, so the next call stages into a fresh buffer.
  fn free(&mut self) -> IoResult<usize>;

  /// Copies at most [`Self::free`] bytes from the front of `src` and returns
  /// how many were staged.
  fn stage(&mut self, src: &[u8]) -> IoResult<usize>;

  /// Commits a full staging buffer.
  async fn flush_full(&mut self) -> IoResult<()>;
}

/// Copies `data` through a staging sink, committing every full buffer.
async fn write_staged<S: StageSink>(sink: &mut S, data: &[u8]) -> IoResult<()> {
  let mut rest = data;
  while !rest.is_empty() {
    // A full buffer left pending by a failed or cancelled transfer is committed
    // before new bytes are staged, so the writer never stalls on it.
    if sink.free()? == 0 {
      sink.flush_full().await?;
    }
    let take = sink.stage(rest)?;
    rest = &rest[take..];
    if sink.free()? == 0 {
      sink.flush_full().await?;
    }
  }
  Ok(())
}
