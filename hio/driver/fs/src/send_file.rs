//! Zero-copy file-to-socket transfer and its pooled fallback.

use alloc::rc::Rc;

use hio_buf::{BufPool, SizeClass, Slice, WriteRentExt};
use hio_trait::{
  AsDriverFile, AsDriverSock, AsyncWriteRent, ErrorKind, FsDriver, IoError, IoResult,
  SendFileDriver,
};

use crate::{buf_io::retry_buf, error::FsError};

/// Largest range one fallback copy moves.
const COPY_CHUNK: u64 = SizeClass::K64.block_size() as u64;

/// Transfers `len` bytes of `file` from `off` to `sock` through the kernel.
///
/// Both halves must belong to the same driver, because a kernel send-file call
/// joins a descriptor and a socket handle that only that driver can name. A
/// backend whose kernel call moves less than asked resumes from the byte it
/// stopped at, and a backend that reports end of file ends the loop early.
///
/// # Errors
///
/// Returns [`FsError::DriverMismatch`] when the file and the socket come from
/// different drivers, and any driver failure beside the count of bytes already
/// transferred.
pub async fn send_file<D, F, S>(file: &F, sock: &S, off: u64, len: u64) -> IoResult<u64>
where
  D: SendFileDriver,
  F: AsDriverFile<D>,
  S: AsDriverSock<D>,
{
  if !Rc::ptr_eq(file.driver(), sock.driver()) {
    return Err(FsError::DriverMismatch.into());
  }
  let end = off
    .checked_add(len)
    .ok_or_else(|| IoError::new(ErrorKind::InvalidInput))?;
  let driver = file.driver().as_ref();
  let raw_file = file.driver_file();
  let raw_sock = sock.driver_sock();
  let mut done = 0u64;
  while off + done < end {
    let want = end - (off + done);
    let cnt = match driver
      .send_file_raw(raw_file, raw_sock, off + done, want)
      .await
    {
      Ok(cnt) => cnt,
      Err(err) if err.kind() == ErrorKind::Interrupted => continue,
      Err(err) => return Err(err),
    };
    if cnt == 0 {
      break;
    }
    done += cnt;
  }
  Ok(done)
}

/// Transfers exactly `len` bytes of `file` from `off` to `sock` through the kernel.
///
/// Reuses [`send_file`] so short writes and [`ErrorKind::Interrupted`] retries
/// continue from the last accepted byte. Unlike [`send_file`], reaching end of
/// file before all `len` bytes are moved fails explicitly with
/// [`ErrorKind::UnexpectedEof`] rather than returning a partial byte count.
///
/// # Errors
///
/// Returns [`FsError::DriverMismatch`] when the file and socket belong to
/// different drivers, [`ErrorKind::UnexpectedEof`] when the transfer stops
/// short of `len`, and any underlying driver failure unchanged.
pub async fn send_file_exact<D, F, S>(file: &F, sock: &S, off: u64, len: u64) -> IoResult<()>
where
  D: SendFileDriver,
  F: AsDriverFile<D>,
  S: AsDriverSock<D>,
{
  let done = send_file(file, sock, off, len).await?;
  if done < len {
    return Err(IoError::new(ErrorKind::UnexpectedEof));
  }
  Ok(())
}

/// Copies `len` bytes of `file` from `off` into `sock` through pooled blocks.
///
/// This is the portable path for a backend without a kernel send-file call, or
/// for a transport that only offers a sequential sink. One pooled block is
/// borrowed per chunk and released as soon as the sink accepted it, so no large
/// buffer stays alive between chunks.
///
/// # Errors
///
/// Returns the read or write failure unchanged, and
/// [`std::io::ErrorKind::InvalidInput`] when the pool cannot serve one chunk.
pub async fn send_file_fallback<D, F, S>(
  file: &F,
  sock: &mut S,
  off: u64,
  len: u64,
  pool: &BufPool,
) -> IoResult<u64>
where
  D: FsDriver,
  F: AsDriverFile<D>,
  S: AsyncWriteRent,
{
  let end = off
    .checked_add(len)
    .ok_or_else(|| IoError::new(ErrorKind::InvalidInput))?;
  let driver = file.driver().as_ref();
  let raw_file = file.driver_file();
  let mut done = 0u64;
  while off + done < end {
    let want = (end - (off + done)).min(COPY_CHUNK);
    // `want <= COPY_CHUNK`, so the count always fits in `usize`.
    let want = want as usize;
    let buf = pool
      .alloc_for(want)
      .ok_or_else(|| IoError::new(ErrorKind::InvalidInput))?;
    // A driver fills the whole capacity it is handed, so the writable span is
    // narrowed to the requested range before the read.
    let view = match Slice::new_mut(buf, 0, want) {
      Ok(view) => view,
      Err(err) => return Err(err.into()),
    };
    // An interrupted read accepted no byte, so the helper retries the same span
    // instead of returning the block to the pool and borrowing another one.
    let (res, view) = retry_buf(
      async |view| driver.file_read_at(raw_file, view, off + done).await,
      view,
    )
    .await;
    let cnt = match res {
      Ok(cnt) => cnt,
      Err(err) => return Err(err),
    };
    if cnt == 0 {
      break;
    }
    let (res, view) = sock.write_all(view).await;
    // The block returns to its pool as soon as it is dropped here.
    drop(view);
    res?;
    done += cnt as u64;
  }
  Ok(done)
}
