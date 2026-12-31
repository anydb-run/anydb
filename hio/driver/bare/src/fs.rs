//! File-system driver over the block completion ring.
//!
//! A path descriptor keeps the caller's [`hio_trait::PathView`] alive inside the
//! future, so the bytes the device reads cannot be freed before the completion.
//! Metadata operations hand the device the slot result buffer; the driver copies
//! it back only after a success completion.

use alloc::{boxed::Box, vec::Vec};
use core::{
  any::Any,
  future::Future,
  mem::{align_of, size_of},
};

use hio_trait::{
  Advise, BufResult, DirEntry, FileStat, FsDriver, IoBuf, IoBufMut, IoResult, OpenOpt, PathView,
  SyncMode,
};

use crate::{
  driver::{BARE_OUT_ALIGN, BARE_OUT_BYTE, BareDriver, BareQueue, BareReq},
  error::{BareError, decode_status, device_err},
  future::{BareDecodeFuture, BareOutFuture, BareReadFuture, BareWriteFuture},
  op,
};

/// Open file handle owned by the driver.
///
/// Closing consumes the value, so a later use cannot reach a released handle.
#[derive(Debug, PartialEq, Eq)]
pub struct BareFile {
  pub(crate) id: u64,
}

const _: () = assert!(size_of::<FileStat>() <= BARE_OUT_BYTE);
const _: () = assert!(align_of::<FileStat>() <= BARE_OUT_ALIGN);

/// Decodes the handle returned by an open completion.
fn decode_file(res: i32, _flag: u32) -> IoResult<BareFile> {
  if res < 0 {
    Err(device_err(res))
  } else {
    Ok(BareFile { id: res as u64 })
  }
}

/// Owned heap copy of one path handed to the board.
///
/// The bytes must outlive the caller's `PathView`, because a dropped future may
/// leave the descriptor with the device. `Box<[u8]>` keeps the heap address
/// fixed when the owner moves, so an already exposed descriptor address stays
/// valid.
struct BarePath(Box<[u8]>);

impl BarePath {
  fn new(path: PathView<'_>) -> IoResult<Self> {
    let Ok(len) = u32::try_from(path.len()) else {
      return Err(BareError::FieldOverflow.into());
    };
    let buf = path.as_bytes().to_vec().into_boxed_slice();
    debug_assert_eq!(buf.len(), len as usize);
    Ok(Self(buf))
  }

  /// Address of the first copied byte.
  #[inline]
  fn addr(&self) -> u64 {
    self.0.as_ptr() as u64
  }

  /// Copied byte count, already checked against the descriptor field.
  #[inline]
  fn len(&self) -> u32 {
    self.0.len() as u32
  }
}

/// Owner token that keeps one path alive inside a future or orphan slot.
type PathPayload = Option<Box<dyn Any>>;

/// Packs [`OpenOpt`] into the descriptor bit word.
fn open_flag(opt: &OpenOpt) -> IoResult<u16> {
  opt.validate()?;
  let mut flag = 0u16;
  if opt.read {
    flag |= op::OPEN_READ;
  }
  if opt.write {
    flag |= op::OPEN_WRITE;
  }
  if opt.create {
    flag |= op::OPEN_CREATE;
  }
  if opt.create_new {
    flag |= op::OPEN_CREATE_NEW;
  }
  if opt.truncate {
    flag |= op::OPEN_TRUNCATE;
  }
  if opt.append {
    flag |= op::OPEN_APPEND;
  }
  if opt.direct {
    flag |= op::OPEN_DIRECT;
  }
  if opt.no_cache {
    flag |= op::OPEN_NO_CACHE;
  }
  Ok(flag)
}

/// Maps a durability level to its descriptor selector.
fn sync_flag(mode: SyncMode) -> u16 {
  match mode {
    SyncMode::Data => op::SYNC_DATA,
    SyncMode::Barrier => op::SYNC_BARRIER,
    SyncMode::Full => op::SYNC_FULL,
  }
}

/// Maps an access advice to its descriptor selector.
fn advise_flag(mode: Advise) -> u16 {
  match mode {
    Advise::DontNeed => op::ADVISE_DONT_NEED,
    Advise::Sequential => op::ADVISE_SEQUENTIAL,
    Advise::Random => op::ADVISE_RANDOM,
  }
}

impl BareDriver {
  /// Runs one path-only status operation over an owned copy of `path`.
  async fn path_status(&self, op_code: u16, path: PathView<'_>) -> IoResult<()> {
    let owned = BarePath::new(path)?;
    let req = BareReq {
      op: op_code,
      addr: owned.addr(),
      len: owned.len(),
      ..BareReq::default()
    };
    let payload: PathPayload = Some(Box::new(owned));
    BareDecodeFuture::new(self, BareQueue::Blk, req, decode_status, payload).await
  }
}

impl FsDriver for BareDriver {
  type File = BareFile;

  async fn file_open(&self, path: PathView<'_>, opt: OpenOpt) -> IoResult<Self::File> {
    let owned = BarePath::new(path)?;
    let req = BareReq {
      op: op::FILE_OPEN,
      flag: open_flag(&opt)?,
      addr: owned.addr(),
      len: owned.len(),
      arg0: u64::from(opt.mode),
      ..BareReq::default()
    };
    let payload: PathPayload = Some(Box::new(owned));
    BareDecodeFuture::new(self, BareQueue::Blk, req, decode_file, payload).await
  }

  fn file_read_at<'a, B: IoBufMut>(
    &'a self,
    file: &'a Self::File,
    buf: B,
    off: u64,
  ) -> impl Future<Output = BufResult<usize, B>> + use<'a, B> {
    let req = BareReq {
      op: op::FILE_READ,
      handle: file.id,
      off,
      ..BareReq::default()
    };
    BareReadFuture::new(self, req, buf)
  }

  fn file_write_at<'a, B: IoBuf>(
    &'a self,
    file: &'a Self::File,
    buf: B,
    off: u64,
  ) -> impl Future<Output = BufResult<usize, B>> + use<'a, B> {
    let req = BareReq {
      op: op::FILE_WRITE,
      handle: file.id,
      off,
      ..BareReq::default()
    };
    BareWriteFuture::new(self, req, buf)
  }

  async fn file_sync(&self, file: &Self::File, mode: SyncMode) -> IoResult<()> {
    let req = BareReq {
      op: op::FILE_SYNC,
      flag: sync_flag(mode),
      handle: file.id,
      ..BareReq::default()
    };
    BareDecodeFuture::new(self, BareQueue::Blk, req, decode_status, None).await
  }

  async fn file_set_len(&self, file: &Self::File, len: u64) -> IoResult<()> {
    let req = BareReq {
      op: op::FILE_SET_LEN,
      handle: file.id,
      arg0: len,
      ..BareReq::default()
    };
    BareDecodeFuture::new(self, BareQueue::Blk, req, decode_status, None).await
  }

  async fn file_alloc(&self, file: &Self::File, off: u64, len: u64) -> IoResult<()> {
    let req = BareReq {
      op: op::FILE_ALLOC,
      handle: file.id,
      off,
      arg0: len,
      ..BareReq::default()
    };
    BareDecodeFuture::new(self, BareQueue::Blk, req, decode_status, None).await
  }

  async fn file_advise(&self, file: &Self::File, off: u64, len: u64, mode: Advise) -> IoResult<()> {
    let req = BareReq {
      op: op::FILE_ADVISE,
      flag: advise_flag(mode),
      handle: file.id,
      off,
      arg0: len,
      ..BareReq::default()
    };
    BareDecodeFuture::new(self, BareQueue::Blk, req, decode_status, None).await
  }

  async fn file_stat(&self, file: &Self::File) -> IoResult<FileStat> {
    let req = BareReq {
      op: op::FILE_STAT,
      handle: file.id,
      out_len: size_of::<FileStat>() as u32,
      ..BareReq::default()
    };
    BareOutFuture::<FileStat>::new(self, BareQueue::Blk, req, None).await
  }

  async fn file_close(&self, file: Self::File) -> IoResult<()> {
    let req = BareReq {
      op: op::FILE_CLOSE,
      handle: file.id,
      ..BareReq::default()
    };
    BareDecodeFuture::new(self, BareQueue::Blk, req, decode_status, None).await
  }

  /// Queues a fire-and-forget close for a handle no wrapper will await.
  ///
  /// The control descriptor owns no completion slot, so this is safe to call
  /// from a destructor and cannot fail on a full slot table.
  fn file_drop(&self, file: Self::File) {
    let req = BareReq {
      op: op::FILE_CLOSE,
      handle: file.id,
      ..BareReq::default()
    };
    self.submit_ctrl(BareQueue::Blk, req);
  }

  async fn fs_stat(&self, path: PathView<'_>) -> IoResult<FileStat> {
    let owned = BarePath::new(path)?;
    let req = BareReq {
      op: op::PATH_STAT,
      addr: owned.addr(),
      len: owned.len(),
      out_len: size_of::<FileStat>() as u32,
      ..BareReq::default()
    };
    let payload: PathPayload = Some(Box::new(owned));
    BareOutFuture::<FileStat>::new(self, BareQueue::Blk, req, payload).await
  }

  async fn fs_mkdir(&self, path: PathView<'_>) -> IoResult<()> {
    self.path_status(op::PATH_MKDIR, path).await
  }

  async fn fs_mkdir_all(&self, path: PathView<'_>) -> IoResult<()> {
    self.path_status(op::PATH_MKDIR_ALL, path).await
  }

  async fn fs_unlink(&self, path: PathView<'_>) -> IoResult<()> {
    self.path_status(op::PATH_UNLINK, path).await
  }

  async fn fs_rmdir(&self, path: PathView<'_>) -> IoResult<()> {
    self.path_status(op::PATH_RMDIR, path).await
  }

  async fn fs_rename(&self, src: PathView<'_>, dst: PathView<'_>) -> IoResult<()> {
    let src = BarePath::new(src)?;
    let dst = BarePath::new(dst)?;
    let req = BareReq {
      op: op::PATH_RENAME,
      addr: src.addr(),
      len: src.len(),
      arg0: dst.addr(),
      arg1: u64::from(dst.len()),
      ..BareReq::default()
    };
    // One payload owns both copies, so the destination stays alive exactly as
    // long as the source does.
    let payload: PathPayload = Some(Box::new((src, dst)));
    BareDecodeFuture::new(self, BareQueue::Blk, req, decode_status, payload).await
  }

  async fn fs_sync_dir(&self, path: PathView<'_>) -> IoResult<()> {
    self.path_status(op::PATH_SYNC_DIR, path).await
  }

  async fn fs_read_dir(&self, path: PathView<'_>) -> IoResult<Vec<DirEntry>> {
    let _ = path;
    // Directory records carry variable length names, so the fixed descriptor
    // ABI cannot express them; a board that supports enumeration extends the
    // op table with its own record format.
    Err(BareError::Unsupported.into())
  }
}
