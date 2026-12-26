//! Reusable read-session locators and pinned direct-transfer descriptors.

use core::fmt::{Debug, Formatter, Result as FmtResult};
use std::{
  any::Any,
  fs::File,
  io::{Error as IoError, ErrorKind as IoErrorKind, Result as IoResult},
  rc::Rc,
};

use crate::{
  checksum::Checksum,
  types::{CodecKind, ObjKey, ObjMeta, VolKind},
};

/// Reusable read session pinning resolved object placement/catalog state across range reads.
#[derive(Clone)]
pub struct ObjReadSession {
  key: ObjKey,
  meta: Option<ObjMeta>,
  locator: Option<Rc<[u8]>>,
}

impl Debug for ObjReadSession {
  fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
    f.debug_struct("ObjReadSession")
      .field("key", &self.key)
      .field("meta", &self.meta)
      .field("has_locator", &self.locator.is_some())
      .finish()
  }
}

impl ObjReadSession {
  /// Creates a fallback session carrying only the target key without cached placement bytes.
  #[inline]
  pub fn fallback(key: ObjKey) -> Self {
    Self {
      key,
      meta: None,
      locator: None,
    }
  }

  /// Creates a populated read session bound to authoritative metadata and opaque locator bytes.
  #[inline]
  pub fn with_locator(key: ObjKey, meta: ObjMeta, locator: Rc<[u8]>) -> Self {
    Self {
      key,
      meta: Some(meta),
      locator: Some(locator),
    }
  }

  /// Borrows the object key bound to this read session.
  #[inline]
  pub fn key(&self) -> &ObjKey {
    &self.key
  }

  /// Borrows the cached object metadata resolved when opening this session, if available.
  #[inline]
  pub fn meta(&self) -> Option<&ObjMeta> {
    self.meta.as_ref()
  }

  /// Borrows the opaque resolved locator bytes attached by the backing store, if any.
  #[inline]
  pub fn locator_bytes(&self) -> Option<&[u8]> {
    self.locator.as_deref()
  }
}

type StdFileCloner = Rc<dyn Fn(&dyn Any) -> IoResult<File>>;

/// Opaque pinned open file handle returned by direct-transfer probes (`Rc<hio::fs::File>` in `obj/disk`).
#[derive(Clone)]
pub struct PinnedDirectFile {
  handle: Rc<dyn Any>,
  std_cloner: Option<StdFileCloner>,
}

impl Debug for PinnedDirectFile {
  fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
    f.write_str("PinnedDirectFile(<pinned>)")
  }
}

impl PinnedDirectFile {
  /// Wraps a concrete reference-counted file handle (`Rc<File>`).
  #[inline]
  pub fn new<T: 'static>(handle: Rc<T>) -> Self {
    Self {
      handle,
      std_cloner: None,
    }
  }

  /// Wraps a concrete handle together with a safe [`std::fs::File`] cloner for `sendfile` paths.
  #[inline]
  pub fn with_std_cloner<T, F>(handle: Rc<T>, cloner: F) -> Self
  where
    T: 'static,
    F: Fn(&T) -> IoResult<File> + 'static,
  {
    Self {
      handle,
      std_cloner: Some(Rc::new(move |any| {
        let Some(typed) = any.downcast_ref::<T>() else {
          return Err(IoError::new(
            IoErrorKind::InvalidInput,
            "pinned direct file handle type mismatch",
          ));
        };
        cloner(typed)
      })),
    }
  }

  /// Borrows the concrete underlying file handle when it matches type `T`.
  #[inline]
  pub fn downcast_ref<T: 'static>(&self) -> Option<&T> {
    (*self.handle).downcast_ref::<T>()
  }

  /// Attempts to produce a cloned standard [`File`] handle usable by zero-copy HTTP response writers.
  pub fn try_clone_std_file(&self) -> Option<IoResult<File>> {
    if let Some(cloner) = &self.std_cloner {
      return Some(cloner(&*self.handle));
    }
    if let Some(file) = self.downcast_ref::<File>() {
      return Some(file.try_clone());
    }
    if let Some(file) = self.downcast_ref::<Rc<File>>() {
      return Some(file.try_clone());
    }
    None
  }
}

/// Block-level bitrot CRC32C trailer span associated with a direct-transfer raw range.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BitrotSpanMeta {
  /// Byte offset within the backing segment file where the bitrot CRC32C trailer table begins.
  pub trailer_file_off: u64,
  /// Byte offset within the backing segment file where payload block 0 starts.
  pub payload_file_off: u64,
  /// Total raw byte length of the object.
  pub obj_size_byte: u64,
  /// Fixed bitrot block size in bytes.
  pub block_bytes: u32,
  /// Zero-based first bitrot block index covering the requested range.
  pub first_blk: u32,
  /// Zero-based inclusive last bitrot block index covering the requested range.
  pub last_blk: u32,
}

/// Reason a streaming object transfer falls back to [`crate::store::ObjStreamStore::get_stream`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DirectBypassReason {
  /// Requested range is empty (`len == 0`).
  EmptyRange,
  /// Payload is stored compressed and requires codec decompression.
  CompressedCodec(CodecKind),
  /// Underlying volume backend has no per-segment filesystem file handle.
  NonFileBackedVolume(VolKind),
  /// Payload span straddles two backing segment files.
  MultiSegmentSpan,
  /// Object is erasure-coded, multi-chunk, or stored inline rather than single-drive `1+0 Raw`.
  NotSingleRawDrive,
  /// Store implementation does not support kernel direct file transfer.
  Unsupported,
}

/// Outcome returned by [`crate::store::ObjStreamStore::probe_direct_transfer`].
#[derive(Debug, Clone)]
pub enum DirectTransferProbe {
  /// Contiguous uncompressed payload span pinned to an open segment file handle.
  Direct {
    /// Pinned open segment file handle.
    file: PinnedDirectFile,
    /// Exact byte offset within `file`.
    file_offset: u64,
    /// Exact byte length to transfer.
    len: u64,
    /// Whole-object checksum stored in metadata.
    checksum: Checksum,
    /// Bitrot block-CRC trailer span when the frame carries per-block CRCs.
    bitrot: Option<BitrotSpanMeta>,
  },
  /// Direct file transfer bypassed; caller must fall back to `ObjStreamStore::get_stream`.
  StreamTransform {
    /// Reason direct transfer could not be used.
    reason: DirectBypassReason,
    /// Logical byte length of the resolved range.
    len: u64,
    /// Whole-object checksum stored in metadata.
    checksum: Checksum,
  },
}
