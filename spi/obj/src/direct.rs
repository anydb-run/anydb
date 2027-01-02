//! Reusable read-session locators and pinned direct-transfer descriptors.

use core::fmt::{Debug, Formatter, Result as FmtResult};
use std::rc::Rc;

use crate::{
  checksum::Checksum,
  types::{CodecKind, ObjKey, VolKind},
};

/// Reusable read session pinning resolved object placement/catalog state across range reads.
pub struct ObjReadSession {
  key: ObjKey,
  locator: Option<Vec<u8>>,
}

impl Debug for ObjReadSession {
  fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
    f.debug_struct("ObjReadSession")
      .field("key", &self.key)
      .field("has_locator", &self.locator.is_some())
      .finish()
  }
}

impl ObjReadSession {
  /// Creates a fallback session carrying only the target key without cached placement bytes.
  #[inline]
  pub fn fallback(key: ObjKey) -> Self {
    Self { key, locator: None }
  }

  /// Creates a populated read session bound to opaque locator bytes.
  #[inline]
  pub fn with_locator(key: ObjKey, locator: Vec<u8>) -> Self {
    Self {
      key,
      locator: Some(locator),
    }
  }

  /// Borrows the object key bound to this read session.
  #[inline]
  pub fn key(&self) -> &ObjKey {
    &self.key
  }

  /// Borrows the opaque resolved locator bytes attached by the backing store, if any.
  #[inline]
  pub fn locator_bytes(&self) -> Option<&[u8]> {
    self.locator.as_deref()
  }
}

/// Outcome of duplicating a pinned direct-transfer source for a zero-copy writer.
#[derive(Debug, Clone)]
pub enum PinnedClone<F> {
  /// A freshly duplicated handle.
  Duplicated(F),
  /// The pinned source exposes no duplicateable handle; callers fall back to streaming.
  Unsupported,
  /// Duplication failed; callers fall back to streaming.
  Failed(Box<str>),
}

/// Contract a pinned handle fulfils for a zero-copy writer.
///
/// The object layer pins its own handle type and implements this trait to
/// produce a fresh duplicate on demand. The SPI therefore stores no
/// concrete file handle type, no boxed closure, and no dynamic trait object.
pub trait PinnedSource {
  /// Concrete duplicate handle produced on demand by [`Self::clone_pinned`].
  type Duplicate;

  /// Creates a fresh duplicate of the pinned handle.
  fn clone_pinned(&self) -> PinnedClone<Self::Duplicate>;
}

/// Pinned source used by stores that never expose a direct-transfer handle.
#[derive(Debug, Clone, Copy, Default)]
pub struct UnsupportedPinned;

impl PinnedSource for UnsupportedPinned {
  type Duplicate = ();

  #[inline]
  fn clone_pinned(&self) -> PinnedClone<Self::Duplicate> {
    PinnedClone::Unsupported
  }
}

/// Pinned open source returned by direct-transfer probes with a statically typed RAII guard.
///
/// A probe keeps the backing source and any attached guard `G` pinned for as
/// long as a response writer holds the value. Duplication and guard retention
/// dispatch statically without `Rc<dyn Any>`.
pub struct PinnedDirectFile<S: PinnedSource, G = ()> {
  source: Rc<S>,
  guard: G,
}

impl<S: PinnedSource, G: Clone> Clone for PinnedDirectFile<S, G> {
  #[inline]
  fn clone(&self) -> Self {
    Self {
      source: Rc::clone(&self.source),
      guard: self.guard.clone(),
    }
  }
}

impl<S: PinnedSource, G> Debug for PinnedDirectFile<S, G> {
  fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
    f.write_str("PinnedDirectFile(<pinned>)")
  }
}

impl<S: PinnedSource> PinnedDirectFile<S, ()> {
  /// Pins `source`, which implements [`PinnedSource`] for zero-copy writers.
  #[inline]
  pub fn new(source: Rc<S>) -> Self {
    Self { source, guard: () }
  }

  /// Attaches a statically typed RAII guard kept alive until all clones of this handle drop.
  #[inline]
  pub fn with_guard<G>(self, guard: G) -> PinnedDirectFile<S, Rc<G>> {
    PinnedDirectFile {
      source: self.source,
      guard: Rc::new(guard),
    }
  }
}

impl<S: PinnedSource, G> PinnedDirectFile<S, G> {
  /// Attaches an additional statically typed RAII guard alongside the existing guard.
  #[inline]
  pub fn attach_guard<NG>(self, guard: NG) -> PinnedDirectFile<S, (G, Rc<NG>)> {
    PinnedDirectFile {
      source: self.source,
      guard: (self.guard, Rc::new(guard)),
    }
  }

  /// Duplicates the pinned handle through its statically typed source.
  #[inline]
  pub fn clone_pinned(&self) -> PinnedClone<S::Duplicate> {
    self.source.clone_pinned()
  }
}

impl<S: PinnedSource, G> PinnedSource for PinnedDirectFile<S, G> {
  type Duplicate = S::Duplicate;

  #[inline]
  fn clone_pinned(&self) -> PinnedClone<Self::Duplicate> {
    self.source.clone_pinned()
  }
}

/// Statically typed RAII guard wrapper pairing any [`PinnedSource`] with a shared guard `G`.
pub struct GuardedPinnedSource<P: PinnedSource, G> {
  inner: P,
  _guard: Rc<G>,
}

impl<P: PinnedSource + Clone, G> Clone for GuardedPinnedSource<P, G> {
  #[inline]
  fn clone(&self) -> Self {
    Self {
      inner: self.inner.clone(),
      _guard: Rc::clone(&self._guard),
    }
  }
}

impl<P: PinnedSource, G> Debug for GuardedPinnedSource<P, G> {
  fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
    f.write_str("GuardedPinnedSource(<pinned>)")
  }
}

impl<P: PinnedSource, G> GuardedPinnedSource<P, G> {
  /// Wraps `inner` together with a statically typed guard retained until the last clone drops.
  #[inline]
  pub fn new(inner: P, guard: G) -> Self {
    Self {
      inner,
      _guard: Rc::new(guard),
    }
  }

  /// Duplicates the wrapped pinned handle while retaining the shared guard on this wrapper.
  #[inline]
  pub fn clone_pinned(&self) -> PinnedClone<P::Duplicate> {
    self.inner.clone_pinned()
  }
}

impl<P: PinnedSource, G> PinnedSource for GuardedPinnedSource<P, G> {
  type Duplicate = P::Duplicate;

  #[inline]
  fn clone_pinned(&self) -> PinnedClone<Self::Duplicate> {
    self.inner.clone_pinned()
  }
}

/// Pinned direct-transfer file handle paired with its byte offset inside that file.
pub type PinnedFileSpan<F, G = ()> = (PinnedDirectFile<F, G>, u64);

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
pub enum DirectTransferProbe<F: PinnedSource = UnsupportedPinned> {
  /// Contiguous uncompressed payload span pinned to an open segment file handle.
  Direct {
    /// Pinned open segment file handle.
    file: F,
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

impl<F: PinnedSource> DirectTransferProbe<F> {
  /// Transforms the pinned handle type while preserving probe metadata or stream fallback state.
  pub fn map_pinned<U: PinnedSource>(self, map: impl FnOnce(F) -> U) -> DirectTransferProbe<U> {
    match self {
      Self::Direct {
        file,
        file_offset,
        len,
        checksum,
        bitrot,
      } => DirectTransferProbe::Direct {
        file: map(file),
        file_offset,
        len,
        checksum,
        bitrot,
      },
      Self::StreamTransform {
        reason,
        len,
        checksum,
      } => DirectTransferProbe::StreamTransform {
        reason,
        len,
        checksum,
      },
    }
  }

  /// Drops any pinned direct handle and rewrites the probe as a streaming fallback.
  pub fn retype_stream<T: PinnedSource>(self) -> DirectTransferProbe<T> {
    match self {
      Self::Direct { len, checksum, .. } => DirectTransferProbe::StreamTransform {
        reason: DirectBypassReason::Unsupported,
        len,
        checksum,
      },
      Self::StreamTransform {
        reason,
        len,
        checksum,
      } => DirectTransferProbe::StreamTransform {
        reason,
        len,
        checksum,
      },
    }
  }
}
