//! Single-core cold-tier blob seam.
//!
//! The hot engine never links an object-store or columnar-file dependency: the
//! trait is a `!Send` RPITIT boundary an embedding deployment can implement
//! over S3, a local directory or an object-store SDK. The only backend shipped
//! here is [`NoopBlobStore`], so a hot-only build carries no cold code path.

use core::{future::Future, marker::PhantomData, mem::take};
use std::rc::Rc;

use anydb_base::{DatabaseId, StorageEpoch, TableId, TenantId, Tso};

use crate::error::{Error, Result};

/// Descriptor of one published cold segment manifest.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ColdManifestMeta {
  /// Owning tenant.
  pub tenant_id: TenantId,
  /// Owning database.
  pub db_id: DatabaseId,
  /// Archived table.
  pub table_id: TableId,
  /// TiKV timestamp below which the rows were archived.
  pub cold_watermark_ts: Tso,
  /// Storage generation of the manifest.
  pub cold_epoch: StorageEpoch,
  /// Number of immutable segments.
  pub segment_cnt: u64,
  /// Total archived plaintext bytes.
  pub byte_len: u64,
  /// CRC32 of the whole archive.
  pub checksum: u32,
}

/// One single-core blob backend.
///
/// Implementations borrow the core-local runtime handle that owns their
/// connection, so the returned futures are deliberately not `Send`.
pub trait BlobStore {
  /// Writes one immutable segment.
  fn put_segment(
    &mut self,
    meta: ColdManifestMeta,
    segment_id: u32,
    data: &[u8],
  ) -> impl Future<Output = Result<()>>;

  /// Reads one immutable segment back.
  fn get_segment(
    &mut self,
    meta: &ColdManifestMeta,
    segment_id: u32,
  ) -> impl Future<Output = Result<Vec<u8>>>;

  /// Removes every segment of one manifest.
  fn delete(&mut self, meta: &ColdManifestMeta) -> impl Future<Output = Result<()>>;
}

/// Backend that discards every cold write.
///
/// A hot-only deployment keeps this backend, and no cold read ever consults
/// it. The `PhantomData<Rc<()>>` makes the value `!Send` on purpose: the seam
/// belongs to one core even when it is a no-op.
#[derive(Debug, Clone, Copy, Default)]
pub struct NoopBlobStore {
  /// Marks the value as core-local.
  not_send: PhantomData<Rc<()>>,
}

impl BlobStore for NoopBlobStore {
  #[expect(
    clippy::manual_async_fn,
    reason = "the explicit RPITIT keeps the returned future free of a Send bound"
  )]
  #[inline]
  fn put_segment(
    &mut self,
    _meta: ColdManifestMeta,
    _segment_id: u32,
    _data: &[u8],
  ) -> impl Future<Output = Result<()>> {
    async { Ok(()) }
  }

  #[expect(
    clippy::manual_async_fn,
    reason = "the explicit RPITIT keeps the returned future free of a Send bound"
  )]
  #[inline]
  fn get_segment(
    &mut self,
    _meta: &ColdManifestMeta,
    _segment_id: u32,
  ) -> impl Future<Output = Result<Vec<u8>>> {
    async { Err(Error::Blob("cold storage is disabled")) }
  }

  #[expect(
    clippy::manual_async_fn,
    reason = "the explicit RPITIT keeps the returned future free of a Send bound"
  )]
  #[inline]
  fn delete(&mut self, _meta: &ColdManifestMeta) -> impl Future<Output = Result<()>> {
    async { Ok(()) }
  }
}

/// Selected blob backend.
#[derive(Debug, Clone, Copy)]
pub enum BlobBackend {
  /// No cold storage is configured.
  None(NoopBlobStore),
}

impl Default for BlobBackend {
  #[inline]
  fn default() -> Self {
    Self::None(NoopBlobStore::default())
  }
}

impl BlobBackend {
  /// Whether cold storage can hold data.
  #[inline]
  pub const fn is_enabled(self) -> bool {
    false
  }
}

impl BlobStore for BlobBackend {
  #[expect(
    clippy::manual_async_fn,
    reason = "the explicit RPITIT keeps the returned future free of a Send bound"
  )]
  #[inline]
  fn put_segment(
    &mut self,
    meta: ColdManifestMeta,
    segment_id: u32,
    data: &[u8],
  ) -> impl Future<Output = Result<()>> {
    async move {
      match self {
        Self::None(store) => store.put_segment(meta, segment_id, data).await,
      }
    }
  }

  #[expect(
    clippy::manual_async_fn,
    reason = "the explicit RPITIT keeps the returned future free of a Send bound"
  )]
  #[inline]
  fn get_segment(
    &mut self,
    meta: &ColdManifestMeta,
    segment_id: u32,
  ) -> impl Future<Output = Result<Vec<u8>>> {
    async move {
      match self {
        Self::None(store) => store.get_segment(meta, segment_id).await,
      }
    }
  }

  #[expect(
    clippy::manual_async_fn,
    reason = "the explicit RPITIT keeps the returned future free of a Send bound"
  )]
  #[inline]
  fn delete(&mut self, meta: &ColdManifestMeta) -> impl Future<Output = Result<()>> {
    async move {
      match self {
        Self::None(store) => store.delete(meta).await,
      }
    }
  }
}

/// Segments one table archive into immutable blobs.
pub struct ArchiveWriter<B: BlobStore> {
  /// Destination backend.
  store: B,
  /// Manifest being written.
  meta: ColdManifestMeta,
  /// Bytes of the next segment.
  pending: Vec<u8>,
  /// Identifier the next sealed segment receives.
  next_segment: u32,
}

impl<B: BlobStore> ArchiveWriter<B> {
  /// Starts one archive.
  #[inline]
  pub fn new(store: B, meta: ColdManifestMeta) -> Self {
    Self {
      store,
      meta,
      pending: Vec::new(),
      next_segment: 0,
    }
  }

  /// Buffers plaintext for the next segment.
  #[inline]
  pub fn extend(&mut self, data: &[u8]) {
    self.pending.extend_from_slice(data);
  }

  /// Bytes waiting for the next seal.
  #[inline]
  pub fn pending(&self) -> usize {
    self.pending.len()
  }

  /// Writes the buffered bytes as one immutable segment.
  ///
  /// # Errors
  ///
  /// Forwards the backend failure; the buffer is kept so the caller can retry.
  pub async fn seal(&mut self) -> Result<()> {
    if self.pending.is_empty() {
      return Ok(());
    }
    let data = take(&mut self.pending);
    let result = self
      .store
      .put_segment(self.meta, self.next_segment, &data)
      .await;
    match result {
      Ok(()) => {
        self.meta.segment_cnt = self.meta.segment_cnt.saturating_add(1);
        self.meta.byte_len = self
          .meta
          .byte_len
          .saturating_add(u64::try_from(data.len()).unwrap_or(u64::MAX));
        self.meta.checksum = checksum_append(self.meta.checksum, &data);
        self.next_segment = self.next_segment.saturating_add(1);
        Ok(())
      }
      Err(err) => {
        self.pending = data;
        Err(err)
      }
    }
  }

  /// Seals the last segment and returns the published manifest.
  ///
  /// # Errors
  ///
  /// Forwards the final backend failure.
  pub async fn finish(mut self) -> Result<ColdManifestMeta> {
    self.seal().await?;
    Ok(self.meta)
  }
}

/// Folds more bytes into a running IEEE CRC-32.
///
/// Cold archiving is off the hot path, so the bitwise update keeps the crate
/// free of an incremental-checksum dependency.
fn checksum_append(seed: u32, data: &[u8]) -> u32 {
  let mut crc = !seed;
  for &byte in data {
    crc ^= u32::from(byte);
    for _ in 0..8 {
      let mask = (crc & 1).wrapping_neg();
      crc = (crc >> 1) ^ (0xEDB8_8320 & mask);
    }
  }
  !crc
}
