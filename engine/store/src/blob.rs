//! Single-core cold-tier blob seam.
//!
//! The hot engine never links an object-store or columnar-file dependency: the
//! trait is a `!Send` RPITIT boundary an embedding deployment can implement
//! over S3, a local directory or an object-store SDK. Cold storage is optional;
//! a hot-only deployment simply never constructs an [`ArchiveWriter`].

use core::future::Future;

use anydb_base::{DatabaseId, StorageEpoch, TableId, TenantId, TimeoutBudget, Tso};
use crc32fast::Hasher;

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
    budget: TimeoutBudget,
  ) -> impl Future<Output = Result<()>>;

  /// Reads one immutable segment back.
  fn get_segment(
    &mut self,
    meta: &ColdManifestMeta,
    segment_id: u32,
    budget: TimeoutBudget,
  ) -> impl Future<Output = Result<Vec<u8>>>;

  /// Removes every segment of one manifest.
  fn delete(
    &mut self,
    meta: &ColdManifestMeta,
    budget: TimeoutBudget,
  ) -> impl Future<Output = Result<()>>;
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
  /// The buffer is borrowed in place and only cleared after the backend
  /// accepts it, so the caller can retry after a failure without another
  /// allocation.
  ///
  /// # Errors
  ///
  /// Forwards the backend failure and rejects segment identifier overflow.
  pub async fn seal(&mut self, budget: TimeoutBudget) -> Result<()> {
    if self.pending.is_empty() {
      return Ok(());
    }
    let len = u64::try_from(self.pending.len()).unwrap_or(u64::MAX);
    let checksum = checksum_append(self.meta.checksum, &self.pending);
    self
      .store
      .put_segment(self.meta, self.next_segment, &self.pending, budget)
      .await?;
    self.meta.segment_cnt = self.meta.segment_cnt.saturating_add(1);
    self.meta.byte_len = self.meta.byte_len.saturating_add(len);
    self.meta.checksum = checksum;
    self.next_segment = self
      .next_segment
      .checked_add(1)
      .ok_or(Error::Blob("segment identifier overflow"))?;
    self.pending.clear();
    Ok(())
  }

  /// Seals the last segment and returns the published manifest.
  ///
  /// # Errors
  ///
  /// Forwards the final backend failure.
  pub async fn finish(mut self, budget: TimeoutBudget) -> Result<ColdManifestMeta> {
    self.seal(budget).await?;
    Ok(self.meta)
  }
}

/// Folds more bytes into a running IEEE CRC-32.
fn checksum_append(seed: u32, data: &[u8]) -> u32 {
  if data.is_empty() {
    return seed;
  }
  let mut hasher = Hasher::new_with_initial(seed);
  hasher.update(data);
  hasher.finalize()
}
