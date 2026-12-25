//! Blob reference counts, O(1) pack catalog ledger, and dual-view capacity accounting.

use ihash::HashMap;

use crate::{
  error::{Error, Result},
  model::PackCatalogRecord,
};

/// O(1) dual-view usage summary across logical billing bytes, compressed packs,
/// erasure-coded physical footprint, and `BlobRef` deduplication savings (`S11`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct DualViewSummary {
  /// Uncompressed logical bytes summed across all live object references (billing/quota view).
  pub logical_referenced_bytes: u64,
  /// Unique uncompressed logical bytes across distinct referenced blobs (`ref_cnt > 0`).
  pub unique_logical_bytes: u64,
  /// Unique stored (compressed) bytes across distinct referenced blobs (`ref_cnt > 0`).
  pub unique_stored_bytes: u64,
  /// Estimated physical bytes after erasure coding (`ceil(unique_stored * (k + m) / k)`).
  pub ec_physical_bytes: u64,
  /// Logical bytes saved by `BlobRef` copy-on-write deduplication.
  pub dedup_saved_bytes: u64,
  /// Compression ratio in basis points (`unique_stored * 10_000 / unique_logical`, `10_000 = 1.00x`).
  pub compression_ratio_bps: u32,
  /// Erasure amplification in basis points (`ec_physical * 10_000 / unique_stored`, `10_000 = 1.00x`).
  pub ec_amplification_bps: u32,
}

/// Reference-counted blob metadata tracker and O(1) pack catalog accounting.
#[derive(Debug, Default)]
pub struct PackRefIndex {
  ref_cnt: HashMap<u64, u32>,
  blob_pack: HashMap<u64, Option<u64>>,
  blob_sizes: HashMap<u64, (u64, u64)>,
  pack_blobs: HashMap<u64, Vec<u64>>,
  pack_catalogs: HashMap<u64, PackCatalogRecord>,
  backref_li: Vec<(u64, u64, u64)>,
  pack_backrefs: HashMap<u64, Vec<usize>>,
  logical_referenced_bytes: u64,
  unique_logical_bytes: u64,
  unique_stored_bytes: u64,
}

impl PackRefIndex {
  /// Creates an empty pack reference tracker.
  #[must_use]
  pub fn new() -> Self {
    Self::default()
  }

  /// Registers a new blob in `pack_id` (`None` for striped extents).
  pub fn register_blob(&mut self, blob_id: u64, pack_id: Option<u64>) -> Result<()> {
    self.register_blob_sized(blob_id, pack_id, 0, 0)
  }

  /// Registers a new blob with explicit logical (uncompressed) and stored (compressed) byte sizes.
  pub fn register_blob_sized(
    &mut self,
    blob_id: u64,
    pack_id: Option<u64>,
    logical_bytes: u64,
    stored_bytes: u64,
  ) -> Result<()> {
    if self.ref_cnt.contains_key(&blob_id) {
      return Err(Error::InvalidArg("duplicate blob id"));
    }
    self.ref_cnt.insert(blob_id, 0);
    self.blob_pack.insert(blob_id, pack_id);
    self
      .blob_sizes
      .insert(blob_id, (logical_bytes, stored_bytes));
    if let Some(pid) = pack_id {
      self.pack_blobs.entry(pid).or_default().push(blob_id);
      let cat = self
        .pack_catalogs
        .entry(pid)
        .or_insert_with(|| PackCatalogRecord {
          bucket_id: 0,
          pack_id: pid,
          total_byte: 0,
          live_byte: 0,
          sealed: false,
        });
      cat.total_byte = cat.total_byte.saturating_add(stored_bytes);
    }
    Ok(())
  }

  /// Marks `pack_id` as sealed in the O(1) pack catalog ledger.
  pub fn seal_pack(&mut self, pack_id: u64) -> Result<()> {
    let Some(cat) = self.pack_catalogs.get_mut(&pack_id) else {
      return Err(Error::NotFound);
    };
    cat.sealed = true;
    Ok(())
  }

  /// Returns O(1) pack catalog live/total byte accounting for `pack_id`.
  #[must_use]
  pub fn pack_catalog(&self, pack_id: u64) -> Option<&PackCatalogRecord> {
    self.pack_catalogs.get(&pack_id)
  }

  /// Adds one live reference, returning the new count.
  pub fn retain(&mut self, blob_id: u64) -> Result<u32> {
    let Some(cnt) = self.ref_cnt.get_mut(&blob_id) else {
      return Err(Error::NotFound);
    };
    let prev = *cnt;
    *cnt = prev.saturating_add(1);
    let (logical, stored) = self.blob_sizes.get(&blob_id).copied().unwrap_or((0, 0));
    self.logical_referenced_bytes = self.logical_referenced_bytes.saturating_add(logical);
    if prev == 0 {
      self.unique_logical_bytes = self.unique_logical_bytes.saturating_add(logical);
      self.unique_stored_bytes = self.unique_stored_bytes.saturating_add(stored);
      if let Some(Some(pid)) = self.blob_pack.get(&blob_id)
        && let Some(cat) = self.pack_catalogs.get_mut(pid)
      {
        cat.live_byte = cat.live_byte.saturating_add(stored);
      }
    }
    Ok(*cnt)
  }

  /// Drops one live reference and reports whether the blob became unreferenced.
  pub fn release(&mut self, blob_id: u64) -> Result<bool> {
    let Some(cnt) = self.ref_cnt.get_mut(&blob_id) else {
      return Err(Error::NotFound);
    };
    if *cnt == 0 {
      return Err(Error::InvalidArg("release on zero refcount"));
    }
    *cnt -= 1;
    let became_zero = *cnt == 0;
    let (logical, stored) = self.blob_sizes.get(&blob_id).copied().unwrap_or((0, 0));
    self.logical_referenced_bytes = self.logical_referenced_bytes.saturating_sub(logical);
    if became_zero {
      self.unique_logical_bytes = self.unique_logical_bytes.saturating_sub(logical);
      self.unique_stored_bytes = self.unique_stored_bytes.saturating_sub(stored);
      if let Some(Some(pid)) = self.blob_pack.get(&blob_id)
        && let Some(cat) = self.pack_catalogs.get_mut(pid)
      {
        cat.live_byte = cat.live_byte.saturating_sub(stored);
      }
    }
    Ok(became_zero)
  }

  /// Computes O(1) logical-vs-physical usage summary for a `data_shards + parity_shards` pool.
  pub fn dual_view_summary(&self, data_shards: u8, parity_shards: u8) -> Result<DualViewSummary> {
    if data_shards == 0 {
      return Err(Error::InvalidArg("data_shards must be positive"));
    }
    let k = u64::from(data_shards);
    let n = k + u64::from(parity_shards);
    let ec_physical_bytes = self.unique_stored_bytes.saturating_mul(n).div_ceil(k);
    let dedup_saved_bytes = self
      .logical_referenced_bytes
      .saturating_sub(self.unique_logical_bytes);
    let compression_ratio_bps = if self.unique_logical_bytes == 0 {
      10_000
    } else {
      u32::try_from(
        self
          .unique_stored_bytes
          .saturating_mul(10_000)
          .div_ceil(self.unique_logical_bytes),
      )
      .unwrap_or(u32::MAX)
    };
    let ec_amplification_bps = if self.unique_stored_bytes == 0 {
      10_000
    } else {
      u32::try_from(
        ec_physical_bytes
          .saturating_mul(10_000)
          .div_ceil(self.unique_stored_bytes),
      )
      .unwrap_or(u32::MAX)
    };
    Ok(DualViewSummary {
      logical_referenced_bytes: self.logical_referenced_bytes,
      unique_logical_bytes: self.unique_logical_bytes,
      unique_stored_bytes: self.unique_stored_bytes,
      ec_physical_bytes,
      dedup_saved_bytes,
      compression_ratio_bps,
      ec_amplification_bps,
    })
  }

  /// Returns the current reference count.
  #[must_use]
  pub fn ref_cnt(&self, blob_id: u64) -> u32 {
    self.ref_cnt.get(&blob_id).copied().unwrap_or(0)
  }

  /// Adds one live back-reference entry for `(pack_id, blob_id)`.
  pub fn add_backref(&mut self, pack_id: u64, blob_id: u64, object_version: u64) -> Result<()> {
    let Some(Some(owner)) = self.blob_pack.get(&blob_id) else {
      return Err(Error::NotFound);
    };
    if *owner != pack_id {
      return Err(Error::InvalidArg("blob not in target pack"));
    }
    let idx = self.backref_li.len();
    self.backref_li.push((pack_id, blob_id, object_version));
    self.pack_backrefs.entry(pack_id).or_default().push(idx);
    Ok(())
  }

  /// Relocates one sealed pack into a new pack id in O(entries_in_pack) while preserving all backrefs.
  pub fn relocate_pack(&mut self, old_pack: u64, new_pack: u64) -> Result<usize> {
    if old_pack == new_pack {
      return Ok(0);
    }
    let Some(blob_li) = self.pack_blobs.remove(&old_pack) else {
      return Err(Error::NotFound);
    };
    if blob_li.is_empty() {
      return Err(Error::NotFound);
    }
    for blob in &blob_li {
      self.blob_pack.insert(*blob, Some(new_pack));
    }
    self.pack_blobs.entry(new_pack).or_default().extend(blob_li);
    if let Some(old_cat) = self.pack_catalogs.remove(&old_pack) {
      let dst_cat = self
        .pack_catalogs
        .entry(new_pack)
        .or_insert_with(|| PackCatalogRecord {
          bucket_id: old_cat.bucket_id,
          pack_id: new_pack,
          total_byte: 0,
          live_byte: 0,
          sealed: false,
        });
      dst_cat.total_byte = dst_cat.total_byte.saturating_add(old_cat.total_byte);
      dst_cat.live_byte = dst_cat.live_byte.saturating_add(old_cat.live_byte);
    }

    let mut moved = 0_usize;
    if let Some(idx_li) = self.pack_backrefs.remove(&old_pack) {
      let dst = self.pack_backrefs.entry(new_pack).or_default();
      for idx in idx_li {
        if let Some(entry) = self.backref_li.get_mut(idx)
          && entry.0 == old_pack
        {
          entry.0 = new_pack;
          dst.push(idx);
          moved += 1;
        }
      }
    }
    Ok(moved)
  }

  /// Verifies every live back-reference still points at a registered blob and pack.
  pub fn verify(&self) -> Result<()> {
    for &(pack_id, blob_id, _) in &self.backref_li {
      let Some(owner) = self.blob_pack.get(&blob_id) else {
        return Err(Error::NotFound);
      };
      if *owner != Some(pack_id) {
        return Err(Error::InvalidArg("dangling pack backref"));
      }
    }
    Ok(())
  }

  /// Number of live back-reference entries.
  #[must_use]
  pub fn backref_cnt(&self) -> usize {
    self.backref_li.len()
  }
}
