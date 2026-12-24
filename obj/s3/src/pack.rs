//! Blob reference counts and pack relocation consistency.

use ihash::HashMap;

use crate::error::{Error, Result};

/// Reference-counted blob metadata tracker.
#[derive(Debug, Default)]
pub struct PackRefIndex {
  ref_cnt: HashMap<u64, u32>,
  blob_pack: HashMap<u64, Option<u64>>,
  pack_blobs: HashMap<u64, Vec<u64>>,
  backref_li: Vec<(u64, u64, u64)>,
  pack_backrefs: HashMap<u64, Vec<usize>>,
}

impl PackRefIndex {
  /// Creates an empty pack reference tracker.
  #[must_use]
  pub fn new() -> Self {
    Self::default()
  }

  /// Registers a new blob in `pack_id` (`None` for striped extents).
  pub fn register_blob(&mut self, blob_id: u64, pack_id: Option<u64>) -> Result<()> {
    if self.ref_cnt.contains_key(&blob_id) {
      return Err(Error::InvalidArg("duplicate blob id"));
    }
    self.ref_cnt.insert(blob_id, 0);
    self.blob_pack.insert(blob_id, pack_id);
    if let Some(pid) = pack_id {
      self.pack_blobs.entry(pid).or_default().push(blob_id);
    }
    Ok(())
  }

  /// Adds one live reference, returning the new count.
  pub fn retain(&mut self, blob_id: u64) -> Result<u32> {
    let Some(cnt) = self.ref_cnt.get_mut(&blob_id) else {
      return Err(Error::NotFound);
    };
    *cnt = cnt.saturating_add(1);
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
    Ok(*cnt == 0)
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
