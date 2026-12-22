//! Blob reference counts and pack relocation consistency.

use ihash::HashMap;

use crate::error::{Error, Result};

/// Reference-counted blob metadata tracker.
#[derive(Debug, Default)]
pub struct PackRefIndex {
  ref_cnt: HashMap<u64, u32>,
  blob_pack: HashMap<u64, Option<u64>>,
  backref_li: Vec<(u64, u64, u64)>,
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
    self.backref_li.push((pack_id, blob_id, object_version));
    Ok(())
  }

  /// Relocates one sealed pack into a new pack id while preserving all backrefs.
  pub fn relocate_pack(&mut self, old_pack: u64, new_pack: u64) -> Result<usize> {
    if old_pack == new_pack {
      return Ok(0);
    }
    let blob_li: Vec<u64> = self
      .blob_pack
      .iter()
      .filter(|(_, pack)| **pack == Some(old_pack))
      .map(|(blob, _)| *blob)
      .collect();
    if blob_li.is_empty() {
      return Err(Error::NotFound);
    }
    for blob in &blob_li {
      self.blob_pack.insert(*blob, Some(new_pack));
    }
    let mut moved = 0usize;
    for entry in &mut self.backref_li {
      if entry.0 == old_pack {
        entry.0 = new_pack;
        moved += 1;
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

#[cfg(test)]
mod tests {
  use super::*;

  #[test]
  fn copy_on_write_shared_blob_and_relocation() {
    let mut idx = PackRefIndex::new();
    idx.register_blob(1, Some(10)).expect("register");
    assert_eq!(idx.retain(1).expect("retain"), 1);
    assert_eq!(idx.retain(1).expect("retain copy"), 2);
    idx.add_backref(10, 1, 100).expect("backref a");
    idx.add_backref(10, 1, 101).expect("backref b");
    assert_eq!(idx.relocate_pack(10, 20).expect("relocate"), 2);
    idx.verify().expect("consistent");
    assert!(!idx.release(1).expect("release"));
    assert!(idx.release(1).expect("release last"));
    assert_eq!(idx.ref_cnt(1), 0);
    assert_eq!(idx.backref_cnt(), 2);
  }
}
