//! Bounded per-index vector cache with optional `hio` reclaim hook.

use std::{cell::RefCell, rc::Rc};

use anydb_spi_type::CacheReclaimHook;
use hio_exec::{ExecError, ReclaimId, try_register_reclaim, unregister_reclaim};
use wsieve::WSieve;

use crate::{
  error::{Error, Result},
  hnsw::metric::CachedVector,
};

/// Cached vector tagged with the overwrite epoch at which it was validated.
#[derive(Debug, Clone)]
struct CachedVectorEntry {
  vector: CachedVector,
  epoch: u64,
}

/// Bounded per-index vector cache backed by [`WSieve`] with optional `hio` reclaim.
pub(super) struct VectorCache {
  sieve: Rc<RefCell<WSieve<u64, CachedVectorEntry>>>,
  reclaim: Option<ReclaimId>,
}

impl VectorCache {
  pub(super) fn with_reclaim(cap: usize) -> Result<Self> {
    if cap == 0 || cap >= u32::MAX as usize {
      return Err(Error::InvalidSpec("hnsw vector cache capacity"));
    }
    let inner =
      WSieve::try_new(cap, cap).map_err(|_| Error::InvalidSpec("hnsw vector cache capacity"))?;
    let sieve = Rc::new(RefCell::new(inner));
    let reclaim = match try_register_reclaim(Rc::new(CacheReclaimHook::new(Rc::clone(&sieve)))) {
      Ok(id) => Some(id),
      Err(ExecError::NoExecutor) => None,
      Err(err) => return Err(anydb_base::Error::Io(err.into()).into()),
    };
    Ok(Self { sieve, reclaim })
  }

  #[inline]
  pub(super) fn get(&self, key: &u64, epoch: u64) -> Option<CachedVector> {
    let mut sieve = self.sieve.borrow_mut();
    let entry = sieve.get(key)?;
    if entry.epoch == epoch {
      return Some(entry.vector.clone());
    }
    drop(sieve.remove(key));
    None
  }

  #[inline]
  pub(super) fn insert(&self, key: u64, vector: CachedVector, epoch: u64) {
    if let Ok(out) = self
      .sieve
      .borrow_mut()
      .insert(key, CachedVectorEntry { vector, epoch }, 1)
    {
      drop(out);
    }
  }

  #[inline]
  pub(super) fn remove(&self, key: &u64) {
    drop(self.sieve.borrow_mut().remove(key));
  }

  #[inline]
  pub(super) fn is_empty(&self) -> bool {
    self.sieve.borrow().is_empty()
  }

  #[inline]
  pub(super) fn clear(&self) {
    self.sieve.borrow_mut().clear();
  }
}

impl Drop for VectorCache {
  fn drop(&mut self) {
    if let Some(id) = self.reclaim.take() {
      unregister_reclaim(id);
    }
  }
}
