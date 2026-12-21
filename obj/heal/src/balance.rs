//! Rate-limited cold-object rebalancer for online hot-expanded storage pools.

use anydb_obj_api::{ObjErr, ObjStore, PutMode};

use crate::error::{HealErr, HealResult};

/// Budget limits applied per rebalance pass.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RebalanceCfg {
  /// Maximum objects migrated per pass.
  pub max_obj_per_pass: usize,
  /// Maximum bytes migrated per pass.
  pub max_byte_per_pass: u64,
}

impl Default for RebalanceCfg {
  fn default() -> Self {
    Self {
      max_obj_per_pass: 32,
      max_byte_per_pass: 64 * 1024 * 1024,
    }
  }
}

/// Summary counters returned by [`PoolRebalancer::rebalance_prefix`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct RebalanceStats {
  /// Objects moved from source pool to destination pool.
  pub migrated: usize,
  /// Objects skipped because they already existed in the destination pool.
  pub skipped: usize,
  /// Total payload bytes moved during this pass.
  pub bytes_moved: u64,
}

/// Gradually migrates cold objects from an older pool to a newly added pool.
pub struct PoolRebalancer {
  cfg: RebalanceCfg,
}

impl PoolRebalancer {
  /// Creates a rebalancer bounded by `cfg`.
  pub fn new(cfg: RebalanceCfg) -> Self {
    Self { cfg }
  }

  /// Copies up to `cfg.max_obj_per_pass` objects under `prefix` from `src` to `dst`,
  /// verifies destination length, and deletes the source copy.
  pub async fn rebalance_prefix<S: ObjStore, D: ObjStore>(
    &self,
    src: &S,
    dst: &D,
    prefix: &str,
  ) -> HealResult<RebalanceStats> {
    let meta_li = src
      .list_prefix(prefix, self.cfg.max_obj_per_pass)
      .await
      .map_err(|e| HealErr::Obj(e.to_string().into()))?;
    let mut stats = RebalanceStats::default();

    for meta in meta_li {
      if stats.migrated >= self.cfg.max_obj_per_pass {
        break;
      }
      if stats.migrated > 0
        && stats.bytes_moved.saturating_add(meta.size_byte) > self.cfg.max_byte_per_pass
      {
        break;
      }
      let data = src
        .get(&meta.key)
        .await
        .map_err(|e| HealErr::Obj(e.to_string().into()))?;
      match dst.put(&meta.key, &data, PutMode::IfAbsent).await {
        Ok(_) => {}
        Err(ObjErr::AlreadyExists) => {
          stats.skipped += 1;
        }
        Err(err) => return Err(HealErr::Obj(err.to_string().into())),
      }
      let dst_meta = dst
        .head(&meta.key)
        .await
        .map_err(|e| HealErr::Obj(e.to_string().into()))?;
      if dst_meta.size_byte != meta.size_byte {
        return Err(HealErr::Obj(Box::from(
          "rebalanced object size mismatch on destination",
        )));
      }
      src
        .delete(&meta.key)
        .await
        .map_err(|e| HealErr::Obj(e.to_string().into()))?;
      stats.migrated += 1;
      stats.bytes_moved = stats.bytes_moved.saturating_add(meta.size_byte);
    }

    Ok(stats)
  }
}
