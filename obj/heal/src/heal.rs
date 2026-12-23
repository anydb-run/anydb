//! Rate-limited erasure-coded bitrot and missing-shard healer.

use anydb_obj_ec::EcCodec;
use anydb_spi_obj::{ObjErr, ObjKey, ObjStore, PutCond};

use crate::error::{HealErr, HealResult};

/// Budget limits applied per healing pass.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HealCfg {
  /// Maximum objects inspected per pass.
  pub max_obj_per_pass: usize,
  /// Maximum reconstructed bytes written per pass.
  pub max_byte_per_pass: u64,
}

impl Default for HealCfg {
  fn default() -> Self {
    Self {
      max_obj_per_pass: 64,
      max_byte_per_pass: 64 * 1024 * 1024,
    }
  }
}

/// Summary counters returned by [`BitrotHealer::heal_object`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct HealStats {
  /// Shards inspected across drives.
  pub scanned: usize,
  /// Shards found corrupt or missing.
  pub corrupt_or_missing: usize,
  /// Damaged shards successfully rewritten.
  pub rebuilt_shard: usize,
  /// `1` when the object required repair and was healed cleanly.
  pub rebuilt_obj: usize,
  /// Payload bytes rewritten to damaged drives.
  pub bytes_rebuilt: u64,
}

/// Repairs corrupt or missing EC shards using surviving drives and `EcCodec`.
pub struct BitrotHealer {
  codec: EcCodec,
  cfg: HealCfg,
}

impl BitrotHealer {
  /// Constructs a healer for the given erasure profile and rate limits.
  pub fn new(codec: EcCodec, cfg: HealCfg) -> Self {
    Self { codec, cfg }
  }

  /// Inspects all shards of one EC object and repairs only corrupt or missing drives.
  pub async fn heal_object<S: ObjStore>(
    &self,
    drive_li: &[S],
    shard_key_li: &[ObjKey],
    orig_len: usize,
  ) -> HealResult<HealStats> {
    let total = self.codec.profile().total_cnt();
    if drive_li.len() != total || shard_key_li.len() != total {
      return Err(HealErr::Ec(Box::from("drive/shard count mismatch")));
    }

    let mut stats = HealStats::default();
    let mut shard_li: Vec<Option<Vec<u8>>> = Vec::with_capacity(total);
    let mut bad_idx_li = Vec::new();

    for idx in 0..total {
      stats.scanned += 1;
      match drive_li[idx].get(&shard_key_li[idx]).await {
        Ok(bytes) => shard_li.push(Some(bytes)),
        Err(ObjErr::Corrupt { .. } | ObjErr::NotFound) => {
          stats.corrupt_or_missing += 1;
          bad_idx_li.push(idx);
          shard_li.push(None);
        }
        Err(err) => return Err(HealErr::Obj(err.to_string().into())),
      }
    }

    if bad_idx_li.is_empty() {
      return Ok(stats);
    }

    let data_cnt = usize::from(self.codec.profile().data_cnt);
    let healthy_cnt = total - bad_idx_li.len();
    if healthy_cnt < data_cnt {
      return Err(HealErr::Unrecoverable);
    }

    let recovered = self
      .codec
      .reconstruct(&mut shard_li, orig_len)
      .map_err(|e| HealErr::Ec(e.to_string().into()))?;
    let rebuilt_all = self
      .codec
      .encode(&recovered)
      .map_err(|e| HealErr::Ec(e.to_string().into()))?;

    for idx in bad_idx_li {
      let bytes = &rebuilt_all[idx];
      if stats.bytes_rebuilt.saturating_add(bytes.len() as u64) > self.cfg.max_byte_per_pass {
        break;
      }
      drive_li[idx]
        .put(&shard_key_li[idx], bytes, PutCond::overwrite())
        .await
        .map_err(|e| HealErr::Obj(e.to_string().into()))?;
      stats.rebuilt_shard += 1;
      stats.bytes_rebuilt = stats.bytes_rebuilt.saturating_add(bytes.len() as u64);
    }
    if stats.rebuilt_shard > 0 {
      stats.rebuilt_obj = 1;
    }
    Ok(stats)
  }
}
