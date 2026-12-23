//! Rate-limited, digest-verified, version-conditional cold-object rebalancer.

use anydb_spi_obj::{
  Checksum, ListPage, ListPageReq, ObjErr, ObjKey, ObjMeta, ObjResult, ObjStore, PutCond,
  RangeSpec, StreamClass,
};
use anydb_spi_type::Epoch;

use crate::{
  error::{HealErr, HealResult},
  switch::{ConditionalDeleteStore, LocatorSwitch, NoopLocatorSwitch, SwitchCommit, meta_matches},
};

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

/// Summary counters returned by [`PoolRebalancer::rebalance_prefix_checked`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct RebalanceStats {
  /// Newly committed object migrations whose pinned source generation was deleted.
  pub migrated: usize,
  /// Objects skipped due to destination conflict or concurrent source change.
  pub skipped: usize,
  /// Objects skipped because destination already held different content.
  pub conflicts: usize,
  /// Objects skipped because source changed concurrently after being pinned.
  pub version_conflicts: usize,
  /// Previously switch-committed source generations cleaned up during recovery.
  pub cleaned_up: usize,
  /// Total payload bytes newly migrated during this pass.
  pub bytes_moved: u64,
}

struct HeadCheckedSrc<'a, S>(&'a S);

impl<S: ObjStore> ObjStore for HeadCheckedSrc<'_, S> {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    self.0.put(key, data, cond).await
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<Vec<u8>> {
    self.0.get(key).await
  }

  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    self.0.range_read(key, range).await
  }

  async fn head(&self, key: &ObjKey) -> ObjResult<ObjMeta> {
    self.0.head(key).await
  }

  async fn delete(&self, key: &ObjKey) -> ObjResult<bool> {
    self.0.delete(key).await
  }

  async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
    self.0.list_page(req).await
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self.0.fence_epoch(scope, epoch).await
  }
}

impl<S: ObjStore> ConditionalDeleteStore for HeadCheckedSrc<'_, S> {
  async fn delete_if_match(&self, key: &ObjKey, expected: &ObjMeta) -> ObjResult<bool> {
    let cur = match self.0.head(key).await {
      Ok(meta) => meta,
      Err(ObjErr::NotFound) => return Ok(false),
      Err(err) => return Err(err),
    };
    if !meta_matches(&cur, expected) {
      return Ok(false);
    }
    self.0.delete(key).await
  }
}

async fn verify_dst_matches<D: ObjStore>(
  dst: &D,
  key: &ObjKey,
  src_data: &[u8],
  src_crc32c: Checksum,
) -> HealResult<Option<ObjMeta>> {
  let dst_meta = match dst.head(key).await {
    Ok(meta) => meta,
    Err(ObjErr::NotFound) => return Ok(None),
    Err(err) => return Err(HealErr::Obj(err.to_string().into())),
  };
  let dst_data = match dst.get(key).await {
    Ok(bytes) => bytes,
    Err(ObjErr::NotFound) => return Ok(None),
    Err(err) => return Err(HealErr::Obj(err.to_string().into())),
  };
  dst_meta
    .checksum
    .verify(&dst_data)
    .map_err(|e| HealErr::Obj(e.to_string().into()))?;
  if dst_meta.size_byte != src_data.len() as u64
    || Checksum::crc32c(&dst_data) != src_crc32c
    || dst_data != src_data
  {
    return Ok(None);
  }
  Ok(Some(dst_meta))
}

/// Gradually migrates cold objects with full digest checks and conditional source deletion.
pub struct PoolRebalancer {
  cfg: RebalanceCfg,
}

impl PoolRebalancer {
  /// Creates a rebalancer bounded by `cfg`.
  pub fn new(cfg: RebalanceCfg) -> Self {
    Self { cfg }
  }

  /// Convenience wrapper using head-checked conditional deletion and no external switch journal.
  pub async fn rebalance_prefix<S: ObjStore, D: ObjStore>(
    &self,
    src: &S,
    dst: &D,
    prefix: &str,
  ) -> HealResult<RebalanceStats> {
    let checked = HeadCheckedSrc(src);
    self
      .rebalance_prefix_checked(&checked, dst, &NoopLocatorSwitch, prefix)
      .await
  }

  /// Migrates objects under `prefix`, pinning source versions, verifying destination digests,
  /// committing via `switch`, and deleting only the pinned source generation.
  pub async fn rebalance_prefix_checked<S, D, C>(
    &self,
    src: &S,
    dst: &D,
    switch: &C,
    prefix: &str,
  ) -> HealResult<RebalanceStats>
  where
    S: ConditionalDeleteStore,
    D: ObjStore,
    C: LocatorSwitch,
  {
    let meta_li = src
      .list_page(&ListPageReq::prefix(prefix, self.cfg.max_obj_per_pass))
      .await
      .map_err(|e| HealErr::Obj(e.to_string().into()))?
      .item_li;
    let mut stats = RebalanceStats::default();

    for listed in meta_li {
      if stats.migrated >= self.cfg.max_obj_per_pass {
        break;
      }
      if stats.migrated > 0
        && stats.bytes_moved.saturating_add(listed.size_byte) > self.cfg.max_byte_per_pass
      {
        break;
      }

      // Pin source metadata around payload read so mid-read overwrites are detected.
      let pinned = match src.head(&listed.key).await {
        Ok(m) => m,
        Err(ObjErr::NotFound) => continue,
        Err(err) => return Err(HealErr::Obj(err.to_string().into())),
      };
      let data = match src.get(&pinned.key).await {
        Ok(bytes) => bytes,
        Err(ObjErr::NotFound) => continue,
        Err(err) => return Err(HealErr::Obj(err.to_string().into())),
      };
      let after_get = match src.head(&pinned.key).await {
        Ok(m) => m,
        Err(ObjErr::NotFound) => {
          stats.skipped += 1;
          stats.version_conflicts += 1;
          continue;
        }
        Err(err) => return Err(HealErr::Obj(err.to_string().into())),
      };
      if !meta_matches(&pinned, &after_get) || data.len() as u64 != pinned.size_byte {
        stats.skipped += 1;
        stats.version_conflicts += 1;
        continue;
      }
      pinned
        .checksum
        .verify(&data)
        .map_err(|e| HealErr::Obj(e.to_string().into()))?;
      let src_crc32c = Checksum::crc32c(&data);

      // Recovery path: switch already committed for this exact source version.
      if let Some(committed) = switch.lookup_commit(&pinned.key, pinned.version).await? {
        if committed.size_byte != pinned.size_byte
          || committed.checksum != pinned.checksum
          || verify_dst_matches(dst, &pinned.key, &data, src_crc32c)
            .await?
            .is_none()
        {
          return Err(HealErr::Switch(Box::from(
            "committed switch destination failed digest verification",
          )));
        }
        let deleted = src
          .delete_if_match(&pinned.key, &pinned)
          .await
          .map_err(|e| HealErr::Obj(e.to_string().into()))?;
        if deleted {
          stats.cleaned_up += 1;
        } else {
          stats.skipped += 1;
          stats.version_conflicts += 1;
        }
        continue;
      }

      // Copy exclusively; verify destination digest before switch commit.
      let put_cond = PutCond::if_absent()
        .with_codec(pinned.codec)
        .with_high_entropy_hint(pinned.high_entropy_hint)
        .with_stream_class(StreamClass::ColdRepack);
      let verified_dst = match dst.put(&pinned.key, &data, put_cond).await {
        Ok(dst_meta) => {
          if dst_meta.size_byte != pinned.size_byte {
            return Err(HealErr::Obj(Box::from(
              "rebalanced object size mismatch on destination",
            )));
          }
          match verify_dst_matches(dst, &pinned.key, &data, src_crc32c).await? {
            Some(meta) => meta,
            None => {
              return Err(HealErr::Obj(Box::from(
                "rebalanced object digest mismatch on destination",
              )));
            }
          }
        }
        Err(ObjErr::AlreadyExists) => {
          match verify_dst_matches(dst, &pinned.key, &data, src_crc32c).await? {
            Some(meta) => meta,
            None => {
              stats.conflicts += 1;
              stats.skipped += 1;
              continue;
            }
          }
        }
        Err(err) => return Err(HealErr::Obj(err.to_string().into())),
      };

      // Re-check pinned source version immediately before committing the switch.
      let pre_switch = match src.head(&pinned.key).await {
        Ok(m) => m,
        Err(ObjErr::NotFound) => {
          stats.skipped += 1;
          stats.version_conflicts += 1;
          continue;
        }
        Err(err) => return Err(HealErr::Obj(err.to_string().into())),
      };
      if !meta_matches(&pinned, &pre_switch) {
        stats.skipped += 1;
        stats.version_conflicts += 1;
        continue;
      }

      let commit = SwitchCommit {
        key: pinned.key.clone(),
        src_version: pinned.version,
        src_epoch: pinned.epoch,
        dst_version: verified_dst.version,
        size_byte: pinned.size_byte,
        checksum: pinned.checksum,
      };
      switch.commit_switch(&commit).await?;

      let deleted = src
        .delete_if_match(&pinned.key, &pinned)
        .await
        .map_err(|e| HealErr::Obj(e.to_string().into()))?;
      if deleted {
        stats.migrated += 1;
        stats.bytes_moved = stats.bytes_moved.saturating_add(pinned.size_byte);
      } else {
        stats.skipped += 1;
        stats.version_conflicts += 1;
      }
    }

    Ok(stats)
  }
}
