//! Compress -> CRC32C -> EC write pipeline, shard fan-out, and CAS catalog commit.

use std::rc::Rc;

use anydb_spi_obj::{
  Checksum, ChecksumAlg, CodecKind, DeleteCond, DeleteMatch, FenceReq, ObjErr, ObjKey, ObjMeta,
  ObjStore, PutCond,
};
use anydb_spi_type::Epoch;
use crc32c_simd::{crc32c, crc32c_combine};
use hio_exec::now_instant;
use hio_sync::KeySlotGuard;
use ihash::hash128;

use super::pipeline::{WRITE_PIPELINE_WINDOW, run_chunk_write_window};
use crate::{
  catalog::obj_entry_key,
  cluster::{PoolCluster, WriteTarget},
  commit::CatalogBase,
  error::{PoolErr, PoolResult},
  hedged::TailCancelToken,
  io::{
    CasCommitInput, ChunkWriteOut, ChunkWriteOwnedReq, ChunkWriteReq, PreparedCasWrite, PutEcOpts,
  },
  types::{
    ChunkMeta, MAX_INLINE_ITEM_BYTES, WriteDurabilityPlan, chunk_limit_for_profile,
    resolve_drive_fault_domain, validate_cluster_fault_domain,
    verify_confirmed_fault_domain_budget,
  },
};

pub(crate) struct PreparedInlineWrite {
  epoch: Epoch,
  base: CatalogBase,
  slot: KeySlotGuard,
  target: WriteTarget,
  new_ver: u64,
}

impl<B: ObjStore + Clone, M: ObjStore + Clone> PoolCluster<B, M> {
  pub(crate) async fn verify_fence_precheck_ekey(
    &self,
    ekey: &ObjKey,
    fence: &FenceReq,
  ) -> PoolResult<()> {
    let meta = self.state.borrow().meta_store.clone();
    // Probe `meta_store` with `IfVersion(0)` so stale epochs fail before writing EC shards,
    // without mutating existing catalog entries or advancing the stored fence epoch.
    let _ = meta
      .delete(
        ekey,
        DeleteCond {
          fence: Some(fence.clone()),
          match_cond: DeleteMatch::IfVersion(0),
        },
      )
      .await?;
    Ok(())
  }
}

struct PutEcNormalOpts<'a> {
  cond: PutCond,
  expected: Option<Checksum>,
  tier: Option<&'a str>,
}

impl<B: ObjStore + Clone + 'static, M: ObjStore + Clone + 'static> PoolCluster<B, M> {
  /// Writes `data` using the cluster's default checksum algorithm into any active pool.
  pub async fn put_ec(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> PoolResult<ObjMeta> {
    self
      .put_ec_normal(
        key,
        data,
        PutEcNormalOpts {
          cond,
          expected: None,
          tier: None,
        },
      )
      .await
      .map(|(meta, _)| meta)
  }

  /// Writes `data` into an active pool matching `tier`.
  pub async fn put_ec_in_tier(
    &self,
    key: &ObjKey,
    data: &[u8],
    cond: PutCond,
    tier: &str,
  ) -> PoolResult<ObjMeta> {
    self
      .put_ec_normal(
        key,
        data,
        PutEcNormalOpts {
          cond,
          expected: None,
          tier: Some(tier),
        },
      )
      .await
      .map(|(meta, _)| meta)
  }

  /// Verifies `expected` against `data` before encoding shards, writing drives, or publishing.
  pub async fn put_ec_verified(
    &self,
    key: &ObjKey,
    data: &[u8],
    cond: PutCond,
    expected: Checksum,
  ) -> PoolResult<ObjMeta> {
    self
      .put_ec_cas(
        key,
        data,
        PutEcOpts {
          cond,
          checksum: expected,
          tier: None,
        },
      )
      .await
  }

  async fn select_target_with_topo_sync(&self, tier: Option<&str>) -> PoolResult<WriteTarget> {
    match self.select_target(tier) {
      Ok(target) => Ok(target),
      Err(
        err @ (PoolErr::UnknownPool(_)
        | PoolErr::NoActivePool
        | PoolErr::NoWritablePool
        | PoolErr::NoMatchingTier(_)),
      ) => {
        if self.sync_persisted_topo_if_configured().await?.is_some() {
          self.select_target(tier)
        } else {
          Err(err)
        }
      }
      Err(err) => Err(err),
    }
  }

  /// Prepares an inline catalog-only write, skipping the EC precheck round-trip
  /// and shard drive selection because `commit_cas_entry` passes `cond.fence`
  /// directly into `meta.put` with zero EC chunks.
  async fn prepare_inline_cas_write(
    &self,
    key: &ObjKey,
    cond: &PutCond,
  ) -> PoolResult<PreparedInlineWrite> {
    let epoch = cond.fence.as_ref().map_or(Epoch(0), |f| f.epoch);
    let ekey = obj_entry_key(key)?;
    // Register before the first read, without holding the lock during metadata I/O.
    let slot = self
      .state
      .borrow()
      .key_locks
      .slot(Rc::<str>::from(key.as_str()));
    let existing = self.load_latest_entry_with_meta_ver_by_ekey(&ekey).await?;
    let base = match CatalogBase::new(existing, cond.match_cond) {
      Ok(base) => base,
      Err(err @ (PoolErr::VersionConflict { .. } | PoolErr::Obj(ObjErr::AlreadyExists))) => {
        if let Some(fence) = cond.fence.as_ref() {
          self.verify_fence_precheck_ekey(&ekey, fence).await?;
        }
        return Err(err);
      }
      Err(err) => return Err(err),
    };
    let target = self.select_target_with_topo_sync(None).await?;
    let new_ver = self.allocate_version(base.version).await?;
    Ok(PreparedInlineWrite {
      epoch,
      base,
      slot,
      target,
      new_ver,
    })
  }

  pub(crate) async fn prepare_cas_write(
    &self,
    key: &ObjKey,
    cond: &PutCond,
    tier: Option<&str>,
  ) -> PoolResult<PreparedCasWrite<B>> {
    let ekey = obj_entry_key(key)?;
    let epoch = if let Some(fence) = cond.fence.as_ref() {
      self.verify_fence_precheck_ekey(&ekey, fence).await?;
      fence.epoch
    } else {
      Epoch(0)
    };

    // Register before the first read, without holding the lock during shard I/O.
    let slot = self
      .state
      .borrow()
      .key_locks
      .slot(Rc::<str>::from(key.as_str()));
    let existing = self.load_latest_entry_with_meta_ver_by_ekey(&ekey).await?;
    let base = CatalogBase::new(existing, cond.match_cond)?;
    let target = self.select_target_with_topo_sync(tier).await?;
    let (fault_budget, meta_fault_tolerance, domain_li) = {
      let st = self.state.borrow();
      let set = &st.pool_li[target.pool_idx].set_li[target.set_idx];
      let domain_li: Vec<Box<str>> = set
        .drive_li
        .iter()
        .map(|d| {
          Box::from(resolve_drive_fault_domain(
            &d.endpoint,
            st.locator_map.get(d.endpoint.as_ref()),
          ))
        })
        .collect();
      (
        st.cfg.fault_domain_budget,
        st.cfg.meta_fault_tolerance,
        domain_li,
      )
    };
    let profile = target.codec.profile();
    let needed = target
      .codec
      .write_quorum(&domain_li, fault_budget, meta_fault_tolerance)?;
    let new_ver = self.allocate_version(base.version).await?;
    let now = now_instant();
    let mut drive_li = self.snapshot_drives_for_write(target.pool_idx, target.set_idx, now, needed);
    if needed < domain_li.len() {
      let active_slots: Vec<usize> = drive_li
        .iter()
        .enumerate()
        .filter_map(|(idx, (_, d))| d.is_some().then_some(idx))
        .collect();
      if verify_confirmed_fault_domain_budget(
        profile,
        &domain_li,
        &active_slots,
        fault_budget,
        meta_fault_tolerance,
      )
      .is_err()
      {
        drive_li =
          self.snapshot_drives_for_write(target.pool_idx, target.set_idx, now, domain_li.len());
      }
    }
    Ok(PreparedCasWrite {
      epoch,
      base,
      slot,
      target,
      new_ver,
      durability: WriteDurabilityPlan {
        needed,
        fault_budget,
        meta_fault_tolerance,
        domain_li,
      },
      drive_li,
      tail_cancel: Rc::new(TailCancelToken::new()),
    })
  }

  pub(crate) async fn write_chunk_shards(
    &self,
    key: &ObjKey,
    prep: &PreparedCasWrite<B>,
    req: ChunkWriteReq<'_>,
  ) -> Result<ChunkWriteOut, (PoolErr, bool)> {
    self.write_chunk_slab(key, prep, req).await
  }

  /// Encodes one owned chunk buffer, recycles it into `LocalShardPool` immediately, and
  /// dispatches encoded shard writes concurrently.
  pub(crate) async fn write_owned_chunk_shards(
    &self,
    key: &ObjKey,
    prep: &PreparedCasWrite<B>,
    req: ChunkWriteOwnedReq<'_>,
  ) -> Result<ChunkWriteOut, (PoolErr, bool)> {
    let ChunkWriteOwnedReq {
      chunk_idx,
      raw_chunk,
      cond,
      precomputed_crc32c,
    } = req;
    let raw_len = raw_chunk.len() as u32;
    let raw_crc = precomputed_crc32c.unwrap_or_else(|| crc32c(&raw_chunk));
    let encoded = self.encode_chunk_to_slab(&raw_chunk, cond, &prep.target.codec, Some(raw_crc));
    self.state.borrow().shard_pool.release(raw_chunk);
    let (chunk_codec, chunk_high_entropy, stored_len, stored_crc, slab) =
      encoded.map_err(|err| (err, false))?;
    let shard_cond = PutCond::if_absent()
      .with_codec(CodecKind::Raw)
      .with_high_entropy_hint(chunk_high_entropy)
      .with_stream_class(cond.stream_class);
    let (all_written, margin, abandoned_inflight) = self
      .dispatch_shard_slab(key, prep, chunk_idx, slab, shard_cond)
      .await?;

    Ok(ChunkWriteOut {
      meta: ChunkMeta {
        raw_len,
        stored_len,
        stored_crc32c: stored_crc,
        codec: chunk_codec,
        high_entropy_hint: chunk_high_entropy,
        tier_id: 0,
        dict_id: 0,
      },
      raw_crc32c: raw_crc,
      all_written,
      margin,
      abandoned_inflight,
    })
  }

  async fn write_chunk_slab(
    &self,
    key: &ObjKey,
    prep: &PreparedCasWrite<B>,
    req: ChunkWriteReq<'_>,
  ) -> Result<ChunkWriteOut, (PoolErr, bool)> {
    let ChunkWriteReq {
      chunk_idx,
      raw_chunk,
      cond,
      precomputed_crc32c,
    } = req;
    let raw_crc = precomputed_crc32c.unwrap_or_else(|| crc32c(raw_chunk));
    let (chunk_codec, chunk_high_entropy, stored_len, stored_crc, slab) = self
      .encode_chunk_to_slab(raw_chunk, cond, &prep.target.codec, Some(raw_crc))
      .map_err(|err| (err, false))?;
    let shard_cond = PutCond::if_absent()
      .with_codec(CodecKind::Raw)
      .with_high_entropy_hint(chunk_high_entropy)
      .with_stream_class(cond.stream_class);
    let (all_written, margin, abandoned_inflight) = self
      .dispatch_shard_slab(key, prep, chunk_idx, slab, shard_cond)
      .await?;

    Ok(ChunkWriteOut {
      meta: ChunkMeta {
        raw_len: raw_chunk.len() as u32,
        stored_len,
        stored_crc32c: stored_crc,
        codec: chunk_codec,
        high_entropy_hint: chunk_high_entropy,
        tier_id: 0,
        dict_id: 0,
      },
      raw_crc32c: raw_crc,
      all_written,
      margin,
      abandoned_inflight,
    })
  }

  /// Stores a small object (`<= MAX_INLINE_ITEM_BYTES`) inline in catalog metadata
  /// with zero EC shard writes (`1.0x` physical amplification).
  pub async fn put_inline(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> PoolResult<ObjMeta> {
    if data.len() > MAX_INLINE_ITEM_BYTES {
      return Err(PoolErr::Obj(ObjErr::PayloadTooLarge {
        limit: MAX_INLINE_ITEM_BYTES,
        actual: data.len(),
      }));
    }
    let alg = self.state.borrow().cfg.checksum_alg;
    let checksum = Checksum::compute(alg, data);
    let content_digest = hash128(data).to_le_bytes();
    let prep = self.prepare_inline_cas_write(key, &cond).await?;
    let etag = u64::from_le_bytes([
      content_digest[0],
      content_digest[1],
      content_digest[2],
      content_digest[3],
      content_digest[4],
      content_digest[5],
      content_digest[6],
      content_digest[7],
    ]) ^ prep.new_ver;
    let obj_high_entropy = cond.high_entropy_hint;
    let gc_guard = self.new_noop_gc_guard(key);
    self
      .commit_cas_entry(
        key,
        CasCommitInput {
          cond,
          base: prep.base,
          slot: prep.slot,
          target: prep.target,
          orig_len: data.len() as u64,
          etag,
          content_digest,
          checksum,
          epoch: prep.epoch,
          new_ver: prep.new_ver,
          obj_codec: CodecKind::Raw,
          obj_high_entropy,
          chunks: Vec::new(),
          pack_needle_bytes: None,
          inline_data: Some(data.to_vec()),
          abandoned_inflight: false,
        },
        gc_guard,
      )
      .await
  }

  /// Writes `data` routing `<= 16 KiB` inline (zero shard fan-out) and larger objects via EC.
  pub async fn put_tiered(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> PoolResult<ObjMeta> {
    if data.len() <= MAX_INLINE_ITEM_BYTES {
      self.put_inline(key, data, cond).await
    } else {
      self.put_ec(key, data, cond).await
    }
  }

  /// Executes `chunk -> compress -> crc32c_simd -> ec_simd -> Raw shard write` and commits atomically.
  pub async fn put_ec_cas(
    &self,
    key: &ObjKey,
    data: &[u8],
    opts: PutEcOpts<'_>,
  ) -> PoolResult<ObjMeta> {
    self
      .put_ec_normal(
        key,
        data,
        PutEcNormalOpts {
          cond: opts.cond,
          expected: Some(opts.checksum),
          tier: opts.tier,
        },
      )
      .await
      .map(|(meta, _)| meta)
  }

  /// Writes `data` and reports the achieved synchronous fault-domain margin.
  pub async fn put_ec_with_fault_margin(
    &self,
    key: &ObjKey,
    data: &[u8],
    opts: PutEcOpts<'_>,
  ) -> PoolResult<(ObjMeta, u8)> {
    self
      .put_ec_normal(
        key,
        data,
        PutEcNormalOpts {
          cond: opts.cond,
          expected: Some(opts.checksum),
          tier: opts.tier,
        },
      )
      .await
  }

  async fn put_ec_normal(
    &self,
    key: &ObjKey,
    data: &[u8],
    opts: PutEcNormalOpts<'_>,
  ) -> PoolResult<(ObjMeta, u8)> {
    let default_alg = self.state.borrow().cfg.checksum_alg;
    let mut pre_chunk_crcs: Option<(usize, Vec<u32>)> = None;
    let expected = match opts.expected {
      Some(c) => {
        if c.alg == ChecksumAlg::Crc32c {
          if let Ok(probe_target) = self.select_target(opts.tier) {
            let probe_limit =
              chunk_limit_for_profile(probe_target.codec.profile(), opts.cond.stream_class);
            if data.len() > probe_limit {
              let cnt = data.len().div_ceil(probe_limit);
              let mut crcs = Vec::with_capacity(cnt);
              let mut combined = 0_u32;
              for (idx, chunk) in data.chunks(probe_limit).enumerate() {
                let crc = crc32c(chunk);
                crcs.push(crc);
                combined = if idx == 0 {
                  crc
                } else {
                  crc32c_combine(combined, crc, chunk.len() as u64)
                };
              }
              if combined != c.value {
                return Err(PoolErr::Obj(ObjErr::Corrupt {
                  expected: c.value,
                  actual: combined,
                }));
              }
              pre_chunk_crcs = Some((probe_limit, crcs));
            } else {
              c.verify(data)?;
            }
          } else {
            c.verify(data)?;
          }
        } else {
          c.verify(data)?;
        }
        Some(c)
      }
      None if default_alg != ChecksumAlg::Crc32c => Some(Checksum::compute(default_alg, data)),
      None => None,
    };

    let prep = self.prepare_cas_write(key, &opts.cond, opts.tier).await?;
    let cond = opts.cond;
    let chunk_limit = chunk_limit_for_profile(prep.target.codec.profile(), cond.stream_class);
    let chunk_cnt = if data.is_empty() {
      1
    } else {
      data.len().div_ceil(chunk_limit)
    };
    let chunk_slice = |idx: usize| -> &[u8] {
      if data.is_empty() {
        data
      } else {
        let start = idx * chunk_limit;
        let end = start.saturating_add(chunk_limit).min(data.len());
        &data[start..end]
      }
    };

    let mut chunk_metas = Vec::with_capacity(chunk_cnt);
    let mut all_high_entropy = true;
    let mut any_compressed_codec = None;
    let mut any_partial_write = false;
    let mut any_abandoned_inflight = false;
    let mut min_margin = u8::MAX;
    let single_chunk_crc32c = match expected {
      Some(c) if chunk_cnt == 1 && c.alg == ChecksumAlg::Crc32c => Some(c.value),
      _ => None,
    };

    let mut gc_guard =
      self.new_unpublished_guard(key, prep.target.pool_id, prep.target.set_id, prep.new_ver);
    gc_guard.attach_tail_cancel(Rc::clone(&prep.tail_cancel));

    let outputs = if chunk_cnt == 1 {
      gc_guard.record_chunk(1);
      match self
        .write_chunk_slab(
          key,
          &prep,
          ChunkWriteReq {
            chunk_idx: 0,
            raw_chunk: chunk_slice(0),
            cond: &cond,
            precomputed_crc32c: single_chunk_crc32c,
          },
        )
        .await
      {
        Ok(out) => vec![out],
        Err((err, abandoned)) => {
          any_abandoned_inflight |= abandoned;
          return Err(
            self
              .settle_unpublished_guard(&mut gc_guard, any_abandoned_inflight, err)
              .await,
          );
        }
      }
    } else {
      match run_chunk_write_window(
        chunk_cnt,
        WRITE_PIPELINE_WINDOW,
        |chunk_idx| {
          let attempted = u32::try_from(chunk_idx.saturating_add(1)).map_err(|_| {
            (
              PoolErr::Obj(ObjErr::InvalidArg("chunk count overflow".into())),
              false,
            )
          })?;
          gc_guard.record_chunk(attempted);
          Ok(())
        },
        |chunk_idx| {
          let pre_crc = pre_chunk_crcs
            .as_ref()
            .filter(|(limit, crcs)| *limit == chunk_limit && crcs.len() == chunk_cnt)
            .and_then(|(_, crcs)| crcs.get(chunk_idx).copied());
          self.write_chunk_slab(
            key,
            &prep,
            ChunkWriteReq {
              chunk_idx,
              raw_chunk: chunk_slice(chunk_idx),
              cond: &cond,
              precomputed_crc32c: pre_crc,
            },
          )
        },
      )
      .await
      {
        Ok(outs) => outs,
        Err((err, abandoned)) => {
          any_abandoned_inflight |= abandoned;
          return Err(
            self
              .settle_unpublished_guard(&mut gc_guard, any_abandoned_inflight, err)
              .await,
          );
        }
      }
    };

    let mut combined_crc = 0_u32;
    for (idx, out) in outputs.into_iter().enumerate() {
      if idx == 0 {
        combined_crc = out.raw_crc32c;
      } else {
        combined_crc = crc32c_combine(combined_crc, out.raw_crc32c, chunk_slice(idx).len() as u64);
      }
      any_partial_write |= !out.all_written;
      any_abandoned_inflight |= out.abandoned_inflight;
      min_margin = min_margin.min(out.margin);
      let cmeta = out.meta;
      all_high_entropy &= cmeta.high_entropy_hint;
      if cmeta.codec != CodecKind::Raw && any_compressed_codec.is_none() {
        any_compressed_codec = Some(cmeta.codec);
      }
      chunk_metas.push(cmeta);
    }

    let final_checksum =
      expected.unwrap_or_else(|| Checksum::new(ChecksumAlg::Crc32c, combined_crc));
    let content_digest = hash128(data).to_le_bytes();
    let obj_codec = any_compressed_codec.unwrap_or(CodecKind::Raw);
    let obj_high_entropy = cond.high_entropy_hint || all_high_entropy;
    let etag = u64::from_le_bytes([
      content_digest[0],
      content_digest[1],
      content_digest[2],
      content_digest[3],
      content_digest[4],
      content_digest[5],
      content_digest[6],
      content_digest[7],
    ]) ^ prep.new_ver;
    let tail_cancel = Rc::clone(&prep.tail_cancel);
    let meta = self
      .commit_cas_entry(
        key,
        CasCommitInput {
          cond,
          base: prep.base,
          slot: prep.slot,
          target: prep.target,
          orig_len: data.len() as u64,
          etag,
          content_digest,
          checksum: final_checksum,
          epoch: prep.epoch,
          new_ver: prep.new_ver,
          obj_codec,
          obj_high_entropy,
          chunks: chunk_metas,
          pack_needle_bytes: None,
          inline_data: None,
          abandoned_inflight: any_abandoned_inflight,
        },
        gc_guard,
      )
      .await?;
    if any_partial_write || tail_cancel.has_failed() {
      self.enqueue_repair_durable_or_mem(key).await;
    }
    Ok((meta, if min_margin == u8::MAX { 0 } else { min_margin }))
  }

  /// Returns the configured synchronous fault-domain budget.
  pub fn fault_domain_budget(&self) -> u8 {
    self.state.borrow().cfg.fault_domain_budget
  }

  /// Validates active pools against the configured fault-domain budget.
  pub fn validate_fault_domain_budget(&self) -> PoolResult<u8> {
    validate_cluster_fault_domain(&self.state.borrow())
  }
}
