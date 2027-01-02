//! Compress -> CRC32C -> EC write pipeline, shard fan-out, and CAS catalog commit.

use core::cell::Cell;
use std::rc::Rc;

use anydb_spi_obj::{
  Checksum, ChecksumAlg, CodecKind, DeleteCond, DeleteMatch, FenceReq, MAX_SMALL_OBJ_BYTE, ObjErr,
  ObjKey, ObjMeta, ObjResult, ObjStore, PutCond,
};
use anydb_spi_type::Epoch;
use hio_exec::now_instant;
use hio_sync::KeySlotGuard;
use ihash::hash64;

use super::{
  pipeline::{WRITE_PIPELINE_WINDOW, run_chunk_write_window},
  tail::{TailHandoffReq, settle_write_quorum_outcome},
};
use crate::{
  catalog::{make_chunk_shard_key, obj_entry_key},
  cluster::{PoolCluster, WriteTarget},
  commit::CatalogBase,
  error::{PoolErr, PoolResult},
  hedged::{TailCancelToken, WriteQuorumCfg, join_writes_quorum_with_tail},
  io::{
    CasCommitInput, ChunkWriteOut, ChunkWriteOwnedReq, ChunkWriteReq, PreparedCasWrite, PutEcOpts,
  },
  types::{
    ChunkMeta, MAX_INLINE_ITEM_BYTES, PoolCodec, WriteDurabilityPlan, chunk_limit_for_profile,
    drive_fault_domain, validate_cluster_fault_domain, verify_confirmed_fault_domain_budget,
  },
};

pub(super) struct ShardDispatchBatch {
  pub(super) chunk_idx: usize,
  pub(super) shard_li: Vec<Vec<u8>>,
  pub(super) shard_cond: PutCond,
}

pub(crate) struct PreparedInlineWrite {
  epoch: Epoch,
  base: CatalogBase,
  slot: KeySlotGuard,
  target: WriteTarget,
  new_ver: u64,
}

pub(crate) fn shard_len_within_small_limit(codec: &PoolCodec, len: usize) -> bool {
  let profile = codec.profile();
  if profile.parity_cnt == 0 {
    len <= MAX_SMALL_OBJ_BYTE
  } else {
    profile.shard_len(len as u64) <= MAX_SMALL_OBJ_BYTE as u64
  }
}

pub(crate) fn unary_pack_chunk_limit(codec: &PoolCodec) -> usize {
  let profile = codec.profile();
  if profile.parity_cnt == 0 {
    return MAX_SMALL_OBJ_BYTE;
  }
  let stripe = (profile.stripe_byte as usize).max(1);
  let data_cnt = usize::from(profile.data_cnt).max(1);
  let stripe_shard = (stripe / data_cnt).max(1);
  let mut limit = (MAX_SMALL_OBJ_BYTE / stripe_shard).saturating_mul(stripe);
  while limit > stripe && profile.shard_len(limit as u64) > MAX_SMALL_OBJ_BYTE as u64 {
    limit -= stripe;
  }
  limit.max(stripe)
}

impl<B: ObjStore + Clone, M: ObjStore + Clone> PoolCluster<B, M> {
  pub(crate) async fn verify_fence_precheck(
    &self,
    key: &ObjKey,
    fence: &FenceReq,
  ) -> PoolResult<()> {
    let meta = self.state.borrow().meta_store.clone();
    let ekey = obj_entry_key(key)?;
    // Probe `meta_store` with `IfVersion(0)` so stale epochs fail before writing EC shards,
    // without mutating existing catalog entries or advancing the stored fence epoch.
    let _ = meta
      .delete(
        &ekey,
        DeleteCond {
          fence: Some(fence.clone()),
          match_cond: DeleteMatch::IfVersion(0),
        },
      )
      .await?;
    Ok(())
  }
}

impl<B: ObjStore + Clone + 'static, M: ObjStore + Clone + 'static> PoolCluster<B, M> {
  /// Writes `data` using the cluster's default checksum algorithm into any active pool.
  pub async fn put_ec(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> PoolResult<ObjMeta> {
    let alg = self.state.borrow().cfg.checksum_alg;
    let checksum = Checksum::compute(alg, data);
    self
      .put_ec_normal(
        key,
        data,
        PutEcOpts {
          cond,
          checksum,
          tier: None,
        },
        false,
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
    let alg = self.state.borrow().cfg.checksum_alg;
    let checksum = Checksum::compute(alg, data);
    self
      .put_ec_normal(
        key,
        data,
        PutEcOpts {
          cond,
          checksum,
          tier: Some(tier),
        },
        false,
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
    // Register before the first read, without holding the lock during metadata I/O.
    let slot = self
      .state
      .borrow()
      .key_locks
      .slot(Rc::<str>::from(key.as_str()));
    let existing = self.load_latest_entry_with_meta_ver(key).await?;
    let base = match CatalogBase::new(existing, cond.match_cond) {
      Ok(base) => base,
      Err(err @ (PoolErr::VersionConflict { .. } | PoolErr::Obj(ObjErr::AlreadyExists))) => {
        if let Some(fence) = cond.fence.as_ref() {
          self.verify_fence_precheck(key, fence).await?;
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
    let epoch = if let Some(fence) = cond.fence.as_ref() {
      self.verify_fence_precheck(key, fence).await?;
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
    let existing = self.load_latest_entry_with_meta_ver(key).await?;
    let base = CatalogBase::new(existing, cond.match_cond)?;
    let target = self.select_target_with_topo_sync(tier).await?;
    let (fault_budget, meta_fault_tolerance, domain_li) = {
      let st = self.state.borrow();
      let set = &st.pool_li[target.pool_idx].set_li[target.set_idx];
      let domain_li: Vec<Box<str>> = set
        .drive_li
        .iter()
        .map(|d| Box::from(drive_fault_domain(&d.endpoint)))
        .collect();
      (
        st.cfg.fault_domain_budget,
        st.cfg.meta_fault_tolerance,
        domain_li,
      )
    };
    let domain_ref: Vec<&str> = domain_li.iter().map(Box::as_ref).collect();
    let profile = target.codec.profile();
    let needed = target
      .codec
      .write_quorum(&domain_ref, fault_budget, meta_fault_tolerance)?;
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
        &domain_ref,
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

  pub(super) async fn put_shard(
    drive: B,
    key: ObjKey,
    bytes: Vec<u8>,
    cond: PutCond,
  ) -> ObjResult<ObjMeta> {
    drive.put(&key, &bytes, cond).await
  }

  pub(crate) async fn write_chunk_shards(
    &self,
    key: &ObjKey,
    prep: &PreparedCasWrite<B>,
    req: ChunkWriteReq<'_>,
  ) -> Result<ChunkWriteOut, (PoolErr, bool)> {
    self
      .write_chunk_shards_margin_pool(key, prep, req, Self::put_shard)
      .await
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
    let encoded =
      self.encode_chunk_to_shards(&raw_chunk, cond, &prep.target.codec, precomputed_crc32c);
    self.state.borrow().shard_pool.release(raw_chunk);
    let (chunk_codec, chunk_high_entropy, stored_len, stored_crc, shard_li) =
      encoded.map_err(|err| (err, false))?;
    let shard_cond = PutCond::if_absent()
      .with_codec(CodecKind::Raw)
      .with_high_entropy_hint(chunk_high_entropy)
      .with_stream_class(cond.stream_class);
    let (all_written, margin, abandoned_inflight) = self
      .dispatch_shard_bufs(
        key,
        prep,
        ShardDispatchBatch {
          chunk_idx,
          shard_li,
          shard_cond,
        },
        Self::put_shard,
      )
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
      all_written,
      margin,
      abandoned_inflight,
    })
  }

  pub(super) async fn dispatch_shard_bufs<Fut: Future<Output = ObjResult<ObjMeta>> + 'static>(
    &self,
    key: &ObjKey,
    prep: &PreparedCasWrite<B>,
    batch: ShardDispatchBatch,
    put: fn(B, ObjKey, Vec<u8>, PutCond) -> Fut,
  ) -> Result<(bool, u8, bool), (PoolErr, bool)> {
    let ShardDispatchBatch {
      chunk_idx,
      shard_li,
      shard_cond,
    } = batch;
    let mut put_jobs = Vec::with_capacity(prep.drive_li.len());
    for (shard_idx, ((ep, drive_opt), shard_buf)) in prep.drive_li.iter().zip(shard_li).enumerate()
    {
      let Some(drive) = drive_opt.as_ref() else {
        continue;
      };
      let shard_key = make_chunk_shard_key(
        prep.target.pool_id,
        prep.target.set_id,
        prep.new_ver,
        chunk_idx,
        key,
        shard_idx,
      )
      .map_err(|err| (err, false))?;
      put_jobs.push((
        shard_idx,
        ep.as_ref(),
        drive.clone(),
        shard_key,
        shard_buf,
        shard_cond.clone(),
      ));
    }

    let attempted_all = put_jobs.len() == prep.drive_li.len();
    let profile = prep.target.codec.profile();
    let domains: Vec<&str> = prep.durability.domain_li.iter().map(Box::as_ref).collect();
    let durability = &prep.durability;
    let tail_window = self.adaptive_write_tail_window(&prep.drive_li);
    let saw_cancelled = Rc::new(Cell::new(false));
    let outcome = join_writes_quorum_with_tail(
      WriteQuorumCfg {
        needed: durability.needed,
        tail_window,
      },
      put_jobs
        .into_iter()
        .map(|(shard_idx, ep, drive, shard_key, shard_buf, shard_cond)| {
          let fut = put(drive, shard_key, shard_buf, shard_cond);
          let saw_cancelled = Rc::clone(&saw_cancelled);
          (shard_idx, ep, async move {
            let res = fut.await;
            if matches!(res, Err(ObjErr::Cancelled)) {
              saw_cancelled.set(true);
            }
            res
          })
        }),
      |slots| {
        verify_confirmed_fault_domain_budget(
          profile,
          &domains,
          slots,
          durability.fault_budget,
          durability.meta_fault_tolerance,
        )
        .is_ok()
      },
      |ep, elapsed| self.record_drive_ok(ep, elapsed),
      |ep| self.record_drive_err(ep),
      |ep| self.record_drive_slow(ep),
    )
    .await;

    let settled = settle_write_quorum_outcome(
      outcome,
      profile,
      durability,
      attempted_all,
      saw_cancelled.get(),
    )?;
    if settled.tail_writes.is_empty() {
      return Ok((settled.sync_ok, settled.margin, settled.sync_abandoned));
    }
    let handed_off = self.handoff_write_tails(
      TailHandoffReq {
        key: key.clone(),
        pool_id: prep.target.pool_id,
        set_id: prep.target.set_id,
        version: prep.new_ver,
        tail_cancel: Rc::clone(&prep.tail_cancel),
      },
      settled.tail_writes,
    );
    if handed_off {
      Ok((settled.sync_ok, settled.margin, true))
    } else {
      Ok((false, settled.margin, true))
    }
  }

  pub(super) async fn write_chunk_shards_margin_pool<
    Fut: Future<Output = ObjResult<ObjMeta>> + 'static,
  >(
    &self,
    key: &ObjKey,
    prep: &PreparedCasWrite<B>,
    req: ChunkWriteReq<'_>,
    put: fn(B, ObjKey, Vec<u8>, PutCond) -> Fut,
  ) -> Result<ChunkWriteOut, (PoolErr, bool)> {
    let ChunkWriteReq {
      chunk_idx,
      raw_chunk,
      cond,
      precomputed_crc32c,
    } = req;
    let (chunk_codec, chunk_high_entropy, stored_len, stored_crc, shard_li) = self
      .encode_chunk_to_shards(raw_chunk, cond, &prep.target.codec, precomputed_crc32c)
      .map_err(|err| (err, false))?;

    let shard_cond = PutCond::if_absent()
      .with_codec(CodecKind::Raw)
      .with_high_entropy_hint(chunk_high_entropy)
      .with_stream_class(cond.stream_class);
    let (all_written, margin, abandoned_inflight) = self
      .dispatch_shard_bufs(
        key,
        prep,
        ShardDispatchBatch {
          chunk_idx,
          shard_li,
          shard_cond,
        },
        put,
      )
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
    let prep = self.prepare_inline_cas_write(key, &cond).await?;
    let etag = hash64(data) ^ prep.new_ver;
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
      .put_ec_normal(key, data, opts, true)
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
    self.put_ec_normal(key, data, opts, true).await
  }

  async fn put_ec_normal(
    &self,
    key: &ObjKey,
    data: &[u8],
    opts: PutEcOpts<'_>,
    verify_expected: bool,
  ) -> PoolResult<(ObjMeta, u8)> {
    let PutEcOpts {
      cond,
      checksum: expected,
      tier,
    } = opts;
    if verify_expected {
      expected.verify(data)?;
    }

    let prep = self.prepare_cas_write(key, &cond, tier).await?;
    let chunk_limit = chunk_limit_for_profile(prep.target.codec.profile(), cond.stream_class);
    let raw_slices: Vec<&[u8]> = if data.is_empty() {
      vec![data]
    } else {
      data.chunks(chunk_limit).collect()
    };

    let mut chunk_metas = Vec::with_capacity(raw_slices.len());
    let mut all_high_entropy = !raw_slices.is_empty();
    let mut any_compressed_codec = None;
    let mut any_partial_write = false;
    let mut any_abandoned_inflight = false;
    let mut min_margin = u8::MAX;
    let single_chunk_crc32c =
      (raw_slices.len() == 1 && expected.alg == ChecksumAlg::Crc32c).then_some(expected.value);

    let mut gc_guard =
      self.new_unpublished_guard(key, prep.target.pool_id, prep.target.set_id, prep.new_ver);
    gc_guard.attach_tail_cancel(Rc::clone(&prep.tail_cancel));

    let outputs = if raw_slices.len() == 1 {
      gc_guard.record_chunk(1);
      match self
        .write_chunk_shards_margin_pool(
          key,
          &prep,
          ChunkWriteReq {
            chunk_idx: 0,
            raw_chunk: raw_slices[0],
            cond: &cond,
            precomputed_crc32c: single_chunk_crc32c,
          },
          Self::put_shard,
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
        raw_slices.len(),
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
          self.write_chunk_shards_margin_pool(
            key,
            &prep,
            ChunkWriteReq {
              chunk_idx,
              raw_chunk: raw_slices[chunk_idx],
              cond: &cond,
              precomputed_crc32c: None,
            },
            Self::put_shard,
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

    for out in outputs {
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

    let obj_codec = any_compressed_codec.unwrap_or(CodecKind::Raw);
    let obj_high_entropy = cond.high_entropy_hint || all_high_entropy;
    let etag = hash64(data) ^ prep.new_ver;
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
          checksum: expected,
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
