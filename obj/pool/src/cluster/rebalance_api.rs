//! Cross-pool rebalance primitives: targeted write and CAS relocation.

#[path = "rebalance_scan.rs"]
mod rebalance_scan;
#[path = "rebalance_stream.rs"]
mod rebalance_stream;

use std::rc::Rc;

use anydb_spi_obj::{
  Checksum, ChecksumAlg, CodecKind, ObjErr, ObjKey, ObjMeta, ObjStore, PutCond, PutMatch,
};
use anydb_spi_type::{Epoch, PoolId};
use hio_exec::now_instant;
use hio_sync::KeySlotGuard;
use ihash::hash64;

use super::{PoolCluster, WriteTarget};
use crate::{
  catalog::{
    EntryKind, GcHandoffKind, PersistedGcHandoff, PersistedObjEntry, PersistedTopo, TopoPoolDesc,
    obj_entry_key,
  },
  commit::CatalogBase,
  error::{PoolErr, PoolResult},
  gc::UnpublishedExtentGuard,
  hedged::TailCancelToken,
  io::{CasCommitInput, ChunkWriteReq, PreparedCasWrite, PutEcOpts, loc_to_meta},
  stats::EntryMetrics,
  types::{
    ChunkMeta, MAX_INLINE_ITEM_BYTES, ObjLocator, PoolState, WriteDurabilityPlan,
    chunk_limit_for_profile, drive_fault_domain, verify_confirmed_fault_domain_budget,
  },
};

/// Staged destination object waiting for atomic catalog CAS relocation.
pub(crate) struct StagedPoolObj {
  pub(crate) meta: ObjMeta,
  pub(crate) loc: ObjLocator,
  pub(crate) chunks: Vec<ChunkMeta>,
  pub(crate) inline_data: Option<Vec<u8>>,
  pub(crate) abandoned_inflight: bool,
  pub(crate) needs_repair: bool,
  pub(crate) must_obsolete: bool,
  pub(crate) gc_guard: UnpublishedExtentGuard,
  pub(crate) tail_cancel: Rc<TailCancelToken>,
}

impl<B, M> PoolCluster<B, M> {
  /// Decodes persisted `PTOP` bytes into public [`TopoPoolDesc`] records without creating a pool.
  pub fn decode_topo_pools(raw: &[u8]) -> PoolResult<Vec<TopoPoolDesc>> {
    let topo = PersistedTopo::decode(raw)?;
    Ok(topo.pools.iter().map(TopoPoolDesc::from_meta).collect())
  }

  fn select_target_in_pool(&self, pool_id: PoolId) -> PoolResult<WriteTarget> {
    let mut st = self.state.borrow_mut();
    let pool_idx = *st
      .pool_idx_map
      .get(&pool_id)
      .ok_or(PoolErr::UnknownPool(pool_id))?;
    let pool = &st.pool_li[pool_idx];
    if pool.state == PoolState::Decommissioned {
      return Err(PoolErr::PoolDecommissioned(pool_id));
    }
    if pool.state != PoolState::Active || pool.weight == 0 {
      return Err(PoolErr::NoWritablePool);
    }
    let set_cnt = pool.set_li.len();
    if set_cnt == 0 {
      return Err(PoolErr::EmptyConfig);
    }
    let set_idx = (st.write_cursor as usize) % set_cnt;
    st.write_cursor = st.write_cursor.wrapping_add(1);
    let pool = &st.pool_li[pool_idx];
    Ok(WriteTarget {
      pool_id: pool.pool_id,
      set_id: pool.set_li[set_idx].set_id,
      codec: pool.codec.clone(),
      pool_idx,
      set_idx,
    })
  }

  fn select_relocate_target(
    &self,
    exclude_pool_id: PoolId,
    preferred_pool_id: Option<PoolId>,
  ) -> PoolResult<WriteTarget> {
    if let Some(pref) = preferred_pool_id
      && pref != exclude_pool_id
    {
      return self.select_target_in_pool(pref);
    }
    let mut st = self.state.borrow_mut();
    let mut total_weight = 0_u64;
    for pool in &st.pool_li {
      if pool.pool_id == exclude_pool_id || pool.state != PoolState::Active || pool.weight == 0 {
        continue;
      }
      total_weight += u64::from(pool.weight);
    }
    if total_weight == 0 {
      return Err(PoolErr::NoWritablePool);
    }
    let pick = st.write_cursor % total_weight;
    st.write_cursor = st.write_cursor.wrapping_add(1);
    let mut acc = 0_u64;
    let mut chosen_idx = 0_usize;
    for (idx, pool) in st.pool_li.iter().enumerate() {
      if pool.pool_id == exclude_pool_id || pool.state != PoolState::Active || pool.weight == 0 {
        continue;
      }
      acc += u64::from(pool.weight);
      if pick < acc {
        chosen_idx = idx;
        break;
      }
    }
    let pool = &st.pool_li[chosen_idx];
    if pool.set_li.is_empty() {
      return Err(PoolErr::EmptyConfig);
    }
    let set_idx = (st.write_cursor as usize) % pool.set_li.len();
    Ok(WriteTarget {
      pool_id: pool.pool_id,
      set_id: pool.set_li[set_idx].set_id,
      codec: pool.codec.clone(),
      pool_idx: chosen_idx,
      set_idx,
    })
  }

  fn finish_relocate_stats(&self, prev: Option<EntryMetrics>, next: EntryMetrics) {
    let mut st = self.state.borrow_mut();
    if let Some(needle_bytes) = next.pack_needle_bytes {
      // Relocating an unchanged pack volume preserves reported dead bytes without clamping.
      if let Some(p) = prev
        && p.pack_needle_bytes == Some(needle_bytes)
        && p.orig_len == next.orig_len
      {
        return;
      }
      st.record_pack_put(prev, next.orig_len, needle_bytes);
    } else {
      st.record_ordinary_put(prev, next.orig_len, next.stored, next.phys);
    }
  }
}

impl<B: ObjStore + Clone + 'static, M: ObjStore + Clone + 'static> PoolCluster<B, M> {
  async fn prepare_targeted_write(
    &self,
    key: &ObjKey,
    cond: &PutCond,
    target: WriteTarget,
  ) -> PoolResult<PreparedCasWrite<B>> {
    let epoch = cond.fence.as_ref().map_or(Epoch(0), |fence| fence.epoch);
    let slot = self
      .state
      .borrow()
      .key_locks
      .slot(Rc::<str>::from(key.as_str()));
    let existing = self.load_latest_entry_with_meta_ver(key).await?;
    let base = CatalogBase::new(existing, cond.match_cond)?;
    self.build_prepared_write(epoch, base, slot, target).await
  }

  async fn build_prepared_write(
    &self,
    epoch: Epoch,
    base: CatalogBase,
    slot: KeySlotGuard,
    target: WriteTarget,
  ) -> PoolResult<PreparedCasWrite<B>> {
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

  async fn write_staged_obj(
    &self,
    key: &ObjKey,
    data: &[u8],
    cond: &PutCond,
    prep: &PreparedCasWrite<B>,
    checksum: Checksum,
  ) -> PoolResult<StagedPoolObj> {
    if data.len() <= MAX_INLINE_ITEM_BYTES {
      let loc = ObjLocator {
        pool_id: prep.target.pool_id,
        set_id: prep.target.set_id,
        profile: prep.target.codec.profile(),
        orig_len: data.len() as u64,
        etag: hash64(data) ^ prep.new_ver,
        checksum,
        epoch: prep.epoch,
        version: prep.new_ver,
        codec: CodecKind::Raw,
        high_entropy_hint: cond.high_entropy_hint,
        stream_class: cond.stream_class,
      };
      return Ok(StagedPoolObj {
        meta: loc_to_meta(key.clone(), loc),
        loc,
        chunks: Vec::new(),
        inline_data: Some(data.to_vec()),
        abandoned_inflight: false,
        needs_repair: false,
        must_obsolete: false,
        gc_guard: self.new_noop_gc_guard(key),
        tail_cancel: Rc::clone(&prep.tail_cancel),
      });
    }

    let chunk_limit = chunk_limit_for_profile(prep.target.codec.profile(), cond.stream_class);
    let raw_slices: Vec<&[u8]> = data.chunks(chunk_limit).collect();
    let mut chunk_metas = Vec::with_capacity(raw_slices.len());
    let mut all_high_entropy = !raw_slices.is_empty();
    let mut any_compressed_codec = None;
    let mut any_partial_write = false;
    let mut any_abandoned_inflight = false;
    let single_chunk_crc32c =
      (raw_slices.len() == 1 && checksum.alg == ChecksumAlg::Crc32c).then_some(checksum.value);

    let mut gc_guard =
      self.new_unpublished_guard(key, prep.target.pool_id, prep.target.set_id, prep.new_ver);
    gc_guard.attach_tail_cancel(Rc::clone(&prep.tail_cancel));

    for (chunk_idx, raw_chunk) in raw_slices.iter().enumerate() {
      let attempted = u32::try_from(chunk_idx.saturating_add(1))
        .map_err(|_| PoolErr::Obj(ObjErr::InvalidArg("chunk count overflow".into())))?;
      gc_guard.record_chunk(attempted);
      let out = match self
        .write_chunk_shards(
          key,
          prep,
          ChunkWriteReq {
            chunk_idx,
            raw_chunk,
            cond,
            precomputed_crc32c: single_chunk_crc32c,
          },
        )
        .await
      {
        Ok(out) => out,
        Err((err, abandoned)) => {
          any_abandoned_inflight |= abandoned || chunk_idx > 0;
          return Err(
            self
              .settle_unpublished_guard(&mut gc_guard, any_abandoned_inflight, err)
              .await,
          );
        }
      };
      any_partial_write |= !out.all_written;
      any_abandoned_inflight |= out.abandoned_inflight;
      all_high_entropy &= out.meta.high_entropy_hint;
      if out.meta.codec != CodecKind::Raw && any_compressed_codec.is_none() {
        any_compressed_codec = Some(out.meta.codec);
      }
      chunk_metas.push(out.meta);
    }

    let loc = ObjLocator {
      pool_id: prep.target.pool_id,
      set_id: prep.target.set_id,
      profile: prep.target.codec.profile(),
      orig_len: data.len() as u64,
      etag: hash64(data) ^ prep.new_ver,
      checksum,
      epoch: prep.epoch,
      version: prep.new_ver,
      codec: any_compressed_codec.unwrap_or(CodecKind::Raw),
      high_entropy_hint: cond.high_entropy_hint || all_high_entropy,
      stream_class: cond.stream_class,
    };
    Ok(StagedPoolObj {
      meta: loc_to_meta(key.clone(), loc),
      loc,
      chunks: chunk_metas,
      inline_data: None,
      abandoned_inflight: any_abandoned_inflight,
      needs_repair: any_partial_write,
      must_obsolete: false,
      gc_guard,
      tail_cancel: Rc::clone(&prep.tail_cancel),
    })
  }

  /// Writes `data` directly into the specified active `pool_id` and commits its catalog entry.
  pub async fn put_ec_in_pool(
    &self,
    key: &ObjKey,
    data: &[u8],
    opts: PutEcOpts<'_>,
    pool_id: PoolId,
  ) -> PoolResult<ObjMeta> {
    opts.checksum.verify(data)?;
    let target = self.select_target_in_pool(pool_id)?;
    let prep = self.prepare_targeted_write(key, &opts.cond, target).await?;
    let staged = self
      .write_staged_obj(key, data, &opts.cond, &prep, opts.checksum)
      .await?;
    let tail_cancel = staged.tail_cancel;
    let needs_repair = staged.needs_repair;
    let meta = self
      .commit_cas_entry(
        key,
        CasCommitInput {
          cond: opts.cond,
          base: prep.base,
          slot: prep.slot,
          target: prep.target,
          orig_len: staged.loc.orig_len,
          etag: staged.loc.etag,
          checksum: staged.loc.checksum,
          epoch: prep.epoch,
          new_ver: prep.new_ver,
          obj_codec: staged.loc.codec,
          obj_high_entropy: staged.loc.high_entropy_hint,
          chunks: staged.chunks,
          pack_needle_bytes: None,
          inline_data: staged.inline_data,
          abandoned_inflight: staged.abandoned_inflight,
        },
        staged.gc_guard,
      )
      .await?;
    if needs_repair || tail_cancel.has_failed() {
      self.enqueue_repair_durable_or_mem(key).await;
    }
    Ok(meta)
  }

  /// Stages a migrated copy of `key` on an active pool other than `exclude_pool_id` without
  /// updating the live catalog entry; complete with [`Self::commit_relocate_cas`] or abort with
  /// [`Self::discard_staged_relocate`].
  pub async fn stage_relocate_put(
    &self,
    key: &ObjKey,
    data: &[u8],
    cond: PutCond,
    exclude_pool_id: PoolId,
    preferred_pool_id: Option<PoolId>,
  ) -> PoolResult<ObjMeta> {
    let target = match self.select_relocate_target(exclude_pool_id, preferred_pool_id) {
      Ok(target) => target,
      Err(err @ (PoolErr::UnknownPool(_) | PoolErr::NoWritablePool)) => {
        if self.sync_persisted_topo_if_configured().await?.is_some() {
          self.select_relocate_target(exclude_pool_id, preferred_pool_id)?
        } else {
          return Err(err);
        }
      }
      Err(err) => return Err(err),
    };
    let existing = self.load_latest_entry_with_meta_ver(key).await?;
    let existing_epoch = existing.as_ref().map_or(Epoch(0), |(e, _)| e.loc.epoch);
    let alg = self.state.borrow().cfg.checksum_alg;
    let checksum = Checksum::compute(alg, data);
    let slot = self
      .state
      .borrow()
      .key_locks
      .slot(Rc::<str>::from(key.as_str()));
    let prep = self
      .build_prepared_write(
        existing_epoch,
        CatalogBase::new(existing, PutMatch::Overwrite)?,
        slot,
        target,
      )
      .await?;
    let staged = self
      .write_staged_obj(key, data, &cond, &prep, checksum)
      .await?;
    let meta = staged.meta.clone();
    self
      .state
      .borrow_mut()
      .staged_relocates
      .insert((key.as_str().into(), staged.loc.version), staged);
    Ok(meta)
  }
}

impl<B: ObjStore + Clone, M: ObjStore + Clone> PoolCluster<B, M> {
  /// Atomically switches `key`'s catalog entry from `(src_pool_id, src_version)` to the staged
  /// destination version and enqueues the old pool's shards into GC.
  ///
  /// Returns `Ok(false)` (and queues the staged shards as unpublished orphans) when a concurrent
  /// write or delete changed `key` since it was pinned.
  pub async fn commit_relocate_cas(
    &self,
    key: &ObjKey,
    src_pool_id: PoolId,
    src_version: u64,
    dst_version: u64,
  ) -> PoolResult<bool> {
    let mut staged = self
      .state
      .borrow_mut()
      .staged_relocates
      .remove(&(key.as_str().into(), dst_version))
      .ok_or(PoolErr::Obj(ObjErr::NotFound))?;
    staged.gc_guard.upgrade_to_obsolete();
    let (meta, key_locks) = {
      let st = self.state.borrow();
      (st.meta_store.clone(), st.key_locks.clone())
    };
    let ekey = obj_entry_key(key)?;
    let key_slot = key_locks.slot(Rc::<str>::from(key.as_str()));
    let key_guard = key_slot.lock().await;
    let existing_opt = match self.load_latest_entry_with_meta_ver(key).await {
      Ok(opt) => opt,
      Err(err) => {
        drop(key_guard);
        self.release_staged_orphan(key, staged, false).await;
        return Err(err);
      }
    };
    let Some((existing, meta_ver)) = existing_opt else {
      drop(key_guard);
      self.release_staged_orphan(key, staged, false).await;
      return Ok(false);
    };
    if existing.kind != EntryKind::Live
      || existing.loc.pool_id != src_pool_id
      || existing.loc.version != src_version
    {
      drop(key_guard);
      self.release_staged_orphan(key, staged, false).await;
      return Ok(false);
    }

    let Ok(old_chunks) = u32::try_from(existing.chunks.len()) else {
      drop(key_guard);
      self.release_staged_orphan(key, staged, false).await;
      return Err(PoolErr::Obj(ObjErr::InvalidArg(
        "chunk count overflow".into(),
      )));
    };
    let old_handoff = (old_chunks > 0).then(|| {
      PersistedGcHandoff::from_loc(GcHandoffKind::Obsolete, existing.loc, old_chunks, key)
    });
    if let Some(ref handoff) = old_handoff
      && let Err(err) = self.persist_gc_handoff(key, handoff).await
    {
      drop(key_guard);
      self.release_staged_orphan(key, staged, false).await;
      return Err(err);
    }

    let mut new_loc = staged.loc;
    new_loc.epoch = existing.loc.epoch;
    let prev_metrics = EntryMetrics::from_entry(&existing);
    let new_entry = PersistedObjEntry {
      kind: EntryKind::Live,
      loc: new_loc,
      chunks: staged.chunks.clone(),
      pack_needle_bytes: existing.pack_needle_bytes,
      alg_id: existing.alg_id,
      incompat_flags: existing.incompat_flags,
      stripe_flags: existing.stripe_flags,
      inline_data: staged.inline_data.clone(),
    };
    let next_metrics = EntryMetrics::from_entry(&new_entry);
    let encoded = new_entry.encode();
    let put_cond = PutCond {
      fence: None,
      match_cond: PutMatch::IfVersion(meta_ver),
      codec: new_loc.codec,
      high_entropy_hint: new_loc.high_entropy_hint,
      stream_class: new_loc.stream_class,
    };
    match meta.put(&ekey, &encoded, put_cond).await {
      Ok(_) => {
        staged.gc_guard.disarm();
        if staged.needs_repair || staged.tail_cancel.has_failed() {
          self.enqueue_repair_durable_or_mem(key).await;
        }
        self.finish_relocate_stats(Some(prev_metrics), next_metrics);
        let gc_res = self.replay_key_gc_handoff(key, Some(new_loc.version)).await;
        drop(key_guard);
        gc_res?;
        Ok(true)
      }
      Err(err) => {
        let conflict = matches!(err, ObjErr::VersionConflict { .. } | ObjErr::AlreadyExists);
        let latest = match self.load_latest_entry(key).await {
          Ok(cur) => cur,
          Err(read_err) => {
            drop(key_guard);
            // Outcome is unknown after dual failure; defer via Obsolete so live reads stay safe.
            self.release_staged_orphan(key, staged, true).await;
            return Err(if conflict { read_err } else { err.into() });
          }
        };
        if let Some(ref cur) = latest
          && cur.kind == EntryKind::Live
          && cur.loc.version == new_loc.version
        {
          // A peer may have committed our CAS before the transport returned an error.
          staged.gc_guard.disarm();
          if staged.needs_repair || staged.tail_cancel.has_failed() {
            self.enqueue_repair_durable_or_mem(key).await;
          }
          self.finish_relocate_stats(Some(prev_metrics), next_metrics);
          let gc_res = self.replay_key_gc_handoff(key, Some(new_loc.version)).await;
          drop(key_guard);
          gc_res?;
          return Ok(true);
        }
        if let Some(ref handoff) = old_handoff {
          if let Some(ref cur) = latest
            && cur.kind == EntryKind::Live
            && cur.loc.version == handoff.version
          {
            let _ = self.delete_gc_handoff(key, handoff.version).await;
          } else {
            let skip_ver = latest
              .as_ref()
              .filter(|e| e.kind == EntryKind::Live)
              .map(|e| e.loc.version);
            let _ = self.replay_key_gc_handoff(key, skip_ver).await;
          }
        }
        drop(key_guard);
        let may_have_committed = !conflict
          || latest
            .as_ref()
            .is_none_or(|cur| cur.loc.version > new_loc.version);
        self
          .release_staged_orphan(key, staged, may_have_committed)
          .await;
        if conflict { Ok(false) } else { Err(err.into()) }
      }
    }
  }

  /// Drops a staged destination copy and queues any written shards for GC.
  pub async fn discard_staged_relocate(&self, key: &ObjKey, dst_version: u64) -> PoolResult<()> {
    let staged = self
      .state
      .borrow_mut()
      .staged_relocates
      .remove(&(key.as_str().into(), dst_version));
    if let Some(staged) = staged {
      let obsolete = staged.must_obsolete;
      self.release_staged_orphan(key, staged, obsolete).await;
    }
    Ok(())
  }

  async fn release_staged_orphan(&self, key: &ObjKey, mut staged: StagedPoolObj, obsolete: bool) {
    staged.gc_guard.cancel_tail();
    if self.enqueue_staged_orphan(key, &staged, obsolete).await {
      staged.gc_guard.disarm();
    } else {
      // Preserve Obsolete requirement so a later discard never downgrades grace period.
      staged.must_obsolete |= obsolete;
      if staged.must_obsolete {
        staged.gc_guard.upgrade_to_obsolete();
      }
      self
        .state
        .borrow_mut()
        .staged_relocates
        .insert((key.as_str().into(), staged.loc.version), staged);
    }
  }

  async fn enqueue_staged_orphan(
    &self,
    key: &ObjKey,
    staged: &StagedPoolObj,
    obsolete: bool,
  ) -> bool {
    let Ok(chunk_cnt) = u32::try_from(staged.chunks.len()) else {
      return true;
    };
    if chunk_cnt == 0 {
      return true;
    }
    let kind = if obsolete || staged.must_obsolete {
      GcHandoffKind::Obsolete
    } else {
      GcHandoffKind::unpublished(staged.abandoned_inflight)
    };
    let orphan = PersistedGcHandoff::from_loc(kind, staged.loc, chunk_cnt, key);
    self.enqueue_gc_intent(orphan.as_gc_req(key)).await.is_ok()
      || self.persist_gc_handoff(key, &orphan).await.is_ok()
  }
}
