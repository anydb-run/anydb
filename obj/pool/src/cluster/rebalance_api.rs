//! Cross-pool rebalance primitives: pool-filtered list/read, targeted write, and CAS relocation.

use std::rc::Rc;

use anydb_spi_obj::{
  Checksum, ChecksumAlg, CodecKind, ListCursor, ListPage, ListPageReq, ObjData, ObjErr, ObjKey,
  ObjMeta, ObjStore, PutCond, PutMatch, ReadPageReq,
};
use anydb_spi_type::{Epoch, PoolId};
use hio_exec::now_instant;
use hio_sync::KeySlotGuard;
use ihash::hash64;

use super::{PoolCluster, WriteTarget};
use crate::{
  catalog::{
    EntryKind, GcHandoffKind, OBJ_ENTRY_PREFIX, PersistedGcHandoff, PersistedObjEntry,
    PersistedTopo, TopoPoolDesc, obj_entry_key,
  },
  commit::CatalogBase,
  error::{PoolErr, PoolResult},
  io::{CasCommitInput, ChunkWriteReq, PreparedCasWrite, PutEcOpts, loc_to_meta},
  stats::EntryMetrics,
  types::{
    ChunkMeta, MAX_INLINE_ITEM_BYTES, ObjLocator, POOL_ALG_EC_SIMD, PoolState, WriteDurabilityPlan,
    chunk_limit_for_profile, drive_fault_domain, entry_storage_metrics,
    verify_confirmed_fault_domain_budget,
  },
};

const MAX_FILTERED_SCAN_ROWS: usize = 4096;

/// Staged destination object waiting for atomic catalog CAS relocation.
pub(crate) struct StagedPoolObj {
  pub(crate) meta: ObjMeta,
  pub(crate) loc: ObjLocator,
  pub(crate) chunks: Vec<ChunkMeta>,
  pub(crate) inline_data: Option<Vec<u8>>,
  pub(crate) abandoned_inflight: bool,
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

  fn finish_relocate_stats(
    &self,
    prev: Option<EntryMetrics>,
    orig_len: u64,
    new_stored: u64,
    new_phys: u64,
  ) {
    let mut st = self.state.borrow_mut();
    st.record_ordinary_put(prev, orig_len, new_stored, new_phys);
  }
}

impl<B: ObjStore + Clone, M: ObjStore + Clone> PoolCluster<B, M> {
  /// Lists live objects residing in `pool_id` matching `req.prefix` in key order.
  pub async fn list_page_in_pool(
    &self,
    pool_id: PoolId,
    req: &ListPageReq,
  ) -> PoolResult<ListPage> {
    if req.limit == 0 {
      return Ok(ListPage {
        item_li: Vec::new(),
        next_cursor: None,
        truncated: false,
      });
    }
    let meta = self.state.borrow().meta_store.clone();
    let want = req.limit.saturating_add(1);
    let scan_cap = req
      .limit
      .saturating_mul(16)
      .clamp(256, MAX_FILTERED_SCAN_ROWS);
    let mut scan = ListPageReq {
      prefix: format!("{OBJ_ENTRY_PREFIX}{}", req.prefix).into(),
      start_after: req
        .start_after
        .as_ref()
        .map(|c| ListCursor::new(format!("{OBJ_ENTRY_PREFIX}{}", c.as_str()))),
      limit: want.min(ReadPageReq::MAX_ITEM),
    };
    let mut item_li = Vec::with_capacity(scan.limit);
    let mut scanned = 0_usize;
    let mut last_logical: Option<ListCursor> = None;
    let mut catalog_truncated = false;
    while item_li.len() < want && scanned < scan_cap {
      let page = meta.read_page(ReadPageReq::Scan(&scan)).await?;
      let mut prev = scan.start_after.as_ref().map(ListCursor::as_str);
      for row in &page.item_li {
        scanned = scanned.saturating_add(1);
        let raw = row.meta.key.as_str();
        if !raw.starts_with(scan.prefix.as_ref()) || prev.is_some_and(|p| raw <= p) {
          return Err(ObjErr::Protocol("invalid catalog page order".into()).into());
        }
        prev = Some(raw);
        let logical_raw = &raw[OBJ_ENTRY_PREFIX.len()..];
        let key = ObjKey::parse(logical_raw)?;
        last_logical = Some(ListCursor::new(logical_raw));
        let entry = PersistedObjEntry::decode(&row.data)?;
        if entry.kind == EntryKind::Live && entry.loc.pool_id == pool_id {
          item_li.push(loc_to_meta(key, entry.loc));
          if item_li.len() == want {
            break;
          }
        }
        if scanned >= scan_cap {
          break;
        }
      }
      let Some(next) = page.next_cursor else {
        catalog_truncated = false;
        break;
      };
      if page.item_li.is_empty() || prev != Some(next.as_str()) {
        return Err(ObjErr::Protocol("invalid catalog page cursor".into()).into());
      }
      catalog_truncated = true;
      scan.start_after = Some(next);
      scan.limit = ReadPageReq::MAX_ITEM;
    }

    if item_li.len() > req.limit {
      item_li.pop();
      let next_cursor = item_li.last().map(|m| ListCursor::new(m.key.as_str()));
      return Ok(ListPage {
        item_li,
        next_cursor,
        truncated: true,
      });
    }
    let truncated = catalog_truncated;
    let next_cursor = truncated.then_some(last_logical).flatten();
    Ok(ListPage {
      item_li,
      next_cursor,
      truncated,
    })
  }

  /// Performs a fresh full catalog scan to report whether any live object references `pool_id`.
  pub async fn has_live_objects_in_pool(&self, pool_id: PoolId) -> PoolResult<bool> {
    let mut cursor: Option<ListCursor> = None;
    loop {
      let page = self
        .list_page_in_pool(
          pool_id,
          &ListPageReq {
            prefix: "".into(),
            start_after: cursor,
            limit: 64,
          },
        )
        .await?;
      if !page.item_li.is_empty() {
        return Ok(true);
      }
      if !page.truncated {
        return Ok(false);
      }
      let Some(next) = page.next_cursor else {
        return Ok(false);
      };
      cursor = Some(next);
    }
  }

  /// Reads metadata for `key` only when its latest committed entry resides in `pool_id`.
  pub async fn head_ec_in_pool(&self, key: &ObjKey, pool_id: PoolId) -> PoolResult<ObjMeta> {
    let loc = self
      .locator_async(key)
      .await?
      .filter(|l| l.pool_id == pool_id)
      .ok_or(PoolErr::Obj(ObjErr::NotFound))?;
    Ok(loc_to_meta(key.clone(), loc))
  }

  /// Reads metadata for `key` only when its latest committed entry resides outside `excluded`.
  pub async fn head_ec_outside_pool(
    &self,
    key: &ObjKey,
    excluded_pool_id: PoolId,
  ) -> PoolResult<ObjMeta> {
    let loc = self
      .locator_async(key)
      .await?
      .filter(|l| l.pool_id != excluded_pool_id)
      .ok_or(PoolErr::Obj(ObjErr::NotFound))?;
    Ok(loc_to_meta(key.clone(), loc))
  }

  /// Reads payload and metadata for `key` only when it currently resides in `pool_id`.
  pub async fn get_ec_data_in_pool(&self, key: &ObjKey, pool_id: PoolId) -> PoolResult<ObjData> {
    let (loc, data) = self.get_ec_versioned(key).await?;
    if loc.pool_id != pool_id {
      return Err(PoolErr::Obj(ObjErr::NotFound));
    }
    Ok(ObjData {
      meta: loc_to_meta(key.clone(), loc),
      data,
    })
  }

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
      });
    }

    let chunk_limit = chunk_limit_for_profile(prep.target.codec.profile(), cond.stream_class);
    let raw_slices: Vec<&[u8]> = data.chunks(chunk_limit).collect();
    let mut chunk_metas = Vec::with_capacity(raw_slices.len());
    let mut all_high_entropy = !raw_slices.is_empty();
    let mut any_compressed_codec = None;
    let mut any_abandoned_inflight = false;
    let single_chunk_crc32c =
      (raw_slices.len() == 1 && checksum.alg == ChecksumAlg::Crc32c).then_some(checksum.value);

    for (chunk_idx, raw_chunk) in raw_slices.iter().enumerate() {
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
          let attempted = u32::try_from(chunk_idx.saturating_add(1))
            .map_err(|_| PoolErr::Obj(ObjErr::InvalidArg("chunk count overflow".into())))?;
          return Err(
            self
              .enqueue_unpublished_orphan(
                key,
                (prep.target.pool_id, prep.target.set_id),
                prep.new_ver,
                attempted,
                any_abandoned_inflight,
                err,
              )
              .await,
          );
        }
      };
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
    self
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
      )
      .await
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
    let staged = self
      .state
      .borrow_mut()
      .staged_relocates
      .remove(&(key.as_str().into(), dst_version))
      .ok_or(PoolErr::Obj(ObjErr::NotFound))?;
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
        self.enqueue_staged_orphan(key, &staged, false).await;
        return Err(err);
      }
    };
    let Some((existing, meta_ver)) = existing_opt else {
      drop(key_guard);
      self.enqueue_staged_orphan(key, &staged, false).await;
      return Ok(false);
    };
    if existing.kind != EntryKind::Live
      || existing.loc.pool_id != src_pool_id
      || existing.loc.version != src_version
    {
      drop(key_guard);
      self.enqueue_staged_orphan(key, &staged, false).await;
      return Ok(false);
    }

    let Ok(old_chunks) = u32::try_from(existing.chunks.len()) else {
      drop(key_guard);
      self.enqueue_staged_orphan(key, &staged, false).await;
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
      self.enqueue_staged_orphan(key, &staged, false).await;
      return Err(err);
    }

    let mut new_loc = staged.loc;
    new_loc.epoch = existing.loc.epoch;
    let inline_len = staged.inline_data.as_deref().map(<[u8]>::len);
    let (new_stored, new_phys) = entry_storage_metrics(new_loc.profile, &staged.chunks, inline_len);
    let prev_metrics = EntryMetrics::from_entry(&existing);
    let new_entry = PersistedObjEntry {
      kind: EntryKind::Live,
      loc: new_loc,
      chunks: staged.chunks.clone(),
      pack_needle_bytes: None,
      alg_id: POOL_ALG_EC_SIMD,
      incompat_flags: 0,
      stripe_flags: 0,
      inline_data: staged.inline_data.clone(),
    };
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
        self.finish_relocate_stats(Some(prev_metrics), new_loc.orig_len, new_stored, new_phys);
        let gc_res = self.replay_key_gc_handoff(key, Some(new_loc.version)).await;
        drop(key_guard);
        gc_res?;
        Ok(true)
      }
      Err(err) => {
        let conflict = matches!(err, ObjErr::VersionConflict { .. } | ObjErr::AlreadyExists);
        let latest = match self.load_latest_entry(key).await {
          Ok(cur) => cur,
          Err(read_err) if conflict => return Err(read_err),
          Err(_) => return Err(err.into()),
        };
        if let Some(ref cur) = latest
          && cur.kind == EntryKind::Live
          && cur.loc.version == new_loc.version
        {
          // A peer may have committed our CAS before the transport returned an error.
          self.finish_relocate_stats(Some(prev_metrics), new_loc.orig_len, new_stored, new_phys);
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
        let may_have_committed = latest
          .as_ref()
          .is_some_and(|cur| cur.loc.version > new_loc.version);
        self
          .enqueue_staged_orphan(key, &staged, may_have_committed)
          .await;
        if conflict { Ok(false) } else { Err(err.into()) }
      }
    }
  }

  /// Drops a staged destination copy and queues any written shards for unpublished GC.
  pub async fn discard_staged_relocate(&self, key: &ObjKey, dst_version: u64) -> PoolResult<()> {
    let staged = self
      .state
      .borrow_mut()
      .staged_relocates
      .remove(&(key.as_str().into(), dst_version));
    if let Some(staged) = staged {
      self.enqueue_staged_orphan(key, &staged, false).await;
    }
    Ok(())
  }

  async fn enqueue_staged_orphan(&self, key: &ObjKey, staged: &StagedPoolObj, obsolete: bool) {
    let Ok(chunk_cnt) = u32::try_from(staged.chunks.len()) else {
      return;
    };
    if chunk_cnt == 0 {
      return;
    }
    let kind = if obsolete {
      GcHandoffKind::Obsolete
    } else {
      GcHandoffKind::unpublished(staged.abandoned_inflight)
    };
    let orphan = PersistedGcHandoff::from_loc(kind, staged.loc, chunk_cnt, key);
    let _ = self.enqueue_or_persist_gc_handoff(key, &orphan).await;
  }
}
