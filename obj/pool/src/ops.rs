//! Pool cluster deletion, epoch fencing, paginated listing, and [`ObjStore`] trait bridge.

use core::time::Duration;
use std::rc::Rc;

use anydb_spi_obj::{
  CodecKind, DeleteCond, DeleteMatch, ListCursor, ListPage, ListPageReq, ObjData, ObjErr, ObjKey,
  ObjMeta, ObjReadSession, ObjResult, ObjStorageStats, ObjStore, PackSealResult, PackWriteItem,
  PackedNeedleRef as SpiPackedNeedleRef, PutCond, PutMatch, RangeSpec, ReadPageReq,
};
use anydb_spi_type::Epoch;
use hio_exec::{now_instant, yield_now};
use ihash::hash128;

use crate::{
  catalog::{
    EntryKind, GcHandoffKind, OBJ_ENTRY_PREFIX, PersistedGcHandoff, PersistedObjEntry,
    obj_entry_key, obj_pool_idx_key,
  },
  cluster::PoolCluster,
  error::{PoolErr, PoolResult},
  io::loc_to_meta,
  pack::{PackedNeedleRef, PackedSealMeta},
  stats::EntryMetrics,
  types::{ObjLocator, POOL_ALG_EC_SIMD},
};

#[inline]
const fn from_spi_needle(needle: SpiPackedNeedleRef) -> PackedNeedleRef {
  PackedNeedleRef {
    blob_id: needle.blob_id,
    pack_id: needle.pack_id,
    offset: needle.offset,
    len: needle.len,
  }
}

#[inline]
const fn to_spi_needle(needle: PackedNeedleRef) -> SpiPackedNeedleRef {
  SpiPackedNeedleRef {
    blob_id: needle.blob_id,
    pack_id: needle.pack_id,
    offset: needle.offset,
    len: needle.len,
  }
}

fn to_spi_seal_result(sealed: PackedSealMeta) -> PackSealResult {
  PackSealResult {
    meta: sealed.meta,
    pack_id: sealed.pack_id,
    live_bytes: sealed.live_bytes,
    needles: sealed.needles.into_iter().map(to_spi_needle).collect(),
  }
}

/// Bounded single-step catalog scan outcome returned by [`PoolCluster::list_page_ec_step`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ListPageStep {
  /// Ordered live object metadata collected in this step (up to `req.limit`).
  pub page: ListPage,
  /// Furthest logical key scanned before the first live item in `page`, or `cursor_progress` when empty.
  pub pre_live_cursor: Option<ListCursor>,
  /// Furthest logical key scanned in this step (live or tombstone), safe as a resume cursor.
  pub cursor_progress: Option<ListCursor>,
  /// True when the scan stopped early due to `max_raw_pages` or `max_dur` before reaching `req.limit` or EOF.
  pub exhausted_budget: bool,
  /// Number of raw catalog pages read from `meta_store` during this step.
  pub raw_pages_scanned: usize,
  /// Number of raw catalog rows (live + tombstone) examined during this step.
  pub raw_rows_scanned: usize,
}

#[derive(Clone, Copy)]
enum PackDeleteReclaim {
  None,
  AllNeedles,
  Exact(u64),
}

impl<B: ObjStore + Clone, M: ObjStore + Clone> PoolCluster<B, M> {
  /// Deletes `key` with atomic `cond` (`fence` epoch and optional exact `expected_version`),
  /// removing the authoritative `sys/pool/obj/` entry while queueing obsolete EC
  /// shards under `sys/pool/gc/` for deferred reclamation by [`PoolCluster::run_gc_pass`].
  pub async fn delete_ec_with_cond(&self, key: &ObjKey, cond: DeleteCond) -> PoolResult<bool> {
    self
      .delete_ec_with_cond_inner(key, cond, PackDeleteReclaim::None)
      .await
  }

  /// Deletes a retired empty pack volume whose needles were already reported dead via
  /// [`Self::record_pack_stat_delta`], absorbing those dead bytes atomically.
  pub(crate) async fn delete_empty_pack_ec_with_cond(
    &self,
    key: &ObjKey,
    cond: DeleteCond,
  ) -> PoolResult<bool> {
    self
      .delete_ec_with_cond_inner(key, cond, PackDeleteReclaim::AllNeedles)
      .await
  }

  /// Deletes a compacted source pack volume while atomically absorbing `reclaimed_dead` bytes
  /// from `pack_dead_reported_bytes` before clamping against remaining pack needles.
  pub(crate) async fn delete_ec_with_cond_reclaiming(
    &self,
    key: &ObjKey,
    cond: DeleteCond,
    reclaimed_dead: u64,
  ) -> PoolResult<bool> {
    self
      .delete_ec_with_cond_inner(key, cond, PackDeleteReclaim::Exact(reclaimed_dead))
      .await
  }

  async fn delete_ec_with_cond_inner(
    &self,
    key: &ObjKey,
    cond: DeleteCond,
    reclaim: PackDeleteReclaim,
  ) -> PoolResult<bool> {
    let (meta, key_locks) = {
      let st = self.state.borrow();
      (st.meta_store.clone(), st.key_locks.clone())
    };
    let ekey = obj_entry_key(key)?;
    loop {
      let Some((existing, meta_ver)) = self.load_latest_entry_with_meta_ver(key).await? else {
        if cond.fence.is_some() {
          let _ = meta
            .delete(
              &ekey,
              DeleteCond {
                fence: cond.fence.clone(),
                match_cond: DeleteMatch::IfVersion(0),
              },
            )
            .await?;
        }
        return Ok(false);
      };
      if existing.kind == EntryKind::Tombstone {
        let key_slot = key_locks.slot(Rc::<str>::from(key.as_str()));
        let key_guard = key_slot.lock().await;
        if let Some((cur, cur_ver)) = self.load_latest_entry_with_meta_ver(key).await? {
          if cur.kind != EntryKind::Tombstone {
            drop(key_guard);
            drop(key_slot);
            continue;
          }
          self.replay_key_gc_handoff(key, None).await?;
          if cur_ver == meta_ver {
            let _ = meta
              .delete(
                &ekey,
                DeleteCond {
                  fence: cond.fence.clone(),
                  match_cond: DeleteMatch::IfVersion(cur_ver),
                },
              )
              .await?;
          } else if cond.fence.is_some() {
            let _ = meta
              .delete(
                &ekey,
                DeleteCond {
                  fence: cond.fence.clone(),
                  match_cond: DeleteMatch::IfVersion(0),
                },
              )
              .await?;
          }
        } else if cond.fence.is_some() {
          let _ = meta
            .delete(
              &ekey,
              DeleteCond {
                fence: cond.fence.clone(),
                match_cond: DeleteMatch::IfVersion(0),
              },
            )
            .await?;
        }
        drop(key_guard);
        return Ok(false);
      }
      if let DeleteMatch::IfVersion(want_ver) = cond.match_cond
        && existing.loc.version != want_ver
      {
        if cond.fence.is_some() {
          let _ = meta
            .delete(
              &ekey,
              DeleteCond {
                fence: cond.fence.clone(),
                match_cond: DeleteMatch::IfVersion(0),
              },
            )
            .await?;
        }
        return Err(PoolErr::VersionConflict {
          expected: want_ver,
          actual: existing.loc.version,
        });
      }
      let chunk_cnt = u32::try_from(existing.chunks.len())
        .map_err(|_| PoolErr::Obj(ObjErr::InvalidArg("chunk count overflow".into())))?;
      let handoff = (chunk_cnt > 0).then(|| {
        PersistedGcHandoff::from_loc(GcHandoffKind::Obsolete, existing.loc, chunk_cnt, key)
      });
      let new_ver = self.allocate_version(existing.loc.version).await?;
      let mut tomb_loc = existing.loc;
      tomb_loc.version = new_ver;
      tomb_loc.orig_len = 0;
      let encoded = PersistedObjEntry {
        kind: EntryKind::Tombstone,
        loc: tomb_loc,
        chunks: Vec::new(),
        pack_needle_bytes: None,
        alg_id: POOL_ALG_EC_SIMD,
        incompat_flags: 0,
        stripe_flags: 0,
        inline_data: None,
      }
      .encode();

      let key_slot = key_locks.slot(Rc::<str>::from(key.as_str()));
      let key_guard = key_slot.lock().await;
      if let Some(ref pending) = handoff {
        self.persist_gc_handoff(key, pending).await?;
      }
      match meta
        .put(
          &ekey,
          &encoded,
          PutCond {
            fence: cond.fence.clone(),
            match_cond: PutMatch::IfVersion(meta_ver),
            codec: CodecKind::Raw,
            high_entropy_hint: false,
            stream_class: Default::default(),
          },
        )
        .await
      {
        Ok(tomb_meta) => {
          {
            let mut st = self.state.borrow_mut();
            let metrics = EntryMetrics::from_entry(&existing);
            let reclaimed_dead = match reclaim {
              PackDeleteReclaim::None => 0,
              PackDeleteReclaim::AllNeedles => metrics.pack_needle_bytes.unwrap_or(0),
              PackDeleteReclaim::Exact(dead) => dead,
            };
            st.record_entry_delete(metrics, reclaimed_dead);
          }
          if let Some(ref pending) = handoff {
            self.promote_gc_handoff(key, pending).await?;
          }
          let _ = meta
            .delete(
              &ekey,
              DeleteCond {
                fence: cond.fence.clone(),
                match_cond: DeleteMatch::IfVersion(tomb_meta.version),
              },
            )
            .await?;
          let idx_key = obj_pool_idx_key(existing.loc.pool_id, key)?;
          match meta.delete(&idx_key, DeleteCond::any()).await {
            Ok(_) | Err(ObjErr::NotFound) => {}
            Err(_err) => {
              let mut st = self.state.borrow_mut();
              st.pool_idx_err_cnt = st.pool_idx_err_cnt.saturating_add(1);
            }
          }
          drop(key_guard);
          if !matches!(reclaim, PackDeleteReclaim::None) {
            self.flush_aux_if_dirty().await?;
          }
          return Ok(true);
        }
        Err(ObjErr::VersionConflict { actual, .. }) => {
          let latest = if handoff.is_some() || matches!(cond.match_cond, DeleteMatch::IfVersion(_))
          {
            self.load_latest_entry(key).await?
          } else {
            None
          };
          if let Some(ref pending) = handoff {
            if latest
              .as_ref()
              .is_some_and(|e| e.kind == EntryKind::Live && e.loc.version == pending.version)
            {
              let _ = self.delete_gc_handoff(key, pending.version).await;
            } else {
              let _ = self.promote_gc_handoff(key, pending).await;
            }
          }
          drop(key_guard);
          if let DeleteMatch::IfVersion(want_ver) = cond.match_cond {
            let logical_actual = latest
              .filter(|e| e.kind == EntryKind::Live)
              .map_or(actual, |e| e.loc.version);
            return Err(PoolErr::VersionConflict {
              expected: want_ver,
              actual: logical_actual,
            });
          }
        }
        Err(err) => {
          if let Some(ref pending) = handoff
            && matches!(
              self.load_latest_entry(key).await,
              Ok(Some(e)) if e.kind == EntryKind::Live && e.loc.version == pending.version
            )
          {
            let _ = self.delete_gc_handoff(key, pending.version).await;
          }
          return Err(err.into());
        }
      }
    }
  }

  /// Deletes `key` (optionally guarded by exact `expected_version`).
  pub async fn delete_ec_if_version(
    &self,
    key: &ObjKey,
    expected_version: Option<u64>,
  ) -> PoolResult<bool> {
    let cond = match expected_version {
      Some(ver) => DeleteCond::if_version(ver),
      None => DeleteCond::any(),
    };
    self.delete_ec_with_cond(key, cond).await
  }

  /// Removes `key` from `meta_store`'s live object prefix.
  pub async fn delete_ec(&self, key: &ObjKey) -> PoolResult<bool> {
    self.delete_ec_if_version(key, None).await
  }

  /// Advances the fencing epoch strictly monotonically using `meta_store` as the single authority.
  pub async fn fence_epoch_async(&self, scope: &str, epoch: Epoch) -> PoolResult<Epoch> {
    let meta = self.state.borrow().meta_store.clone();
    Ok(meta.fence_epoch(scope, epoch).await?)
  }

  /// Reads the latest committed locator for `key` directly from the persistent catalog.
  pub async fn locator_async(&self, key: &ObjKey) -> PoolResult<Option<ObjLocator>> {
    Ok(match self.load_latest_entry(key).await? {
      Some(entry) if entry.kind == EntryKind::Live => Some(entry.loc),
      _ => None,
    })
  }

  /// Reads metadata for the latest committed version of `key`.
  pub async fn head_ec(&self, key: &ObjKey) -> PoolResult<ObjMeta> {
    let loc = self
      .locator_async(key)
      .await?
      .ok_or(PoolErr::Obj(ObjErr::NotFound))?;
    Ok(loc_to_meta(key.clone(), loc))
  }

  /// Returns a canonical non-zero 16-byte cluster identity derived from the attached
  /// pool topology (`pool_id`, `K+M` profile, `set_id`, and ordered drive endpoints).
  #[must_use]
  pub fn cluster_identity(&self) -> Option<[u8; 16]> {
    let mut st = self.state.borrow_mut();
    if st.pool_li.is_empty() {
      return None;
    }
    if let Some(id) = st.identity_cache {
      return Some(id);
    }
    let mut buf = Vec::new();
    buf.extend_from_slice(b"ec-pool-v1");
    for pool in &st.pool_li {
      let profile = pool.codec.profile();
      buf.extend_from_slice(&pool.pool_id.0.to_le_bytes());
      buf.push(profile.data_cnt);
      buf.push(profile.parity_cnt);
      for set in &pool.set_li {
        buf.extend_from_slice(&set.set_id.0.to_le_bytes());
        for drive in &set.drive_li {
          let ep = drive.endpoint.as_bytes();
          buf.extend_from_slice(&(ep.len() as u32).to_le_bytes());
          buf.extend_from_slice(ep);
        }
      }
    }
    let mut out = hash128(&buf).to_le_bytes();
    if out == [0; 16] {
      out[0] = 1;
    }
    st.identity_cache = Some(out);
    Some(out)
  }

  /// Lists live objects matching `req.prefix` strictly after `req.start_after` in key order.
  ///
  /// Project only the authoritative CAS records. Older auxiliary summaries may
  /// be missing or stale, including the final segment of a sealed WAL.
  pub async fn list_page_ec(&self, req: &ListPageReq) -> PoolResult<ListPage> {
    self
      .list_page_ec_inner(req, None, None)
      .await
      .map(|step| step.page)
  }

  /// Executes a bounded single-step catalog scan for background scrubbers, capping raw
  /// metadata pages read (`max_raw_pages`) and elapsed time (`max_dur`) per call.
  pub async fn list_page_ec_step(
    &self,
    req: &ListPageReq,
    max_raw_pages: usize,
    max_dur: Option<Duration>,
  ) -> PoolResult<ListPageStep> {
    self
      .list_page_ec_inner(req, Some(max_raw_pages), max_dur)
      .await
  }

  async fn list_page_ec_inner(
    &self,
    req: &ListPageReq,
    max_raw_pages: Option<usize>,
    max_dur: Option<Duration>,
  ) -> PoolResult<ListPageStep> {
    if req.limit == 0 {
      return Ok(ListPageStep {
        page: ListPage {
          item_li: Vec::new(),
          next_cursor: None,
          truncated: false,
        },
        pre_live_cursor: req.start_after.clone(),
        cursor_progress: req.start_after.clone(),
        exhausted_budget: false,
        raw_pages_scanned: 0,
        raw_rows_scanned: 0,
      });
    }
    let meta = self.state.borrow().meta_store.clone();
    let want = req.limit.saturating_add(1);
    let page_budget = max_raw_pages.map(|n| n.max(1));
    let start_at = now_instant();
    let mut scan = ListPageReq {
      prefix: format!("{OBJ_ENTRY_PREFIX}{}", req.prefix).into(),
      start_after: req
        .start_after
        .as_ref()
        .map(|c| ListCursor::new(format!("{OBJ_ENTRY_PREFIX}{}", c.as_str()))),
      limit: want.min(ReadPageReq::MAX_ITEM),
    };
    let mut item_li = Vec::with_capacity(scan.limit);
    let mut raw_pages_scanned = 0_usize;
    let mut raw_rows_scanned = 0_usize;
    let mut pre_live_raw: Option<String> = None;
    let mut last_raw_logical: Option<String> = None;
    let mut exhausted_budget = false;

    while item_li.len() < want {
      if raw_pages_scanned > 0 {
        yield_now().await;
      }
      let page = meta.read_page(ReadPageReq::Scan(&scan)).await?;
      raw_pages_scanned = raw_pages_scanned.saturating_add(1);
      let mut prev = scan.start_after.as_ref().map(ListCursor::as_str);
      for row in &page.item_li {
        let raw = row.meta.key.as_str();
        if !raw.starts_with(scan.prefix.as_ref()) || prev.is_some_and(|p| raw <= p) {
          return Err(ObjErr::Protocol("invalid catalog page order".into()).into());
        }
        prev = Some(raw);
        raw_rows_scanned = raw_rows_scanned.saturating_add(1);
        let logical_raw = &raw[OBJ_ENTRY_PREFIX.len()..];
        let entry = PersistedObjEntry::decode(&row.data)?;
        if entry.kind == EntryKind::Live {
          if item_li.is_empty() {
            pre_live_raw = last_raw_logical.clone();
          }
          let key = ObjKey::parse(logical_raw)?;
          item_li.push(loc_to_meta(key, entry.loc));
          if item_li.len() == want {
            break;
          }
        }
        last_raw_logical = Some(logical_raw.to_owned());
      }
      if item_li.len() == want {
        break;
      }
      let Some(next) = page.next_cursor else { break };
      if page.item_li.is_empty() || prev != Some(next.as_str()) {
        return Err(ObjErr::Protocol("invalid catalog page cursor".into()).into());
      }
      let hit_page_cap = page_budget.is_some_and(|cap| raw_pages_scanned >= cap);
      let elapsed = now_instant().saturating_duration_since(start_at);
      let hit_dur_cap =
        max_dur.is_some_and(|dur| elapsed >= dur || (!item_li.is_empty() && elapsed >= dur / 2));
      if hit_page_cap || hit_dur_cap {
        exhausted_budget = true;
        break;
      }
      scan.start_after = Some(next);
      scan.limit = (want - item_li.len()).min(ReadPageReq::MAX_ITEM);
    }

    let truncated = item_li.len() > req.limit;
    if truncated {
      item_li.pop();
    }
    let next_cursor = truncated
      .then(|| item_li.last().map(|m| ListCursor::new(m.key.as_str())))
      .flatten();
    let cursor_progress = if truncated {
      next_cursor.clone()
    } else {
      last_raw_logical.map(ListCursor::new)
    };
    let pre_live_cursor = if item_li.is_empty() {
      cursor_progress.clone()
    } else {
      pre_live_raw.map(ListCursor::new)
    };
    Ok(ListPageStep {
      page: ListPage {
        item_li,
        next_cursor,
        truncated,
      },
      pre_live_cursor,
      cursor_progress,
      exhausted_budget,
      raw_pages_scanned,
      raw_rows_scanned,
    })
  }
}

impl<B: ObjStore + Clone + 'static, M: ObjStore + Clone + 'static> ObjStore for PoolCluster<B, M> {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    Box::pin(self.put_tiered(key, data, cond))
      .await
      .map_err(ObjErr::from)
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    Box::pin(self.get_ec_data(key)).await.map_err(ObjErr::from)
  }

  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    Box::pin(self.range_read_ec(key, range))
      .await
      .map_err(ObjErr::from)
  }

  async fn head(&self, key: &ObjKey) -> ObjResult<ObjMeta> {
    Box::pin(self.head_ec(key)).await.map_err(ObjErr::from)
  }

  async fn delete(&self, key: &ObjKey, cond: DeleteCond) -> ObjResult<bool> {
    match Box::pin(self.delete_ec_with_cond(key, cond)).await {
      Ok(deleted) => Ok(deleted),
      Err(PoolErr::VersionConflict { .. }) => Ok(false),
      Err(err) => Err(ObjErr::from(err)),
    }
  }

  async fn open_read_session(&self, key: &ObjKey) -> ObjResult<ObjReadSession> {
    let Some((entry, raw)) = Box::pin(self.load_latest_raw_entry(key))
      .await
      .map_err(ObjErr::from)?
    else {
      return Err(ObjErr::NotFound);
    };
    if entry.kind != EntryKind::Live {
      return Err(ObjErr::NotFound);
    }
    Ok(ObjReadSession::with_locator(key.clone(), raw))
  }

  async fn range_read_with_session(
    &self,
    session: &ObjReadSession,
    range: RangeSpec,
  ) -> ObjResult<Vec<u8>> {
    let Some(raw) = session.locator_bytes() else {
      return self.range_read(session.key(), range).await;
    };
    let entry = PersistedObjEntry::decode(raw).map_err(ObjErr::from)?;
    if entry.kind != EntryKind::Live {
      return Err(ObjErr::NotFound);
    }
    let target = match self.build_read_target(entry.clone()) {
      Ok(target) => target,
      Err(PoolErr::UnknownPool(pool_id)) => match self.sync_persisted_topo_if_configured().await {
        Ok(Some(_)) => self.build_read_target(entry).map_err(ObjErr::from)?,
        Ok(None) => return Err(ObjErr::from(PoolErr::UnknownPool(pool_id))),
        Err(err) => return Err(ObjErr::from(err)),
      },
      Err(err) => return Err(ObjErr::from(err)),
    };
    Box::pin(self.range_read_pinned(session.key(), &target, range))
      .await
      .map_err(ObjErr::from)
  }

  async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
    Box::pin(self.list_page_ec(req)).await.map_err(ObjErr::from)
  }

  async fn prefix_empty(&self, prefix: &str, start_after: Option<&ListCursor>) -> ObjResult<bool> {
    let mut scan = ListPageReq::prefix(prefix, 1);
    scan.start_after = start_after.cloned();
    let page = Box::pin(self.list_page_ec(&scan))
      .await
      .map_err(ObjErr::from)?;
    Ok(page.item_li.is_empty() && !page.truncated)
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    Box::pin(self.fence_epoch_async(scope, epoch))
      .await
      .map_err(ObjErr::from)
  }

  fn cluster_identity(&self) -> Option<[u8; 16]> {
    Self::cluster_identity(self)
  }

  async fn put_packed_batch(
    &self,
    pack_key: &ObjKey,
    pack_id: u64,
    items: &[PackWriteItem<'_>],
    cond: PutCond,
  ) -> ObjResult<PackSealResult> {
    Box::pin(self.put_ec_packed_batch_with_refs_obj(pack_key, pack_id, items, cond))
      .await
      .map(to_spi_seal_result)
      .map_err(ObjErr::from)
  }

  async fn get_packed_needle_at(
    &self,
    pack_key: &ObjKey,
    needle: SpiPackedNeedleRef,
  ) -> ObjResult<Vec<u8>> {
    Box::pin(self.get_ec_packed_needle_at(pack_key, from_spi_needle(needle)))
      .await
      .map_err(ObjErr::from)
  }

  async fn range_read_packed_needle_at(
    &self,
    pack_key: &ObjKey,
    needle: SpiPackedNeedleRef,
    range: RangeSpec,
  ) -> ObjResult<Vec<u8>> {
    Box::pin(self.range_read_ec_packed_needle_at(pack_key, from_spi_needle(needle), range))
      .await
      .map_err(ObjErr::from)
  }

  async fn compact_packed_volume(
    &self,
    old_pack_key: &ObjKey,
    new_pack_key: &ObjKey,
    new_pack_id: u64,
    live_blob_ids: &[u64],
    cond: PutCond,
  ) -> ObjResult<Option<PackSealResult>> {
    Box::pin(self.compact_packed_volume_with_refs_obj(
      old_pack_key,
      new_pack_key,
      new_pack_id,
      live_blob_ids,
      cond,
    ))
    .await
    .map(|opt| opt.map(to_spi_seal_result))
    .map_err(ObjErr::from)
  }

  fn record_pack_stat_delta(&self, total_delta: i64, live_delta: i64) {
    Self::record_pack_stat_delta(self, total_delta, live_delta);
  }

  fn record_blob_ref_delta(&self, logical_delta: i64, unique_delta: i64) {
    Self::record_blob_ref_delta(self, logical_delta, unique_delta);
  }

  async fn flush_stat_deltas(&self) {
    match Box::pin(self.flush_aux_if_dirty()).await {
      Ok(()) => {
        self.state.borrow_mut().last_stats_flush_err = None;
      }
      Err(err) => {
        let mut st = self.state.borrow_mut();
        st.stats_flush_err_cnt = st.stats_flush_err_cnt.saturating_add(1);
        st.last_stats_flush_err = Some(err.to_string().into());
        // Preserve dirty tracking so subsequent periodic or shutdown flushes retry.
        st.aux_dirty = true;
      }
    }
  }

  async fn delete_empty_pack(&self, key: &ObjKey, cond: DeleteCond) -> ObjResult<bool> {
    match Box::pin(self.delete_empty_pack_ec_with_cond(key, cond)).await {
      Ok(deleted) => Ok(deleted),
      Err(PoolErr::VersionConflict { .. }) => Ok(false),
      Err(err) => Err(ObjErr::from(err)),
    }
  }

  fn storage_stats(&self) -> ObjStorageStats {
    let st = Self::storage_stats(self);
    ObjStorageStats {
      pack_total_bytes: st.pack_total_bytes,
      pack_live_bytes: st.pack_live_bytes,
      dedup_logical_bytes: st.dedup_logical_bytes,
      dedup_unique_bytes: st.dedup_unique_bytes,
    }
  }
}
