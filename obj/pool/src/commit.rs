//! Per-key CAS catalog commit and obsolete/orphan EC shard GC enqueueing.

use std::rc::Rc;

use anydb_spi_obj::{
  CodecKind, DeleteCond, ListPageReq, ObjErr, ObjKey, ObjMeta, ObjStore, PutCond, PutMatch,
};
use anydb_spi_type::{PoolId, SetId};

use crate::{
  catalog::{
    EntryKind, GcHandoffKind, OBJ_GC_HANDOFF_PREFIX, PersistedGcHandoff, PersistedObjEntry,
    obj_entry_key, obj_gc_handoff_key, obj_gc_handoff_prefix,
  },
  cluster::PoolCluster,
  error::{PoolErr, PoolResult},
  io::{CasCommitInput, loc_to_meta},
  stats::EntryMetrics,
  types::{ObjLocator, POOL_ALG_EC_SIMD, entry_storage_metrics},
};

pub(crate) struct CatalogBase {
  pub(crate) version: u64,
  expected: PutMatch,
  live: Option<(ObjLocator, u32)>,
  metrics: Option<EntryMetrics>,
}

impl CatalogBase {
  pub(crate) fn new(current: Option<(PersistedObjEntry, u64)>, cond: PutMatch) -> PoolResult<Self> {
    let live = current
      .as_ref()
      .filter(|(entry, _)| entry.kind == EntryKind::Live);
    let actual = live.map_or(0, |(entry, _)| entry.loc.version);
    match cond {
      PutMatch::IfAbsent if live.is_some() => return Err(PoolErr::Obj(ObjErr::AlreadyExists)),
      PutMatch::IfVersion(expected) if expected != actual => {
        return Err(PoolErr::VersionConflict { expected, actual });
      }
      _ => {}
    }
    Ok(Self {
      version: current.as_ref().map_or(0, |(entry, _)| entry.loc.version),
      expected: current.as_ref().map_or(PutMatch::IfAbsent, |(_, version)| {
        PutMatch::IfVersion(*version)
      }),
      live: match live {
        Some((entry, _)) => Some((
          entry.loc,
          u32::try_from(entry.chunks.len())
            .map_err(|_| PoolErr::Obj(ObjErr::InvalidArg("chunk count overflow".into())))?,
        )),
        None => None,
      },
      metrics: live.map(|(entry, _)| EntryMetrics::from_entry(entry)),
    })
  }
}

impl<B: ObjStore + Clone, M: ObjStore + Clone> PoolCluster<B, M> {
  pub(crate) async fn persist_gc_handoff(
    &self,
    key: &ObjKey,
    handoff: &PersistedGcHandoff,
  ) -> PoolResult<()> {
    if handoff.chunk_cnt == 0 {
      return Ok(());
    }
    let meta = self.state.borrow().meta_store.clone();
    let hkey = obj_gc_handoff_key(key, handoff.version)?;
    let encoded = handoff.encode();
    let cond = PutCond::overwrite().with_codec(CodecKind::Raw);
    match meta.put(&hkey, &encoded, cond.clone()).await {
      Ok(_) => Ok(()),
      Err(err @ (ObjErr::VersionConflict { .. } | ObjErr::AlreadyExists)) => {
        // Replicated meta stores can race on `PutCond::overwrite()` across peers.
        match meta.get(&hkey).await {
          Ok(existing) => {
            if let Ok(decoded) = PersistedGcHandoff::decode(&existing.data)
              && decoded.pool_id == handoff.pool_id
              && decoded.set_id == handoff.set_id
              && decoded.version == handoff.version
              && decoded.chunk_cnt == handoff.chunk_cnt
              && decoded.key == handoff.key
            {
              return Ok(());
            }
            Err(err.into())
          }
          Err(ObjErr::NotFound) => {
            let _ = meta.put(&hkey, &encoded, cond).await?;
            Ok(())
          }
          Err(_) => Err(err.into()),
        }
      }
      Err(err) => Err(err.into()),
    }
  }

  pub(crate) async fn delete_gc_handoff(&self, key: &ObjKey, version: u64) -> PoolResult<()> {
    let meta = self.state.borrow().meta_store.clone();
    let hkey = obj_gc_handoff_key(key, version)?;
    match meta.delete(&hkey, DeleteCond::any()).await {
      Ok(_) | Err(ObjErr::NotFound) => Ok(()),
      Err(err) => Err(err.into()),
    }
  }

  pub(crate) async fn promote_gc_handoff(
    &self,
    key: &ObjKey,
    handoff: &PersistedGcHandoff,
  ) -> PoolResult<()> {
    if handoff.chunk_cnt == 0 {
      return Ok(());
    }
    self.enqueue_gc_intent(handoff.as_gc_req(key)).await?;
    self.delete_gc_handoff(key, handoff.version).await
  }

  /// Enqueues (or durably persists) an unpublished orphan shard GC handoff and returns `write_err`
  /// (upgraded to a combined backend error if GC handoff enqueueing also fails).
  pub(crate) async fn enqueue_unpublished_orphan(
    &self,
    key: &ObjKey,
    (pool_id, set_id): (PoolId, SetId),
    version: u64,
    chunk_cnt: u32,
    abandoned_inflight: bool,
    write_err: PoolErr,
  ) -> PoolErr {
    let handoff = PersistedGcHandoff {
      kind: GcHandoffKind::unpublished(abandoned_inflight),
      pool_id: pool_id.0,
      set_id: set_id.0,
      version,
      chunk_cnt,
      key: key.as_str().to_owned(),
    };
    if let Err(gc_err) = self.enqueue_or_persist_gc_handoff(key, &handoff).await {
      return PoolErr::Obj(ObjErr::Backend(
        format!("write failed ({write_err}), orphan GC enqueue failed: {gc_err}").into(),
      ));
    }
    write_err
  }

  pub(crate) async fn enqueue_or_persist_gc_handoff(
    &self,
    key: &ObjKey,
    handoff: &PersistedGcHandoff,
  ) -> PoolResult<()> {
    if handoff.chunk_cnt == 0 {
      return Ok(());
    }
    match self.enqueue_gc_intent(handoff.as_gc_req(key)).await {
      Ok(()) => Ok(()),
      Err(err) => {
        self.persist_gc_handoff(key, handoff).await?;
        Err(err)
      }
    }
  }

  pub(crate) async fn replay_key_gc_handoff(
    &self,
    key: &ObjKey,
    skip_live_ver: Option<u64>,
  ) -> PoolResult<usize> {
    let meta = self.state.borrow().meta_store.clone();
    let prefix = obj_gc_handoff_prefix(key);
    let mut cursor = None;
    let mut replayed = 0_usize;
    loop {
      let page = meta
        .list_page(&ListPageReq {
          prefix: prefix.as_str().into(),
          start_after: cursor,
          limit: 64,
        })
        .await?;
      for item in &page.item_li {
        let obj = match meta.get(&item.key).await {
          Ok(obj) => obj,
          Err(ObjErr::NotFound) => continue,
          Err(err) => return Err(err.into()),
        };
        let handoff = PersistedGcHandoff::decode(&obj.data)?;
        if handoff.key != key.as_str() || skip_live_ver == Some(handoff.version) {
          continue;
        }
        if handoff.chunk_cnt > 0 {
          self.enqueue_gc_intent(handoff.as_gc_req(key)).await?;
        }
        match meta
          .delete(&item.key, DeleteCond::if_version(obj.meta.version))
          .await
        {
          Ok(_) | Err(ObjErr::NotFound | ObjErr::VersionConflict { .. }) => {}
          Err(err) => return Err(err.into()),
        }
        replayed += 1;
      }
      if !page.truncated || page.next_cursor.is_none() {
        break;
      }
      cursor = page.next_cursor;
    }
    Ok(replayed)
  }

  /// Replays durable obsolete/unpublished GC handoffs from `sys/pool/handoff/` into `sys/pool/gc/`.
  pub async fn replay_pending_gc(&self, limit: usize) -> PoolResult<usize> {
    if limit == 0 {
      return Ok(0);
    }
    let (meta, key_locks) = {
      let st = self.state.borrow();
      (st.meta_store.clone(), st.key_locks.clone())
    };
    let mut cursor = None;
    let mut scanned = 0_usize;
    let mut replayed = 0_usize;
    while scanned < limit {
      let page = meta
        .list_page(&ListPageReq {
          prefix: OBJ_GC_HANDOFF_PREFIX.into(),
          start_after: cursor,
          limit: (limit - scanned).min(256),
        })
        .await?;
      if page.item_li.is_empty() {
        break;
      }
      for item in &page.item_li {
        if scanned >= limit {
          break;
        }
        scanned += 1;
        let obj = match meta.get(&item.key).await {
          Ok(obj) => obj,
          Err(ObjErr::NotFound) => continue,
          Err(err) => return Err(err.into()),
        };
        let handoff = PersistedGcHandoff::decode(&obj.data)?;
        let logical_key = ObjKey::parse(&handoff.key)?;
        // Serialize per-key with in-flight commit/delete CAS operations before inspecting catalog state.
        let key_slot = key_locks.slot(Rc::<str>::from(logical_key.as_str()));
        let (_key_guard, _) = key_slot.lock().await;
        let obj = match meta.get(&item.key).await {
          Ok(obj) => obj,
          Err(ObjErr::NotFound) => continue,
          Err(err) => return Err(err.into()),
        };
        let handoff = PersistedGcHandoff::decode(&obj.data)?;
        if handoff.key != logical_key.as_str() {
          continue;
        }
        let still_live = self
          .load_latest_entry(&logical_key)
          .await?
          .is_some_and(|e| {
            e.kind == EntryKind::Live
              && e.loc.pool_id.0 == handoff.pool_id
              && e.loc.set_id.0 == handoff.set_id
              && e.loc.version == handoff.version
          });
        if !still_live && handoff.chunk_cnt > 0 {
          self
            .enqueue_gc_intent(handoff.as_gc_req(&logical_key))
            .await?;
          replayed += 1;
        }
        match meta
          .delete(&item.key, DeleteCond::if_version(obj.meta.version))
          .await
        {
          Ok(_) | Err(ObjErr::NotFound | ObjErr::VersionConflict { .. }) => {}
          Err(err) => return Err(err.into()),
        }
      }
      if !page.truncated || page.next_cursor.is_none() {
        break;
      }
      cursor = page.next_cursor;
    }
    Ok(replayed)
  }

  /// Enqueues or persists the unpublished orphan handoff for shards written before a failed
  /// catalog CAS. A CAS conflict keeps its own semantics, so only its enqueue failure is
  /// swallowed; any other cause surfaces a combined error.
  async fn settle_unpublished_orphan(
    &self,
    key: &ObjKey,
    loc: ObjLocator,
    chunk_cnt: u32,
    cause: &ObjErr,
    conflict: bool,
    abandoned_inflight: bool,
  ) -> PoolResult<()> {
    if chunk_cnt == 0 {
      return Ok(());
    }
    let orphan = PersistedGcHandoff::from_loc(
      GcHandoffKind::unpublished(abandoned_inflight),
      loc,
      chunk_cnt,
      key,
    );
    if let Err(gc_err) = self.enqueue_or_persist_gc_handoff(key, &orphan).await
      && !conflict
    {
      return Err(PoolErr::Obj(ObjErr::Backend(
        format!("meta put failed ({cause}), orphan GC enqueue failed: {gc_err}").into(),
      )));
    }
    Ok(())
  }

  pub(crate) async fn commit_cas_entry(
    &self,
    key: &ObjKey,
    input: CasCommitInput,
  ) -> PoolResult<ObjMeta> {
    let abandoned_inflight = input.abandoned_inflight;
    let loc = ObjLocator {
      pool_id: input.target.pool_id,
      set_id: input.target.set_id,
      profile: input.target.codec.profile(),
      orig_len: input.orig_len,
      etag: input.etag,
      checksum: input.checksum,
      epoch: input.epoch,
      version: input.new_ver,
      codec: input.obj_codec,
      high_entropy_hint: input.obj_high_entropy,
      stream_class: input.cond.stream_class,
    };
    let inline_len = input.inline_data.as_deref().map(<[u8]>::len);
    let (new_stored, new_phys) = entry_storage_metrics(loc.profile, &input.chunks, inline_len);
    let new_chunk_cnt = u32::try_from(input.chunks.len())
      .map_err(|_| PoolErr::Obj(ObjErr::InvalidArg("chunk count overflow".into())))?;
    let entry = PersistedObjEntry {
      kind: EntryKind::Live,
      loc,
      chunks: input.chunks,
      pack_needle_bytes: input.pack_needle_bytes,
      alg_id: POOL_ALG_EC_SIMD,
      incompat_flags: 0,
      stripe_flags: 0,
      inline_data: input.inline_data,
    };
    let encoded = entry.encode();
    let meta = self.state.borrow().meta_store.clone();
    let ekey = obj_entry_key(key)?;
    let (key_guard, reused) = input.slot.lock().await;
    // Refresh only for overlapping local operations, before the first CAS is sent.
    let base = if reused {
      let checked = self
        .load_latest_entry_with_meta_ver(key)
        .await
        .and_then(|current| CatalogBase::new(current, input.cond.match_cond))
        .and_then(|base| {
          if base.version >= input.new_ver {
            return Err(PoolErr::VersionConflict {
              expected: input.new_ver,
              actual: base.version,
            });
          }
          Ok(base)
        });
      match checked {
        Ok(base) => base,
        Err(err) => {
          drop(key_guard);
          if new_chunk_cnt > 0 {
            let orphan = PersistedGcHandoff::from_loc(
              GcHandoffKind::unpublished(abandoned_inflight),
              loc,
              new_chunk_cnt,
              key,
            );
            if let Err(gc_err) = self.enqueue_or_persist_gc_handoff(key, &orphan).await
              && !matches!(
                err,
                PoolErr::VersionConflict { .. } | PoolErr::Obj(ObjErr::AlreadyExists)
              )
            {
              return Err(PoolErr::Obj(ObjErr::Backend(
                format!("reused CAS check failed ({err}), orphan GC enqueue failed: {gc_err}")
                  .into(),
              )));
            }
          }
          return Err(err);
        }
      }
    } else {
      input.base
    };
    let old_handoff = base.live.and_then(|(old_loc, old_chunks)| {
      (old_chunks > 0 && old_loc.version != loc.version)
        .then(|| PersistedGcHandoff::from_loc(GcHandoffKind::Obsolete, old_loc, old_chunks, key))
    });
    if let Some(ref handoff) = old_handoff
      && let Err(err) = self.persist_gc_handoff(key, handoff).await
    {
      drop(key_guard);
      if new_chunk_cnt > 0 {
        let orphan = PersistedGcHandoff::from_loc(
          GcHandoffKind::unpublished(abandoned_inflight),
          loc,
          new_chunk_cnt,
          key,
        );
        if let Err(gc_err) = self.enqueue_gc_intent(orphan.as_gc_req(key)).await {
          return Err(PoolErr::Obj(ObjErr::Backend(
            format!("handoff persist failed ({err}), orphan GC enqueue failed: {gc_err}").into(),
          )));
        }
      }
      return Err(err);
    }
    let pub_cond = PutCond {
      fence: input.cond.fence.clone(),
      match_cond: base.expected,
      codec: input.obj_codec,
      high_entropy_hint: input.obj_high_entropy,
      stream_class: input.cond.stream_class,
    };
    if let Err(err) = meta.put(&ekey, &encoded, pub_cond).await {
      // A peer can delete a successful write and sweep its shards before we see the reply.
      // Never retry publication of the same version against another catalog state.
      let conflict = matches!(err, ObjErr::AlreadyExists | ObjErr::VersionConflict { .. });
      let (latest, meta_ver) = match self.load_latest_entry_with_meta_ver(key).await {
        Ok(Some(current)) => current,
        Ok(None) => {
          if let Some(ref handoff) = old_handoff {
            let _ = self.promote_gc_handoff(key, handoff).await;
          }
          drop(key_guard);
          self
            .settle_unpublished_orphan(key, loc, new_chunk_cnt, &err, conflict, abandoned_inflight)
            .await?;
          return Err(err.into());
        }
        Err(read_err) if conflict => return Err(read_err),
        Err(_) => return Err(err.into()),
      };
      if latest != entry {
        if let Some(ref handoff) = old_handoff {
          if latest.kind == EntryKind::Live && latest.loc.version == handoff.version {
            let _ = self.delete_gc_handoff(key, handoff.version).await;
          } else {
            let _ = self.promote_gc_handoff(key, handoff).await;
          }
        }
        // A non-conflict failure never published this version unless it is already live.
        if !conflict && latest.loc.version != input.new_ver {
          drop(key_guard);
          self
            .settle_unpublished_orphan(key, loc, new_chunk_cnt, &err, false, abandoned_inflight)
            .await?;
          return Err(err.into());
        }
        if latest.loc.version == input.new_ver
          || !conflict
          || base.expected == PutMatch::IfVersion(meta_ver)
          || latest.loc.version == base.version
        {
          return Err(err.into());
        }

        // Version allocation order alone cannot prove that a write was never published.
        let rejected = match input.cond.match_cond {
          PutMatch::IfAbsent => PoolErr::Obj(ObjErr::AlreadyExists),
          PutMatch::IfVersion(expected) => {
            let actual = if latest.kind == EntryKind::Live {
              latest.loc.version
            } else {
              0
            };
            PoolErr::VersionConflict { expected, actual }
          }
          PutMatch::Overwrite => PoolErr::VersionConflict {
            expected: input.new_ver,
            actual: latest.loc.version,
          },
        };
        drop(key_guard);
        if new_chunk_cnt > 0 {
          let orphan =
            PersistedGcHandoff::from_loc(GcHandoffKind::Obsolete, loc, new_chunk_cnt, key);
          let _ = self.enqueue_or_persist_gc_handoff(key, &orphan).await;
        }
        return Err(rejected);
      }
    }

    {
      let mut st = self.state.borrow_mut();
      if let Some(needle_bytes) = input.pack_needle_bytes {
        st.record_pack_put(base.metrics, loc.orig_len, needle_bytes);
      } else {
        st.record_ordinary_put(base.metrics, loc.orig_len, new_stored, new_phys);
      }
    }
    let gc_res = self.replay_key_gc_handoff(key, Some(loc.version)).await;
    drop(key_guard);
    gc_res?;

    Ok(loc_to_meta(key.clone(), loc))
  }
}
