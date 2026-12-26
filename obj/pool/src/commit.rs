//! Per-key CAS catalog commit and obsolete/orphan EC shard GC enqueueing.

use anydb_spi_obj::{CodecKind, DeleteCond, ObjErr, ObjKey, ObjMeta, ObjStore, PutCond, PutMatch};

use crate::{
  catalog::{EntryKind, PersistedObjEntry, obj_entry_key, obj_list_key},
  cluster::PoolCluster,
  error::{PoolErr, PoolResult},
  gc::GcIntentReq,
  io::{CasCommitInput, loc_to_meta},
  stats::EntryMetrics,
  types::{ObjLocator, POOL_ALG_EC_SIMD, entry_storage_metrics},
};

impl<B: ObjStore + Clone, M: ObjStore + Clone> PoolCluster<B, M> {
  pub(crate) async fn commit_cas_entry(
    &self,
    key: &ObjKey,
    input: CasCommitInput,
  ) -> PoolResult<ObjMeta> {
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
    let (meta, key_locks) = {
      let st = self.state.borrow();
      (st.meta_store.clone(), st.key_locks.clone())
    };
    let ekey = obj_entry_key(key)?;
    let key_slot = key_locks.slot(key.as_str());
    let _key_guard = key_slot.lock().await;
    let mut cur_match = input.ekey_match;
    let mut prev_live_entry = input.prev_live_entry;
    let mut prev_live_metrics = input.prev_live_metrics;
    let commit_res: PoolResult<()> = loop {
      let pub_cond = PutCond {
        fence: input.cond.fence.clone(),
        match_cond: cur_match,
        codec: input.obj_codec,
        high_entropy_hint: input.obj_high_entropy,
        stream_class: input.cond.stream_class,
      };
      match meta.put(&ekey, &encoded, pub_cond).await {
        Ok(_) => break Ok(()),
        Err(ObjErr::AlreadyExists | ObjErr::VersionConflict { .. })
          if matches!(input.cond.match_cond, PutMatch::Overwrite) =>
        {
          let latest = self.load_latest_entry_with_meta_ver(key).await?;
          if let Some((ref latest_entry, _)) = latest
            && latest_entry.loc.version >= input.new_ver
          {
            break Err(PoolErr::VersionConflict {
              expected: input.new_ver,
              actual: latest_entry.loc.version,
            });
          }
          prev_live_entry = match latest.as_ref() {
            Some((e, _)) if e.kind == EntryKind::Live => {
              let cnt = u32::try_from(e.chunks.len())
                .map_err(|_| PoolErr::Obj(ObjErr::InvalidArg("chunk count overflow".into())))?;
              Some((e.loc, cnt))
            }
            _ => None,
          };
          prev_live_metrics = latest
            .as_ref()
            .filter(|(e, _)| e.kind == EntryKind::Live)
            .map(|(e, _)| EntryMetrics::from_entry(e));
          cur_match = match latest {
            Some((_, meta_ver)) => PutMatch::IfVersion(meta_ver),
            None => PutMatch::IfAbsent,
          };
        }
        Err(ObjErr::AlreadyExists) => {
          if let PutMatch::IfVersion(want_ver) = input.cond.match_cond {
            let actual = self
              .load_latest_entry(key)
              .await?
              .filter(|e| e.kind == EntryKind::Live)
              .map_or(1, |e| e.loc.version);
            break Err(PoolErr::VersionConflict {
              expected: want_ver,
              actual,
            });
          }
          break Err(PoolErr::Obj(ObjErr::AlreadyExists));
        }
        Err(ObjErr::VersionConflict { actual, .. }) => {
          if matches!(input.cond.match_cond, PutMatch::IfAbsent) {
            break Err(PoolErr::Obj(ObjErr::AlreadyExists));
          }
          if let PutMatch::IfVersion(want_ver) = input.cond.match_cond {
            let logical_actual = self
              .load_latest_entry(key)
              .await?
              .filter(|e| e.kind == EntryKind::Live)
              .map_or(actual, |e| e.loc.version);
            break Err(PoolErr::VersionConflict {
              expected: want_ver,
              actual: logical_actual,
            });
          }
          break Err(PoolErr::VersionConflict {
            expected: input.prev_logical_ver,
            actual,
          });
        }
        Err(err) => break Err(err.into()),
      }
    };

    if let Err(err) = commit_res {
      drop(_key_guard);
      if new_chunk_cnt > 0 {
        let _ = self
          .enqueue_gc_intent(GcIntentReq {
            pool_id: input.target.pool_id,
            set_id: input.target.set_id,
            version: input.new_ver,
            chunk_cnt: new_chunk_cnt,
            key,
            defer_grace: false,
          })
          .await;
      }
      return Err(err);
    }

    let list_key = obj_list_key(key, &loc)?;
    let _ = meta
      .put(
        &list_key,
        &[],
        PutCond::overwrite().with_codec(CodecKind::Raw),
      )
      .await;
    if let Some((old_loc, old_chunks)) = prev_live_entry {
      let old_list_key = obj_list_key(key, &old_loc)?;
      if old_list_key != list_key {
        let _ = meta.delete(&old_list_key, DeleteCond::any()).await;
      }
      if old_chunks > 0 && old_loc.version != loc.version {
        let _ = self
          .enqueue_gc_intent(GcIntentReq {
            pool_id: old_loc.pool_id,
            set_id: old_loc.set_id,
            version: old_loc.version,
            chunk_cnt: old_chunks,
            key,
            defer_grace: true,
          })
          .await;
      }
    }

    {
      let mut st = self.state.borrow_mut();
      if let Some(needle_bytes) = input.pack_needle_bytes {
        st.record_pack_put(prev_live_metrics, loc.orig_len, needle_bytes);
      } else {
        st.record_ordinary_put(prev_live_metrics, loc.orig_len, new_stored, new_phys);
      }
    }
    drop(_key_guard);
    self.flush_aux_if_dirty().await?;

    Ok(loc_to_meta(key.clone(), loc))
  }
}
