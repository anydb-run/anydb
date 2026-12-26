//! Pool cluster deletion, epoch fencing, paginated listing, and [`ObjStore`] trait bridge.

use anydb_spi_obj::{
  CodecKind, DeleteCond, DeleteMatch, ListCursor, ListPage, ListPageReq, ObjData, ObjErr, ObjKey,
  ObjMeta, ObjReadSession, ObjResult, ObjStore, PutCond, PutMatch, RangeSpec,
};
use anydb_spi_type::Epoch;
use hio_exec::join_all;

use crate::{
  catalog::{
    EntryKind, OBJ_ENTRY_PREFIX, OBJ_LIST_CURSOR_SEP, OBJ_LIST_PREFIX, PersistedObjEntry,
    obj_entry_key, obj_list_key, parse_obj_list_key,
  },
  cluster::PoolCluster,
  error::{PoolErr, PoolResult},
  gc::GcIntentReq,
  io::loc_to_meta,
  stats::EntryMetrics,
  types::{ObjLocator, POOL_ALG_EC_SIMD},
};

const LIST_META_BATCH: usize = 32;

impl<B: ObjStore + Clone, M: ObjStore + Clone> PoolCluster<B, M> {
  /// Deletes `key` with atomic `cond` (`fence` epoch and optional exact `expected_version`),
  /// removing `sys/pool/obj/` and `sys/pool/list/` catalog entries while queueing obsolete EC
  /// shards under `sys/pool/gc/` for deferred reclamation by [`PoolCluster::run_gc_pass`].
  pub async fn delete_ec_with_cond(&self, key: &ObjKey, cond: DeleteCond) -> PoolResult<bool> {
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
        let key_slot = key_locks.slot(key.as_str());
        let _key_guard = key_slot.lock().await;
        if let Some((cur, cur_ver)) = self.load_latest_entry_with_meta_ver(key).await? {
          if cur.kind != EntryKind::Tombstone {
            drop(_key_guard);
            drop(key_slot);
            continue;
          }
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

      let key_slot = key_locks.slot(key.as_str());
      let _key_guard = key_slot.lock().await;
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
            st.record_entry_delete(EntryMetrics::from_entry(&existing));
          }
          let chunk_cnt = u32::try_from(existing.chunks.len())
            .map_err(|_| PoolErr::Obj(ObjErr::InvalidArg("chunk count overflow".into())))?;
          if chunk_cnt > 0 {
            self
              .enqueue_gc_intent(GcIntentReq {
                pool_id: existing.loc.pool_id,
                set_id: existing.loc.set_id,
                version: existing.loc.version,
                chunk_cnt,
                key,
                defer_grace: true,
              })
              .await?;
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
          let _ = meta
            .delete(&obj_list_key(key, &existing.loc)?, DeleteCond::any())
            .await;
          drop(_key_guard);
          self.flush_aux_if_dirty().await?;
          return Ok(true);
        }
        Err(ObjErr::VersionConflict { actual, .. }) => {
          drop(_key_guard);
          if let DeleteMatch::IfVersion(want_ver) = cond.match_cond {
            let logical_actual = self
              .load_latest_entry(key)
              .await
              .ok()
              .flatten()
              .filter(|e| e.kind == EntryKind::Live)
              .map_or(actual, |e| e.loc.version);
            return Err(PoolErr::VersionConflict {
              expected: want_ver,
              actual: logical_actual,
            });
          }
        }
        Err(err) => return Err(err.into()),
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

  /// Lists live objects matching `req.prefix` strictly after `req.start_after` in key order.
  ///
  /// Uses compact `sys/pool/list/` summary keys so a single `meta.list_page` call suffices
  /// with zero per-key `meta.get` round-trips, falling back to `sys/pool/obj/` only when
  /// no summary entries exist yet or an individual summary key requires `meta.get` repair.
  pub async fn list_page_ec(&self, req: &ListPageReq) -> PoolResult<ListPage> {
    if req.limit == 0 {
      return Ok(ListPage {
        item_li: Vec::new(),
        next_cursor: None,
        truncated: false,
      });
    }
    let meta = self.state.borrow().meta_store.clone();
    let list_prefix: Box<str> = format!("{OBJ_LIST_PREFIX}{}", req.prefix).into();
    let mut cursor = req.start_after.as_ref().map(|c| {
      ListCursor::new(format!(
        "{OBJ_LIST_PREFIX}{}{OBJ_LIST_CURSOR_SEP}",
        c.as_str()
      ))
    });
    let want = req.limit.saturating_add(1);
    let fetch_limit = want.min(256);
    let mut item_li: Vec<ObjMeta> = Vec::with_capacity(fetch_limit);
    let mut saw_any_summary = false;

    while item_li.len() < want {
      let page = meta
        .list_page(&ListPageReq {
          prefix: list_prefix.clone(),
          start_after: cursor,
          limit: fetch_limit,
        })
        .await?;
      for meta_item in page.item_li {
        let Some((logical, maybe_summary)) = parse_obj_list_key(meta_item.key.as_str()) else {
          continue;
        };
        saw_any_summary = true;
        let key = ObjKey::parse(logical)?;
        let item_meta = match maybe_summary {
          Some(summary) => ObjMeta {
            key,
            size_byte: summary.orig_len,
            etag: summary.etag,
            checksum: summary.checksum,
            epoch: summary.epoch,
            version: summary.version,
            codec: summary.codec,
            high_entropy_hint: summary.high_entropy_hint,
            stream_class: summary.stream_class,
          },
          None => match meta.get(&obj_entry_key(&key)?).await {
            Ok(obj) => {
              let entry = PersistedObjEntry::decode(&obj.data)?;
              if entry.kind != EntryKind::Live {
                continue;
              }
              loc_to_meta(key, entry.loc)
            }
            Err(ObjErr::NotFound) => continue,
            Err(err) => return Err(err.into()),
          },
        };
        if let Some(prev) = item_li.last_mut()
          && prev.key == item_meta.key
        {
          if item_meta.version >= prev.version {
            *prev = item_meta;
          }
          continue;
        }
        item_li.push(item_meta);
        if item_li.len() == want {
          break;
        }
      }
      if !page.truncated {
        break;
      }
      cursor = page.next_cursor;
      if cursor.is_none() {
        break;
      }
    }

    if !saw_any_summary {
      return self.list_page_from_obj_entries(&meta, req).await;
    }

    let truncated = item_li.len() > req.limit;
    if truncated {
      item_li.pop();
    }
    let next_cursor = truncated
      .then(|| item_li.last().map(|m| ListCursor::new(m.key.as_str())))
      .flatten();
    Ok(ListPage {
      item_li,
      next_cursor,
      truncated,
    })
  }

  async fn list_page_from_obj_entries(&self, meta: &M, req: &ListPageReq) -> PoolResult<ListPage> {
    let meta_prefix: Box<str> = format!("{OBJ_ENTRY_PREFIX}{}", req.prefix).into();
    let mut cursor = req
      .start_after
      .as_ref()
      .map(|c| ListCursor::new(format!("{OBJ_ENTRY_PREFIX}{}", c.as_str())));
    let want = req.limit.saturating_add(1);
    let fetch_limit = want.min(256);
    let mut item_li = Vec::with_capacity(fetch_limit);

    while item_li.len() < want {
      let page = meta
        .list_page(&ListPageReq {
          prefix: meta_prefix.clone(),
          start_after: cursor,
          limit: fetch_limit,
        })
        .await?;
      for chunk in page.item_li.chunks(LIST_META_BATCH) {
        let fetched = join_all(
          chunk
            .iter()
            .map(|meta_item| async move { (meta_item, meta.get(&meta_item.key).await) }),
        )
        .await;
        for (meta_item, res) in fetched {
          let Some(logical) = meta_item.key.as_str().strip_prefix(OBJ_ENTRY_PREFIX) else {
            continue;
          };
          let obj = match res {
            Ok(obj) => obj,
            Err(ObjErr::NotFound) => continue,
            Err(err) => return Err(err.into()),
          };
          let entry = PersistedObjEntry::decode(&obj.data)?;
          if entry.kind != EntryKind::Live {
            continue;
          }
          let key = ObjKey::parse(logical)?;
          item_li.push(loc_to_meta(key, entry.loc));
          if item_li.len() == want {
            break;
          }
        }
        if item_li.len() == want {
          break;
        }
      }
      if !page.truncated {
        break;
      }
      cursor = page.next_cursor;
      if cursor.is_none() {
        break;
      }
    }

    let truncated = item_li.len() > req.limit;
    if truncated {
      item_li.pop();
    }
    let next_cursor = truncated
      .then(|| item_li.last().map(|m| ListCursor::new(m.key.as_str())))
      .flatten();
    Ok(ListPage {
      item_li,
      next_cursor,
      truncated,
    })
  }
}

impl<B: ObjStore + Clone, M: ObjStore + Clone> ObjStore for PoolCluster<B, M> {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    Box::pin(self.put_ec(key, data, cond))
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
    let meta = loc_to_meta(key.clone(), entry.loc);
    Ok(ObjReadSession::with_locator(key.clone(), meta, raw))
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
    let target = self.build_read_target(entry).map_err(ObjErr::from)?;
    Box::pin(self.range_read_pinned(session.key(), &target, range))
      .await
      .map_err(ObjErr::from)
  }

  async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
    Box::pin(self.list_page_ec(req)).await.map_err(ObjErr::from)
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    Box::pin(self.fence_epoch_async(scope, epoch))
      .await
      .map_err(ObjErr::from)
  }
}
