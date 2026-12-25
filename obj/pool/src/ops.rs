//! Pool cluster deletion, epoch fencing, paginated listing, and [`ObjStore`] trait bridge.

use anydb_spi_obj::{
  CodecKind, ListCursor, ListPage, ListPageReq, ObjData, ObjErr, ObjKey, ObjMeta, ObjResult,
  ObjStore, PutCond, RangeSpec,
};
use anydb_spi_type::Epoch;

use crate::{
  catalog::{EntryKind, OBJ_ENTRY_PREFIX, PersistedObjEntry, obj_entry_key},
  cluster::PoolCluster,
  error::{PoolErr, PoolResult},
  hedged::join_all_concurrent,
  io::loc_to_meta,
  stats::EntryMetrics,
  types::{ObjLocator, POOL_ALG_EC_SIMD},
};

const LIST_META_BATCH: usize = 32;

impl<B: ObjStore + Clone, M: ObjStore + Clone> PoolCluster<B, M> {
  /// Deletes `key` (optionally guarded by exact `expected_version`), removing `sys/pool/obj/` so
  /// prefix listings never pay tombstone scan or `meta.get` amplification.
  pub async fn delete_ec_if_version(
    &self,
    key: &ObjKey,
    expected_version: Option<u64>,
  ) -> PoolResult<bool> {
    let (meta, key_locks) = {
      let st = self.state.borrow();
      (st.meta_store.clone(), st.key_locks.clone())
    };
    let ekey = obj_entry_key(key)?;
    loop {
      let Some((existing, meta_ver)) = self.load_latest_entry_with_meta_ver(key).await? else {
        return Ok(false);
      };
      if existing.kind == EntryKind::Tombstone {
        let _key_guard = key_locks.acquire(key.as_str()).await;
        if let Some((cur, cur_ver)) = self.load_latest_entry_with_meta_ver(key).await? {
          if cur.kind != EntryKind::Tombstone {
            drop(_key_guard);
            continue;
          }
          if cur_ver == meta_ver {
            let _ = meta.delete_if_version(&ekey, cur_ver).await?;
          }
        }
        return Ok(false);
      }
      if let Some(want_ver) = expected_version
        && existing.loc.version != want_ver
      {
        return Err(PoolErr::VersionConflict {
          expected: want_ver,
          actual: existing.loc.version,
        });
      }
      let new_ver = {
        let mut st = self.state.borrow_mut();
        let allocated = existing
          .loc
          .version
          .max(meta_ver)
          .max(st.next_ver.saturating_sub(1))
          .saturating_add(1);
        st.next_ver = allocated.saturating_add(1);
        allocated
      };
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

      let _key_guard = key_locks.acquire(key.as_str()).await;
      match meta
        .put(
          &ekey,
          &encoded,
          PutCond::if_version(meta_ver).with_codec(CodecKind::Raw),
        )
        .await
      {
        Ok(tomb_meta) => {
          {
            let mut st = self.state.borrow_mut();
            st.next_ver = st.next_ver.max(tomb_meta.version.saturating_add(1));
            st.record_entry_delete(EntryMetrics::from_entry(&existing));
          }
          let _ = meta.delete_if_version(&ekey, tomb_meta.version).await?;
          drop(_key_guard);
          self.flush_aux_if_dirty().await?;
          return Ok(true);
        }
        Err(ObjErr::VersionConflict { actual, .. }) => {
          drop(_key_guard);
          if let Some(want_ver) = expected_version {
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
  pub async fn list_page_ec(&self, req: &ListPageReq) -> PoolResult<ListPage> {
    if req.limit == 0 {
      return Ok(ListPage {
        item_li: Vec::new(),
        next_cursor: None,
        truncated: false,
      });
    }
    let meta = self.state.borrow().meta_store.clone();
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
        let fetched = join_all_concurrent(chunk.iter().map(|meta_item| {
          let meta_ref = &meta;
          async move { (meta_item, meta_ref.get(&meta_item.key).await) }
        }))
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
          item_li.push(ObjMeta {
            key,
            size_byte: entry.loc.orig_len,
            etag: entry.loc.etag,
            checksum: entry.loc.checksum,
            epoch: entry.loc.epoch,
            version: entry.loc.version,
            codec: entry.loc.codec,
            high_entropy_hint: entry.loc.high_entropy_hint,
            stream_class: entry.loc.stream_class,
          });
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

  async fn delete(&self, key: &ObjKey) -> ObjResult<bool> {
    Box::pin(self.delete_ec(key)).await.map_err(ObjErr::from)
  }

  async fn delete_if_version(&self, key: &ObjKey, expected_version: u64) -> ObjResult<bool> {
    match Box::pin(self.delete_ec_if_version(key, Some(expected_version))).await {
      Ok(deleted) => Ok(deleted),
      Err(PoolErr::VersionConflict { .. }) => Ok(false),
      Err(err) => Err(ObjErr::from(err)),
    }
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
