//! Pool cluster deletion, epoch fencing, paginated listing, and [`ObjStore`] trait bridge.

use anydb_spi_obj::{
  CodecKind, ListCursor, ListPage, ListPageReq, ObjData, ObjErr, ObjKey, ObjMeta, ObjResult,
  ObjStore, PutCond, RangeSpec,
};
use anydb_spi_type::Epoch;

use crate::{
  catalog::{
    EntryKind, OBJ_ENTRY_PREFIX, PersistedObjEntry, encode_fence, fence_key, obj_entry_key,
  },
  cluster::PoolCluster,
  error::{PoolErr, PoolResult},
};

impl<B: ObjStore + Clone, M: ObjStore + Clone> PoolCluster<B, M> {
  /// Publishes a durable tombstone for `key`, optionally guarded by an exact version.
  pub async fn delete_ec_if_version(
    &self,
    key: &ObjKey,
    expected_version: Option<u64>,
  ) -> PoolResult<bool> {
    let Some((existing, meta_ver)) = self.load_latest_entry_with_meta_ver(key).await? else {
      return Ok(false);
    };
    let logical_ver = if existing.kind == EntryKind::Live {
      existing.loc.version
    } else {
      0
    };
    if let Some(want_ver) = expected_version
      && logical_ver != want_ver
    {
      return Err(PoolErr::VersionConflict {
        expected: want_ver,
        actual: logical_ver,
      });
    }
    if existing.kind == EntryKind::Tombstone {
      return Ok(false);
    }
    let new_ver = {
      let mut st = self.state.borrow_mut();
      let allocated = existing
        .loc
        .version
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
    }
    .encode();
    let meta = self.state.borrow().meta_store.clone();
    let pub_cond = if expected_version.is_some() {
      PutCond::if_version(meta_ver).with_codec(CodecKind::Raw)
    } else {
      PutCond::overwrite().with_codec(CodecKind::Raw)
    };
    match meta.put(&obj_entry_key(key)?, &encoded, pub_cond).await {
      Ok(_) => {}
      Err(ObjErr::VersionConflict { actual, .. }) => {
        return Err(PoolErr::VersionConflict {
          expected: expected_version.unwrap_or(existing.loc.version),
          actual,
        });
      }
      Err(err) => return Err(err.into()),
    }
    Ok(true)
  }

  /// Publishes a durable tombstone for `key`.
  pub async fn delete_ec(&self, key: &ObjKey) -> PoolResult<bool> {
    self.delete_ec_if_version(key, None).await
  }

  /// Advances the fencing epoch strictly monotonically in memory.
  pub fn fence_epoch(&self, scope: &str, epoch: Epoch) -> PoolResult<Epoch> {
    let mut state = self.state.borrow_mut();
    if let Some(&cur) = state.fence_map.get(scope)
      && epoch <= cur
    {
      return Err(PoolErr::Obj(ObjErr::StaleEpoch {
        expected: Epoch(cur.0.saturating_add(1)),
        actual: epoch,
      }));
    }
    state.fence_map.insert(scope.into(), epoch);
    Ok(epoch)
  }

  /// Advances and persists the fencing epoch strictly monotonically in `meta_store`.
  pub async fn fence_epoch_async(&self, scope: &str, epoch: Epoch) -> PoolResult<Epoch> {
    if let Some(cur) = self.load_persisted_fence(scope).await?
      && epoch <= cur
    {
      return Err(PoolErr::Obj(ObjErr::StaleEpoch {
        expected: Epoch(cur.0.saturating_add(1)),
        actual: epoch,
      }));
    }
    let meta = self.state.borrow().meta_store.clone();
    meta.fence_epoch(scope, epoch).await?;
    meta
      .put(
        &fence_key(scope)?,
        &encode_fence(epoch),
        PutCond::overwrite().with_codec(CodecKind::Raw),
      )
      .await?;
    self.state.borrow_mut().fence_map.insert(scope.into(), epoch);
    Ok(epoch)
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
      for meta_item in page.item_li {
        let Some(logical) = meta_item.key.as_str().strip_prefix(OBJ_ENTRY_PREFIX) else {
          continue;
        };
        let obj = match meta.get(&meta_item.key).await {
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
    self.put_ec(key, data, cond).await.map_err(ObjErr::from)
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    self.get_ec_data(key).await.map_err(ObjErr::from)
  }

  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    self.range_read_ec(key, range).await.map_err(ObjErr::from)
  }

  async fn head(&self, key: &ObjKey) -> ObjResult<ObjMeta> {
    self.head_ec(key).await.map_err(ObjErr::from)
  }

  async fn delete(&self, key: &ObjKey) -> ObjResult<bool> {
    self.delete_ec(key).await.map_err(ObjErr::from)
  }

  async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
    self.list_page_ec(req).await.map_err(ObjErr::from)
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self
      .fence_epoch_async(scope, epoch)
      .await
      .map_err(ObjErr::from)
  }
}
