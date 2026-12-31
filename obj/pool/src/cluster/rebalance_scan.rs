//! Read-only pool-filtered catalog scan and object inspection helpers for rebalance.

use anydb_spi_obj::{
  ListCursor, ListPage, ListPageReq, ObjData, ObjErr, ObjKey, ObjMeta, ObjStore, RangeSpec,
  ReadPageReq,
};
use anydb_spi_type::PoolId;

use crate::{
  catalog::{EntryKind, OBJ_ENTRY_PREFIX, PersistedObjEntry},
  cluster::PoolCluster,
  error::{PoolErr, PoolResult},
  io::loc_to_meta,
};

const MAX_FILTERED_SCAN_ROWS: usize = 4096;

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
      let mut stopped_mid_page = false;
      for (row_idx, row) in page.item_li.iter().enumerate() {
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
            stopped_mid_page = row_idx + 1 < page.item_li.len();
            break;
          }
        }
        if scanned >= scan_cap {
          stopped_mid_page = row_idx + 1 < page.item_li.len();
          break;
        }
      }
      if stopped_mid_page {
        catalog_truncated = true;
        break;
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
      scan.limit = scan_cap.saturating_sub(scanned).min(ReadPageReq::MAX_ITEM);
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
        return Err(ObjErr::Protocol("truncated pool scan missing cursor".into()).into());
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

  /// Reads an exact byte slice `[off, off + len)` for `key` only when it resides in `pool_id`.
  pub async fn range_read_ec_in_pool(
    &self,
    key: &ObjKey,
    pool_id: PoolId,
    range: RangeSpec,
  ) -> PoolResult<Vec<u8>> {
    let target = self.resolve_for_read(key).await?;
    if target.loc.pool_id != pool_id {
      return Err(PoolErr::Obj(ObjErr::NotFound));
    }
    self.range_read_pinned(key, &target, range).await
  }
}
