//! Sorted-set random sampling and cursor scanning.
//!
//! `ZRANDMEMBER` samples the score-order index directly, so a positive count
//! never repeats an element and a negative count repeats with replacement.
//! `ZSCAN` walks the index from an opaque element cursor, filters by pattern and
//! stops as soon as a page is full, so a selective scan does not materialize the
//! whole container.

use anydb_kv::KvClient;

use crate::{
  Result, ValkeyMeta, ValkeyStore,
  glob::glob_match,
  rand::{mix64, partial_shuffle, rand_below},
  store::View,
  zset::{
    ZItem, ZRandMember, ZSET_SWEEP_PAGE, ZScanCfg, ZScanCursor, ZScanPage, zset_index_decode,
    zset_is_inline, zset_item_sort, zset_sortable_decode, zset_sortable_encode,
  },
};

/// Elements requested from one `ZSCAN` page when `COUNT` is omitted.
pub const ZSCAN_DEFAULT_COUNT: usize = 10;
/// Upper bound of one `ZSCAN` page, regardless of the requested `COUNT`.
pub const ZSCAN_MAX_COUNT: usize = 4_096;
/// Largest negative `ZRANDMEMBER` repetition count accepted in one call.
const ZRANDMEMBER_MAX: usize = 1_000_000;

impl<B: KvClient + 'static> ValkeyStore<B> {
  /// `ZRANDMEMBER`: samples elements from the score-order index.
  pub async fn zrandmember(&self, key: &[u8], count: Option<i64>) -> Result<ZRandMember> {
    let txn = self.begin_txn().await?;
    let view = View::Txn(&txn);
    let mut mutation_li = Vec::new();
    let Some(meta) = self.zset_load_view(&view, key, &mut mutation_li).await? else {
      self.finish_txn(txn, mutation_li).await?;
      return Ok(match count {
        Some(_) => ZRandMember::ItemList(Vec::new()),
        None => ZRandMember::Item(None),
      });
    };
    let mut item_li = self.zset_item_li(&view, &meta).await?;
    let out = match count {
      None => {
        let mut state = mix64(meta.version ^ view.start_ts());
        partial_shuffle(&mut item_li, 1, &mut state);
        ZRandMember::Item(item_li.into_iter().next())
      }
      Some(cnt) if cnt >= 0 => {
        let take = usize::try_from(cnt)
          .unwrap_or(usize::MAX)
          .min(item_li.len());
        let mut state = mix64(meta.version ^ view.start_ts());
        partial_shuffle(&mut item_li, take, &mut state);
        item_li.truncate(take);
        ZRandMember::ItemList(item_li)
      }
      Some(cnt) => {
        let repeat = usize::try_from(cnt.unsigned_abs())
          .unwrap_or(usize::MAX)
          .min(ZRANDMEMBER_MAX);
        if item_li.is_empty() {
          ZRandMember::ItemList(Vec::new())
        } else {
          let mut state = mix64(meta.version ^ view.start_ts());
          let mut out = Vec::with_capacity(repeat);
          for _ in 0..repeat {
            let idx = rand_below(&mut state, item_li.len());
            if let Some(item) = item_li.get(idx) {
              out.push(item.clone());
            }
          }
          ZRandMember::ItemList(out)
        }
      }
    };
    self.finish_txn(txn, mutation_li).await?;
    Ok(out)
  }

  /// `ZSCAN`: walks the score-order index from an opaque element cursor.
  pub async fn zscan(&self, key: &[u8], cursor: &ZScanCursor, cfg: &ZScanCfg) -> Result<ZScanPage> {
    let count = if cfg.count == 0 {
      ZSCAN_DEFAULT_COUNT
    } else {
      cfg.count.min(ZSCAN_MAX_COUNT)
    };
    let txn = self.begin_txn().await?;
    let view = View::Txn(&txn);
    let mut mutation_li = Vec::new();
    let Some(meta) = self.zset_load_view(&view, key, &mut mutation_li).await? else {
      self.finish_txn(txn, mutation_li).await?;
      return Ok(ZScanPage::default());
    };
    let page = if zset_is_inline(&meta) {
      zset_scan_inline(&self.zset_item_li(&view, &meta).await?, cursor, cfg, count)
    } else {
      self
        .zset_scan_external(&view, &meta, cursor, cfg, count)
        .await?
    };
    self.finish_txn(txn, mutation_li).await?;
    Ok(page)
  }

  async fn zset_scan_external(
    &self,
    view: &View<'_, B>,
    meta: &ValkeyMeta,
    cursor: &ZScanCursor,
    cfg: &ZScanCfg,
    count: usize,
  ) -> Result<ZScanPage> {
    let (start, end) = self.zset_index_range(meta.version);
    let mut cursor_key = match &cursor.after {
      Some(item) => {
        let mut key =
          self.zset_index_key_of(meta.version, zset_sortable_encode(item.score), &item.member);
        key.push(0);
        key
      }
      None => start.clone(),
    };
    let mut item_li = Vec::with_capacity(count);
    let mut last = None;
    let mut exhausted = false;
    'page: while item_li.len() < count {
      let pair_li = self
        .view_scan(view, &cursor_key, &end, ZSET_SWEEP_PAGE)
        .await?;
      if pair_li.is_empty() {
        exhausted = true;
        break;
      }
      let page_len = pair_li.len();
      for (row_key, _) in pair_li {
        let (sortable, member) = zset_index_decode(&start, &row_key)?;
        let item = ZItem::new(zset_sortable_decode(sortable), member);
        if zset_pattern_match(cfg, &item.member) {
          last = Some(item.clone());
          item_li.push(item);
        } else {
          last = Some(item);
        }
        cursor_key = row_key;
        cursor_key.push(0);
        if item_li.len() >= count {
          break 'page;
        }
      }
      if page_len < ZSET_SWEEP_PAGE as usize {
        exhausted = true;
        break;
      }
    }
    Ok(ZScanPage {
      cursor: if exhausted {
        ZScanCursor::start()
      } else {
        ZScanCursor { after: last }
      },
      item_li,
    })
  }
}

fn zset_scan_inline(
  item_li: &[ZItem],
  cursor: &ZScanCursor,
  cfg: &ZScanCfg,
  count: usize,
) -> ZScanPage {
  let mut item_li = item_li.to_vec();
  zset_item_sort(&mut item_li);
  let mut out = Vec::with_capacity(count);
  let mut last = None;
  let mut exhausted = true;
  for item in item_li {
    if !zset_after(&item, cursor.after.as_ref()) {
      continue;
    }
    last = Some(item.clone());
    if zset_pattern_match(cfg, &item.member) {
      out.push(item);
      if out.len() >= count {
        exhausted = false;
        break;
      }
    }
  }
  ZScanPage {
    cursor: if exhausted {
      ZScanCursor::start()
    } else {
      ZScanCursor { after: last }
    },
    item_li: out,
  }
}

fn zset_after(item: &ZItem, after: Option<&ZItem>) -> bool {
  let Some(after) = after else {
    return true;
  };
  let left = (zset_sortable_encode(item.score), item.member.as_slice());
  let right = (zset_sortable_encode(after.score), after.member.as_slice());
  left > right
}

fn zset_pattern_match(cfg: &ZScanCfg, member: &[u8]) -> bool {
  match cfg.pattern.as_deref() {
    Some(pattern) => glob_match(pattern, member),
    None => true,
  }
}
