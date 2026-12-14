//! Sorted-set random sampling and cursor scanning.
//!
//! `ZRANDMEMBER` reaches a random score slot and streams a bounded block of the
//! ordered index, so a positive count returns distinct elements in O(count)
//! without materializing the container; a negative count draws independent
//! random slots. `ZSCAN` walks the index from an opaque element cursor with an
//! explicit work budget, so a selective `MATCH` resumes instead of sweeping the
//! whole container.

use anydb_base::glob_match;
use anydb_kv::KvClient;
use ihash::HashSet;

use crate::{
  Error, Result, ValkeyMeta, ValkeyStore,
  rand::{mix64, partial_shuffle, rand_below, rand_next},
  store::View,
  zset::{
    ZItem, ZRandMember, ZSET_SWEEP_PAGE, ZScanCfg, ZScanCursor, ZScanPage, zset_index_decode,
    zset_is_inline, zset_item_sort, zset_sortable_decode, zset_sortable_encode,
  },
};

/// Mutable output of one random index scan.
struct ZSampleSink<'a> {
  out: &'a mut Vec<ZItem>,
  seen: &'a mut HashSet<Vec<u8>>,
}

/// Elements requested from one `ZSCAN` page when `COUNT` is omitted.
pub const ZSCAN_DEFAULT_COUNT: usize = 10;
/// Upper bound of one `ZSCAN` page, regardless of the requested `COUNT`.
pub const ZSCAN_MAX_COUNT: usize = 4_096;
/// Rows one `ZSCAN` call may examine per requested element.
pub const ZSCAN_WORK_FACTOR: usize = 10;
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
    let mut state = mix64(view.start_ts() ^ meta.version) | 1;
    let card = self.zset_card_view(&view, &meta).await?;
    let out = match count {
      None => {
        let item_li = self
          .zset_sample_item_li(&view, &meta, 1, card, &mut state)
          .await?;
        ZRandMember::Item(item_li.into_iter().next())
      }
      Some(cnt) if cnt >= 0 => {
        let take = usize::try_from(cnt)
          .map_err(|_| Error::TooLarge)?
          .min(usize::try_from(card).unwrap_or(usize::MAX));
        ZRandMember::ItemList(
          self
            .zset_sample_item_li(&view, &meta, take, card, &mut state)
            .await?,
        )
      }
      Some(cnt) => {
        let repeat = usize::try_from(cnt.unsigned_abs()).map_err(|_| Error::TooLarge)?;
        if repeat > ZRANDMEMBER_MAX {
          return Err(Error::TooLarge);
        }
        ZRandMember::ItemList(
          self
            .zset_sample_repeat(&view, &meta, repeat, &mut state)
            .await?,
        )
      }
    };
    self.finish_txn(txn, mutation_li).await?;
    Ok(out)
  }

  /// Streams a bounded block of distinct elements from a random score slot.
  async fn zset_sample_item_li(
    &self,
    view: &View<'_, B>,
    meta: &ValkeyMeta,
    take: usize,
    card: u64,
    state: &mut u64,
  ) -> Result<Vec<ZItem>> {
    if take == 0 {
      return Ok(Vec::new());
    }
    if zset_is_inline(meta) {
      let mut item_li = self.zset_item_li(view, meta).await?;
      let take = take.min(item_li.len());
      partial_shuffle(&mut item_li, take, state);
      item_li.truncate(take);
      return Ok(item_li);
    }
    let card = usize::try_from(card).unwrap_or(usize::MAX);
    if take >= card {
      // The reply itself is bounded by the cardinality.
      let mut item_li = self.zset_item_li(view, meta).await?;
      partial_shuffle(&mut item_li, take, state);
      item_li.truncate(take);
      return Ok(item_li);
    }
    let (start, end) = self.zset_index_range(meta.version);
    let mut begin = start.clone();
    begin.extend_from_slice(&rand_next(state).to_be_bytes());
    let mut out = Vec::with_capacity(take);
    let mut seen: HashSet<Vec<u8>> = HashSet::default();
    self
      .zset_sample_index_scan(
        view,
        meta.version,
        (&begin, &end),
        take,
        &mut ZSampleSink {
          out: &mut out,
          seen: &mut seen,
        },
      )
      .await?;
    if out.len() < take {
      // The wrap scan resumes before the random cursor, so it must target the
      // absolute `take` count; the helper stops once `out.len()` reaches it.
      self
        .zset_sample_index_scan(
          view,
          meta.version,
          (&start, &begin),
          take,
          &mut ZSampleSink {
            out: &mut out,
            seen: &mut seen,
          },
        )
        .await?;
    }
    Ok(out)
  }

  /// Streams distinct elements out of one index range.
  async fn zset_sample_index_scan(
    &self,
    view: &View<'_, B>,
    version: u64,
    range: (&[u8], &[u8]),
    take: usize,
    sink: &mut ZSampleSink<'_>,
  ) -> Result<()> {
    let (begin, end) = range;
    let prefix = self.zset_index_range(version).0;
    let mut cursor = begin.to_vec();
    while sink.out.len() < take && cursor.as_slice() < end {
      let need = (take - sink.out.len()).min(ZSET_SWEEP_PAGE as usize);
      let need = u32::try_from(need).unwrap_or(u32::MAX);
      let pair_li = self.view_scan(view, &cursor, end, need).await?;
      if pair_li.is_empty() {
        break;
      }
      let page_len = pair_li.len();
      for (row_key, _) in pair_li {
        let (sortable, member) = zset_index_decode(&prefix, &row_key)?;
        cursor = row_key;
        cursor.push(0);
        if sink.seen.insert(member.clone()) {
          sink
            .out
            .push(ZItem::new(zset_sortable_decode(sortable), member));
          if sink.out.len() >= take {
            return Ok(());
          }
        }
      }
      if page_len < usize::try_from(need).unwrap_or(usize::MAX) {
        break;
      }
    }
    Ok(())
  }

  /// Draws `repeat` elements with replacement from independent random slots.
  async fn zset_sample_repeat(
    &self,
    view: &View<'_, B>,
    meta: &ValkeyMeta,
    repeat: usize,
    state: &mut u64,
  ) -> Result<Vec<ZItem>> {
    if zset_is_inline(meta) {
      let item_li = self.zset_item_li(view, meta).await?;
      if item_li.is_empty() {
        return Ok(Vec::new());
      }
      let mut out = Vec::with_capacity(repeat);
      for _ in 0..repeat {
        let idx = rand_below(state, item_li.len());
        if let Some(item) = item_li.get(idx) {
          out.push(item.clone());
        }
      }
      return Ok(out);
    }
    let mut out = Vec::with_capacity(repeat);
    for _ in 0..repeat {
      let Some(item) = self.zset_seek_random(view, meta.version, state).await? else {
        break;
      };
      out.push(item);
    }
    Ok(out)
  }

  /// Reaches one element through a random slot of the score-order index.
  async fn zset_seek_random(
    &self,
    view: &View<'_, B>,
    version: u64,
    state: &mut u64,
  ) -> Result<Option<ZItem>> {
    let (start, end) = self.zset_index_range(version);
    let mut begin = start.clone();
    begin.extend_from_slice(&rand_next(state).to_be_bytes());
    if let Some(pair) = self
      .view_scan(view, &begin, &end, 1)
      .await?
      .into_iter()
      .next()
    {
      return zset_pair_item(&start, pair).map(Some);
    }
    let Some(pair) = self
      .view_scan(view, &start, &end, 1)
      .await?
      .into_iter()
      .next()
    else {
      return Ok(None);
    };
    zset_pair_item(&start, pair).map(Some)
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
    let budget = count.saturating_mul(ZSCAN_WORK_FACTOR);
    let mut scanned = 0_usize;
    let mut item_li = Vec::with_capacity(count);
    let mut last = None;
    let mut exhausted = false;
    while item_li.len() < count && scanned < budget {
      // Fetch a useful batch even for a small result count, so a selective
      // pattern costs one round trip per bounded page instead of one row.
      let need = (budget - scanned).min((count - item_li.len()).max(64));
      let need = u32::try_from(need).unwrap_or(u32::MAX);
      let pair_li = self.view_scan(view, &cursor_key, &end, need).await?;
      if pair_li.is_empty() {
        exhausted = true;
        break;
      }
      let page_len = pair_li.len();
      let mut full = false;
      for (row_key, _) in pair_li {
        let (sortable, member) = zset_index_decode(&start, &row_key)?;
        let item = ZItem::new(zset_sortable_decode(sortable), member);
        last = Some(item.clone());
        if zset_pattern_match(cfg, &item.member) {
          item_li.push(item);
        }
        cursor_key = row_key;
        cursor_key.push(0);
        if item_li.len() >= count {
          full = true;
          break;
        }
      }
      scanned = scanned.saturating_add(page_len);
      if full {
        break;
      }
      if page_len < usize::try_from(need).unwrap_or(usize::MAX) {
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

fn zset_pair_item(prefix: &[u8], pair: (Vec<u8>, Vec<u8>)) -> Result<ZItem> {
  let (sortable, member) = zset_index_decode(prefix, &pair.0)?;
  Ok(ZItem::new(zset_sortable_decode(sortable), member))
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
