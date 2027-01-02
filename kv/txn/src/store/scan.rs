//! Bounded per-shard MVCC cursor pagination and multi-shard early-stop streaming merge.

use core::ops::Bound;
use std::collections::{BTreeMap, VecDeque};

use anydb_kv_lsm::LsmEngine;
use anydb_spi_kv::{KeyRange, KvBatch, KvErr, KvPair, KvResult, ScanStatus, WriteOp};
use anydb_spi_obj::{ObjStore, ObjStreamStore};
use anydb_spi_type::{COLOCATION_KEY_TAG, colocation_shard_slice};
use hio_exec::{cold_stack, join_all};
use hio_trait::FsExtDriver;
use hlc_clock::{HlcTs, WallClock};
use loser_tree::LoserTree;

mod project;
mod sink;

pub use project::{ScanProjection, ScanWindow};
use sink::{BatchSink, KeysSink, PairsSink, ScanSink};

use super::{LsmKvStore, check_mvcc_domain, txn::BufferedWrite};
use crate::{
  mvcc::{
    decode_intent_key_slice, decode_mvcc_key, decode_mvcc_val, encode_mvcc_key, encode_user_end,
    encode_user_prefix, is_meta_key,
  },
  participant::{IntentOp, IntentReadAction, IntentRecord, check_intent_for_read, map_lsm_err},
  participant_read::{bound_intent_window, find_blocking_intent_in_window},
};

const MIN_PAGE_WINDOW: usize = 16;
const MAX_PAGE_WINDOW: usize = 512;
const MAX_SCAN_WINDOW_BYTES: usize = 4 * 1024 * 1024;
const SCAN_HEADER_OVERHEAD_BYTES: usize = 64;
const SCAN_ROW_OVERHEAD_BYTES: usize = 16;

fn row_wire_bytes(key_len: usize, val_len: usize) -> usize {
  key_len
    .saturating_add(val_len)
    .saturating_add(SCAN_ROW_OVERHEAD_BYTES)
}

fn row_fits_window(out_len: usize, limit: usize, used_bytes: usize, row_bytes: usize) -> bool {
  if out_len >= limit {
    return false;
  }
  out_len == 0 || used_bytes.saturating_add(row_bytes) <= MAX_SCAN_WINDOW_BYTES
}

fn projected_val_len(projection: ScanProjection, val: &[u8]) -> usize {
  match projection {
    ScanProjection::Values => val.len(),
    ScanProjection::Keys => 0,
  }
}

type KvEntry = (Vec<u8>, Vec<u8>);
type OverlayEntry<'a> = (&'a [u8], Option<&'a [u8]>);

/// Scans at most `limit` live MVCC pairs from one shard in `[start, end)` at `read_ts`.
///
/// Returns `(pairs, has_more)` using bounded `LsmEngine::scan` windows instead of loading the
/// entire shard range into memory.
pub async fn scan_shard_mvcc_page<O: ObjStore, D: FsExtDriver>(
  engine: &LsmEngine<O, D>,
  start: &[u8],
  end: &[u8],
  read_ts: HlcTs,
  reverse: bool,
  limit: usize,
) -> KvResult<(Vec<(Vec<u8>, Vec<u8>)>, bool)> {
  let window = ScanWindow {
    start,
    end,
    read_ts,
    reverse,
    limit,
    projection: ScanProjection::Values,
  };
  let (rows, tail) = scan_window(engine, window).await?;
  Ok((rows, !matches!(tail, PageTail::Empty)))
}

enum PageTail {
  Empty,
  More,
  CheckDelete(Vec<u8>),
}

impl PageTail {
  fn extra(key: Vec<u8>, saw_intent: bool) -> Self {
    if saw_intent {
      Self::CheckDelete(key)
    } else {
      Self::More
    }
  }
}

/// Scans a page and checks the intents needed for both its rows and its continuation.
/// A returned intent must be resolved before the caller can use either result.
pub async fn scan_shard_mvcc_window<O: ObjStore, D: FsExtDriver>(
  engine: &LsmEngine<O, D>,
  window: ScanWindow<'_>,
) -> KvResult<(Vec<KvEntry>, bool, Option<(Vec<u8>, IntentRecord)>)> {
  let (rows, tail) = scan_window(engine, window).await?;
  if window.limit == 0 {
    return Ok((rows, false, None));
  }
  // Without an extra row, a first-write intent anywhere in the suffix can change has_more.
  let has_more = !matches!(tail, PageTail::Empty);
  let boundary = rows.last().filter(|_| has_more).map(|(k, _)| k.as_slice());
  let (lo, hi) = bound_intent_window(window.start, window.end, boundary, window.reverse);
  let mut lock = find_blocking_intent_in_window(
    engine,
    &lo,
    &hi,
    window.read_ts,
    window.reverse,
    window.limit,
  )
  .await?;
  // Intermediate intents cannot hide the extra row. Only a delete of that row can.
  if lock.is_none()
    && let PageTail::CheckDelete(key) = tail
    && let IntentReadAction::Resolve(intent) =
      check_intent_for_read(engine, &key, window.read_ts).await?
    && matches!(intent.op, IntentOp::Delete)
  {
    lock = Some((key, intent));
  }
  Ok((rows, has_more, lock))
}

async fn scan_window<O: ObjStore, D: FsExtDriver>(
  engine: &LsmEngine<O, D>,
  window: ScanWindow<'_>,
) -> KvResult<(Vec<KvEntry>, PageTail)> {
  check_mvcc_domain(engine.key_domain())?;
  if !window.end.is_empty() && window.start > window.end {
    return Err(KvErr::InvalidRange);
  }
  if window.limit == 0 || (!window.end.is_empty() && window.start == window.end) {
    return Ok((Vec::new(), PageTail::Empty));
  }
  if window.reverse {
    scan_shard_mvcc_reverse(engine, window).await
  } else {
    scan_shard_mvcc_forward(engine, window).await
  }
}

async fn scan_shard_mvcc_forward<O: ObjStore, D: FsExtDriver>(
  engine: &LsmEngine<O, D>,
  window: ScanWindow<'_>,
) -> KvResult<(Vec<KvEntry>, PageTail)> {
  let ScanWindow {
    start,
    end,
    read_ts,
    limit,
    projection,
    ..
  } = window;
  let mut cur_start = if start.is_empty() {
    Vec::new()
  } else {
    encode_user_prefix(start)
  };
  let raw_end = if end.is_empty() {
    Vec::new()
  } else {
    encode_user_prefix(end)
  };
  let mut out: Vec<KvEntry> = Vec::with_capacity(limit.min(256));
  let mut used_bytes = SCAN_HEADER_OVERHEAD_BYTES;
  let mut saw_intent = false;
  let mut last_resolved_key: Option<Vec<u8>> = None;

  loop {
    let remaining_needed = limit.saturating_sub(out.len()).saturating_add(1);
    let page_lim = remaining_needed
      .saturating_mul(2)
      .clamp(MIN_PAGE_WINDOW, MAX_PAGE_WINDOW);
    let rows = cold_stack(engine.scan(&cur_start, &raw_end, false, page_lim))
      .await
      .map_err(map_lsm_err)?;
    let row_cnt = rows.len();
    if row_cnt == 0 {
      return Ok((out, PageTail::Empty));
    }

    let mut last_raw_key = Vec::new();
    for (raw_k, raw_v) in rows {
      last_raw_key = raw_k;
      if is_meta_key(&last_raw_key) {
        saw_intent |= decode_intent_key_slice(&last_raw_key).is_some();
        continue;
      }
      let Some((user_k, ts)) = decode_mvcc_key(&last_raw_key) else {
        continue;
      };
      if user_k.as_slice() < start {
        continue;
      }
      if !end.is_empty() && user_k.as_slice() >= end {
        return Ok((out, PageTail::Empty));
      }
      if last_resolved_key.as_deref() == Some(user_k.as_slice()) {
        continue;
      }
      if ts > read_ts {
        continue;
      }
      last_resolved_key = Some(user_k.clone());
      match decode_mvcc_val(&raw_v) {
        Some(Some(val)) => {
          let row_bytes = row_wire_bytes(user_k.len(), projected_val_len(projection, val));
          if !row_fits_window(out.len(), limit, used_bytes, row_bytes) {
            return Ok((out, PageTail::extra(user_k, saw_intent)));
          }
          used_bytes = used_bytes.saturating_add(row_bytes);
          out.push(projection.entry(user_k, val));
        }
        Some(None) => {}
        None => return Err(KvErr::Internal(Box::from("corrupt mvcc val"))),
      }
    }

    if row_cnt < page_lim {
      return Ok((out, PageTail::Empty));
    }

    let domain = engine.key_domain();
    let boundary = domain.split_key(&last_raw_key);
    cur_start = if last_resolved_key.as_deref() == Some(boundary) {
      encode_user_end(boundary)
    } else {
      // Increment the kind byte in place. Appending a byte would move the user-key split.
      let kind = last_raw_key.last_mut().ok_or(KvErr::InvalidRange)?;
      *kind = kind.checked_add(1).ok_or(KvErr::InvalidRange)?;
      last_raw_key
    };
    if !raw_end.is_empty() && !domain.cmp_keys(&cur_start, &raw_end).is_lt() {
      return Ok((out, PageTail::Empty));
    }
  }
}

async fn scan_shard_mvcc_reverse<O: ObjStore, D: FsExtDriver>(
  engine: &LsmEngine<O, D>,
  window: ScanWindow<'_>,
) -> KvResult<(Vec<KvEntry>, PageTail)> {
  let ScanWindow {
    start,
    end,
    read_ts,
    limit,
    projection,
    ..
  } = window;
  let raw_start = if start.is_empty() {
    Vec::new()
  } else {
    encode_user_prefix(start)
  };
  let mut cur_end = if end.is_empty() {
    Vec::new()
  } else {
    encode_user_prefix(end)
  };
  let mut out: Vec<KvEntry> = Vec::with_capacity(limit.min(256));
  let mut used_bytes = SCAN_HEADER_OVERHEAD_BYTES;
  let mut saw_intent = false;

  loop {
    let remaining_needed = limit.saturating_sub(out.len()).saturating_add(1);
    let page_lim = remaining_needed
      .saturating_mul(2)
      .clamp(MIN_PAGE_WINDOW, MAX_PAGE_WINDOW);
    let rows = cold_stack(engine.scan(&raw_start, &cur_end, true, page_lim))
      .await
      .map_err(map_lsm_err)?;
    let row_cnt = rows.len();
    if row_cnt == 0 {
      return Ok((out, PageTail::Empty));
    }
    let exhausted = row_cnt < page_lim;

    let mut cur_group_key: Option<Vec<u8>> = None;
    let mut cur_best_val: Option<Vec<u8>> = None;
    let mut last_raw_key = Vec::new();

    for (raw_k, raw_v) in rows {
      last_raw_key = raw_k;
      if is_meta_key(&last_raw_key) {
        saw_intent |= decode_intent_key_slice(&last_raw_key).is_some();
        continue;
      }
      let Some((user_k, ts)) = decode_mvcc_key(&last_raw_key) else {
        continue;
      };
      if user_k.as_slice() < start || (!end.is_empty() && user_k.as_slice() >= end) {
        continue;
      }
      if cur_group_key.as_deref() != Some(user_k.as_slice()) {
        if let Some(prev_k) = cur_group_key.take()
          && let Some(prev_raw_v) = cur_best_val.take()
        {
          match decode_mvcc_val(&prev_raw_v) {
            Some(Some(val)) => {
              let row_bytes = row_wire_bytes(prev_k.len(), projected_val_len(projection, val));
              if !row_fits_window(out.len(), limit, used_bytes, row_bytes) {
                return Ok((out, PageTail::extra(prev_k, saw_intent)));
              }
              used_bytes = used_bytes.saturating_add(row_bytes);
              out.push(projection.entry(prev_k, val));
            }
            Some(None) => {}
            None => return Err(KvErr::Internal(Box::from("corrupt mvcc val"))),
          }
        }
        cur_group_key = Some(user_k);
        cur_best_val = None;
      }
      if ts <= read_ts {
        // Within a user key, reverse scan yields oldest-to-newest `ts`; keep the newest `<= read_ts`.
        cur_best_val = Some(raw_v);
      }
    }

    if exhausted {
      if let Some(last_k) = cur_group_key.take()
        && let Some(last_raw_v) = cur_best_val.take()
      {
        match decode_mvcc_val(&last_raw_v) {
          Some(Some(val)) => {
            let row_bytes = row_wire_bytes(last_k.len(), projected_val_len(projection, val));
            if !row_fits_window(out.len(), limit, used_bytes, row_bytes) {
              return Ok((out, PageTail::extra(last_k, saw_intent)));
            }
            out.push(projection.entry(last_k, val));
          }
          Some(None) => {}
          None => return Err(KvErr::Internal(Box::from("corrupt mvcc val"))),
        }
      }
      return Ok((out, PageTail::Empty));
    }

    if let Some(boundary_k) = cur_group_key.take() {
      // Boundary key in a full page may have newer versions just below the page floor; resolve directly.
      let mv_start = encode_mvcc_key(&boundary_k, read_ts);
      let mv_end = encode_user_end(&boundary_k);
      let exact = cold_stack(engine.scan(&mv_start, &mv_end, false, 1))
        .await
        .map_err(map_lsm_err)?;
      cur_end = encode_user_prefix(&boundary_k);
      if let Some((_, raw_v)) = exact.into_iter().next() {
        match decode_mvcc_val(&raw_v) {
          Some(Some(val)) => {
            let row_bytes = row_wire_bytes(boundary_k.len(), projected_val_len(projection, val));
            if !row_fits_window(out.len(), limit, used_bytes, row_bytes) {
              // A partial reverse group may not yet include its intent trailer.
              return Ok((out, PageTail::CheckDelete(boundary_k)));
            }
            used_bytes = used_bytes.saturating_add(row_bytes);
            out.push(projection.entry(boundary_k, val));
          }
          Some(None) => {}
          None => return Err(KvErr::Internal(Box::from("corrupt mvcc val"))),
        }
      }
    } else {
      cur_end = last_raw_key;
    }

    if !engine.key_domain().cmp_keys(&cur_end, &raw_start).is_gt() {
      return Ok((out, PageTail::Empty));
    }
  }
}

struct ShardStream {
  shard_idx: usize,
  buf: VecDeque<KvEntry>,
  has_more: bool,
  cur_start: Vec<u8>,
  cur_end: Vec<u8>,
  projection: ScanProjection,
}

impl ShardStream {
  fn new(shard_idx: usize, start: &[u8], end: &[u8], projection: ScanProjection) -> Self {
    Self {
      shard_idx,
      buf: VecDeque::new(),
      has_more: true,
      cur_start: start.to_vec(),
      cur_end: end.to_vec(),
      projection,
    }
  }
}

impl<O: ObjStore + ObjStreamStore, C: WallClock, D: FsExtDriver> LsmKvStore<O, C, D> {
  pub(super) fn shards_for_range(&self, start: &[u8], end: &[u8]) -> KvResult<Vec<usize>> {
    if start.first() == Some(&COLOCATION_KEY_TAG)
      && end.first() == Some(&COLOCATION_KEY_TAG)
      && let Ok(s_slice) = colocation_shard_slice(start)
      && let Ok(e_slice) = colocation_shard_slice(end)
      && s_slice == e_slice
    {
      return Ok(vec![self.shard_for(start)?]);
    }
    Ok((0..self.shared.shard_li.len()).collect())
  }

  async fn fetch_checked_shard_page(
    &self,
    shard_idx: usize,
    window: ScanWindow<'_>,
  ) -> KvResult<(Vec<KvEntry>, bool)> {
    let shard = &self.shared.shard_li[shard_idx];
    loop {
      let (rows, has_more, lock) = scan_shard_mvcc_window(shard, window).await?;
      if let Some((lock_key, intent)) = lock {
        self.resolve_intent(shard_idx, &lock_key, &intent).await?;
        continue;
      }
      return Ok((rows, has_more));
    }
  }

  async fn refill_stream(
    &self,
    stream: &mut ShardStream,
    read_ts: HlcTs,
    reverse: bool,
    window: usize,
  ) -> KvResult<()> {
    if !stream.has_more {
      return Ok(());
    }
    let (rows, has_more) = self
      .fetch_checked_shard_page(
        stream.shard_idx,
        ScanWindow {
          start: &stream.cur_start,
          end: &stream.cur_end,
          read_ts,
          reverse,
          limit: window,
          projection: stream.projection,
        },
      )
      .await?;
    stream.has_more = has_more;
    if let Some((last_k, _)) = rows.last() {
      if reverse {
        stream.cur_end = last_k.clone();
      } else {
        let mut next = last_k.clone();
        next.push(0);
        stream.cur_start = next;
      }
    } else {
      stream.has_more = false;
    }
    stream.buf.extend(rows);
    Ok(())
  }

  pub(super) async fn scan_pairs_with_overlay(
    &self,
    range: &KeyRange,
    read_ts: HlcTs,
    overlay: Option<&BTreeMap<Vec<u8>, BufferedWrite>>,
  ) -> KvResult<Vec<KvPair>> {
    if !range.end.is_empty() && range.start > range.end {
      return Err(KvErr::InvalidRange);
    }
    if range.limit == 0 || (!range.end.is_empty() && range.start == range.end) {
      return Ok(Vec::new());
    }
    let mut sink = PairsSink {
      out: Vec::with_capacity(range.limit.min(256)),
      limit: range.limit,
    };
    cold_stack(self.scan_merge_into_sink(range, read_ts, overlay, &mut sink)).await?;
    Ok(sink.out)
  }

  pub(super) async fn scan_batch_with_overlay(
    &self,
    range: &KeyRange,
    read_ts: HlcTs,
    overlay: Option<&BTreeMap<Vec<u8>, BufferedWrite>>,
    out: &mut KvBatch,
  ) -> KvResult<ScanStatus> {
    out.clear();
    if !range.end.is_empty() && range.start > range.end {
      return Err(KvErr::InvalidRange);
    }
    if range.limit == 0 || (!range.end.is_empty() && range.start == range.end) {
      return Ok(ScanStatus::Exhausted);
    }
    let mut sink = BatchSink {
      out,
      limit: range.limit,
      pushed: 0,
      status: ScanStatus::Exhausted,
    };
    cold_stack(self.scan_merge_into_sink(range, read_ts, overlay, &mut sink)).await?;
    Ok(sink.status)
  }

  /// Collects live user keys in `[start, end)` and discards their values instead of copying
  /// them into a `KvBatch`.
  ///
  /// Returns the sorted, de-duplicated keys along with a `has_more` flag that is set when the
  /// key count or byte budget stopped the scan before the range was exhausted.
  pub(super) async fn scan_keys_in_range(
    &self,
    start: &[u8],
    end: &[u8],
    read_ts: HlcTs,
    limit: usize,
    byte_budget: usize,
  ) -> KvResult<(Vec<Vec<u8>>, bool)> {
    if !end.is_empty() && start > end {
      return Err(KvErr::InvalidRange);
    }
    if limit == 0 || (!end.is_empty() && start == end) {
      return Ok((Vec::new(), false));
    }
    let mut sink = KeysSink {
      out: Vec::with_capacity(limit.min(256)),
      limit,
      byte_budget,
      used_bytes: 0,
      truncated: false,
    };
    let range = KeyRange::forward(start, end, limit);
    cold_stack(self.scan_merge_into_sink(&range, read_ts, None, &mut sink)).await?;
    Ok((sink.out, sink.truncated))
  }

  async fn scan_merge_into_sink<K: ScanSink>(
    &self,
    range: &KeyRange,
    read_ts: HlcTs,
    overlay: Option<&BTreeMap<Vec<u8>, BufferedWrite>>,
    sink: &mut K,
  ) -> KvResult<()> {
    let start = range.start.as_slice();
    let end = range.end.as_slice();
    let reverse = range.reverse;
    let projection = sink.projection();
    let shard_indices = self.shards_for_range(start, end)?;

    let mut streams: Vec<ShardStream> = shard_indices
      .iter()
      .map(|&idx| ShardStream::new(idx, start, end, projection))
      .collect();

    let init_window = sink.remaining().clamp(1, 128);
    {
      let fut_li: Vec<_> = streams
        .iter()
        .map(|st| {
          self.fetch_checked_shard_page(
            st.shard_idx,
            ScanWindow {
              start,
              end,
              read_ts,
              reverse,
              limit: init_window,
              projection,
            },
          )
        })
        .collect();
      let res_li = join_all(fut_li).await;
      for (st, res) in streams.iter_mut().zip(res_li) {
        let (rows, has_more) = res?;
        st.has_more = has_more;
        if let Some((last_k, _)) = rows.last() {
          if reverse {
            st.cur_end = last_k.clone();
          } else {
            let mut next = last_k.clone();
            next.push(0);
            st.cur_start = next;
          }
        } else {
          st.has_more = false;
        }
        st.buf.extend(rows);
      }
    }

    let overlay_items: Vec<OverlayEntry<'_>> = match overlay {
      Some(buf) => {
        let upper = if end.is_empty() {
          Bound::Unbounded
        } else {
          Bound::Excluded(end)
        };
        let range_iter = buf.range::<[u8], _>((Bound::Included(start), upper));
        let mut items = Vec::new();
        if reverse {
          for (k, w) in range_iter.rev() {
            items.push(match &w.op {
              WriteOp::Put(v) => (k.as_slice(), Some(v.as_slice())),
              WriteOp::Delete => (k.as_slice(), None),
            });
          }
        } else {
          for (k, w) in range_iter {
            items.push(match &w.op {
              WriteOp::Put(v) => (k.as_slice(), Some(v.as_slice())),
              WriteOp::Delete => (k.as_slice(), None),
            });
          }
        }
        items
      }
      None => Vec::new(),
    };
    let mut ov_pos = 0_usize;
    let init_heads: Vec<Option<KvEntry>> =
      streams.iter_mut().map(|st| st.buf.pop_front()).collect();
    let mut tree = LoserTree::new(init_heads, move |a: &KvEntry, b: &KvEntry| {
      if reverse {
        b.0.cmp(&a.0)
      } else {
        a.0.cmp(&b.0)
      }
    });

    loop {
      let ov_key = overlay_items.get(ov_pos).map(|(k, _)| *k);
      let tree_key = tree.peek_winner().map(|(_, (k, _))| k.as_slice());
      let take_tree = match (ov_key, tree_key) {
        (None, None) => break,
        (Some(_), None) => false,
        (None, Some(_)) => true,
        (Some(ok), Some(hk)) => (reverse && hk >= ok) || (!reverse && hk <= ok),
      };

      if !take_tree {
        let Some((ok, ov_val)) = overlay_items.get(ov_pos).copied() else {
          break;
        };
        ov_pos += 1;
        if let Some(val) = ov_val
          && !sink.push_borrowed(ok, val)?
        {
          break;
        }
        continue;
      }

      let ov_override = if ov_key == tree_key {
        let v = overlay_items[ov_pos].1;
        ov_pos += 1;
        Some(v)
      } else {
        None
      };

      let mut best_entry: Option<KvEntry> = None;
      while let Some((pos, (head_k, _))) = tree.peek_winner() {
        let matches_win = best_entry.as_ref().is_none_or(|(win_k, _)| head_k == win_k);
        if !matches_win {
          break;
        }
        if streams[pos].buf.is_empty() && streams[pos].has_more {
          let win = sink.remaining().max(1).clamp(1, 128);
          self
            .refill_stream(&mut streams[pos], read_ts, reverse, win)
            .await?;
        }
        if let Some((_, entry)) = tree.replace_winner(streams[pos].buf.pop_front())
          && best_entry.is_none()
        {
          best_entry = Some(entry);
        }
      }

      let Some((win_k, win_v)) = best_entry else {
        break;
      };
      let keep_going = match ov_override {
        Some(Some(val)) => sink.push_borrowed(&win_k, val)?,
        Some(None) => true,
        None => sink.push_entry(win_k, win_v)?,
      };
      if !keep_going {
        break;
      }
    }

    Ok(())
  }
}
