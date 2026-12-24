//! Bounded per-shard MVCC cursor pagination and multi-shard early-stop streaming merge.

use core::{cmp::Ordering, ops::Bound};
use std::collections::{BTreeMap, BinaryHeap, VecDeque};

use anydb_kv_lsm::LsmEngine;
use anydb_spi_kv::{
  KeyRange, KvBatch, KvBatchPushErr, KvErr, KvPair, KvResult, ScanStatus, ScanStop, WriteOp,
};
use anydb_spi_obj::ObjStore;
use anydb_spi_type::{COLOCATION_KEY_TAG, colocation_shard_slice};
use hio_trait::FsExtDriver;
use hlc_clock::{HlcTs, WallClock};

use super::{
  LsmKvStore,
  intent::join_concurrent,
  txn::BufferedWrite,
  util::map_lsm_err,
};
use crate::{
  mvcc::{decode_mvcc_key, decode_mvcc_val, encode_mvcc_key, encode_user_end, encode_user_prefix, is_meta_key},
  participant::scan_intents_in_range,
};

const MIN_PAGE_WINDOW: usize = 16;
const MAX_PAGE_WINDOW: usize = 512;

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
  if !end.is_empty() && start > end {
    return Err(KvErr::InvalidRange);
  }
  if limit == 0 || (!end.is_empty() && start == end) {
    return Ok((Vec::new(), false));
  }
  if reverse {
    scan_shard_mvcc_reverse(engine, start, end, read_ts, limit).await
  } else {
    scan_shard_mvcc_forward(engine, start, end, read_ts, limit).await
  }
}

async fn scan_shard_mvcc_forward<O: ObjStore, D: FsExtDriver>(
  engine: &LsmEngine<O, D>,
  start: &[u8],
  end: &[u8],
  read_ts: HlcTs,
  limit: usize,
) -> KvResult<(Vec<(Vec<u8>, Vec<u8>)>, bool)> {
  let mut cur_start = encode_user_prefix(start);
  let raw_end = if end.is_empty() {
    Vec::new()
  } else {
    encode_user_prefix(end)
  };
  let mut out: Vec<KvEntry> = Vec::with_capacity(limit.min(256));
  let mut last_resolved_key: Option<Vec<u8>> = None;

  loop {
    let remaining_needed = limit.saturating_sub(out.len()).saturating_add(1);
    let page_lim = remaining_needed
      .saturating_mul(2)
      .clamp(MIN_PAGE_WINDOW, MAX_PAGE_WINDOW);
    let rows = engine
      .scan(&cur_start, &raw_end, false, page_lim)
      .await
      .map_err(map_lsm_err)?;
    let row_cnt = rows.len();
    if row_cnt == 0 {
      return Ok((out, false));
    }

    let mut last_raw_key = Vec::new();
    let mut last_user_key: Option<Vec<u8>> = None;
    for (raw_k, raw_v) in rows {
      last_raw_key = raw_k;
      if is_meta_key(&last_raw_key) {
        continue;
      }
      let Some((user_k, ts)) = decode_mvcc_key(&last_raw_key) else {
        continue;
      };
      if user_k.as_slice() < start {
        continue;
      }
      if !end.is_empty() && user_k.as_slice() >= end {
        return Ok((out, false));
      }
      last_user_key = Some(user_k.clone());
      if last_resolved_key.as_deref() == Some(user_k.as_slice()) {
        continue;
      }
      if ts > read_ts {
        continue;
      }
      last_resolved_key = Some(user_k.clone());
      match decode_mvcc_val(&raw_v) {
        Some(Some(val)) => {
          if out.len() >= limit {
            return Ok((out, true));
          }
          out.push((user_k, val.to_vec()));
        }
        Some(None) => {}
        None => return Err(KvErr::Internal(Box::from("corrupt mvcc val"))),
      }
    }

    if row_cnt < page_lim {
      return Ok((out, false));
    }

    cur_start = if let Some(ref uk) = last_user_key
      && last_resolved_key.as_deref() == Some(uk.as_slice())
    {
      encode_user_end(uk)
    } else {
      last_raw_key.push(0);
      last_raw_key
    };
    if !raw_end.is_empty() && cur_start >= raw_end {
      return Ok((out, false));
    }
  }
}

async fn scan_shard_mvcc_reverse<O: ObjStore, D: FsExtDriver>(
  engine: &LsmEngine<O, D>,
  start: &[u8],
  end: &[u8],
  read_ts: HlcTs,
  limit: usize,
) -> KvResult<(Vec<(Vec<u8>, Vec<u8>)>, bool)> {
  let raw_start = encode_user_prefix(start);
  let mut cur_end = if end.is_empty() {
    Vec::new()
  } else {
    encode_user_prefix(end)
  };
  let mut out: Vec<KvEntry> = Vec::with_capacity(limit.min(256));

  loop {
    let remaining_needed = limit.saturating_sub(out.len()).saturating_add(1);
    let page_lim = remaining_needed
      .saturating_mul(2)
      .clamp(MIN_PAGE_WINDOW, MAX_PAGE_WINDOW);
    let rows = engine
      .scan(&raw_start, &cur_end, true, page_lim)
      .await
      .map_err(map_lsm_err)?;
    let row_cnt = rows.len();
    if row_cnt == 0 {
      return Ok((out, false));
    }
    let exhausted = row_cnt < page_lim;

    let mut cur_group_key: Option<Vec<u8>> = None;
    let mut cur_best_val: Option<Vec<u8>> = None;
    let mut last_raw_key = Vec::new();

    for (raw_k, raw_v) in rows {
      last_raw_key = raw_k;
      if is_meta_key(&last_raw_key) {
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
              if out.len() >= limit {
                return Ok((out, true));
              }
              out.push((prev_k, val.to_vec()));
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
            if out.len() >= limit {
              return Ok((out, true));
            }
            out.push((last_k, val.to_vec()));
          }
          Some(None) => {}
          None => return Err(KvErr::Internal(Box::from("corrupt mvcc val"))),
        }
      }
      return Ok((out, false));
    }

    if let Some(boundary_k) = cur_group_key.take() {
      // Boundary key in a full page may have newer versions just below the page floor; resolve directly.
      let mv_start = encode_mvcc_key(&boundary_k, read_ts);
      let mv_end = encode_user_end(&boundary_k);
      let exact = engine
        .scan(&mv_start, &mv_end, false, 1)
        .await
        .map_err(map_lsm_err)?;
      if let Some((_, raw_v)) = exact.into_iter().next() {
        match decode_mvcc_val(&raw_v) {
          Some(Some(val)) => {
            if out.len() >= limit {
              return Ok((out, true));
            }
            out.push((boundary_k.clone(), val.to_vec()));
          }
          Some(None) => {}
          None => return Err(KvErr::Internal(Box::from("corrupt mvcc val"))),
        }
      }
      cur_end = encode_user_prefix(&boundary_k);
    } else {
      cur_end = last_raw_key;
    }

    if cur_end <= raw_start {
      return Ok((out, false));
    }
  }
}

struct ShardStream {
  shard_idx: usize,
  buf: VecDeque<KvEntry>,
  has_more: bool,
  cur_start: Vec<u8>,
  cur_end: Vec<u8>,
}

impl ShardStream {
  fn new(shard_idx: usize, start: &[u8], end: &[u8]) -> Self {
    Self {
      shard_idx,
      buf: VecDeque::new(),
      has_more: true,
      cur_start: start.to_vec(),
      cur_end: end.to_vec(),
    }
  }
}

trait ScanSink {
  fn remaining(&self) -> usize;
  fn push(&mut self, key: &[u8], val: &[u8]) -> KvResult<bool>;
}

struct PairsSink {
  out: Vec<KvPair>,
  limit: usize,
}

impl ScanSink for PairsSink {
  fn remaining(&self) -> usize {
    self.limit.saturating_sub(self.out.len())
  }

  fn push(&mut self, key: &[u8], val: &[u8]) -> KvResult<bool> {
    if self.out.len() >= self.limit {
      return Ok(false);
    }
    self.out.push(KvPair {
      key: key.to_vec(),
      val: val.to_vec(),
    });
    Ok(true)
  }
}

struct BatchSink<'a> {
  out: &'a mut KvBatch,
  limit: usize,
  pushed: usize,
  status: ScanStatus,
}

impl ScanSink for BatchSink<'_> {
  fn remaining(&self) -> usize {
    self.limit.saturating_sub(self.pushed)
  }

  fn push(&mut self, key: &[u8], val: &[u8]) -> KvResult<bool> {
    if self.pushed >= self.limit {
      self.status = ScanStatus::More(ScanStop::Limit);
      return Ok(false);
    }
    match self.out.try_push_pair(key, val) {
      Ok(()) => {
        self.pushed += 1;
        Ok(true)
      }
      Err(KvBatchPushErr::BatchFull) => {
        self.status = ScanStatus::More(ScanStop::BatchFull);
        Ok(false)
      }
      Err(KvBatchPushErr::RowTooLarge) => {
        if self.pushed == 0 {
          return Err(KvErr::RowTooLarge);
        }
        self.status = ScanStatus::More(ScanStop::BatchFull);
        Ok(false)
      }
    }
  }
}

#[derive(Eq, PartialEq)]
struct StreamHead {
  key: Vec<u8>,
  stream_pos: usize,
  reverse: bool,
}

impl Ord for StreamHead {
  fn cmp(&self, other: &Self) -> Ordering {
    let key_ord = if self.reverse {
      self.key.cmp(&other.key)
    } else {
      other.key.cmp(&self.key)
    };
    key_ord.then_with(|| other.stream_pos.cmp(&self.stream_pos))
  }
}

impl PartialOrd for StreamHead {
  fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
    Some(self.cmp(other))
  }
}

impl<O: ObjStore, C: WallClock, D: FsExtDriver> LsmKvStore<O, C, D> {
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

  async fn resolve_range_intents(
    &self,
    shard_indices: &[usize],
    start: &[u8],
    end: &[u8],
    read_ts: HlcTs,
  ) -> KvResult<()> {
    let intent_fut_li: Vec<_> = shard_indices
      .iter()
      .map(|&shard_idx| async move {
        let shard = &self.shared.shard_li[shard_idx];
        let intent_li = scan_intents_in_range(shard, start, end).await?;
        let mut resolve_li = Vec::new();
        for (user_k, intent) in intent_li {
          if intent.start_ts <= read_ts {
            resolve_li.push((user_k, intent));
          }
        }
        for chunk in resolve_li.chunks(super::BATCH_CONCURRENCY) {
          let fut_li: Vec<_> = chunk
            .iter()
            .map(|(user_k, intent)| self.resolve_intent(shard_idx, user_k, intent))
            .collect();
          for res in join_concurrent(fut_li).await {
            res?;
          }
        }
        Ok::<(), KvErr>(())
      })
      .collect();
    for res in join_concurrent(intent_fut_li).await {
      res?;
    }
    Ok(())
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
    let shard = &self.shared.shard_li[stream.shard_idx];
    let (rows, has_more) = scan_shard_mvcc_page(
      shard,
      &stream.cur_start,
      &stream.cur_end,
      read_ts,
      reverse,
      window,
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
    self
      .scan_merge_into_sink(range, read_ts, overlay, &mut sink)
      .await?;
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
    self
      .scan_merge_into_sink(range, read_ts, overlay, &mut sink)
      .await?;
    Ok(sink.status)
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
    let shard_indices = self.shards_for_range(start, end)?;
    self
      .resolve_range_intents(&shard_indices, start, end, read_ts)
      .await?;

    let mut streams: Vec<ShardStream> = shard_indices
      .iter()
      .map(|&idx| ShardStream::new(idx, start, end))
      .collect();

    let init_window = sink.remaining().clamp(8, 128);
    {
      let fut_li: Vec<_> = streams
        .iter()
        .map(|st| {
          let shard = &self.shared.shard_li[st.shard_idx];
          scan_shard_mvcc_page(shard, start, end, read_ts, reverse, init_window)
        })
        .collect();
      let res_li = join_concurrent(fut_li).await;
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
    let mut heap = BinaryHeap::with_capacity(streams.len());
    for (pos, st) in streams.iter().enumerate() {
      if let Some((k, _)) = st.buf.front() {
        heap.push(StreamHead {
          key: k.clone(),
          stream_pos: pos,
          reverse,
        });
      }
    }

    loop {
      let ov_key = overlay_items.get(ov_pos).map(|(k, _)| *k);
      let heap_key = heap.peek().map(|h| h.key.as_slice());
      let win_key: Vec<u8> = match (ov_key, heap_key) {
        (None, None) => break,
        (Some(ok), None) => ok.to_vec(),
        (None, Some(hk)) => hk.to_vec(),
        (Some(ok), Some(hk)) => {
          if (reverse && ok >= hk) || (!reverse && ok <= hk) {
            ok.to_vec()
          } else {
            hk.to_vec()
          }
        }
      };

      let ov_val = if overlay_items
        .get(ov_pos)
        .is_some_and(|(k, _)| *k == win_key.as_slice())
      {
        let v = overlay_items[ov_pos].1;
        ov_pos += 1;
        Some(v)
      } else {
        None
      };

      let mut shard_val: Option<Vec<u8>> = None;
      while heap.peek().is_some_and(|h| h.key == win_key) {
        if let Some(head) = heap.pop() {
          let pos = head.stream_pos;
          if let Some((_, v)) = streams[pos].buf.pop_front()
            && shard_val.is_none()
          {
            shard_val = Some(v);
          }
          if streams[pos].buf.is_empty() && streams[pos].has_more {
            let win = sink.remaining().max(1).clamp(8, 128);
            self.refill_stream(&mut streams[pos], read_ts, reverse, win).await?;
          }
          if let Some((next_k, _)) = streams[pos].buf.front() {
            heap.push(StreamHead {
              key: next_k.clone(),
              stream_pos: pos,
              reverse,
            });
          }
        }
      }

      let effective_val: Option<&[u8]> = match ov_val {
        Some(v_opt) => v_opt,
        None => shard_val.as_deref(),
      };
      if let Some(val) = effective_val
        && !sink.push(&win_key, val)?
      {
        break;
      }
    }

    Ok(())
  }
}
