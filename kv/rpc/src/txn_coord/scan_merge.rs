//! Shared loser-tree streaming merge state and bounded fan-out helpers for multi-shard scans.

use core::cmp::Ordering;
use std::collections::VecDeque;

use anydb_cluster_route::RouteTarget;
use anydb_spi_kv::{KeyRange, KvPair};
use hio_exec::join_all;
use loser_tree::LoserTree;

use crate::proto::KvTxnScanResp;

/// Maximum concurrent per-shard scan RPCs issued in one fan-out wave.
pub(super) const SCAN_CONCURRENT_BATCH_MAX: usize = 16;

type ScanCmp = fn(&KvPair, &KvPair) -> Ordering;

fn cmp_forward(a: &KvPair, b: &KvPair) -> Ordering {
  a.key.cmp(&b.key)
}

fn cmp_reverse(a: &KvPair, b: &KvPair) -> Ordering {
  b.key.cmp(&a.key)
}

fn cmp_for(reverse: bool) -> ScanCmp {
  if reverse { cmp_reverse } else { cmp_forward }
}

/// Computes the initial per-shard fetch limit: `min(ceil(page_limit / active_shards) + 1, page_limit)`.
pub(super) fn initial_shard_limit(page_limit: usize, active_shards: usize) -> u32 {
  if page_limit == 0 {
    return 0;
  }
  let shards = active_shards.max(1);
  let per_shard = page_limit
    .div_ceil(shards)
    .saturating_add(1)
    .min(page_limit);
  u32::try_from(per_shard).unwrap_or(u32::MAX)
}

/// Computes the refill fetch limit when a single shard buffer drains mid-page.
pub(super) fn refill_shard_limit(remaining: usize, active_shards: usize) -> u32 {
  initial_shard_limit(remaining.max(1), active_shards)
}

/// Runs fallible futures in bounded waves of at most `max_conc`, failing fast after any wave error.
pub(super) async fn join_bounded<F, T, E>(fut_li: Vec<F>, max_conc: usize) -> Result<Vec<T>, E>
where
  F: Future<Output = Result<T, E>>,
{
  let cap = max_conc.max(1);
  let mut out = Vec::with_capacity(fut_li.len());
  let mut iter = fut_li.into_iter();
  loop {
    let batch: Vec<F> = iter.by_ref().take(cap).collect();
    if batch.is_empty() {
      break;
    }
    for res in join_all(batch).await {
      out.push(res?);
    }
  }
  Ok(out)
}

/// Outcome of consulting a stream's local buffer before advancing the loser tree.
pub(super) enum BufferedNext {
  Ready(Option<KvPair>),
  Fetch,
}

/// Per-shard scan cursor state retained across pages.
pub(super) struct MergeStream {
  pub(super) target: RouteTarget,
  pub(super) buf: VecDeque<KvPair>,
  pub(super) start: Vec<u8>,
  pub(super) end: Vec<u8>,
  pub(super) more: bool,
  pub(super) started: bool,
  pub(super) has_head: bool,
}

impl MergeStream {
  pub(super) fn needs_fill(&self) -> bool {
    !self.has_head && self.more
  }
}

/// Ordered per-shard buffers and loser tree driving early-stop streaming multi-shard scans.
pub(super) struct ShardMergeState {
  pub(super) streams: Vec<MergeStream>,
  pub(super) tree: LoserTree<KvPair, ScanCmp>,
  pub(super) reverse: bool,
  last_key: Vec<u8>,
  has_last: bool,
}

impl ShardMergeState {
  pub(super) fn new(target_li: &[RouteTarget], range: &KeyRange) -> Self {
    let streams = target_li
      .iter()
      .map(|&target| MergeStream {
        target,
        buf: VecDeque::new(),
        start: range.start.clone(),
        end: range.end.clone(),
        more: true,
        started: false,
        has_head: false,
      })
      .collect::<Vec<_>>();
    let tree: LoserTree<KvPair, ScanCmp> =
      LoserTree::new(vec![None; streams.len()], cmp_for(range.reverse));
    Self {
      streams,
      tree,
      reverse: range.reverse,
      last_key: Vec::new(),
      has_last: false,
    }
  }

  pub(super) fn apply_resp(&mut self, idx: usize, resp: KvTxnScanResp) -> Option<KvPair> {
    let stream = self.streams.get_mut(idx)?;
    stream.started = true;
    if resp.item_li.is_empty() {
      stream.more = false;
      stream.has_head = false;
      return None;
    }
    if resp.has_more
      && let Some(last) = resp.item_li.last()
    {
      if self.reverse {
        stream.end.clone_from(&last.key);
      } else {
        stream.start.clone_from(&last.key);
        stream.start.push(0);
      }
    }
    stream.more = resp.has_more;
    let mut item_iter = resp.item_li.into_iter();
    let head = item_iter.next().map(|item| KvPair {
      key: item.key,
      val: item.val,
    });
    for item in item_iter {
      stream.buf.push_back(KvPair {
        key: item.key,
        val: item.val,
      });
    }
    stream.has_head = head.is_some();
    head
  }

  pub(super) fn install_heads(&mut self, new_head_li: Vec<(usize, Option<KvPair>)>) {
    let mut head_li: Vec<Option<KvPair>> = vec![None; self.streams.len()];
    while let Some((idx, pair)) = self.tree.pop_winner() {
      if let Some(slot) = head_li.get_mut(idx) {
        *slot = Some(pair);
      }
    }
    for (idx, head) in new_head_li {
      if let Some(slot) = head_li.get_mut(idx) {
        *slot = head;
      }
    }
    self.tree = LoserTree::new(head_li, cmp_for(self.reverse));
  }

  pub(super) fn missing_indices(&self) -> Vec<usize> {
    self
      .streams
      .iter()
      .enumerate()
      .filter(|(_, stream)| stream.needs_fill())
      .map(|(idx, _)| idx)
      .collect()
  }

  pub(super) fn has_missing(&self) -> bool {
    self.streams.iter().any(MergeStream::needs_fill)
  }

  pub(super) fn active_stream_count(&self) -> usize {
    self
      .streams
      .iter()
      .filter(|stream| stream.has_head || stream.more || !stream.buf.is_empty())
      .count()
  }

  pub(super) fn has_pending(&self) -> bool {
    !self.tree.is_empty()
      || self
        .streams
        .iter()
        .any(|stream| stream.has_head || stream.more || !stream.buf.is_empty())
  }

  pub(super) fn winner_is_dup(&self) -> bool {
    self.has_last
      && self
        .tree
        .peek_winner()
        .is_some_and(|(_, pair)| self.last_key.as_slice() == pair.key.as_slice())
  }

  pub(super) fn pop_buffered_or_need_fetch(
    &mut self,
    idx: usize,
    need_next_now: bool,
  ) -> BufferedNext {
    let Some(stream) = self.streams.get_mut(idx) else {
      return BufferedNext::Ready(None);
    };
    if let Some(pair) = stream.buf.pop_front() {
      BufferedNext::Ready(Some(pair))
    } else if stream.more && need_next_now {
      BufferedNext::Fetch
    } else {
      stream.has_head = false;
      BufferedNext::Ready(None)
    }
  }

  pub(super) fn push_unique(&mut self, pair: KvPair, out: &mut Vec<KvPair>) {
    if self.has_last && self.last_key.as_slice() == pair.key.as_slice() {
      return;
    }
    self.has_last = true;
    self.last_key.clear();
    self.last_key.extend_from_slice(&pair.key);
    out.push(pair);
  }
}
