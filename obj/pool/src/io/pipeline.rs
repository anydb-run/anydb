//! Bounded sliding-window EC chunk write scheduler and single-core `!Send` shard buffer pool.

use core::{
  cell::RefCell,
  future::{Future, poll_fn},
  pin::{Pin, pin},
  task::{Context, Poll},
};
use std::rc::Rc;

use anydb_spi_obj::{ObjErr, ObjResult};

use super::ChunkWriteOut;
use crate::error::PoolErr;

/// Default maximum number of EC chunks concurrently in flight during multi-chunk writes.
pub(crate) const WRITE_PIPELINE_WINDOW: usize = 4;
const MAX_LOCAL_SHARD_POOL_CAP: usize = 64;

/// Single-core `!Send` lock-free buffer pool reusing shard and chunk buffers across writes.
#[derive(Debug, Clone, Default)]
pub struct LocalShardPool {
  free: Rc<RefCell<Vec<Vec<u8>>>>,
}

/// Contiguous single-allocation shard slab partitioned across `shard_cnt` equal shards.
#[derive(Debug, Clone)]
pub enum ShardSlab {
  /// Single contiguous allocation backed by [`LocalShardPool`].
  Contiguous {
    /// Backing contiguous buffer holding `shard_cnt` consecutive slices of `shard_len` bytes.
    buf: Vec<u8>,
    /// Fixed byte length of each shard slice inside `buf`.
    shard_len: usize,
    /// Number of logical shards packed in `buf`.
    shard_cnt: usize,
  },
  /// Non-contiguous shards produced by external multi-vec EC codecs.
  Split(Vec<Vec<u8>>),
}

impl ShardSlab {
  /// Wraps a single contiguous buffer partitioned into `shard_cnt` equal `shard_len` slices.
  #[inline]
  #[must_use]
  pub fn from_contiguous(buf: Vec<u8>, shard_cnt: usize, shard_len: usize) -> Self {
    Self::Contiguous {
      buf,
      shard_len,
      shard_cnt,
    }
  }

  /// Wraps per-shard vectors produced by external multi-vec EC codecs.
  #[inline]
  #[must_use]
  pub fn from_split(shards: Vec<Vec<u8>>) -> Self {
    Self::Split(shards)
  }

  /// Returns `true` when backed by a single contiguous allocation.
  #[inline]
  #[must_use]
  pub fn is_contiguous(&self) -> bool {
    matches!(self, Self::Contiguous { .. })
  }

  /// Returns the number of shard slots represented by this slab.
  #[inline]
  #[must_use]
  pub fn shard_cnt(&self) -> usize {
    match self {
      Self::Contiguous { shard_cnt, .. } => *shard_cnt,
      Self::Split(shards) => shards.len(),
    }
  }

  /// Returns the byte slice for shard `idx`, or `&[]` when out of bounds.
  #[inline]
  #[must_use]
  pub fn shard(&self, idx: usize) -> &[u8] {
    match self {
      Self::Contiguous {
        buf,
        shard_len,
        shard_cnt,
      } => {
        if idx >= *shard_cnt {
          return &[];
        }
        let Some(start) = idx.checked_mul(*shard_len) else {
          return &[];
        };
        if start >= buf.len() {
          return &[];
        }
        let end = start.saturating_add(*shard_len).min(buf.len());
        let Some(slice) = buf.get(start..end) else {
          return &[];
        };
        slice
      }
      Self::Split(shards) => shards.get(idx).map_or(&[], Vec::as_slice),
    }
  }

  /// Returns all underlying shard buffers to `pool` for lock-free reuse.
  #[inline]
  pub fn recycle_into(self, pool: &LocalShardPool) {
    match self {
      Self::Contiguous { buf, .. } => pool.release(buf),
      Self::Split(shards) => {
        for shard in shards {
          pool.release(shard);
        }
      }
    }
  }
}

impl LocalShardPool {
  /// Acquires a cleared buffer with capacity at least `min_cap`, preferring an existing
  /// sufficiently sized buffer in the free list before falling back to growth.
  #[inline]
  #[must_use]
  pub fn acquire(&self, min_cap: usize) -> Vec<u8> {
    let mut free = self.free.borrow_mut();
    let idx = free
      .iter()
      .rposition(|buf| buf.capacity() >= min_cap)
      .or_else(|| free.len().checked_sub(1));
    if let Some(pos) = idx {
      let mut buf = free.swap_remove(pos);
      buf.clear();
      if buf.capacity() < min_cap {
        buf.reserve(min_cap);
      }
      return buf;
    }
    Vec::with_capacity(min_cap)
  }

  /// Returns `buf` to the bounded single-core free list for reuse.
  #[inline]
  pub fn release(&self, mut buf: Vec<u8>) {
    if buf.capacity() == 0 {
      return;
    }
    let mut free = self.free.borrow_mut();
    if free.len() < MAX_LOCAL_SHARD_POOL_CAP {
      buf.clear();
      free.push(buf);
    }
  }

  /// Number of buffers currently cached in the free list.
  #[inline]
  #[must_use]
  pub fn free_cnt(&self) -> usize {
    self.free.borrow().len()
  }
}

pub(crate) type ChunkSlot<Fut> = (usize, Pin<Box<Fut>>);

/// Runs `total` chunk writes using a bounded sliding window of `window` concurrent chunks.
pub(super) async fn run_chunk_write_window<Fut>(
  total: usize,
  window: usize,
  mut on_launch: impl FnMut(usize) -> Result<(), (PoolErr, bool)>,
  mut make_fut: impl FnMut(usize) -> Fut,
) -> Result<Vec<ChunkWriteOut>, (PoolErr, bool)>
where
  Fut: Future<Output = Result<ChunkWriteOut, (PoolErr, bool)>>,
{
  let mut results: Vec<Option<ChunkWriteOut>> = (0..total).map(|_| None).collect();
  let cap = window.max(1).min(total);
  let mut active: Vec<Option<ChunkSlot<Fut>>> = (0..cap).map(|_| None).collect();
  let mut next_idx = 0_usize;
  let mut active_cnt = 0_usize;
  let mut completed_cnt = 0_usize;

  for slot in &mut active {
    if next_idx >= total {
      break;
    }
    on_launch(next_idx)?;
    *slot = Some((next_idx, Box::pin(make_fut(next_idx))));
    next_idx += 1;
    active_cnt += 1;
  }

  poll_fn(|cx| {
    loop {
      let mut progressed = false;
      for slot_idx in 0..active.len() {
        let polled = match active[slot_idx].as_mut() {
          Some((chunk_idx, fut)) => match fut.as_mut().poll(cx) {
            Poll::Ready(res) => Some((*chunk_idx, res)),
            Poll::Pending => None,
          },
          None => None,
        };
        let Some((chunk_idx, res)) = polled else {
          continue;
        };
        active[slot_idx] = None;
        active_cnt -= 1;
        progressed = true;
        match res {
          Ok(out) => {
            results[chunk_idx] = Some(out);
            completed_cnt += 1;
            if next_idx < total {
              if let Err(err) = on_launch(next_idx) {
                active.clear();
                return Poll::Ready(Err(err));
              }
              active[slot_idx] = Some((next_idx, Box::pin(make_fut(next_idx))));
              next_idx += 1;
              active_cnt += 1;
            }
          }
          Err((err, abandoned)) => {
            active.clear();
            let multi = completed_cnt > 0 || next_idx > 1;
            return Poll::Ready(Err((err, abandoned || multi)));
          }
        }
      }
      if completed_cnt >= total || active_cnt == 0 {
        return Poll::Ready(Ok(()));
      }
      if !progressed {
        return Poll::Pending;
      }
    }
  })
  .await?;

  Ok(results.into_iter().flatten().collect())
}

fn poll_active_chunk_slots<Fut>(
  active: &mut Vec<ChunkSlot<Fut>>,
  results: &mut [Option<ChunkWriteOut>],
  cx: &mut Context<'_>,
) -> Result<(), (PoolErr, bool)>
where
  Fut: Future<Output = Result<ChunkWriteOut, (PoolErr, bool)>>,
{
  let mut idx = 0_usize;
  while idx < active.len() {
    let polled = match active[idx].1.as_mut().poll(cx) {
      Poll::Ready(res) => Some(res),
      Poll::Pending => None,
    };
    let Some(res) = polled else {
      idx += 1;
      continue;
    };
    let (chunk_idx, _) = active.swap_remove(idx);
    match res {
      Ok(out) => {
        results[chunk_idx] = Some(out);
      }
      Err(err) => {
        active.clear();
        return Err(err);
      }
    }
  }
  Ok(())
}

/// Polls `make_pull` while simultaneously advancing already-submitted chunk writes in `active`.
pub(crate) async fn pull_while_driving<PullFut, WriteFut>(
  mut make_pull: impl FnMut() -> PullFut,
  active: &mut Vec<ChunkSlot<WriteFut>>,
  results: &mut [Option<ChunkWriteOut>],
) -> Result<Option<Vec<u8>>, (ObjErr, bool)>
where
  PullFut: Future<Output = ObjResult<Option<Vec<u8>>>>,
  WriteFut: Future<Output = Result<ChunkWriteOut, (PoolErr, bool)>>,
{
  let mut pull_fut = pin!(None::<PullFut>);
  poll_fn(|cx| {
    if let Err((err, abandoned)) = poll_active_chunk_slots(active, results, cx) {
      return Poll::Ready(Err((ObjErr::from(err), abandoned)));
    }
    if pull_fut.is_none() {
      pull_fut.as_mut().set(Some(make_pull()));
    }
    if let Some(fut) = pull_fut.as_mut().as_pin_mut() {
      match fut.poll(cx) {
        Poll::Ready(Ok(piece)) => return Poll::Ready(Ok(piece)),
        Poll::Ready(Err(err)) => {
          let had_active = !active.is_empty();
          active.clear();
          return Poll::Ready(Err((err, had_active)));
        }
        Poll::Pending => {}
      }
    }
    Poll::Pending
  })
  .await
}

/// Waits until `active.len() <= max_remaining`, propagating any failed chunk write immediately.
pub(crate) async fn drain_chunk_window<WriteFut>(
  active: &mut Vec<ChunkSlot<WriteFut>>,
  results: &mut [Option<ChunkWriteOut>],
  max_remaining: usize,
) -> Result<(), (PoolErr, bool)>
where
  WriteFut: Future<Output = Result<ChunkWriteOut, (PoolErr, bool)>>,
{
  poll_fn(|cx| {
    if let Err(err) = poll_active_chunk_slots(active, results, cx) {
      return Poll::Ready(Err(err));
    }
    if active.len() <= max_remaining {
      Poll::Ready(Ok(()))
    } else {
      Poll::Pending
    }
  })
  .await
}
