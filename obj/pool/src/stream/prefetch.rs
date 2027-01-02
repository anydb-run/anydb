//! Bounded sliding-window stream chunk prefetcher.

use core::{
  future::{Future, poll_fn},
  mem,
  ops::Range,
  pin::{Pin, pin},
  task::{Context, Poll},
};

use anydb_spi_obj::ObjResult;

use crate::error::PoolResult;

/// Maximum number of chunks or range windows prefetched ahead of stream delivery.
const STREAM_PREFETCH_WINDOW: usize = 3;

enum PrefetchSlot<Fut, T> {
  Empty,
  InFlight { seq: usize, fut: Pin<Box<Fut>> },
  Ready { seq: usize, res: PoolResult<T> },
}

pub(super) struct PrefetchRing<Fut, T> {
  slots: [PrefetchSlot<Fut, T>; STREAM_PREFETCH_WINDOW],
  next_fetch: usize,
  next_deliver: usize,
  end_seq: usize,
}

impl<Fut, T> PrefetchRing<Fut, T>
where
  Fut: Future<Output = PoolResult<T>>,
{
  pub(super) fn new(start_seq: usize, end_seq: usize) -> Self {
    Self {
      slots: [
        PrefetchSlot::Empty,
        PrefetchSlot::Empty,
        PrefetchSlot::Empty,
      ],
      next_fetch: start_seq,
      next_deliver: start_seq,
      end_seq,
    }
  }

  fn refill(&mut self, make_fut: &mut impl FnMut(usize) -> Fut) {
    while self.next_fetch < self.end_seq
      && self.next_fetch.saturating_sub(self.next_deliver) < STREAM_PREFETCH_WINDOW
    {
      let seq = self.next_fetch;
      let idx = seq % STREAM_PREFETCH_WINDOW;
      if !matches!(self.slots[idx], PrefetchSlot::Empty) {
        break;
      }
      self.slots[idx] = PrefetchSlot::InFlight {
        seq,
        fut: Box::pin(make_fut(seq)),
      };
      self.next_fetch += 1;
    }
  }

  fn poll_inflight(&mut self, cx: &mut Context<'_>) {
    for slot in &mut self.slots {
      if let PrefetchSlot::InFlight { seq, fut } = slot
        && let Poll::Ready(res) = fut.as_mut().poll(cx)
      {
        let seq = *seq;
        *slot = PrefetchSlot::Ready { seq, res };
      }
    }
  }

  pub(super) async fn next_item(
    &mut self,
    make_fut: &mut impl FnMut(usize) -> Fut,
  ) -> Option<PoolResult<T>> {
    if self.next_deliver >= self.end_seq {
      return None;
    }
    self.refill(make_fut);
    let target_seq = self.next_deliver;
    let target_idx = target_seq % STREAM_PREFETCH_WINDOW;
    poll_fn(|cx| {
      self.poll_inflight(cx);
      if matches!(
        self.slots[target_idx],
        PrefetchSlot::Ready { seq, .. } if seq == target_seq
      ) {
        Poll::Ready(())
      } else {
        Poll::Pending
      }
    })
    .await;
    let slot = mem::replace(&mut self.slots[target_idx], PrefetchSlot::Empty);
    self.next_deliver += 1;
    self.refill(make_fut);
    match slot {
      PrefetchSlot::Ready { res, .. } => Some(res),
      PrefetchSlot::Empty | PrefetchSlot::InFlight { .. } => None,
    }
  }
}

async fn call_on_chunk_with_ring<OFut, PFut, T>(
  ring: &mut PrefetchRing<PFut, T>,
  fut: OFut,
) -> ObjResult<()>
where
  OFut: Future<Output = ObjResult<()>>,
  PFut: Future<Output = PoolResult<T>>,
{
  let mut pinned = pin!(fut);
  poll_fn(|cx| {
    ring.poll_inflight(cx);
    pinned.as_mut().poll(cx)
  })
  .await
}

pub(super) async fn deliver_buf_with_ring<F, OFut, PFut, T>(
  ring: &mut PrefetchRing<PFut, T>,
  mut buf: Vec<u8>,
  slice: Range<usize>,
  chunk_byte: usize,
  on_chunk: &mut F,
) -> ObjResult<u64>
where
  F: FnMut(Vec<u8>) -> OFut,
  OFut: Future<Output = ObjResult<()>>,
  PFut: Future<Output = PoolResult<T>>,
{
  let slice_len = slice.end - slice.start;
  if slice.start == 0 && slice_len <= chunk_byte {
    buf.truncate(slice.end);
    call_on_chunk_with_ring(ring, on_chunk(buf)).await?;
    return Ok(slice_len as u64);
  }
  let mut sent = 0_u64;
  for part in buf[slice].chunks(chunk_byte) {
    sent = sent.saturating_add(part.len() as u64);
    call_on_chunk_with_ring(ring, on_chunk(part.to_vec())).await?;
  }
  Ok(sent)
}
