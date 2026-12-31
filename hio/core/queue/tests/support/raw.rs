#![expect(
  dead_code,
  reason = "each test crate uses a subset of the shared queue adapters"
)]
//! Safe adapters for the raw queue entry points, for tests that uphold each
//! queue's documented producer/consumer cardinality.

use hio_queue::{LazySpscRing, RawQueue, RawSelectQueue, SpscRing};

/// Safe push/pop wrappers over [`RawQueue`] for single-endpoint tests.
pub trait TestQueue: RawQueue {
  #[inline]
  fn t_push(&self, item: Self::Item) -> Result<(), Self::Item> {
    // SAFETY: the calling test upholds the queue's producer cardinality.
    unsafe { self.try_push(item) }
  }

  #[inline]
  fn t_push_one(&self, item: Self::Item) -> Result<(), Self::Item> {
    // SAFETY: the calling test upholds the queue's producer cardinality.
    unsafe { self.try_push_one(item) }
  }

  #[inline]
  fn t_pop(&self) -> Option<Self::Item> {
    // SAFETY: the calling test upholds the queue's consumer cardinality.
    unsafe { self.try_pop() }
  }

  #[inline]
  fn t_pop_final(&self) -> Option<Self::Item> {
    // SAFETY: the calling test upholds the queue's consumer cardinality.
    unsafe { self.try_pop_final() }
  }
}

impl<Q: RawQueue + ?Sized> TestQueue for Q {}

/// Safe selection wrapper over [`RawSelectQueue`] for single-consumer tests.
pub trait TestSelect: RawSelectQueue {
  #[inline]
  fn t_select(&self) -> Option<Self::Token> {
    // SAFETY: the calling test upholds the queue's consumer cardinality.
    unsafe { self.try_select() }
  }
}

impl<Q: RawSelectQueue + ?Sized> TestSelect for Q {}

/// Safe batch wrappers for the two SPSC ring flavors.
pub trait TestSpscBatch<T> {
  fn t_push_batch(&self, src_li: &mut Vec<T>) -> usize;
  fn t_pop_batch(&self, out_li: &mut Vec<T>, max_cnt: usize) -> usize;
  fn t_pop_batch_mapped<U>(
    &self,
    out_li: &mut Vec<U>,
    max_cnt: usize,
    map: impl FnMut(T) -> U,
  ) -> usize;
}

impl<T> TestSpscBatch<T> for SpscRing<T> {
  #[inline]
  fn t_push_batch(&self, src_li: &mut Vec<T>) -> usize {
    // SAFETY: the calling test is the single producer of this ring.
    unsafe { self.push_batch(src_li) }
  }

  #[inline]
  fn t_pop_batch(&self, out_li: &mut Vec<T>, max_cnt: usize) -> usize {
    // SAFETY: the calling test is the single consumer of this ring.
    unsafe { self.pop_batch(out_li, max_cnt) }
  }

  #[inline]
  fn t_pop_batch_mapped<U>(
    &self,
    out_li: &mut Vec<U>,
    max_cnt: usize,
    map: impl FnMut(T) -> U,
  ) -> usize {
    // SAFETY: the calling test is the single consumer and `map` does not re-enter.
    unsafe { self.pop_batch_mapped(out_li, max_cnt, map) }
  }
}

impl<T> TestSpscBatch<T> for LazySpscRing<T> {
  #[inline]
  fn t_push_batch(&self, src_li: &mut Vec<T>) -> usize {
    // SAFETY: the calling test is the single producer of this ring.
    unsafe { self.push_batch(src_li) }
  }

  #[inline]
  fn t_pop_batch(&self, out_li: &mut Vec<T>, max_cnt: usize) -> usize {
    // SAFETY: the calling test is the single consumer of this ring.
    unsafe { self.pop_batch(out_li, max_cnt) }
  }

  #[inline]
  fn t_pop_batch_mapped<U>(
    &self,
    out_li: &mut Vec<U>,
    max_cnt: usize,
    map: impl FnMut(T) -> U,
  ) -> usize {
    // SAFETY: the calling test is the single consumer and `map` does not re-enter.
    unsafe { self.pop_batch_mapped(out_li, max_cnt, map) }
  }
}
