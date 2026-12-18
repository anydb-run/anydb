//! Bounded cooperative checkpoints shared by synchronous inner loops.
//!
//! Operators check cancellation, CPU budget and deadlines at every batch
//! boundary; loops that can spend an unbounded amount of work inside one batch
//! advance a tick counter and run the same checkpoint every bounded step.
//! Fallible adaptive merge sort uses the same tick so a huge in-memory sort
//! stops while it is running instead of finishing before the next boundary.

use core::{
  cell::{Cell, RefCell},
  cmp::Ordering,
  mem::{size_of, swap},
};
use std::{rc::Rc, time::Instant};

use anydb_base::{TimeoutBudget, cpu};
use hio::sync::AbortToken;

use crate::error::{Error, Result};

/// Iterations, comparisons or swaps between two synchronous checkpoints.
pub(crate) const CHECKPOINT_STRIDE: usize = 1_024;

/// Whether `step` is the last iteration of a checkpoint stride.
///
/// Step zero never fires, so a hot predicate or one-row loop checks nothing
/// until it has actually walked a full stride of work.
#[inline]
pub const fn tick_due(step: usize) -> bool {
  step & (CHECKPOINT_STRIDE - 1) == CHECKPOINT_STRIDE - 1
}

/// Cancellation, CPU and deadline state shared by one synchronous loop.
#[derive(Clone)]
pub struct SyncCheckpoint {
  abort: Option<AbortToken>,
  budget: TimeoutBudget,
}

impl SyncCheckpoint {
  /// Builds a checkpoint from the active abort token and timeout budget.
  pub fn new(budget: TimeoutBudget, abort: Option<AbortToken>) -> Self {
    Self { abort, budget }
  }

  /// A checkpoint that observes only the thread CPU meter.
  pub const fn none() -> Self {
    Self {
      abort: None,
      budget: TimeoutBudget::empty(),
    }
  }

  /// Timeout budget carried by this checkpoint.
  #[inline]
  pub const fn budget(&self) -> TimeoutBudget {
    self.budget
  }

  /// Cancellation token carried by this checkpoint.
  #[inline]
  pub fn abort(&self) -> Option<AbortToken> {
    self.abort.clone()
  }

  /// Checks cancellation, CPU budget and deadlines in that order.
  pub fn check(&self) -> Result<()> {
    if let Some(token) = &self.abort
      && token.is_aborted()
    {
      return Err(Error::Canceled);
    }
    cpu::checkpoint()?;
    if let Some(kind) = self.budget.expired_kind(Instant::now()) {
      return Err(Error::Timeout(kind));
    }
    Ok(())
  }

  /// Runs [`Self::check`] every bounded synchronous-loop step.
  #[inline]
  pub fn tick(&self, step: usize) -> Result<()> {
    if tick_due(step) { self.check() } else { Ok(()) }
  }

  /// Checkpoint published by the innermost active execution context.
  pub fn current() -> Option<Self> {
    ACTIVE_CHECKPOINT.with(|stack| stack.borrow().last().map(|slot| slot.borrow().clone()))
  }
}

type AmbientSlot = Rc<RefCell<SyncCheckpoint>>;

thread_local! {
  /// Stack of contexts that publish their checkpoint to synchronous loops.
  static ACTIVE_CHECKPOINT: RefCell<Vec<AmbientSlot>> = const { RefCell::new(Vec::new()) };
}

/// Execution-scoped publication state of one [`crate::ExecContext`].
///
/// The checkpoint is published only while an actual execution call holds an
/// [`AmbientScope`], so a suspended portal that keeps its context alive never
/// leaves a stale entry for later statements or sessions on the same thread.
pub(crate) struct AmbientState {
  slot: AmbientSlot,
  depth: Cell<u32>,
}

impl AmbientState {
  /// Creates an unpublished checkpoint state for one context.
  pub(crate) fn new(budget: TimeoutBudget, abort: Option<AbortToken>) -> Rc<Self> {
    Rc::new(Self {
      slot: Rc::new(RefCell::new(SyncCheckpoint::new(budget, abort))),
      depth: Cell::new(0),
    })
  }

  /// Publishes this context for one synchronous poll segment.
  pub(crate) fn publish(self: &Rc<Self>) -> AmbientScope {
    if self.depth.get() == 0 {
      ACTIVE_CHECKPOINT.with(|stack| stack.borrow_mut().push(Rc::clone(&self.slot)));
    }
    self.depth.set(self.depth.get().saturating_add(1));
    AmbientScope {
      state: Rc::clone(self),
    }
  }

  /// Refreshes the published checkpoint after the context state changed.
  pub(crate) fn update(&self, budget: TimeoutBudget, abort: Option<AbortToken>) {
    *self.slot.borrow_mut() = SyncCheckpoint::new(budget, abort);
    if self.depth.get() == 0 {
      return;
    }
    ACTIVE_CHECKPOINT.with(|stack| {
      let mut stack = stack.borrow_mut();
      if let Some(position) = stack.iter().position(|slot| Rc::ptr_eq(slot, &self.slot))
        && position + 1 != stack.len()
      {
        let slot = stack.remove(position);
        stack.push(slot);
      }
    });
  }
}

/// Removes one execution-scoped checkpoint publication on drop.
pub(crate) struct AmbientScope {
  state: Rc<AmbientState>,
}

impl Drop for AmbientScope {
  fn drop(&mut self) {
    let depth = self.state.depth.get();
    if depth > 1 {
      self.state.depth.set(depth - 1);
      return;
    }
    self.state.depth.set(0);
    ACTIVE_CHECKPOINT.with(|stack| {
      let mut stack = stack.borrow_mut();
      if let Some(position) = stack
        .iter()
        .rposition(|slot| Rc::ptr_eq(slot, &self.state.slot))
      {
        stack.remove(position);
      }
    });
  }
}

/// Monotonic loop step shared across calls of one operator or batch.
#[derive(Debug, Default)]
pub(crate) struct StepCounter {
  step: usize,
}

impl StepCounter {
  /// Creates a counter starting at step zero.
  pub(crate) const fn new() -> Self {
    Self { step: 0 }
  }

  /// Returns the next step and advances the counter.
  #[inline]
  pub(crate) fn next(&mut self) -> usize {
    let step = self.step;
    self.step = self.step.wrapping_add(1);
    step
  }
}

/// Runs the active checkpoint on a bounded synchronous-loop step.
///
/// Executor loops with an [`crate::ExecContext`] publish their abort token,
/// CPU meter and deadline budget through the active thread-local checkpoint,
/// so synchronous host helpers observe all three without threading a context
/// through every operator. Without an active context only the CPU meter runs.
pub fn checkpoint_tick(step: usize) -> Result<()> {
  if !tick_due(step) {
    return Ok(());
  }
  if let Some(active) = SyncCheckpoint::current() {
    active.check()
  } else {
    cpu::checkpoint().map_err(Error::from)
  }
}

/// Bytes of the two temporary index buffers used by a fallible merge sort.
pub(crate) fn sort_index_byte(len: usize) -> usize {
  len.saturating_mul(size_of::<usize>()).saturating_mul(2)
}

/// Shared step counter and checkpoint callback for one synchronous sort.
struct Ticker<'a> {
  step: &'a mut usize,
  checkpoint: &'a mut dyn FnMut() -> Result<()>,
}

impl Ticker<'_> {
  fn advance(&mut self) -> Result<()> {
    *self.step = (*self.step).wrapping_add(1);
    if *self.step & (CHECKPOINT_STRIDE - 1) == 0 {
      (self.checkpoint)()?;
    }
    Ok(())
  }
}

/// Sorts `items` stably while polling `checkpoint` every bounded step.
///
/// Sorted and fully descending inputs finish in one linear scan with no
/// temporary allocation. Any other input uses an adaptive natural merge sort
/// with two reusable index buffers, so already ordered runs are discovered
/// once instead of re-merging every pass. `memory` is `(used_byte, limit_byte)`
/// and rejects the temporary index allocation whenever the used bytes plus the
/// index buffers exceed `work_mem`, including when the caller already reports
/// bytes above the limit; the caller may then fall back to
/// [`try_sort_by_in_place`].
pub(crate) fn try_sort_by<T>(
  items: &mut [T],
  mut cmp: impl FnMut(&T, &T) -> Ordering,
  mut checkpoint: impl FnMut() -> Result<()>,
  memory: Option<(usize, usize)>,
) -> Result<()> {
  let len = items.len();
  if len < 2 {
    return Ok(());
  }
  let mut tick = 0usize;
  let mut ticker = Ticker {
    step: &mut tick,
    checkpoint: &mut checkpoint,
  };
  if precheck(items, &mut cmp, &mut ticker)? {
    return Ok(());
  }
  let index_byte = sort_index_byte(len);
  if let Some((used, limit)) = memory
    && used.saturating_add(index_byte) > limit
  {
    return Err(Error::WorkMemExceeded);
  }
  let mut order: Vec<usize> = (0..len).collect();
  let mut buf: Vec<usize> = vec![0; len];
  let mut src_is_order = true;
  loop {
    let out_run_cnt = if src_is_order {
      merge_pass(&mut order, &mut buf, items, &mut cmp, &mut ticker)?
    } else {
      merge_pass(&mut buf, &mut order, items, &mut cmp, &mut ticker)?
    };
    if out_run_cnt == 1 {
      if src_is_order {
        swap(&mut order, &mut buf);
      }
      break;
    }
    src_is_order = !src_is_order;
  }
  for (position, original) in order.iter().copied().enumerate() {
    ticker.advance()?;
    buf[original] = position;
  }
  for index in 0..len {
    while buf[index] != index {
      ticker.advance()?;
      let swap = buf[index];
      items.swap(index, swap);
      buf.swap(index, swap);
    }
  }
  Ok(())
}

/// Sorts `items` stably in place with no temporary index allocation.
///
/// Used as the bounded-memory fallback when the merge buffers do not fit in
/// `work_mem`; adjacent runs are merged through rotations so stability holds
/// without another allocation.
pub(crate) fn try_sort_by_in_place<T>(
  items: &mut [T],
  mut cmp: impl FnMut(&T, &T) -> Ordering,
  mut checkpoint: impl FnMut() -> Result<()>,
) -> Result<()> {
  let len = items.len();
  if len < 2 {
    return Ok(());
  }
  let mut tick = 0usize;
  let mut ticker = Ticker {
    step: &mut tick,
    checkpoint: &mut checkpoint,
  };
  if precheck(items, &mut cmp, &mut ticker)? {
    return Ok(());
  }
  let mut width = 1usize;
  while width < len {
    let mut start = 0usize;
    while start < len {
      let mid = start.saturating_add(width).min(len);
      let end = start.saturating_add(width.saturating_mul(2)).min(len);
      in_place_merge(items, start, mid, end, &mut cmp, &mut ticker)?;
      start = end;
    }
    width = width.saturating_mul(2);
  }
  Ok(())
}

/// Sorts with temporary merge buffers and falls back to in-place sorting when
/// the buffers do not fit in `work_mem`.
pub(crate) fn try_sort_by_fallback<T>(
  items: &mut [T],
  mut cmp: impl FnMut(&T, &T) -> Ordering,
  mut checkpoint: impl FnMut() -> Result<()>,
  memory: Option<(usize, usize)>,
) -> Result<()> {
  match try_sort_by(items, &mut cmp, &mut checkpoint, memory) {
    Err(Error::WorkMemExceeded) => try_sort_by_in_place(items, &mut cmp, &mut checkpoint),
    outcome => outcome,
  }
}

/// Handles the already sorted and fully descending fast paths.
///
/// Returns `true` when the slice needs no further sorting.
fn precheck<T>(
  items: &mut [T],
  cmp: &mut impl FnMut(&T, &T) -> Ordering,
  ticker: &mut Ticker<'_>,
) -> Result<bool> {
  let len = items.len();
  let mut non_decreasing = true;
  let mut strict_descending = true;
  for index in 1..len {
    ticker.advance()?;
    let order = cmp(&items[index - 1], &items[index]);
    if order == Ordering::Greater {
      non_decreasing = false;
    } else {
      strict_descending = false;
    }
    if !non_decreasing && !strict_descending {
      return Ok(false);
    }
  }
  if non_decreasing {
    return Ok(true);
  }
  if strict_descending {
    let mut low = 0usize;
    let mut high = len;
    while low + 1 < high {
      high -= 1;
      ticker.advance()?;
      items.swap(low, high);
      low += 1;
    }
    return Ok(true);
  }
  Ok(false)
}

/// One natural merge pass from `src` into `dst`, returning the output run count.
fn merge_pass<T>(
  src: &mut [usize],
  dst: &mut [usize],
  items: &[T],
  cmp: &mut impl FnMut(&T, &T) -> Ordering,
  ticker: &mut Ticker<'_>,
) -> Result<usize> {
  let len = src.len();
  let mut read = 0usize;
  let mut out_run_cnt = 0usize;
  while read < len {
    let mid = run_end(src, read, items, cmp, ticker)?;
    let end = if mid < len {
      run_end(src, mid, items, cmp, ticker)?
    } else {
      mid
    };
    let (mut left, mut right, mut out) = (read, mid, read);
    while left < mid && right < end {
      ticker.advance()?;
      if cmp(&items[src[left]], &items[src[right]]) == Ordering::Greater {
        dst[out] = src[right];
        right += 1;
      } else {
        dst[out] = src[left];
        left += 1;
      }
      out += 1;
    }
    while left < mid {
      ticker.advance()?;
      dst[out] = src[left];
      left += 1;
      out += 1;
    }
    while right < end {
      ticker.advance()?;
      dst[out] = src[right];
      right += 1;
      out += 1;
    }
    out_run_cnt += 1;
    read = end;
  }
  Ok(out_run_cnt)
}

/// Finds the end of one ascending run, reversing a strictly descending run.
fn run_end<T>(
  order: &mut [usize],
  start: usize,
  items: &[T],
  cmp: &mut impl FnMut(&T, &T) -> Ordering,
  ticker: &mut Ticker<'_>,
) -> Result<usize> {
  let len = order.len();
  if start + 1 >= len {
    return Ok(len);
  }
  ticker.advance()?;
  let first = cmp(&items[order[start]], &items[order[start + 1]]);
  let mut end = start + 2;
  if first == Ordering::Greater {
    while end < len {
      ticker.advance()?;
      if cmp(&items[order[end - 1]], &items[order[end]]) == Ordering::Greater {
        end += 1;
      } else {
        break;
      }
    }
    let mut low = start;
    let mut high = end;
    while low + 1 < high {
      high -= 1;
      ticker.advance()?;
      order.swap(low, high);
      low += 1;
    }
  } else {
    while end < len {
      ticker.advance()?;
      if cmp(&items[order[end - 1]], &items[order[end]]) != Ordering::Greater {
        end += 1;
      } else {
        break;
      }
    }
  }
  Ok(end)
}

/// Stable in-place merge of two adjacent sorted ranges through rotations.
fn in_place_merge<T>(
  items: &mut [T],
  start: usize,
  mid: usize,
  end: usize,
  cmp: &mut impl FnMut(&T, &T) -> Ordering,
  ticker: &mut Ticker<'_>,
) -> Result<()> {
  if mid <= start || end <= mid {
    return Ok(());
  }
  ticker.advance()?;
  if cmp(&items[mid - 1], &items[mid]) != Ordering::Greater {
    return Ok(());
  }
  if end - start == 2 {
    items.swap(start, mid);
    return Ok(());
  }
  let left_len = mid - start;
  let right_len = end - mid;
  if left_len > right_len {
    let left_mid = start + left_len / 2;
    let right_mid = lower_bound(items, mid, end, left_mid, cmp, ticker)?;
    rotate_blocks(items, left_mid, mid, right_mid, ticker)?;
    let new_mid = left_mid + (right_mid - mid);
    in_place_merge(items, start, left_mid, new_mid, cmp, ticker)?;
    in_place_merge(items, new_mid, right_mid, end, cmp, ticker)?;
  } else {
    let right_mid = mid + right_len / 2;
    let left_mid = upper_bound(items, start, mid, right_mid, cmp, ticker)?;
    rotate_blocks(items, left_mid, mid, right_mid, ticker)?;
    let new_mid = left_mid + (right_mid - mid);
    in_place_merge(items, start, left_mid, new_mid, cmp, ticker)?;
    in_place_merge(items, new_mid, right_mid, end, cmp, ticker)?;
  }
  Ok(())
}

/// First index in `[low, high)` whose value is not less than `items[anchor]`.
fn lower_bound<T>(
  items: &[T],
  mut low: usize,
  mut high: usize,
  anchor: usize,
  cmp: &mut impl FnMut(&T, &T) -> Ordering,
  ticker: &mut Ticker<'_>,
) -> Result<usize> {
  while low < high {
    ticker.advance()?;
    let mid = low + (high - low) / 2;
    if cmp(&items[mid], &items[anchor]) == Ordering::Less {
      low = mid + 1;
    } else {
      high = mid;
    }
  }
  Ok(low)
}

/// First index in `[low, high)` whose value is greater than `items[anchor]`.
fn upper_bound<T>(
  items: &[T],
  mut low: usize,
  mut high: usize,
  anchor: usize,
  cmp: &mut impl FnMut(&T, &T) -> Ordering,
  ticker: &mut Ticker<'_>,
) -> Result<usize> {
  while low < high {
    ticker.advance()?;
    let mid = low + (high - low) / 2;
    if cmp(&items[mid], &items[anchor]) == Ordering::Greater {
      high = mid;
    } else {
      low = mid + 1;
    }
  }
  Ok(low)
}

/// Rotates `[left_mid, mid)` and `[mid, right_mid)` with bounded ticks.
fn rotate_blocks<T>(
  items: &mut [T],
  left_mid: usize,
  mid: usize,
  right_mid: usize,
  ticker: &mut Ticker<'_>,
) -> Result<()> {
  if left_mid >= mid || mid >= right_mid {
    return Ok(());
  }
  reverse_slice(&mut items[left_mid..mid], ticker)?;
  reverse_slice(&mut items[mid..right_mid], ticker)?;
  reverse_slice(&mut items[left_mid..right_mid], ticker)
}

fn reverse_slice<T>(items: &mut [T], ticker: &mut Ticker<'_>) -> Result<()> {
  let mut low = 0usize;
  let mut high = items.len();
  while low + 1 < high {
    high -= 1;
    ticker.advance()?;
    items.swap(low, high);
    low += 1;
  }
  Ok(())
}

#[cfg(test)]
mod tests {
  use std::{error::Error as StdError, result::Result as StdResult};

  use hio::sync::AbortSource;

  use super::*;

  #[test]
  fn tick_due_fires_only_at_the_stride_tail() {
    assert!(!tick_due(0));
    assert!(!tick_due(CHECKPOINT_STRIDE - 1 - 1));
    assert!(tick_due(CHECKPOINT_STRIDE - 1));
    assert!(!tick_due(CHECKPOINT_STRIDE));
    assert!(tick_due(CHECKPOINT_STRIDE * 2 - 1));
  }

  #[test]
  fn ordered_inputs_need_no_temporary_memory() -> StdResult<(), Box<dyn StdError>> {
    let len = 100_000usize;
    let mut sorted: Vec<i64> = (0..len as i64).collect();
    let mut cmp_cnt = 0usize;
    try_sort_by(
      &mut sorted,
      |left, right| {
        cmp_cnt += 1;
        left.cmp(right)
      },
      || Ok(()),
      Some((0, 0)),
    )?;
    assert_eq!(cmp_cnt, len - 1);
    assert!(sorted.windows(2).all(|pair| pair[0] <= pair[1]));

    let mut descending: Vec<i64> = (0..len as i64).rev().collect();
    let mut cmp_cnt = 0usize;
    try_sort_by(
      &mut descending,
      |left, right| {
        cmp_cnt += 1;
        left.cmp(right)
      },
      || Ok(()),
      Some((0, 0)),
    )?;
    assert_eq!(cmp_cnt, len - 1);
    assert!(descending.windows(2).all(|pair| pair[0] <= pair[1]));
    Ok(())
  }

  #[test]
  fn shuffled_input_sorts_within_linear_comparison_budget() -> StdResult<(), Box<dyn StdError>> {
    let mut item_li: Vec<i64> = (0..100_000i64)
      .map(|value| (value * 7_919) % 100_000)
      .collect();
    let mut cmp_cnt = 0usize;
    try_sort_by(
      &mut item_li,
      |left, right| {
        cmp_cnt += 1;
        left.cmp(right)
      },
      || Ok(()),
      None,
    )?;
    assert!(item_li.windows(2).all(|pair| pair[0] <= pair[1]));
    assert!(cmp_cnt < 4_000_000, "unexpected comparison count {cmp_cnt}");
    Ok(())
  }

  #[test]
  fn merge_and_in_place_sort_keep_equal_keys_stable() -> StdResult<(), Box<dyn StdError>> {
    let original: Vec<(i64, usize)> = (0..1_024usize)
      .map(|index| (((index * 31) % 97) as i64, index))
      .collect();
    let mut merged = original.clone();
    try_sort_by(
      &mut merged,
      |left, right| left.0.cmp(&right.0),
      || Ok(()),
      None,
    )?;
    let mut rotated = original;
    try_sort_by_in_place(&mut rotated, |left, right| left.0.cmp(&right.0), || Ok(()))?;
    for item_li in [&merged, &rotated] {
      for pair in item_li.windows(2) {
        assert!(
          pair[0].0 < pair[1].0 || (pair[0].0 == pair[1].0 && pair[0].1 < pair[1].1),
          "equal keys reversed: {pair:?}"
        );
      }
    }
    Ok(())
  }

  #[test]
  fn temporary_index_buffers_charge_work_mem() -> StdResult<(), Box<dyn StdError>> {
    let mut item_li: Vec<i64> = (0..1_024i64).map(|value| (value * 37) % 1_024).collect();
    let need = sort_index_byte(item_li.len());
    assert_eq!(need, item_li.len() * size_of::<usize>() * 2);
    let outcome = try_sort_by(
      &mut item_li,
      |left, right| left.cmp(right),
      || Ok(()),
      Some((0, need.saturating_sub(1))),
    );
    assert!(matches!(outcome, Err(Error::WorkMemExceeded)));
    try_sort_by(
      &mut item_li,
      |left, right| left.cmp(right),
      || Ok(()),
      Some((0, need)),
    )?;
    assert!(item_li.windows(2).all(|pair| pair[0] <= pair[1]));
    Ok(())
  }

  #[test]
  fn used_bytes_above_limit_still_reject_the_index_buffers() -> StdResult<(), Box<dyn StdError>> {
    let mut item_li: Vec<i64> = (0..512i64).map(|value| (value * 37) % 512).collect();
    let need = sort_index_byte(item_li.len());
    let outcome = try_sort_by(
      &mut item_li,
      |left, right| left.cmp(right),
      || Ok(()),
      Some((need.saturating_add(1), need)),
    );
    assert!(matches!(outcome, Err(Error::WorkMemExceeded)));
    let outcome = try_sort_by(
      &mut item_li,
      |left, right| left.cmp(right),
      || Ok(()),
      Some((need, need)),
    );
    assert!(matches!(outcome, Err(Error::WorkMemExceeded)));
    Ok(())
  }

  #[test]
  fn ambient_scope_publishes_only_while_executing() {
    let outer_source = AbortSource::new();
    outer_source.abort();
    let inner_source = AbortSource::new();
    let outer = AmbientState::new(TimeoutBudget::empty(), Some(outer_source.token()));
    assert!(SyncCheckpoint::current().is_none());
    outer.update(TimeoutBudget::empty(), Some(outer_source.token()));
    let outer_scope = outer.publish();
    assert!(
      SyncCheckpoint::current()
        .is_some_and(|checkpoint| checkpoint.abort().is_some_and(|token| token.is_aborted()))
    );
    let inner = AmbientState::new(TimeoutBudget::empty(), Some(inner_source.token()));
    inner.update(TimeoutBudget::empty(), Some(inner_source.token()));
    let inner_scope = inner.publish();
    assert!(
      SyncCheckpoint::current()
        .is_some_and(|checkpoint| checkpoint.abort().is_some_and(|token| !token.is_aborted()))
    );
    outer.update(TimeoutBudget::empty(), Some(outer_source.token()));
    assert!(
      SyncCheckpoint::current()
        .is_some_and(|checkpoint| checkpoint.abort().is_some_and(|token| token.is_aborted()))
    );
    drop(inner_scope);
    assert!(
      SyncCheckpoint::current()
        .is_some_and(|checkpoint| checkpoint.abort().is_some_and(|token| token.is_aborted()))
    );
    drop(outer_scope);
    assert!(SyncCheckpoint::current().is_none());
  }

  #[test]
  fn sort_fallback_uses_in_place_when_index_buffers_exceed_work_mem()
  -> StdResult<(), Box<dyn StdError>> {
    let mut item_li: Vec<i64> = (0..512i64).map(|value| (value * 37) % 512).collect();
    try_sort_by_fallback(
      &mut item_li,
      |left, right| left.cmp(right),
      || Ok(()),
      Some((0, 1)),
    )?;
    assert!(item_li.windows(2).all(|pair| pair[0] <= pair[1]));
    Ok(())
  }
}
