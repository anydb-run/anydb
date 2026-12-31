// Chunked row sources and nested sub-plans used by virtual and stored views.
//
// A virtual relation renders its rows chunk by chunk, so the scan leaf never
// holds the whole result. A stored view instead embeds the compiled sub-plan
// directly and pulls it in place, which avoids materializing the view body
// before the outer operator sees its first row.

/// Synchronous source of already converted executor rows.
///
/// The source owns its rendering state, so it can outlive the statement borrow
/// that built it and is reset by the leaf when a scan restarts.
pub trait RowChunkSource {
  /// Pulls the next bounded chunk, or `None` when the source is exhausted.
  ///
  /// # Errors
  ///
  /// Returns the render failure of the backing relation.
  fn next_chunk(&mut self) -> Result<Option<Vec<DataRow>>>;

  /// Restarts the source from its first chunk.
  fn reset(&mut self) {}
}

mod async_slot {
  use core::{
    alloc::Layout,
    cell::UnsafeCell,
    future::{Future, poll_fn},
    mem::size_of,
    ptr::{NonNull, drop_in_place},
    task::{Context, Poll},
  };
  use std::alloc::{alloc, dealloc, handle_alloc_error};

  use super::{DataRow, Pin, Result};

  type PollFn = unsafe fn(NonNull<u8>, &mut Context<'_>) -> Poll<Result<Option<Vec<DataRow>>>>;
  type DropFn = unsafe fn(NonNull<u8>);

  /// Reusable raw future buffer eliminating per-batch `Pin<Box<dyn Future>>` allocations.
  pub(super) struct AsyncFutSlot {
    ptr: Option<NonNull<u8>>,
    cap: usize,
    align: usize,
    active: bool,
    poll_fn: Option<PollFn>,
    drop_fn: Option<DropFn>,
  }

  unsafe fn poll_in_slot<Fut: Future<Output = Result<Option<Vec<DataRow>>>>>(
    ptr: NonNull<u8>,
    cx: &mut Context<'_>,
  ) -> Poll<Result<Option<Vec<DataRow>>>> {
    // Zero-sized futures carry no storage, so only a `Fut`-aligned dangling
    // pointer is valid regardless of the buffer's alignment.
    let fut_ptr = if size_of::<Fut>() == 0 {
      NonNull::<Fut>::dangling().as_ptr()
    } else {
      ptr.cast::<Fut>().as_ptr()
    };
    // SAFETY: `fut_ptr` points to an initialized, pinned `Fut` stored by `store`.
    let pinned = unsafe { Pin::new_unchecked(&mut *fut_ptr) };
    pinned.poll(cx)
  }

  unsafe fn drop_in_slot<Fut>(ptr: NonNull<u8>) {
    // Zero-sized futures live at a `Fut`-aligned dangling address, matching `store`.
    let fut_ptr = if size_of::<Fut>() == 0 {
      NonNull::<Fut>::dangling().as_ptr()
    } else {
      ptr.cast::<Fut>().as_ptr()
    };
    // SAFETY: `fut_ptr` holds a live `Fut` constructed by `store` and not yet dropped.
    unsafe { drop_in_place(fut_ptr) };
  }

  impl AsyncFutSlot {
    pub(super) const fn new() -> Self {
      Self {
        ptr: None,
        cap: 0,
        align: 1,
        active: false,
        poll_fn: None,
        drop_fn: None,
      }
    }

    pub(super) fn is_active(&self) -> bool {
      self.active
    }

    /// Writes `fut` into the reusable buffer, allocating at most once for matching or smaller sizes.
    pub(super) fn store<'a, Fut: Future<Output = Result<Option<Vec<DataRow>>>> + 'a>(
      &mut self,
      fut: Fut,
    ) {
      self.clear_active();
      let layout = Layout::new::<Fut>();
      let storage = if layout.size() == 0 {
        // A zero-sized future must still be written at its own alignment.
        NonNull::<Fut>::dangling().cast::<u8>()
      } else {
        if self.cap < layout.size() || self.align < layout.align() {
          self.free_buf();
          // SAFETY: `layout.size() > 0` is verified above.
          let raw = unsafe { alloc(layout) };
          let Some(nn) = NonNull::new(raw) else {
            handle_alloc_error(layout);
          };
          self.ptr = Some(nn);
          self.cap = layout.size();
          self.align = layout.align();
        }
        self.ptr.unwrap_or_else(NonNull::dangling)
      };
      // SAFETY: `storage` is non-null, properly aligned for `Fut`, and has at least `size_of::<Fut>()` bytes.
      unsafe { storage.cast::<Fut>().as_ptr().write(fut) };
      self.poll_fn = Some(poll_in_slot::<Fut>);
      self.drop_fn = Some(drop_in_slot::<Fut>);
      self.active = true;
    }

    pub(super) fn poll_active(
      &mut self,
      cx: &mut Context<'_>,
    ) -> Poll<Result<Option<Vec<DataRow>>>> {
      let Some(poll_fn) = self.poll_fn else {
        return Poll::Ready(Ok(None));
      };
      let ptr = self.ptr.unwrap_or_else(NonNull::dangling);
      // SAFETY: `self.active` guarantees `ptr` contains an initialized pinned `Fut` for this call.
      let ready = unsafe { poll_fn(ptr, cx) };
      if ready.is_ready() {
        self.clear_active();
      }
      ready
    }

    pub(super) fn clear_active(&mut self) {
      if !self.active {
        return;
      }
      // Clear `active` before `drop_in_place` so an unwinding drop never double-drops.
      self.active = false;
      self.poll_fn = None;
      if let Some(drop_fn) = self.drop_fn.take() {
        let ptr = self.ptr.unwrap_or_else(NonNull::dangling);
        // SAFETY: `ptr` held an initialized `Fut` whose active flag was just cleared.
        unsafe { drop_fn(ptr) };
      }
    }

    fn free_buf(&mut self) {
      self.clear_active();
      if let Some(ptr) = self.ptr.take() {
        if let Ok(layout) = Layout::from_size_align(self.cap, self.align) {
          // SAFETY: `ptr` was allocated with `layout` in `store`.
          unsafe { dealloc(ptr.as_ptr(), layout) };
        }
        self.cap = 0;
        self.align = 1;
      }
    }
  }

  impl Drop for AsyncFutSlot {
    fn drop(&mut self) {
      self.free_buf();
    }
  }

  pub(super) trait AsyncChunkSource {
    /// Drives the batch in flight, starting one when none is pending.
    fn poll_pull(&mut self, cx: &mut Context<'_>) -> Poll<Result<Option<Vec<DataRow>>>>;
    /// Drops the in-flight pull and keeps the empty reusable buffer.
    fn cancel_active(&mut self);
    fn reset(&mut self);
  }

  pub(super) struct AsyncCursor<S, F> {
    // Heap-pinned raw `UnsafeCell<S>` keeps `&mut S` addresses stable across polls
    // while `AsyncFutSlot` is active without retagging a safe `Box<S>` field.
    state: *mut UnsafeCell<S>,
    pull: F,
    reset: fn(&mut S),
    slot: AsyncFutSlot,
  }

  impl<S, F> AsyncCursor<S, F> {
    pub(super) fn new(state: S, pull: F, reset: fn(&mut S)) -> Self {
      Self {
        state: Box::into_raw(Box::new(UnsafeCell::new(state))),
        pull,
        reset,
        slot: AsyncFutSlot::new(),
      }
    }
  }

  impl<S, F: AsyncFnMut(&mut S) -> Result<Option<Vec<DataRow>>>> AsyncChunkSource
    for AsyncCursor<S, F>
  {
    fn poll_pull(&mut self, cx: &mut Context<'_>) -> Poll<Result<Option<Vec<DataRow>>>> {
      if !self.slot.is_active() {
        // SAFETY: the slot is idle, so no in-flight future aliases `self.state`.
        let state_ref = unsafe { &mut *(*self.state).get() };
        let fut = (self.pull)(state_ref);
        self.slot.store(fut);
      }
      self.slot.poll_active(cx)
    }

    fn cancel_active(&mut self) {
      self.slot.clear_active();
    }

    fn reset(&mut self) {
      self.slot.clear_active();
      // SAFETY: `self.slot` was cleared above so `self.state` has exclusive access.
      let state_ref = unsafe { &mut *(*self.state).get() };
      (self.reset)(state_ref);
    }
  }

  impl<S, F> Drop for AsyncCursor<S, F> {
    fn drop(&mut self) {
      // Drop any active future borrowing `state` before freeing `state`.
      self.slot.clear_active();
      // SAFETY: `self.state` came from `Box::into_raw` and `slot` has been dropped/cleared.
      unsafe { drop(Box::from_raw(self.state)) };
    }
  }

  /// Drop guard for one in-flight pull.
  ///
  /// A waiter that is dropped before the pull finishes cancels only the active
  /// task, so the future's resources are released immediately while the empty
  /// reusable buffer stays allocated for the next pull.
  struct PullGuard<'a> {
    source: &'a mut dyn AsyncChunkSource,
  }

  impl Drop for PullGuard<'_> {
    fn drop(&mut self) {
      self.source.cancel_active();
    }
  }

  /// Polls one batch from `source` without per-batch `Pin<Box<dyn Future>>` allocation.
  ///
  /// Dropping the returned future cancels the in-flight pull through [`PullGuard`].
  pub(super) async fn pull_async(
    source: &mut dyn AsyncChunkSource,
  ) -> Result<Option<Vec<DataRow>>> {
    let guard = PullGuard { source };
    poll_fn(|cx| guard.source.poll_pull(cx)).await
  }
}

use async_slot::{AsyncChunkSource, AsyncCursor, pull_async};

/// One restartable chunk source.
///
/// The source type is erased once when the leaf is built, so the pull loop
/// never allocates per batch: `AsyncFutSlot` reuses its future storage across
/// pulls instead of boxing a future for every chunk.
enum ChunkSource {
  Sync(Box<dyn RowChunkSource>),
  Async(Box<dyn AsyncChunkSource>),
}

/// Scan leaf backed by a restartable, bounded row source.
pub struct ChunkRowsExec {
  out_ty: SharedColTy,
  source: ChunkSource,
}

impl ChunkRowsExec {
  /// Wraps one source and its declared output types.
  #[must_use]
  pub fn new(out_ty: Vec<SqlType>, source: Box<dyn RowChunkSource>) -> Self {
    Self {
      out_ty: SharedColTy::from_vec(out_ty),
      source: ChunkSource::Sync(source),
    }
  }

  /// Pulls one page at a time, borrowing the cursor only for the duration of the pull.
  /// Dropping a pending pull cancels its I/O without leaving a producer task behind.
  #[must_use]
  pub fn new_async<S: 'static>(
    out_ty: Vec<SqlType>,
    state: S,
    pull: impl AsyncFnMut(&mut S) -> Result<Option<Vec<DataRow>>> + 'static,
    reset: fn(&mut S),
  ) -> Self {
    Self {
      out_ty: SharedColTy::from_vec(out_ty),
      source: ChunkSource::Async(Box::new(AsyncCursor::new(state, pull, reset))),
    }
  }

  /// Pulls one non-empty chunk.
  ///
  /// # Errors
  ///
  /// Returns the source failure or a chunk construction failure.
  pub async fn next_chunk<D: anydb_sql_dialect::SqlDialect, P: SysViewHostSpi, B: KvStore>(
    &mut self,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<Option<DataChunk>> {
    loop {
      ctx.checkpoint().await?;
      let page = match &mut self.source {
        ChunkSource::Sync(source) => source.next_chunk()?,
        // The shared cancellation wait owns the in-flight pull, so cancel or
        // deadline drops it through `PullGuard` instead of leaking the task.
        ChunkSource::Async(source) => ctx.race(pull_async(source.as_mut())).await??,
      };
      match page {
        None => return Ok(None),
        Some(row_li) if row_li.is_empty() => {}
        Some(row_li) => {
          return DataChunk::from_owned_row_li_shared(&self.out_ty, row_li).map(Some);
        }
      }
    }
  }

  /// Restarts the underlying source.
  pub fn reset(&mut self) {
    match &mut self.source {
      ChunkSource::Sync(source) => source.reset(),
      ChunkSource::Async(source) => source.reset(),
    }
  }
}

impl ExecutorMeta for ChunkRowsExec {
  fn name(&self) -> &'static str {
    "sysview_chunk"
  }

  fn out_ty(&self) -> &[SqlType] {
    self.out_ty.as_slice()
  }
}

/// Leaf that pulls an already compiled sub-plan in place.
pub struct NestedExec<B: KvStore> {
  inner: Box<PhysExec<B>>,
  out_ty: Vec<SqlType>,
}

impl<B: KvStore> NestedExec<B> {
  /// Embeds one compiled sub-plan with its declared output types.
  #[must_use]
  pub fn new(inner: PhysExec<B>, out_ty: Vec<SqlType>) -> Self {
    Self {
      inner: Box::new(inner),
      out_ty,
    }
  }

  /// Pulls one chunk from the embedded plan.
  ///
  /// # Errors
  ///
  /// Forwards the sub-plan failure.
  pub async fn next_chunk<D: anydb_sql_dialect::SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<Option<DataChunk>> {
    self.inner.next_chunk(ctx).await
  }

  /// Restarts the embedded plan.
  pub fn reset(&mut self) -> Result<()> {
    self.inner.reset()
  }
}

impl<B: KvStore> ExecutorMeta for NestedExec<B> {
  fn name(&self) -> &'static str {
    "nested_view"
  }

  fn out_ty(&self) -> &[SqlType] {
    self.out_ty.as_slice()
  }
}

#[inline(never)]
#[cfg(debug_assertions)]
fn box_chunk<'a, D: SqlDialect, P: SysViewHostSpi, B: KvStore>(
  exec: &'a mut ChunkRowsExec,
  ctx: &'a mut ExecContext<D, P, B>,
) -> impl Future<Output = Result<Option<DataChunk>>> + 'a {
  cold_stack(exec.next_chunk(ctx))
}

#[inline(never)]
#[cfg(debug_assertions)]
fn box_nested<'a, D: SqlDialect, P: SysViewHostSpi, B: KvStore>(
  exec: &'a mut NestedExec<B>,
  ctx: &'a mut ExecContext<D, P, B>,
) -> impl Future<Output = Result<Option<DataChunk>>> + 'a {
  cold_stack(exec.next_chunk(ctx))
}

impl<B: KvStore> ExecutorMeta for ScanExec<B> {
  fn name(&self) -> &'static str {
    match self {
      Self::Table(_) => "TableScan",
      Self::Point(_) => "PointGet",
      Self::IndexLookUp(exec) => {
        if exec.is_covering() {
          "IndexOnly"
        } else {
          "IndexLookUp"
        }
      }
      Self::IndexMerge(_) => "IndexMerge",
      Self::Sample(_) => "TableSample",
      Self::Virtual(_) => "VirtualSys",
      Self::Chunk(_) => "SysViewChunk",
      Self::Nested(_) => "NestedView",
    }
  }

  fn out_ty(&self) -> &[SqlType] {
    match self {
      Self::Table(exec) => exec.out_ty.as_slice(),
      Self::Point(exec) => exec.out_ty.as_slice(),
      Self::IndexLookUp(exec) => exec.out_ty.as_slice(),
      Self::IndexMerge(exec) => exec.out_ty.as_slice(),
      Self::Sample(exec) => exec.out_ty.as_slice(),
      Self::Virtual(exec) => exec.out_ty.as_slice(),
      Self::Chunk(exec) => exec.out_ty(),
      Self::Nested(exec) => exec.out_ty(),
    }
  }
}
