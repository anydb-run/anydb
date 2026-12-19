//! Pipelined flush of one optimistic write chunk.
//!
//! The flush RPC runs on the local executor and is joined by the next flush,
//! commit, rollback or read instead of blocking the caller that submitted the
//! chunk. Keys are recorded before the RPC so every reader observes the same
//! `flushed` state, and a failed chunk is rolled back into the buffer without a
//! full mutation-list clone.

use std::{
  cell::{Cell, RefCell},
  cmp::Reverse,
  mem::take,
  pin::Pin,
  rc::Rc,
  time::Instant,
};

use anydb_grpc::sched::OLTP_GROUP;
use hio::{JoinHandle, sync::Notify, try_spawn_local_in, yield_now};

use super::{FLUSH_CONCURRENCY, MutationEntry, TiKvTxn};
use crate::{
  backend::{FlushReq, KvClient},
  error::{KvError, KvResult},
};

/// Completion signal shared by an in-flight chunk and its readers.
struct FlushProgress {
  done: Cell<bool>,
  /// First failure of the chunk, kept so readers restore the exact class.
  error: RefCell<Option<KvError>>,
  notify: Notify,
}

impl FlushProgress {
  /// Marks the chunk finished, retaining its first failure, and wakes readers.
  fn settle(&self, error: Option<KvError>) {
    if let Some(error) = error {
      let mut slot = self.error.borrow_mut();
      if slot.is_none() {
        *slot = Some(error);
      }
    }
    self.done.set(true);
    self.notify.notify_waiter_li();
  }
}

/// One chunk submitted to the local executor.
pub(super) struct FlushPending {
  /// Executor handle, or `None` for an inline chunk whose result is unknown
  /// after its caller was cancelled.
  handle: Option<JoinHandle<KvResult<()>>>,
  progress: Rc<FlushProgress>,
  mutation_li: Rc<Vec<MutationEntry>>,
  key_li: Vec<Vec<u8>>,
  /// Flush generation this chunk persists.
  generation: u64,
}

impl<C: KvClient + Clone + 'static> TiKvTxn<C> {
  /// Flushes one optimistic pipelined chunk.
  ///
  /// The previous chunk is joined first, then the new RPC is left in flight on
  /// the local executor. A caller that keeps writing overlaps its next chunk
  /// with the network round trip; readers and the commit path join the handle
  /// before they observe the transaction.
  pub async fn flush_chunk(&mut self) -> KvResult<usize> {
    self.assert_keyspace(self.client.keyspace().id())?;
    // Bound the in-flight queue: the oldest generation is joined before a new
    // one is submitted, so memory and remote in-flight work stay capped.
    if self.flush_inflight_cnt() >= FLUSH_CONCURRENCY {
      self.finish_oldest().await?;
    }
    if !self.state.can_flush() {
      return Err(KvError::RegionError(
        "pipelined flush requires an optimistic transaction without locks",
      ));
    }
    let cnt = self.state.buffer.len();
    if cnt == 0 {
      return Ok(0);
    }
    let primary = self
      .state
      .primary
      .clone()
      .ok_or(KvError::RegionError("flush without primary"))?;
    let generation = self.state.next_generation();
    let mutation_li = Rc::new(self.state.take_buffer());
    let key_li: Vec<Vec<u8>> = mutation_li.iter().map(|entry| entry.key.clone()).collect();
    // Record the chunk, including one reference per key, before the RPC so a
    // read or commit started while it is in flight waits on the same
    // completion instead of missing the rows.
    self.state.begin_flush_chunk(&key_li);
    self.start_heartbeat();
    let req = Rc::new(FlushReq {
      mutation_li: Rc::clone(&mutation_li),
      primary,
      start_ts: self.state.start_ts,
      generation,
      min_commit_ts: self
        .state
        .for_update_ts
        .max(self.state.start_ts)
        .saturating_add(1),
      lock_ttl: self.state.lock_ttl(),
      budget: self.budget,
      now: Instant::now(),
      request_source: self.request_source.clone(),
    });
    let progress = Rc::new(FlushProgress {
      done: Cell::new(false),
      error: RefCell::new(None),
      notify: Notify::new(),
    });
    let task_progress = Rc::clone(&progress);
    let client = self.client.clone();
    let spawn_req = Rc::clone(&req);
    match try_spawn_local_in(OLTP_GROUP, async move {
      let result = client.flush((*spawn_req).clone()).await;
      task_progress.settle(result.as_ref().err().map(KvError::duplicate));
      result
    }) {
      Ok(handle) => {
        self.flush_pending.push_back(FlushPending {
          handle: Some(handle),
          progress,
          mutation_li,
          key_li,
          generation,
        });
        // Give the flush task one scheduling turn so its RPC is issued before
        // the caller buffers the next chunk. A fast backend completes here,
        // while a slow round trip keeps running in the background.
        yield_now().await;
        Ok(cnt)
      }
      Err(_) => {
        // No local executor: run inline so the chunk is never left waiting for
        // a task that cannot run. The chunk is still registered first so a
        // cancelled caller leaves its generation and write set owned here.
        self.flush_pending.push_back(FlushPending {
          handle: None,
          progress,
          mutation_li,
          key_li,
          generation,
        });
        let result = self.client.flush((*req).clone()).await;
        let Some(queued) = self.flush_pending.pop_back() else {
          return Err(KvError::RegionError("pipelined flush chunk disappeared"));
        };
        match result {
          Ok(()) => {
            self.state.complete_flush_chunk();
            Ok(cnt)
          }
          Err(err) => {
            // Release the request so the buffer can move back without a copy.
            drop(req);
            self.undo_flush(queued.mutation_li, &queued.key_li);
            Err(err)
          }
        }
      }
    }
  }

  /// Joins the in-flight chunk, if any, and applies its outcome.
  pub(super) async fn finish_flush(&mut self) -> KvResult<()> {
    while self.stage_oldest() {
      self.join_staged().await;
    }
    // Restore newest first so every earlier chunk still lands before the
    // mutations recorded after it.
    self.restore_failed_flush();
    match self.flush_error.take() {
      Some(err) => Err(err),
      None => Ok(()),
    }
  }

  /// Joins the oldest in-flight chunk and applies its outcome.
  async fn finish_oldest(&mut self) -> KvResult<()> {
    if self.stage_oldest() {
      self.join_staged().await;
    }
    match self.flush_error.as_ref() {
      Some(err) => Err(err.duplicate()),
      None => Ok(()),
    }
  }

  /// Waits until the in-flight chunk finished so a read observes its rows.
  pub(super) async fn settle_flush(&self) -> KvResult<()> {
    if let Some(error) = self.flush_error.as_ref() {
      return Err(error.duplicate());
    }
    if let Some(pending) = self.flush_joining.as_ref() {
      Self::wait_pending(pending).await?;
    }
    for pending in &self.flush_pending {
      Self::wait_pending(pending).await?;
    }
    Ok(())
  }

  /// Cancels an in-flight chunk without waiting for it.
  pub(super) fn abort_flush(&mut self) {
    // A chunk that already failed keeps its mutations for rollback coverage.
    self.restore_failed_flush();
    if let Some(pending) = self.flush_joining.take() {
      self.abort_pending(pending);
    }
    while let Some(pending) = self.flush_pending.pop_front() {
      self.abort_pending(pending);
    }
  }

  /// Number of chunks owned by the transaction, including the one being joined.
  fn flush_inflight_cnt(&self) -> usize {
    self.flush_pending.len() + usize::from(self.flush_joining.is_some())
  }

  /// Moves the oldest queued chunk into the joining slot.
  ///
  /// The chunk is never taken out of the transaction while its handle is
  /// awaited, so cancelling the join keeps the generation and write set here.
  fn stage_oldest(&mut self) -> bool {
    if self.flush_joining.is_none() {
      self.flush_joining = self.flush_pending.pop_front();
    }
    self.flush_joining.is_some()
  }

  /// Awaits the staged chunk and records its outcome in transaction state.
  async fn join_staged(&mut self) {
    let Some(pending) = self.flush_joining.as_mut() else {
      return;
    };
    // Poll the handle in place so a cancelled caller leaves the whole pending
    // chunk, not only its keys, owned by the transaction.
    let joined = match pending.handle.as_mut() {
      Some(handle) => Some(Pin::new(handle).await),
      // An inline chunk only stays staged when its caller was cancelled, so
      // its outcome is unknown and must not be reported as success.
      None => None,
    };
    let Some(pending) = self.flush_joining.take() else {
      return;
    };
    let FlushPending {
      generation,
      mutation_li,
      key_li,
      ..
    } = pending;
    match joined {
      Some(Ok(Ok(()))) => self.state.complete_flush_chunk(),
      Some(Ok(Err(err))) => self.record_flush_failure(err, generation, mutation_li, key_li),
      Some(Err(_)) | None => self.record_flush_failure(
        KvError::RegionError("pipelined flush task failed"),
        generation,
        mutation_li,
        key_li,
      ),
    }
  }

  /// Revokes a failed chunk and keeps its mutations for the next buffer restore.
  fn record_flush_failure(
    &mut self,
    err: KvError,
    generation: u64,
    mutation_li: Rc<Vec<MutationEntry>>,
    key_li: Vec<Vec<u8>>,
  ) {
    self.state.undo_flush_chunk(&key_li);
    if self.flush_error.is_none() {
      self.flush_error = Some(err);
    }
    self.flush_failed.push((generation, mutation_li));
  }

  /// Puts every failed chunk back in front of the later mutations.
  fn restore_failed_flush(&mut self) {
    let mut failed = take(&mut self.flush_failed);
    // Newest generation first so every earlier chunk still lands before the
    // mutations recorded after it.
    failed.sort_by_key(|failure| Reverse(failure.0));
    for (_, mutation_li) in failed {
      self.restore_flush_mutations(mutation_li);
    }
  }

  /// Stops waiting for a pending chunk and records its unknown outcome.
  fn abort_pending(&mut self, pending: FlushPending) {
    if let Some(handle) = pending.handle.as_ref() {
      handle.cancel();
    }
    // Its keys stay recorded so a rollback still covers a request that may
    // have reached the backend. The unknown outcome is never reported as a
    // success, and the chunk is never replayed.
    if self.flush_error.is_none() {
      self.flush_error = Some(KvError::RegionError("pipelined flush task failed"));
    }
  }

  /// Waits for one pending chunk and restores its original failure.
  async fn wait_pending(pending: &FlushPending) -> KvResult<()> {
    let Some(handle) = pending.handle.as_ref() else {
      return Err(KvError::RegionError("pipelined flush task failed"));
    };
    let progress = &pending.progress;
    while !progress.done.get() {
      // A task that ended without publishing a result panicked or was
      // cancelled; a reader must surface that instead of waiting forever.
      if handle.is_finished() {
        return Err(KvError::RegionError("pipelined flush task failed"));
      }
      progress.notify.notified().await;
    }
    match progress.error.borrow().as_ref() {
      // Preserve the original class and SQLSTATE instead of flattening every
      // failure into one region error.
      Some(error) => Err(error.duplicate()),
      None => Ok(()),
    }
  }

  /// Puts a failed chunk back in front of the current buffer.
  fn undo_flush(&mut self, mutation_li: Rc<Vec<MutationEntry>>, key_li: &[Vec<u8>]) {
    self.state.undo_flush_chunk(key_li);
    self.restore_flush_mutations(mutation_li);
  }

  /// Puts one failed chunk back in front of the current buffer.
  fn restore_flush_mutations(&mut self, mutation_li: Rc<Vec<MutationEntry>>) {
    let earlier = match Rc::try_unwrap(mutation_li) {
      Ok(earlier) => earlier,
      Err(shared) => (*shared).clone(),
    };
    self.state.restore_buffer_before(earlier);
  }
}
