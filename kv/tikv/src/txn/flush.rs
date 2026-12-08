//! Pipelined flush of one optimistic write chunk.
//!
//! The flush RPC runs on the local executor and is joined by the next flush,
//! commit, rollback or read instead of blocking the caller that submitted the
//! chunk. Keys are recorded before the RPC so every reader observes the same
//! `flushed` state, and a failed chunk is rolled back into the buffer without a
//! full mutation-list clone.

use std::{cell::Cell, rc::Rc, time::Instant};

use anydb_grpc::sched::OLTP_GROUP;
use hio::{JoinHandle, sync::Notify, try_spawn_local_in, yield_now};

use super::{MutationEntry, TiKvTxn};
use crate::{
  backend::{FlushReq, KvClient},
  error::{KvError, KvResult},
};

/// Completion signal shared by an in-flight chunk and its readers.
struct FlushProgress {
  done: Cell<bool>,
  failed: Cell<bool>,
  notify: Notify,
}

impl FlushProgress {
  /// Marks the chunk finished and wakes every blocked reader.
  fn settle(&self, failed: bool) {
    self.failed.set(failed);
    self.done.set(true);
    self.notify.notify_waiter_li();
  }
}

/// One chunk submitted to the local executor.
pub(super) struct FlushPending {
  handle: JoinHandle<KvResult<()>>,
  progress: Rc<FlushProgress>,
  mutation_li: Rc<Vec<MutationEntry>>,
  key_li: Vec<Vec<u8>>,
  was_flushed: bool,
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
    self.finish_flush().await?;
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
    let was_flushed = self.state.flushed;
    // Record the chunk before the RPC so a read or commit started while it is
    // in flight waits on the same completion instead of missing the rows.
    self.state.flushed = true;
    for key in &key_li {
      self.state.flushed_key_li.insert(key.clone());
    }
    self.start_heartbeat();
    let req = Rc::new(FlushReq {
      mutation_li: Rc::clone(&mutation_li),
      primary,
      start_ts: self.state.start_ts,
      generation,
      min_commit_ts: 0,
      lock_ttl: self.state.lock_ttl_ms,
      budget: self.budget,
      now: Instant::now(),
      request_source: self.request_source.clone(),
    });
    let progress = Rc::new(FlushProgress {
      done: Cell::new(false),
      failed: Cell::new(false),
      notify: Notify::new(),
    });
    let task_progress = Rc::clone(&progress);
    let client = self.client.clone();
    let spawn_req = Rc::clone(&req);
    match try_spawn_local_in(OLTP_GROUP, async move {
      let result = client.flush((*spawn_req).clone()).await;
      task_progress.settle(result.is_err());
      result
    }) {
      Ok(handle) => {
        self.flush_pending = Some(FlushPending {
          handle,
          progress,
          mutation_li,
          key_li,
          was_flushed,
        });
        // Give the flush task one scheduling turn so its RPC is issued before
        // the caller buffers the next chunk. A fast backend completes here,
        // while a slow round trip keeps running in the background.
        yield_now().await;
        Ok(cnt)
      }
      Err(_) => {
        // No local executor: run inline so the chunk is never left waiting
        // for a task that cannot run.
        let result = self.client.flush((*req).clone()).await;
        match result {
          Ok(()) => Ok(cnt),
          Err(err) => {
            // Release the request so the buffer can move back without a copy.
            drop(req);
            self.undo_flush(mutation_li, &key_li, was_flushed);
            Err(err)
          }
        }
      }
    }
  }

  /// Joins the in-flight chunk, if any, and applies its outcome.
  pub(super) async fn finish_flush(&mut self) -> KvResult<()> {
    let Some(pending) = self.flush_pending.take() else {
      return Ok(());
    };
    match pending.handle.await {
      Ok(Ok(())) => Ok(()),
      Ok(Err(err)) => {
        self.undo_flush(pending.mutation_li, &pending.key_li, pending.was_flushed);
        Err(err)
      }
      Err(_) => {
        self.undo_flush(pending.mutation_li, &pending.key_li, pending.was_flushed);
        Err(KvError::RegionError("pipelined flush task failed"))
      }
    }
  }

  /// Waits until the in-flight chunk finished so a read observes its rows.
  pub(super) async fn settle_flush(&self) -> KvResult<()> {
    let Some(pending) = self.flush_pending.as_ref() else {
      return Ok(());
    };
    let progress = &pending.progress;
    while !progress.done.get() {
      // A task that ended without publishing a result panicked or was
      // cancelled; a reader must surface that instead of waiting forever.
      if pending.handle.is_finished() {
        return Err(KvError::RegionError("pipelined flush task failed"));
      }
      progress.notify.notified().await;
    }
    if progress.failed.get() {
      return Err(KvError::RegionError("pipelined flush failed"));
    }
    Ok(())
  }

  /// Cancels an in-flight chunk without waiting for it.
  pub(super) fn abort_flush(&mut self) {
    if let Some(pending) = self.flush_pending.take() {
      pending.handle.cancel();
    }
  }

  /// Puts a failed chunk back in front of the current buffer.
  fn undo_flush(
    &mut self,
    mutation_li: Rc<Vec<MutationEntry>>,
    key_li: &[Vec<u8>],
    was_flushed: bool,
  ) {
    self.state.flushed = was_flushed;
    self.state.flushed_key_li.remove_li(key_li);
    let earlier = match Rc::try_unwrap(mutation_li) {
      Ok(earlier) => earlier,
      Err(shared) => (*shared).clone(),
    };
    self.state.restore_buffer_before(earlier);
  }
}
