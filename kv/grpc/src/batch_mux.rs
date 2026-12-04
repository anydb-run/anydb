//! Multiplexed `tikvpb.Tikv/BatchCommands` stream.
//!
//! One long-lived bidi stream per store carries every small request. A
//! generation-tagged [`GenSlab`] maps the 64-bit `request_id` back to its
//! waiter in O(1); a caller budget removes the slot when the server never
//! answers, so a TiKV internal exception cannot leak a waiter.

use std::{
  cell::{Cell, RefCell},
  future::poll_fn,
  rc::Rc,
  task::Poll,
  time::Instant,
};

use anydb_base::{TimeoutBudget, TimeoutKind};
use anydb_kv_proto::{
  kvrpcpb::HealthFeedback,
  path::tikv::BATCH_COMMANDS,
  tikvpb::{BatchCommandsRequest, BatchCommandsResponse, BatchReq, BatchResp},
};
use hio::{JoinHandle, sync::oneshot, time::timeout_at, try_spawn_local_in};
use hio_slab::{GenSlab, ReadyKey};

use crate::{
  error::GrpcError,
  grpc::{GrpcChannel, GrpcCompressionCfg, encode_msg_with},
  h2::{GrpcReceiver, GrpcSender},
  sched::OLTP_GROUP,
};

/// One request waiting for its response slot.
struct PendingCmd {
  tx: oneshot::Sender<Result<BatchResp, GrpcError>>,
}

/// Removes a `GenSlab` slot when the submit future is cancelled or dropped.
struct SlotGuard<'a> {
  slab: &'a RefCell<GenSlab<PendingCmd>>,
  queue: &'a RefCell<FlushQueue>,
  key: Option<ReadyKey>,
}

impl<'a> SlotGuard<'a> {
  fn new(
    slab: &'a RefCell<GenSlab<PendingCmd>>,
    queue: &'a RefCell<FlushQueue>,
    key: ReadyKey,
  ) -> Self {
    Self {
      slab,
      queue,
      key: Some(key),
    }
  }

  /// Keeps the slot after a successful response.
  fn disarm(&mut self) {
    self.key = None;
  }
}

impl Drop for SlotGuard<'_> {
  fn drop(&mut self) {
    if let Some(key) = self.key.take() {
      self.slab.borrow_mut().remove(key);
      if self.slab.borrow().is_empty() {
        let mut q = self.queue.borrow_mut();
        q.queued_li.clear();
        q.scheduled = false;
        if let Some(task) = q.flush_task.take() {
          task.abort();
        }
      }
    }
  }
}

const BATCH_MAX_CNT: usize = 64;

/// Coalesced outbound request buffer drained asynchronously per micro-turn.
struct FlushQueue {
  queued_li: Vec<(u64, BatchReq)>,
  scheduled: bool,
  flush_task: Option<JoinHandle<()>>,
  sender: Rc<GrpcSender>,
  compression: GrpcCompressionCfg,
  slab: Rc<RefCell<GenSlab<PendingCmd>>>,
}

fn fail_pending_ids(slab: &RefCell<GenSlab<PendingCmd>>, id_li: &[u64], first_err: GrpcError) {
  let mut table = slab.borrow_mut();
  let mut err = Some(first_err);
  for &id in id_li {
    if let Some(pending) = table.remove(ReadyKey::decode(id)) {
      let send_err = err.take().unwrap_or(GrpcError::Closed);
      let _ = pending.tx.send(Err(send_err));
    }
  }
}

async fn yield_once() {
  let mut yielded = false;
  poll_fn(|cx| {
    if yielded {
      Poll::Ready(())
    } else {
      yielded = true;
      cx.waker().wake_by_ref();
      Poll::Pending
    }
  })
  .await;
}

async fn flush_queue(queue: Rc<RefCell<FlushQueue>>) {
  // Yield once so sibling ready tasks on the current executor tick enqueue before draining.
  yield_once().await;
  loop {
    let (batch, sender, compression, slab) = {
      let mut q = queue.borrow_mut();
      if q.queued_li.is_empty() {
        q.scheduled = false;
        q.flush_task = None;
        break;
      }
      let take_cnt = q.queued_li.len().min(BATCH_MAX_CNT);
      let batch: Vec<(u64, BatchReq)> = q.queued_li.drain(..take_cnt).collect();
      (
        batch,
        Rc::clone(&q.sender),
        q.compression,
        Rc::clone(&q.slab),
      )
    };
    let mut request_li = Vec::with_capacity(batch.len());
    let mut request_id_li = Vec::with_capacity(batch.len());
    for (id, req) in batch {
      request_id_li.push(id);
      request_li.push(req);
    }
    // The encoded message owns the request identifiers; borrowing them after
    // encoding avoids one `Vec` clone per coalesced frame.
    let msg = BatchCommandsRequest {
      request_li,
      request_id_li,
    };
    let body = match encode_msg_with(&msg, compression) {
      Ok(body) => body,
      Err(err) => {
        fail_pending_ids(&slab, &msg.request_id_li, err);
        continue;
      }
    };
    if let Err(err) = sender.send_body(body).await {
      fail_pending_ids(&slab, &msg.request_id_li, err);
    }
  }
}

/// Persistent batch command multiplexer.
pub struct BatchCmdMux {
  sender: Rc<GrpcSender>,
  slab: Rc<RefCell<GenSlab<PendingCmd>>>,
  queue: Rc<RefCell<FlushQueue>>,
  feedback: Rc<Cell<Option<HealthFeedback>>>,
  load: Rc<Cell<u64>>,
  pump: Option<JoinHandle<()>>,
}

impl BatchCmdMux {
  /// Opens the persistent stream and starts the response pump.
  pub fn open(channel: &GrpcChannel) -> Result<Self, GrpcError> {
    let (sender, receiver) = channel.bidi_stream(BATCH_COMMANDS, &[])?;
    let sender = Rc::new(sender);
    let slab = Rc::new(RefCell::new(GenSlab::new()));
    let queue = Rc::new(RefCell::new(FlushQueue {
      queued_li: Vec::with_capacity(16),
      scheduled: false,
      flush_task: None,
      sender: Rc::clone(&sender),
      compression: channel.compression_cfg(),
      slab: Rc::clone(&slab),
    }));
    let feedback = Rc::new(Cell::new(None));
    let load = Rc::new(Cell::new(0));
    let pump = {
      let slab = Rc::clone(&slab);
      let feedback = Rc::clone(&feedback);
      let load = Rc::clone(&load);
      try_spawn_local_in(OLTP_GROUP, async move {
        pump_loop(receiver, slab, feedback, load).await;
      })
      .map_err(|_| GrpcError::Protocol("no hio executor on this thread"))?
    };
    Ok(Self {
      sender,
      slab,
      queue,
      feedback,
      load,
      pump: Some(pump),
    })
  }

  /// Sends one command (coalescing concurrent local requests up to 64 per frame) and waits under `budget`.
  pub async fn submit(
    &self,
    req: BatchReq,
    budget: TimeoutBudget,
    now: Instant,
  ) -> Result<BatchResp, GrpcError> {
    if let Some(kind) = budget.expired_kind(now) {
      return Err(GrpcError::Timeout(kind));
    }
    let (tx, rx) = oneshot::channel();
    let key = self.slab.borrow_mut().insert(PendingCmd { tx });
    let mut guard = SlotGuard::new(&self.slab, &self.queue, key);
    let request_id = key.encode();
    let need_spawn = {
      let mut q = self.queue.borrow_mut();
      q.queued_li.push((request_id, req));
      if q.scheduled {
        false
      } else {
        q.scheduled = true;
        true
      }
    };
    if need_spawn {
      let queue = Rc::clone(&self.queue);
      let Ok(handle) = try_spawn_local_in(OLTP_GROUP, flush_queue(queue)) else {
        self.queue.borrow_mut().scheduled = false;
        return Err(GrpcError::Protocol("no hio executor on this thread"));
      };
      self.queue.borrow_mut().flush_task = Some(handle);
    }
    let wait_fut = async { rx.await.map_err(|_| GrpcError::Closed)? };
    let outcome = match budget.effective_deadline() {
      Some(deadline) => match timeout_at(deadline, wait_fut).await {
        Ok(res) => res,
        Err(_elapsed) => {
          return Err(GrpcError::Timeout(
            budget
              .expired_kind(Instant::now())
              .unwrap_or(TimeoutKind::Statement),
          ));
        }
      },
      None => wait_fut.await,
    };
    let resp = outcome?;
    guard.disarm();
    Ok(resp)
  }

  /// Number of requests still waiting for an answer.
  #[inline]
  pub fn pending_cnt(&self) -> usize {
    self.slab.borrow().len()
  }

  /// Latest store health signal seen on the stream.
  #[inline]
  pub fn health_feedback(&self) -> Option<HealthFeedback> {
    self.feedback.get()
  }

  /// Latest gRPC CPU load reported by the store.
  #[inline]
  pub fn transport_layer_load(&self) -> u64 {
    self.load.get()
  }

  /// Ends the request direction of the stream.
  pub async fn close(&self) -> Result<(), GrpcError> {
    self.sender.close_send().await
  }
}

impl Drop for BatchCmdMux {
  fn drop(&mut self) {
    if let Some(task) = self.queue.borrow_mut().flush_task.take() {
      task.abort();
    }
    if let Some(pump) = self.pump.take() {
      pump.abort();
    }
  }
}

/// Reads responses forever and wakes the matching waiters.
async fn pump_loop(
  mut receiver: GrpcReceiver,
  slab: Rc<RefCell<GenSlab<PendingCmd>>>,
  feedback: Rc<Cell<Option<HealthFeedback>>>,
  load: Rc<Cell<u64>>,
) {
  loop {
    let Ok(resp) = receiver.recv_msg::<BatchCommandsResponse>().await else {
      break;
    };
    let BatchCommandsResponse {
      response_li,
      request_id_li,
      transport_layer_load,
      health_feedback,
    } = resp;
    if health_feedback.is_some() {
      feedback.set(health_feedback);
    }
    load.set(transport_layer_load);
    let mut table = slab.borrow_mut();
    for (request_id, response) in request_id_li.into_iter().zip(response_li) {
      let key = ReadyKey::decode(request_id);
      if let Some(pending) = table.remove(key) {
        let _ = pending.tx.send(Ok(response));
      }
    }
  }
  slab.borrow_mut().reset();
}
