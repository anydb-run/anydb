//! Multiplexed `tikvpb.Tikv/BatchCommands` stream.
//!
//! One long-lived bidi stream per store carries every small request. A
//! generation-tagged [`GenSlab`] maps the 64-bit `request_id` back to its
//! waiter in O(1); a caller budget removes the slot when the server never
//! answers, so a TiKV internal exception cannot leak a waiter.

use std::{
  cell::{Cell, RefCell},
  collections::VecDeque,
  rc::Rc,
  time::Instant,
};

use anydb_base::{TimeoutBudget, TimeoutKind};
use anydb_kv_proto::{
  kvrpcpb::HealthFeedback,
  path::tikv::BATCH_COMMANDS,
  tikvpb::{BatchCommandsRequest, BatchCommandsResponse, BatchReq, BatchResp},
};
use hio::{JoinHandle, sync::oneshot, time::timeout_at, try_spawn_local_in, yield_now};
use hio_slab::{GenSlab, ReadyKey};
use prost::Message;

use crate::{
  error::GrpcError,
  grpc::{GrpcChannel, GrpcCompressionCfg, encode_msg_with},
  h2::{GrpcReceiver, GrpcSender},
  sched::OLTP_GROUP,
};

/// Largest number of commands coalesced into one frame.
const BATCH_MAX_CNT: usize = 64;
/// Largest encoded payload sent in one frame: 4 MiB.
const BATCH_MAX_BYTE_CNT: usize = 4 * 1024 * 1024;

/// One request waiting for its response slot.
struct PendingCmd {
  tx: oneshot::Sender<Result<BatchResp, GrpcError>>,
}

/// Removes a `GenSlab` slot when the submit future is cancelled or dropped.
///
/// The flush task itself is deliberately left alone: a caller may disappear
/// while the shared stream is half-way through a frame, and aborting the task
/// there would truncate the `BatchCommands` stream for every other caller.
/// `flush_queue` already skips slots that are no longer present and exits on
/// its own once the queue drains.
struct SlotGuard<'a> {
  slab: &'a RefCell<GenSlab<PendingCmd>>,
  key: Option<ReadyKey>,
}

impl<'a> SlotGuard<'a> {
  fn new(slab: &'a RefCell<GenSlab<PendingCmd>>, key: ReadyKey) -> Self {
    Self {
      slab,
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
    }
  }
}

/// One coalesced request and its encoded size.
struct QueuedCmd {
  id: u64,
  req: BatchReq,
  size: usize,
}

/// Coalesced outbound request buffer drained asynchronously per micro-turn.
struct FlushQueue {
  queued_li: VecDeque<QueuedCmd>,
  scheduled: bool,
  flush_task: Option<JoinHandle<()>>,
  sender: Rc<GrpcSender>,
  compression: GrpcCompressionCfg,
  slab: Rc<RefCell<GenSlab<PendingCmd>>>,
  dead: Rc<Cell<bool>>,
}

/// Fails every waiter of one coalesced frame with the failure that stopped it.
fn fail_pending_id_li(slab: &RefCell<GenSlab<PendingCmd>>, id_li: &[u64], error: &GrpcError) {
  let mut table = slab.borrow_mut();
  for &id in id_li {
    if let Some(pending) = table.remove(ReadyKey::decode(id)) {
      let _ = pending.tx.send(Err(error.clone()));
    }
  }
}

/// Fails every waiter, carrying the real transport error to all of them.
fn fail_pending(slab: &RefCell<GenSlab<PendingCmd>>, error: &GrpcError) {
  let mut table = slab.borrow_mut();
  let key_li: Vec<ReadyKey> = table.iter().map(|(key, _)| key).collect();
  for key in key_li {
    if let Some(pending) = table.remove(key) {
      let _ = pending.tx.send(Err(error.clone()));
    }
  }
}

async fn flush_queue(queue: Rc<RefCell<FlushQueue>>) {
  // Yield once so sibling ready tasks on the current executor tick enqueue before draining.
  yield_now().await;
  loop {
    let (msg, sender, compression, slab, dead) = {
      let mut q = queue.borrow_mut();
      if q.queued_li.is_empty() {
        q.scheduled = false;
        q.flush_task = None;
        break;
      }
      let mut request_li = Vec::with_capacity(q.queued_li.len().min(BATCH_MAX_CNT));
      let mut request_id_li = Vec::with_capacity(request_li.capacity());
      let mut byte_cnt = 0usize;
      {
        let slab_rc = Rc::clone(&q.slab);
        let table = slab_rc.borrow();
        while request_li.len() < BATCH_MAX_CNT {
          let Some((id, size)) = q.queued_li.front().map(|front| (front.id, front.size)) else {
            break;
          };
          // A timed-out or cancelled caller removed its slot; never send its
          // ACID mutation to TiKV after the client gave up on it.
          if !table.contains(ReadyKey::decode(id)) {
            q.queued_li.pop_front();
            continue;
          }
          if !request_li.is_empty() && byte_cnt + size > BATCH_MAX_BYTE_CNT {
            break;
          }
          let Some(item) = q.queued_li.pop_front() else {
            break;
          };
          byte_cnt += item.size;
          request_id_li.push(item.id);
          request_li.push(item.req);
        }
      }
      (
        BatchCommandsRequest {
          request_li,
          request_id_li,
        },
        Rc::clone(&q.sender),
        q.compression,
        Rc::clone(&q.slab),
        Rc::clone(&q.dead),
      )
    };
    if msg.request_li.is_empty() {
      continue;
    }
    // The encoded message owns the request identifiers; borrowing them after
    // encoding avoids one `Vec` clone per coalesced frame.
    let body = match encode_msg_with(&msg, compression) {
      Ok(body) => body,
      Err(err) => {
        fail_pending_id_li(&slab, &msg.request_id_li, &err);
        continue;
      }
    };
    if let Err(err) = sender.send_body(body).await {
      dead.set(true);
      fail_pending_id_li(&slab, &msg.request_id_li, &err);
      // The shared stream cannot carry anything else: fail every queued
      // command now instead of leaving its caller parked until its budget.
      let rest: Vec<u64> = {
        let mut q = queue.borrow_mut();
        let rest = q.queued_li.iter().map(|cmd| cmd.id).collect();
        q.queued_li.clear();
        q.scheduled = false;
        q.flush_task = None;
        rest
      };
      fail_pending_id_li(&slab, &rest, &err);
      break;
    }
  }
}

/// Persistent batch command multiplexer.
pub struct BatchCmdMux {
  slab: Rc<RefCell<GenSlab<PendingCmd>>>,
  queue: Rc<RefCell<FlushQueue>>,
  feedback: Rc<Cell<Option<HealthFeedback>>>,
  dead: Rc<Cell<bool>>,
  pump: Option<JoinHandle<()>>,
}

impl BatchCmdMux {
  /// Opens the persistent stream and starts the response pump.
  pub fn open(channel: &GrpcChannel) -> Result<Self, GrpcError> {
    let (sender, receiver) = channel.bidi_stream(BATCH_COMMANDS, &[])?;
    let sender = Rc::new(sender);
    let slab = Rc::new(RefCell::new(GenSlab::new()));
    let dead = Rc::new(Cell::new(false));
    let queue = Rc::new(RefCell::new(FlushQueue {
      queued_li: VecDeque::with_capacity(16),
      scheduled: false,
      flush_task: None,
      sender: Rc::clone(&sender),
      compression: channel.compression_cfg(),
      slab: Rc::clone(&slab),
      dead: Rc::clone(&dead),
    }));
    let feedback = Rc::new(Cell::new(None));
    let pump = {
      let slab = Rc::clone(&slab);
      let feedback = Rc::clone(&feedback);
      let dead = Rc::clone(&dead);
      try_spawn_local_in(OLTP_GROUP, async move {
        pump_loop(receiver, slab, feedback, dead).await;
      })
      .map_err(|_| GrpcError::Protocol("no hio executor on this thread"))?
    };
    Ok(Self {
      slab,
      queue,
      feedback,
      dead,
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
    if self.dead.get() {
      return Err(GrpcError::Closed);
    }
    if let Some(kind) = budget.expired_kind(now) {
      return Err(GrpcError::Timeout(kind));
    }
    let (tx, rx) = oneshot::channel();
    let key = self.slab.borrow_mut().insert(PendingCmd { tx });
    let mut guard = SlotGuard::new(&self.slab, key);
    let request_id = key.encode();
    let size = req.encoded_len();
    let need_spawn = {
      let mut q = self.queue.borrow_mut();
      q.queued_li.push_back(QueuedCmd {
        id: request_id,
        req,
        size,
      });
      if q.scheduled {
        false
      } else {
        q.scheduled = true;
        true
      }
    };
    if need_spawn {
      let queue = Rc::clone(&self.queue);
      match try_spawn_local_in(OLTP_GROUP, flush_queue(queue)) {
        Ok(handle) => self.queue.borrow_mut().flush_task = Some(handle),
        Err(_) => {
          // Roll the enqueue back so a later submit does not flush a command
          // whose slot the guard is about to remove.
          let mut q = self.queue.borrow_mut();
          q.queued_li.pop_back();
          q.scheduled = false;
          return Err(GrpcError::Protocol("no hio executor on this thread"));
        }
      }
    }
    let wait_fut = async { rx.await.map_err(|_| GrpcError::Closed)? };
    let outcome = match budget.effective_deadline() {
      Some(deadline) => match timeout_at(deadline, wait_fut).await {
        Ok(res) => res,
        Err(_elapsed) => {
          return Err(GrpcError::Timeout(
            budget
              .expired_kind(deadline)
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

  /// Whether the stream can still carry commands.
  #[inline]
  pub fn is_usable(&self) -> bool {
    !self.dead.get()
  }

  /// Latest store health signal seen on the stream.
  #[inline]
  pub fn health_feedback(&self) -> Option<HealthFeedback> {
    self.feedback.get()
  }
}

impl Drop for BatchCmdMux {
  fn drop(&mut self) {
    self.dead.set(true);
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
  dead: Rc<Cell<bool>>,
) {
  loop {
    let resp = match receiver.recv_msg::<BatchCommandsResponse>().await {
      Ok(resp) => resp,
      Err(err) => {
        dead.set(true);
        fail_pending(&slab, &err);
        break;
      }
    };
    let BatchCommandsResponse {
      response_li,
      request_id_li,
      health_feedback,
      ..
    } = resp;
    if health_feedback.is_some() {
      feedback.set(health_feedback);
    }
    if request_id_li.len() != response_li.len() {
      dead.set(true);
      let err = GrpcError::Protocol("batch response count differs from request count");
      fail_pending(&slab, &err);
      break;
    }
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
