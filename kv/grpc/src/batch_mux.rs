//! Multiplexed `tikvpb.Tikv/BatchCommands` stream.
//!
//! One long-lived bidi stream per store carries every small request. A
//! generation-tagged [`GenSlab`] maps the 64-bit `request_id` back to its
//! waiter in O(1); a caller budget removes the slot when the server never
//! answers, so a TiKV internal exception cannot leak a waiter. The outbound
//! queue is bounded by both command count and encoded bytes, and a failure in
//! either direction drains the other one instead of leaving it behind.

use std::{
  cell::{Cell, RefCell},
  collections::VecDeque,
  mem::size_of,
  rc::Rc,
  time::Instant,
};

use anydb_base::TimeoutBudget;
use anydb_kv_proto::{
  kvrpcpb::HealthFeedback,
  path::tikv::BATCH_COMMANDS,
  tikvpb::{BatchCommandsRequest, BatchCommandsResponse, BatchReq, BatchResp},
};
use hio::{
  JoinHandle,
  chan::oneshot,
  slab::{GenSlab, ReadyKey},
  sync::Notify,
  try_spawn_local_in,
};
use prost::Message;

use crate::{
  error::GrpcError,
  grpc::{GrpcChannel, GrpcCompressionCfg, encode_msg_with, with_deadline},
  h2::{GrpcReceiver, GrpcSender},
  sched::OLTP_GROUP,
};

/// Largest number of commands coalesced into one frame.
const BATCH_MAX_CNT: usize = 64;
/// Largest encoded payload sent in one frame: 4 MiB.
const BATCH_MAX_BYTE_CNT: usize = 4 * 1024 * 1024;
/// Largest number of commands admitted to one stream.
///
/// The same cap covers commands waiting for the flush task and commands already
/// sent but not yet answered, so a peer that reads frames while withholding
/// responses cannot grow the response table without bound.
const QUEUE_MAX_CMD_CNT: usize = 1024;
/// Largest encoded frame bytes admitted to one stream: 16 MiB.
///
/// This bounds both the outbound queue and the commands awaiting a response.
const QUEUE_MAX_BYTE_CNT: usize = 16 * 1024 * 1024;
/// gRPC message prefix: one compression flag and a four-byte length.
const GRPC_FRAME_PREFIX_BYTES: usize = 5;

/// One request waiting for its response slot.
struct PendingCmd {
  tx: oneshot::OneshotTx<Result<BatchResp, GrpcError>>,
  /// Frame bytes this command reserved before its slot was allocated.
  size: usize,
}

/// Removes a `GenSlab` slot when the submit future is cancelled or dropped.
///
/// The flush task itself is deliberately left alone: a caller may disappear
/// while the shared stream is half-way through a frame, and aborting the task
/// there would truncate the `BatchCommands` stream for every other caller.
/// `flush_once` already skips slots that are no longer present and exits on
/// its own once the queue drains.
struct SlotGuard<'a> {
  shared: &'a MuxShared,
  key: Option<ReadyKey>,
}

impl<'a> SlotGuard<'a> {
  fn new(shared: &'a MuxShared, key: ReadyKey) -> Self {
    Self {
      shared,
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
      let pending = self.shared.slab.borrow_mut().remove(key);
      if let Some(pending) = pending {
        self.shared.release(pending.size);
      }
    }
  }
}

/// One coalesced request and its encoded size.
struct QueuedCmd {
  id: u64,
  req: BatchReq,
  size: usize,
}

/// Commands waiting for the flush task plus both backpressure wait queues.
struct FlushQueue {
  queued_li: VecDeque<QueuedCmd>,
  /// Encoded bytes held by `queued_li`.
  byte_cnt: usize,
  /// Wakes the flush task when a command arrives or the mux fails.
  wake: Rc<Notify>,
  /// Wakes submitters parked on the queue caps.
  space: Rc<Notify>,
}

/// State shared by the mux handle, the flush task and the response pump.
struct MuxShared {
  slab: RefCell<GenSlab<PendingCmd>>,
  queue: RefCell<FlushQueue>,
  /// Commands admitted to this stream and not yet answered or cancelled.
  pending_cnt: Cell<usize>,
  /// Frame bytes reserved by `pending_cnt`.
  pending_bytes: Cell<usize>,
  feedback: Cell<Option<HealthFeedback>>,
  dead: Cell<bool>,
}

impl MuxShared {
  /// Drops one reservation without waking the queue.
  fn release_size(&self, size: usize) {
    self
      .pending_cnt
      .set(self.pending_cnt.get().saturating_sub(1));
    self
      .pending_bytes
      .set(self.pending_bytes.get().saturating_sub(size));
  }

  /// Drops one reservation and wakes a submitter parked on the stream budget.
  fn release(&self, size: usize) {
    self.release_size(size);
    let space = Rc::clone(&self.queue.borrow().space);
    space.notify_waiter_li();
  }

  /// Fails the stream and drains both directions.
  ///
  /// The flush task calls this when the sender breaks and the pump calls it
  /// when the receiver breaks, so a half-closed stream never leaves commands
  /// queued behind the surviving direction.
  fn fail(&self, error: &GrpcError) {
    if self.dead.replace(true) {
      return;
    }
    {
      let mut queue = self.queue.borrow_mut();
      queue.queued_li.clear();
      queue.byte_cnt = 0;
    }
    fail_pending(self, error);
    let (wake, space) = {
      let queue = self.queue.borrow();
      (Rc::clone(&queue.wake), Rc::clone(&queue.space))
    };
    wake.notify_one();
    space.notify_waiter_li();
  }
}

/// Fails every waiter of one coalesced frame with the failure that stopped it.
fn fail_pending_id_li(shared: &MuxShared, id_li: &[u64], error: &GrpcError) {
  let mut table = shared.slab.borrow_mut();
  for &id in id_li {
    if let Some(pending) = table.remove(ReadyKey::decode(id)) {
      shared.release_size(pending.size);
      let _ = pending.tx.send(Err(error.clone()));
    }
  }
}

/// Fails every waiter, carrying the real transport error to all of them.
fn fail_pending(shared: &MuxShared, error: &GrpcError) {
  let mut table = shared.slab.borrow_mut();
  let key_li: Vec<ReadyKey> = table.iter().map(|(key, _)| key).collect();
  for key in key_li {
    if let Some(pending) = table.remove(key) {
      shared.release_size(pending.size);
      let _ = pending.tx.send(Err(error.clone()));
    }
  }
}

async fn flush_loop(
  shared: Rc<MuxShared>,
  sender: Rc<GrpcSender>,
  compression: GrpcCompressionCfg,
) {
  loop {
    if !shared.queue.borrow().queued_li.is_empty() {
      flush_once(&shared, &sender, compression).await;
      continue;
    }
    if shared.dead.get() {
      break;
    }
    let wake = Rc::clone(&shared.queue.borrow().wake);
    wake.notified().await;
  }
}

/// Drains every queued frame until the queue is empty or the stream fails.
async fn flush_once(shared: &MuxShared, sender: &GrpcSender, compression: GrpcCompressionCfg) {
  loop {
    let msg = {
      let mut queue = shared.queue.borrow_mut();
      if queue.queued_li.is_empty() {
        break;
      }
      let mut request_li = Vec::with_capacity(queue.queued_li.len().min(BATCH_MAX_CNT));
      let mut request_id_li = Vec::with_capacity(request_li.capacity());
      let mut byte_cnt = 0usize;
      {
        let table = shared.slab.borrow();
        while request_li.len() < BATCH_MAX_CNT {
          let Some((id, size)) = queue.queued_li.front().map(|front| (front.id, front.size)) else {
            break;
          };
          // A timed-out or cancelled caller removed its slot; never send its
          // ACID mutation to TiKV after the client gave up on it.
          if !table.contains(ReadyKey::decode(id)) {
            queue.queued_li.pop_front();
            queue.byte_cnt = queue.byte_cnt.saturating_sub(size);
            continue;
          }
          if !request_li.is_empty() && byte_cnt + size > BATCH_MAX_BYTE_CNT {
            break;
          }
          let Some(item) = queue.queued_li.pop_front() else {
            break;
          };
          queue.byte_cnt = queue.byte_cnt.saturating_sub(item.size);
          byte_cnt += item.size;
          request_id_li.push(item.id);
          request_li.push(item.req);
        }
      }
      BatchCommandsRequest {
        request_li,
        request_id_li,
      }
    };
    // Popped commands free queue capacity for submit waits.
    shared.queue.borrow().space.notify_waiter_li();
    if msg.request_li.is_empty() {
      continue;
    }
    // The encoded message owns the request identifiers; borrowing them after
    // encoding avoids one `Vec` clone per coalesced frame.
    let body = match encode_msg_with(&msg, compression) {
      Ok(body) => body,
      Err(err) => {
        fail_pending_id_li(shared, &msg.request_id_li, &err);
        let space = Rc::clone(&shared.queue.borrow().space);
        space.notify_waiter_li();
        continue;
      }
    };
    if let Err(err) = sender.send_body(body).await {
      shared.fail(&err);
      return;
    }
  }
}

/// Persistent batch command multiplexer.
pub struct BatchCmdMux {
  shared: Rc<MuxShared>,
  pump: Option<JoinHandle<()>>,
  flush: Option<JoinHandle<()>>,
}

impl BatchCmdMux {
  /// Opens the persistent stream and starts the response pump.
  pub fn open(channel: &GrpcChannel) -> Result<Self, GrpcError> {
    let (sender, receiver) = channel.bidi_stream(BATCH_COMMANDS, &[])?;
    let sender = Rc::new(sender);
    let shared = Rc::new(MuxShared {
      slab: RefCell::new(GenSlab::new()),
      queue: RefCell::new(FlushQueue {
        queued_li: VecDeque::with_capacity(16),
        byte_cnt: 0,
        wake: Rc::new(Notify::new()),
        space: Rc::new(Notify::new()),
      }),
      pending_cnt: Cell::new(0),
      pending_bytes: Cell::new(0),
      feedback: Cell::new(None),
      dead: Cell::new(false),
    });
    let pump = {
      let shared = Rc::clone(&shared);
      try_spawn_local_in(OLTP_GROUP, async move {
        pump_loop(receiver, shared).await;
      })
      .map_err(|_| GrpcError::Protocol("no hio executor on this thread"))?
    };
    let compression = channel.compression_cfg();
    let flush = {
      let shared = Rc::clone(&shared);
      match try_spawn_local_in(OLTP_GROUP, async move {
        flush_loop(shared, sender, compression).await;
      }) {
        Ok(flush) => flush,
        Err(_) => {
          // The pump already owns the response half, so cancel it instead of
          // leaving a task behind that outlives the mux handle.
          pump.abort();
          return Err(GrpcError::Protocol("no hio executor on this thread"));
        }
      }
    };
    Ok(Self {
      shared,
      pump: Some(pump),
      flush: Some(flush),
    })
  }

  /// Sends one command (coalescing concurrent local requests up to 64 per
  /// frame) and waits under `budget`.
  pub async fn submit(
    &self,
    req: BatchReq,
    budget: TimeoutBudget,
    now: Instant,
  ) -> Result<BatchResp, GrpcError> {
    if self.shared.dead.get() {
      return Err(GrpcError::Closed);
    }
    if let Some(kind) = budget.expired_kind(now) {
      return Err(GrpcError::Timeout(kind));
    }
    let size = request_frame_size(&req);
    let wait_fut = async {
      // The stream budget is reserved before the response slot exists, so a
      // peer that never answers cannot inflate the slab past the cap.
      self.reserve(size).await?;
      let (tx, rx) = oneshot::channel();
      let key = self
        .shared
        .slab
        .borrow_mut()
        .insert(PendingCmd { tx, size });
      let mut guard = SlotGuard::new(&self.shared, key);
      let request_id = key.encode();
      // `reserve` returning means the queue has room; no other task can run
      // between the check and this push on the single core.
      {
        let mut queue = self.shared.queue.borrow_mut();
        queue.queued_li.push_back(QueuedCmd {
          id: request_id,
          req,
          size,
        });
        queue.byte_cnt += size;
        queue.wake.notify_one();
      }
      let resp = rx.await.map_err(|_| GrpcError::Closed)?;
      guard.disarm();
      Ok(resp)
    };
    with_deadline(budget, wait_fut).await?
  }

  /// Waits until the stream can admit `size` more frame bytes.
  ///
  /// Both the total outstanding budget and the outbound queue must have room.
  /// The total budget is what keeps the response table bounded while a peer
  /// consumes frames without answering them.
  async fn reserve(&self, size: usize) -> Result<(), GrpcError> {
    if size > QUEUE_MAX_BYTE_CNT {
      return Err(GrpcError::Protocol(
        "batch command exceeds the stream byte budget",
      ));
    }
    loop {
      if self.shared.dead.get() {
        return Err(GrpcError::Closed);
      }
      {
        let queue = self.shared.queue.borrow();
        let total_ok = self.shared.pending_cnt.get() < QUEUE_MAX_CMD_CNT
          && self.shared.pending_bytes.get().saturating_add(size) <= QUEUE_MAX_BYTE_CNT;
        let queue_ok = queue.queued_li.len() < QUEUE_MAX_CMD_CNT
          && queue.byte_cnt.saturating_add(size) <= QUEUE_MAX_BYTE_CNT;
        if total_ok && queue_ok {
          self
            .shared
            .pending_cnt
            .set(self.shared.pending_cnt.get() + 1);
          self
            .shared
            .pending_bytes
            .set(self.shared.pending_bytes.get() + size);
          return Ok(());
        }
      }
      let space = Rc::clone(&self.shared.queue.borrow().space);
      space.notified().await;
    }
  }

  /// Number of commands admitted to the stream but not yet answered.
  #[inline]
  pub fn pending_cmd_cnt(&self) -> usize {
    self.shared.pending_cnt.get()
  }

  /// Frame bytes reserved by [`Self::pending_cmd_cnt`] commands.
  #[inline]
  pub fn pending_byte_cnt(&self) -> usize {
    self.shared.pending_bytes.get()
  }

  /// Whether the stream can still carry commands.
  #[inline]
  pub fn is_usable(&self) -> bool {
    !self.shared.dead.get()
  }

  /// Latest store health signal seen on the stream.
  #[inline]
  pub fn health_feedback(&self) -> Option<HealthFeedback> {
    self.shared.feedback.get()
  }
}

impl Drop for BatchCmdMux {
  fn drop(&mut self) {
    self.shared.dead.set(true);
    if let Some(flush) = self.flush.take() {
      flush.abort();
    }
    if let Some(pump) = self.pump.take() {
      pump.abort();
    }
  }
}

/// Reads responses forever and wakes the matching waiters.
async fn pump_loop(mut receiver: GrpcReceiver, shared: Rc<MuxShared>) {
  loop {
    let resp = match receiver.recv_msg::<BatchCommandsResponse>().await {
      Ok(resp) => resp,
      Err(err) => {
        shared.fail(&err);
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
      shared.feedback.set(health_feedback);
    }
    if request_id_li.len() != response_li.len() {
      shared.fail(&GrpcError::Protocol(
        "batch response count differs from request count",
      ));
      break;
    }
    let released_cnt = {
      let mut table = shared.slab.borrow_mut();
      let mut released_cnt = 0usize;
      for (request_id, response) in request_id_li.into_iter().zip(response_li) {
        let key = ReadyKey::decode(request_id);
        if let Some(pending) = table.remove(key) {
          shared.release_size(pending.size);
          released_cnt += 1;
          let _ = pending.tx.send(Ok(response));
        }
      }
      released_cnt
    };
    // Broadcast once per response frame. A single freed slot may be too small
    // for the first waiter it would wake, so every parked submitter must
    // recheck the budget instead of leaving a smaller request asleep.
    if released_cnt > 0 {
      let space = Rc::clone(&shared.queue.borrow().space);
      space.notify_waiter_li();
    }
  }
  shared.slab.borrow_mut().reset();
}

/// Encoded length of a `usize` varint.
fn varint_len(mut value: usize) -> usize {
  let mut len = 1;
  while value >= 0x80 {
    value >>= 7;
    len += 1;
  }
  len
}

/// Encoded bytes one command adds to a `BatchCommandsRequest` frame.
///
/// `BatchReq::encoded_len` alone misses the repeated-field tag and length that
/// wrap the command and the request identifier. Charging one command field and
/// one identifier field per command makes the sum an upper bound for the whole
/// frame, including the request id echo the server sends back.
fn request_frame_size(req: &BatchReq) -> usize {
  let payload_len = req.encoded_len();
  let cmd_field = 1 + varint_len(payload_len) + payload_len;
  let id_field = 1 + varint_len(size_of::<u64>()) + size_of::<u64>();
  GRPC_FRAME_PREFIX_BYTES + cmd_field + id_field
}
