//! Multiplexed `tikvpb.Tikv/BatchCommands` stream.
//!
//! One long-lived bidi stream per store carries every small request. A
//! generation-tagged [`GenSlab`] maps the 64-bit `request_id` back to its
//! pooled waiter slot in O(1); a caller budget removes the slot when the server
//! never answers, so a TiKV internal exception cannot leak a waiter. The
//! outbound queue is bounded by both command count and encoded bytes, and a
//! failure in either direction drains the other one instead of leaving it
//! behind.

use std::{
  cell::{Cell, RefCell},
  collections::VecDeque,
  future::Future,
  pin::Pin,
  rc::Rc,
  task::{Context, Poll, Waker},
  time::Instant,
};

use anydb_base::TimeoutBudget;
use anydb_kv_proto::{
  kvrpcpb::HealthFeedback,
  path::tikv::BATCH_COMMANDS,
  tikvpb::{BatchCommandsResponse, BatchReq, BatchResp},
};
use hio::{
  JoinHandle,
  buf::{IoBufMut, LocalBuf, LocalBufMut},
  slab::{GenSlab, ReadyKey},
  sync::Notify,
  try_spawn_local_in,
};
use hio_compress::{
  OneShotEncoder,
  gzip::{GzipCfg, GzipOneShot, HTTP_GZIP_MAX_LEVEL},
};
use prost::{
  Message,
  bytes::{BufMut, buf::UninitSlice},
  encoding::{encode_varint, encoded_len_varint},
};

use crate::{
  error::GrpcError,
  grpc::{GrpcChannel, GrpcCompression, GrpcCompressionCfg, with_deadline},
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
/// gRPC frame flag for a compressed message.
const FLAG_COMPRESSED: u8 = 0x01;
/// Protobuf tag for `BatchCommandsRequest.request_li` (field 1, length-delimited).
const TAG_REQUEST_LI: u8 = (1 << 3) | 2;
/// Protobuf tag for `BatchCommandsRequest.request_id_li` (field 2, packed varint).
const TAG_REQUEST_ID_LI: u8 = (2 << 3) | 2;
/// Largest varint encoding of a 64-bit integer.
const MAX_VARINT_BYTES: usize = 10;
/// Upper bound of one packed request-id field: tag, length varint, value.
const ID_FIELD_MAX_BYTES: usize = 1 + 1 + MAX_VARINT_BYTES;
/// Shared slab capacity reused across small outbound `BatchCommandsRequest` frames.
const FRAME_SLAB_CAP: usize = 64 * 1024;
/// Error text for frames exceeding the gRPC wire length or buffer cap.
const TXT_MSG_TOO_LARGE: &str = "message too large";
/// Error text for commands exceeding the stream byte budget.
const TXT_BUDGET_EXCEEDED: &str = "batch command exceeds the stream byte budget";
/// Error text when `BatchReq::encode_raw` disagrees with its cached length.
const TXT_ENCODE_LEN_MISMATCH: &str = "batch request length mismatch";

/// Lifecycle of one pooled waiter slot inside [`MuxShared::slab`].
enum WaiterState {
  /// Caller is waiting for a reply or fatal error.
  Waiting(Option<Waker>),
  /// Response or transport error has arrived and awaits consumption.
  Ready(Result<BatchResp, GrpcError>),
}

/// One reusable response slot bounded by [`QUEUE_MAX_CMD_CNT`].
///
/// Keeping the waiter inline inside [`GenSlab`] avoids allocating a separate
/// `oneshot::channel()` box on every small RPC while preserving generation
/// checks against stale or duplicate replies.
struct WaiterSlot {
  state: WaiterState,
  /// Frame bytes this command reserved before its slot was allocated.
  size: usize,
}

impl WaiterSlot {
  /// Delivers `res` if the slot is still waiting, pushing its waker onto `waker_li`.
  #[inline]
  fn complete(&mut self, res: Result<BatchResp, GrpcError>, waker_li: &mut Vec<Waker>) {
    if let WaiterState::Waiting(waker) = &mut self.state {
      if let Some(waker) = waker.take() {
        waker_li.push(waker);
      }
      self.state = WaiterState::Ready(res);
    }
  }
}

/// Future waiting on one generation-tagged [`WaiterSlot`].
///
/// Dropping the future before completion removes the slot (advancing its
/// generation so late replies are ignored) and releases the stream reservation.
struct WaiterFut<'a> {
  shared: &'a MuxShared,
  key: Option<ReadyKey>,
}

impl<'a> WaiterFut<'a> {
  fn new(shared: &'a MuxShared, key: ReadyKey) -> Self {
    Self {
      shared,
      key: Some(key),
    }
  }
}

impl Future for WaiterFut<'_> {
  type Output = Result<BatchResp, GrpcError>;

  fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    let Some(key) = self.key else {
      return Poll::Ready(Err(GrpcError::Closed));
    };
    let taken = {
      let mut table = self.shared.slab.borrow_mut();
      let Some(slot) = table.get_mut(key) else {
        drop(table);
        self.key = None;
        return Poll::Ready(Err(GrpcError::Closed));
      };
      if let WaiterState::Waiting(waker) = &mut slot.state {
        if !waker.as_ref().is_some_and(|cur| cur.will_wake(cx.waker())) {
          *waker = Some(cx.waker().clone());
        }
        return Poll::Pending;
      }
      let Some(slot) = table.remove(key) else {
        drop(table);
        self.key = None;
        return Poll::Ready(Err(GrpcError::Closed));
      };
      let res = match slot.state {
        WaiterState::Ready(res) => res,
        WaiterState::Waiting(_) => Err(GrpcError::Closed),
      };
      (res, slot.size)
    };
    self.key = None;
    self.shared.release(taken.1);
    Poll::Ready(taken.0)
  }
}

impl Drop for WaiterFut<'_> {
  fn drop(&mut self) {
    if let Some(key) = self.key.take() {
      let slot = self.shared.slab.borrow_mut().remove(key);
      if let Some(slot) = slot {
        self.shared.release(slot.size);
      }
    }
  }
}

/// One queued request awaiting coalesced single-pass encoding.
struct QueuedCmd {
  id: u64,
  req: BatchReq,
  /// Cached `BatchReq::encoded_len()` computed once on admission.
  payload_len: usize,
  size: usize,
}

/// Already-encoded single-command frame that could not be pushed inline.
///
/// Only one such frame can exist at a time: writing it clears `flush_idle` and
/// wakes `flush_loop`, so later commands strictly append to `queued_li` behind
/// it until the flush task drains it first.
struct EncodedFallback {
  id: u64,
  body: LocalBuf,
  size: usize,
}

/// Commands waiting for the flush task plus both backpressure wait queues.
struct FlushQueue {
  /// Optional pre-encoded command ordered strictly ahead of `queued_li`.
  pending_encoded: Option<EncodedFallback>,
  queued_li: VecDeque<QueuedCmd>,
  /// Encoded bytes held by `pending_encoded` and `queued_li`.
  byte_cnt: usize,
  /// Wakes the flush task when a command arrives or the mux fails.
  wake: Rc<Notify>,
  /// Wakes submitters parked on the queue caps.
  space: Rc<Notify>,
}

/// Decrements [`MuxShared::space_waiter_cnt`] on completion or cancellation.
struct SpaceWaitGuard<'a>(&'a Cell<usize>);

impl Drop for SpaceWaitGuard<'_> {
  #[inline]
  fn drop(&mut self) {
    self.0.set(self.0.get().saturating_sub(1));
  }
}

/// State shared by the mux handle, the flush task and the response pump.
struct MuxShared {
  slab: RefCell<GenSlab<WaiterSlot>>,
  queue: RefCell<FlushQueue>,
  /// Commands admitted to this stream and not yet answered or cancelled.
  pending_cnt: Cell<usize>,
  /// Frame bytes reserved by `pending_cnt`.
  pending_bytes: Cell<usize>,
  /// Number of `reserve()` callers currently awaiting `space.notified()`.
  space_waiter_cnt: Cell<usize>,
  /// True only while `flush_loop` is parked on `wake.notified().await`.
  flush_idle: Cell<bool>,
  /// Reusable shared slab backing small outbound frames via `split_to_frozen`.
  encode_buf: RefCell<LocalBufMut>,
  feedback: Cell<Option<HealthFeedback>>,
  dead: Cell<bool>,
}

impl MuxShared {
  /// Wakes parked submitters only when at least one waiter is registered.
  #[inline]
  fn notify_space(&self) {
    if self.space_waiter_cnt.get() > 0 {
      let space = Rc::clone(&self.queue.borrow().space);
      space.notify_waiter_li();
    }
  }

  /// Drops one reservation and wakes submitters only if any are waiting.
  fn release(&self, size: usize) {
    self
      .pending_cnt
      .set(self.pending_cnt.get().saturating_sub(1));
    self
      .pending_bytes
      .set(self.pending_bytes.get().saturating_sub(size));
    self.notify_space();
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
    self.flush_idle.set(false);
    {
      let mut queue = self.queue.borrow_mut();
      queue.pending_encoded = None;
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

/// Fails every live waiting slot of one coalesced batch.
fn fail_pending_batch_li(
  shared: &MuxShared,
  batch_li: &[(u64, BatchReq, usize)],
  error: &GrpcError,
) {
  let mut waker_li = Vec::new();
  let mut table = shared.slab.borrow_mut();
  for &(id, ..) in batch_li {
    if let Some(slot) = table.get_mut(ReadyKey::decode(id)) {
      slot.complete(Err(error.clone()), &mut waker_li);
    }
  }
  drop(table);
  waker_li.into_iter().for_each(Waker::wake);
}

/// Fails every live waiting slot, delivering the real transport error.
fn fail_pending(shared: &MuxShared, error: &GrpcError) {
  let mut waker_li = Vec::new();
  let mut table = shared.slab.borrow_mut();
  for (_, slot) in table.iter_mut() {
    slot.complete(Err(error.clone()), &mut waker_li);
  }
  drop(table);
  waker_li.into_iter().for_each(Waker::wake);
}

/// Next frame extracted from the flush queue.
enum FlushBatch {
  Empty,
  Encoded(LocalBuf),
  Raw,
}

async fn flush_loop(
  shared: Rc<MuxShared>,
  sender: Rc<GrpcSender>,
  compression: GrpcCompressionCfg,
) {
  let mut batch_li = Vec::new();
  loop {
    let has_work = {
      let queue = shared.queue.borrow();
      queue.pending_encoded.is_some() || !queue.queued_li.is_empty()
    };
    if has_work {
      shared.flush_idle.set(false);
      flush_once(&shared, &sender, compression, &mut batch_li).await;
      continue;
    }
    if shared.dead.get() {
      break;
    }
    let wake = Rc::clone(&shared.queue.borrow().wake);
    shared.flush_idle.set(true);
    wake.notified().await;
    shared.flush_idle.set(false);
  }
}

/// Drains every queued frame until the queue is empty or the stream fails.
async fn flush_once(
  shared: &MuxShared,
  sender: &GrpcSender,
  compression: GrpcCompressionCfg,
  batch_li: &mut Vec<(u64, BatchReq, usize)>,
) {
  loop {
    let batch = {
      let mut queue = shared.queue.borrow_mut();
      if let Some(fallback) = queue.pending_encoded.take() {
        queue.byte_cnt = queue.byte_cnt.saturating_sub(fallback.size);
        let live = shared.slab.borrow().contains(ReadyKey::decode(fallback.id));
        if live {
          FlushBatch::Encoded(fallback.body)
        } else {
          FlushBatch::Empty
        }
      } else if queue.queued_li.is_empty() {
        break;
      } else {
        batch_li.clear();
        let mut byte_cnt = 0usize;
        {
          let table = shared.slab.borrow();
          while batch_li.len() < BATCH_MAX_CNT {
            let Some((id, size)) = queue.queued_li.front().map(|front| (front.id, front.size))
            else {
              break;
            };
            // A timed-out or cancelled caller removed its slot; never send its
            // ACID mutation to TiKV after the client gave up on it.
            if !table.contains(ReadyKey::decode(id)) {
              queue.queued_li.pop_front();
              queue.byte_cnt = queue.byte_cnt.saturating_sub(size);
              continue;
            }
            if !batch_li.is_empty() && byte_cnt + size > BATCH_MAX_BYTE_CNT {
              break;
            }
            let Some(item) = queue.queued_li.pop_front() else {
              break;
            };
            queue.byte_cnt = queue.byte_cnt.saturating_sub(item.size);
            byte_cnt += item.size;
            batch_li.push((item.id, item.req, item.payload_len));
          }
        }
        if batch_li.is_empty() {
          FlushBatch::Empty
        } else {
          FlushBatch::Raw
        }
      }
    };
    // Popped commands free queue capacity for parked submitters.
    shared.notify_space();
    let body = match batch {
      FlushBatch::Empty => continue,
      FlushBatch::Encoded(body) => body,
      FlushBatch::Raw => match encode_frame_iter(
        batch_li
          .iter()
          .map(|(id, req, payload_len)| (*id, req, *payload_len)),
        compression,
        &shared.encode_buf,
      ) {
        Ok(body) => {
          batch_li.clear();
          body
        }
        Err(err) => {
          fail_pending_batch_li(shared, batch_li, &err);
          batch_li.clear();
          shared.notify_space();
          continue;
        }
      },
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
  sender: Rc<GrpcSender>,
  compression: GrpcCompressionCfg,
  pump: Option<JoinHandle<()>>,
  flush: Option<JoinHandle<()>>,
}

impl BatchCmdMux {
  /// Opens the persistent stream and starts the response pump.
  pub fn open(channel: &GrpcChannel) -> Result<Self, GrpcError> {
    let (sender, receiver) = channel.bidi_stream(BATCH_COMMANDS, &[])?;
    let sender = Rc::new(sender);
    let compression = channel.compression_cfg();
    let shared = Rc::new(MuxShared {
      slab: RefCell::new(GenSlab::new()),
      queue: RefCell::new(FlushQueue {
        pending_encoded: None,
        queued_li: VecDeque::with_capacity(16),
        byte_cnt: 0,
        wake: Rc::new(Notify::new()),
        space: Rc::new(Notify::new()),
      }),
      pending_cnt: Cell::new(0),
      pending_bytes: Cell::new(0),
      space_waiter_cnt: Cell::new(0),
      flush_idle: Cell::new(false),
      encode_buf: RefCell::new(LocalBufMut::new()),
      feedback: Cell::new(None),
      dead: Cell::new(false),
    });
    let pump = {
      let shared = Rc::clone(&shared);
      try_spawn_local_in(OLTP_GROUP, pump_loop(receiver, shared))
        .map_err(|_| GrpcError::Protocol("no hio executor on this thread"))?
    };
    let flush = match try_spawn_local_in(
      OLTP_GROUP,
      flush_loop(Rc::clone(&shared), Rc::clone(&sender), compression),
    ) {
      Ok(flush) => flush,
      Err(_) => {
        // The pump already owns the response half, so cancel it instead of
        // leaving a task behind that outlives the mux handle.
        pump.abort();
        return Err(GrpcError::Protocol("no hio executor on this thread"));
      }
    };
    Ok(Self {
      shared,
      sender,
      compression,
      pump: Some(pump),
      flush: Some(flush),
    })
  }

  /// Sends one command (coalescing concurrent local requests up to 64 per
  /// frame) and waits under `budget`.
  ///
  /// When the flush task is idle and no backlog is queued, the single command
  /// is encoded once and pushed straight into the HTTP/2 outbound queue,
  /// waking the writer directly and skipping the flush task hop.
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
    let payload_len = req.encoded_len();
    let size = request_frame_size_from_len(payload_len)?;
    let wait_fut = async {
      // The stream budget is reserved before the response slot exists, so a
      // peer that never answers cannot inflate the slab past the cap.
      self.reserve(size).await?;
      let key = self.shared.slab.borrow_mut().insert(WaiterSlot {
        state: WaiterState::Waiting(None),
        size,
      });
      let waiter = WaiterFut::new(&self.shared, key);
      let request_id = key.encode();
      let try_inline = self.shared.flush_idle.get() && {
        let queue = self.shared.queue.borrow();
        queue.pending_encoded.is_none() && queue.queued_li.is_empty()
      };
      if try_inline {
        let body = encode_frame_iter(
          [(request_id, &req, payload_len)].into_iter(),
          self.compression,
          &self.shared.encode_buf,
        )?;
        match self.sender.try_push_inline(&body) {
          Ok(true) => {}
          Ok(false) => {
            self.shared.flush_idle.set(false);
            let mut queue = self.shared.queue.borrow_mut();
            queue.pending_encoded = Some(EncodedFallback {
              id: request_id,
              body,
              size,
            });
            queue.byte_cnt += size;
            queue.wake.notify_one();
          }
          Err(err) => {
            self.shared.fail(&err);
            return Err(err);
          }
        }
      } else {
        // `reserve` returning means the queue has room; no other task can run
        // between the check and this push on the single core.
        let mut queue = self.shared.queue.borrow_mut();
        queue.queued_li.push_back(QueuedCmd {
          id: request_id,
          req,
          payload_len,
          size,
        });
        queue.byte_cnt += size;
        // Wake only on the idle -> active edge; while `flush_idle` is false,
        // `flush_loop` is unpolled or active and re-checks both queues before parking.
        if self.shared.flush_idle.replace(false) {
          queue.wake.notify_one();
        }
      }
      waiter.await
    };
    with_deadline(budget, wait_fut).await
  }

  /// Waits until the stream can admit `size` more frame bytes.
  ///
  /// Both the total outstanding budget and the outbound queue must have room.
  /// The total budget is what keeps the response table bounded while a peer
  /// consumes frames without answering them.
  async fn reserve(&self, size: usize) -> Result<(), GrpcError> {
    if size > QUEUE_MAX_BYTE_CNT {
      return Err(GrpcError::Protocol(TXT_BUDGET_EXCEEDED));
    }
    loop {
      if self.shared.dead.get() {
        return Err(GrpcError::Closed);
      }
      {
        let queue = self.shared.queue.borrow();
        let total_ok = self.shared.pending_cnt.get() < QUEUE_MAX_CMD_CNT
          && self.shared.pending_bytes.get().saturating_add(size) <= QUEUE_MAX_BYTE_CNT;
        let queued_cnt = queue.queued_li.len() + usize::from(queue.pending_encoded.is_some());
        let queue_ok = queued_cnt < QUEUE_MAX_CMD_CNT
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
      self
        .shared
        .space_waiter_cnt
        .set(self.shared.space_waiter_cnt.get() + 1);
      let _guard = SpaceWaitGuard(&self.shared.space_waiter_cnt);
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
    self.shared.flush_idle.set(false);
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
  let mut waker_li = Vec::new();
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
    {
      let mut table = shared.slab.borrow_mut();
      for (request_id, response) in request_id_li.into_iter().zip(response_li) {
        if let Some(slot) = table.get_mut(ReadyKey::decode(request_id)) {
          slot.complete(Ok(response), &mut waker_li);
        }
      }
    }
    waker_li.drain(..).for_each(Waker::wake);
  }
}

/// Encoded bytes one command adds to a `BatchCommandsRequest` frame.
///
/// `BatchReq::encoded_len` alone misses the repeated-field tag and length that
/// wrap the command and the request identifier. Charging one command field and
/// one worst-case 64-bit identifier field makes the sum an upper bound for the
/// whole frame, including the request id echo the server sends back.
fn request_frame_size_from_len(payload_len: usize) -> Result<usize, GrpcError> {
  let cmd_field = 1usize
    .checked_add(encoded_len_varint(payload_len as u64))
    .and_then(|n| n.checked_add(payload_len))
    .ok_or(GrpcError::Protocol(TXT_BUDGET_EXCEEDED))?;
  let id_field = ID_FIELD_MAX_BYTES;
  let size = GRPC_FRAME_PREFIX_BYTES
    .checked_add(cmd_field)
    .and_then(|n| n.checked_add(id_field))
    .ok_or(GrpcError::Protocol(TXT_BUDGET_EXCEEDED))?;
  if size > QUEUE_MAX_BYTE_CNT {
    return Err(GrpcError::Protocol(TXT_BUDGET_EXCEEDED));
  }
  Ok(size)
}

/// Encodes commands as a gRPC-framed `BatchCommandsRequest`, slicing small
/// uncompressed frames from the reusable shared slab via `split_to_frozen`.
fn encode_frame_iter<'a, I>(
  cmd_iter: I,
  compression: GrpcCompressionCfg,
  slab: &RefCell<LocalBufMut>,
) -> Result<LocalBuf, GrpcError>
where
  I: Iterator<Item = (u64, &'a BatchReq, usize)> + Clone,
{
  let (mut body_len, mut id_bytes) = (0usize, 0usize);
  for (id, _, payload_len) in cmd_iter.clone() {
    body_len = body_len
      .checked_add(1 + encoded_len_varint(payload_len as u64))
      .and_then(|n| n.checked_add(payload_len))
      .ok_or(GrpcError::Protocol(TXT_MSG_TOO_LARGE))?;
    id_bytes = id_bytes
      .checked_add(encoded_len_varint(id))
      .ok_or(GrpcError::Protocol(TXT_MSG_TOO_LARGE))?;
  }
  body_len = body_len
    .checked_add(1 + encoded_len_varint(id_bytes as u64))
    .and_then(|n| n.checked_add(id_bytes))
    .ok_or(GrpcError::Protocol(TXT_MSG_TOO_LARGE))?;
  let total_len = GRPC_FRAME_PREFIX_BYTES
    .checked_add(body_len)
    .ok_or(GrpcError::Protocol(TXT_MSG_TOO_LARGE))?;
  let sent = u32::try_from(body_len).map_err(|_| GrpcError::Protocol(TXT_MSG_TOO_LARGE))?;
  let mut owned = None;
  let mut slab_guard = if total_len <= FRAME_SLAB_CAP {
    let mut buf = slab.borrow_mut();
    buf.clear();
    if buf.remaining_mut() < total_len {
      *buf = LocalBufMut::try_with_shared_cap(FRAME_SLAB_CAP)
        .map_err(|_| GrpcError::Protocol(TXT_MSG_TOO_LARGE))?;
    }
    Some(buf)
  } else {
    None
  };
  let out = match slab_guard.as_deref_mut() {
    Some(buf) => buf,
    None => owned.insert(
      LocalBufMut::try_with_shared_cap(total_len)
        .map_err(|_| GrpcError::Protocol(TXT_MSG_TOO_LARGE))?,
    ),
  };
  out.put_slice(&[0u8; GRPC_FRAME_PREFIX_BYTES]);
  {
    let mut writer = ProstBuf { buf: out };
    for (_, req, payload_len) in cmd_iter.clone() {
      writer.put_u8(TAG_REQUEST_LI);
      encode_varint(payload_len as u64, &mut writer);
      let before = writer.buf.len();
      req.encode_raw(&mut writer);
      if writer.buf.len() - before != payload_len {
        writer.buf.clear();
        return Err(GrpcError::Protocol(TXT_ENCODE_LEN_MISMATCH));
      }
    }
    writer.put_u8(TAG_REQUEST_ID_LI);
    encode_varint(id_bytes as u64, &mut writer);
    for (id, ..) in cmd_iter {
      encode_varint(id, &mut writer);
    }
  }
  if let Some(compressed) = try_gzip_frame(
    &out.as_slice()[GRPC_FRAME_PREFIX_BYTES..],
    body_len,
    compression,
  )? {
    out.clear();
    return Ok(compressed);
  }
  out.as_mut_slice()[1..GRPC_FRAME_PREFIX_BYTES].copy_from_slice(&sent.to_be_bytes());
  match slab_guard {
    Some(mut buf) => Ok(buf.split_to_frozen(total_len)),
    None => owned
      .map(LocalBufMut::freeze)
      .ok_or(GrpcError::Protocol(TXT_MSG_TOO_LARGE)),
  }
}

/// Compresses `payload` with gzip when configured and strictly smaller.
fn try_gzip_frame(
  payload: &[u8],
  body_len: usize,
  compression: GrpcCompressionCfg,
) -> Result<Option<LocalBuf>, GrpcError> {
  let GrpcCompression::Gzip {
    level,
    min_byte_cnt,
  } = compression.outbound
  else {
    return Ok(None);
  };
  if body_len < min_byte_cnt {
    return Ok(None);
  }
  let level = level.clamp(1, HTTP_GZIP_MAX_LEVEL as u8);
  let cfg = GzipCfg::new()
    .with_level(u32::from(level))
    .map_err(|_| GrpcError::Protocol("gzip compression failed"))?;
  let mut compressed = Vec::with_capacity(GRPC_FRAME_PREFIX_BYTES + (body_len / 2).max(256));
  compressed.resize(GRPC_FRAME_PREFIX_BYTES, 0);
  GzipOneShot::new(cfg)
    .compress_into(payload, &mut compressed)
    .map_err(|_| GrpcError::Protocol("gzip compression failed"))?;
  let compressed_len = compressed.len() - GRPC_FRAME_PREFIX_BYTES;
  if compressed_len >= body_len {
    return Ok(None);
  }
  let sent = u32::try_from(compressed_len).map_err(|_| GrpcError::Protocol(TXT_MSG_TOO_LARGE))?;
  compressed[0] = FLAG_COMPRESSED;
  compressed[1..GRPC_FRAME_PREFIX_BYTES].copy_from_slice(&sent.to_be_bytes());
  Ok(Some(LocalBuf::from_vec(compressed)))
}

/// Adapter that lets `prost` encode straight into [`LocalBufMut`].
struct ProstBuf<'a> {
  buf: &'a mut LocalBufMut,
}

// SAFETY: every method either only reports capacity or advances the length
// over bytes the caller already initialized.
unsafe impl BufMut for ProstBuf<'_> {
  #[inline]
  fn put_u8(&mut self, value: u8) {
    self.buf.put_u8(value);
  }
  #[inline]
  fn put_slice(&mut self, src: &[u8]) {
    self.buf.put_slice(src);
  }

  #[inline]
  fn remaining_mut(&self) -> usize {
    self.buf.cap() - self.buf.len()
  }

  #[inline]
  fn chunk_mut(&mut self) -> &mut UninitSlice {
    let len = self.buf.len();
    let cap = self.buf.cap();
    // SAFETY: the buffer is borrowed exclusively for the whole call and the
    // returned slice is only inspected and written within this method.
    let uninit = unsafe { IoBufMut::as_uninit(self.buf) };
    // SAFETY: the pointer starts at the first unwritten byte of the buffer and
    // covers exactly the writable tail, which `advance_mut` later marks
    // initialized.
    unsafe { UninitSlice::from_raw_parts_mut(uninit.as_mut_ptr().cast::<u8>().add(len), cap - len) }
  }

  #[inline]
  unsafe fn advance_mut(&mut self, cnt: usize) {
    let len = self.buf.len() + cnt;
    // SAFETY: the caller wrote every byte in the advanced range, and the
    // length is clamped to the capacity.
    unsafe { self.buf.set_len(len) };
  }
}
