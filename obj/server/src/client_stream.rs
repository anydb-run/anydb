//! Bounded streaming `put_stream` and `get_stream` implementation for [`PeerObjClient`].

use std::{cell::Cell, future::Future, time::Duration};

use anydb_spi_obj::{ChecksumHasher, ObjErr, ObjMeta, ObjResult, StreamGetReq, StreamPutInit};
use hio_exec::Deadline;
use hio_rpc::{
  CallBudget, MsgKind, RpcConn, RpcErr, RpcFrame, RpcStream, decode_msg, encode_msg,
  read_rpc_frame, write_rpc_frame,
};
use hio_trait::UdpDriver;

use crate::{
  client::{PeerObjClient, RemoteOnly, RemoteTarget},
  conn::{BulkClient, RemoteEndpoint, is_reconnectable_err},
  proto::{
    GetChunkMsg, GetEndMsg, GetStreamInitMsg, M_GET_STREAM, M_PUT_STREAM, MetaMsg,
    OBJ_WIRE_VERSION, PutChunkMsg, PutCommitMsg, PutStreamInitMsg, SVC_OBJ, StreamCreditMsg,
    decode_obj_err,
  },
};

/// Bounded wait for sending a best-effort cancellation frame on timeout or error.
const CANCEL_SEND_TIMEOUT: Duration = Duration::from_millis(10);

/// Converts a duration to nanoseconds, saturating at `u64::MAX`.
fn duration_ns(dur: Duration) -> u64 {
  u64::try_from(dur.as_nanos()).unwrap_or(u64::MAX)
}

/// Active `BULK`-plane stream bound to one multi-path slot and connection generation.
pub(crate) struct BulkStream<C: RpcConn> {
  pub(crate) gen_id: u64,
  pub(crate) client: BulkClient<C>,
  pub(crate) stream: C::Stream,
  pub(crate) drive_slot: u16,
  pub(crate) path_slot: usize,
}

pub(crate) fn map_err(err: RpcErr) -> ObjErr {
  match err {
    RpcErr::Canceled => ObjErr::Cancelled,
    RpcErr::Status { code, msg } => decode_obj_err(code, &msg),
    RpcErr::Timeout => ObjErr::RpcTransient("rpc timeout"),
    RpcErr::Overloaded => ObjErr::RpcTransient("rpc overloaded"),
    RpcErr::Draining => ObjErr::PeerDraining,
    RpcErr::Closed => ObjErr::RpcTransport("rpc closed".into()),
    RpcErr::Transport(msg) => ObjErr::RpcTransport(msg),
    other => ObjErr::Backend(other.to_string().into()),
  }
}

/// Returns `true` when `err` must drop the peer generation instead of failing over in place.
fn should_invalidate<C: RpcConn + 'static>(client: &BulkClient<C>, err: &RpcErr) -> bool {
  is_reconnectable_err(err) && (client.path_count() <= 1 || !client.has_healthy_bulk_slot())
}

fn map_stream_err<D: UdpDriver + 'static, C: RpcConn + 'static>(
  endpoint: &RemoteEndpoint<D, C>,
  client: &BulkClient<C>,
  gen_id: u64,
  err: RpcErr,
) -> ObjErr {
  if should_invalidate(client, &err) {
    endpoint.invalidate(gen_id);
  }
  map_err(err)
}

fn map_slot_err<D: UdpDriver + 'static, C: RpcConn + 'static>(
  endpoint: &RemoteEndpoint<D, C>,
  bs: &BulkStream<C>,
  err: RpcErr,
) -> ObjErr {
  bs.client.record_stream_failure(bs.path_slot, &err);
  map_stream_err(endpoint, &bs.client, bs.gen_id, err)
}

pub(crate) async fn read_frame_budget<St: RpcStream>(
  stream: &mut St,
  budget: &CallBudget,
) -> Result<Option<RpcFrame>, RpcErr> {
  if budget.is_expired() {
    return Err(RpcErr::Timeout);
  }
  let Some(deadline_ns) = budget.deadline_ns() else {
    return read_rpc_frame(stream).await;
  };
  match hio_exec::timeout_at(Deadline::Ns(deadline_ns), read_rpc_frame(stream)).await {
    Ok(res) => res,
    Err(_) => Err(RpcErr::Timeout),
  }
}

pub(crate) async fn write_frame_budget<St: RpcStream>(
  stream: &mut St,
  frame: &RpcFrame,
  finish: bool,
  budget: &CallBudget,
) -> Result<(), RpcErr> {
  if budget.is_expired() {
    return Err(RpcErr::Timeout);
  }
  let Some(deadline_ns) = budget.deadline_ns() else {
    return write_rpc_frame(stream, frame, finish).await;
  };
  match hio_exec::timeout_at(
    Deadline::Ns(deadline_ns),
    write_rpc_frame(stream, frame, finish),
  )
  .await
  {
    Ok(res) => res,
    Err(_) => Err(RpcErr::Timeout),
  }
}

pub(crate) async fn write_item_budget<St: RpcStream, T: icode::Encode>(
  stream: &mut St,
  method_id: u32,
  msg: &T,
  timeout_ms: Option<u64>,
  budget: &CallBudget,
) -> Result<(), RpcErr> {
  let payload = encode_msg(msg)?;
  write_frame_budget(
    stream,
    &RpcFrame::new(MsgKind::StreamItem, SVC_OBJ, method_id, payload).with_timeout_ms(timeout_ms),
    false,
    budget,
  )
  .await
}

pub(crate) async fn cancel_best_effort<St: RpcStream>(stream: &mut St, method_id: u32) {
  let _ = hio_exec::timeout(
    CANCEL_SEND_TIMEOUT,
    write_rpc_frame(
      stream,
      &RpcFrame::new(MsgKind::Cancel, SVC_OBJ, method_id, Vec::new()),
      true,
    ),
  )
  .await;
}

async fn cancel_stream_best_effort<C: RpcConn + 'static>(
  client: &BulkClient<C>,
  path_slot: usize,
  method_id: u32,
  stream_id: u64,
) {
  let _ = hio_exec::timeout(
    CANCEL_SEND_TIMEOUT,
    client.cancel_stream(path_slot, SVC_OBJ, method_id, stream_id),
  )
  .await;
}

async fn reconnect_budget<D: UdpDriver + 'static, C: RpcConn + 'static>(
  endpoint: &RemoteEndpoint<D, C>,
  budget: &CallBudget,
) -> ObjResult<(u64, BulkClient<C>)> {
  if budget.is_expired() {
    return Err(map_err(RpcErr::Timeout));
  }
  let Some(deadline_ns) = budget.deadline_ns() else {
    return endpoint.reconnect().await;
  };
  match hio_exec::timeout_at(Deadline::Ns(deadline_ns), endpoint.reconnect()).await {
    Ok(res) => res,
    Err(_) => Err(map_err(RpcErr::Timeout)),
  }
}

/// Maximum number of stream-level retry attempts across slots and one generation reconnect.
const MAX_STREAM_ATTEMPTS: u8 = 24;

/// Decision after a stream-level failure.
pub(crate) enum RetryDecision {
  Retry,
  Fail(ObjErr),
}

/// Per-attempt connection and slot context passed to [`StreamRetry::on_failure`].
struct FailureTarget<'a, C: RpcConn> {
  client: &'a BulkClient<C>,
  gen_id: u64,
  slot: Option<usize>,
}

/// Slot exclusion and generation reconnect state shared across one stream operation.
pub(crate) struct StreamRetry {
  excluded_mask: u16,
  gen_reconnected: bool,
  attempts: u8,
}

impl StreamRetry {
  pub(crate) const fn new() -> Self {
    Self {
      excluded_mask: 0,
      gen_reconnected: false,
      attempts: 0,
    }
  }

  pub(crate) const fn excluded_mask(&self) -> u16 {
    self.excluded_mask
  }

  fn exclude(&mut self, slot: usize) {
    if slot < 16 {
      self.excluded_mask |= 1_u16 << slot;
    }
  }

  fn on_failure<D: UdpDriver + 'static, C: RpcConn + 'static>(
    &mut self,
    endpoint: &RemoteEndpoint<D, C>,
    target: FailureTarget<'_, C>,
    err: RpcErr,
    budget: &CallBudget,
  ) -> RetryDecision {
    if !is_reconnectable_err(&err) || budget.is_expired() || self.attempts >= MAX_STREAM_ATTEMPTS {
      return RetryDecision::Fail(map_stream_err(endpoint, target.client, target.gen_id, err));
    }
    if should_invalidate(target.client, &err) {
      endpoint.invalidate(target.gen_id);
      if endpoint.can_reconnect() && !self.gen_reconnected {
        self.gen_reconnected = true;
        self.excluded_mask = 0;
        self.attempts += 1;
        return RetryDecision::Retry;
      }
      return RetryDecision::Fail(map_err(err));
    }
    if let Some(idx) = target.slot {
      self.exclude(idx);
    }
    if target.client.has_untried_bulk_slot(self.excluded_mask) {
      self.attempts += 1;
      RetryDecision::Retry
    } else {
      RetryDecision::Fail(map_stream_err(endpoint, target.client, target.gen_id, err))
    }
  }

  pub(crate) fn on_stream_failure<D: UdpDriver + 'static, C: RpcConn + 'static>(
    &mut self,
    endpoint: &RemoteEndpoint<D, C>,
    bs: &BulkStream<C>,
    err: RpcErr,
    budget: &CallBudget,
  ) -> RetryDecision {
    bs.client.record_stream_failure(bs.path_slot, &err);
    self.on_failure(
      endpoint,
      FailureTarget {
        client: &bs.client,
        gen_id: bs.gen_id,
        slot: Some(bs.path_slot),
      },
      err,
      budget,
    )
  }
}

/// Bounds a single-slot stream open/init attempt when untried healthy `BULK` slots remain.
pub(crate) fn attempt_budget_for<C: RpcConn + 'static>(
  budget: &CallBudget,
  client: &BulkClient<C>,
  excluded_mask: u16,
) -> CallBudget {
  let untried = client.untried_bulk_slot_count(excluded_mask);
  if untried <= 1 {
    return *budget;
  }
  let Some(rem) = budget.remaining() else {
    return *budget;
  };
  let share = rem / (untried as u32).max(2);
  let cap = share.max(Duration::from_millis(10).min(rem));
  let Some(deadline_ns) = budget.deadline_ns() else {
    return *budget;
  };
  let cap_back_ns = duration_ns(rem.saturating_sub(cap));
  CallBudget::from_deadline_ns(deadline_ns.saturating_sub(cap_back_ns))
}

pub(crate) async fn open_stream_once<D: UdpDriver + 'static, C: RpcConn + 'static>(
  endpoint: &RemoteEndpoint<D, C>,
  budget: &CallBudget,
  retry: &mut StreamRetry,
) -> ObjResult<BulkStream<C>> {
  loop {
    if budget.is_expired() {
      return Err(map_err(RpcErr::Timeout));
    }
    let (gen_id, client) = match endpoint.try_cached() {
      Some(hit) => hit,
      None => reconnect_budget(endpoint, budget).await?,
    };
    let drive_slot = endpoint.slot(gen_id)?;
    match client.open_stream_excluding(retry.excluded_mask) {
      Ok((path_slot, stream)) => {
        return Ok(BulkStream {
          gen_id,
          client,
          stream,
          drive_slot,
          path_slot,
        });
      }
      Err((slot, err)) => {
        let target = FailureTarget {
          client: &client,
          gen_id,
          slot,
        };
        match retry.on_failure(endpoint, target, err, budget) {
          RetryDecision::Retry => {}
          RetryDecision::Fail(obj_err) => return Err(obj_err),
        }
      }
    }
  }
}

async fn open_put_stream_and_init<D: UdpDriver + 'static, C: RpcConn + 'static>(
  endpoint: &RemoteEndpoint<D, C>,
  mut init_msg: PutStreamInitMsg,
  budget: CallBudget,
  max_inflight: usize,
) -> ObjResult<(BulkStream<C>, usize)> {
  let mut retry = StreamRetry::new();
  loop {
    let mut bs = open_stream_once(endpoint, &budget, &mut retry).await?;
    let attempt_budget = attempt_budget_for(&budget, &bs.client, retry.excluded_mask);
    init_msg.drive_id = bs.drive_slot;
    let Some(rem_ms) = attempt_budget.remaining_ms() else {
      return Err(map_err(RpcErr::Timeout));
    };
    if let Err(err) = write_item_budget(
      &mut bs.stream,
      M_PUT_STREAM,
      &init_msg,
      Some(rem_ms),
      &attempt_budget,
    )
    .await
    {
      if matches!(err, RpcErr::Timeout) {
        cancel_best_effort(&mut bs.stream, M_PUT_STREAM).await;
      }
      match retry.on_stream_failure(endpoint, &bs, err, &budget) {
        RetryDecision::Retry => continue,
        RetryDecision::Fail(obj_err) => return Err(obj_err),
      }
    }
    let first = match read_frame_budget(&mut bs.stream, &attempt_budget).await {
      Ok(Some(frame)) => frame,
      Ok(None) => match retry.on_stream_failure(endpoint, &bs, RpcErr::Closed, &budget) {
        RetryDecision::Retry => continue,
        RetryDecision::Fail(_) => {
          return Err(ObjErr::Protocol(
            "put_stream closed awaiting initial credit".into(),
          ));
        }
      },
      Err(err) => {
        if matches!(err, RpcErr::Timeout) {
          cancel_best_effort(&mut bs.stream, M_PUT_STREAM).await;
        }
        match retry.on_stream_failure(endpoint, &bs, err, &budget) {
          RetryDecision::Retry => continue,
          RetryDecision::Fail(obj_err) => return Err(obj_err),
        }
      }
    };
    let credit = match first.kind {
      MsgKind::RespErr => {
        return Err(decode_obj_err(
          first.err_code,
          &String::from_utf8_lossy(&first.payload),
        ));
      }
      MsgKind::StreamItem => {
        let msg: StreamCreditMsg = decode_msg(&first.payload).map_err(map_err)?;
        let granted = (msg.grant as usize).min(max_inflight);
        if granted == 0 {
          return Err(ObjErr::Protocol("zero initial credit in put_stream".into()));
        }
        granted
      }
      _ => {
        return Err(ObjErr::Protocol(
          "unexpected put_stream init response".into(),
        ));
      }
    };
    return Ok((bs, credit));
  }
}

async fn open_get_stream_and_init<D: UdpDriver + 'static, C: RpcConn + 'static>(
  endpoint: &RemoteEndpoint<D, C>,
  mut init_msg: GetStreamInitMsg,
  budget: CallBudget,
  retry: &mut StreamRetry,
) -> ObjResult<(BulkStream<C>, CallBudget)> {
  loop {
    let mut bs = open_stream_once(endpoint, &budget, retry).await?;
    let attempt_budget = attempt_budget_for(&budget, &bs.client, retry.excluded_mask);
    init_msg.drive_id = bs.drive_slot;
    let Some(rem_ms) = attempt_budget.remaining_ms() else {
      return Err(map_err(RpcErr::Timeout));
    };
    if let Err(err) = write_item_budget(
      &mut bs.stream,
      M_GET_STREAM,
      &init_msg,
      Some(rem_ms),
      &attempt_budget,
    )
    .await
    {
      if matches!(err, RpcErr::Timeout) {
        cancel_best_effort(&mut bs.stream, M_GET_STREAM).await;
      }
      match retry.on_stream_failure(endpoint, &bs, err, &budget) {
        RetryDecision::Retry => continue,
        RetryDecision::Fail(obj_err) => return Err(obj_err),
      }
    }
    return Ok((bs, attempt_budget));
  }
}

async fn remote_put_stream<D: UdpDriver + 'static, C: RpcConn + 'static, F, Fut>(
  remote: RemoteTarget<'_, D, C>,
  remote_rpc_cnt: &Cell<u64>,
  peak_inflight: &Cell<usize>,
  init: StreamPutInit,
  mut next_chunk: F,
) -> ObjResult<ObjMeta>
where
  F: FnMut() -> Fut,
  Fut: Future<Output = ObjResult<Option<Vec<u8>>>>,
{
  remote_rpc_cnt.set(remote_rpc_cnt.get() + 1);
  let budget = CallBudget::from_timeout(remote.timeout);
  if budget.is_expired() {
    return Err(map_err(RpcErr::Timeout));
  }
  let init_msg = PutStreamInitMsg::from_drive_args(
    0,
    &init.key,
    &init.cond,
    init.chunk_byte,
    init.max_inflight,
    init.checksum_alg,
  );
  let (mut bs, mut credit) =
    open_put_stream_and_init(remote.endpoint, init_msg, budget, init.max_inflight).await?;

  let mut inflight = 0_usize;
  let mut seq = 0_u64;
  let mut total_bytes = 0_u64;
  let mut hasher = ChecksumHasher::new(init.checksum_alg);

  loop {
    while credit == 0 {
      let ctrl = match read_frame_budget(&mut bs.stream, &budget).await {
        Ok(Some(frame)) => frame,
        Ok(None) => {
          bs.client
            .record_stream_failure(bs.path_slot, &RpcErr::Closed);
          if should_invalidate(&bs.client, &RpcErr::Closed) {
            remote.endpoint.invalidate(bs.gen_id);
          }
          return Err(ObjErr::Protocol("put_stream closed awaiting credit".into()));
        }
        Err(err) => {
          if matches!(err, RpcErr::Timeout) {
            cancel_best_effort(&mut bs.stream, M_PUT_STREAM).await;
          }
          return Err(map_slot_err(remote.endpoint, &bs, err));
        }
      };
      match ctrl.kind {
        MsgKind::RespErr => {
          return Err(decode_obj_err(
            ctrl.err_code,
            &String::from_utf8_lossy(&ctrl.payload),
          ));
        }
        MsgKind::StreamItem => {
          let msg: StreamCreditMsg = decode_msg(&ctrl.payload).map_err(map_err)?;
          if msg.grant == 0 {
            return Err(ObjErr::Protocol("zero credit grant in put_stream".into()));
          }
          let g = msg.grant as usize;
          inflight = inflight.saturating_sub(g);
          credit = (credit + g).min(init.max_inflight);
        }
        _ => {
          return Err(ObjErr::Protocol(
            "unexpected put_stream control frame".into(),
          ));
        }
      }
    }

    if budget.is_expired() {
      cancel_best_effort(&mut bs.stream, M_PUT_STREAM).await;
      return Err(map_slot_err(remote.endpoint, &bs, RpcErr::Timeout));
    }

    match next_chunk().await {
      Ok(Some(data)) => {
        if data.len() > init.chunk_byte {
          cancel_best_effort(&mut bs.stream, M_PUT_STREAM).await;
          return Err(ObjErr::InvalidArg(
            format!(
              "chunk len {} exceeds chunk_byte {}",
              data.len(),
              init.chunk_byte
            )
            .into(),
          ));
        }
        total_bytes += data.len() as u64;
        hasher.update(&data);
        if let Err(err) = write_item_budget(
          &mut bs.stream,
          M_PUT_STREAM,
          &PutChunkMsg { seq, data },
          None,
          &budget,
        )
        .await
        {
          if matches!(err, RpcErr::Timeout) {
            cancel_best_effort(&mut bs.stream, M_PUT_STREAM).await;
          }
          return Err(map_slot_err(remote.endpoint, &bs, err));
        }
        seq += 1;
        credit -= 1;
        inflight += 1;
        if inflight > peak_inflight.get() {
          peak_inflight.set(inflight);
        }
      }
      Ok(None) => {
        let digest = hasher.finalize();
        let commit = PutCommitMsg {
          wire_ver: OBJ_WIRE_VERSION,
          total_bytes,
          chunk_cnt: seq,
          checksum_alg: digest.alg.tag(),
          checksum_val: digest.value,
        };
        let payload = encode_msg(&commit).map_err(map_err)?;
        if let Err(err) = write_frame_budget(
          &mut bs.stream,
          &RpcFrame::new(MsgKind::StreamEnd, SVC_OBJ, M_PUT_STREAM, payload),
          true,
          &budget,
        )
        .await
        {
          if matches!(err, RpcErr::Timeout) {
            cancel_stream_best_effort(&bs.client, bs.path_slot, M_PUT_STREAM, bs.stream.id()).await;
          }
          return Err(map_slot_err(remote.endpoint, &bs, err));
        }
        break;
      }
      Err(err) => {
        cancel_best_effort(&mut bs.stream, M_PUT_STREAM).await;
        return Err(err);
      }
    }
  }

  loop {
    let resp = match read_frame_budget(&mut bs.stream, &budget).await {
      Ok(Some(frame)) => frame,
      Ok(None) => {
        bs.client
          .record_stream_failure(bs.path_slot, &RpcErr::Closed);
        if should_invalidate(&bs.client, &RpcErr::Closed) {
          remote.endpoint.invalidate(bs.gen_id);
        }
        return Err(ObjErr::Protocol(
          "put_stream closed awaiting commit ack".into(),
        ));
      }
      Err(err) => {
        if matches!(err, RpcErr::Timeout) {
          cancel_stream_best_effort(&bs.client, bs.path_slot, M_PUT_STREAM, bs.stream.id()).await;
        }
        return Err(map_slot_err(remote.endpoint, &bs, err));
      }
    };
    match resp.kind {
      MsgKind::StreamItem => {
        // Drain credit frames already in flight before the final commit response.
        let msg: StreamCreditMsg = decode_msg(&resp.payload).map_err(map_err)?;
        if msg.grant == 0 {
          return Err(ObjErr::Protocol("zero credit grant in put_stream".into()));
        }
        inflight = inflight.saturating_sub(msg.grant as usize);
      }
      MsgKind::RespOk => {
        let meta: MetaMsg = decode_msg(&resp.payload).map_err(map_err)?;
        bs.client.record_stream_success(bs.path_slot);
        return meta.into_meta();
      }
      MsgKind::RespErr => {
        return Err(decode_obj_err(
          resp.err_code,
          &String::from_utf8_lossy(&resp.payload),
        ));
      }
      _ => {
        return Err(ObjErr::Protocol(
          "unexpected put_stream commit response".into(),
        ));
      }
    }
  }
}

async fn remote_get_stream<D: UdpDriver + 'static, C: RpcConn + 'static, F, Fut>(
  remote: RemoteTarget<'_, D, C>,
  remote_rpc_cnt: &Cell<u64>,
  req: StreamGetReq,
  mut on_chunk: F,
) -> ObjResult<u64>
where
  F: FnMut(Vec<u8>) -> Fut,
  Fut: Future<Output = ObjResult<()>>,
{
  remote_rpc_cnt.set(remote_rpc_cnt.get() + 1);
  let budget = CallBudget::from_timeout(remote.timeout);
  if budget.is_expired() {
    return Err(map_err(RpcErr::Timeout));
  }
  let (has_range, off, len) = match req.range {
    Some(r) => (true, r.off, r.len),
    None => (false, 0, 0),
  };
  let credit_batch = (req.max_inflight / 2).max(1);
  let mut retry = StreamRetry::new();
  let (mut bs, mut frame) = loop {
    let init_msg = GetStreamInitMsg {
      drive_id: 0,
      key: req.key.as_str().to_owned(),
      has_range,
      off,
      len,
      chunk_byte: req.chunk_byte as u32,
      max_inflight: req.max_inflight as u8,
    };
    let (mut bs, attempt_budget) =
      open_get_stream_and_init(remote.endpoint, init_msg, budget, &mut retry).await?;
    match read_frame_budget(&mut bs.stream, &attempt_budget).await {
      Ok(Some(frame)) => break (bs, frame),
      Ok(None) => {
        if matches!(
          retry.on_stream_failure(remote.endpoint, &bs, RpcErr::Closed, &budget),
          RetryDecision::Fail(_)
        ) {
          return Err(ObjErr::Protocol("get_stream closed before end".into()));
        }
      }
      Err(err) => {
        if matches!(err, RpcErr::Timeout) {
          cancel_best_effort(&mut bs.stream, M_GET_STREAM).await;
        }
        match retry.on_stream_failure(remote.endpoint, &bs, err, &budget) {
          RetryDecision::Retry => {}
          RetryDecision::Fail(obj_err) => return Err(obj_err),
        }
      }
    }
  };

  let mut expected_seq = 0_u64;
  let mut total_bytes = 0_u64;
  let mut unacked = 0_usize;

  loop {
    match frame.kind {
      MsgKind::RespErr => {
        return Err(decode_obj_err(
          frame.err_code,
          &String::from_utf8_lossy(&frame.payload),
        ));
      }
      MsgKind::StreamItem => {
        let msg: GetChunkMsg = decode_msg(&frame.payload).map_err(map_err)?;
        if msg.seq != expected_seq {
          cancel_best_effort(&mut bs.stream, M_GET_STREAM).await;
          return Err(ObjErr::Protocol(
            format!(
              "get_stream seq mismatch: expected {expected_seq}, got {}",
              msg.seq
            )
            .into(),
          ));
        }
        expected_seq += 1;
        total_bytes += msg.data.len() as u64;
        if let Err(err) = on_chunk(msg.data).await {
          cancel_best_effort(&mut bs.stream, M_GET_STREAM).await;
          return Err(err);
        }
        unacked += 1;
        if unacked >= credit_batch {
          // Server may finish sending all chunks and close its receive half
          // before the final credit grant arrives; keep reading to observe
          // `StreamEnd` or `RespErr`.
          if let Err(err) = write_item_budget(
            &mut bs.stream,
            M_GET_STREAM,
            &StreamCreditMsg {
              grant: unacked as u32,
            },
            None,
            &budget,
          )
          .await
            && !matches!(err, RpcErr::Canceled | RpcErr::Closed)
          {
            if matches!(err, RpcErr::Timeout) {
              cancel_best_effort(&mut bs.stream, M_GET_STREAM).await;
            }
            return Err(map_slot_err(remote.endpoint, &bs, err));
          }
          unacked = 0;
        }
      }
      MsgKind::StreamEnd => {
        let end: GetEndMsg = decode_msg(&frame.payload).map_err(map_err)?;
        if end.total_bytes != total_bytes || end.chunk_cnt != expected_seq {
          return Err(ObjErr::Protocol("get_stream end integrity mismatch".into()));
        }
        bs.client.record_stream_success(bs.path_slot);
        return Ok(total_bytes);
      }
      _ => return Err(ObjErr::Protocol("unexpected get_stream frame kind".into())),
    }
    frame = match read_frame_budget(&mut bs.stream, &budget).await {
      Ok(Some(next)) => next,
      Ok(None) => {
        bs.client
          .record_stream_failure(bs.path_slot, &RpcErr::Closed);
        if should_invalidate(&bs.client, &RpcErr::Closed) {
          remote.endpoint.invalidate(bs.gen_id);
        }
        return Err(ObjErr::Protocol("get_stream closed before end".into()));
      }
      Err(err) => {
        if matches!(err, RpcErr::Timeout) {
          cancel_best_effort(&mut bs.stream, M_GET_STREAM).await;
        }
        return Err(map_slot_err(remote.endpoint, &bs, err));
      }
    };
  }
}

mod extra;
