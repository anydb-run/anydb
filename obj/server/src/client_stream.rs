//! Bounded streaming `put_stream` and `get_stream` implementation for [`PeerObjClient`].

use std::{cell::Cell, future::Future, time::Duration};

use anydb_spi_obj::{
  Checksum, ChecksumAlg, ChecksumHasher, DirectBypassReason, DirectTransferProbe, ObjErr, ObjKey,
  ObjMeta, ObjResult, ObjStreamStore, RangeSpec, StreamGetReq, StreamPutInit,
};
use hio_quic_plain::PlainStream;
use hio_rpc::{
  CallBudget, MsgKind, RpcClient, RpcErr, RpcFrame, decode_msg, encode_msg, read_frame, write_frame,
};
use hio_trait::UdpDriver;

use crate::{
  client::{PeerObjClient, RemoteOnly, RemoteTarget},
  conn::{RemoteEndpoint, is_reconnectable_err},
  proto::{
    GetChunkMsg, GetEndMsg, GetStreamInitMsg, M_GET_STREAM, M_PUT_STREAM, MetaMsg,
    OBJ_WIRE_VERSION, PutChunkMsg, PutCommitMsg, PutStreamInitMsg, SVC_OBJ, StreamCreditMsg,
    decode_obj_err,
  },
};

/// Bounded wait for sending a best-effort cancellation frame on timeout or error.
const CANCEL_SEND_TIMEOUT: Duration = Duration::from_millis(10);

pub(crate) fn map_err(err: RpcErr) -> ObjErr {
  match err {
    RpcErr::Canceled => ObjErr::Cancelled,
    RpcErr::Status { code, msg } => decode_obj_err(code, &msg),
    other => ObjErr::Backend(other.to_string().into()),
  }
}

fn map_stream_err<D: UdpDriver + 'static>(
  endpoint: &RemoteEndpoint<D>,
  gen_id: u64,
  err: RpcErr,
) -> ObjErr {
  if is_reconnectable_err(&err) {
    endpoint.invalidate(gen_id);
  }
  map_err(err)
}

async fn read_frame_budget<D: UdpDriver + 'static>(
  stream: &mut PlainStream<D>,
  budget: &CallBudget,
) -> Result<Option<RpcFrame>, RpcErr> {
  if budget.is_expired() {
    return Err(RpcErr::Timeout);
  }
  match hio_exec::timeout_at(budget.deadline(), read_frame(stream)).await {
    Ok(res) => res,
    Err(_) => Err(RpcErr::Timeout),
  }
}

async fn write_frame_budget<D: UdpDriver + 'static>(
  stream: &mut PlainStream<D>,
  frame: &RpcFrame,
  finish: bool,
  budget: &CallBudget,
) -> Result<(), RpcErr> {
  if budget.is_expired() {
    return Err(RpcErr::Timeout);
  }
  match hio_exec::timeout_at(budget.deadline(), write_frame(stream, frame, finish)).await {
    Ok(res) => res,
    Err(_) => Err(RpcErr::Timeout),
  }
}

async fn write_item_budget<D: UdpDriver + 'static, T: icode::Encode>(
  stream: &mut PlainStream<D>,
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

async fn cancel_best_effort<D: UdpDriver + 'static>(
  client: &RpcClient<D>,
  stream: &mut PlainStream<D>,
  method_id: u32,
) {
  let _ = hio_exec::timeout(
    CANCEL_SEND_TIMEOUT,
    client.cancel(stream, SVC_OBJ, method_id),
  )
  .await;
}

async fn cancel_stream_best_effort<D: UdpDriver + 'static>(
  client: &RpcClient<D>,
  method_id: u32,
  stream_id: u64,
) {
  let _ = hio_exec::timeout(
    CANCEL_SEND_TIMEOUT,
    client.cancel_stream(SVC_OBJ, method_id, stream_id),
  )
  .await;
}

async fn reconnect_budget<D: UdpDriver + 'static>(
  endpoint: &RemoteEndpoint<D>,
  budget: &CallBudget,
) -> ObjResult<(u64, RpcClient<D>)> {
  if budget.is_expired() {
    return Err(map_err(RpcErr::Timeout));
  }
  match hio_exec::timeout_at(budget.deadline(), endpoint.reconnect()).await {
    Ok(res) => res,
    Err(_) => Err(map_err(RpcErr::Timeout)),
  }
}

async fn open_stream_once<D: UdpDriver + 'static>(
  endpoint: &RemoteEndpoint<D>,
  budget: &CallBudget,
) -> ObjResult<(u64, RpcClient<D>, PlainStream<D>)> {
  let (gen_id, client) = match endpoint.try_cached() {
    Some(hit) => hit,
    None => reconnect_budget(endpoint, budget).await?,
  };
  match client.open_stream() {
    Ok(stream) => Ok((gen_id, client, stream)),
    Err(err) if is_reconnectable_err(&err) && endpoint.can_reconnect() && !budget.is_expired() => {
      Box::pin(async move {
        endpoint.invalidate(gen_id);
        let (retry_gen, retry_client) = reconnect_budget(endpoint, budget).await?;
        let stream = retry_client
          .open_stream()
          .map_err(|e| map_stream_err(endpoint, retry_gen, e))?;
        Ok((retry_gen, retry_client, stream))
      })
      .await
    }
    Err(err) => Err(map_stream_err(endpoint, gen_id, err)),
  }
}

async fn open_put_stream_and_init<D: UdpDriver + 'static>(
  endpoint: &RemoteEndpoint<D>,
  init_msg: &PutStreamInitMsg,
  budget: CallBudget,
  max_inflight: usize,
) -> ObjResult<(u64, RpcClient<D>, PlainStream<D>, usize)> {
  for attempt in 0..2_u8 {
    let Some(rem_ms) = budget.remaining_ms() else {
      return Err(map_err(RpcErr::Timeout));
    };
    let (gen_id, client, mut stream) = open_stream_once(endpoint, &budget).await?;
    if let Err(err) =
      write_item_budget(&mut stream, M_PUT_STREAM, init_msg, Some(rem_ms), &budget).await
    {
      if matches!(err, RpcErr::Timeout) {
        cancel_best_effort(&client, &mut stream, M_PUT_STREAM).await;
      }
      if attempt == 0
        && is_reconnectable_err(&err)
        && endpoint.can_reconnect()
        && !budget.is_expired()
      {
        endpoint.invalidate(gen_id);
        continue;
      }
      return Err(map_stream_err(endpoint, gen_id, err));
    }
    let first = match read_frame_budget(&mut stream, &budget).await {
      Ok(Some(frame)) => frame,
      Ok(None) => {
        if attempt == 0 && endpoint.can_reconnect() && !budget.is_expired() {
          endpoint.invalidate(gen_id);
          continue;
        }
        endpoint.invalidate(gen_id);
        return Err(ObjErr::Protocol(
          "put_stream closed awaiting initial credit".into(),
        ));
      }
      Err(err) => {
        if matches!(err, RpcErr::Timeout) {
          cancel_best_effort(&client, &mut stream, M_PUT_STREAM).await;
        }
        if attempt == 0
          && is_reconnectable_err(&err)
          && endpoint.can_reconnect()
          && !budget.is_expired()
        {
          endpoint.invalidate(gen_id);
          continue;
        }
        return Err(map_stream_err(endpoint, gen_id, err));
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
    return Ok((gen_id, client, stream, credit));
  }
  Err(ObjErr::Backend(
    "put_stream reconnect attempts exhausted".into(),
  ))
}

async fn open_get_stream_and_init<D: UdpDriver + 'static>(
  endpoint: &RemoteEndpoint<D>,
  init_msg: &GetStreamInitMsg,
  budget: CallBudget,
) -> ObjResult<(u64, RpcClient<D>, PlainStream<D>)> {
  for attempt in 0..2_u8 {
    let Some(rem_ms) = budget.remaining_ms() else {
      return Err(map_err(RpcErr::Timeout));
    };
    let (gen_id, client, mut stream) = open_stream_once(endpoint, &budget).await?;
    if let Err(err) =
      write_item_budget(&mut stream, M_GET_STREAM, init_msg, Some(rem_ms), &budget).await
    {
      if matches!(err, RpcErr::Timeout) {
        cancel_best_effort(&client, &mut stream, M_GET_STREAM).await;
      }
      if attempt == 0
        && is_reconnectable_err(&err)
        && endpoint.can_reconnect()
        && !budget.is_expired()
      {
        endpoint.invalidate(gen_id);
        continue;
      }
      return Err(map_stream_err(endpoint, gen_id, err));
    }
    return Ok((gen_id, client, stream));
  }
  Err(ObjErr::Backend(
    "get_stream reconnect attempts exhausted".into(),
  ))
}

async fn remote_put_stream<D: UdpDriver + 'static, F, Fut>(
  remote: RemoteTarget<'_, D>,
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
    remote.drive_id,
    &init.key,
    &init.cond,
    init.chunk_byte,
    init.max_inflight,
    init.checksum_alg,
  );
  let (gen_id, client, mut stream, mut credit) =
    open_put_stream_and_init(remote.endpoint, &init_msg, budget, init.max_inflight).await?;

  let mut inflight = 0_usize;
  let mut seq = 0_u64;
  let mut total_bytes = 0_u64;
  let mut hasher = ChecksumHasher::new(init.checksum_alg);

  loop {
    while credit == 0 {
      let ctrl = match read_frame_budget(&mut stream, &budget).await {
        Ok(Some(frame)) => frame,
        Ok(None) => {
          remote.endpoint.invalidate(gen_id);
          return Err(ObjErr::Protocol("put_stream closed awaiting credit".into()));
        }
        Err(err) => {
          if matches!(err, RpcErr::Timeout) {
            cancel_best_effort(&client, &mut stream, M_PUT_STREAM).await;
          }
          return Err(map_stream_err(remote.endpoint, gen_id, err));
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
      cancel_best_effort(&client, &mut stream, M_PUT_STREAM).await;
      return Err(map_stream_err(remote.endpoint, gen_id, RpcErr::Timeout));
    }

    match next_chunk().await {
      Ok(Some(data)) => {
        if data.len() > init.chunk_byte {
          cancel_best_effort(&client, &mut stream, M_PUT_STREAM).await;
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
          &mut stream,
          M_PUT_STREAM,
          &PutChunkMsg { seq, data },
          None,
          &budget,
        )
        .await
        {
          if matches!(err, RpcErr::Timeout) {
            cancel_best_effort(&client, &mut stream, M_PUT_STREAM).await;
          }
          return Err(map_stream_err(remote.endpoint, gen_id, err));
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
          &mut stream,
          &RpcFrame::new(MsgKind::StreamEnd, SVC_OBJ, M_PUT_STREAM, payload),
          true,
          &budget,
        )
        .await
        {
          if matches!(err, RpcErr::Timeout) {
            cancel_stream_best_effort(&client, M_PUT_STREAM, stream.id()).await;
          }
          return Err(map_stream_err(remote.endpoint, gen_id, err));
        }
        break;
      }
      Err(err) => {
        cancel_best_effort(&client, &mut stream, M_PUT_STREAM).await;
        return Err(err);
      }
    }
  }

  loop {
    let resp = match read_frame_budget(&mut stream, &budget).await {
      Ok(Some(frame)) => frame,
      Ok(None) => {
        remote.endpoint.invalidate(gen_id);
        return Err(ObjErr::Protocol(
          "put_stream closed awaiting commit ack".into(),
        ));
      }
      Err(err) => {
        if matches!(err, RpcErr::Timeout) {
          cancel_stream_best_effort(&client, M_PUT_STREAM, stream.id()).await;
        }
        return Err(map_stream_err(remote.endpoint, gen_id, err));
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

async fn remote_get_stream<D: UdpDriver + 'static, F, Fut>(
  remote: RemoteTarget<'_, D>,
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
  let init_msg = GetStreamInitMsg {
    drive_id: remote.drive_id,
    key: req.key.as_str().to_owned(),
    has_range,
    off,
    len,
    chunk_byte: req.chunk_byte as u32,
    max_inflight: req.max_inflight as u8,
  };
  let (gen_id, client, mut stream) =
    open_get_stream_and_init(remote.endpoint, &init_msg, budget).await?;

  let credit_batch = (req.max_inflight / 2).max(1);
  let mut expected_seq = 0_u64;
  let mut total_bytes = 0_u64;
  let mut unacked = 0_usize;

  loop {
    let frame = match read_frame_budget(&mut stream, &budget).await {
      Ok(Some(frame)) => frame,
      Ok(None) => {
        remote.endpoint.invalidate(gen_id);
        return Err(ObjErr::Protocol("get_stream closed before end".into()));
      }
      Err(err) => {
        if matches!(err, RpcErr::Timeout) {
          cancel_best_effort(&client, &mut stream, M_GET_STREAM).await;
        }
        return Err(map_stream_err(remote.endpoint, gen_id, err));
      }
    };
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
          cancel_best_effort(&client, &mut stream, M_GET_STREAM).await;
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
          cancel_best_effort(&client, &mut stream, M_GET_STREAM).await;
          return Err(err);
        }
        unacked += 1;
        if unacked >= credit_batch {
          // Server may finish sending all chunks and close its receive half
          // before the final credit grant arrives; keep reading to observe
          // `StreamEnd` or `RespErr`.
          if let Err(err) = write_item_budget(
            &mut stream,
            M_GET_STREAM,
            &StreamCreditMsg {
              grant: unacked as u32,
            },
            None,
            &budget,
          )
          .await
            && !matches!(err, RpcErr::Canceled)
          {
            if matches!(err, RpcErr::Timeout) {
              cancel_best_effort(&client, &mut stream, M_GET_STREAM).await;
            }
            return Err(map_stream_err(remote.endpoint, gen_id, err));
          }
          unacked = 0;
        }
      }
      MsgKind::StreamEnd => {
        let end: GetEndMsg = decode_msg(&frame.payload).map_err(map_err)?;
        if end.total_bytes != total_bytes || end.chunk_cnt != expected_seq {
          return Err(ObjErr::Protocol("get_stream end integrity mismatch".into()));
        }
        return Ok(total_bytes);
      }
      _ => return Err(ObjErr::Protocol("unexpected get_stream frame kind".into())),
    }
  }
}

impl ObjStreamStore for RemoteOnly {
  async fn put_stream<F, Fut>(&self, _init: StreamPutInit, _next_chunk: F) -> ObjResult<ObjMeta>
  where
    F: FnMut() -> Fut,
    Fut: Future<Output = ObjResult<Option<Vec<u8>>>>,
  {
    match *self {}
  }

  async fn get_stream<F, Fut>(&self, _req: StreamGetReq, _on_chunk: F) -> ObjResult<u64>
  where
    F: FnMut(Vec<u8>) -> Fut,
    Fut: Future<Output = ObjResult<()>>,
  {
    match *self {}
  }
}

impl<D: UdpDriver + 'static, S: ObjStreamStore> ObjStreamStore for PeerObjClient<D, S> {
  async fn put_stream<F, Fut>(&self, init: StreamPutInit, next_chunk: F) -> ObjResult<ObjMeta>
  where
    F: FnMut() -> Fut,
    Fut: Future<Output = ObjResult<Option<Vec<u8>>>>,
  {
    init.validate()?;
    match self.target.resolve() {
      Ok(s) => {
        self.short_circuit_cnt.set(self.short_circuit_cnt.get() + 1);
        s.put_stream(init, next_chunk).await
      }
      Err(remote) => {
        remote_put_stream(
          remote,
          &self.remote_rpc_cnt,
          &self.peak_inflight,
          init,
          next_chunk,
        )
        .await
      }
    }
  }

  async fn get_stream<F, Fut>(&self, req: StreamGetReq, on_chunk: F) -> ObjResult<u64>
  where
    F: FnMut(Vec<u8>) -> Fut,
    Fut: Future<Output = ObjResult<()>>,
  {
    req.validate()?;
    match self.target.resolve() {
      Ok(s) => {
        self.short_circuit_cnt.set(self.short_circuit_cnt.get() + 1);
        s.get_stream(req, on_chunk).await
      }
      Err(remote) => remote_get_stream(remote, &self.remote_rpc_cnt, req, on_chunk).await,
    }
  }

  async fn probe_direct_transfer(
    &self,
    key: &ObjKey,
    range: Option<RangeSpec>,
  ) -> ObjResult<DirectTransferProbe> {
    match self.target.resolve() {
      Ok(s) => {
        self.short_circuit_cnt.set(self.short_circuit_cnt.get() + 1);
        s.probe_direct_transfer(key, range).await
      }
      Err(_) => Ok(DirectTransferProbe::StreamTransform {
        reason: DirectBypassReason::Unsupported,
        len: range.map_or(0, |r| u64::from(r.len)),
        checksum: Checksum::new(ChecksumAlg::Crc32c, 0),
      }),
    }
  }
}
