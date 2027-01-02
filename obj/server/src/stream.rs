//! Streaming `put_stream` and `get_stream` server handlers with `drive_id` dispatch.

use std::{
  cell::{Cell, RefCell},
  future::{Future, poll_fn},
  pin::pin,
  rc::Rc,
  task::Poll,
};

use anydb_spi_obj::{
  ChecksumHasher, ObjErr, ObjKey, ObjResult, ObjStore, ObjStreamStore, PinnedSource, RangeSpec,
  StreamGetReq, StreamPutInit,
};
use hio_exec::Deadline;
use hio_rpc::{
  CallCtx, MsgKind, RpcErr, RpcFrame, RpcStream, decode_msg, encode_msg, read_rpc_frame,
  write_rpc_frame,
};

use crate::{
  proto::{
    GetChunkMsg, GetEndMsg, GetStreamInitMsg, M_GET_STREAM, M_PUT_STREAM, MetaMsg, PutChunkMsg,
    PutCommitMsg, PutStreamInitMsg, SVC_OBJ, StreamCreditMsg,
  },
  server::ObjRpcHandler,
};

pub(crate) type StreamCell<St> = Rc<Cell<Option<St>>>;

pub(crate) async fn handle_put_stream<
  St: RpcStream + 'static,
  S: ObjStore + ObjStreamStore + Clone + 'static,
  P: ObjStore + ObjStreamStore + Clone + 'static,
>(
  handler: &ObjRpcHandler<S, P>,
  ctx: &CallCtx,
  first: &RpcFrame,
  stream_cell: &StreamCell<St>,
) -> ObjResult<()>
where
  P::PinnedFile: PinnedSource<Duplicate = <S::PinnedFile as PinnedSource>::Duplicate>,
{
  if first.kind != MsgKind::StreamItem {
    return Err(ObjErr::Protocol(
      "put_stream expects StreamItem init frame".into(),
    ));
  }
  let init_msg: PutStreamInitMsg = decode_msg(&first.payload).map_err(map_rpc_err)?;
  let (store, _) = handler.resolve_slot(init_msg.drive_id)?;
  let init_alg = init_msg.validate_wire()?;
  let key = ObjKey::parse(&init_msg.key)?;
  let cond = init_msg.to_cond()?;
  let init = StreamPutInit {
    key,
    cond,
    chunk_byte: init_msg.chunk_byte as usize,
    max_inflight: init_msg.max_inflight as usize,
    checksum_alg: init_alg,
  };
  init.validate()?;

  let window = init.max_inflight as u32;
  let credit_batch = (window / 2).max(1);
  let mut init_stream = stream_cell
    .take()
    .ok_or_else(|| ObjErr::Protocol("put_stream missing stream handle".into()))?;
  let send_res = write_stream_msg(
    &mut init_stream,
    ctx,
    M_PUT_STREAM,
    &StreamCreditMsg { grant: window },
  )
  .await;
  stream_cell.set(Some(init_stream));
  send_res?;

  let expected_seq = Rc::new(Cell::new(0_u64));
  let total_bytes = Rc::new(Cell::new(0_u64));
  let unacked = Rc::new(Cell::new(0_u32));
  let hasher = Rc::new(RefCell::new(ChecksumHasher::new(init_alg)));
  let chunk_byte = init.chunk_byte;

  let meta = store
    .put_stream(init, || {
      let stream_cell = Rc::clone(stream_cell);
      let expected_seq = Rc::clone(&expected_seq);
      let total_bytes = Rc::clone(&total_bytes);
      let unacked = Rc::clone(&unacked);
      let hasher = Rc::clone(&hasher);
      let ctx = ctx.clone();
      async move {
        ctx.check().map_err(map_rpc_err)?;
        let mut s = stream_cell
          .take()
          .ok_or_else(|| ObjErr::Protocol("put_stream missing stream handle".into()))?;
        let frame = match read_frame_ctx(&mut s, &ctx).await {
          Ok(Some(frame)) => frame,
          Ok(None) => {
            stream_cell.set(Some(s));
            return Err(ObjErr::Protocol("put_stream closed before commit".into()));
          }
          Err(err) => {
            stream_cell.set(Some(s));
            return Err(err);
          }
        };
        let out = match frame.kind {
          MsgKind::Cancel => Err(ObjErr::Cancelled),
          MsgKind::StreamItem => {
            let chunk: PutChunkMsg = match decode_msg(&frame.payload).map_err(map_rpc_err) {
              Ok(c) => c,
              Err(err) => {
                stream_cell.set(Some(s));
                return Err(err);
              }
            };
            let exp = expected_seq.get();
            if chunk.seq != exp {
              stream_cell.set(Some(s));
              return Err(ObjErr::Protocol(
                format!("put_stream seq mismatch: expected {exp}, got {}", chunk.seq).into(),
              ));
            }
            if chunk.data.len() > chunk_byte {
              stream_cell.set(Some(s));
              return Err(ObjErr::InvalidArg(
                format!(
                  "chunk len {} exceeds chunk_byte {chunk_byte}",
                  chunk.data.len()
                )
                .into(),
              ));
            }
            expected_seq.set(exp + 1);
            total_bytes.set(total_bytes.get() + chunk.data.len() as u64);
            hasher.borrow_mut().update(&chunk.data);
            let pending = unacked.get() + 1;
            if pending >= credit_batch {
              let ack_res = write_stream_msg(
                &mut s,
                &ctx,
                M_PUT_STREAM,
                &StreamCreditMsg { grant: pending },
              )
              .await;
              if let Err(err) = ack_res {
                stream_cell.set(Some(s));
                return Err(err);
              }
              unacked.set(0);
            } else {
              unacked.set(pending);
            }
            Ok(Some(chunk.data))
          }
          MsgKind::StreamEnd => {
            let commit: PutCommitMsg = match decode_msg(&frame.payload).map_err(map_rpc_err) {
              Ok(c) => c,
              Err(err) => {
                stream_cell.set(Some(s));
                return Err(err);
              }
            };
            let got_bytes = total_bytes.get();
            let got_cnt = expected_seq.get();
            let got_checksum = hasher.borrow().finalize_clone();
            let res = commit.validate_wire().and_then(|want_checksum| {
              if commit.total_bytes != got_bytes || commit.chunk_cnt != got_cnt {
                return Err(ObjErr::Protocol(
                  "put_stream commit integrity mismatch".into(),
                ));
              }
              got_checksum.verify_match(want_checksum)
            });
            res.map(|()| None)
          }
          _ => Err(ObjErr::Protocol("unexpected put_stream frame kind".into())),
        };
        stream_cell.set(Some(s));
        out
      }
    })
    .await?;

  let payload = encode_msg(&MetaMsg::from_meta(&meta)).map_err(map_rpc_err)?;
  let mut s = stream_cell
    .take()
    .ok_or_else(|| ObjErr::Protocol("put_stream missing stream handle".into()))?;
  let res = write_frame_ctx(
    &mut s,
    ctx,
    &RpcFrame::new(MsgKind::RespOk, SVC_OBJ, M_PUT_STREAM, payload),
    true,
  )
  .await;
  stream_cell.set(Some(s));
  res
}

pub(crate) async fn handle_get_stream<
  St: RpcStream + 'static,
  S: ObjStore + ObjStreamStore + Clone + 'static,
  P: ObjStore + ObjStreamStore + Clone + 'static,
>(
  handler: &ObjRpcHandler<S, P>,
  ctx: &CallCtx,
  first: &RpcFrame,
  stream_cell: &StreamCell<St>,
) -> ObjResult<()>
where
  P::PinnedFile: PinnedSource<Duplicate = <S::PinnedFile as PinnedSource>::Duplicate>,
{
  if first.kind != MsgKind::StreamItem {
    return Err(ObjErr::Protocol(
      "get_stream expects StreamItem init frame".into(),
    ));
  }
  let init_msg: GetStreamInitMsg = decode_msg(&first.payload).map_err(map_rpc_err)?;
  let (store, _) = handler.resolve_slot(init_msg.drive_id)?;
  let key = ObjKey::parse(&init_msg.key)?;
  let range = if init_msg.has_range {
    Some(RangeSpec {
      off: init_msg.off,
      len: init_msg.len,
    })
  } else {
    None
  };
  let req = StreamGetReq {
    key,
    range,
    chunk_byte: init_msg.chunk_byte as usize,
    max_inflight: init_msg.max_inflight as usize,
  };
  req.validate()?;

  let window = req.max_inflight as u32;
  let credit = Rc::new(Cell::new(window));
  let seq = Rc::new(Cell::new(0_u64));

  let total_bytes = store
    .get_stream(req, |chunk| {
      let stream_cell = Rc::clone(stream_cell);
      let credit = Rc::clone(&credit);
      let seq = Rc::clone(&seq);
      let ctx = ctx.clone();
      async move {
        ctx.check().map_err(map_rpc_err)?;
        let mut s = stream_cell
          .take()
          .ok_or_else(|| ObjErr::Protocol("get_stream missing stream handle".into()))?;
        while credit.get() == 0 {
          let frame = match read_frame_ctx(&mut s, &ctx).await {
            Ok(Some(f)) => f,
            Ok(None) => {
              stream_cell.set(Some(s));
              return Err(ObjErr::Protocol("get_stream closed awaiting credit".into()));
            }
            Err(err) => {
              stream_cell.set(Some(s));
              return Err(err);
            }
          };
          match frame.kind {
            MsgKind::Cancel => {
              stream_cell.set(Some(s));
              return Err(ObjErr::Cancelled);
            }
            MsgKind::StreamItem => {
              let msg: StreamCreditMsg = match decode_msg(&frame.payload).map_err(map_rpc_err) {
                Ok(m) => m,
                Err(err) => {
                  stream_cell.set(Some(s));
                  return Err(err);
                }
              };
              if msg.grant == 0 {
                stream_cell.set(Some(s));
                return Err(ObjErr::Protocol("zero credit grant in get_stream".into()));
              }
              credit.set(credit.get().saturating_add(msg.grant).min(window));
            }
            _ => {
              stream_cell.set(Some(s));
              return Err(ObjErr::Protocol(
                "unexpected get_stream control frame".into(),
              ));
            }
          }
        }
        let cur = seq.get();
        let send_res = write_stream_msg(
          &mut s,
          &ctx,
          M_GET_STREAM,
          &GetChunkMsg {
            seq: cur,
            data: chunk,
          },
        )
        .await;
        stream_cell.set(Some(s));
        send_res?;
        seq.set(cur + 1);
        credit.set(credit.get() - 1);
        Ok(())
      }
    })
    .await?;

  let end_payload = encode_msg(&GetEndMsg {
    total_bytes,
    chunk_cnt: seq.get(),
  })
  .map_err(map_rpc_err)?;
  let mut s = stream_cell
    .take()
    .ok_or_else(|| ObjErr::Protocol("get_stream missing stream handle".into()))?;
  let res = write_frame_ctx(
    &mut s,
    ctx,
    &RpcFrame::new(MsgKind::StreamEnd, SVC_OBJ, M_GET_STREAM, end_payload),
    true,
  )
  .await;
  stream_cell.set(Some(s));
  res
}

async fn await_ctx<F, T>(ctx: &CallCtx, fut: F) -> ObjResult<T>
where
  F: Future<Output = Result<T, RpcErr>>,
{
  ctx.check().map_err(map_rpc_err)?;
  let raced = async {
    let mut fut = pin!(fut);
    let mut cancel_fut = pin!(ctx.cancelled());
    poll_fn(|cx| {
      if let Poll::Ready(res) = fut.as_mut().poll(cx) {
        return Poll::Ready(res);
      }
      if cancel_fut.as_mut().poll(cx).is_ready() {
        return Poll::Ready(Err(match ctx.check() {
          Err(err) => err,
          Ok(()) => RpcErr::Canceled,
        }));
      }
      Poll::Pending
    })
    .await
  };
  let rpc_res = match ctx.deadline_ns() {
    Some(deadline_ns) => match hio_exec::timeout_at(Deadline::Ns(deadline_ns), raced).await {
      Ok(res) => res,
      Err(_) => Err(RpcErr::Timeout),
    },
    None => raced.await,
  };
  rpc_res.map_err(map_rpc_err)
}

pub(crate) async fn read_frame_ctx<St: RpcStream + 'static>(
  stream: &mut St,
  ctx: &CallCtx,
) -> ObjResult<Option<RpcFrame>> {
  await_ctx(ctx, read_rpc_frame(stream)).await
}

pub(crate) async fn write_frame_ctx<St: RpcStream + 'static>(
  stream: &mut St,
  ctx: &CallCtx,
  frame: &RpcFrame,
  finish: bool,
) -> ObjResult<()> {
  await_ctx(ctx, write_rpc_frame(stream, frame, finish)).await
}

async fn write_stream_msg<St: RpcStream + 'static, T: icode::Encode>(
  stream: &mut St,
  ctx: &CallCtx,
  method_id: u32,
  msg: &T,
) -> ObjResult<()> {
  let payload = encode_msg(msg).map_err(map_rpc_err)?;
  write_frame_ctx(
    stream,
    ctx,
    &RpcFrame::new(MsgKind::StreamItem, SVC_OBJ, method_id, payload),
    false,
  )
  .await
}

pub(crate) fn map_rpc_err(err: RpcErr) -> ObjErr {
  match err {
    RpcErr::Canceled => ObjErr::Cancelled,
    other => ObjErr::Backend(other.to_string().into()),
  }
}
