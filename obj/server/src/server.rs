//! `hio_rpc` server adapter exposing local object storage over unary and streaming RPCs.

use std::cell::{Cell, RefCell};
use std::rc::Rc;

use anydb_obj_api::{
  Epoch, ListCursor, ListPageReq, MAX_SMALL_OBJ_BYTE, ObjErr, ObjKey, ObjListPaginated, ObjResult,
  ObjStore, ObjStreamStore, RangeSpec, StreamGetReq, StreamPutInit,
};
use crc32fast::Hasher as Crc32;
use hio_quic_plain::{PlainEndpoint, PlainStream};
use hio_rpc::{
  MsgKind, RpcErr, RpcFrame, RpcHandler, RpcResult, RpcServer, decode_msg, encode_msg, read_frame,
  send_err, write_frame,
};
use hio_trait::UdpDriver;

use crate::proto::{
  BytesResp, DeleteResp, FenceReq, FenceResp, GetChunkMsg, GetEndMsg, GetStreamInitMsg, KeyReq,
  ListPageReqMsg, ListPageRespMsg, ListReq, ListResp, M_DELETE, M_FENCE_EPOCH, M_GET,
  M_GET_STREAM, M_HEAD, M_LIST_PAGE, M_LIST_PREFIX, M_PUT, M_PUT_STREAM, M_RANGE_READ, MetaMsg,
  PutChunkMsg, PutCommitMsg, PutReq, PutStreamInitMsg, RangeReq, SVC_OBJ, StreamCreditMsg,
  encode_obj_err,
};

/// `hio_rpc` handler dispatching object-storage calls to a local store.
#[derive(Clone)]
pub struct ObjRpcHandler<S> {
  store: S,
}

impl<S: ObjStore + ObjListPaginated + ObjStreamStore + Clone + 'static> ObjRpcHandler<S> {
  /// Wraps a local object storage backend.
  pub fn new(store: S) -> Self {
    Self { store }
  }
}

impl<D: UdpDriver + 'static, S: ObjStore + ObjListPaginated + ObjStreamStore + Clone + 'static>
  RpcHandler<D> for ObjRpcHandler<S>
{
  async fn handle(&self, first: RpcFrame, mut stream: PlainStream<D>) -> RpcResult<()> {
    if first.service_id != SVC_OBJ {
      return send_err(
        &mut stream,
        first.service_id,
        first.method_id,
        404,
        "unknown service",
      )
      .await;
    }
    match first.method_id {
      M_PUT_STREAM => {
        let cell = Rc::new(Cell::new(Some(stream)));
        if let Err(err) = handle_put_stream(&self.store, &first, &cell).await
          && let Some(mut s) = cell.take()
        {
          let (code, msg) = encode_obj_err(&err);
          let _ = send_err(&mut s, SVC_OBJ, M_PUT_STREAM, code, &msg).await;
        }
        return Ok(());
      }
      M_GET_STREAM => {
        let cell = Rc::new(Cell::new(Some(stream)));
        if let Err(err) = handle_get_stream(&self.store, &first, &cell).await
          && let Some(mut s) = cell.take()
        {
          let (code, msg) = encode_obj_err(&err);
          let _ = send_err(&mut s, SVC_OBJ, M_GET_STREAM, code, &msg).await;
        }
        return Ok(());
      }
      _ => {}
    }

    let res = dispatch_unary(&self.store, first.method_id, &first.payload).await;
    match res {
      Ok(payload) => {
        write_frame(
          &mut stream,
          &RpcFrame {
            kind: MsgKind::RespOk,
            service_id: SVC_OBJ,
            method_id: first.method_id,
            err_code: 0,
            deadline_ms: None,
            hlc_ms: None,
            payload,
          },
          true,
        )
        .await
      }
      Err(err) => {
        let (code, msg) = encode_obj_err(&err);
        send_err(&mut stream, SVC_OBJ, first.method_id, code, &msg).await
      }
    }
  }
}

async fn dispatch_unary<S: ObjStore + ObjListPaginated>(
  store: &S,
  method_id: u32,
  payload: &[u8],
) -> Result<Vec<u8>, ObjErr> {
  match method_id {
    M_PUT => {
      let req: PutReq = decode_msg(payload).map_err(map_rpc_err)?;
      if req.data.len() > MAX_SMALL_OBJ_BYTE {
        return Err(ObjErr::PayloadTooLarge {
          limit: MAX_SMALL_OBJ_BYTE,
          actual: req.data.len(),
        });
      }
      let key = ObjKey::parse(&req.key)?;
      let mode = req.to_mode()?;
      let meta = store.put(&key, &req.data, mode).await?;
      encode_msg(&MetaMsg::from_meta(&meta)).map_err(map_rpc_err)
    }
    M_GET => {
      let req: KeyReq = decode_msg(payload).map_err(map_rpc_err)?;
      let key = ObjKey::parse(&req.key)?;
      let data = store.get(&key).await?;
      encode_msg(&BytesResp { data }).map_err(map_rpc_err)
    }
    M_RANGE_READ => {
      let req: RangeReq = decode_msg(payload).map_err(map_rpc_err)?;
      let key = ObjKey::parse(&req.key)?;
      let data = store
        .range_read(
          &key,
          RangeSpec {
            off: req.off,
            len: req.len,
          },
        )
        .await?;
      encode_msg(&BytesResp { data }).map_err(map_rpc_err)
    }
    M_HEAD => {
      let req: KeyReq = decode_msg(payload).map_err(map_rpc_err)?;
      let key = ObjKey::parse(&req.key)?;
      let meta = store.head(&key).await?;
      encode_msg(&MetaMsg::from_meta(&meta)).map_err(map_rpc_err)
    }
    M_DELETE => {
      let req: KeyReq = decode_msg(payload).map_err(map_rpc_err)?;
      let key = ObjKey::parse(&req.key)?;
      let deleted = store.delete(&key).await?;
      encode_msg(&DeleteResp { deleted }).map_err(map_rpc_err)
    }
    M_LIST_PREFIX => {
      let req: ListReq = decode_msg(payload).map_err(map_rpc_err)?;
      let meta_li = store.list_prefix(&req.prefix, req.limit as usize).await?;
      let item_li = meta_li.iter().map(MetaMsg::from_meta).collect();
      encode_msg(&ListResp { item_li }).map_err(map_rpc_err)
    }
    M_LIST_PAGE => {
      let req: ListPageReqMsg = decode_msg(payload).map_err(map_rpc_err)?;
      let page = store
        .list_page(&ListPageReq {
          prefix: req.prefix.into(),
          start_after: req.start_after.map(ListCursor::new),
          limit: req.limit as usize,
        })
        .await?;
      let item_li = page.item_li.iter().map(MetaMsg::from_meta).collect();
      encode_msg(&ListPageRespMsg {
        item_li,
        next_cursor: page.next_cursor.map(|c| c.as_str().to_owned()),
        truncated: page.truncated,
      })
      .map_err(map_rpc_err)
    }
    M_FENCE_EPOCH => {
      let req: FenceReq = decode_msg(payload).map_err(map_rpc_err)?;
      let epoch = store.fence_epoch(&req.scope, Epoch(req.epoch)).await?;
      encode_msg(&FenceResp { epoch: epoch.0 }).map_err(map_rpc_err)
    }
    _ => Err(ObjErr::Protocol(
      format!("unknown obj method {method_id}").into(),
    )),
  }
}

type StreamCell<D> = Rc<Cell<Option<PlainStream<D>>>>;

async fn handle_put_stream<D: UdpDriver + 'static, S: ObjStreamStore>(
  store: &S,
  first: &RpcFrame,
  stream_cell: &StreamCell<D>,
) -> ObjResult<()> {
  if first.kind != MsgKind::StreamItem {
    return Err(ObjErr::Protocol(
      "put_stream expects StreamItem init frame".into(),
    ));
  }
  let init_msg: PutStreamInitMsg = decode_msg(&first.payload).map_err(map_rpc_err)?;
  let key = ObjKey::parse(&init_msg.key)?;
  let mode = init_msg.to_mode()?;
  let init = StreamPutInit {
    key,
    mode,
    chunk_byte: init_msg.chunk_byte as usize,
    max_inflight: init_msg.max_inflight as usize,
  };
  init.validate()?;

  let window = init.max_inflight as u32;
  let credit_batch = (window / 2).max(1);
  let mut init_stream = stream_cell
    .take()
    .ok_or_else(|| ObjErr::Protocol("put_stream missing stream handle".into()))?;
  let send_res = write_stream_msg(
    &mut init_stream,
    M_PUT_STREAM,
    &StreamCreditMsg { grant: window },
  )
  .await;
  stream_cell.set(Some(init_stream));
  send_res?;

  let expected_seq = Rc::new(Cell::new(0_u64));
  let total_bytes = Rc::new(Cell::new(0_u64));
  let unacked = Rc::new(Cell::new(0_u32));
  let hasher = Rc::new(RefCell::new(Crc32::new()));
  let chunk_byte = init.chunk_byte;

  let meta = store
    .put_stream(init, || {
      let stream_cell = Rc::clone(stream_cell);
      let expected_seq = Rc::clone(&expected_seq);
      let total_bytes = Rc::clone(&total_bytes);
      let unacked = Rc::clone(&unacked);
      let hasher = Rc::clone(&hasher);
      async move {
        let mut s = stream_cell
          .take()
          .ok_or_else(|| ObjErr::Protocol("put_stream missing stream handle".into()))?;
        let read_res = read_frame(&mut s).await.map_err(map_rpc_err);
        let frame = match read_res {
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
              let ack_res =
                write_stream_msg(&mut s, M_PUT_STREAM, &StreamCreditMsg { grant: pending }).await;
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
            let got_crc = hasher.borrow().clone().finalize();
            if commit.total_bytes != got_bytes
              || commit.chunk_cnt != got_cnt
              || commit.crc32c != got_crc
            {
              Err(ObjErr::Protocol(
                "put_stream commit integrity mismatch".into(),
              ))
            } else {
              Ok(None)
            }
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
  let res = write_frame(
    &mut s,
    &RpcFrame {
      kind: MsgKind::RespOk,
      service_id: SVC_OBJ,
      method_id: M_PUT_STREAM,
      err_code: 0,
      deadline_ms: None,
      hlc_ms: None,
      payload,
    },
    true,
  )
  .await
  .map_err(map_rpc_err);
  stream_cell.set(Some(s));
  res
}

async fn handle_get_stream<D: UdpDriver + 'static, S: ObjStreamStore>(
  store: &S,
  first: &RpcFrame,
  stream_cell: &StreamCell<D>,
) -> ObjResult<()> {
  if first.kind != MsgKind::StreamItem {
    return Err(ObjErr::Protocol(
      "get_stream expects StreamItem init frame".into(),
    ));
  }
  let init_msg: GetStreamInitMsg = decode_msg(&first.payload).map_err(map_rpc_err)?;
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
      async move {
        let mut s = stream_cell
          .take()
          .ok_or_else(|| ObjErr::Protocol("get_stream missing stream handle".into()))?;
        while credit.get() == 0 {
          let read_res = read_frame(&mut s).await.map_err(map_rpc_err);
          let frame = match read_res {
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
  let res = write_frame(
    &mut s,
    &RpcFrame {
      kind: MsgKind::StreamEnd,
      service_id: SVC_OBJ,
      method_id: M_GET_STREAM,
      err_code: 0,
      deadline_ms: None,
      hlc_ms: None,
      payload: end_payload,
    },
    true,
  )
  .await
  .map_err(map_rpc_err);
  stream_cell.set(Some(s));
  res
}

async fn write_stream_msg<D: UdpDriver + 'static, T: icode::Encode>(
  stream: &mut PlainStream<D>,
  method_id: u32,
  msg: &T,
) -> ObjResult<()> {
  let payload = encode_msg(msg).map_err(map_rpc_err)?;
  write_frame(
    stream,
    &RpcFrame {
      kind: MsgKind::StreamItem,
      service_id: SVC_OBJ,
      method_id,
      err_code: 0,
      deadline_ms: None,
      hlc_ms: None,
      payload,
    },
    false,
  )
  .await
  .map_err(map_rpc_err)
}

fn map_rpc_err(err: RpcErr) -> ObjErr {
  ObjErr::Backend(err.to_string().into())
}

/// Convenience wrapper running [`ObjRpcHandler`] on a [`PlainEndpoint`].
pub struct ObjRpcServer<D: UdpDriver, S> {
  server: RpcServer<D>,
  handler: ObjRpcHandler<S>,
}

impl<D: UdpDriver + 'static, S: ObjStore + ObjListPaginated + ObjStreamStore + Clone + 'static>
  ObjRpcServer<D, S>
{
  /// Constructs a peer object server backed by `store`.
  pub fn new(endpoint: PlainEndpoint<D>, store: S) -> Self {
    Self {
      server: RpcServer::new(endpoint),
      handler: ObjRpcHandler::new(store),
    }
  }

  /// Begins graceful hot-restart draining.
  pub fn begin_drain(&self) {
    self.server.begin_drain();
  }

  /// Serves incoming peer RPCs until draining or closure.
  pub async fn serve(&self) -> RpcResult<()> {
    self.server.serve(self.handler.clone()).await
  }
}
