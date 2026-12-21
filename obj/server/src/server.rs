//! `hio_rpc` server adapter exposing any `ObjStore` to peer nodes.

use anydb_obj_api::{Epoch, ObjErr, ObjKey, ObjStore, RangeSpec};
use hio_quic_plain::{PlainEndpoint, PlainStream};
use hio_rpc::{
  MsgKind, RpcErr, RpcFrame, RpcHandler, RpcResult, RpcServer, decode_msg, encode_msg, send_err,
  write_frame,
};
use hio_trait::UdpDriver;

use crate::proto::{
  BytesResp, DeleteResp, FenceReq, FenceResp, KeyReq, ListReq, ListResp, M_DELETE, M_FENCE_EPOCH,
  M_GET, M_HEAD, M_LIST_PREFIX, M_PUT, M_RANGE_READ, MetaMsg, PutReq, RangeReq, SVC_OBJ,
  encode_obj_err,
};

/// `hio_rpc` handler dispatching object-storage calls to a local `ObjStore`.
#[derive(Clone)]
pub struct ObjRpcHandler<S> {
  store: S,
}

impl<S: ObjStore + Clone + 'static> ObjRpcHandler<S> {
  /// Wraps a local `ObjStore` backend.
  pub fn new(store: S) -> Self {
    Self { store }
  }
}

impl<D: UdpDriver + 'static, S: ObjStore + Clone + 'static> RpcHandler<D> for ObjRpcHandler<S> {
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
    let res = dispatch(&self.store, first.method_id, &first.payload).await;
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

async fn dispatch<S: ObjStore>(
  store: &S,
  method_id: u32,
  payload: &[u8],
) -> Result<Vec<u8>, ObjErr> {
  match method_id {
    M_PUT => {
      let req: PutReq = decode_msg(payload).map_err(map_rpc_err)?;
      let key = ObjKey::parse(&req.key)?;
      let meta = store.put(&key, &req.data, req.to_mode()).await?;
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
    M_FENCE_EPOCH => {
      let req: FenceReq = decode_msg(payload).map_err(map_rpc_err)?;
      let epoch = store.fence_epoch(&req.scope, Epoch(req.epoch)).await?;
      encode_msg(&FenceResp { epoch: epoch.0 }).map_err(map_rpc_err)
    }
    _ => Err(ObjErr::Backend(
      format!("unknown obj method {method_id}").into(),
    )),
  }
}

fn map_rpc_err(err: RpcErr) -> ObjErr {
  ObjErr::Backend(err.to_string().into())
}

/// Convenience wrapper running [`ObjRpcHandler`] on a [`PlainEndpoint`].
pub struct ObjRpcServer<D: UdpDriver, S> {
  server: RpcServer<D>,
  handler: ObjRpcHandler<S>,
}

impl<D: UdpDriver + 'static, S: ObjStore + Clone + 'static> ObjRpcServer<D, S> {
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
