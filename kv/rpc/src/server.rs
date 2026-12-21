//! `hio_rpc` server adapter exposing shard-local KV operations with `StaleEpoch` hints.

use std::{future::Future, rc::Rc};

use anydb_cluster_hash::{NodeId, ShardId};
use anydb_kv_shard::{ShardErr, ShardMgr};
use anydb_obj_api::{Epoch, ObjStore};
use hio_quic_plain::{PlainEndpoint, PlainStream};
use hio_rpc::{
  MsgKind, RpcErr, RpcFrame, RpcHandler, RpcResult, RpcServer, decode_msg, encode_msg, send_err,
  write_frame,
};
use hio_trait::UdpDriver;

use crate::proto::{
  KvAck, KvDeleteReq, KvGetReq, KvGetResp, KvPutReq, KvRpcErr, KvScanItem, KvScanReq, KvScanResp,
  M_DELETE, M_GET, M_PUT, M_SCAN, SVC_KV, encode_err,
};

/// Single-threaded local KV store backend served by [`KvRpcHandler`] and short-circuited by [`crate::KvRpcClient`].
pub trait KvLocalStore {
  /// Point read on `shard` validating `epoch`.
  fn get(
    &self,
    shard: ShardId,
    epoch: Epoch,
    key: &[u8],
  ) -> impl Future<Output = Result<Option<Vec<u8>>, KvRpcErr>>;

  /// Point write on `shard` validating `epoch`.
  fn put(
    &self,
    shard: ShardId,
    epoch: Epoch,
    key: Vec<u8>,
    val: Vec<u8>,
  ) -> impl Future<Output = Result<(), KvRpcErr>>;

  /// Tombstone delete on `shard` validating `epoch`.
  fn delete(
    &self,
    shard: ShardId,
    epoch: Epoch,
    key: Vec<u8>,
  ) -> impl Future<Output = Result<(), KvRpcErr>>;

  /// Bounded scan on `shard` validating `epoch`.
  fn scan(
    &self,
    shard: ShardId,
    epoch: Epoch,
    req: &KvScanReq,
  ) -> impl Future<Output = Result<Vec<KvScanItem>, KvRpcErr>>;
}

/// [`KvLocalStore`] adapter backed by [`ShardMgr`].
pub struct ShardKvStore<O> {
  mgr: Rc<ShardMgr<O>>,
  now_ms: u64,
}

impl<O> Clone for ShardKvStore<O> {
  fn clone(&self) -> Self {
    Self {
      mgr: Rc::clone(&self.mgr),
      now_ms: self.now_ms,
    }
  }
}

impl<O: ObjStore + Clone> ShardKvStore<O> {
  /// Wraps a shard manager with a caller-provided logical clock reading.
  pub fn new(mgr: Rc<ShardMgr<O>>, now_ms: u64) -> Self {
    Self { mgr, now_ms }
  }

  fn check_epoch(&self, shard: ShardId, req_epoch: Epoch) -> Result<(), KvRpcErr> {
    if let Some(lease) = self.mgr.lease(shard)
      && req_epoch < lease.epoch
    {
      return Err(KvRpcErr::StaleEpoch {
        shard,
        expected: lease.epoch,
        hint_owner: Some(lease.owner),
      });
    }
    Ok(())
  }
}

impl<O: ObjStore + Clone> KvLocalStore for ShardKvStore<O> {
  async fn get(
    &self,
    shard: ShardId,
    epoch: Epoch,
    key: &[u8],
  ) -> Result<Option<Vec<u8>>, KvRpcErr> {
    self.check_epoch(shard, epoch)?;
    let engine = self.mgr.engine(shard, self.now_ms).map_err(map_shard_err)?;
    engine.get(key).await.map_err(|e| KvRpcErr::Internal(e.to_string().into()))
  }

  async fn put(
    &self,
    shard: ShardId,
    epoch: Epoch,
    key: Vec<u8>,
    val: Vec<u8>,
  ) -> Result<(), KvRpcErr> {
    self.check_epoch(shard, epoch)?;
    let engine = self.mgr.engine(shard, self.now_ms).map_err(map_shard_err)?;
    engine
      .put(key, val)
      .await
      .map(|_| ())
      .map_err(|e| KvRpcErr::Internal(e.to_string().into()))
  }

  async fn delete(&self, shard: ShardId, epoch: Epoch, key: Vec<u8>) -> Result<(), KvRpcErr> {
    self.check_epoch(shard, epoch)?;
    let engine = self.mgr.engine(shard, self.now_ms).map_err(map_shard_err)?;
    engine
      .delete(key)
      .await
      .map(|_| ())
      .map_err(|e| KvRpcErr::Internal(e.to_string().into()))
  }

  async fn scan(
    &self,
    shard: ShardId,
    epoch: Epoch,
    req: &KvScanReq,
  ) -> Result<Vec<KvScanItem>, KvRpcErr> {
    self.check_epoch(shard, epoch)?;
    let engine = self.mgr.engine(shard, self.now_ms).map_err(map_shard_err)?;
    let rows = engine
      .scan(&req.start, &req.end, req.reverse, req.limit as usize)
      .await
      .map_err(|e| KvRpcErr::Internal(e.to_string().into()))?;
    Ok(rows.into_iter().map(|(key, val)| KvScanItem { key, val }).collect())
  }
}

fn map_shard_err(err: ShardErr) -> KvRpcErr {
  match err {
    ShardErr::ShardNotHeld(s) => KvRpcErr::NotHeld(s),
    ShardErr::Fenced {
      shard, expected, ..
    } => KvRpcErr::StaleEpoch {
      shard,
      expected,
      hint_owner: None::<NodeId>,
    },
    other => KvRpcErr::Internal(other.to_string().into()),
  }
}

/// `hio_rpc` handler serving `SVC_KV` methods over plaintext QUIC.
#[derive(Clone)]
pub struct KvRpcHandler<S> {
  store: S,
}

impl<S: KvLocalStore + Clone + 'static> KvRpcHandler<S> {
  /// Creates a KV RPC handler backed by `store`.
  pub fn new(store: S) -> Self {
    Self { store }
  }
}

impl<D: UdpDriver + 'static, S: KvLocalStore + Clone + 'static> RpcHandler<D> for KvRpcHandler<S> {
  async fn handle(&self, first: RpcFrame, mut stream: PlainStream<D>) -> RpcResult<()> {
    if first.service_id != SVC_KV {
      return send_err(&mut stream, first.service_id, first.method_id, 404, "unknown service")
        .await;
    }
    let res = dispatch(&self.store, first.method_id, &first.payload).await;
    match res {
      Ok(payload) => {
        write_frame(
          &mut stream,
          &RpcFrame {
            kind: MsgKind::RespOk,
            service_id: SVC_KV,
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
        let (code, msg) = encode_err(&err);
        send_err(&mut stream, SVC_KV, first.method_id, code, &msg).await
      }
    }
  }
}

async fn dispatch<S: KvLocalStore>(
  store: &S,
  method_id: u32,
  payload: &[u8],
) -> Result<Vec<u8>, KvRpcErr> {
  match method_id {
    M_GET => {
      let req: KvGetReq = decode_msg(payload).map_err(map_rpc_err)?;
      let val = store
        .get(ShardId(req.shard_id), Epoch(req.epoch), &req.key)
        .await?;
      let resp = match val {
        Some(v) => KvGetResp { found: true, val: v },
        None => KvGetResp {
          found: false,
          val: Vec::new(),
        },
      };
      encode_msg(&resp).map_err(map_rpc_err)
    }
    M_PUT => {
      let req: KvPutReq = decode_msg(payload).map_err(map_rpc_err)?;
      store
        .put(ShardId(req.shard_id), Epoch(req.epoch), req.key, req.val)
        .await?;
      encode_msg(&KvAck { ok: true }).map_err(map_rpc_err)
    }
    M_DELETE => {
      let req: KvDeleteReq = decode_msg(payload).map_err(map_rpc_err)?;
      store
        .delete(ShardId(req.shard_id), Epoch(req.epoch), req.key)
        .await?;
      encode_msg(&KvAck { ok: true }).map_err(map_rpc_err)
    }
    M_SCAN => {
      let req: KvScanReq = decode_msg(payload).map_err(map_rpc_err)?;
      let item_li = store
        .scan(ShardId(req.shard_id), Epoch(req.epoch), &req)
        .await?;
      encode_msg(&KvScanResp { item_li }).map_err(map_rpc_err)
    }
    _ => Err(KvRpcErr::Internal(
      format!("unknown kv method {method_id}").into(),
    )),
  }
}

fn map_rpc_err(err: RpcErr) -> KvRpcErr {
  KvRpcErr::Internal(err.to_string().into())
}

/// Convenience server wrapper running [`KvRpcHandler`] on a [`PlainEndpoint`].
pub struct KvRpcServer<D: UdpDriver, S> {
  server: RpcServer<D>,
  handler: KvRpcHandler<S>,
}

impl<D: UdpDriver + 'static, S: KvLocalStore + Clone + 'static> KvRpcServer<D, S> {
  /// Builds a KV RPC server bound to `endpoint`.
  pub fn new(endpoint: PlainEndpoint<D>, store: S) -> Self {
    Self {
      server: RpcServer::new(endpoint),
      handler: KvRpcHandler::new(store),
    }
  }

  /// Begins graceful hot-restart draining.
  pub fn begin_drain(&self) {
    self.server.begin_drain();
  }

  /// Serves incoming peer KV RPCs until draining or closure.
  pub async fn serve(&self) -> RpcResult<()> {
    self.server.serve(self.handler.clone()).await
  }
}
