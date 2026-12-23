//! `hio_rpc` server adapter exposing shard-local KV operations with `StaleEpoch` hints.

use std::{
  future::{Future, poll_fn},
  pin::pin,
  rc::Rc,
  task::Poll,
  time::Duration,
};

use anydb_kv_shard::{ShardErr, ShardMgr};
use anydb_spi_obj::ObjStore;
use anydb_spi_type::{Epoch, NodeId, ShardId};
use hio_quic_plain::{PlainEndpoint, PlainStream};
use hio_rpc::{
  CallCtx, ERR_CANCELED, ERR_DEADLINE_EXCEEDED, IdemBegin, IdemOutcome, IdemState, IdemTable,
  MsgKind, RpcErr, RpcFrame, RpcHandler, RpcResult, RpcServer, ServerLimits, ServerMetrics,
  decode_msg, encode_msg, send_err, write_frame,
};
use hio_trait::{FsExtDriver, UdpDriver};

use crate::proto::{
  ERR_INTERNAL, IDEM_DONE_ERR, IDEM_DONE_OK, IDEM_IN_FLIGHT, IDEM_UNKNOWN, KvAck, KvDeleteReq,
  KvGetReq, KvGetResp, KvIdemQueryReq, KvIdemQueryResp, KvPutReq, KvRpcErr, KvScanItem, KvScanReq,
  KvScanResp, M_DELETE, M_GET, M_PUT, M_QUERY_IDEM, M_SCAN, SVC_KV, encode_err,
};

/// Single-threaded local KV store backend served by [`KvRpcHandler`] and short-circuited by [`crate::KvRpcClient`].
pub trait KvLocalStore {
  /// Point read on `shard` validating `epoch`.
  fn get(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    key: &[u8],
  ) -> impl Future<Output = Result<Option<Vec<u8>>, KvRpcErr>>;

  /// Point write on `shard` validating `epoch`.
  fn put(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    key: Vec<u8>,
    val: Vec<u8>,
  ) -> impl Future<Output = Result<(), KvRpcErr>>;

  /// Tombstone delete on `shard` validating `epoch`.
  fn delete(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    key: Vec<u8>,
  ) -> impl Future<Output = Result<(), KvRpcErr>>;

  /// Bounded scan on `shard` validating `epoch`.
  fn scan(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: &KvScanReq,
  ) -> impl Future<Output = Result<Vec<KvScanItem>, KvRpcErr>>;
}

/// [`KvLocalStore`] adapter backed by [`ShardMgr`].
pub struct ShardKvStore<O, D: FsExtDriver> {
  mgr: Rc<ShardMgr<O, D>>,
  now_ms: u64,
}

impl<O, D: FsExtDriver> Clone for ShardKvStore<O, D> {
  fn clone(&self) -> Self {
    Self {
      mgr: Rc::clone(&self.mgr),
      now_ms: self.now_ms,
    }
  }
}

impl<O: ObjStore + Clone, D: FsExtDriver> ShardKvStore<O, D> {
  /// Wraps a shard manager with a caller-provided logical clock reading.
  pub fn new(mgr: Rc<ShardMgr<O, D>>, now_ms: u64) -> Self {
    Self { mgr, now_ms }
  }

  fn check_epoch(&self, shard: ShardId, req_epoch: Option<Epoch>) -> Result<(), KvRpcErr> {
    if let Some(lease) = self.mgr.lease(memento_hash::ShardId(shard.0)) {
      let auth_epoch = Epoch::new(lease.epoch.0);
      if req_epoch != Some(auth_epoch) {
        return Err(KvRpcErr::StaleEpoch {
          shard,
          expected: auth_epoch,
          hint_owner: Some(NodeId::new(lease.owner.0)),
        });
      }
    }
    Ok(())
  }
}

impl<O: ObjStore + Clone, D: FsExtDriver> KvLocalStore for ShardKvStore<O, D> {
  async fn get(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    key: &[u8],
  ) -> Result<Option<Vec<u8>>, KvRpcErr> {
    self.check_epoch(shard, epoch)?;
    let engine = self
      .mgr
      .engine(memento_hash::ShardId(shard.0), self.now_ms)
      .map_err(map_shard_err)?;
    engine.get(key).await.map_err(|e| KvRpcErr::Internal(e.to_string().into()))
  }

  async fn put(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    key: Vec<u8>,
    val: Vec<u8>,
  ) -> Result<(), KvRpcErr> {
    self.check_epoch(shard, epoch)?;
    let engine = self
      .mgr
      .engine(memento_hash::ShardId(shard.0), self.now_ms)
      .map_err(map_shard_err)?;
    engine
      .put(key, val)
      .await
      .map(|_| ())
      .map_err(|e| KvRpcErr::Internal(e.to_string().into()))
  }

  async fn delete(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    key: Vec<u8>,
  ) -> Result<(), KvRpcErr> {
    self.check_epoch(shard, epoch)?;
    let engine = self
      .mgr
      .engine(memento_hash::ShardId(shard.0), self.now_ms)
      .map_err(map_shard_err)?;
    engine
      .delete(key)
      .await
      .map(|_| ())
      .map_err(|e| KvRpcErr::Internal(e.to_string().into()))
  }

  async fn scan(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: &KvScanReq,
  ) -> Result<Vec<KvScanItem>, KvRpcErr> {
    self.check_epoch(shard, epoch)?;
    let engine = self
      .mgr
      .engine(memento_hash::ShardId(shard.0), self.now_ms)
      .map_err(map_shard_err)?;
    let rows = engine
      .scan(&req.start, &req.end, req.reverse, req.limit as usize)
      .await
      .map_err(|e| KvRpcErr::Internal(e.to_string().into()))?;
    Ok(rows.into_iter().map(|(key, val)| KvScanItem { key, val }).collect())
  }
}

fn map_shard_err(err: ShardErr) -> KvRpcErr {
  match err {
    ShardErr::ShardNotHeld(s) => KvRpcErr::NotHeld(ShardId::new(s.0)),
    ShardErr::Fenced {
      shard, expected, ..
    } => KvRpcErr::StaleEpoch {
      shard: ShardId::new(shard.0),
      expected: Epoch::new(expected.0),
      hint_owner: None::<NodeId>,
    },
    other => KvRpcErr::Internal(other.to_string().into()),
  }
}

/// Default maximum tracked idempotency entries per KV RPC server.
const DEFAULT_IDEM_CAP: usize = 4096;
/// Default retention window for committed KV idempotency outcomes.
const DEFAULT_IDEM_TTL: Duration = Duration::from_secs(60);

/// `hio_rpc` handler serving `SVC_KV` methods over plaintext QUIC.
#[derive(Clone)]
pub struct KvRpcHandler<S> {
  store: S,
  idem: IdemTable,
}

impl<S: KvLocalStore + Clone + 'static> KvRpcHandler<S> {
  /// Creates a KV RPC handler backed by `store` and a default [`IdemTable`].
  pub fn new(store: S) -> Self {
    Self::with_idem(store, IdemTable::new(DEFAULT_IDEM_CAP, DEFAULT_IDEM_TTL))
  }

  /// Creates a KV RPC handler backed by `store` and an explicit [`IdemTable`].
  pub fn with_idem(store: S, idem: IdemTable) -> Self {
    Self { store, idem }
  }

  /// Returns a handle to the server-side idempotency table.
  pub fn idem_table(&self) -> &IdemTable {
    &self.idem
  }
}

impl<D: UdpDriver + 'static, S: KvLocalStore + Clone + 'static> RpcHandler<D> for KvRpcHandler<S> {
  async fn handle(&self, ctx: CallCtx, first: RpcFrame, mut stream: PlainStream<D>) -> RpcResult<()> {
    if first.service_id != SVC_KV {
      return send_err(&mut stream, first.service_id, first.method_id, 404, "unknown service")
        .await;
    }
    if let Err(err) = ctx.check() {
      let (code, msg) = match err {
        RpcErr::Timeout => (ERR_DEADLINE_EXCEEDED, "deadline exceeded"),
        _ => (ERR_CANCELED, "request canceled"),
      };
      return send_err(&mut stream, SVC_KV, first.method_id, code, msg).await;
    }
    if first.method_id == M_QUERY_IDEM {
      let req: KvIdemQueryReq = match decode_msg(&first.payload) {
        Ok(r) => r,
        Err(err) => return send_err(&mut stream, SVC_KV, M_QUERY_IDEM, 400, &err.to_string()).await,
      };
      let resp = match self.idem.query(req.idem_key) {
        None => KvIdemQueryResp {
          state: IDEM_UNKNOWN,
          err_code: 0,
          err_msg: String::new(),
        },
        Some(IdemState::InFlight) => KvIdemQueryResp {
          state: IDEM_IN_FLIGHT,
          err_code: 0,
          err_msg: String::new(),
        },
        Some(IdemState::Done(IdemOutcome::Ok(_))) => KvIdemQueryResp {
          state: IDEM_DONE_OK,
          err_code: 0,
          err_msg: String::new(),
        },
        Some(IdemState::Done(IdemOutcome::Err { code, msg })) => KvIdemQueryResp {
          state: IDEM_DONE_ERR,
          err_code: code,
          err_msg: msg.into_string(),
        },
      };
      let payload = encode_msg(&resp)?;
      return write_frame(
        &mut stream,
        &RpcFrame::new(MsgKind::RespOk, SVC_KV, M_QUERY_IDEM, payload),
        true,
      )
      .await;
    }

    let is_mutation = matches!(first.method_id, M_PUT | M_DELETE);
    let res = if is_mutation && let Some(idem_key) = ctx.idem_key() {
      match self.idem.begin(idem_key) {
        IdemBegin::Cached(IdemOutcome::Ok(payload)) => Ok(payload),
        IdemBegin::Cached(IdemOutcome::Err { code, msg }) => {
          return send_err(&mut stream, SVC_KV, first.method_id, code, &msg).await;
        }
        IdemBegin::InFlight(waiter) => {
          let mut w = pin!(waiter);
          let mut c = pin!(ctx.cancelled());
          let waited = poll_fn(|cx| {
            if let Poll::Ready(out) = w.as_mut().poll(cx) {
              return Poll::Ready(Some(out));
            }
            if c.as_mut().poll(cx).is_ready() {
              return Poll::Ready(None);
            }
            Poll::Pending
          })
          .await;
          match waited {
            Some(Some(IdemOutcome::Ok(payload))) => Ok(payload),
            Some(Some(IdemOutcome::Err { code, msg })) => {
              return send_err(&mut stream, SVC_KV, first.method_id, code, &msg).await;
            }
            Some(None) => {
              return send_err(&mut stream, SVC_KV, first.method_id, ERR_INTERNAL, "in-flight aborted").await;
            }
            None => {
              return send_err(&mut stream, SVC_KV, first.method_id, ERR_CANCELED, "request canceled").await;
            }
          }
        }
        IdemBegin::Execute(guard) => {
          if let Err(err) = ctx.check() {
            let (code, msg) = match err {
              RpcErr::Timeout => (ERR_DEADLINE_EXCEEDED, "deadline exceeded"),
              _ => (ERR_CANCELED, "request canceled"),
            };
            return send_err(&mut stream, SVC_KV, first.method_id, code, msg).await;
          }
          let out = dispatch(&self.store, first.method_id, &first.payload).await;
          match &out {
            Ok(payload) => guard.commit(IdemOutcome::Ok(payload.clone())),
            Err(KvRpcErr::StaleEpoch { .. } | KvRpcErr::NotHeld(_)) => {
              // Do not cache transient routing errors as permanent outcomes.
              drop(guard);
            }
            Err(err) => {
              let (code, msg) = encode_err(err);
              guard.commit(IdemOutcome::Err {
                code,
                msg: msg.into_boxed_str(),
              });
            }
          }
          out
        }
      }
    } else {
      dispatch(&self.store, first.method_id, &first.payload).await
    };

    match res {
      Ok(payload) => {
        write_frame(
          &mut stream,
          &RpcFrame::new(MsgKind::RespOk, SVC_KV, first.method_id, payload),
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
        .get(ShardId(req.shard_id), req.epoch.map(Epoch), &req.key)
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
        .put(ShardId(req.shard_id), req.epoch.map(Epoch), req.key, req.val)
        .await?;
      encode_msg(&KvAck { ok: true }).map_err(map_rpc_err)
    }
    M_DELETE => {
      let req: KvDeleteReq = decode_msg(payload).map_err(map_rpc_err)?;
      store
        .delete(ShardId(req.shard_id), req.epoch.map(Epoch), req.key)
        .await?;
      encode_msg(&KvAck { ok: true }).map_err(map_rpc_err)
    }
    M_SCAN => {
      let req: KvScanReq = decode_msg(payload).map_err(map_rpc_err)?;
      let item_li = store
        .scan(ShardId(req.shard_id), req.epoch.map(Epoch), &req)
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
  /// Builds a KV RPC server bound to `endpoint` with default limits and idempotency table.
  pub fn new(endpoint: PlainEndpoint<D>, store: S) -> Self {
    Self::with_limits(endpoint, store, ServerLimits::default())
  }

  /// Builds a KV RPC server with explicit [`ServerLimits`].
  pub fn with_limits(endpoint: PlainEndpoint<D>, store: S, limits: ServerLimits) -> Self {
    Self {
      server: RpcServer::with_limits(endpoint, limits),
      handler: KvRpcHandler::new(store),
    }
  }

  /// Builds a KV RPC server with explicit [`ServerLimits`] and [`IdemTable`].
  pub fn with_limits_and_idem(
    endpoint: PlainEndpoint<D>,
    store: S,
    limits: ServerLimits,
    idem: IdemTable,
  ) -> Self {
    Self {
      server: RpcServer::with_limits(endpoint, limits),
      handler: KvRpcHandler::with_idem(store, idem),
    }
  }

  /// Returns live admission, cancellation, and connection task counters.
  pub fn metrics(&self) -> ServerMetrics {
    self.server.metrics()
  }

  /// Returns the server-side idempotency table.
  pub fn idem_table(&self) -> &IdemTable {
    self.handler.idem_table()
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
