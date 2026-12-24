//! `hio_rpc` server adapter exposing shard-local KV and durable 2PC participant RPCs.

use std::{
  future::{Future, poll_fn},
  pin::pin,
  task::Poll,
};

use anydb_spi_type::{DeadlineMs, Epoch, ShardId};
use hio_exec::{Either, select};
use hio_quic_plain::{PlainEndpoint, PlainStream};
use hio_rpc::{
  CallCtx, ERR_CANCELED, ERR_DEADLINE_EXCEEDED, IdemBegin, IdemOutcome, IdemTable, MsgKind,
  RpcErr, RpcFrame, RpcHandler, RpcResult, RpcServer, ServerLimits, ServerMetrics, decode_msg,
  encode_msg, send_err, write_frame,
};
use hio_trait::UdpDriver;
use hlc_clock::HlcTs;

use crate::proto::{
  ERR_INTERNAL, KV_WIRE_VERSION, KvAck, KvDeleteReq, KvGetReq, KvGetResp, KvIdemQueryReq,
  KvIdemQueryResp, KvPutReq, KvRpcErr, KvScanItem, KvScanReq, KvScanResp, KvTxnAbortReq,
  KvTxnCommitReq, KvTxnCommitResp, KvTxnDeleteRangeReq, KvTxnDeleteRangeResp, KvTxnGetReq,
  KvTxnGetResp, KvTxnLockReq, KvTxnLockResp, KvTxnPrepareReq, KvTxnPrepareResp, KvTxnScanReq,
  KvTxnScanResp, KvTxnStatusReq, KvTxnStatusResp, KvTxnUnlockPessReq, KvTxnUnlockReq, M_DELETE,
  M_GET, M_PUT, M_QUERY_IDEM, M_SCAN, M_TXN_ABORT, M_TXN_COMMIT, M_TXN_DELETE_RANGE, M_TXN_GET,
  M_TXN_LOCK, M_TXN_PREPARE, M_TXN_SCAN, M_TXN_STATUS, M_TXN_UNLOCK, M_TXN_UNLOCK_PESS, SVC_KV,
  encode_err,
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

  /// Durable 2PC participant prewrite (`prepare`) on `shard`.
  fn txn_prepare(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvTxnPrepareReq,
  ) -> impl Future<Output = Result<KvTxnPrepareResp, KvRpcErr>> {
    let _ = (shard, epoch, req);
    async { Err(KvRpcErr::Internal("2pc prepare unsupported".into())) }
  }

  /// Durable 2PC participant commit on `shard`.
  fn txn_commit(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvTxnCommitReq,
  ) -> impl Future<Output = Result<KvTxnCommitResp, KvRpcErr>> {
    let _ = (shard, epoch, req);
    async { Err(KvRpcErr::Internal("2pc commit unsupported".into())) }
  }

  /// Durable 2PC participant abort on `shard`.
  fn txn_abort(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvTxnAbortReq,
  ) -> impl Future<Output = Result<(), KvRpcErr>> {
    let _ = (shard, epoch, req);
    async { Err(KvRpcErr::Internal("2pc abort unsupported".into())) }
  }

  /// Queries durable 2PC transaction status on `shard`.
  fn txn_status(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvTxnStatusReq,
  ) -> impl Future<Output = Result<KvTxnStatusResp, KvRpcErr>> {
    let _ = (shard, epoch, req);
    async { Err(KvRpcErr::Internal("2pc status unsupported".into())) }
  }

  /// Resolves and unlocks participant keys on `shard` according to the primary decision hint.
  fn txn_unlock(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvTxnUnlockReq,
  ) -> impl Future<Output = Result<(), KvRpcErr>> {
    let _ = (shard, epoch, req);
    async { Err(KvRpcErr::Internal("2pc unlock unsupported".into())) }
  }

  /// Snapshot MVCC point read inspecting durable 2PC intents at `read_ts`.
  fn txn_get(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvTxnGetReq,
  ) -> impl Future<Output = Result<KvTxnGetResp, KvRpcErr>> {
    let _ = (shard, epoch, req);
    async { Err(KvRpcErr::Internal("2pc txn_get unsupported".into())) }
  }

  /// Single-shard local fast-path commit writing MVCC versions atomically in one WAL batch.
  fn txn_single_commit(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvTxnPrepareReq,
    commit_ts: HlcTs,
  ) -> impl Future<Output = Result<KvTxnCommitResp, KvRpcErr>> {
    let _ = (shard, epoch, req, commit_ts);
    async { Err(KvRpcErr::Internal("2pc single_commit unsupported".into())) }
  }

  /// Snapshot MVCC logical range scan resolving durable 2PC intents at `read_ts`.
  fn txn_scan(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvTxnScanReq,
  ) -> impl Future<Output = Result<KvTxnScanResp, KvRpcErr>> {
    let _ = (shard, epoch, req);
    async { Err(KvRpcErr::Internal("2pc txn_scan unsupported".into())) }
  }

  /// Acquires pessimistic locks on `shard` returning the lock acquisition HLC timestamp.
  fn txn_lock(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvTxnLockReq,
    deadline: Option<DeadlineMs>,
  ) -> impl Future<Output = Result<KvTxnLockResp, KvRpcErr>> {
    let _ = (shard, epoch, req, deadline);
    async { Err(KvRpcErr::Internal("2pc txn_lock unsupported".into())) }
  }

  /// Releases pessimistic locks held by `txn_id` on `shard`.
  fn txn_unlock_pess(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvTxnUnlockPessReq,
  ) -> impl Future<Output = Result<(), KvRpcErr>> {
    let _ = (shard, epoch, req);
    async { Err(KvRpcErr::Internal("2pc txn_unlock_pess unsupported".into())) }
  }

  /// Validates shard fence/locks or deletes a logical range on `shard`.
  fn txn_delete_range(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvTxnDeleteRangeReq,
  ) -> impl Future<Output = Result<KvTxnDeleteRangeResp, KvRpcErr>> {
    let _ = (shard, epoch, req);
    async { Err(KvRpcErr::Internal("2pc txn_delete_range unsupported".into())) }
  }
}

/// `hio_rpc` handler serving `SVC_KV` methods over plaintext QUIC.
#[derive(Clone)]
pub struct KvRpcHandler<S> {
  store: S,
  idem: IdemTable,
}

impl<S: KvLocalStore + Clone + 'static> KvRpcHandler<S> {
  /// Creates a KV RPC handler backed by `store` and a default [`IdemTable`].
  pub fn new(store: S) -> Self {
    Self::with_idem(store, IdemTable::default())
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
      let status = self.idem.query_status(req.idem_key);
      let resp = KvIdemQueryResp {
        state: status.state,
        err_code: status.err_code,
        err_msg: status.err_msg,
      };
      let payload = encode_msg(&resp)?;
      return write_frame(
        &mut stream,
        &RpcFrame::new(MsgKind::RespOk, SVC_KV, M_QUERY_IDEM, payload),
        true,
      )
      .await;
    }

    let is_mutation = matches!(
      first.method_id,
      M_PUT
        | M_DELETE
        | M_TXN_PREPARE
        | M_TXN_COMMIT
        | M_TXN_ABORT
        | M_TXN_UNLOCK
        | M_TXN_DELETE_RANGE
    );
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
          let out = match select(
            dispatch(&self.store, &ctx, first.method_id, &first.payload),
            ctx.cancelled(),
          )
          .await
          {
            Either::Left(res) => res,
            Either::Right(()) => {
              drop(guard);
              let (code, msg) = if ctx.is_expired() {
                (ERR_DEADLINE_EXCEEDED, "deadline exceeded")
              } else {
                (ERR_CANCELED, "request canceled")
              };
              return send_err(&mut stream, SVC_KV, first.method_id, code, msg).await;
            }
          };
          match &out {
            Ok(payload) => guard.commit(IdemOutcome::Ok(payload.clone())),
            Err(
              KvRpcErr::StaleEpoch { .. }
              | KvRpcErr::NotHeld(_)
              | KvRpcErr::KeyLocked
              | KvRpcErr::Timeout,
            ) => {
              // Do not cache transient routing, timeout, or lock-contention errors.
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
      match select(
        dispatch(&self.store, &ctx, first.method_id, &first.payload),
        ctx.cancelled(),
      )
      .await
      {
        Either::Left(res) => res,
        Either::Right(()) => {
          let (code, msg) = if ctx.is_expired() {
            (ERR_DEADLINE_EXCEEDED, "deadline exceeded")
          } else {
            (ERR_CANCELED, "request canceled")
          };
          return send_err(&mut stream, SVC_KV, first.method_id, code, msg).await;
        }
      }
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

fn ctx_deadline_ms(ctx: &CallCtx) -> Option<DeadlineMs> {
  let rem = ctx.remaining()?;
  let now_ms = hio_exec::try_now_ms().ok()?;
  let delta_ms = u64::try_from(rem.as_millis()).unwrap_or(u64::MAX).max(1);
  Some(DeadlineMs::new(now_ms.saturating_add(delta_ms)))
}

fn check_wire_ver(ver: u16) -> Result<(), KvRpcErr> {
  if ver != KV_WIRE_VERSION {
    return Err(KvRpcErr::Internal(
      format!("unsupported kv wire version {ver}, expected {KV_WIRE_VERSION}").into(),
    ));
  }
  Ok(())
}

async fn dispatch<S: KvLocalStore>(
  store: &S,
  ctx: &CallCtx,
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
    M_TXN_PREPARE => {
      let req: KvTxnPrepareReq = decode_msg(payload).map_err(map_rpc_err)?;
      let resp = store
        .txn_prepare(ShardId(req.shard_id), req.epoch.map(Epoch), req)
        .await?;
      encode_msg(&resp).map_err(map_rpc_err)
    }
    M_TXN_COMMIT => {
      let req: KvTxnCommitReq = decode_msg(payload).map_err(map_rpc_err)?;
      let resp = store
        .txn_commit(ShardId(req.shard_id), req.epoch.map(Epoch), req)
        .await?;
      encode_msg(&resp).map_err(map_rpc_err)
    }
    M_TXN_ABORT => {
      let req: KvTxnAbortReq = decode_msg(payload).map_err(map_rpc_err)?;
      store
        .txn_abort(ShardId(req.shard_id), req.epoch.map(Epoch), req)
        .await?;
      encode_msg(&KvAck { ok: true }).map_err(map_rpc_err)
    }
    M_TXN_STATUS => {
      let req: KvTxnStatusReq = decode_msg(payload).map_err(map_rpc_err)?;
      let resp = store
        .txn_status(ShardId(req.shard_id), req.epoch.map(Epoch), req)
        .await?;
      encode_msg(&resp).map_err(map_rpc_err)
    }
    M_TXN_UNLOCK => {
      let req: KvTxnUnlockReq = decode_msg(payload).map_err(map_rpc_err)?;
      store
        .txn_unlock(ShardId(req.shard_id), req.epoch.map(Epoch), req)
        .await?;
      encode_msg(&KvAck { ok: true }).map_err(map_rpc_err)
    }
    M_TXN_GET => {
      let req: KvTxnGetReq = decode_msg(payload).map_err(map_rpc_err)?;
      check_wire_ver(req.wire_ver)?;
      let resp = store
        .txn_get(ShardId(req.shard_id), req.epoch.map(Epoch), req)
        .await?;
      encode_msg(&resp).map_err(map_rpc_err)
    }
    M_TXN_SCAN => {
      let req: KvTxnScanReq = decode_msg(payload).map_err(map_rpc_err)?;
      check_wire_ver(req.wire_ver)?;
      let resp = store
        .txn_scan(ShardId(req.shard_id), req.epoch.map(Epoch), req)
        .await?;
      encode_msg(&resp).map_err(map_rpc_err)
    }
    M_TXN_LOCK => {
      let req: KvTxnLockReq = decode_msg(payload).map_err(map_rpc_err)?;
      check_wire_ver(req.wire_ver)?;
      let resp = store
        .txn_lock(
          ShardId(req.shard_id),
          req.epoch.map(Epoch),
          req,
          ctx_deadline_ms(ctx),
        )
        .await?;
      encode_msg(&resp).map_err(map_rpc_err)
    }
    M_TXN_UNLOCK_PESS => {
      let req: KvTxnUnlockPessReq = decode_msg(payload).map_err(map_rpc_err)?;
      check_wire_ver(req.wire_ver)?;
      store
        .txn_unlock_pess(ShardId(req.shard_id), req.epoch.map(Epoch), req)
        .await?;
      encode_msg(&KvAck { ok: true }).map_err(map_rpc_err)
    }
    M_TXN_DELETE_RANGE => {
      let req: KvTxnDeleteRangeReq = decode_msg(payload).map_err(map_rpc_err)?;
      check_wire_ver(req.wire_ver)?;
      let resp = store
        .txn_delete_range(ShardId(req.shard_id), req.epoch.map(Epoch), req)
        .await?;
      encode_msg(&resp).map_err(map_rpc_err)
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
