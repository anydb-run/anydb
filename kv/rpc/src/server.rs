//! `hio_rpc` server adapter exposing shard-local KV and durable 2PC participant RPCs.

use std::{future::Future, net::SocketAddr};

use anydb_spi_type::{DeadlineMs, Epoch, ShardId};
use hio_exec::{Either, select};
use hio_quic_plain::{PlainEndpoint, PlainEndpointSet, PlainStream};
use hio_rpc::{
  CallCtx, ERR_CANCELED, ERR_DEADLINE_EXCEEDED, ERR_OVERLOADED, IdemBegin, IdemOutcome, IdemTable,
  MsgKind, RpcErr, RpcFrame, RpcHandler, RpcResult, RpcServer, RpcSetServer, RpcStream,
  ServerLimits, ServerMetrics, StreamRpcHandler, decode_msg, encode_msg, idem_wait_error,
  send_rpc_err, write_rpc_frame,
};
use hio_trait::UdpDriver;
use hlc_clock::HlcTs;
use icode::{Decode, Encode};

use crate::{
  proto::{
    CONFIRM_ALL_CONFIRMED, ERR_UNAVAILABLE, KV_WIRE_VERSION, KvAck, KvDeleteReq, KvGetReq,
    KvGetResp, KvIdemQueryReq, KvIdemQueryResp, KvPutReq, KvRpcErr, KvScanItem, KvScanReq,
    KvScanResp, KvTxnAbortReq, KvTxnBatchGetReq, KvTxnBatchGetResp, KvTxnCleanupReq,
    KvTxnCleanupResp, KvTxnCommitReq, KvTxnCommitResp, KvTxnConfirmShardsReq,
    KvTxnConfirmShardsResp, KvTxnDeleteRangeReq, KvTxnDeleteRangeResp, KvTxnGetReq, KvTxnGetResp,
    KvTxnLockReq, KvTxnLockResp, KvTxnPrepareReq, KvTxnPrepareResp, KvTxnRegisterShardsReq,
    KvTxnScanReq, KvTxnScanResp, KvTxnStatusReq, KvTxnStatusResp, KvTxnUnlockPessReq,
    KvTxnUnlockReq, M_DELETE, M_GET, M_POLL_CDC, M_PUT, M_QUERY_IDEM, M_READER_REGISTER,
    M_READER_RELEASE, M_READER_RENEW, M_READER_REPORT_SAFE, M_SCAN, M_TXN_ABORT, M_TXN_BATCH_GET,
    M_TXN_BATCH_GET_LEASED, M_TXN_CLEANUP, M_TXN_COMMIT, M_TXN_CONFIRM_SHARDS, M_TXN_DELETE_RANGE,
    M_TXN_GET, M_TXN_GET_LEASED, M_TXN_LOCK, M_TXN_PREPARE, M_TXN_REGISTER_SHARDS, M_TXN_SCAN,
    M_TXN_SCAN_LEASED, M_TXN_STATUS, M_TXN_UNLOCK, M_TXN_UNLOCK_PESS, SVC_KV, encode_err,
  },
  proto_cdc::{KvPollCdcReq, KvPollCdcResp},
  proto_reader::{
    KvMemberSafeReportReq, KvMemberSafeReportResp, KvReaderLease, KvReaderRegReq,
    KvReaderReleaseReq, KvReaderRenewReq, KvTxnBatchGetLeasedReq, KvTxnBatchGetLeasedResp,
    KvTxnGetLeasedReq, KvTxnScanLeasedReq,
  },
  server_idem::dispatch_shielded,
  util::deadline_ms_from_remaining,
};

fn unsupported_err<T>(op: &str, shard: ShardId) -> Result<T, KvRpcErr> {
  Err(KvRpcErr::Internal(
    format!("{op} unsupported on {shard}").into(),
  ))
}

/// Single-threaded local KV store backend served by [`KvRpcHandler`] and short-circuited by [`crate::KvRpcClient`].
pub trait KvLocalStore {
  /// Local-only lower bound for a single-participant commit. Consult it before
  /// submitting writes so an excessive clock offset can still fail safely.
  fn local_commit_floor(&self, _shard: ShardId, _epoch: Epoch) -> Result<HlcTs, KvRpcErr> {
    Ok(HlcTs::ZERO)
  }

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
  ) -> impl Future<Output = Result<KvTxnPrepareResp, KvRpcErr>>;

  /// Durable 2PC participant commit on `shard`.
  fn txn_commit(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvTxnCommitReq,
  ) -> impl Future<Output = Result<KvTxnCommitResp, KvRpcErr>>;

  /// Durable 2PC participant abort on `shard`.
  fn txn_abort(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvTxnAbortReq,
  ) -> impl Future<Output = Result<(), KvRpcErr>>;

  /// Queries durable 2PC transaction status on `shard`.
  fn txn_status(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvTxnStatusReq,
  ) -> impl Future<Output = Result<KvTxnStatusResp, KvRpcErr>>;

  /// Resolves and unlocks participant keys on `shard` according to the primary decision hint.
  fn txn_unlock(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvTxnUnlockReq,
  ) -> impl Future<Output = Result<(), KvRpcErr>>;

  /// Snapshot MVCC point read inspecting durable 2PC intents at `read_ts`.
  fn txn_get(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvTxnGetReq,
  ) -> impl Future<Output = Result<KvTxnGetResp, KvRpcErr>>;

  /// Snapshot MVCC batch point read on `shard` validating `epoch`.
  fn txn_batch_get(
    &self,
    shard: ShardId,
    _epoch: Option<Epoch>,
    _req: KvTxnBatchGetReq,
  ) -> impl Future<Output = Result<KvTxnBatchGetResp, KvRpcErr>> {
    async move { unsupported_err("txn_batch_get", shard) }
  }

  /// Single-shard local fast-path commit writing MVCC versions atomically in one WAL batch.
  fn txn_single_commit(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvTxnPrepareReq,
    commit_ts: HlcTs,
  ) -> impl Future<Output = Result<KvTxnCommitResp, KvRpcErr>>;

  /// Snapshot MVCC logical range scan resolving durable 2PC intents at `read_ts`.
  fn txn_scan(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvTxnScanReq,
  ) -> impl Future<Output = Result<KvTxnScanResp, KvRpcErr>>;

  /// Acquires pessimistic locks on `shard` returning the lock acquisition HLC timestamp.
  fn txn_lock(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvTxnLockReq,
    deadline: Option<DeadlineMs>,
  ) -> impl Future<Output = Result<KvTxnLockResp, KvRpcErr>>;

  /// Releases pessimistic locks held by `txn_id` on `shard`.
  fn txn_unlock_pess(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvTxnUnlockPessReq,
  ) -> impl Future<Output = Result<(), KvRpcErr>>;

  /// Validates shard fence/locks or deletes a logical range on `shard`.
  fn txn_delete_range(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvTxnDeleteRangeReq,
  ) -> impl Future<Output = Result<KvTxnDeleteRangeResp, KvRpcErr>>;

  /// Polls persistent shard WAL CDC events strictly after the cursor in `req`.
  fn poll_cdc(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvPollCdcReq,
  ) -> impl Future<Output = Result<KvPollCdcResp, KvRpcErr>>;

  /// Registers a cross-request historical reader lease on `shard`.
  fn reader_register(
    &self,
    shard: ShardId,
    _epoch: Option<Epoch>,
    _req: KvReaderRegReq,
  ) -> impl Future<Output = Result<KvReaderLease, KvRpcErr>> {
    async move { unsupported_err("reader lease", shard) }
  }

  /// Renews an active cross-request historical reader lease on `shard`.
  fn reader_renew(
    &self,
    shard: ShardId,
    _epoch: Option<Epoch>,
    _req: KvReaderRenewReq,
  ) -> impl Future<Output = Result<KvReaderLease, KvRpcErr>> {
    async move { unsupported_err("reader lease", shard) }
  }

  /// Explicitly releases an active cross-request historical reader lease on `shard`.
  fn reader_release(
    &self,
    shard: ShardId,
    _epoch: Option<Epoch>,
    _req: KvReaderReleaseReq,
  ) -> impl Future<Output = Result<(), KvRpcErr>> {
    async move { unsupported_err("reader lease", shard) }
  }

  /// Records one member's current safe-point observation on `shard`.
  fn reader_report_safe(
    &self,
    shard: ShardId,
    _epoch: Option<Epoch>,
    _req: KvMemberSafeReportReq,
  ) -> impl Future<Output = Result<KvMemberSafeReportResp, KvRpcErr>> {
    async move { unsupported_err("member safe-point report", shard) }
  }

  /// Snapshot MVCC point read admitted under a registered cross-request reader lease.
  fn txn_get_leased(
    &self,
    shard: ShardId,
    _epoch: Option<Epoch>,
    _req: KvTxnGetLeasedReq,
  ) -> impl Future<Output = Result<KvTxnGetResp, KvRpcErr>> {
    async move { unsupported_err("leased txn_get", shard) }
  }

  /// Snapshot MVCC logical range scan admitted under a registered cross-request reader lease.
  fn txn_scan_leased(
    &self,
    shard: ShardId,
    _epoch: Option<Epoch>,
    _req: KvTxnScanLeasedReq,
  ) -> impl Future<Output = Result<KvTxnScanResp, KvRpcErr>> {
    async move { unsupported_err("leased txn_scan", shard) }
  }

  /// Snapshot MVCC batch point read admitted under a registered cross-request reader lease.
  fn txn_batch_get_leased(
    &self,
    shard: ShardId,
    _epoch: Option<Epoch>,
    _req: KvTxnBatchGetLeasedReq,
  ) -> impl Future<Output = Result<KvTxnBatchGetLeasedResp, KvRpcErr>> {
    async move { unsupported_err("leased txn_batch_get", shard) }
  }

  /// Registers participant shards on the primary shard.
  fn txn_register_shards(
    &self,
    _shard: ShardId,
    _epoch: Option<Epoch>,
    _req: KvTxnRegisterShardsReq,
  ) -> impl Future<Output = Result<(), KvRpcErr>> {
    async { Ok(()) }
  }

  /// Confirms participant shard resolution on the primary shard.
  fn txn_confirm_shards(
    &self,
    _shard: ShardId,
    _epoch: Option<Epoch>,
    _req: KvTxnConfirmShardsReq,
  ) -> impl Future<Output = Result<KvTxnConfirmShardsResp, KvRpcErr>> {
    async {
      Ok(KvTxnConfirmShardsResp {
        status: CONFIRM_ALL_CONFIRMED,
        remaining_cnt: 0,
      })
    }
  }

  /// Cleans up terminal 2PC records covered by the absorbed safe point on `shard`.
  fn txn_cleanup_txns(
    &self,
    shard: ShardId,
    _epoch: Option<Epoch>,
    _req: KvTxnCleanupReq,
  ) -> impl Future<Output = Result<KvTxnCleanupResp, KvRpcErr>> {
    async move { unsupported_err("txn cleanup", shard) }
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

impl<St: RpcStream + 'static, S: KvLocalStore + Clone + 'static> StreamRpcHandler<St>
  for KvRpcHandler<S>
{
  async fn handle(&self, ctx: CallCtx, first: RpcFrame, stream: St) -> RpcResult<()> {
    // Heap-box the per-request handler so `hio_rpc`'s `spawn_conn_task` / `select`
    // state machines stay well below the 2 MiB default thread stack in debug builds.
    Box::pin(self.handle_inner(ctx, first, stream)).await
  }
}

impl<D: UdpDriver + 'static, S: KvLocalStore + Clone + 'static> RpcHandler<D> for KvRpcHandler<S> {
  async fn handle(&self, ctx: CallCtx, first: RpcFrame, stream: PlainStream<D>) -> RpcResult<()> {
    <Self as StreamRpcHandler<PlainStream<D>>>::handle(self, ctx, first, stream).await
  }
}

impl<S: KvLocalStore + Clone + 'static> KvRpcHandler<S> {
  async fn handle_inner<St: RpcStream + 'static>(
    &self,
    ctx: CallCtx,
    first: RpcFrame,
    mut stream: St,
  ) -> RpcResult<()> {
    if first.service_id != SVC_KV {
      return send_rpc_err(
        &mut stream,
        first.service_id,
        first.method_id,
        404,
        "unknown service",
      )
      .await;
    }
    if let Err(err) = ctx.check() {
      let (code, msg) = match err {
        RpcErr::Timeout => (ERR_DEADLINE_EXCEEDED, "deadline exceeded"),
        _ => (ERR_CANCELED, "request canceled"),
      };
      return send_rpc_err(&mut stream, SVC_KV, first.method_id, code, msg).await;
    }
    if first.method_id == M_QUERY_IDEM {
      let req: KvIdemQueryReq = match decode_msg(&first.payload) {
        Ok(r) => r,
        Err(err) => {
          return send_rpc_err(&mut stream, SVC_KV, M_QUERY_IDEM, 400, &err.to_string()).await;
        }
      };
      let status = self.idem.query_status(req.idem_key);
      let resp = KvIdemQueryResp {
        state: status.state,
        err_code: status.err_code,
        err_msg: status.err_msg,
      };
      let payload = encode_msg(&resp)?;
      return write_rpc_frame(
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
        | M_TXN_REGISTER_SHARDS
        | M_TXN_CONFIRM_SHARDS
    );
    let idem_guard = if is_mutation && let Some(idem_key) = ctx.idem_key() {
      match self.idem.begin(idem_key) {
        IdemBegin::Cached(IdemOutcome::Ok(payload)) => {
          return send_ok(&mut stream, first.method_id, payload).await;
        }
        IdemBegin::Cached(IdemOutcome::Err { code, msg }) => {
          return send_rpc_err(&mut stream, SVC_KV, first.method_id, code, &msg).await;
        }
        IdemBegin::InFlight(waiter) => match waiter.wait_cancellable(&ctx).await {
          Ok(Some(IdemOutcome::Ok(payload))) => {
            return send_ok(&mut stream, first.method_id, payload).await;
          }
          Ok(Some(IdemOutcome::Err { code, msg })) => {
            return send_rpc_err(&mut stream, SVC_KV, first.method_id, code, &msg).await;
          }
          Ok(None) => {
            return send_rpc_err(
              &mut stream,
              SVC_KV,
              first.method_id,
              ERR_UNAVAILABLE,
              "in-flight aborted",
            )
            .await;
          }
          Err(err) => {
            let (code, msg) = idem_wait_error(err);
            return send_rpc_err(&mut stream, SVC_KV, first.method_id, code, msg).await;
          }
        },
        IdemBegin::Execute(guard) => {
          if let Err(err) = ctx.check() {
            let (code, msg) = match err {
              RpcErr::Timeout => (ERR_DEADLINE_EXCEEDED, "deadline exceeded"),
              _ => (ERR_CANCELED, "request canceled"),
            };
            return send_rpc_err(&mut stream, SVC_KV, first.method_id, code, msg).await;
          }
          Some(guard)
        }
        IdemBegin::Full => {
          return send_rpc_err(
            &mut stream,
            SVC_KV,
            first.method_id,
            ERR_OVERLOADED,
            "idempotency table full",
          )
          .await;
        }
      }
    } else {
      None
    };

    let res = match idem_guard {
      Some(guard) => {
        dispatch_shielded(&self.store, &ctx, first.method_id, first.payload, guard).await
      }
      None => match select(
        dispatch(&self.store, &ctx, first.method_id, &first.payload),
        ctx.cancelled(),
      )
      .await
      {
        Either::Left(res) => Some(res),
        Either::Right(()) => None,
      },
    };
    let Some(res) = res else {
      let (code, msg) = if ctx.is_expired() {
        (ERR_DEADLINE_EXCEEDED, "deadline exceeded")
      } else {
        (ERR_CANCELED, "request canceled")
      };
      return send_rpc_err(&mut stream, SVC_KV, first.method_id, code, msg).await;
    };

    match res {
      Ok(payload) => send_ok(&mut stream, first.method_id, payload).await,
      Err(err) => {
        let (code, msg) = encode_err(&err);
        send_rpc_err(&mut stream, SVC_KV, first.method_id, code, &msg).await
      }
    }
  }
}

async fn send_ok<St: RpcStream>(
  stream: &mut St,
  method_id: u32,
  payload: Vec<u8>,
) -> RpcResult<()> {
  write_rpc_frame(
    stream,
    &RpcFrame::new(MsgKind::RespOk, SVC_KV, method_id, payload),
    true,
  )
  .await
}

fn ctx_deadline_ms(ctx: &CallCtx) -> Result<Option<DeadlineMs>, KvRpcErr> {
  ctx.remaining().map(deadline_ms_from_remaining).transpose()
}

fn check_wire_ver(ver: u16) -> Result<(), KvRpcErr> {
  if ver != KV_WIRE_VERSION {
    return Err(KvRpcErr::Internal(
      format!("unsupported kv wire version {ver}, expected {KV_WIRE_VERSION}").into(),
    ));
  }
  Ok(())
}

fn dec<T: for<'a> Decode<'a>>(payload: &[u8]) -> Result<T, KvRpcErr> {
  decode_msg(payload).map_err(map_rpc_err)
}

fn enc<T: Encode>(resp: &T) -> Result<Vec<u8>, KvRpcErr> {
  encode_msg(resp).map_err(map_rpc_err)
}

fn ack_ok() -> Result<Vec<u8>, KvRpcErr> {
  enc(&KvAck { ok: true })
}

pub(super) async fn dispatch<S: KvLocalStore>(
  store: &S,
  ctx: &CallCtx,
  method_id: u32,
  payload: &[u8],
) -> Result<Vec<u8>, KvRpcErr> {
  macro_rules! rpc_resp {
    ($req:ty, $method:ident) => {{
      let r: $req = dec(payload)?;
      enc(
        &store
          .$method(ShardId(r.shard_id), r.epoch.map(Epoch), r)
          .await?,
      )
    }};
    (ver $req:ty, $method:ident) => {{
      let r: $req = dec(payload)?;
      check_wire_ver(r.wire_ver)?;
      enc(
        &store
          .$method(ShardId(r.shard_id), r.epoch.map(Epoch), r)
          .await?,
      )
    }};
    (ack $req:ty, $method:ident) => {{
      let r: $req = dec(payload)?;
      store
        .$method(ShardId(r.shard_id), r.epoch.map(Epoch), r)
        .await?;
      ack_ok()
    }};
    (ver_ack $req:ty, $method:ident) => {{
      let r: $req = dec(payload)?;
      check_wire_ver(r.wire_ver)?;
      store
        .$method(ShardId(r.shard_id), r.epoch.map(Epoch), r)
        .await?;
      ack_ok()
    }};
    (leased $req:ty, $method:ident) => {{
      let r: $req = dec(payload)?;
      check_wire_ver(r.wire_ver)?;
      let (s, e) = (ShardId(r.lease.shard_id), Some(Epoch(r.lease.epoch)));
      enc(&store.$method(s, e, r).await?)
    }};
  }

  match method_id {
    M_GET => {
      let r: KvGetReq = dec(payload)?;
      let val = store
        .get(ShardId(r.shard_id), r.epoch.map(Epoch), &r.key)
        .await?;
      let resp = match val {
        Some(v) => KvGetResp {
          found: true,
          val: v,
        },
        None => KvGetResp {
          found: false,
          val: Vec::new(),
        },
      };
      enc(&resp)
    }
    M_PUT => {
      let r: KvPutReq = dec(payload)?;
      store
        .put(ShardId(r.shard_id), r.epoch.map(Epoch), r.key, r.val)
        .await?;
      ack_ok()
    }
    M_DELETE => {
      let r: KvDeleteReq = dec(payload)?;
      store
        .delete(ShardId(r.shard_id), r.epoch.map(Epoch), r.key)
        .await?;
      ack_ok()
    }
    M_SCAN => {
      let r: KvScanReq = dec(payload)?;
      let item_li = store
        .scan(ShardId(r.shard_id), r.epoch.map(Epoch), &r)
        .await?;
      enc(&KvScanResp { item_li })
    }
    M_TXN_PREPARE => rpc_resp!(KvTxnPrepareReq, txn_prepare),
    M_TXN_REGISTER_SHARDS => rpc_resp!(ver_ack KvTxnRegisterShardsReq, txn_register_shards),
    M_TXN_CONFIRM_SHARDS => rpc_resp!(ver KvTxnConfirmShardsReq, txn_confirm_shards),
    M_TXN_CLEANUP => rpc_resp!(ver KvTxnCleanupReq, txn_cleanup_txns),
    M_TXN_COMMIT => rpc_resp!(KvTxnCommitReq, txn_commit),
    M_TXN_ABORT => rpc_resp!(ack KvTxnAbortReq, txn_abort),
    M_TXN_STATUS => rpc_resp!(KvTxnStatusReq, txn_status),
    M_TXN_UNLOCK => rpc_resp!(ack KvTxnUnlockReq, txn_unlock),
    M_TXN_GET => rpc_resp!(ver KvTxnGetReq, txn_get),
    M_TXN_BATCH_GET => rpc_resp!(ver KvTxnBatchGetReq, txn_batch_get),
    M_TXN_SCAN => rpc_resp!(ver KvTxnScanReq, txn_scan),
    M_TXN_LOCK => {
      let r: KvTxnLockReq = dec(payload)?;
      check_wire_ver(r.wire_ver)?;
      let resp = store
        .txn_lock(
          ShardId(r.shard_id),
          r.epoch.map(Epoch),
          r,
          ctx_deadline_ms(ctx)?,
        )
        .await?;
      enc(&resp)
    }
    M_TXN_UNLOCK_PESS => rpc_resp!(ver_ack KvTxnUnlockPessReq, txn_unlock_pess),
    M_TXN_DELETE_RANGE => rpc_resp!(ver KvTxnDeleteRangeReq, txn_delete_range),
    M_POLL_CDC => rpc_resp!(ver KvPollCdcReq, poll_cdc),
    M_READER_REGISTER => rpc_resp!(ver KvReaderRegReq, reader_register),
    M_READER_RENEW => rpc_resp!(leased KvReaderRenewReq, reader_renew),
    M_READER_RELEASE => {
      let r: KvReaderReleaseReq = dec(payload)?;
      check_wire_ver(r.wire_ver)?;
      store
        .reader_release(ShardId(r.lease.shard_id), Some(Epoch(r.lease.epoch)), r)
        .await?;
      ack_ok()
    }
    M_TXN_GET_LEASED => rpc_resp!(leased KvTxnGetLeasedReq, txn_get_leased),
    M_TXN_BATCH_GET_LEASED => {
      rpc_resp!(leased KvTxnBatchGetLeasedReq, txn_batch_get_leased)
    }
    M_TXN_SCAN_LEASED => rpc_resp!(leased KvTxnScanLeasedReq, txn_scan_leased),
    M_READER_REPORT_SAFE => rpc_resp!(ver KvMemberSafeReportReq, reader_report_safe),
    _ => Err(KvRpcErr::Internal(
      format!("unknown kv method {method_id}").into(),
    )),
  }
}

fn map_rpc_err(err: RpcErr) -> KvRpcErr {
  KvRpcErr::Internal(err.to_string().into())
}

enum KvRpcFrontend<D: UdpDriver> {
  Single {
    server: RpcServer<D>,
    addr: Option<SocketAddr>,
  },
  Set(RpcSetServer<D>),
}

/// Convenience server wrapper running [`KvRpcHandler`] on a [`PlainEndpoint`] or [`PlainEndpointSet`].
pub struct KvRpcServer<D: UdpDriver, S> {
  server: KvRpcFrontend<D>,
  handler: KvRpcHandler<S>,
}

impl<D: UdpDriver + 'static, S: KvLocalStore + Clone + 'static> KvRpcServer<D, S> {
  /// Builds a KV RPC server bound to `endpoint` with default limits and idempotency table.
  pub fn new(endpoint: PlainEndpoint<D>, store: S) -> Self {
    Self::with_limits(endpoint, store, ServerLimits::default())
  }

  /// Builds a KV RPC server with explicit [`ServerLimits`].
  pub fn with_limits(endpoint: PlainEndpoint<D>, store: S, limits: ServerLimits) -> Self {
    Self::with_limits_and_idem(endpoint, store, limits, IdemTable::default())
  }

  /// Builds a KV RPC server with explicit [`ServerLimits`] and [`IdemTable`].
  pub fn with_limits_and_idem(
    endpoint: PlainEndpoint<D>,
    store: S,
    limits: ServerLimits,
    idem: IdemTable,
  ) -> Self {
    let addr = endpoint.local_addr().ok();
    Self {
      server: KvRpcFrontend::Single {
        server: RpcServer::with_limits(endpoint, limits),
        addr,
      },
      handler: KvRpcHandler::with_idem(store, idem),
    }
  }

  /// Builds a multi-socket KV RPC server bound to `set` with default limits and idempotency table.
  pub fn from_set(set: PlainEndpointSet<D>, store: S) -> Self {
    Self::from_set_with_limits(set, store, ServerLimits::default())
  }

  /// Builds a multi-socket KV RPC server bound to `set` with explicit [`ServerLimits`].
  pub fn from_set_with_limits(set: PlainEndpointSet<D>, store: S, limits: ServerLimits) -> Self {
    Self::from_set_with_limits_and_idem(set, store, limits, IdemTable::default())
  }

  /// Builds a multi-socket KV RPC server bound to `set` with explicit [`ServerLimits`] and [`IdemTable`].
  pub fn from_set_with_limits_and_idem(
    set: PlainEndpointSet<D>,
    store: S,
    limits: ServerLimits,
    idem: IdemTable,
  ) -> Self {
    Self {
      server: KvRpcFrontend::Set(RpcSetServer::with_limits(set, limits)),
      handler: KvRpcHandler::with_idem(store, idem),
    }
  }

  /// Returns the local socket addresses bound by the underlying endpoint or endpoint set.
  pub fn local_addr_li(&self) -> RpcResult<Vec<SocketAddr>> {
    match &self.server {
      KvRpcFrontend::Single { addr, .. } => Ok(addr.iter().copied().collect()),
      KvRpcFrontend::Set(s) => s.local_addr_li(),
    }
  }

  /// Returns live admission, cancellation, and connection task counters.
  pub fn metrics(&self) -> ServerMetrics {
    match &self.server {
      KvRpcFrontend::Single { server, .. } => server.metrics(),
      KvRpcFrontend::Set(s) => s.metrics(),
    }
  }

  /// Returns the server-side idempotency table.
  pub fn idem_table(&self) -> &IdemTable {
    self.handler.idem_table()
  }

  /// Begins graceful hot-restart draining.
  pub fn begin_drain(&self) {
    match &self.server {
      KvRpcFrontend::Single { server, .. } => server.begin_drain(),
      KvRpcFrontend::Set(s) => s.begin_drain(),
    }
  }

  /// Serves incoming peer KV RPCs until draining or closure.
  pub async fn serve(&self) -> RpcResult<()> {
    match &self.server {
      KvRpcFrontend::Single { server, .. } => server.serve(self.handler.clone()).await,
      KvRpcFrontend::Set(s) => s.serve(self.handler.clone()).await,
    }
  }
}
