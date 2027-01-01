//! `hio_rpc` server adapter exposing shard-local KV and durable 2PC participant RPCs.

use std::{future::Future, net::SocketAddr};

use anydb_spi_type::{DeadlineMs, Epoch, ShardId};
use hio_exec::{Either, cold_pin, join_all, select};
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
    CONFIRM_ALL_CONFIRMED, KV_WIRE_VERSION, KvAck, KvDeleteReq, KvGetReq, KvGetResp,
    KvIdemQueryReq, KvIdemQueryResp, KvPutReq, KvRpcErr, KvScanItem, KvScanReq, KvScanResp,
    KvTxnAbortReq, KvTxnBatchGetReq, KvTxnBatchGetResp, KvTxnCleanupReq, KvTxnCleanupResp,
    KvTxnCommitReq, KvTxnCommitResp, KvTxnConfirmShardsReq, KvTxnConfirmShardsResp,
    KvTxnDeleteRangeReq, KvTxnDeleteRangeResp, KvTxnGetReq, KvTxnGetResp, KvTxnLockReq,
    KvTxnLockResp, KvTxnMultiBatchGetReq, KvTxnMultiBatchGetResp, KvTxnPrepareReq,
    KvTxnPrepareResp, KvTxnRegisterShardsReq, KvTxnScanReq, KvTxnScanResp, KvTxnShardBatchGetResp,
    KvTxnStatusReq, KvTxnStatusResp, KvTxnUnlockPessReq, KvTxnUnlockReq, M_DELETE, M_GET,
    M_POLL_CDC, M_PUT, M_QUERY_IDEM, M_READER_REGISTER, M_READER_RELEASE, M_READER_RENEW,
    M_READER_REPORT_SAFE, M_SCAN, M_TXN_ABORT, M_TXN_BATCH_GET, M_TXN_BATCH_GET_LEASED,
    M_TXN_CLEANUP, M_TXN_COMMIT, M_TXN_CONFIRM_SHARDS, M_TXN_DELETE_RANGE, M_TXN_GET,
    M_TXN_GET_LEASED, M_TXN_LOCK, M_TXN_MULTI_BATCH_GET, M_TXN_PREPARE, M_TXN_REGISTER_SHARDS,
    M_TXN_SCAN, M_TXN_SCAN_LEASED, M_TXN_STATUS, M_TXN_UNLOCK, M_TXN_UNLOCK_PESS, SVC_KV,
    encode_err, validate_batch_get_len,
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

macro_rules! local_store_unsupported_methods {
  ($($name:ident($req:ty) -> $resp:ty, $label:literal);+ $(;)?) => { $(
    /// Default unsupported shard-local RPC stub returning [`KvRpcErr::Internal`].
    fn $name(
      &self,
      shard: ShardId,
      _epoch: Option<Epoch>,
      _req: $req,
    ) -> impl Future<Output = Result<$resp, KvRpcErr>> {
      async move { unsupported_err($label, shard) }
    }
  )+ };
}

macro_rules! local_store_ref_methods {
  ($($name:ident -> $owned:ident($req:ty, $resp:ty)),+ $(,)?) => { $(
    /// Borrowed local-dispatch variant avoiding request cloning on local hits.
    fn $name(
      &self,
      shard: ShardId,
      epoch: Option<Epoch>,
      req: &$req,
    ) -> impl Future<Output = Result<$resp, KvRpcErr>> {
      self.$owned(shard, epoch, req.clone())
    }
  )+ };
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

  local_store_unsupported_methods!(
    txn_batch_get(KvTxnBatchGetReq) -> KvTxnBatchGetResp, "txn_batch_get";
    reader_register(KvReaderRegReq) -> KvReaderLease, "reader lease";
    reader_renew(KvReaderRenewReq) -> KvReaderLease, "reader lease";
    reader_release(KvReaderReleaseReq) -> (), "reader lease";
    reader_report_safe(KvMemberSafeReportReq) -> KvMemberSafeReportResp, "member safe-point report";
    txn_get_leased(KvTxnGetLeasedReq) -> KvTxnGetResp, "leased txn_get";
    txn_scan_leased(KvTxnScanLeasedReq) -> KvTxnScanResp, "leased txn_scan";
    txn_batch_get_leased(KvTxnBatchGetLeasedReq) -> KvTxnBatchGetLeasedResp, "leased txn_batch_get";
  );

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

  local_store_ref_methods!(
    txn_get_ref -> txn_get(KvTxnGetReq, KvTxnGetResp),
    txn_batch_get_ref -> txn_batch_get(KvTxnBatchGetReq, KvTxnBatchGetResp),
    txn_scan_ref -> txn_scan(KvTxnScanReq, KvTxnScanResp),
    txn_get_leased_ref -> txn_get_leased(KvTxnGetLeasedReq, KvTxnGetResp),
    txn_batch_get_leased_ref -> txn_batch_get_leased(
      KvTxnBatchGetLeasedReq,
      KvTxnBatchGetLeasedResp
    ),
    txn_scan_leased_ref -> txn_scan_leased(KvTxnScanLeasedReq, KvTxnScanResp),
  );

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
    // Heap-box the per-request handler outside the caller frame so `hio_rpc`'s
    // `spawn_conn_task` / `select` state machines stay within the 512 KiB debug stack.
    cold_pin(|| self.handle_inner(ctx, first, stream)).await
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
      return send_ctx_err(&mut stream, first.method_id, matches!(err, RpcErr::Timeout)).await;
    }
    if first.method_id == M_QUERY_IDEM {
      let req: KvIdemQueryReq = match decode_msg(&first.payload) {
        Ok(r) => r,
        Err(err) => return send_kv_err(&mut stream, M_QUERY_IDEM, 400, &err.to_string()).await,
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
      loop {
        if let Err(err) = ctx.check() {
          return send_ctx_err(&mut stream, first.method_id, matches!(err, RpcErr::Timeout)).await;
        }
        match self.idem.begin(idem_key) {
          IdemBegin::Cached(outcome) => {
            return send_idem_outcome(&mut stream, first.method_id, outcome).await;
          }
          IdemBegin::InFlight(waiter) => match waiter.wait_cancellable(&ctx).await {
            Ok(Some(outcome)) => {
              return send_idem_outcome(&mut stream, first.method_id, outcome).await;
            }
            // Prior executor aborted without committing; re-check budget and re-acquire slot.
            Ok(None) => continue,
            Err(err) => {
              let (code, msg) = idem_wait_error(err);
              return send_kv_err(&mut stream, first.method_id, code, msg).await;
            }
          },
          IdemBegin::Execute(guard) => break Some(guard),
          IdemBegin::Full => {
            return send_kv_err(
              &mut stream,
              first.method_id,
              ERR_OVERLOADED,
              "idempotency table full",
            )
            .await;
          }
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
      return send_ctx_err(&mut stream, first.method_id, ctx.is_expired()).await;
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

async fn send_kv_err<St: RpcStream>(
  stream: &mut St,
  method_id: u32,
  code: u16,
  msg: &str,
) -> RpcResult<()> {
  send_rpc_err(stream, SVC_KV, method_id, code, msg).await
}

async fn send_idem_outcome<St: RpcStream>(
  stream: &mut St,
  method_id: u32,
  outcome: IdemOutcome,
) -> RpcResult<()> {
  match outcome {
    IdemOutcome::Ok(payload) => send_ok(stream, method_id, payload).await,
    IdemOutcome::Err { code, msg } => send_kv_err(stream, method_id, code, &msg).await,
  }
}

async fn send_ctx_err<St: RpcStream>(
  stream: &mut St,
  method_id: u32,
  expired: bool,
) -> RpcResult<()> {
  let (code, msg) = if expired {
    (ERR_DEADLINE_EXCEEDED, "deadline exceeded")
  } else {
    (ERR_CANCELED, "request canceled")
  };
  send_kv_err(stream, method_id, code, msg).await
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
  decode_msg(payload).map_err(|e| KvRpcErr::Internal(e.to_string().into()))
}

fn enc<T: Encode>(resp: &T) -> Result<Vec<u8>, KvRpcErr> {
  encode_msg(resp).map_err(|e| KvRpcErr::Internal(e.to_string().into()))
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
    (leased_ack $req:ty, $method:ident) => {{
      let r: $req = dec(payload)?;
      check_wire_ver(r.wire_ver)?;
      let (s, e) = (ShardId(r.lease.shard_id), Some(Epoch(r.lease.epoch)));
      store.$method(s, e, r).await?;
      ack_ok()
    }};
  }

  match method_id {
    M_GET => {
      let r: KvGetReq = dec(payload)?;
      let val = store
        .get(ShardId(r.shard_id), r.epoch.map(Epoch), &r.key)
        .await?;
      enc(&KvGetResp {
        found: val.is_some(),
        val: val.unwrap_or_default(),
      })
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
    M_TXN_MULTI_BATCH_GET => handle_multi_batch_get(store, dec(payload)?).await,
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
    M_READER_RELEASE => rpc_resp!(leased_ack KvReaderReleaseReq, reader_release),
    M_TXN_GET_LEASED => rpc_resp!(leased KvTxnGetLeasedReq, txn_get_leased),
    M_TXN_BATCH_GET_LEASED => rpc_resp!(leased KvTxnBatchGetLeasedReq, txn_batch_get_leased),
    M_TXN_SCAN_LEASED => rpc_resp!(leased KvTxnScanLeasedReq, txn_scan_leased),
    M_READER_REPORT_SAFE => rpc_resp!(ver KvMemberSafeReportReq, reader_report_safe),
    _ => Err(KvRpcErr::Internal(
      format!("unknown kv method {method_id}").into(),
    )),
  }
}

async fn handle_multi_batch_get<S: KvLocalStore>(
  store: &S,
  req: KvTxnMultiBatchGetReq,
) -> Result<Vec<u8>, KvRpcErr> {
  check_wire_ver(req.wire_ver)?;
  let mut total = 0_usize;
  let small = req.shard_li.len() <= 16;
  for (i, sub) in req.shard_li.iter().enumerate() {
    total = total.saturating_add(sub.key_li.len());
    if small && req.shard_li[..i].iter().any(|p| p.shard_id == sub.shard_id) {
      return Err(KvRpcErr::Internal(
        format!("duplicate shard_id {} in multi_batch_get", sub.shard_id).into(),
      ));
    }
  }
  validate_batch_get_len(total)?;
  if !small {
    let mut ids: Vec<u64> = req.shard_li.iter().map(|s| s.shard_id).collect();
    ids.sort_unstable();
    if let Some(pair) = ids.windows(2).find(|w| w[0] == w[1]) {
      return Err(KvRpcErr::Internal(
        format!("duplicate shard_id {} in multi_batch_get", pair[0]).into(),
      ));
    }
  }
  let (wire_ver, read_ms, read_log) = (req.wire_ver, req.read_ms, req.read_log);
  let shard_li = join_all(req.shard_li.into_iter().map(|sub| async move {
    let sub_req = KvTxnBatchGetReq {
      wire_ver,
      shard_id: sub.shard_id,
      epoch: sub.epoch,
      read_ms,
      read_log,
      key_li: sub.key_li,
    };
    let (err_code, err_msg, item_li, lock_li) = match store
      .txn_batch_get_ref(ShardId(sub.shard_id), sub.epoch.map(Epoch), &sub_req)
      .await
    {
      Ok(resp) => (0, String::new(), resp.item_li, resp.lock_li),
      Err(err) => {
        let (code, msg) = encode_err(&err);
        (code, msg, Vec::new(), Vec::new())
      }
    };
    KvTxnShardBatchGetResp {
      shard_id: sub.shard_id,
      err_code,
      err_msg,
      item_li,
      lock_li,
    }
  }))
  .await;
  enc(&KvTxnMultiBatchGetResp { shard_li })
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
