//! HI1_49 regression tests for cancellable idempotent waits mapping timeout
//! and cancellation to distinct wire status codes.

use std::{cell::RefCell, rc::Rc, time::Duration};

use anydb_kv_rpc::{
  KvLocalStore, KvPollCdcReq, KvPollCdcResp, KvPutReq, KvRpcErr, KvRpcHandler, KvScanItem,
  KvScanReq, KvTxnAbortReq, KvTxnCommitReq, KvTxnCommitResp, KvTxnDeleteRangeReq,
  KvTxnDeleteRangeResp, KvTxnGetReq, KvTxnGetResp, KvTxnLockReq, KvTxnLockResp, KvTxnPrepareReq,
  KvTxnPrepareResp, KvTxnScanReq, KvTxnScanResp, KvTxnStatusReq, KvTxnStatusResp,
  KvTxnUnlockPessReq, KvTxnUnlockReq, M_PUT, SVC_KV,
};
use anydb_spi_type::{DeadlineMs, Epoch, ShardId};
use hio::{spawn_local, time};
use hio_rpc::{
  AbortSource, CallCtx, ERR_CANCELED, ERR_DEADLINE_EXCEEDED, IdemBegin, IdemTable, MsgKind, RpcErr,
  RpcFrame, RpcResult, RpcStream, StreamRpcHandler, encode_msg, read_rpc_frame,
};
use hlc_clock::HlcTs;

#[derive(Clone)]
struct DummyKv;

impl KvLocalStore for DummyKv {
  async fn get(
    &self,
    _shard: ShardId,
    _epoch: Option<Epoch>,
    _key: &[u8],
  ) -> Result<Option<Vec<u8>>, KvRpcErr> {
    Ok(None)
  }

  async fn put(
    &self,
    _shard: ShardId,
    _epoch: Option<Epoch>,
    _key: Vec<u8>,
    _val: Vec<u8>,
  ) -> Result<(), KvRpcErr> {
    Ok(())
  }

  async fn delete(
    &self,
    _shard: ShardId,
    _epoch: Option<Epoch>,
    _key: Vec<u8>,
  ) -> Result<(), KvRpcErr> {
    Ok(())
  }

  async fn scan(
    &self,
    _shard: ShardId,
    _epoch: Option<Epoch>,
    _req: &KvScanReq,
  ) -> Result<Vec<KvScanItem>, KvRpcErr> {
    Ok(Vec::new())
  }

  async fn txn_prepare(
    &self,
    s: ShardId,
    _epoch: Option<Epoch>,
    _req: KvTxnPrepareReq,
  ) -> Result<KvTxnPrepareResp, KvRpcErr> {
    Err(KvRpcErr::NotHeld(s))
  }

  async fn txn_commit(
    &self,
    s: ShardId,
    _epoch: Option<Epoch>,
    _req: KvTxnCommitReq,
  ) -> Result<KvTxnCommitResp, KvRpcErr> {
    Err(KvRpcErr::NotHeld(s))
  }

  async fn txn_abort(
    &self,
    s: ShardId,
    _epoch: Option<Epoch>,
    _req: KvTxnAbortReq,
  ) -> Result<(), KvRpcErr> {
    Err(KvRpcErr::NotHeld(s))
  }

  async fn txn_status(
    &self,
    s: ShardId,
    _epoch: Option<Epoch>,
    _req: KvTxnStatusReq,
  ) -> Result<KvTxnStatusResp, KvRpcErr> {
    Err(KvRpcErr::NotHeld(s))
  }

  async fn txn_unlock(
    &self,
    s: ShardId,
    _epoch: Option<Epoch>,
    _req: KvTxnUnlockReq,
  ) -> Result<(), KvRpcErr> {
    Err(KvRpcErr::NotHeld(s))
  }

  async fn txn_get(
    &self,
    s: ShardId,
    _epoch: Option<Epoch>,
    _req: KvTxnGetReq,
  ) -> Result<KvTxnGetResp, KvRpcErr> {
    Err(KvRpcErr::NotHeld(s))
  }

  async fn txn_single_commit(
    &self,
    s: ShardId,
    _epoch: Option<Epoch>,
    _req: KvTxnPrepareReq,
    _ts: HlcTs,
  ) -> Result<KvTxnCommitResp, KvRpcErr> {
    Err(KvRpcErr::NotHeld(s))
  }

  async fn txn_scan(
    &self,
    s: ShardId,
    _epoch: Option<Epoch>,
    _req: KvTxnScanReq,
  ) -> Result<KvTxnScanResp, KvRpcErr> {
    Err(KvRpcErr::NotHeld(s))
  }

  async fn txn_lock(
    &self,
    s: ShardId,
    _epoch: Option<Epoch>,
    _req: KvTxnLockReq,
    _deadline: Option<DeadlineMs>,
  ) -> Result<KvTxnLockResp, KvRpcErr> {
    Err(KvRpcErr::NotHeld(s))
  }

  async fn txn_unlock_pess(
    &self,
    s: ShardId,
    _epoch: Option<Epoch>,
    _req: KvTxnUnlockPessReq,
  ) -> Result<(), KvRpcErr> {
    Err(KvRpcErr::NotHeld(s))
  }

  async fn txn_delete_range(
    &self,
    s: ShardId,
    _epoch: Option<Epoch>,
    _req: KvTxnDeleteRangeReq,
  ) -> Result<KvTxnDeleteRangeResp, KvRpcErr> {
    Err(KvRpcErr::NotHeld(s))
  }

  async fn poll_cdc(
    &self,
    s: ShardId,
    _epoch: Option<Epoch>,
    _req: KvPollCdcReq,
  ) -> Result<KvPollCdcResp, KvRpcErr> {
    Err(KvRpcErr::NotHeld(s))
  }
}

#[derive(Default)]
struct StreamState {
  buf: Vec<u8>,
  pos: usize,
}

struct MockStream {
  state: Rc<RefCell<StreamState>>,
}

impl RpcStream for MockStream {
  fn id(&self) -> u64 {
    1
  }

  async fn send_pair(&mut self, head: &[u8], body: &[u8], _finish: bool) -> RpcResult<()> {
    let mut state = self.state.borrow_mut();
    state.buf.extend_from_slice(head);
    state.buf.extend_from_slice(body);
    Ok(())
  }

  async fn recv_chunk_into(&mut self, dst: &mut [u8]) -> RpcResult<usize> {
    let mut state = self.state.borrow_mut();
    let start = state.pos;
    let n = (state.buf.len() - start).min(dst.len());
    dst[..n].copy_from_slice(&state.buf[start..start + n]);
    state.pos = start + n;
    Ok(n)
  }

  async fn recv_exact(&mut self, len: usize) -> RpcResult<Vec<u8>> {
    let mut out = vec![0_u8; len];
    self.recv_exact_into(&mut out).await?;
    Ok(out)
  }
}

fn put_request_frame(idem_key: u64) -> RpcFrame {
  let req = KvPutReq {
    shard_id: 0,
    epoch: Some(1),
    key: b"hi1-49".to_vec(),
    val: b"value".to_vec(),
  };
  RpcFrame::new(MsgKind::UnaryReq, SVC_KV, M_PUT, encode_msg(&req).unwrap())
    .with_timeout_ms(Some(5_000))
    .with_idem_key(Some(idem_key))
}

async fn read_response_frame(state: &Rc<RefCell<StreamState>>) -> RpcFrame {
  let mut reader = MockStream {
    state: Rc::clone(state),
  };
  read_rpc_frame(&mut reader).await.unwrap().unwrap()
}

#[hio::test]
async fn idem_wait_cancellable_maps_timeout_and_cancel() {
  let table = IdemTable::new(8, Duration::from_secs(30));
  let guard = match table.begin(11) {
    IdemBegin::Execute(guard) => guard,
    _ => panic!("expected first execution"),
  };

  let waiter = match table.begin(11) {
    IdemBegin::InFlight(waiter) => waiter,
    _ => panic!("expected in-flight waiter"),
  };
  let source = AbortSource::new();
  let deadline_ns = time::try_now_ns()
    .unwrap_or_default()
    .saturating_add(25_000_000);
  let ctx = CallCtx::new_ns(Some(deadline_ns), source.token(), Some(11));
  assert_eq!(waiter.wait_cancellable(&ctx).await, Err(RpcErr::Timeout));

  let waiter = match table.begin(11) {
    IdemBegin::InFlight(waiter) => waiter,
    _ => panic!("expected in-flight waiter"),
  };
  let source = AbortSource::new();
  let ctx = CallCtx::new_ns(None, source.token(), Some(11));
  let task = spawn_local(async move { waiter.wait_cancellable(&ctx).await });
  time::sleep(Duration::from_millis(10)).await;
  source.abort();
  assert_eq!(task.await.unwrap(), Err(RpcErr::Canceled));
  drop(guard);
}

#[hio::test]
async fn server_inflight_timeout_maps_to_deadline_exceeded() {
  let handler = KvRpcHandler::new(DummyKv);
  let table = handler.idem_table().clone();
  let idem_key = 0x1001;
  let guard = match table.begin(idem_key) {
    IdemBegin::Execute(guard) => guard,
    _ => panic!("expected first execution"),
  };
  let state = Rc::new(RefCell::new(StreamState::default()));
  let stream = MockStream {
    state: Rc::clone(&state),
  };
  let source = AbortSource::new();
  let deadline_ns = time::try_now_ns()
    .unwrap_or_default()
    .saturating_add(30_000_000);
  let ctx = CallCtx::new_ns(Some(deadline_ns), source.token(), Some(idem_key));
  handler
    .handle(ctx, put_request_frame(idem_key), stream)
    .await
    .unwrap();

  let resp = read_response_frame(&state).await;
  assert_eq!(resp.kind, MsgKind::RespErr);
  assert_eq!(resp.err_code, ERR_DEADLINE_EXCEEDED);
  drop(guard);
}

#[hio::test]
async fn server_inflight_cancel_maps_to_canceled() {
  let handler = KvRpcHandler::new(DummyKv);
  let table = handler.idem_table().clone();
  let idem_key = 0x1002;
  let guard = match table.begin(idem_key) {
    IdemBegin::Execute(guard) => guard,
    _ => panic!("expected first execution"),
  };
  let state = Rc::new(RefCell::new(StreamState::default()));
  let stream = MockStream {
    state: Rc::clone(&state),
  };
  let source = AbortSource::new();
  let ctx = CallCtx::new_ns(None, source.token(), Some(idem_key));
  let task_handler = handler.clone();
  let task = spawn_local(async move {
    task_handler
      .handle(ctx, put_request_frame(idem_key), stream)
      .await
  });
  time::sleep(Duration::from_millis(15)).await;
  source.abort();
  task.await.unwrap().unwrap();

  let resp = read_response_frame(&state).await;
  assert_eq!(resp.kind, MsgKind::RespErr);
  assert_eq!(resp.err_code, ERR_CANCELED);
  drop(guard);
}
