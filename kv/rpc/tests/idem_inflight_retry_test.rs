//! Regression tests verifying waiting KV RPC retries re-acquire and execute
//! after an in-flight attempt drops its `IdemGuard` without committing.

use std::{
  cell::{Cell, RefCell},
  rc::Rc,
  time::Duration,
};

use anydb_kv_rpc::{
  ERR_UNAVAILABLE, IDEM_DONE_OK, KvAck, KvLocalStore, KvPollCdcReq, KvPollCdcResp, KvPutReq,
  KvRpcErr, KvRpcHandler, KvScanItem, KvScanReq, KvTxnAbortReq, KvTxnCommitReq, KvTxnCommitResp,
  KvTxnDeleteRangeReq, KvTxnDeleteRangeResp, KvTxnGetReq, KvTxnGetResp, KvTxnLockReq,
  KvTxnLockResp, KvTxnPrepareReq, KvTxnPrepareResp, KvTxnScanReq, KvTxnScanResp, KvTxnStatusReq,
  KvTxnStatusResp, KvTxnUnlockPessReq, KvTxnUnlockReq, M_PUT, SVC_KV,
};
use anydb_spi_type::{DeadlineMs, Epoch, ShardId};
use hio::{spawn_local, time};
use hio_exec::join;
use hio_rpc::{
  AbortSource, CallCtx, ERR_CANCELED, IdemBegin, MsgKind, RpcFrame, RpcResult, RpcStream,
  StreamRpcHandler, decode_msg, encode_msg, read_rpc_frame,
};
use hlc_clock::HlcTs;

type StoredKvPair = (Vec<u8>, Vec<u8>);
type StoredKv = Rc<RefCell<Option<StoredKvPair>>>;

#[derive(Clone, Default)]
struct RetryableKv {
  put_calls: Rc<Cell<u32>>,
  fail_first_put: Rc<Cell<bool>>,
  first_delay: Duration,
  retry_delay: Duration,
  stored: StoredKv,
}

impl RetryableKv {
  fn new(fail_first_put: bool, first_delay: Duration, retry_delay: Duration) -> Self {
    Self {
      put_calls: Rc::new(Cell::new(0)),
      fail_first_put: Rc::new(Cell::new(fail_first_put)),
      first_delay,
      retry_delay,
      stored: Rc::new(RefCell::new(None)),
    }
  }
}

impl KvLocalStore for RetryableKv {
  async fn get(
    &self,
    _shard: ShardId,
    _epoch: Option<Epoch>,
    _key: &[u8],
  ) -> Result<Option<Vec<u8>>, KvRpcErr> {
    Ok(self.stored.borrow().as_ref().map(|(_, v)| v.clone()))
  }

  async fn put(
    &self,
    _shard: ShardId,
    _epoch: Option<Epoch>,
    key: Vec<u8>,
    val: Vec<u8>,
  ) -> Result<(), KvRpcErr> {
    let call = self.put_calls.get().saturating_add(1);
    self.put_calls.set(call);
    if call == 1 && self.fail_first_put.get() {
      if !self.first_delay.is_zero() {
        time::sleep(self.first_delay).await;
      }
      return Err(KvRpcErr::Unavailable("transient".into()));
    }
    if !self.retry_delay.is_zero() {
      time::sleep(self.retry_delay).await;
    }
    *self.stored.borrow_mut() = Some((key, val));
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

fn put_request_frame(idem_key: u64, key: &[u8], val: &[u8]) -> RpcFrame {
  let req = KvPutReq {
    shard_id: 0,
    epoch: Some(1),
    key: key.to_vec(),
    val: val.to_vec(),
  };
  RpcFrame::new(MsgKind::UnaryReq, SVC_KV, M_PUT, encode_msg(&req).unwrap())
    .with_timeout_ms(Some(5_000))
    .with_idem_key(Some(idem_key))
}

fn call_ctx(idem_key: u64, timeout_ms: u64, source: &AbortSource) -> CallCtx {
  let deadline_ns = time::try_now_ns()
    .unwrap_or_default()
    .saturating_add(timeout_ms.saturating_mul(1_000_000));
  CallCtx::new_ns(Some(deadline_ns), source.token(), Some(idem_key))
}

async fn read_response_frame(state: &Rc<RefCell<StreamState>>) -> RpcFrame {
  let mut reader = MockStream {
    state: Rc::clone(state),
  };
  read_rpc_frame(&mut reader).await.unwrap().unwrap()
}

#[hio::test]
async fn inflight_abort_allows_waiting_retry_to_take_over_and_succeed() {
  let store = RetryableKv::new(true, Duration::from_millis(40), Duration::ZERO);
  let handler = KvRpcHandler::new(store.clone());
  let idem_key = 0x2001;

  let state1 = Rc::new(RefCell::new(StreamState::default()));
  let stream1 = MockStream {
    state: Rc::clone(&state1),
  };
  let src1 = AbortSource::new();
  let ctx1 = call_ctx(idem_key, 5_000, &src1);
  let h1 = handler.clone();
  let t1 = spawn_local(async move {
    h1.handle(
      ctx1,
      put_request_frame(idem_key, b"k-retry", b"v-retry"),
      stream1,
    )
    .await
  });

  // Let attempt 1 enter `dispatch_shielded` and park inside `put`.
  time::sleep(Duration::from_millis(10)).await;

  let state2 = Rc::new(RefCell::new(StreamState::default()));
  let stream2 = MockStream {
    state: Rc::clone(&state2),
  };
  let src2 = AbortSource::new();
  let ctx2 = call_ctx(idem_key, 5_000, &src2);
  let h2 = handler.clone();
  let t2 = spawn_local(async move {
    h2.handle(
      ctx2,
      put_request_frame(idem_key, b"k-retry", b"v-retry"),
      stream2,
    )
    .await
  });

  let (r1, r2) = join(t1, t2).await;
  r1.unwrap().unwrap();
  r2.unwrap().unwrap();

  let resp1 = read_response_frame(&state1).await;
  assert_eq!(resp1.kind, MsgKind::RespErr);
  assert_eq!(resp1.err_code, ERR_UNAVAILABLE);

  let resp2 = read_response_frame(&state2).await;
  assert_eq!(resp2.kind, MsgKind::RespOk);
  let ack: KvAck = decode_msg(&resp2.payload).unwrap();
  assert!(ack.ok);

  assert_eq!(store.put_calls.get(), 2);
  assert_eq!(
    *store.stored.borrow(),
    Some((b"k-retry".to_vec(), b"v-retry".to_vec()))
  );
  assert_eq!(
    handler.idem_table().query_status(idem_key).state,
    IDEM_DONE_OK
  );
}

#[hio::test]
async fn inflight_abort_multiple_waiters_serialize_and_reuse_outcome() {
  let store = RetryableKv::new(true, Duration::from_millis(40), Duration::from_millis(20));
  let handler = KvRpcHandler::new(store.clone());
  let idem_key = 0x2002;

  let state1 = Rc::new(RefCell::new(StreamState::default()));
  let stream1 = MockStream {
    state: Rc::clone(&state1),
  };
  let src1 = AbortSource::new();
  let ctx1 = call_ctx(idem_key, 5_000, &src1);
  let h1 = handler.clone();
  let t1 = spawn_local(async move {
    h1.handle(
      ctx1,
      put_request_frame(idem_key, b"k-multi", b"v-multi"),
      stream1,
    )
    .await
  });

  time::sleep(Duration::from_millis(10)).await;

  let state2 = Rc::new(RefCell::new(StreamState::default()));
  let stream2 = MockStream {
    state: Rc::clone(&state2),
  };
  let src2 = AbortSource::new();
  let ctx2 = call_ctx(idem_key, 5_000, &src2);
  let h2 = handler.clone();
  let t2 = spawn_local(async move {
    h2.handle(
      ctx2,
      put_request_frame(idem_key, b"k-multi", b"v-multi"),
      stream2,
    )
    .await
  });

  let state3 = Rc::new(RefCell::new(StreamState::default()));
  let stream3 = MockStream {
    state: Rc::clone(&state3),
  };
  let src3 = AbortSource::new();
  let ctx3 = call_ctx(idem_key, 5_000, &src3);
  let h3 = handler.clone();
  let t3 = spawn_local(async move {
    h3.handle(
      ctx3,
      put_request_frame(idem_key, b"k-multi", b"v-multi"),
      stream3,
    )
    .await
  });

  let (r1, (r2, r3)) = join(t1, join(t2, t3)).await;
  r1.unwrap().unwrap();
  r2.unwrap().unwrap();
  r3.unwrap().unwrap();

  let resp2 = read_response_frame(&state2).await;
  assert_eq!(resp2.kind, MsgKind::RespOk);
  let ack2: KvAck = decode_msg(&resp2.payload).unwrap();
  assert!(ack2.ok);

  let resp3 = read_response_frame(&state3).await;
  assert_eq!(resp3.kind, MsgKind::RespOk);
  let ack3: KvAck = decode_msg(&resp3.payload).unwrap();
  assert!(ack3.ok);

  // One execution by the failed attempt plus exactly one takeover execution.
  assert_eq!(store.put_calls.get(), 2);
}

#[hio::test]
async fn inflight_abort_after_cancel_rechecks_ctx_before_reexecute() {
  let store = RetryableKv::new(false, Duration::ZERO, Duration::ZERO);
  let handler = KvRpcHandler::new(store.clone());
  let table = handler.idem_table().clone();
  let idem_key = 0x2003;

  let guard = match table.begin(idem_key) {
    IdemBegin::Execute(guard) => guard,
    _ => panic!("expected initial execute guard"),
  };

  let state = Rc::new(RefCell::new(StreamState::default()));
  let stream = MockStream {
    state: Rc::clone(&state),
  };
  let src = AbortSource::new();
  let ctx = CallCtx::new_ns(None, src.token(), Some(idem_key));
  let h = handler.clone();
  let t = spawn_local(async move {
    h.handle(
      ctx,
      put_request_frame(idem_key, b"k-cancel", b"v-cancel"),
      stream,
    )
    .await
  });

  time::sleep(Duration::from_millis(15)).await;
  // Drop the prior guard and cancel before the waiter is polled again so it
  // wakes with `Ok(None)` and must abort on the loop-top `ctx.check()`.
  drop(guard);
  src.abort();
  t.await.unwrap().unwrap();

  let resp = read_response_frame(&state).await;
  assert_eq!(resp.kind, MsgKind::RespErr);
  assert_eq!(resp.err_code, ERR_CANCELED);
  assert_eq!(store.put_calls.get(), 0);
}
