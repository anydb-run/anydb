//! Unit tests verifying `KvRpcHandler` `StreamRpcHandler<St>` and generic `C: RpcConn` clients.

use core::{
  cell::{Cell, RefCell},
  future::poll_fn,
  task::{Poll, Waker},
  time::Duration,
};
use std::{
  collections::{BTreeMap, VecDeque},
  net::{IpAddr, Ipv4Addr, SocketAddr},
  rc::Rc,
};

use anydb_cluster_route::ClusterRouter;
use anydb_cluster_topo::{OverrideReason, OwnerOverride, TopoView, single_endpoint_set};
use anydb_kv_rpc::{
  ClusterTxnCoord, KvLocalStore, KvPollCdcReq, KvPollCdcResp, KvReaderLease, KvReaderRegReq,
  KvReaderReleaseReq, KvReaderRenewReq, KvRpcClient, KvRpcErr, KvRpcHandler, KvScanItem, KvScanReq,
  KvTxnAbortReq, KvTxnBatchGetItem, KvTxnBatchGetLeasedReq, KvTxnBatchGetLeasedResp,
  KvTxnBatchGetReq, KvTxnBatchGetResp, KvTxnCommitReq, KvTxnCommitResp, KvTxnDeleteRangeReq,
  KvTxnDeleteRangeResp, KvTxnGetLeasedReq, KvTxnGetReq, KvTxnGetResp, KvTxnLockReq, KvTxnLockResp,
  KvTxnPrepareReq, KvTxnPrepareResp, KvTxnScanLeasedReq, KvTxnScanReq, KvTxnScanResp,
  KvTxnStatusReq, KvTxnStatusResp, KvTxnUnlockPessReq, KvTxnUnlockReq, LeasedScanCursor,
  SnapshotReader, TXN_GET_OK, TXN_SCAN_OK, TXN_STATUS_COMMITTED, TxnCommitCtx,
};
use anydb_spi_cluster::NodeRoleMask;
use anydb_spi_kv::{KeyRange, ShardFence, WriteCond, WriteItem, WriteOp};
use anydb_spi_type::{DeadlineMs, Epoch, NetClass, NodeId, PlaneMask, ShardId};
use hio::{PlatDriver, spawn_local, time::try_now_ns};
use hio_quic_plain::{PathTelemetry, PlainConn};
use hio_rpc::{
  AbortSource, CallCtx, PathMeta, PlaneMask as RpcPlaneMask, RpcConn, RpcErr, RpcResult, RpcStream,
  StreamRpcHandler, read_rpc_frame,
};
use hlc_clock::{HlcClock, HlcTs, WallClock};

#[derive(Clone)]
struct TestWallClock(Rc<Cell<u64>>);

impl WallClock for TestWallClock {
  fn now_ms(&self) -> u64 {
    self.0.get()
  }
}

#[derive(Default)]
struct HalfPipe {
  buf: VecDeque<u8>,
  fin: bool,
  reset_code: Option<u64>,
  waker: Option<Waker>,
}

#[derive(Default)]
struct PipeInner {
  a_to_b: RefCell<HalfPipe>,
  b_to_a: RefCell<HalfPipe>,
}

struct PipeStream {
  id: u64,
  is_a: bool,
  inner: Rc<PipeInner>,
}

impl PipeStream {
  fn pair(id: u64) -> (Self, Self) {
    let inner = Rc::new(PipeInner::default());
    (
      Self {
        id,
        is_a: true,
        inner: Rc::clone(&inner),
      },
      Self {
        id,
        is_a: false,
        inner,
      },
    )
  }

  fn send_half(&self) -> &RefCell<HalfPipe> {
    if self.is_a {
      &self.inner.a_to_b
    } else {
      &self.inner.b_to_a
    }
  }

  fn recv_half(&self) -> &RefCell<HalfPipe> {
    if self.is_a {
      &self.inner.b_to_a
    } else {
      &self.inner.a_to_b
    }
  }
}

impl RpcStream for PipeStream {
  fn id(&self) -> u64 {
    self.id
  }

  async fn send_pair(&mut self, head: &[u8], body: &[u8], finish: bool) -> RpcResult<()> {
    let mut half = self.send_half().borrow_mut();
    if half.reset_code.is_some() {
      return Err(RpcErr::Canceled);
    }
    half.buf.extend(head);
    half.buf.extend(body);
    if finish {
      half.fin = true;
    }
    if let Some(w) = half.waker.take() {
      w.wake();
    }
    Ok(())
  }

  async fn recv_chunk_into(&mut self, dst: &mut [u8]) -> RpcResult<usize> {
    if dst.is_empty() {
      return Ok(0);
    }
    poll_fn(|cx| {
      let mut half = self.recv_half().borrow_mut();
      if !half.buf.is_empty() {
        let mut n = 0;
        while n < dst.len() {
          if let Some(b) = half.buf.pop_front() {
            dst[n] = b;
            n += 1;
          } else {
            break;
          }
        }
        return Poll::Ready(Ok(n));
      }
      if half.reset_code.is_some() {
        return Poll::Ready(Err(RpcErr::Canceled));
      }
      if half.fin {
        return Poll::Ready(Ok(0));
      }
      half.waker = Some(cx.waker().clone());
      Poll::Pending
    })
    .await
  }

  async fn recv_exact(&mut self, len: usize) -> RpcResult<Vec<u8>> {
    let mut out = vec![0_u8; len];
    let mut off = 0;
    while off < len {
      let n = self.recv_chunk_into(&mut out[off..]).await?;
      if n == 0 {
        return Err(RpcErr::Closed);
      }
      off += n;
    }
    Ok(out)
  }

  fn reset(&mut self, code: u64) -> RpcResult<()> {
    let mut half = self.send_half().borrow_mut();
    half.reset_code = Some(code);
    half.fin = true;
    if let Some(w) = half.waker.take() {
      w.wake();
    }
    Ok(())
  }
}

struct PipeConn<H> {
  addr: SocketAddr,
  handler: H,
  closed: Rc<Cell<bool>>,
  next_id: Rc<Cell<u64>>,
}

impl<H: Clone> Clone for PipeConn<H> {
  fn clone(&self) -> Self {
    Self {
      addr: self.addr,
      handler: self.handler.clone(),
      closed: Rc::clone(&self.closed),
      next_id: Rc::clone(&self.next_id),
    }
  }
}

impl<H: StreamRpcHandler<PipeStream> + Clone + 'static> PipeConn<H> {
  fn new(addr: SocketAddr, handler: H) -> Self {
    Self {
      addr,
      handler,
      closed: Rc::new(Cell::new(false)),
      next_id: Rc::new(Cell::new(1)),
    }
  }
}

impl<H: StreamRpcHandler<PipeStream> + Clone + 'static> RpcConn for PipeConn<H> {
  type Stream = PipeStream;

  fn open_bidi(&self) -> RpcResult<Self::Stream> {
    if self.closed.get() {
      return Err(RpcErr::Closed);
    }
    let id = self.next_id.get();
    self.next_id.set(id.saturating_add(1));
    let (client_stream, mut server_stream) = PipeStream::pair(id);
    let handler = self.handler.clone();
    drop(spawn_local(async move {
      if let Ok(Some(first)) = read_rpc_frame(&mut server_stream).await {
        let deadline = first.timeout_ms.map(|ms| {
          try_now_ns()
            .unwrap_or_default()
            .saturating_add(ms.saturating_mul(1_000_000))
        });
        let abort = AbortSource::new();
        let ctx = CallCtx::new_ns(deadline, abort.token(), first.idem_key);
        let _ = handler.handle(ctx, first, server_stream).await;
      }
    }));
    Ok(client_stream)
  }

  fn is_peer_draining(&self) -> bool {
    false
  }

  fn is_closed(&self) -> bool {
    self.closed.get()
  }

  fn peer_addr(&self) -> SocketAddr {
    self.addr
  }

  fn telemetry(&self) -> PathTelemetry {
    PathTelemetry::default()
  }
}

type MemDataMap = BTreeMap<Vec<u8>, (Vec<u8>, HlcTs)>;
type MemStagedMap = BTreeMap<(u64, ShardId), Vec<(Vec<u8>, Vec<u8>)>>;

#[derive(Clone, Default)]
struct MemKvStore {
  data: Rc<RefCell<MemDataMap>>,
  staged: Rc<RefCell<MemStagedMap>>,
  next_token: Rc<Cell<u64>>,
  released_tokens: Rc<RefCell<Vec<u64>>>,
}

impl MemKvStore {
  fn read_key(&self, key: &[u8], read_ts: HlcTs) -> Option<(Vec<u8>, HlcTs)> {
    let data = self.data.borrow();
    let (val, ver) = data.get(key)?;
    if *ver <= read_ts {
      Some((val.clone(), *ver))
    } else {
      None
    }
  }

  fn scan_range(
    &self,
    start: &[u8],
    end: &[u8],
    reverse: bool,
    limit: usize,
    read_ts: HlcTs,
  ) -> Vec<KvScanItem> {
    let data = self.data.borrow();
    let mut rows: Vec<KvScanItem> = data
      .iter()
      .filter(|(k, (_, ver))| {
        *ver <= read_ts && k.as_slice() >= start && (end.is_empty() || k.as_slice() < end)
      })
      .map(|(k, (v, _))| KvScanItem {
        key: k.clone(),
        val: v.clone(),
      })
      .collect();
    if reverse {
      rows.reverse();
    }
    rows.truncate(limit);
    rows
  }
}

impl KvLocalStore for MemKvStore {
  async fn get(
    &self,
    _shard: ShardId,
    _epoch: Option<Epoch>,
    key: &[u8],
  ) -> Result<Option<Vec<u8>>, KvRpcErr> {
    Ok(self.data.borrow().get(key).map(|(v, _)| v.clone()))
  }

  async fn put(
    &self,
    _shard: ShardId,
    _epoch: Option<Epoch>,
    key: Vec<u8>,
    val: Vec<u8>,
  ) -> Result<(), KvRpcErr> {
    self
      .data
      .borrow_mut()
      .insert(key, (val, HlcTs::new(100, 0)));
    Ok(())
  }

  async fn delete(
    &self,
    _shard: ShardId,
    _epoch: Option<Epoch>,
    key: Vec<u8>,
  ) -> Result<(), KvRpcErr> {
    self.data.borrow_mut().remove(&key);
    Ok(())
  }

  async fn scan(
    &self,
    _shard: ShardId,
    _epoch: Option<Epoch>,
    req: &KvScanReq,
  ) -> Result<Vec<KvScanItem>, KvRpcErr> {
    Ok(self.scan_range(
      &req.start,
      &req.end,
      req.reverse,
      req.limit as usize,
      HlcTs::new(u64::MAX, u32::MAX),
    ))
  }

  async fn txn_prepare(
    &self,
    shard: ShardId,
    _epoch: Option<Epoch>,
    req: KvTxnPrepareReq,
  ) -> Result<KvTxnPrepareResp, KvRpcErr> {
    let items: Vec<(Vec<u8>, Vec<u8>)> =
      req.item_li.into_iter().map(|it| (it.key, it.val)).collect();
    self.staged.borrow_mut().insert((req.txn_id, shard), items);
    Ok(KvTxnPrepareResp {
      observed_ms: req.start_ms.saturating_add(1),
      observed_log: 0,
    })
  }

  async fn txn_commit(
    &self,
    shard: ShardId,
    _epoch: Option<Epoch>,
    req: KvTxnCommitReq,
  ) -> Result<KvTxnCommitResp, KvRpcErr> {
    let ts = HlcTs::new(req.commit_ms, req.commit_log);
    if let Some(items) = self.staged.borrow_mut().remove(&(req.txn_id, shard)) {
      let mut data = self.data.borrow_mut();
      for (k, v) in items {
        data.insert(k, (v, ts));
      }
    }
    Ok(KvTxnCommitResp {
      commit_ms: req.commit_ms,
      commit_log: req.commit_log,
    })
  }

  async fn txn_abort(
    &self,
    shard: ShardId,
    _epoch: Option<Epoch>,
    req: KvTxnAbortReq,
  ) -> Result<(), KvRpcErr> {
    self.staged.borrow_mut().remove(&(req.txn_id, shard));
    Ok(())
  }

  async fn txn_status(
    &self,
    _s: ShardId,
    _e: Option<Epoch>,
    _r: KvTxnStatusReq,
  ) -> Result<KvTxnStatusResp, KvRpcErr> {
    Ok(KvTxnStatusResp {
      status: TXN_STATUS_COMMITTED,
      commit_ms: 100,
      commit_log: 0,
      expire_ms: 0,
      hlc_now_ms: 100,
      primary_key: Vec::new(),
    })
  }

  async fn txn_unlock(
    &self,
    _s: ShardId,
    _e: Option<Epoch>,
    _r: KvTxnUnlockReq,
  ) -> Result<(), KvRpcErr> {
    Ok(())
  }

  async fn txn_get(
    &self,
    _shard: ShardId,
    _epoch: Option<Epoch>,
    req: KvTxnGetReq,
  ) -> Result<KvTxnGetResp, KvRpcErr> {
    let read_ts = HlcTs::new(req.read_ms, req.read_log);
    let (found, val, ver) = match self.read_key(&req.key, read_ts) {
      Some((v, ts)) => (true, v, ts),
      None => (false, Vec::new(), HlcTs::ZERO),
    };
    Ok(KvTxnGetResp {
      state: TXN_GET_OK,
      found,
      val,
      ver_ms: ver.physical_ms,
      ver_log: ver.logical,
      lock_txn_id: 0,
      lock_start_ms: 0,
      lock_start_log: 0,
      lock_primary: Vec::new(),
      lock_expire_ms: 0,
    })
  }

  async fn txn_batch_get(
    &self,
    _shard: ShardId,
    _epoch: Option<Epoch>,
    req: KvTxnBatchGetReq,
  ) -> Result<KvTxnBatchGetResp, KvRpcErr> {
    let read_ts = HlcTs::new(req.read_ms, req.read_log);
    let item_li = req
      .key_li
      .iter()
      .enumerate()
      .map(|(idx, k)| match self.read_key(k, read_ts) {
        Some((val, ver)) => KvTxnBatchGetItem {
          idx: idx as u32,
          found: true,
          val,
          ver_ms: ver.physical_ms,
          ver_log: ver.logical,
        },
        None => KvTxnBatchGetItem {
          idx: idx as u32,
          found: false,
          val: Vec::new(),
          ver_ms: 0,
          ver_log: 0,
        },
      })
      .collect();
    Ok(KvTxnBatchGetResp {
      item_li,
      lock_li: Vec::new(),
    })
  }

  async fn txn_single_commit(
    &self,
    _shard: ShardId,
    _epoch: Option<Epoch>,
    req: KvTxnPrepareReq,
    commit_ts: HlcTs,
  ) -> Result<KvTxnCommitResp, KvRpcErr> {
    let mut data = self.data.borrow_mut();
    for it in req.item_li {
      data.insert(it.key, (it.val, commit_ts));
    }
    Ok(KvTxnCommitResp {
      commit_ms: commit_ts.physical_ms,
      commit_log: commit_ts.logical,
    })
  }

  async fn txn_scan(
    &self,
    _shard: ShardId,
    _epoch: Option<Epoch>,
    req: KvTxnScanReq,
  ) -> Result<KvTxnScanResp, KvRpcErr> {
    let read_ts = HlcTs::new(req.read_ms, req.read_log);
    Ok(KvTxnScanResp {
      state: TXN_SCAN_OK,
      item_li: self.scan_range(
        &req.start,
        &req.end,
        req.reverse,
        req.limit as usize,
        read_ts,
      ),
      has_more: false,
      lock_key: Vec::new(),
      lock_txn_id: 0,
      lock_start_ms: 0,
      lock_start_log: 0,
      lock_primary: Vec::new(),
      lock_expire_ms: 0,
    })
  }

  async fn txn_lock(
    &self,
    s: ShardId,
    _e: Option<Epoch>,
    _r: KvTxnLockReq,
    _d: Option<DeadlineMs>,
  ) -> Result<KvTxnLockResp, KvRpcErr> {
    Err(KvRpcErr::NotHeld(s))
  }

  async fn txn_unlock_pess(
    &self,
    _s: ShardId,
    _e: Option<Epoch>,
    _r: KvTxnUnlockPessReq,
  ) -> Result<(), KvRpcErr> {
    Ok(())
  }

  async fn txn_delete_range(
    &self,
    s: ShardId,
    _e: Option<Epoch>,
    _r: KvTxnDeleteRangeReq,
  ) -> Result<KvTxnDeleteRangeResp, KvRpcErr> {
    Err(KvRpcErr::NotHeld(s))
  }

  async fn poll_cdc(
    &self,
    s: ShardId,
    _e: Option<Epoch>,
    _r: KvPollCdcReq,
  ) -> Result<KvPollCdcResp, KvRpcErr> {
    Err(KvRpcErr::NotHeld(s))
  }

  async fn reader_register(
    &self,
    shard: ShardId,
    epoch: Option<Epoch>,
    req: KvReaderRegReq,
  ) -> Result<KvReaderLease, KvRpcErr> {
    let token = self.next_token.get().saturating_add(1);
    self.next_token.set(token);
    Ok(KvReaderLease {
      shard_id: shard.0,
      epoch: epoch.unwrap_or(Epoch(1)).0,
      coverage_ver: 1,
      reader_id: req.reader_id,
      token,
      member: req.member,
      read_ms: req.read_ms,
      read_log: req.read_log,
      expire_ms: 100_000,
    })
  }

  async fn reader_renew(
    &self,
    _s: ShardId,
    _e: Option<Epoch>,
    req: KvReaderRenewReq,
  ) -> Result<KvReaderLease, KvRpcErr> {
    Ok(req.lease)
  }

  async fn reader_release(
    &self,
    _s: ShardId,
    _e: Option<Epoch>,
    req: KvReaderReleaseReq,
  ) -> Result<(), KvRpcErr> {
    self.released_tokens.borrow_mut().push(req.lease.token);
    Ok(())
  }

  async fn txn_get_leased(
    &self,
    s: ShardId,
    e: Option<Epoch>,
    r: KvTxnGetLeasedReq,
  ) -> Result<KvTxnGetResp, KvRpcErr> {
    let req = KvTxnGetReq {
      wire_ver: r.wire_ver,
      shard_id: r.lease.shard_id,
      epoch: Some(r.lease.epoch),
      key: r.key,
      read_ms: r.lease.read_ms,
      read_log: r.lease.read_log,
    };
    self.txn_get(s, e, req).await
  }

  async fn txn_scan_leased(
    &self,
    s: ShardId,
    e: Option<Epoch>,
    r: KvTxnScanLeasedReq,
  ) -> Result<KvTxnScanResp, KvRpcErr> {
    let req = KvTxnScanReq {
      wire_ver: r.wire_ver,
      shard_id: r.lease.shard_id,
      epoch: Some(r.lease.epoch),
      start: r.start,
      end: r.end,
      reverse: r.reverse,
      key_only: r.key_only,
      limit: r.limit,
      read_ms: r.lease.read_ms,
      read_log: r.lease.read_log,
    };
    self.txn_scan(s, e, req).await
  }

  async fn txn_batch_get_leased(
    &self,
    s: ShardId,
    e: Option<Epoch>,
    r: KvTxnBatchGetLeasedReq,
  ) -> Result<KvTxnBatchGetLeasedResp, KvRpcErr> {
    let req = KvTxnBatchGetReq {
      wire_ver: r.wire_ver,
      shard_id: r.lease.shard_id,
      epoch: Some(r.lease.epoch),
      read_ms: r.lease.read_ms,
      read_log: r.lease.read_log,
      key_li: r.key_li,
    };
    let resp = self.txn_batch_get(s, e, req).await?;
    Ok(KvTxnBatchGetLeasedResp {
      item_li: resp.item_li,
      lock_li: resp.lock_li,
    })
  }
}

fn pipe_addr(port: u16) -> SocketAddr {
  SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), port)
}

fn setup_remote_router(srv_addr: SocketAddr, shard_cnt: u32) -> ClusterRouter {
  let mut topo = TopoView::default();
  for (id, addr) in [(NodeId(1), pipe_addr(19101)), (NodeId(2), srv_addr)] {
    topo
      .join_member(
        id,
        1,
        single_endpoint_set(addr, NetClass::Private, PlaneMask::ALL).unwrap(),
        NodeRoleMask::DATA,
        DeadlineMs(id.0),
      )
      .unwrap();
    topo
      .activate_member(id, 1, NodeRoleMask::DATA, DeadlineMs(id.0 + 10))
      .unwrap();
  }
  for sid in 0..u64::from(shard_cnt) {
    let ver = topo.ver();
    topo
      .set_shard_override_at_ver(
        ShardId(sid),
        OwnerOverride {
          owner: NodeId(2),
          epoch: Epoch(1),
          expire_ms: None,
          reason: OverrideReason::Failover,
        },
        ver,
      )
      .unwrap();
  }
  ClusterRouter::new(NodeId(1), shard_cnt, topo).unwrap()
}

#[test]
fn plain_default_type_params_compile() {
  fn _accept_defaults(
    _client: Option<KvRpcClient<PlatDriver, MemKvStore>>,
    _coord: Option<ClusterTxnCoord<PlatDriver, MemKvStore, TestWallClock>>,
    _reader: Option<SnapshotReader<'_, PlatDriver, MemKvStore, TestWallClock>>,
    _cursor: Option<LeasedScanCursor<'_, '_, PlatDriver, MemKvStore, TestWallClock>>,
    _plain: Option<PlainConn<PlatDriver>>,
  ) {
  }
}

#[hio::test]
async fn kv_stream_rpc_handler_and_coord_work_over_pipe_conn() {
  let remote_store = MemKvStore::default();
  let handler = KvRpcHandler::new(remote_store.clone());
  let addr = pipe_addr(19102);
  let conn = PipeConn::new(addr, handler);
  let router = setup_remote_router(addr, 4);
  let local_store = MemKvStore::default();
  let client: Rc<KvRpcClient<PlatDriver, MemKvStore, PipeConn<KvRpcHandler<MemKvStore>>>> = Rc::new(
    KvRpcClient::new(router, local_store, Duration::from_secs(2), 2),
  );
  let meta = PathMeta::new(addr).with_planes(RpcPlaneMask::DATA);
  client.add_peer_paths(NodeId(2), [(meta, conn)]);
  assert!(client.has_live_peer(NodeId(2)));
  client
    .put(b"k-unary".to_vec(), b"v-unary".to_vec(), 1_000)
    .await
    .unwrap();
  assert_eq!(
    client.get(b"k-unary", 1_000).await.unwrap(),
    Some(b"v-unary".to_vec())
  );
  assert!(client.remote_rpc_cnt() >= 2);
  let now = Rc::new(Cell::new(1_000_u64));
  let clock = Rc::new(HlcClock::new(TestWallClock(Rc::clone(&now)), 500).unwrap());
  let coord = ClusterTxnCoord::new(Rc::clone(&client), Rc::clone(&clock), Rc::clone(&now));

  let t1 = client.route_key(b"k-a", 1_000).unwrap();
  let t2 = client.route_key(b"k-b", 1_000).unwrap();
  let mut fences = vec![ShardFence {
    shard: t1.shard,
    owner: t1.owner,
    epoch: Epoch(1),
  }];
  if t2.shard != t1.shard {
    fences.push(ShardFence {
      shard: t2.shard,
      owner: t2.owner,
      epoch: Epoch(1),
    });
  }
  let res = coord
    .commit_items(TxnCommitCtx {
      txn_id: coord.alloc_txn_id(),
      start_ts: clock.now().unwrap(),
      lock_ts_map: BTreeMap::new(),
      fence_li: fences,
      item_li: vec![
        WriteItem {
          key: b"k-a".to_vec(),
          op: WriteOp::Put(b"val-a".to_vec()),
          cond: WriteCond::None,
        },
        WriteItem {
          key: b"k-b".to_vec(),
          op: WriteOp::Put(b"val-b".to_vec()),
          cond: WriteCond::None,
        },
      ],
      txn_source: 0,
      deadline: None,
    })
    .await
    .unwrap();

  let latest = HlcTs::new(u64::MAX, u32::MAX);
  let batch = coord
    .batch_get_at(&[b"k-a", b"k-b"], latest, None)
    .await
    .unwrap();
  assert_eq!(
    batch,
    vec![Some(b"val-a".to_vec()), Some(b"val-b".to_vec())]
  );

  let mut reader = coord.open_reader(res.commit_ts, 5_000).unwrap();
  assert_eq!(
    reader.get(b"k-a", None).await.unwrap(),
    Some(b"val-a".to_vec())
  );
  let leased_batch = reader.batch_get(&[b"k-a", b"k-b"], None).await.unwrap();
  assert_eq!(
    leased_batch,
    vec![Some(b"val-a".to_vec()), Some(b"val-b".to_vec())]
  );
  let mut cursor = reader
    .scan_cursor(KeyRange::forward(b"k-".to_vec(), b"l".to_vec(), 8), None)
    .unwrap();
  let (rows, more) = cursor.next_page().await.unwrap();
  assert!(!more);
  assert!(rows.iter().any(|p| p.key == b"k-a" && p.val == b"val-a"));
  assert!(rows.iter().any(|p| p.key == b"k-b" && p.val == b"val-b"));
  reader.release().await.unwrap();
  assert!(!remote_store.released_tokens.borrow().is_empty());
}
