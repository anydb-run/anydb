//! Regression tests ensuring per-stream RPC timeouts invalidate and reconnect
//! shared multiplexed connections without aborting concurrent sibling requests.

use core::{
  cell::{Cell, RefCell},
  future::Future,
  time::Duration,
};
use std::{
  error::Error,
  net::{IpAddr, Ipv4Addr, SocketAddr},
  rc::Rc,
};

use anydb_mock_obj::MemObjStore;
use anydb_obj_server::{
  IDEM_DONE_ERR, IDEM_DONE_OK, IDEM_UNKNOWN, ObjPeerConn, ObjRpcHandler, ObjRpcServer,
  PeerObjClient, PoolSlotHandle,
};
use anydb_spi_obj::{
  DeleteCond, ListPage, ListPageReq, ObjData, ObjErr, ObjKey, ObjMeta, ObjResult, ObjStore,
  ObjStreamStore, PutCond, RangeSpec, StreamGetReq, StreamPutInit, UnsupportedPinned,
};
use anydb_spi_type::Epoch;
use hio::{PlatDriver, current_net_core, spawn_local, time::sleep};
use hio_exec::{join, join_all};
use hio_quic_plain::{DcidRoute, PlainCfg, PlainEndpoint, PlainMode, PlainStream};
use hio_rpc::{
  CallCtx, RpcFrame, RpcHandler, RpcResult, RpcServerCore, ServerLimits, StreamRpcHandler,
};

const VOL_UUID: [u8; 16] = [0x42_u8; 16];

fn loopback() -> SocketAddr {
  SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0)
}

#[derive(Clone)]
struct DelayedMemStore {
  inner: MemObjStore,
  slow_put_key: Rc<str>,
  slow_put_delay: Duration,
  fast_put_delay: Duration,
  get_delay: Duration,
  fast_put_cnt: Rc<Cell<usize>>,
}

impl DelayedMemStore {
  fn new(
    slow_put_key: &str,
    slow_put_delay: Duration,
    fast_put_delay: Duration,
    get_delay: Duration,
  ) -> Self {
    Self {
      inner: MemObjStore::new(),
      slow_put_key: Rc::from(slow_put_key),
      slow_put_delay,
      fast_put_delay,
      get_delay,
      fast_put_cnt: Rc::new(Cell::new(0)),
    }
  }
}

impl ObjStore for DelayedMemStore {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    if key.as_str() == self.slow_put_key.as_ref() {
      sleep(self.slow_put_delay).await;
      return self.inner.put(key, data, cond).await;
    }
    if !self.fast_put_delay.is_zero() {
      sleep(self.fast_put_delay).await;
    }
    let meta = self.inner.put(key, data, cond).await?;
    self.fast_put_cnt.set(self.fast_put_cnt.get() + 1);
    Ok(meta)
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    if !self.get_delay.is_zero() {
      sleep(self.get_delay).await;
    }
    self.inner.get(key).await
  }

  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    self.inner.range_read(key, range).await
  }

  async fn head(&self, key: &ObjKey) -> ObjResult<ObjMeta> {
    self.inner.head(key).await
  }

  async fn delete(&self, key: &ObjKey, cond: DeleteCond) -> ObjResult<bool> {
    self.inner.delete(key, cond).await
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self.inner.fence_epoch(scope, epoch).await
  }

  async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
    self.inner.list_page(req).await
  }
}

impl ObjStreamStore for DelayedMemStore {
  type PinnedFile = UnsupportedPinned;

  async fn put_stream<F, Fut>(&self, init: StreamPutInit, next_chunk: F) -> ObjResult<ObjMeta>
  where
    F: FnMut() -> Fut,
    Fut: Future<Output = ObjResult<Option<Vec<u8>>>>,
  {
    self.inner.put_stream(init, next_chunk).await
  }

  async fn get_stream<F, Fut>(&self, req: StreamGetReq, on_chunk: F) -> ObjResult<u64>
  where
    F: FnMut(Vec<u8>) -> Fut,
    Fut: Future<Output = ObjResult<()>>,
  {
    self.inner.get_stream(req, on_chunk).await
  }
}

#[derive(Clone)]
struct TransientErrStore {
  inner: MemObjStore,
  mode: Rc<Cell<u8>>,
}

impl TransientErrStore {
  fn new() -> Self {
    Self {
      inner: MemObjStore::new(),
      mode: Rc::new(Cell::new(0)),
    }
  }
}

impl ObjStore for TransientErrStore {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    match self.mode.get() {
      1 => Err(ObjErr::QuorumUnavailable("wal quorum commit failed")),
      2 => Err(ObjErr::VersionConflict {
        expected: 1,
        actual: 2,
      }),
      _ => self.inner.put(key, data, cond).await,
    }
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    self.inner.get(key).await
  }

  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    self.inner.range_read(key, range).await
  }

  async fn head(&self, key: &ObjKey) -> ObjResult<ObjMeta> {
    self.inner.head(key).await
  }

  async fn delete(&self, key: &ObjKey, cond: DeleteCond) -> ObjResult<bool> {
    self.inner.delete(key, cond).await
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self.inner.fence_epoch(scope, epoch).await
  }

  async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
    self.inner.list_page(req).await
  }
}

impl ObjStreamStore for TransientErrStore {
  type PinnedFile = UnsupportedPinned;

  async fn put_stream<F, Fut>(&self, init: StreamPutInit, next_chunk: F) -> ObjResult<ObjMeta>
  where
    F: FnMut() -> Fut,
    Fut: Future<Output = ObjResult<Option<Vec<u8>>>>,
  {
    self.inner.put_stream(init, next_chunk).await
  }

  async fn get_stream<F, Fut>(&self, req: StreamGetReq, on_chunk: F) -> ObjResult<u64>
  where
    F: FnMut(Vec<u8>) -> Fut,
    Fut: Future<Output = ObjResult<()>>,
  {
    self.inner.get_stream(req, on_chunk).await
  }
}

#[derive(Clone)]
struct StreamAdapter<H>(H);

impl<H> StreamRpcHandler<PlainStream<PlatDriver>> for StreamAdapter<H>
where
  H: RpcHandler<PlatDriver>,
{
  fn handle(
    &self,
    ctx: CallCtx,
    first: RpcFrame,
    stream: PlainStream<PlatDriver>,
  ) -> impl Future<Output = RpcResult<()>> {
    self.0.handle(ctx, first, stream)
  }
}

#[hio::test]
async fn unary_timeout_reconnects_and_completes_concurrent_sibling_puts()
-> Result<(), Box<dyn Error>> {
  let slow_key_str = "mux/slow-timeout";
  let store = DelayedMemStore::new(
    slow_key_str,
    Duration::from_millis(260),
    Duration::from_millis(120),
    Duration::from_millis(120),
  );
  let fast_put_cnt = Rc::clone(&store.fast_put_cnt);
  let seeded_key = ObjKey::parse("mux/seeded")?;
  store
    .inner
    .put(&seeded_key, b"seeded-payload", PutCond::if_absent())
    .await?;

  let srv_ep = PlainEndpoint::bind(
    current_net_core(),
    loopback(),
    PlainCfg::new(DcidRoute::new(0, 91)).with_mode(PlainMode::Crc32c),
  )?;
  let addr = srv_ep.local_addr()?;
  let pool_handle = PoolSlotHandle::new();
  pool_handle.set_pool(store.clone());
  let srv = Rc::new(ObjRpcServer::new_multi_with_pool_handle(
    srv_ep,
    vec![(store.clone(), VOL_UUID)],
    pool_handle,
  )?);
  let srv_run = Rc::clone(&srv);
  let srv_task = spawn_local(async move {
    let _ = srv_run.serve().await;
  });

  let cli_ep = Rc::new(PlainEndpoint::bind(
    current_net_core(),
    loopback(),
    PlainCfg::new(DcidRoute::new(0, 92)).with_mode(PlainMode::Crc32c),
  )?);
  let peer_conn = Rc::new(ObjPeerConn::disconnected(cli_ep, addr));

  // Verify both Pool and Volume clients sharing one ObjPeerConn reconnect on timeout
  // without disturbing concurrent sibling calls.
  let slow_pool: PeerObjClient<PlatDriver> =
    PeerObjClient::remote_pool_reconnect(Rc::clone(&peer_conn), Duration::from_millis(60));
  let fast_pool: PeerObjClient<PlatDriver> =
    PeerObjClient::remote_pool_reconnect(Rc::clone(&peer_conn), Duration::from_secs(2));
  let slow_vol: PeerObjClient<PlatDriver> =
    PeerObjClient::remote_reconnect(Rc::clone(&peer_conn), VOL_UUID, Duration::from_millis(60));
  let fast_vol: PeerObjClient<PlatDriver> =
    PeerObjClient::remote_reconnect(Rc::clone(&peer_conn), VOL_UUID, Duration::from_secs(2));

  // Warm the shared connection so the server has exactly 1 active connection task.
  assert_eq!(fast_vol.get(&seeded_key).await?.data, b"seeded-payload");
  assert_eq!(srv.metrics().active_conn_tasks, 1);

  let slow_key = ObjKey::parse(slow_key_str)?;
  let sibling_keys: Vec<ObjKey> = (0..8_u32)
    .map(|i| ObjKey::parse(&format!("mux/fast-{i}")))
    .collect::<ObjResult<Vec<_>>>()?;
  let sibling_idems: Vec<u64> = (0..8_u64).map(|i| 0x9000_0001 + i).collect();

  let slow_fut = async {
    slow_pool
      .put(&slow_key, b"too-slow", PutCond::if_absent())
      .await
  };
  let siblings_fut = join_all(sibling_keys.iter().zip(sibling_idems.iter()).map(
    |(key, &idem_key)| {
      let cli = &fast_pool;
      async move {
        cli
          .put_with_idem(key, b"sibling-ok", PutCond::if_absent(), idem_key)
          .await
      }
    },
  ));
  let get_fut = fast_vol.get(&seeded_key);

  let (slow_res, (sibling_res, get_res)) = join(slow_fut, join(siblings_fut, get_fut)).await;
  assert!(
    matches!(slow_res, Err(ObjErr::RpcTransient("rpc timeout"))),
    "expected rpc timeout on slow stream, got {slow_res:?}"
  );
  assert_eq!(
    slow_pool.remote_rpc_cnt(),
    2,
    "timed-out unary call must invalidate and retry once after reconnect"
  );
  assert!(
    peer_conn.needs_reconnect(),
    "retried timeout must invalidate the reconnected generation"
  );

  let mut first_meta = None;
  for (idx, res) in sibling_res.into_iter().enumerate() {
    let meta = res?;
    if idx == 0 {
      first_meta = Some(meta);
    }
  }
  assert_eq!(get_res?.data, b"seeded-payload");
  assert_eq!(fast_put_cnt.get(), 8);

  // Confirm sibling IdemGuards committed cleanly and did not abort on ConnGuard.
  let dup_meta = fast_pool
    .put_with_idem(
      &sibling_keys[0],
      b"sibling-ok",
      PutCond::if_absent(),
      sibling_idems[0],
    )
    .await?;
  assert_eq!(Some(dup_meta), first_meta);
  assert_eq!(fast_put_cnt.get(), 8);
  assert_eq!(
    fast_pool.query_idem(sibling_idems[0]).await?.state,
    IDEM_DONE_OK
  );

  // Repeat with a Volume client timeout while a sibling Volume M_PUT is in flight.
  let (vol_slow_res, vol_fast_res) = join(
    slow_vol.put(&slow_key, b"vol-slow", PutCond::if_absent()),
    fast_vol.put(
      &ObjKey::parse("mux/vol-fast")?,
      b"vol-fast-ok",
      PutCond::if_absent(),
    ),
  )
  .await;
  assert!(matches!(
    vol_slow_res,
    Err(ObjErr::RpcTransient("rpc timeout"))
  ));
  assert_eq!(vol_fast_res?.size_byte, 11);
  assert_eq!(slow_vol.remote_rpc_cnt(), 2);
  assert!(peer_conn.needs_reconnect());

  srv_task.cancel();
  Ok(())
}

#[hio::test]
async fn dead_connection_still_invalidates_and_reconnects() -> Result<(), Box<dyn Error>> {
  let store = MemObjStore::new();
  let srv_ep = Rc::new(PlainEndpoint::bind(
    current_net_core(),
    loopback(),
    PlainCfg::new(DcidRoute::new(0, 93)).with_mode(PlainMode::Crc32c),
  )?);
  let addr = srv_ep.local_addr()?;
  let core = RpcServerCore::new(ServerLimits::default());
  let handler = StreamAdapter(ObjRpcHandler::new(store));

  let accepted_first = Rc::new(RefCell::new(None));
  let first_slot = Rc::clone(&accepted_first);
  let ep_loop = Rc::clone(&srv_ep);
  let core_loop = core.clone();
  let accept_task = spawn_local(async move {
    while let Ok(conn) = ep_loop.accept().await {
      if first_slot.borrow().is_none() {
        *first_slot.borrow_mut() = Some(conn.clone());
      }
      core_loop.spawn_conn(conn, handler.clone());
    }
  });

  let cli_ep = Rc::new(PlainEndpoint::bind(
    current_net_core(),
    loopback(),
    PlainCfg::new(DcidRoute::new(0, 94)).with_mode(PlainMode::Crc32c),
  )?);
  let peer_conn = Rc::new(ObjPeerConn::disconnected(cli_ep, addr));
  let client: PeerObjClient<PlatDriver> =
    PeerObjClient::remote_pool_reconnect(Rc::clone(&peer_conn), Duration::from_secs(2));

  let k1 = ObjKey::parse("mux/conn-life-1")?;
  client.put(&k1, b"gen-1", PutCond::if_absent()).await?;
  assert!(!peer_conn.needs_reconnect());
  assert_eq!(core.metrics().active_conn_tasks, 1);

  let conn1 = accepted_first
    .borrow_mut()
    .take()
    .ok_or("missing accepted connection")?;
  conn1.close().await;
  sleep(Duration::from_millis(20)).await;

  // Closed transport must invalidate the dead generation, reconnect, and complete the write.
  let k2 = ObjKey::parse("mux/conn-life-2")?;
  client.put(&k2, b"gen-2", PutCond::if_absent()).await?;
  assert!(!peer_conn.needs_reconnect());
  assert_eq!(client.get(&k2).await?.data, b"gen-2");
  assert_eq!(core.metrics().active_conn_tasks, 1);

  accept_task.cancel();
  srv_ep.close_now();
  core.shutdown().await;
  Ok(())
}

#[hio::test]
async fn server_transient_err_does_not_poison_idem_table() -> Result<(), Box<dyn Error>> {
  let store = TransientErrStore::new();
  let mode = Rc::clone(&store.mode);

  let srv_ep = PlainEndpoint::bind(
    current_net_core(),
    loopback(),
    PlainCfg::new(DcidRoute::new(0, 96)).with_mode(PlainMode::Crc32c),
  )?;
  let addr = srv_ep.local_addr()?;
  let srv = Rc::new(ObjRpcServer::new(srv_ep, store));
  let srv_run = Rc::clone(&srv);
  let srv_task = spawn_local(async move {
    let _ = srv_run.serve().await;
  });

  let cli_ep = Rc::new(PlainEndpoint::bind(
    current_net_core(),
    loopback(),
    PlainCfg::new(DcidRoute::new(0, 97)).with_mode(PlainMode::Crc32c),
  )?);
  let peer_conn = Rc::new(ObjPeerConn::disconnected(cli_ep, addr));
  let client: PeerObjClient<PlatDriver> =
    PeerObjClient::remote_pool_reconnect(peer_conn, Duration::from_secs(2));

  let key = ObjKey::parse("mux/idem-transient")?;
  let idem_key = 0x7777_0001_u64;

  // 1) QuorumUnavailable must not be cached as a terminal IdemOutcome::Err.
  mode.set(1);
  let q_err = client
    .put_with_idem(&key, b"payload", PutCond::if_absent(), idem_key)
    .await
    .unwrap_err();
  assert!(matches!(q_err, ObjErr::QuorumUnavailable(_)));
  assert_eq!(client.query_idem(idem_key).await?.state, IDEM_UNKNOWN);

  // 2) VersionConflict must not be cached as a terminal IdemOutcome::Err.
  mode.set(2);
  let v_err = client
    .put_with_idem(&key, b"payload", PutCond::if_absent(), idem_key)
    .await
    .unwrap_err();
  assert!(matches!(v_err, ObjErr::VersionConflict { .. }));
  assert_eq!(client.query_idem(idem_key).await?.state, IDEM_UNKNOWN);

  // 3) Once healthy, retrying with the same idem_key commits and caches IDEM_DONE_OK.
  mode.set(0);
  let meta = client
    .put_with_idem(&key, b"payload", PutCond::if_absent(), idem_key)
    .await?;
  assert_eq!(meta.size_byte, 7);
  assert_eq!(client.query_idem(idem_key).await?.state, IDEM_DONE_OK);

  // 4) Deterministic precondition failure (AlreadyExists) still caches IDEM_DONE_ERR.
  let dup_idem = 0x7777_0002_u64;
  let dup_err = client
    .put_with_idem(&key, b"payload", PutCond::if_absent(), dup_idem)
    .await
    .unwrap_err();
  assert!(matches!(dup_err, ObjErr::AlreadyExists));
  assert_eq!(client.query_idem(dup_idem).await?.state, IDEM_DONE_ERR);

  srv_task.cancel();
  Ok(())
}
