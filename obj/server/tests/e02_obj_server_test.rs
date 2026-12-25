use std::{
  cell::Cell,
  future::Future,
  net::{IpAddr, Ipv4Addr, SocketAddr},
  rc::Rc,
  time::Duration,
};

use anydb_mock_obj::MemObjStore;
use anydb_obj_server::{IDEM_DONE_OK, M_PUT, ObjRpcServer, PeerObjClient, PutReq, SVC_OBJ};
use anydb_spi_obj::{
  ListPage, ListPageReq, ObjData, ObjKey, ObjMeta, ObjResult, ObjStore, ObjStreamStore, PutCond,
  RangeSpec, StreamGetReq, StreamPutInit,
};
use anydb_spi_type::Epoch;
use hio::{PlatDriver, current_net_core, spawn_local, time::sleep};
use hio_quic_plain::{DcidRoute, PlainCfg, PlainEndpoint, PlainMode};
use hio_rpc::{
  ERR_DEADLINE_EXCEEDED, MsgKind, RpcClient, RpcFrame, encode_msg, read_frame, write_frame,
};

fn loopback() -> SocketAddr {
  SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0)
}

#[derive(Clone)]
struct CountingObj {
  inner: MemObjStore,
  put_cnt: Rc<Cell<u64>>,
}

impl CountingObj {
  fn new() -> Self {
    Self {
      inner: MemObjStore::new(),
      put_cnt: Rc::new(Cell::new(0)),
    }
  }
}

impl ObjStore for CountingObj {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    self.put_cnt.set(self.put_cnt.get() + 1);
    self.inner.put(key, data, cond).await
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

  async fn delete(&self, key: &ObjKey) -> ObjResult<bool> {
    self.inner.delete(key).await
  }

  async fn delete_if_version(&self, key: &ObjKey, expected_version: u64) -> ObjResult<bool> {
    self.inner.delete_if_version(key, expected_version).await
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self.inner.fence_epoch(scope, epoch).await
  }

  async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
    self.inner.list_page(req).await
  }
}

impl ObjStreamStore for CountingObj {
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

#[hio::test]
async fn obj_server_idempotency_pre_dispatch_expiry_and_cleanup() {
  let backing = CountingObj::new();
  let put_cnt = Rc::clone(&backing.put_cnt);

  let ep = PlainEndpoint::bind(
    current_net_core(),
    loopback(),
    PlainCfg::new(DcidRoute::new(0, 0)).with_mode(PlainMode::Crc32c),
  )
  .unwrap();
  let addr = ep.local_addr().unwrap();
  let srv = Rc::new(ObjRpcServer::new(ep, backing.clone()));
  let srv_run = Rc::clone(&srv);
  let _srv_task = spawn_local(async move {
    let _ = srv_run.serve().await;
  });

  let cli_ep = PlainEndpoint::bind(
    current_net_core(),
    loopback(),
    PlainCfg::new(DcidRoute::new(0, 1)).with_mode(PlainMode::Crc32c),
  )
  .unwrap();
  let conn = cli_ep.connect(addr).await.unwrap();
  let remote: PeerObjClient<PlatDriver, CountingObj> =
    PeerObjClient::remote(RpcClient::new(conn.clone()), Duration::from_secs(2));

  // Duplicate put_with_idem executes store.put exactly once.
  let key = ObjKey::parse("sst/1/idem.asst").unwrap();
  let idem_key = 0xcafe_babe_0001;
  remote
    .put_with_idem(&key, b"first", PutCond::overwrite(), idem_key)
    .await
    .unwrap();
  remote
    .put_with_idem(&key, b"second", PutCond::overwrite(), idem_key)
    .await
    .unwrap();
  assert_eq!(put_cnt.get(), 1);
  assert_eq!(remote.get(&key).await.unwrap().data, b"first");
  let status = remote.query_idem(idem_key).await.unwrap();
  assert_eq!(status.state, IDEM_DONE_OK);

  // Pre-dispatch expired request (timeout_ms = Some(0)) executes zero side effects.
  let mut expired_stream = conn.open_bidi().unwrap();
  let exp_key = ObjKey::parse("sst/1/expired.asst").unwrap();
  let req = PutReq::from_args(&exp_key, b"nope", &PutCond::overwrite());
  write_frame(
    &mut expired_stream,
    &RpcFrame::new(MsgKind::UnaryReq, SVC_OBJ, M_PUT, encode_msg(&req).unwrap())
      .with_timeout_ms(Some(0)),
    true,
  )
  .await
  .unwrap();
  let resp = read_frame(&mut expired_stream).await.unwrap().unwrap();
  assert_eq!(resp.kind, MsgKind::RespErr);
  assert_eq!(resp.err_code, ERR_DEADLINE_EXCEEDED);
  assert_eq!(put_cnt.get(), 1);
  assert!(srv.metrics().rejected_expired >= 1);

  // Closing connection zeroes task, stream, and byte counters.
  drop(expired_stream);
  drop(remote);
  conn.close().await;
  sleep(Duration::from_millis(80)).await;
  let m = srv.metrics();
  assert_eq!(m.inflight_streams, 0);
  assert_eq!(m.queued_streams, 0);
  assert_eq!(m.inflight_bytes, 0);
  assert_eq!(m.active_conn_tasks, 0);
}
