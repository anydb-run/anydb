use std::{
  cell::{Cell, RefCell},
  collections::BTreeMap,
  net::{IpAddr, Ipv4Addr, SocketAddr},
  rc::Rc,
  time::Duration,
};

use anydb_cluster_route::ClusterRouter;
use anydb_cluster_topo::{NodeRoleMask, TopoView};
use anydb_kv_rpc::{
  IDEM_DONE_OK, KvLocalStore, KvPutReq, KvRpcClient, KvRpcErr, KvRpcServer, KvScanItem, KvScanReq,
  M_PUT, SVC_KV,
};
use anydb_spi_type::{DeadlineMs, Epoch, NodeId, ShardId};
use hio::{PlatDriver, current_net_core, spawn_local, time::sleep};
use hio_quic_plain::{DcidRoute, PlainCfg, PlainEndpoint, PlainMode};
use hio_rpc::{ERR_DEADLINE_EXCEEDED, MsgKind, RpcClient, RpcFrame, encode_msg, read_frame, write_frame};

fn loopback() -> SocketAddr {
  SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0)
}

type MemMap = Rc<RefCell<BTreeMap<Vec<u8>, Vec<u8>>>>;

#[derive(Clone)]
struct CountingKv {
  data: MemMap,
  put_cnt: Rc<Cell<u64>>,
}

impl CountingKv {
  fn new() -> Self {
    Self {
      data: Rc::new(RefCell::new(BTreeMap::new())),
      put_cnt: Rc::new(Cell::new(0)),
    }
  }
}

impl KvLocalStore for CountingKv {
  async fn get(
    &self,
    _shard: ShardId,
    _epoch: Option<Epoch>,
    key: &[u8],
  ) -> Result<Option<Vec<u8>>, KvRpcErr> {
    Ok(self.data.borrow().get(key).cloned())
  }

  async fn put(
    &self,
    _shard: ShardId,
    _epoch: Option<Epoch>,
    key: Vec<u8>,
    val: Vec<u8>,
  ) -> Result<(), KvRpcErr> {
    self.put_cnt.set(self.put_cnt.get() + 1);
    self.data.borrow_mut().insert(key, val);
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
    _req: &KvScanReq,
  ) -> Result<Vec<KvScanItem>, KvRpcErr> {
    Ok(Vec::new())
  }
}

#[hio::test]
async fn kv_rpc_idempotency_pre_dispatch_expiry_and_cleanup() {
  let store = CountingKv::new();
  let put_cnt = Rc::clone(&store.put_cnt);

  let ep = PlainEndpoint::bind(
    current_net_core(),
    loopback(),
    PlainCfg::new(DcidRoute::new(0, 0)).with_mode(PlainMode::Crc32c),
  )
  .unwrap();
  let addr = ep.local_addr().unwrap();
  let srv = Rc::new(KvRpcServer::new(ep, store.clone()));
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

  let n1 = NodeId(1);
  let n2 = NodeId(2);
  let mut view = TopoView::default();
  view
    .join_member(n2, 1, "127.0.0.1:0", NodeRoleMask::DATA, DeadlineMs(1))
    .unwrap();
  view
    .activate_member(n2, 1, NodeRoleMask::DATA, DeadlineMs(2))
    .unwrap();
  let router = ClusterRouter::new(n1, 16, view).unwrap();
  let client: KvRpcClient<PlatDriver, CountingKv> =
    KvRpcClient::new(router, CountingKv::new(), Duration::from_secs(2), 2);
  client.add_peer(n2, RpcClient::new(conn.clone()));

  // Duplicate mutating put with same idempotency key executes store.put exactly once.
  let idem_key = 0xfeed_face_0001;
  client
    .put_with_idem(b"k1".to_vec(), b"v1".to_vec(), 100, idem_key)
    .await
    .unwrap();
  client
    .put_with_idem(b"k1".to_vec(), b"v2".to_vec(), 100, idem_key)
    .await
    .unwrap();
  assert_eq!(put_cnt.get(), 1);
  assert_eq!(
    client.get(b"k1", 100).await.unwrap(),
    Some(b"v1".to_vec())
  );
  let status = client.query_idem(b"k1", 100, idem_key).await.unwrap();
  assert_eq!(status.state, IDEM_DONE_OK);

  // Pre-dispatch expired request (timeout_ms = Some(0)) executes zero side effects.
  let mut expired_stream = conn.open_bidi().unwrap();
  let req = KvPutReq {
    shard_id: 0,
    epoch: Some(1),
    key: b"expired".to_vec(),
    val: b"nope".to_vec(),
  };
  write_frame(
    &mut expired_stream,
    &RpcFrame::new(MsgKind::UnaryReq, SVC_KV, M_PUT, encode_msg(&req).unwrap())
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
  drop(client);
  conn.close().await;
  sleep(Duration::from_millis(80)).await;
  let m = srv.metrics();
  assert_eq!(m.inflight_streams, 0);
  assert_eq!(m.queued_streams, 0);
  assert_eq!(m.inflight_bytes, 0);
  assert_eq!(m.active_conn_tasks, 0);
}
