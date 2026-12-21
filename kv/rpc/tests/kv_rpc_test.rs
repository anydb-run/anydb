use std::{
  cell::RefCell,
  collections::BTreeMap,
  net::{IpAddr, Ipv4Addr, SocketAddr},
  rc::Rc,
  time::Duration,
};

use anydb_cluster_hash::{NodeId, ShardId};
use anydb_cluster_route::ClusterRouter;
use anydb_cluster_topo::{MemberState, OverrideReason, TopoView};
use anydb_kv_rpc::{KvLocalStore, KvRpcClient, KvRpcErr, KvRpcServer, KvScanItem, KvScanReq};
use anydb_obj_api::Epoch;
use hio::{PlatDriver, current_net_core, spawn_local};
use hio_quic_plain::{DcidRoute, PlainCfg, PlainEndpoint, PlainMode};
use hio_rpc::RpcClient;

fn loopback() -> SocketAddr {
  SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0)
}

type MemMap = Rc<RefCell<BTreeMap<Vec<u8>, Vec<u8>>>>;
type RedirectSlot = Rc<RefCell<Option<(ShardId, Epoch, NodeId)>>>;

#[derive(Clone)]
struct MockKv {
  data: MemMap,
  redirect_once: RedirectSlot,
}

impl MockKv {
  fn new() -> Self {
    Self {
      data: Rc::new(RefCell::new(BTreeMap::new())),
      redirect_once: Rc::new(RefCell::new(None)),
    }
  }
}

impl KvLocalStore for MockKv {
  async fn get(
    &self,
    shard: ShardId,
    _epoch: Epoch,
    key: &[u8],
  ) -> Result<Option<Vec<u8>>, KvRpcErr> {
    if let Some((s, expected, hint)) = self.redirect_once.borrow_mut().take()
      && s == shard
    {
      return Err(KvRpcErr::StaleEpoch {
        shard,
        expected,
        hint_owner: Some(hint),
      });
    }
    Ok(self.data.borrow().get(key).cloned())
  }

  async fn put(
    &self,
    _shard: ShardId,
    _epoch: Epoch,
    key: Vec<u8>,
    val: Vec<u8>,
  ) -> Result<(), KvRpcErr> {
    self.data.borrow_mut().insert(key, val);
    Ok(())
  }

  async fn delete(&self, _shard: ShardId, _epoch: Epoch, key: Vec<u8>) -> Result<(), KvRpcErr> {
    self.data.borrow_mut().remove(&key);
    Ok(())
  }

  async fn scan(
    &self,
    _shard: ShardId,
    _epoch: Epoch,
    req: &KvScanReq,
  ) -> Result<Vec<KvScanItem>, KvRpcErr> {
    let map = self.data.borrow();
    let mut out: Vec<KvScanItem> = map
      .iter()
      .filter(|(k, _)| {
        k.as_slice() >= req.start.as_slice()
          && (req.end.is_empty() || k.as_slice() < req.end.as_slice())
      })
      .map(|(k, v)| KvScanItem {
        key: k.clone(),
        val: v.clone(),
      })
      .collect();
    if req.reverse {
      out.reverse();
    }
    out.truncate(req.limit as usize);
    Ok(out)
  }
}

#[hio::test]
async fn local_short_circuit_remote_forward_and_stale_epoch_retry() {
  let mut topo = TopoView::default();
  topo.upsert_member(NodeId(1), "127.0.0.1:0", MemberState::Active, 1)
    .unwrap();
  topo.upsert_member(NodeId(2), "127.0.0.1:0", MemberState::Active, 2)
    .unwrap();
  topo.upsert_member(NodeId(3), "127.0.0.1:0", MemberState::Active, 3)
    .unwrap();

  let router = ClusterRouter::new(NodeId(1), 16, topo.clone()).unwrap();
  let local_kv = MockKv::new();
  let node2_kv = MockKv::new();
  let node3_kv = MockKv::new();

  // Start node 2 and node 3 RPC servers over plaintext QUIC.
  let ep2 = PlainEndpoint::bind(
    current_net_core(),
    loopback(),
    PlainCfg::new(DcidRoute::new(0, 2)).with_mode(PlainMode::Crc32c),
  )
  .unwrap();
  let addr2 = ep2.local_addr().unwrap();
  let srv2 = KvRpcServer::new(ep2, node2_kv.clone());
  let _t2 = spawn_local(async move {
    let _ = srv2.serve().await;
  });

  let ep3 = PlainEndpoint::bind(
    current_net_core(),
    loopback(),
    PlainCfg::new(DcidRoute::new(0, 3)).with_mode(PlainMode::Crc32c),
  )
  .unwrap();
  let addr3 = ep3.local_addr().unwrap();
  let srv3 = KvRpcServer::new(ep3, node3_kv.clone());
  let _t3 = spawn_local(async move {
    let _ = srv3.serve().await;
  });

  let ep_c = PlainEndpoint::bind(
    current_net_core(),
    loopback(),
    PlainCfg::new(DcidRoute::new(0, 1)).with_mode(PlainMode::Crc32c),
  )
  .unwrap();
  let rpc2 = RpcClient::new(ep_c.connect(addr2).await.unwrap());
  let rpc3 = RpcClient::new(ep_c.connect(addr3).await.unwrap());

  let client: KvRpcClient<PlatDriver, MockKv> =
    KvRpcClient::new(router.clone(), local_kv, Duration::from_secs(2), 2);
  client.add_peer(NodeId(2), rpc2);
  client.add_peer(NodeId(3), rpc3);

  // Pick a key owned by node 1 (local short-circuit).
  let mut local_key = b"local:0".to_vec();
  for i in 0..100 {
    let cand = format!("local:{i}").into_bytes();
    if router.route(&cand, 100).unwrap().owner == NodeId(1) {
      local_key = cand;
      break;
    }
  }
  client.put(local_key.clone(), b"fast".to_vec(), 100).await.unwrap();
  assert_eq!(client.get(&local_key, 100).await.unwrap(), Some(b"fast".to_vec()));
  assert_eq!(client.local_hit_cnt(), 2);
  assert_eq!(client.remote_rpc_cnt(), 0);

  // Force prefix override to node 2 -> remote RPC round-trip.
  let d_n2 = topo
    .set_prefix_override(b"rem:".to_vec(), NodeId(2), None, OverrideReason::HotSplit)
    .unwrap();
  client.apply_delta(&d_n2, 100).unwrap();
  client.put(b"rem:a".to_vec(), b"1".to_vec(), 100).await.unwrap();
  client.put(b"rem:b".to_vec(), b"2".to_vec(), 100).await.unwrap();
  assert_eq!(client.get(b"rem:a", 100).await.unwrap(), Some(b"1".to_vec()));
  let rows = client.scan(b"rem:", b"rem:~", false, 10, 100).await.unwrap();
  assert_eq!(rows.len(), 2);
  assert!(client.remote_rpc_cnt() >= 4);

  // Simulate failover: node 2 responds StaleEpoch hinting node 3 -> client retries transparently.
  node3_kv.data.borrow_mut().insert(b"rem:a".to_vec(), b"from-n3".to_vec());
  let rem_shard = router.shard_for_key(b"rem:a").unwrap();
  *node2_kv.redirect_once.borrow_mut() = Some((rem_shard, Epoch(50), NodeId(3)));
  let d_clear = topo.clear_prefix_override(b"rem:".to_vec()).unwrap();
  let d_shard2 = topo
    .set_shard_override(rem_shard, NodeId(2), None, OverrideReason::Failover)
    .unwrap();
  client.apply_delta(&d_clear, 100).unwrap();
  client.apply_delta(&d_shard2, 100).unwrap();

  let got = client.get(b"rem:a", 100).await.unwrap();
  assert_eq!(got, Some(b"from-n3".to_vec()));
}
