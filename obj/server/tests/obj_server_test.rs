use std::{
  net::{IpAddr, Ipv4Addr, SocketAddr},
  time::Duration,
};

use anydb_obj_api::{Epoch, MemObjStore, ObjErr, ObjKey, ObjStore, PutMode, RangeSpec};
use anydb_obj_server::{ObjRpcServer, PeerObjClient};
use hio::{PlatDriver, current_net_core, spawn_local};
use hio_quic_plain::{DcidRoute, PlainCfg, PlainEndpoint, PlainMode};
use hio_rpc::RpcClient;

fn loopback() -> SocketAddr {
  SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0)
}

#[hio::test]
async fn remote_rpc_and_local_short_circuit() {
  let backing = MemObjStore::new();
  let ep = PlainEndpoint::bind(
    current_net_core(),
    loopback(),
    PlainCfg::new(DcidRoute::new(0, 0)).with_mode(PlainMode::Crc32c),
  )
  .unwrap();
  let addr = ep.local_addr().unwrap();
  let srv = ObjRpcServer::new(ep, backing.clone());
  let _srv_task = spawn_local(async move {
    let _ = srv.serve().await;
  });

  // Remote client over hio_quic_plain + hio_rpc.
  let cli_ep = PlainEndpoint::bind(
    current_net_core(),
    loopback(),
    PlainCfg::new(DcidRoute::new(0, 1)).with_mode(PlainMode::Crc32c),
  )
  .unwrap();
  let conn = cli_ep.connect(addr).await.unwrap();
  let remote: PeerObjClient<PlatDriver, MemObjStore> =
    PeerObjClient::remote(RpcClient::new(conn), Duration::from_secs(2));

  let key = ObjKey::parse("sst/1/0001.asst").unwrap();
  let meta = remote
    .put(&key, b"0123456789abcdef", PutMode::IfAbsent)
    .await
    .unwrap();
  assert_eq!(meta.size_byte, 16);
  // Duplicate IfAbsent rejected with structured ObjErr::AlreadyExists.
  assert!(matches!(
    remote.put(&key, b"dup", PutMode::IfAbsent).await,
    Err(ObjErr::AlreadyExists)
  ));
  assert_eq!(remote.get(&key).await.unwrap(), b"0123456789abcdef");
  assert_eq!(
    remote
      .range_read(&key, RangeSpec { off: 4, len: 6 })
      .await
      .unwrap(),
    b"456789"
  );
  assert_eq!(remote.head(&key).await.unwrap().size_byte, 16);
  assert_eq!(remote.list_prefix("sst/1/", 10).await.unwrap().len(), 1);
  assert_eq!(
    remote.fence_epoch("shard-1", Epoch(5)).await.unwrap(),
    Epoch(5)
  );
  assert!(matches!(
    remote.fence_epoch("shard-1", Epoch(3)).await,
    Err(ObjErr::StaleEpoch {
      expected: Epoch(6),
      actual: Epoch(3)
    })
  ));
  assert!(remote.delete(&key).await.unwrap());
  assert!(matches!(remote.get(&key).await, Err(ObjErr::NotFound)));
  assert!(remote.remote_rpc_cnt() >= 10);
  assert_eq!(remote.short_circuit_cnt(), 0);

  // Local short-circuit bypasses RPC and icode completely.
  let local: PeerObjClient<PlatDriver, MemObjStore> = PeerObjClient::local(backing);
  let k2 = ObjKey::parse("sst/2/local.asst").unwrap();
  local
    .put(&k2, b"direct-mem", PutMode::Overwrite)
    .await
    .unwrap();
  assert_eq!(local.get(&k2).await.unwrap(), b"direct-mem");
  assert_eq!(local.short_circuit_cnt(), 2);
  assert_eq!(local.remote_rpc_cnt(), 0);
}
