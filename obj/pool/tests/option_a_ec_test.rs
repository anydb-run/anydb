use std::{
  env::temp_dir,
  fs::{create_dir_all, remove_dir_all},
  future::Future,
  net::{IpAddr, Ipv4Addr, SocketAddr},
  path::PathBuf,
  process::id,
  rc::Rc,
  time::Duration,
};

use anydb_mock_obj::MemObjStore;
use anydb_obj_disk::{DiskCfg, DiskObjStore};
use anydb_obj_ec::EcProfile;
use anydb_obj_pool::{DriveSpec, PoolCfg, PoolCluster, PoolErr, host_interleaved_set};
use anydb_obj_server::{ObjRpcServer, PeerObjClient};
use anydb_spi_obj::{
  ListPage, ListPageReq, ObjData, ObjErr, ObjKey, ObjMeta, ObjResult, ObjStore, ObjStreamStore,
  PutCond, RangeSpec, StreamGetReq, StreamPutInit,
};
use anydb_spi_type::{Epoch, PoolId, SetId};
use hio::{PlatDriver, current_net_core, spawn_local};
use hio_quic_plain::{DcidRoute, PlainCfg, PlainEndpoint, PlainMode};
use hio_rpc::RpcClient;

struct TempDir(PathBuf);

impl TempDir {
  fn new(name: &str) -> Self {
    let dir = temp_dir().join(format!("anydb_pool_opt_a_{name}_{}", id()));
    let _ = remove_dir_all(&dir);
    create_dir_all(&dir).unwrap();
    Self(dir)
  }
}

impl Drop for TempDir {
  fn drop(&mut self) {
    let _ = remove_dir_all(&self.0);
  }
}

#[derive(Clone)]
struct LocalDiskSlot(Rc<DiskObjStore>);

impl ObjStore for LocalDiskSlot {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    self.0.put(key, data, cond).await
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    self.0.get(key).await
  }

  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    self.0.range_read(key, range).await
  }

  async fn head(&self, key: &ObjKey) -> ObjResult<ObjMeta> {
    self.0.head(key).await
  }

  async fn delete(&self, key: &ObjKey) -> ObjResult<bool> {
    self.0.delete(key).await
  }

  async fn delete_if_version(&self, key: &ObjKey, expected_version: u64) -> ObjResult<bool> {
    self.0.delete_if_version(key, expected_version).await
  }

  async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
    self.0.list_page(req).await
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self.0.fence_epoch(scope, epoch).await
  }
}

impl ObjStreamStore for LocalDiskSlot {
  async fn put_stream<F, Fut>(&self, _init: StreamPutInit, _next_chunk: F) -> ObjResult<ObjMeta>
  where
    F: FnMut() -> Fut,
    Fut: Future<Output = ObjResult<Option<Vec<u8>>>>,
  {
    Err(ObjErr::Backend("stream unused in test".into()))
  }

  async fn get_stream<F, Fut>(&self, _req: StreamGetReq, _on_chunk: F) -> ObjResult<u64>
  where
    F: FnMut(Vec<u8>) -> Fut,
    Fut: Future<Output = ObjResult<()>>,
  {
    Err(ObjErr::Backend("stream unused in test".into()))
  }
}

#[derive(Clone)]
struct RemoteDriveClient(Rc<PeerObjClient<PlatDriver, LocalDiskSlot>>);

impl ObjStore for RemoteDriveClient {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    self.0.put(key, data, cond).await
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    self.0.get(key).await
  }

  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    self.0.range_read(key, range).await
  }

  async fn head(&self, key: &ObjKey) -> ObjResult<ObjMeta> {
    self.0.head(key).await
  }

  async fn delete(&self, key: &ObjKey) -> ObjResult<bool> {
    self.0.delete(key).await
  }

  async fn delete_if_version(&self, key: &ObjKey, expected_version: u64) -> ObjResult<bool> {
    self.0.delete_if_version(key, expected_version).await
  }

  async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
    self.0.list_page(req).await
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self.0.fence_epoch(scope, epoch).await
  }
}

fn loopback() -> SocketAddr {
  SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0)
}

#[hio::test]
async fn option_a_host_interleaved_3_plus_3_ec_over_multi_drive_servers() {
  let tmp = TempDir::new("ec33");
  let hosts = ["c-us-01", "c-us-02", "c-us-03"];

  let cli_ep = PlainEndpoint::bind(
    current_net_core(),
    loopback(),
    PlainCfg::new(DcidRoute::new(0, 99)).with_mode(PlainMode::Crc32c),
  )
  .unwrap();

  let mut server_tasks = Vec::new();
  let mut host_drives = Vec::with_capacity(hosts.len());

  for (host_idx, host_name) in hosts.iter().enumerate() {
    let mut stores = Vec::with_capacity(2);
    for drive_id in 0..2_u16 {
      let drive_dir = tmp.0.join(format!("{host_name}-drive{drive_id}"));
      create_dir_all(&drive_dir).unwrap();
      let disk = DiskObjStore::open_with_raw_probe(DiskCfg::new(drive_dir), None, 256 * 1024)
        .await
        .unwrap();
      stores.push(LocalDiskSlot(Rc::new(disk)));
    }

    let ep = PlainEndpoint::bind(
      current_net_core(),
      loopback(),
      PlainCfg::new(DcidRoute::new(0, (host_idx as u8) + 1)).with_mode(PlainMode::Crc32c),
    )
    .unwrap();
    let addr = ep.local_addr().unwrap();
    let srv = ObjRpcServer::new_multi(ep, stores).unwrap();
    assert_eq!(srv.drive_cnt(), 2);
    server_tasks.push(Some(spawn_local(async move {
      let _ = srv.serve().await;
    })));

    let conn = cli_ep.connect(addr).await.unwrap();
    let rpc = RpcClient::new(conn);
    let mut drives_for_host = Vec::with_capacity(2);
    for drive_id in 0..2_u16 {
      let client: PeerObjClient<PlatDriver, LocalDiskSlot> =
        PeerObjClient::remote_drive(rpc.clone(), drive_id, Duration::from_secs(2));
      drives_for_host.push(DriveSpec::new(
        format!("{host_name}#drive{drive_id}"),
        RemoteDriveClient(Rc::new(client)),
      ));
    }
    host_drives.push(drives_for_host);
  }

  let set0 = host_interleaved_set(SetId(0), host_drives).unwrap();
  let slot_endpoints: Vec<&str> = set0.drive_li.iter().map(|d| d.endpoint.as_ref()).collect();
  assert_eq!(
    slot_endpoints,
    vec![
      "c-us-01#drive0",
      "c-us-02#drive0",
      "c-us-03#drive0",
      "c-us-01#drive1",
      "c-us-02#drive1",
      "c-us-03#drive1",
    ]
  );

  let profile = EcProfile::new(3, 3, 3 * 4096).unwrap();
  let pool0 = PoolCfg::new(PoolId(0), profile, 100, vec![set0]);
  let cluster = PoolCluster::open(MemObjStore::new(), Default::default(), vec![pool0])
    .await
    .unwrap();

  let k1 = ObjKey::parse("ec/baseline-1").unwrap();
  let payload1: Vec<u8> = (0..(24 * 1024))
    .map(|i| ((i * 13 + 5) & 0xff) as u8)
    .collect();
  cluster
    .put_ec(&k1, &payload1, PutCond::if_absent())
    .await
    .unwrap();
  assert_eq!(cluster.get(&k1).await.unwrap().data, payload1);

  // Lose physical host c-us-02 completely (2 of 6 slots offline).
  assert!(cluster.set_drive_online("c-us-02#drive0", false));
  assert!(cluster.set_drive_online("c-us-02#drive1", false));
  drop(server_tasks[1].take());

  // Remaining 4/6 slots still satisfy both read quorum (3) and write quorum (4).
  assert_eq!(cluster.get(&k1).await.unwrap().data, payload1);
  let k2 = ObjKey::parse("ec/degraded-host-write").unwrap();
  let payload2: Vec<u8> = (0..(18 * 1024))
    .map(|i| ((i * 7 + 9) & 0xff) as u8)
    .collect();
  cluster
    .put_ec(&k2, &payload2, PutCond::if_absent())
    .await
    .unwrap();
  assert_eq!(cluster.get(&k2).await.unwrap().data, payload2);

  // Lose 1 more drive -> 3/6 slots remain: reads survive (>=3), writes fail (<4 quorum).
  assert!(cluster.set_drive_online("c-us-03#drive1", false));
  assert_eq!(cluster.get(&k1).await.unwrap().data, payload1);
  assert_eq!(cluster.get(&k2).await.unwrap().data, payload2);

  let k3 = ObjKey::parse("ec/below-write-quorum").unwrap();
  let write_err = cluster
    .put_ec(&k3, b"cannot-reach-4-slots", PutCond::if_absent())
    .await
    .unwrap_err();
  assert!(
    matches!(
      write_err,
      PoolErr::WriteQuorumFailed {
        needed: 4,
        succeeded: 3
      }
    ),
    "expected WriteQuorumFailed(4, 3), got {write_err:?}"
  );

  // Restore c-us-03#drive1 -> back to 4/6 slots, writes succeed again.
  assert!(cluster.set_drive_online("c-us-03#drive1", true));
  cluster
    .put_ec(&k3, b"recovered-write-quorum", PutCond::if_absent())
    .await
    .unwrap();
  assert_eq!(
    cluster.get(&k3).await.unwrap().data,
    b"recovered-write-quorum"
  );
}

#[hio::test]
async fn option_a_host_interleaved_4_plus_2_ec_write_quorum_4() {
  let tmp = TempDir::new("ec42");
  let hosts = ["c-us-01", "c-us-02", "c-us-03"];

  let cli_ep = PlainEndpoint::bind(
    current_net_core(),
    loopback(),
    PlainCfg::new(DcidRoute::new(0, 88)).with_mode(PlainMode::Crc32c),
  )
  .unwrap();

  let mut server_tasks = Vec::new();
  let mut host_drives = Vec::with_capacity(hosts.len());

  for (host_idx, host_name) in hosts.iter().enumerate() {
    let mut stores = Vec::with_capacity(2);
    for drive_id in 0..2_u16 {
      let drive_dir = tmp.0.join(format!("{host_name}-drive{drive_id}"));
      create_dir_all(&drive_dir).unwrap();
      let disk = DiskObjStore::open_with_raw_probe(DiskCfg::new(drive_dir), None, 256 * 1024)
        .await
        .unwrap();
      stores.push(LocalDiskSlot(Rc::new(disk)));
    }

    let ep = PlainEndpoint::bind(
      current_net_core(),
      loopback(),
      PlainCfg::new(DcidRoute::new(0, (host_idx as u8) + 11)).with_mode(PlainMode::Crc32c),
    )
    .unwrap();
    let addr = ep.local_addr().unwrap();
    let srv = ObjRpcServer::new_multi(ep, stores).unwrap();
    server_tasks.push(Some(spawn_local(async move {
      let _ = srv.serve().await;
    })));

    let conn = cli_ep.connect(addr).await.unwrap();
    let rpc = RpcClient::new(conn);
    let mut drives_for_host = Vec::with_capacity(2);
    for drive_id in 0..2_u16 {
      let client: PeerObjClient<PlatDriver, LocalDiskSlot> =
        PeerObjClient::remote_drive(rpc.clone(), drive_id, Duration::from_secs(2));
      drives_for_host.push(DriveSpec::new(
        format!("{host_name}#drive{drive_id}"),
        RemoteDriveClient(Rc::new(client)),
      ));
    }
    host_drives.push(drives_for_host);
  }

  let set0 = host_interleaved_set(SetId(0), host_drives).unwrap();
  let profile = EcProfile::new(4, 2, 4 * 4096).unwrap();
  let pool0 = PoolCfg::new(PoolId(0), profile, 100, vec![set0]);
  let cluster = PoolCluster::open(MemObjStore::new(), Default::default(), vec![pool0])
    .await
    .unwrap();

  let k1 = ObjKey::parse("ec42/baseline").unwrap();
  let payload1: Vec<u8> = (0..(32 * 1024))
    .map(|i| ((i * 11 + 3) & 0xff) as u8)
    .collect();
  cluster
    .put_ec(&k1, &payload1, PutCond::if_absent())
    .await
    .unwrap();
  assert_eq!(cluster.get(&k1).await.unwrap().data, payload1);

  // Lose 1 physical host (2 of 6 drives offline): 4+2 write_quorum=4 (K) allows both writes and reads!
  assert!(cluster.set_drive_online("c-us-02#drive0", false));
  assert!(cluster.set_drive_online("c-us-02#drive1", false));
  drop(server_tasks[1].take());
  assert_eq!(cluster.get(&k1).await.unwrap().data, payload1);

  let k2 = ObjKey::parse("ec42/degraded-quorum-4").unwrap();
  let payload2: Vec<u8> = (0..(20 * 1024))
    .map(|i| ((i * 5 + 17) & 0xff) as u8)
    .collect();
  cluster
    .put_ec(&k2, &payload2, PutCond::if_absent())
    .await
    .unwrap();
  assert_eq!(cluster.get(&k2).await.unwrap().data, payload2);

  // Lose 1 more drive -> 3/6 slots remain: writes fail with WriteQuorumFailed { needed: 4, succeeded: 3 }.
  assert!(cluster.set_drive_online("c-us-03#drive1", false));
  let k3 = ObjKey::parse("ec42/below-quorum").unwrap();
  let err = cluster
    .put_ec(&k3, b"cannot-reach-4-slots", PutCond::if_absent())
    .await
    .unwrap_err();
  assert!(
    matches!(
      err,
      PoolErr::WriteQuorumFailed {
        needed: 4,
        succeeded: 3
      }
    ),
    "expected WriteQuorumFailed(4, 3), got {err:?}"
  );

  // Restore c-us-03#drive1 -> back to 4/6 slots, writes succeed again.
  assert!(cluster.set_drive_online("c-us-03#drive1", true));
  cluster
    .put_ec(&k3, b"recovered-4-plus-2", PutCond::if_absent())
    .await
    .unwrap();
  assert_eq!(cluster.get(&k3).await.unwrap().data, b"recovered-4-plus-2");
}
