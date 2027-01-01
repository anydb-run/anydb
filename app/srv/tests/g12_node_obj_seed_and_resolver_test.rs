//! Integration tests for `G11`/`G12` `node_obj` multi-path seed polling (`hot_refresh/seed.rs`),
//! `PoolDriveResolver` multi-path `BULK` failover & connection sharing, and
//! `make_disconnected_peer_conn_from_endpoints` recovery.

#![cfg(feature = "role-obj")]

use core::{
  cell::{Cell, RefCell},
  error::Error,
  slice::from_ref,
  time::Duration,
};
use std::{
  env, fs,
  net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr, UdpSocket},
  path::{Path, PathBuf},
  process,
  rc::Rc,
  time::{Instant, SystemTime, UNIX_EPOCH},
};

use anydb_mock_obj::MemObjStore;
use anydb_net::Shutdown;
use anydb_obj_disk::{DiskCfg, DiskObjStore};
use anydb_obj_pool::{
  DriveLocator, PoolState, TopoDriveDesc, TopoPoolDesc, TopoSetDesc, single_drive_profile,
};
use anydb_obj_server::{ObjPeerConn, ObjRpcServer, PeerObjClient, PoolSlotHandle, RemoteOnly};
use anydb_spi_obj::{ObjKey, ObjStore, PutCond};
use anydb_spi_type::{
  EngineId, NetClass as SpiNetClass, NodeEndpoint, NodeEndpointSet, NodeId,
  PlaneMask as SpiPlaneMask, PoolId, SetId,
};
use anydb_srv::{
  config::{DaemonCfg, FileCfg, build_cfg, configure_cmd},
  role::{NodeRole, NvmeDeviceCfg},
  server::{
    node_obj::{PeerObjRpcConn, PoolDriveResolver, make_disconnected_peer_conn_from_endpoints},
    obj_adapter::{LocalDiskObj, NodeObjDrive},
  },
};
use clap_args::clap::Command;
use hio::{
  PlatDriver, Runtime, current_net_core, spawn_local,
  time::{sleep, timeout},
};
use hio_quic_plain::{DcidRoute, PlainCfg, PlainEndpoint, PlainMode};

const TIMEOUT: Duration = Duration::from_secs(6);
type TestRes = Result<(), Box<dyn Error>>;
type SpawnedMemObjSrv = (SocketAddr, Rc<ObjRpcServer<PlatDriver, MemObjStore>>);

thread_local! {
  static DIR_SEQ: Cell<u64> = const { Cell::new(0) };
}

struct TempDir(PathBuf);

impl TempDir {
  fn new(tag: &str) -> Result<Self, Box<dyn Error>> {
    let seq = DIR_SEQ.with(|c| c.replace(c.get() + 1));
    let nonce = SystemTime::now()
      .duration_since(UNIX_EPOCH)
      .map_or(0, |d| d.as_nanos());
    let path = env::temp_dir().join(format!("anydb-g12-{tag}-{}-{seq}-{nonce}", process::id()));
    let _ = fs::remove_dir_all(&path);
    fs::create_dir_all(&path)?;
    Ok(Self(path))
  }
}

impl Drop for TempDir {
  fn drop(&mut self) {
    let _ = fs::remove_dir_all(&self.0);
  }
}

fn v4_loopback() -> SocketAddr {
  SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0)
}

fn free_udp_addr() -> Result<SocketAddr, Box<dyn Error>> {
  Ok(UdpSocket::bind(v4_loopback())?.local_addr()?)
}

fn free_peer_block() -> Result<SocketAddr, Box<dyn Error>> {
  let lo = IpAddr::V4(Ipv4Addr::LOCALHOST);
  for _ in 0..64 {
    if let Ok(u0) = UdpSocket::bind(v4_loopback()) {
      let base = u0.local_addr()?.port();
      if base < 65_000
        && UdpSocket::bind(SocketAddr::new(lo, base + 1)).is_ok()
        && UdpSocket::bind(SocketAddr::new(lo, base + 2)).is_ok()
      {
        return Ok(SocketAddr::new(lo, base));
      }
    }
  }
  Err("failed to allocate 3 consecutive UDP ports".into())
}

fn server_ep(addr: SocketAddr, route: u8) -> Result<PlainEndpoint<PlatDriver>, Box<dyn Error>> {
  Ok(PlainEndpoint::bind(
    current_net_core(),
    addr,
    PlainCfg::new(DcidRoute::new(0, route)).with_mode(PlainMode::Crc32c),
  )?)
}

fn spawn_mem_obj_srv(
  addr: SocketAddr,
  route: u8,
  backing: MemObjStore,
) -> Result<SpawnedMemObjSrv, Box<dyn Error>> {
  let ep = server_ep(addr, route)?;
  let bound = ep.local_addr()?;
  let srv = Rc::new(ObjRpcServer::new(ep, backing));
  let srv_run = Rc::clone(&srv);
  drop(spawn_local(async move {
    let _ = srv_run.serve().await;
  }));
  Ok((bound, srv))
}

fn ctrl_or_bulk_ep(
  addr: SocketAddr,
  plane: SpiPlaneMask,
  nic_group: u8,
  weight: u16,
) -> Result<NodeEndpoint, Box<dyn Error>> {
  Ok(NodeEndpoint::new(
    addr,
    SpiNetClass::Private,
    plane,
    nic_group,
    weight,
  )?)
}

fn bulk_ep(addr: SocketAddr, nic_group: u8, weight: u16) -> Result<NodeEndpoint, Box<dyn Error>> {
  ctrl_or_bulk_ep(addr, SpiPlaneMask::BULK, nic_group, weight)
}

fn base_cfg(dir: &Path, node_id: u32, peer_base: SocketAddr) -> Result<DaemonCfg, Box<dyn Error>> {
  let matches = configure_cmd(Command::new("anydbd")).try_get_matches_from(["anydbd"])?;
  let mut cfg = build_cfg(&matches, FileCfg::default())?;
  cfg.conf_dir = dir.to_path_buf();
  cfg.engine.shared.data_dir = Some(dir.to_path_buf());
  cfg.engine.shared.node_id = Some(node_id);
  cfg.admin_listen = v4_loopback();
  cfg.node.enabled_role_li = vec![NodeRole::Obj];
  cfg.node.dns_enabled = Some(false);
  cfg.node.mail_enabled = Some(false);
  cfg.node.peer_listen = Some(peer_base);
  if let Some(pg) = cfg.engine_li.iter_mut().find(|e| e.kind == EngineId::PG) {
    pg.enabled = false;
  }
  let nvme0 = dir.join("nvme0");
  fs::create_dir_all(&nvme0)?;
  cfg.node.nvme_li = vec![NvmeDeviceCfg {
    path: nvme0,
    io_budget_cost: 4096,
    ec_k: 2,
    ec_m: 1,
  }];
  Ok(cfg)
}

#[test]
fn disconnected_peer_conn_from_endpoints_recovers_over_backup_bulk() -> TestRes {
  let runtime = Runtime::new()?;
  runtime.block_on(Box::pin(async {
    let ctrl_only = NodeEndpointSet::from_addr(
      free_udp_addr()?,
      SpiNetClass::Private,
      SpiPlaneMask::CONTROL,
    )?;
    assert!(make_disconnected_peer_conn_from_endpoints(&ctrl_only, 0, None).is_err());

    let (dead_primary, backup_addr) = (free_udp_addr()?, free_udp_addr()?);
    let eps = NodeEndpointSet::new([
      bulk_ep(dead_primary, 0, 300)?,
      bulk_ep(backup_addr, 1, 100)?,
    ])?;
    #[cfg(not(feature = "quic-mtls"))]
    assert!(
      make_disconnected_peer_conn_from_endpoints(
        &NodeEndpointSet::from_addr(backup_addr, SpiNetClass::Public, SpiPlaneMask::BULK)?,
        0,
        None,
      )
      .is_err()
    );

    let conn = make_disconnected_peer_conn_from_endpoints(&eps, 0, None)?;
    assert!(conn.needs_reconnect() && conn.bulk_path_count() == 0 && conn.addr() == dead_primary);

    let client: PeerObjClient<PlatDriver, RemoteOnly, PeerObjRpcConn> =
      PeerObjClient::remote_conn_pool_reconnect(Rc::clone(&conn), Duration::from_secs(2));
    let key = ObjKey::parse("g12/disconn/k0").map_err(|err| err.to_string())?;
    assert!(
      client
        .put(&key, b"while-down", PutCond::if_absent())
        .await
        .is_err()
    );
    assert!(conn.needs_reconnect());

    let (_, srv) = spawn_mem_obj_srv(backup_addr, 10, MemObjStore::new())?;
    let dl = Instant::now() + TIMEOUT;
    while client
      .put(&key, b"recovered-via-backup", PutCond::if_absent())
      .await
      .is_err()
    {
      assert!(Instant::now() < dl, "timed out waiting for backup recovery");
      sleep(Duration::from_millis(25)).await;
    }

    assert!(!conn.needs_reconnect() && conn.bulk_path_count() == 1);
    assert_eq!(conn.bulk_slot_views()[0].meta.addr, backup_addr);
    assert_eq!(client.get(&key).await?.data, b"recovered-via-backup");
    srv.begin_drain();
    Ok::<(), Box<dyn Error>>(())
  }))
}

#[test]
fn pool_drive_resolver_dials_backup_bulk_and_shares_node_conn() -> TestRes {
  let runtime = Runtime::new()?;
  runtime.block_on(Box::pin(async {
    let dir = TempDir::new("resolver-backup")?;
    let [local_path, rdir0, rdir1] = ["local-d0", "remote-d0", "remote-d1"].map(|n| dir.0.join(n));
    for path in [&local_path, &rdir0, &rdir1] {
      fs::create_dir_all(path)?;
    }

    let local_disk =
      LocalDiskObj::new(DiskObjStore::open_dir(DiskCfg::new(local_path.clone())).await?);
    let remote_disk0 = LocalDiskObj::new(DiskObjStore::open_dir(DiskCfg::new(rdir0)).await?);
    let remote_disk1 = LocalDiskObj::new(DiskObjStore::open_dir(DiskCfg::new(rdir1)).await?);
    let (uuid0, uuid1) = (remote_disk0.vol_uuid(), remote_disk1.vol_uuid());

    let (self_peer, self_extra_bulk) = (free_peer_block()?, free_udp_addr()?);
    let mut cfg = base_cfg(&dir.0, 1, self_peer)?;
    cfg.dir_services.advertise_endpoint_li = Some(NodeEndpointSet::new([
      NodeEndpoint::new(self_peer, SpiNetClass::Private, SpiPlaneMask::ALL, 0, 200)?,
      bulk_ep(self_extra_bulk, 1, 100)?,
    ])?);

    let dead_primary = free_udp_addr()?;
    let srv_ep = server_ep(v4_loopback(), 20)?;
    let live_backup = srv_ep.local_addr()?;
    let srv = Rc::new(ObjRpcServer::new_multi_with_pool_handle(
      srv_ep,
      vec![(remote_disk0.clone(), uuid0), (remote_disk1.clone(), uuid1)],
      PoolSlotHandle::<LocalDiskObj>::new(),
    )?);
    let srv_run = Rc::clone(&srv);
    let srv_task = spawn_local(async move { drop(srv_run.serve().await) });

    let remote_eps = NodeEndpointSet::new([
      bulk_ep(dead_primary, 0, 300)?,
      bulk_ep(live_backup, 1, 100)?,
    ])?;
    let stop = Shutdown::new();
    let resolver = Rc::new(
      PoolDriveResolver::new(&cfg, 0, from_ref(&local_disk), &[], &stop)
        .with_peer_endpoint_sets([(NodeId::new(2), remote_eps)]),
    );

    let mk_loc = |uuid, nid: &str, lpath: String, raddr: String| DriveLocator {
      vol_uuid: uuid,
      node_id: Box::from(nid),
      local_path: Box::from(lpath),
      remote_addr: Box::from(raddr),
    };
    let remote_loc = mk_loc(uuid0, "2", String::new(), dead_primary.to_string());
    assert!(resolver.is_local_owner(&mk_loc(
      local_disk.vol_uuid(),
      "",
      String::new(),
      format!("{}:{}", self_peer.ip(), self_peer.port() + 1),
    )));
    assert!(resolver.is_local_owner(&mk_loc(
      local_disk.vol_uuid(),
      "",
      String::new(),
      self_extra_bulk.to_string(),
    )));
    assert!(!resolver.is_local_owner(&remote_loc));
    assert!(!resolver.is_local_owner(&mk_loc(
      local_disk.vol_uuid(),
      "2",
      String::new(),
      self_extra_bulk.to_string(),
    )));

    let cand_paths = resolver.resolve_candidate_bulk_paths(&remote_loc)?;
    assert_eq!(cand_paths.len(), 2);
    assert_eq!((cand_paths[0].addr, cand_paths[1].addr), (dead_primary, live_backup));

    let mut profile = single_drive_profile(8192);
    (profile.data_cnt, profile.parity_cnt) = (2, 1);
    let mk_drv = |ep: &str, locator| TopoDriveDesc {
      endpoint: Box::from(ep),
      online: true,
      locator,
    };
    let local_str = local_path.to_string_lossy().into_owned();
    let desc = TopoPoolDesc {
      pool_id: PoolId(1),
      profile,
      weight: 100,
      state: PoolState::Active,
      tier: Box::from("default"),
      sets: vec![TopoSetDesc {
        set_id: SetId(0),
        drives: vec![
          mk_drv(
            "local-d0",
            mk_loc(local_disk.vol_uuid(), "1", local_str, String::new()),
          ),
          mk_drv("remote-d0", remote_loc),
          mk_drv(
            "remote-d1",
            mk_loc(uuid1, "2", String::new(), dead_primary.to_string()),
          ),
        ],
      }],
    };

    let resolved = Rc::clone(&resolver).resolve_pool(desc).await?;
    assert_eq!(resolved.set_li[0].drive_li.len(), 3);
    let (Some(c_node), Some(c_dead), Some(c_live)) = (
      resolver.cached_peer_conn(NodeId::new(2)),
      resolver.cached_peer_conn_for_addr(dead_primary),
      resolver.cached_peer_conn_for_addr(live_backup),
    ) else {
      return Err("missing cached ObjPeerConn".into());
    };
    assert!(Rc::ptr_eq(&c_node, &c_dead) && Rc::ptr_eq(&c_node, &c_live));
    assert_eq!(c_node.bulk_slot_views()[0].meta.addr, live_backup);
    let (k0, k1) = (
      ObjKey::parse("g12/resolver/d0").map_err(|e| e.to_string())?,
      ObjKey::parse("g12/resolver/d1").map_err(|e| e.to_string())?,
    );
    resolved.set_li[0].drive_li[1].store.put(&k0, b"on-remote-disk0", PutCond::if_absent()).await?;
    resolved.set_li[0].drive_li[2].store.put(&k1, b"on-remote-disk1", PutCond::if_absent()).await?;
    assert_eq!(remote_disk0.get(&k0).await?.data, b"on-remote-disk0");
    assert_eq!(remote_disk1.get(&k1).await?.data, b"on-remote-disk1");
    assert!(matches!(resolved.set_li[0].drive_li[0].store, NodeObjDrive::Local(_)));
    srv.begin_drain();
    stop.trigger();
    drop(srv_task);
    Ok::<(), Box<dyn Error>>(())
  }))
}

#[test]
fn resolver_mixed_offset_is_local_owner_and_static_group_fallback() -> TestRes {
  let dir = TempDir::new("resolver-mixed")?;
  let unspec = SocketAddr::new(IpAddr::V4(Ipv4Addr::UNSPECIFIED), 19_000);
  let mut cfg = base_cfg(&dir.0, 1, unspec)?;
  let self_all = SocketAddr::new(IpAddr::V4("10.20.0.1".parse()?), 19_100);
  let self_bulk = SocketAddr::new(IpAddr::V6("fd00:20::1".parse()?), 19_200);
  let self_all_p1 = SocketAddr::new(self_all.ip(), 19_101);
  let peer2_v4 = SocketAddr::new(IpAddr::V4("10.20.0.2".parse()?), 19_301);
  let peer2_v6 = SocketAddr::new(IpAddr::V6("fd00:20::2".parse()?), 19_301);
  cfg.dir_services.advertise_endpoint_li = Some(NodeEndpointSet::new([
    NodeEndpoint::new(self_all, SpiNetClass::Private, SpiPlaneMask::ALL, 0, 200)?,
    bulk_ep(self_bulk, 1, 100)?,
  ])?);
  cfg.node.obj_peer_li = vec![self_all_p1, peer2_v4, peer2_v6];
  cfg.node.consensus_peer_li = vec![
    (2, SocketAddr::new(peer2_v4.ip(), 19_302)),
    (2, SocketAddr::new(peer2_v6.ip(), 19_302)),
  ];

  let stop = Shutdown::new();
  let n2_all = SocketAddr::new(peer2_v4.ip(), 19_400);
  let n2_all_p1 = SocketAddr::new(peer2_v4.ip(), 19_401);
  let n2_ded_bulk = SocketAddr::new(IpAddr::V6(Ipv6Addr::new(0xfd00, 0x20, 0, 0, 0, 0, 0, 0x22)), 19_500);
  let resolver = PoolDriveResolver::new(&cfg, 0, &[], &[], &stop).with_peer_endpoint_sets([(
    NodeId::new(3),
    NodeEndpointSet::new([
      NodeEndpoint::new(n2_all, SpiNetClass::Private, SpiPlaneMask::ALL, 0, 200)?,
      bulk_ep(n2_ded_bulk, 1, 100)?,
    ])?,
  )]);
  let mk_loc = |nid: &str, raddr: String| DriveLocator {
    vol_uuid: [7_u8; 16],
    node_id: Box::from(nid),
    local_path: Box::from(""),
    remote_addr: Box::from(raddr),
  };

  assert!(!resolver.is_local_owner(&mk_loc("", "0.0.0.0:19001".into())));
  assert!(!resolver.is_local_owner(&mk_loc("2", self_all_p1.to_string())));
  assert!(resolver.is_local_owner(&mk_loc("", self_all_p1.to_string())));
  assert!(resolver.is_local_owner(&mk_loc("", self_bulk.to_string())));

  let mixed = resolver.resolve_candidate_bulk_paths(&mk_loc("3", n2_ded_bulk.to_string()))?;
  let mixed_addrs: Vec<SocketAddr> = mixed.iter().map(|m| m.addr).collect();
  assert!(mixed_addrs.contains(&n2_ded_bulk) && mixed_addrs.contains(&n2_all_p1));
  assert!(!mixed_addrs.contains(&n2_all));

  let fallback = resolver.resolve_candidate_bulk_paths(&mk_loc("", peer2_v4.to_string()))?;
  let fb_addrs: Vec<SocketAddr> = fallback.iter().map(|m| m.addr).collect();
  assert_eq!(fb_addrs, vec![peer2_v4, peer2_v6]);
  Ok(())
}

#[cfg(any(
  feature = "role-consensus",
  feature = "role-kv",
  feature = "role-sql",
  feature = "role-s3",
  feature = "role-compact",
  feature = "role-cron",
  feature = "role-worker",
  feature = "dns",
  feature = "mail_send"
))]
mod seed_and_topo_cases {
  use anydb_cluster_topo::{TopoSnapshot, WireTopoDelta, WireTopoOp};
  use anydb_spi_cluster::{MemberInfo, MemberState, NodeRoleMask};
  use anydb_spi_type::{DeadlineMs, Locality, TopoVer, offset_peer_addr};
  use anydb_srv::server::{
    ListenerHandle,
    node_obj::{ObjPeerHotRefresher, spawn_obj_topo_refresh_loop},
    node_topo::{
      M_TOPO_SNAPSHOT, M_TOPO_WAIT_UPDATE, NodeTopoCoord, SVC_TOPO, WireSnapReq, WireSyncResp,
    },
  };
  use hio_quic_plain::PlainStream;
  use hio_rpc::{
    CallCtx, MsgKind, PathMeta, PlaneMask, RpcFrame, RpcHandler, RpcResult, RpcServer, decode_msg,
    encode_msg, send_err, write_frame,
  };

  use super::*;

  fn ctrl_ep(addr: SocketAddr, nic_group: u8, weight: u16) -> Result<NodeEndpoint, Box<dyn Error>> {
    ctrl_or_bulk_ep(addr, SpiPlaneMask::CONTROL, nic_group, weight)
  }

  fn snap_with(ver: u64, member_li: Vec<MemberInfo>) -> TopoSnapshot {
    TopoSnapshot {
      ver: TopoVer(ver),
      tombstone_gc_ver: TopoVer(0),
      ring: None,
      member_li,
      shard_override_li: Vec::new(),
      shard_tombstone_li: Vec::new(),
      prefix_override_li: Vec::new(),
      prefix_tombstone_li: Vec::new(),
      shard_max_epoch_li: Vec::new(),
    }
  }

  #[derive(Default)]
  struct MockTopoStats {
    wait_reqs: u64,
    delta_resps: u64,
    max_wait_min_ver: u64,
  }

  #[derive(Clone)]
  struct MockTopoHandler {
    coord: NodeTopoCoord,
    stats: Rc<RefCell<MockTopoStats>>,
  }

  impl RpcHandler<PlatDriver> for MockTopoHandler {
    async fn handle(
      &self,
      _ctx: CallCtx,
      first: RpcFrame,
      mut stream: PlainStream<PlatDriver>,
    ) -> RpcResult<()> {
      if first.service_id != SVC_TOPO
        || !matches!(first.method_id, M_TOPO_SNAPSHOT | M_TOPO_WAIT_UPDATE)
      {
        return send_err(&mut stream, first.service_id, first.method_id, 404, "unknown").await;
      }
      let Ok(req) = decode_msg::<WireSnapReq>(&first.payload) else {
        return send_err(&mut stream, SVC_TOPO, first.method_id, 400, "bad req").await;
      };
      let is_wait = first.method_id == M_TOPO_WAIT_UPDATE;
      if is_wait {
        {
          let mut stats = self.stats.borrow_mut();
          stats.wait_reqs += 1;
          stats.max_wait_min_ver = stats.max_wait_min_ver.max(req.min_ver);
        }
        let wait_dur = Duration::from_millis(req.wait_ms.clamp(10, 10_000));
        self.coord.wait_for_update(req.min_ver, wait_dur).await;
      }
      let resp = match self.coord.build_snapshot().await {
        Ok((ver, shard_count, _)) if ver <= req.min_ver && (is_wait || req.min_ver > 0) => {
          WireSyncResp::Unchanged { ver, shard_count }
        }
        Ok((ver, shard_count, snap)) if is_wait && req.min_ver > 0 && ver == req.min_ver + 1 => {
          self.stats.borrow_mut().delta_resps += 1;
          let op_li = snap
            .to_wire()
            .member_li
            .into_iter()
            .map(|entry| WireTopoOp::UpsertMember(entry.member))
            .collect();
          WireSyncResp::Deltas { ver, shard_count, delta_li: vec![WireTopoDelta { ver, op_li }] }
        }
        Ok((ver, shard_count, snap)) => {
          WireSyncResp::Snapshot { ver, shard_count, snap: snap.to_wire() }
        }
        Err(err) => WireSyncResp::Err { message: err.to_string() },
      };
      let frame = RpcFrame::new(MsgKind::RespOk, SVC_TOPO, first.method_id, encode_msg(&resp)?);
      write_frame(&mut stream, &frame, true).await
    }
  }

  async fn spawn_mock_topo_server(
    coord: NodeTopoCoord,
    addr: SocketAddr,
    route: u8,
    stop: &Shutdown,
  ) -> Result<(SocketAddr, ListenerHandle, Rc<RefCell<MockTopoStats>>), Box<dyn Error>> {
    let ep = server_ep(addr, route)?;
    let bound = ep.local_addr()?;
    let stats = Rc::new(RefCell::new(MockTopoStats::default()));
    let (h_stats, task_stop) = (Rc::clone(&stats), stop.clone());
    let handle = spawn_local(async move {
      let _ = hio::select(
        task_stop.wait(),
        RpcServer::new(ep).serve(MockTopoHandler { coord, stats: h_stats }),
      )
      .await;
      Ok(())
    });
    Ok((bound, handle, stats))
  }

  async fn wait_until(msg: &str, mut cond: impl FnMut() -> bool) {
    let dl = Instant::now() + TIMEOUT;
    while !cond() {
      assert!(Instant::now() < dl, "{msg}");
      sleep(Duration::from_millis(10)).await;
    }
  }

  struct FailoverRig {
    addr_a: SocketAddr,
    addr_b: SocketAddr,
    srvs: [Rc<ObjRpcServer<PlatDriver, MemObjStore>>; 2],
    coord: NodeTopoCoord,
    inc: u64,
    snap: TopoSnapshot,
    ctrls: [SocketAddr; 2],
    primary_stop: Shutdown,
    primary_h: Option<ListenerHandle>,
    primary_stats: Rc<RefCell<MockTopoStats>>,
    backup_stats: Rc<RefCell<MockTopoStats>>,
    peer_conn: Rc<ObjPeerConn<PlatDriver>>,
    handles: Vec<ListenerHandle>,
  }

  impl FailoverRig {
    async fn failover_to_b(
      &mut self,
      expected_ver: TopoVer,
      msg: &str,
    ) -> Result<(), Box<dyn Error>> {
      self.primary_stop.trigger();
      if let Some(h) = self.primary_h.take() {
        let _ = timeout(TIMEOUT, h).await;
      }
      let eps = NodeEndpointSet::new([
        ctrl_ep(self.ctrls[0], 0, 300)?,
        ctrl_ep(self.ctrls[1], 1, 100)?,
        bulk_ep(self.addr_b, 2, 200)?,
      ])?;
      assert!(self.coord.update_member_endpoints(NodeId::new(1), self.inc, eps, expected_ver).await?);
      self.srvs[0].begin_drain();
      wait_until(msg, || self.peer_conn.addr() == self.addr_b).await;
      assert!(self.backup_stats.borrow().wait_reqs >= 1);
      Ok(())
    }

    async fn shutdown(self, stop: &Shutdown) {
      self.srvs[1].begin_drain();
      stop.trigger();
      for h in self.handles {
        let _ = timeout(TIMEOUT, h).await;
      }
    }
  }

  async fn start_failover_rig(
    [ctrl_a, ctrl_b, bind_a]: [SocketAddr; 3],
    route_base: u8,
    stop: &Shutdown,
    mk_init_eps: impl FnOnce(SocketAddr) -> Result<NodeEndpointSet, Box<dyn Error>>,
  ) -> Result<FailoverRig, Box<dyn Error>> {
    let backing = MemObjStore::new();
    let (addr_a, srv_a) = spawn_mem_obj_srv(bind_a, route_base, backing.clone())?;
    let (addr_b, srv_b) = spawn_mem_obj_srv(v4_loopback(), route_base + 1, backing)?;
    let primary_stop = stop.child();
    let coord = NodeTopoCoord::new(16);
    let coord_h = coord.spawn_actor(stop)?;
    let (inc, _, _, snap) = coord
      .allocate_incarnation_with_snapshot(
        NodeId::new(1),
        (Locality::default(), mk_init_eps(addr_a)?),
        NodeRoleMask::DATA,
        NodeRoleMask::DATA,
        true,
      )
      .await?;
    let (ctrl_primary, primary_h, primary_stats) =
      spawn_mock_topo_server(coord.clone(), ctrl_a, route_base + 2, &primary_stop).await?;
    let (ctrl_backup, backup_h, backup_stats) =
      spawn_mock_topo_server(coord.clone(), ctrl_b, route_base + 3, stop).await?;
    let cli_ep = Rc::new(server_ep(v4_loopback(), route_base + 4)?);
    let conn = cli_ep.connect(addr_a).await?;
    let meta = PathMeta::new(addr_a).with_planes(PlaneMask::BULK).with_weight(100);
    let peer_conn = Rc::new(ObjPeerConn::with_bulk_conns(cli_ep, vec![(meta, conn)])?);
    let refresher = ObjPeerHotRefresher::new(0, vec![(vec![addr_a], Rc::clone(&peer_conn))]);
    let refresh_h = spawn_obj_topo_refresh_loop(0, vec![ctrl_primary], refresher, stop)?;
    wait_until("timed out waiting for initial poll", || {
      primary_stats.borrow().wait_reqs > 0 || backup_stats.borrow().wait_reqs > 0
    })
    .await;
    Ok(FailoverRig {
      addr_a,
      addr_b,
      srvs: [srv_a, srv_b],
      coord,
      inc,
      snap,
      ctrls: [ctrl_primary, ctrl_backup],
      primary_stop,
      primary_h: Some(primary_h),
      primary_stats,
      backup_stats,
      peer_conn,
      handles: vec![refresh_h, backup_h, coord_h],
    })
  }

  #[test]
  fn seed_cache_learns_backup_control_from_update_endpoints_delta_and_fails_over() -> TestRes {
    let runtime = Runtime::new()?;
    runtime.block_on(Box::pin(async {
      let (stop, ctrl_a, ctrl_b) = (Shutdown::new(), free_udp_addr()?, free_udp_addr()?);
      let mut rig = start_failover_rig([ctrl_a, ctrl_b, v4_loopback()], 30, &stop, |addr_a| {
        Ok(NodeEndpointSet::new([ctrl_ep(ctrl_a, 0, 300)?, bulk_ep(addr_a, 0, 100)?])?)
      })
      .await?;
      let client: PeerObjClient<PlatDriver> =
        PeerObjClient::remote_pool_reconnect(Rc::clone(&rig.peer_conn), TIMEOUT);
      let k0 = ObjKey::parse("g12/seed-delta/k0").map_err(|e| e.to_string())?;
      client.put(&k0, b"before-ctrl-failover", PutCond::if_absent()).await?;
      let eps_v3 = NodeEndpointSet::new([
        ctrl_ep(rig.ctrls[0], 0, 300)?,
        ctrl_ep(rig.ctrls[1], 1, 100)?,
        bulk_ep(rig.addr_a, 0, 100)?,
      ])?;
      assert!(rig.coord.update_member_endpoints(NodeId::new(1), rig.inc, eps_v3, rig.snap.ver).await?);
      let (_, snap_v3) = rig.coord.snapshot().await?;
      let (primary_wait_before, backup_wait_before) = (
        rig.primary_stats.borrow().wait_reqs,
        rig.backup_stats.borrow().wait_reqs,
      );
      // MultiPathRpcClient may send the post-delta long poll or cold probe to backup control.
      wait_until("timed out waiting for delta", || {
        let primary = rig.primary_stats.borrow();
        let backup = rig.backup_stats.borrow();
        primary.delta_resps > 0
          && primary.max_wait_min_ver.max(backup.max_wait_min_ver) >= snap_v3.ver.0
          && (primary.wait_reqs > primary_wait_before || backup.wait_reqs > backup_wait_before)
      })
      .await;
      rig.failover_to_b(snap_v3.ver, "timed out waiting for backup CONTROL failover").await?;
      let k1 = ObjKey::parse("g12/seed-delta/k1").map_err(|e| e.to_string())?;
      client.put(&k1, b"after-backup-ctrl-delta", PutCond::if_absent()).await?;
      assert_eq!(client.get(&k0).await?.data, b"before-ctrl-failover");
      assert_eq!(client.get(&k1).await?.data, b"after-backup-ctrl-delta");
      rig.shutdown(&stop).await;
      Ok::<(), Box<dyn Error>>(())
    }))
  }

  #[test]
  fn seed_cache_recognizes_colocated_plus2_and_resolver_syncs_topo_snapshot() -> TestRes {
    let runtime = Runtime::new()?;
    runtime.block_on(Box::pin(async {
      let (base_a, base_b) = (free_peer_block()?, free_peer_block()?);
      let (ctrl_a, ctrl_b) = (offset_peer_addr(base_a, 2), offset_peer_addr(base_b, 2));
      let stop = Shutdown::new();
      let mut rig = start_failover_rig([ctrl_a, ctrl_b, offset_peer_addr(base_a, 1)], 40, &stop, |_| {
        Ok(NodeEndpointSet::new([
          ctrl_or_bulk_ep(base_a, SpiPlaneMask::ALL, 0, 300)?,
          ctrl_or_bulk_ep(base_b, SpiPlaneMask::ALL, 1, 100)?,
        ])?)
      })
      .await?;
      rig.failover_to_b(rig.snap.ver, "timed out waiting for +2 backup failover").await?;
      rig.shutdown(&stop).await;

      let dir = TempDir::new("resolver-snap")?;
      let cfg = base_cfg(&dir.0, 9, free_peer_block()?)?;
      let (base_a_p1, base_b_p1) = (offset_peer_addr(base_a, 1), offset_peer_addr(base_b, 1));
      let seed_conn = make_disconnected_peer_conn_from_endpoints(
        &NodeEndpointSet::from_addr(base_a_p1, SpiNetClass::Private, SpiPlaneMask::BULK)?,
        0,
        None,
      )?;
      let mk_m = |ver, state, eps| MemberInfo {
        id: NodeId::new(2),
        incarnation: 1,
        locality: Locality::default(),
        endpoint_li: eps,
        state,
        roles: NodeRoleMask::DATA,
        ready_roles: NodeRoleMask::DATA,
        ver: TopoVer(ver),
        last_seen_ms: DeadlineMs(1),
      };
      let eps_all_a = NodeEndpointSet::from_addr(base_a, SpiNetClass::Private, SpiPlaneMask::ALL)?;
      let eps_all_b = NodeEndpointSet::from_addr(base_b, SpiNetClass::Private, SpiPlaneMask::ALL)?;
      let resolver_stop = Shutdown::new();
      let resolver = Rc::new(
        PoolDriveResolver::new(&cfg, 0, &[], &[(base_a_p1, Rc::clone(&seed_conn))], &resolver_stop)
          .with_topo_snapshot(&snap_with(1, vec![mk_m(1, MemberState::Active, eps_all_a)])),
      );
      let loc = DriveLocator {
        vol_uuid: [1_u8; 16],
        node_id: Box::from("2"),
        local_path: Box::from(""),
        remote_addr: Box::from(base_a_p1.to_string()),
      };
      assert_eq!(resolver.cached_peer_conn(NodeId::new(2)).map(|c| c.addr()), Some(base_a_p1));

      resolver.sync_topo_snapshot(&snap_with(2, vec![mk_m(2, MemberState::Active, eps_all_b.clone())]));
      assert_eq!(resolver.resolve_candidate_bulk_paths(&loc)?[0].addr, base_b_p1);
      assert_eq!(seed_conn.addr(), base_b_p1);
      assert!(resolver.cached_peer_conn_for_addr(base_a_p1).is_none());
      assert!(resolver.cached_peer_conn_for_addr(base_b_p1).is_some());

      let pub_addr = free_udp_addr()?;
      let pub_ep = NodeEndpointSet::from_addr(pub_addr, SpiNetClass::Public, SpiPlaneMask::BULK)?;
      resolver.sync_topo_snapshot(&snap_with(3, vec![mk_m(3, MemberState::Active, pub_ep)]));
      assert!(resolver.cached_peer_conn_for_addr(pub_addr).is_none());
      let pub_desc = TopoPoolDesc {
        pool_id: PoolId(9),
        profile: single_drive_profile(8192),
        weight: 100,
        state: PoolState::Active,
        tier: Box::from("default"),
        sets: vec![TopoSetDesc {
          set_id: SetId(0),
          drives: vec![TopoDriveDesc { endpoint: Box::from("pub-d0"), online: true, locator: loc.clone() }],
        }],
      };
      assert!(Rc::clone(&resolver).resolve_pool(pub_desc).await.is_err());

      resolver.sync_topo_snapshot(&snap_with(4, vec![mk_m(4, MemberState::Down, eps_all_b)]));
      assert!(resolver.cached_peer_conn(NodeId::new(2)).is_none());
      assert!(resolver.cached_peer_conn_for_addr(base_b_p1).is_none());
      assert_eq!(resolver.resolve_candidate_bulk_paths(&loc)?[0].addr, base_a_p1);
      Ok::<(), Box<dyn Error>>(())
    }))
  }
}
