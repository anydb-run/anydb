//! Integration tests for `RpcWitnessLeaseAuthority` hot endpoint updates (`UpdateEndpoints`),
//! overlapping path expansion/shrink, and dynamic `WITNESS` membership with `NodeId`-keyed
//! cooldown stability (`G11` / `G12`).

#![cfg(feature = "role-kv")]

use core::{cell::RefCell, future::Future, time::Duration};
use std::{
  env,
  error::Error,
  fs,
  net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr, TcpListener, UdpSocket},
  path::PathBuf,
  process,
  rc::Rc,
  sync::atomic::{AtomicU64, Ordering},
  time::Instant,
};

use anydb_cluster_topo::{TopoSnapshot, from_wire_endpoint_li, from_wire_locality};
use anydb_kv_shard::lease_rpc::{
  LeaseBeginHandoffReq, LeasePublishReq, LeaseRenewReq, LeaseRevokeReq, LeaseRpcResp,
  M_LEASE_BEGIN_HANDOFF, M_LEASE_PUBLISH, M_LEASE_RENEW, M_LEASE_REVOKE, SVC_LEASE, WireLeaseErr,
  WireLeaseView,
};
use anydb_mock_obj::MemObjStore;
use anydb_net::Shutdown;
use anydb_obj_server::{ObjRpcServer, PeerObjClient};
use anydb_spi_cluster::{MemberInfo, NodeRoleMask};
use anydb_spi_obj::{
  DeleteCond, ListPage, ListPageReq, ObjData, ObjKey, ObjMeta, ObjResult, ObjStorageStats,
  ObjStore, ObjStreamStore, PutCond, RangeSpec, StreamGetReq, StreamPutInit, UnsupportedPinned,
};
use anydb_spi_type::{
  EngineId, Epoch, Locality, NetClass, NodeEndpoint, NodeEndpointSet, NodeId, PlaneMask, ShardId,
  TopoVer,
};
use anydb_srv::{
  config::{FileCfg, build_cfg, configure_cmd},
  error::Result as SrvResult,
  role::{CompiledRoleMask, NodeRole, validate_node_roles},
  server::{
    ListenerHandle,
    node_kv::{KvNodeMesh, NodeKvBootOpts, boot_node_kv_with_mesh},
    node_topo::{
      M_TOPO_ALLOC_INC, M_TOPO_ANNOUNCE, M_TOPO_HEARTBEAT, M_TOPO_INIT_FORMAT, M_TOPO_LIFECYCLE,
      M_TOPO_REDIRECT_GRANT, M_TOPO_REMOVE_GRANT_AT_EPOCH, M_TOPO_SHARD_OP, M_TOPO_SNAPSHOT,
      M_TOPO_UPDATE_ENDPOINTS, M_TOPO_WAIT_UPDATE, MemberUpdate, NodeShardCtrlCmd, NodeTopoCoord,
      SVC_TOPO, WireAllocIncReq, WireAllocIncResp, WireAnnounceReq, WireHeartbeatResp,
      WireInitFormatReq, WireInitFormatResp, WireLifecycleReq, WireRedirectGrantReq,
      WireShardOpReq, WireSnapReq, WireSyncResp, WireUpdateEndpointsReq,
    },
    obj_adapter::NodeObjStore,
  },
};
use clap_args::clap::Command;
use hio::{
  PlatDriver, Runtime, current_net_core, spawn_local,
  time::{sleep, timeout},
};
use hio_chan::mpmc;
use hio_exec::{Either, select};
use hio_quic_plain::{DcidRoute, PlainCfg, PlainConn, PlainEndpoint, PlainMode, PlainStream};
use hio_rpc::{
  CallCtx, MsgKind, MultiPathRpcClient, PathMeta, PlaneMask as RpcPlaneMask, RpcFrame, RpcResult,
  RpcServerCore, ServerLimits, StreamRpcHandler, decode_msg, encode_msg, send_rpc_err,
  write_rpc_frame,
};
use ihash::HashMap;

const TIMEOUT: Duration = Duration::from_secs(6);
type TestRes<T = ()> = Result<T, Box<dyn Error>>;
type RpcOut = Result<Vec<u8>, (u16, &'static str)>;

static DIR_SEQ: AtomicU64 = AtomicU64::new(0);

struct TempDir(PathBuf);

impl Drop for TempDir {
  fn drop(&mut self) {
    let _ = fs::remove_dir_all(&self.0);
  }
}

fn v4_lo() -> SocketAddr {
  SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0)
}

fn alt_lo() -> SocketAddr {
  if UdpSocket::bind((Ipv6Addr::LOCALHOST, 0)).is_ok() {
    SocketAddr::new(IpAddr::V6(Ipv6Addr::LOCALHOST), 0)
  } else {
    v4_lo()
  }
}

fn free_peer_block(ip: IpAddr) -> TestRes<SocketAddr> {
  for _ in 0..64 {
    if let Ok(u0) = UdpSocket::bind(SocketAddr::new(ip, 0)) {
      let p = u0.local_addr()?.port();
      if p < 65_000
        && UdpSocket::bind(SocketAddr::new(ip, p + 1)).is_ok()
        && UdpSocket::bind(SocketAddr::new(ip, p + 2)).is_ok()
      {
        return Ok(SocketAddr::new(ip, p));
      }
    }
  }
  Err("failed to allocate 3 consecutive UDP ports".into())
}

fn server_ep(addr: SocketAddr, route: u8) -> TestRes<PlainEndpoint<PlatDriver>> {
  let cfg = PlainCfg::new(DcidRoute::new(0, route)).with_mode(PlainMode::Crc32c);
  Ok(PlainEndpoint::bind(current_net_core(), addr, cfg)?)
}

fn ep(addr: SocketAddr, plane: PlaneMask, nic: u8, w: u16) -> TestRes<NodeEndpoint> {
  Ok(NodeEndpoint::new(addr, NetClass::Private, plane, nic, w)?)
}

fn single_ep(addr: SocketAddr, plane: PlaneMask, nic: u8) -> TestRes<NodeEndpointSet> {
  Ok(NodeEndpointSet::single(ep(addr, plane, nic, 200)?)?)
}

fn all_pair(a: (SocketAddr, u8, u16), b: (SocketAddr, u8, u16)) -> TestRes<NodeEndpointSet> {
  Ok(NodeEndpointSet::new([
    ep(a.0, PlaneMask::ALL, a.1, a.2)?,
    ep(b.0, PlaneMask::ALL, b.1, b.2)?,
  ])?)
}

#[derive(Clone)]
struct IdentMemObj(MemObjStore, [u8; 16]);

macro_rules! fwd_obj_methods {
  (fn $name:ident($($arg:ident: $ty:ty),*) -> $ret:ty; $($rest:tt)*) => {
    fn $name(&self, $($arg: $ty),*) -> impl Future<Output = $ret> { self.0.$name($($arg),*) }
    fwd_obj_methods!($($rest)*);
  };
  ([$($g:ident),*] fn $name:ident($($arg:ident: $ty:ty),*) -> $ret:ty where [$($w:tt)*]; $($rest:tt)*) => {
    fn $name<$($g),*>(&self, $($arg: $ty),*) -> impl Future<Output = $ret> where $($w)* { self.0.$name($($arg),*) }
    fwd_obj_methods!($($rest)*);
  };
  () => {};
}

impl ObjStore for IdentMemObj {
  fwd_obj_methods! {
    fn put(k: &ObjKey, d: &[u8], c: PutCond) -> ObjResult<ObjMeta>;
    fn get(k: &ObjKey) -> ObjResult<ObjData>;
    fn range_read(k: &ObjKey, r: RangeSpec) -> ObjResult<Vec<u8>>;
    fn head(k: &ObjKey) -> ObjResult<ObjMeta>;
    fn delete(k: &ObjKey, c: DeleteCond) -> ObjResult<bool>;
    fn list_page(r: &ListPageReq) -> ObjResult<ListPage>;
    fn fence_epoch(s: &str, e: Epoch) -> ObjResult<Epoch>;
  }
  fn cluster_identity(&self) -> Option<[u8; 16]> {
    Some(self.1)
  }
  fn storage_stats(&self) -> ObjStorageStats {
    self.0.storage_stats()
  }
}

impl ObjStreamStore for IdentMemObj {
  type PinnedFile = UnsupportedPinned;
  fwd_obj_methods! {
    [F, Fut] fn put_stream(i: StreamPutInit, n: F) -> ObjResult<ObjMeta>
      where [F: FnMut() -> Fut, Fut: Future<Output = ObjResult<Option<Vec<u8>>>>];
    [F, Fut] fn get_stream(r: StreamGetReq, c: F) -> ObjResult<u64>
      where [F: FnMut(Vec<u8>) -> Fut, Fut: Future<Output = ObjResult<()>>];
  }
}

#[derive(Default)]
struct WitnessMockStats {
  lease_conns: Vec<u64>,
  lease_hits: u64,
  renew_hits: u64,
  drop_lease: bool,
}

#[derive(Default)]
struct LeaseState {
  epoch_hwm: HashMap<u64, u64>,
  leases: HashMap<u64, WireLeaseView>,
}

#[derive(Clone)]
struct MockLeaseWitness {
  coord: NodeTopoCoord,
  leases: Rc<RefCell<LeaseState>>,
  stats: Rc<RefCell<WitnessMockStats>>,
  conn_id: u64,
}

type StatsRc = Rc<RefCell<WitnessMockStats>>;
type WitnessSpawn = (SocketAddr, StatsRc, Option<ListenerHandle>);

fn enc_msg<T: icode::Encode>(v: &T) -> RpcOut {
  encode_msg(v).map_err(|_| (500_u16, "encode"))
}

fn dec_msg<T: for<'a> icode::Decode<'a>>(p: &[u8]) -> Result<T, (u16, &'static str)> {
  decode_msg(p).map_err(|_| (400_u16, "bad req"))
}

fn enc_sync(res: SrvResult<(u64, u32, TopoSnapshot)>, min_v: u64) -> RpcOut {
  match res {
    Ok((ver, shard_count, _)) if min_v > 0 && ver <= min_v => {
      enc_msg(&WireSyncResp::Unchanged { ver, shard_count })
    }
    Ok((ver, sc, s)) => enc_msg(&WireSyncResp::Snapshot {
      ver,
      shard_count: sc,
      snap: s.to_wire(),
    }),
    Err(e) => enc_msg(&WireSyncResp::Err {
      message: e.to_string(),
    }),
  }
}

async fn lc_ok(f: impl Future<Output = ()>) -> SrvResult<()> {
  f.await;
  Ok(())
}

async fn topo_alloc_inc(c: &NodeTopoCoord, payload: &[u8]) -> RpcOut {
  let r: WireAllocIncReq = dec_msg(payload)?;
  let loc = from_wire_locality(r.locality).map_err(|_| (400_u16, "bad net"))?;
  let eps = from_wire_endpoint_li(r.endpoint_li).map_err(|_| (400_u16, "bad net"))?;
  let (rl, rd) = (
    NodeRoleMask::from_raw(r.roles),
    NodeRoleMask::from_raw(r.ready_roles),
  );
  let res = c
    .allocate_incarnation_with_snapshot(NodeId(r.id), (loc, eps), rl, rd, r.active)
    .await;
  enc_msg(&match res {
    Ok((incarnation, ver, shard_count, snap)) => WireAllocIncResp {
      ok: true,
      incarnation,
      ver,
      shard_count,
      snap: Some(snap.to_wire()),
      err: String::new(),
    },
    Err(e) => WireAllocIncResp {
      err: e.to_string(),
      ..Default::default()
    },
  })
}

async fn topo_announce(c: &NodeTopoCoord, payload: &[u8]) -> RpcOut {
  let r: WireAnnounceReq = dec_msg(payload)?;
  let loc = from_wire_locality(r.locality).map_err(|_| (400_u16, "bad net"))?;
  let eps = from_wire_endpoint_li(r.endpoint_li).map_err(|_| (400_u16, "bad net"))?;
  let upd = MemberUpdate {
    id: NodeId(r.id),
    incarnation: r.incarnation,
    locality: loc,
    endpoint_li: eps,
    roles: NodeRoleMask::from_raw(r.roles),
    ready_roles: NodeRoleMask::from_raw(r.ready_roles),
    active: r.active,
  };
  let res = c.authoritative_announce(upd, r.grant_li, 4).await;
  enc_sync(res.map(|(sc, s)| (s.ver.0, sc, s)), 0)
}

async fn topo_mut(c: &NodeTopoCoord, method: u32, payload: &[u8]) -> RpcOut {
  use WireLifecycleReq as L;
  let (sid, oid, ep) = (ShardId::new, NodeId, Epoch::new);
  let res = match method {
    M_TOPO_UPDATE_ENDPOINTS => {
      let r: WireUpdateEndpointsReq = dec_msg(payload)?;
      let eps = from_wire_endpoint_li(r.endpoint_li).map_err(|_| (400_u16, "bad net"))?;
      c.update_member_endpoints(oid(r.id), r.incarnation, eps, TopoVer(r.expected_ver))
        .await
        .map(|_| ())
    }
    M_TOPO_LIFECYCLE => match dec_msg::<L>(payload)? {
      L::BeginDrain {
        node_id: n,
        incarnation: i,
        ..
      } => c.begin_drain_member(oid(n), i).await,
      L::MarkDown {
        node_id: n,
        incarnation: i,
        ..
      } => c.mark_down_member(oid(n), i).await,
      L::UpsertGrant {
        shard_id: s,
        owner: o,
        epoch: e,
      } => lc_ok(c.upsert_shard_grant(sid(s), oid(o), ep(e))).await,
      L::RemoveGrant { .. } => return Err((400, "remove requires epoch")),
      L::SetShardCount { shard_count: sc } => lc_ok(c.set_shard_count(sc)).await,
    },
    M_TOPO_SHARD_OP | M_TOPO_REMOVE_GRANT_AT_EPOCH => {
      let r: WireShardOpReq = dec_msg(payload)?;
      if r.epoch == 0 || (method != M_TOPO_SHARD_OP && !r.remove) {
        return Err((400, "bad shard op"));
      }
      let g = (sid(r.shard_id), oid(r.owner), ep(r.epoch));
      if r.remove {
        c.remove_shard_grant_at_epoch(g.0, g.1, g.2).await;
      } else {
        c.upsert_shard_grant(g.0, g.1, g.2).await;
      }
      Ok(())
    }
    M_TOPO_REDIRECT_GRANT => {
      let r: WireRedirectGrantReq = dec_msg(payload)?;
      if r.owner == 0 || r.epoch == 0 {
        return Err((400, "bad redirect grant"));
      }
      let tgt = (r.target_owner != 0).then_some(oid(r.target_owner));
      c.redirect_shard_grant(sid(r.shard_id), oid(r.owner), ep(r.epoch), tgt)
        .await
        .map(|_| ())
    }
    _ => return Err((404, "unknown topo op")),
  };
  match res {
    Ok(()) => enc_sync(c.build_snapshot().await, 0),
    Err(e) => enc_msg(&WireSyncResp::Err {
      message: e.to_string(),
    }),
  }
}

impl MockLeaseWitness {
  fn handle_lease(&self, method_id: u32, payload: &[u8]) -> LeaseRpcResp {
    let bad = |m: &str| LeaseRpcResp::Err(WireLeaseErr::InvalidInput(String::from(m)));
    let grant = |owner, epoch, seq, ttl_ms| LeaseRpcResp::Grant {
      owner,
      epoch,
      seq,
      ttl_ms,
    };
    {
      let mut st = self.stats.borrow_mut();
      st.lease_hits += 1;
      st.renew_hits += u64::from(method_id == M_LEASE_RENEW);
      if !st.lease_conns.contains(&self.conn_id) {
        st.lease_conns.push(self.conn_id);
      }
    }
    let mut st = self.leases.borrow_mut();
    match method_id {
      M_LEASE_BEGIN_HANDOFF => {
        let Ok(r) = decode_msg::<LeaseBeginHandoffReq>(payload) else {
          return bad("handoff");
        };
        let next = st.epoch_hwm.get(&r.shard).copied().unwrap_or(0) + 1;
        st.epoch_hwm.insert(r.shard, next);
        grant(r.owner, next, 0, 0)
      }
      M_LEASE_PUBLISH => {
        let Ok(r) = decode_msg::<LeasePublishReq>(payload) else {
          return bad("publish");
        };
        let v = WireLeaseView {
          fenced_epoch: r.epoch,
          owner: Some(r.owner),
          epoch: r.epoch,
          seq: 1,
          ttl_ms: r.ttl_ms,
        };
        st.leases.insert(r.shard, v);
        grant(r.owner, r.epoch, 1, r.ttl_ms)
      }
      M_LEASE_RENEW => {
        let Ok(r) = decode_msg::<LeaseRenewReq>(payload) else {
          return bad("renew");
        };
        let Some(v) = st.leases.get_mut(&r.shard) else {
          return LeaseRpcResp::Err(WireLeaseErr::LeaseExpired);
        };
        (v.seq, v.ttl_ms) = (v.seq + 1, r.ttl_ms);
        grant(r.owner, r.epoch, v.seq, r.ttl_ms)
      }
      M_LEASE_REVOKE => {
        let Ok(r) = decode_msg::<LeaseRevokeReq>(payload) else {
          return bad("revoke");
        };
        if let Some(v) = st.leases.get_mut(&r.shard) {
          (v.owner, v.seq) = (None, r.seq + 1);
        }
        LeaseRpcResp::Unit
      }
      _ => bad("bad lease op"),
    }
  }

  async fn handle_topo(&self, method: u32, payload: &[u8]) -> RpcOut {
    let c = &self.coord;
    match method {
      M_TOPO_INIT_FORMAT => {
        let r: WireInitFormatReq = dec_msg(payload)?;
        let sc = if r.requested_shard_count == 0 {
          4
        } else {
          r.requested_shard_count
        };
        let _ = c.set_shard_format(sc, r.route_alg_ver).await;
        enc_msg(&WireInitFormatResp {
          ok: true,
          shard_count: sc,
          route_alg_ver: r.route_alg_ver,
          ..Default::default()
        })
      }
      M_TOPO_SNAPSHOT | M_TOPO_WAIT_UPDATE => {
        let r: WireSnapReq = dec_msg(payload)?;
        if method == M_TOPO_WAIT_UPDATE {
          let w = Duration::from_millis(r.wait_ms.clamp(10, 10_000));
          c.wait_for_update(r.min_ver, w).await;
        }
        enc_sync(c.build_snapshot().await, r.min_ver)
      }
      M_TOPO_ALLOC_INC => topo_alloc_inc(c, payload).await,
      M_TOPO_ANNOUNCE => topo_announce(c, payload).await,
      M_TOPO_HEARTBEAT => enc_msg(&WireHeartbeatResp {
        ok: true,
        ..Default::default()
      }),
      _ => topo_mut(c, method, payload).await,
    }
  }
}

impl StreamRpcHandler<PlainStream<PlatDriver>> for MockLeaseWitness {
  async fn handle(
    &self,
    _ctx: CallCtx,
    first: RpcFrame,
    mut stream: PlainStream<PlatDriver>,
  ) -> RpcResult<()> {
    let (svc, m) = (first.service_id, first.method_id);
    let out = match svc {
      SVC_LEASE if self.stats.borrow().drop_lease => return Ok(()),
      SVC_LEASE => encode_msg(&self.handle_lease(m, &first.payload)).map_err(|_| (500_u16, "enc")),
      SVC_TOPO => self.handle_topo(m, &first.payload).await,
      _ => Err((404, "bad svc")),
    };
    match out {
      Ok(p) => {
        let f = RpcFrame::new(MsgKind::RespOk, svc, m, p);
        write_rpc_frame(&mut stream, &f, true).await
      }
      Err((code, msg)) => send_rpc_err(&mut stream, svc, m, code, msg).await,
    }
  }
}

struct WitnessEnv {
  dir: TempDir,
  stop: Shutdown,
  coord: NodeTopoCoord,
  leases: Rc<RefCell<LeaseState>>,
  handles: Vec<ListenerHandle>,
}

impl WitnessEnv {
  async fn new(tag: &str) -> TestRes<Self> {
    let seq = DIR_SEQ.fetch_add(1, Ordering::Relaxed);
    let path = env::temp_dir().join(format!("anydb-g12-{tag}-{}-{seq}", process::id()));
    let _ = fs::remove_dir_all(&path);
    fs::create_dir_all(&path)?;
    let (stop, coord) = (Shutdown::new(), NodeTopoCoord::new(4));
    let handles = vec![coord.spawn_actor(&stop)?];
    Ok(Self {
      dir: TempDir(path),
      stop,
      coord,
      leases: Rc::default(),
      handles,
    })
  }

  async fn spawn_witness(
    &mut self,
    bind: SocketAddr,
    route: u8,
    stop: Option<&Shutdown>,
  ) -> TestRes<WitnessSpawn> {
    let endpoint = server_ep(bind, route)?;
    let addr = endpoint.local_addr()?;
    let handler = MockLeaseWitness {
      coord: self.coord.clone(),
      leases: Rc::clone(&self.leases),
      stats: Rc::default(),
      conn_id: 0,
    };
    let stats = Rc::clone(&handler.stats);
    let core = RpcServerCore::new(ServerLimits::default());
    let task_stop = stop.unwrap_or(&self.stop).clone();
    let mut conn_id = 0_u64;
    let h = spawn_local(async move {
      loop {
        let Either::Right(Ok(conn)) = select(task_stop.wait(), endpoint.accept()).await else {
          break;
        };
        conn_id += 1;
        let w = MockLeaseWitness {
          conn_id,
          ..handler.clone()
        };
        core.spawn_conn(conn, w);
      }
      endpoint.close_now();
      core.shutdown().await;
      Ok(())
    });
    let ret = if stop.is_some() {
      Some(h)
    } else {
      self.handles.push(h);
      None
    };
    Ok((addr, stats, ret))
  }

  async fn boot_kv(&mut self, route: u8, peers: Vec<(u32, SocketAddr)>) -> TestRes<KvNodeMesh> {
    let obj_ep = server_ep(v4_lo(), route)?;
    let obj_addr = obj_ep.local_addr()?;
    let obj_srv = ObjRpcServer::new(obj_ep, IdentMemObj(MemObjStore::new(), [7_u8; 16]));
    let obj_stop = self.stop.clone();
    self.handles.push(spawn_local(async move {
      let _ = select(obj_stop.wait(), obj_srv.serve()).await;
      Ok(())
    }));
    let conn = server_ep(v4_lo(), route + 1)?.connect(obj_addr).await?;
    let mp = Rc::new(MultiPathRpcClient::<PlainConn<PlatDriver>>::with_default());
    mp.add_path(
      PathMeta::new(obj_addr).with_planes(RpcPlaneMask::BULK),
      conn.clone(),
    )?;
    let obj_cli: PeerObjClient<PlatDriver, _> =
      PeerObjClient::remote_conn_drive_multipath(mp, vec![(obj_addr, conn)], 0, TIMEOUT)?;

    let matches = configure_cmd(Command::new("anydbd")).try_get_matches_from(["anydbd"])?;
    let mut cfg = build_cfg(&matches, FileCfg::default())?;
    cfg.admin_listen = TcpListener::bind("127.0.0.1:0")?.local_addr()?;
    cfg.conf_dir = self.dir.0.clone();
    let (s, n) = (&mut cfg.engine.shared, &mut cfg.node);
    (s.data_dir, s.worker_core_cnt, s.node_id) = (Some(self.dir.0.clone()), 1, Some(1));
    (n.enabled_role_li, n.consensus_peer_li, n.obj_peer_li) =
      (vec![NodeRole::Kv], peers, vec![obj_addr]);
    (n.peer_listen, n.shard_count, n.init_shard_li) =
      (Some(free_peer_block(v4_lo().ip())?), Some(4), Some(vec![0]));
    (n.dns_enabled, n.mail_enabled) = (Some(false), Some(false));
    cfg.dir_services.lease_ttl_ms = Some(1_200);
    cfg
      .engine_li
      .iter_mut()
      .for_each(|e| e.enabled &= e.kind != EngineId::PG);
    let roles = validate_node_roles(&cfg, CompiledRoleMask::current(), &[])?;
    let mesh = KvNodeMesh::new_for_dir(1, 4, &self.dir.0);
    let opts = NodeKvBootOpts {
      node_id: 1,
      core_idx: 0,
      obj: Some(NodeObjStore::Remote(Rc::new(obj_cli))),
      mesh: Some(mesh.clone()),
    };
    let (_backend, kv_hs) = boot_node_kv_with_mesh(&cfg, roles, opts, &self.stop).await?;
    self.handles.extend(kv_hs);
    Ok(mesh)
  }

  async fn reg(&self, id: u64, eps: NodeEndpointSet, r: NodeRoleMask) -> TestRes<u64> {
    let c = &self.coord;
    let net = (Locality::default(), eps);
    Ok(c.allocate_incarnation(NodeId(id), net, r, r, true).await?)
  }

  async fn hot_eps(&self, m: &KvNodeMesh, id: u64, inc: u64, eps: NodeEndpointSet) -> TestRes {
    let (_, snap) = self.coord.snapshot().await?;
    assert!(
      self
        .coord
        .update_member_endpoints(NodeId(id), inc, eps, snap.ver)
        .await?
    );
    wait_mesh_topo(m, |s| s.ver.0 > snap.ver.0).await
  }

  async fn role(&self, m: &KvNodeMesh, id: u64, eps: NodeEndpointSet, r: NodeRoleMask) -> TestRes {
    let _ = self.reg(id, eps, r).await?;
    let w = r.contains(NodeRoleMask::WITNESS);
    let has = |x: &MemberInfo| x.id == NodeId(id) && x.roles.contains(NodeRoleMask::WITNESS) == w;
    wait_mesh_topo(m, |s| s.member_li.iter().any(has)).await
  }

  async fn shutdown(self) {
    self.stop.trigger();
    for h in self.handles {
      let _ = timeout(TIMEOUT, h).await;
    }
  }
}

async fn stop_one(stop: &Shutdown, h: Option<ListenerHandle>) {
  stop.trigger();
  if let Some(h) = h {
    let _ = timeout(TIMEOUT, h).await;
  }
}

async fn wait_mesh_topo<F: Fn(&TopoSnapshot) -> bool>(mesh: &KvNodeMesh, pred: F) -> TestRes {
  let dl = Instant::now() + TIMEOUT;
  loop {
    let (_, snap) = mesh.topo().snapshot().await?;
    if pred(&snap) {
      return Ok(());
    }
    assert!(Instant::now() < dl, "mesh topo timeout");
    sleep(Duration::from_millis(15)).await;
  }
}

async fn wait_cond<F: Fn() -> bool>(msg: &str, pred: F) -> TestRes {
  let dl = Instant::now() + TIMEOUT;
  while !pred() {
    assert!(Instant::now() < dl, "{msg}");
    sleep(Duration::from_millis(20)).await;
  }
  Ok(())
}

async fn acq(mesh: &KvNodeMesh, shard_id: u64) -> TestRes<u64> {
  let (tx, rx) = mpmc::one_async();
  let cmd = NodeShardCtrlCmd::Acquire {
    shard_id,
    reply: tx,
  };
  mesh.shard_ctrl_tx().send(cmd).await?;
  Ok(timeout(TIMEOUT, rx.recv()).await???)
}

fn run_async(fut: impl Future<Output = TestRes>) -> TestRes {
  Runtime::new()?.block_on(Box::pin(fut))
}

#[test]
fn update_endpoints_hot_ip_and_cross_family_lease_recovery() -> TestRes {
  run_async(async {
    let (mut env, stop_a) = (WitnessEnv::new("hot-ip").await?, Shutdown::new());
    let (addr_a, sa, h_a) = env.spawn_witness(v4_lo(), 10, Some(&stop_a)).await?;
    let (addr_b, sb, _) = env.spawn_witness(alt_lo(), 11, None).await?;
    let (ctrl, w) = (PlaneMask::CONTROL, NodeRoleMask::WITNESS);
    let inc10 = env.reg(10, single_ep(addr_a, ctrl, 0)?, w).await?;

    let mesh = env.boot_kv(12, vec![(10, addr_a)]).await?;
    wait_cond("renew on addr_a", || sa.borrow().renew_hits >= 1).await?;

    // Disjoint `UpdateEndpoints` replaces `addr_a` with `addr_b` (IPv6 `[::1]` when supported).
    env
      .hot_eps(&mesh, 10, inc10, single_ep(addr_b, ctrl, 1)?)
      .await?;

    stop_one(&stop_a, h_a).await;
    let _ = acq(&mesh, 1).await?;
    wait_cond("renew on updated endpoint", || sb.borrow().renew_hits >= 1).await?;
    assert!(sb.borrow().lease_hits >= 2);
    env.shutdown().await;
    Ok(())
  })
}

#[test]
fn overlapping_expand_shrink_keeps_healthy_path_and_evicts_old_ip() -> TestRes {
  run_async(async {
    let (mut env, stop_b) = (WitnessEnv::new("overlap").await?, Shutdown::new());
    let lo = v4_lo().ip();
    let blk = || free_peer_block(lo);
    let (ba, bb, bc) = (blk()?, blk()?, blk()?);
    let w_addr = |b: SocketAddr| SocketAddr::new(b.ip(), b.port() + 2);
    let (w_a, w_b, w_c) = (w_addr(ba), w_addr(bb), w_addr(bc));
    let (_, sa, _) = env.spawn_witness(w_a, 20, None).await?;
    let (_, sb, h_b) = env.spawn_witness(w_b, 21, Some(&stop_b)).await?;
    let (_, sc, _) = env.spawn_witness(w_c, 22, None).await?;

    // Co-located KV+Witness member advertises base `PlaneMask::ALL` endpoints (`+2` offset).
    let (all, dw) = (PlaneMask::ALL, NodeRoleMask::DATA | NodeRoleMask::WITNESS);
    let inc10 = env.reg(10, single_ep(ba, all, 0)?, dw).await?;
    let mesh = env.boot_kv(23, vec![(10, w_a)]).await?;
    assert!(sa.borrow().lease_hits >= 2);

    // 1. Overlapping expand `[ba(200)] -> [ba(200), bb(300)]`: dials `w_b`.
    let eps1 = all_pair((ba, 0, 200), (bb, 1, 300))?;
    env.hot_eps(&mesh, 10, inc10, eps1).await?;
    let conns = || sb.borrow().lease_conns.len();
    let _ = acq(&mesh, 1).await?;
    assert_eq!(conns(), 1);
    let b_hits = sb.borrow().lease_hits;
    assert!(b_hits >= 1);

    // 2. Overlapping shrink+rotate `[ba, bb] -> [bb, bc]`: keeps `w_b`, evicts `w_a`,
    // and cold-start probes newly dialed `w_c` under `SchedMode::LowestRtt`.
    let eps2 = all_pair((bb, 1, 300), (bc, 2, 100))?;
    env.hot_eps(&mesh, 10, inc10, eps2.clone()).await?;

    let _ = acq(&mesh, 2).await?;
    let a_hits = sa.borrow().lease_hits;
    assert_eq!(conns(), 1, "healthy w_b must be reused");
    assert!(sc.borrow().lease_hits >= 1, "new w_c must be probed");
    assert!(sb.borrow().lease_hits + sc.borrow().lease_hits > b_hits);

    // Subsequent RPC while `w_a` stays alive must not hit evicted `w_a`.
    let _ = acq(&mesh, 3).await?;
    assert_eq!((sa.borrow().lease_hits, conns()), (a_hits, 1));

    // Shrinking `[bb, bc] -> [bb]` proves the preserved `w_b` connection serves traffic directly.
    env
      .hot_eps(&mesh, 10, inc10, single_ep(bb, all, 1)?)
      .await?;
    let _ = acq(&mesh, 4).await?;
    assert!(sb.borrow().lease_hits > b_hits);
    assert_eq!((sa.borrow().lease_hits, conns()), (a_hits, 1));

    // Re-expand `[bb] -> [bb, bc]` and stop `w_b`: fails over onto `w_c` (`bc + 2`).
    env.hot_eps(&mesh, 10, inc10, eps2).await?;
    let _ = acq(&mesh, 5).await?;
    stop_one(&stop_b, h_b).await;
    let c_before = sc.borrow().lease_hits;
    wait_cond("failover to w_c", || sc.borrow().lease_hits > c_before).await?;
    env.shutdown().await;
    Ok(())
  })
}

#[test]
fn dynamic_witness_join_leave_and_fail_cooldown_key_stability() -> TestRes {
  run_async(async {
    let (mut env, stop_30) = (WitnessEnv::new("dynamic").await?, Shutdown::new());
    let (w20, s20, _) = env.spawn_witness(v4_lo(), 30, None).await?;
    let (w10, s10, _) = env.spawn_witness(v4_lo(), 31, None).await?;
    let (w30, s30, h30) = env.spawn_witness(v4_lo(), 32, Some(&stop_30)).await?;
    let (w, e) = (NodeRoleMask::WITNESS, NodeRoleMask::EMPTY);

    // Node 20 reports WITNESS; static Node 10 reports EMPTY (no WITNESS role).
    let ctrl = |a| single_ep(a, PlaneMask::CONTROL, 0);
    let (e20, e10, e30) = (ctrl(w20)?, ctrl(w10)?, ctrl(w30)?);
    let _ = env.reg(20, e20.clone(), w).await?;
    let _ = env.reg(10, e10, e).await?;

    let mesh = env.boot_kv(33, vec![(20, w20), (10, w10)]).await?;
    assert!(s20.borrow().lease_hits >= 2);

    // Arm `fail_cooldown` on Node 20 (slot 0) and fail over onto static Node 10 (slot 1).
    s20.borrow_mut().drop_lease = true;
    let _ = acq(&mesh, 1).await?;
    let hits10 = s10.borrow().lease_hits;
    assert!(hits10 >= 1);

    // Demote Node 20 and admit Node 30 as WITNESS; static Node 10 shifts to idx 0 cleanly.
    env.role(&mesh, 20, e20.clone(), e).await?;
    env.role(&mesh, 30, e30.clone(), w).await?;
    let _ = acq(&mesh, 2).await?;
    assert!(s10.borrow().lease_hits > hits10);

    // Fail static Node 10 temporarily; dynamically absorbed Node 30 handles shard 3.
    s10.borrow_mut().drop_lease = true;
    let _ = acq(&mesh, 3).await?;
    assert!(s30.borrow().lease_hits >= 1);

    // Demote Node 30 and stop `w30`; static Node 10 remains routable (`active_idx` adjusted).
    s10.borrow_mut().drop_lease = false;
    env.role(&mesh, 30, e30, e).await?;
    stop_one(&stop_30, h30).await;
    let r10 = s10.borrow().renew_hits;
    wait_cond("Node 10 routable", || s10.borrow().renew_hits > r10).await?;

    // Rejoin Node 20 as WITNESS within 5s and fail Node 10; Node 20 must dial immediately.
    s20.borrow_mut().drop_lease = false;
    env.role(&mesh, 20, e20, w).await?;
    s10.borrow_mut().drop_lease = true;
    let h20 = s20.borrow().lease_hits;
    wait_cond("rejoined Node 20 ok", || s20.borrow().lease_hits > h20).await?;

    env.shutdown().await;
    Ok(())
  })
}
