//! Integration tests for `RpcWitnessLeaseAuthority` hot endpoint updates (`UpdateEndpoints`),
//! overlapping path expansion/shrink, and dynamic `WITNESS` membership with `NodeId`-keyed
//! cooldown stability (`G11` / `G12`).

#![cfg(feature = "role-kv")]

use core::{
  cell::{Cell, RefCell},
  future::Future,
  time::Duration,
};
use std::{
  env,
  error::Error,
  fs,
  net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr, TcpListener, UdpSocket},
  path::PathBuf,
  process,
  rc::Rc,
  time::{Instant, SystemTime, UNIX_EPOCH},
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
use anydb_spi_cluster::NodeRoleMask;
use anydb_spi_obj::{
  DeleteCond, ListPage, ListPageReq, ObjData, ObjKey, ObjMeta, ObjResult, ObjStorageStats,
  ObjStore, ObjStreamStore, PutCond, RangeSpec, StreamGetReq, StreamPutInit, UnsupportedPinned,
};
use anydb_spi_type::{
  EngineId, Epoch, Locality, NetClass, NodeEndpoint, NodeEndpointSet, NodeId, PlaneMask,
};
use anydb_srv::{
  config::{FileCfg, build_cfg, configure_cmd},
  error::Result as SrvResult,
  role::{CompiledRoleMask, NodeRole, validate_node_roles},
  server::{
    ListenerHandle,
    node_kv::{KvNodeMesh, NodeKvBootOpts, boot_node_kv_with_mesh},
    node_topo::{
      M_TOPO_ALLOC_INC, M_TOPO_ANNOUNCE, M_TOPO_HEARTBEAT, M_TOPO_INIT_FORMAT, M_TOPO_SNAPSHOT,
      M_TOPO_WAIT_UPDATE, MemberUpdate, NodeShardCtrlCmd, NodeTopoCoord, SVC_TOPO, WireAllocIncReq,
      WireAllocIncResp, WireAnnounceReq, WireHeartbeatReject, WireHeartbeatResp, WireInitFormatReq,
      WireInitFormatResp, WireSnapReq, WireSyncResp,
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
type TestRes = Result<(), Box<dyn Error>>;
type RpcOut = Result<Vec<u8>, (u16, &'static str)>;

thread_local! {
  static DIR_SEQ: Cell<u64> = const { Cell::new(0) };
}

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

fn free_peer_block(ip: IpAddr) -> Result<SocketAddr, Box<dyn Error>> {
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

fn server_ep(addr: SocketAddr, route: u8) -> Result<PlainEndpoint<PlatDriver>, Box<dyn Error>> {
  let cfg = PlainCfg::new(DcidRoute::new(0, route)).with_mode(PlainMode::Crc32c);
  Ok(PlainEndpoint::bind(current_net_core(), addr, cfg)?)
}

fn ep(addr: SocketAddr, plane: PlaneMask, nic: u8, w: u16) -> Result<NodeEndpoint, Box<dyn Error>> {
  Ok(NodeEndpoint::new(addr, NetClass::Private, plane, nic, w)?)
}

fn single_ep(
  addr: SocketAddr,
  plane: PlaneMask,
  nic: u8,
) -> Result<NodeEndpointSet, Box<dyn Error>> {
  Ok(NodeEndpointSet::single(ep(addr, plane, nic, 200)?)?)
}

#[derive(Clone)]
struct IdentMemObj(MemObjStore, [u8; 16]);

impl ObjStore for IdentMemObj {
  fn put(&self, k: &ObjKey, d: &[u8], c: PutCond) -> impl Future<Output = ObjResult<ObjMeta>> {
    self.0.put(k, d, c)
  }
  fn get(&self, k: &ObjKey) -> impl Future<Output = ObjResult<ObjData>> {
    self.0.get(k)
  }
  fn range_read(&self, k: &ObjKey, r: RangeSpec) -> impl Future<Output = ObjResult<Vec<u8>>> {
    self.0.range_read(k, r)
  }
  fn head(&self, k: &ObjKey) -> impl Future<Output = ObjResult<ObjMeta>> {
    self.0.head(k)
  }
  fn delete(&self, k: &ObjKey, c: DeleteCond) -> impl Future<Output = ObjResult<bool>> {
    self.0.delete(k, c)
  }
  fn list_page(&self, r: &ListPageReq) -> impl Future<Output = ObjResult<ListPage>> {
    self.0.list_page(r)
  }
  fn fence_epoch(&self, s: &str, e: Epoch) -> impl Future<Output = ObjResult<Epoch>> {
    self.0.fence_epoch(s, e)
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
  fn put_stream<F, Fut>(&self, i: StreamPutInit, n: F) -> impl Future<Output = ObjResult<ObjMeta>>
  where
    F: FnMut() -> Fut,
    Fut: Future<Output = ObjResult<Option<Vec<u8>>>>,
  {
    self.0.put_stream(i, n)
  }
  fn get_stream<F, Fut>(&self, r: StreamGetReq, c: F) -> impl Future<Output = ObjResult<u64>>
  where
    F: FnMut(Vec<u8>) -> Fut,
    Fut: Future<Output = ObjResult<()>>,
  {
    self.0.get_stream(r, c)
  }
}

#[derive(Default)]
struct WitnessMockStats {
  accept_cnt: u64,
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
}

type StatsRef = Rc<RefCell<WitnessMockStats>>;
type WitnessSpawn = (SocketAddr, StatsRef, Option<ListenerHandle>);

fn enc_msg<T: icode::Encode>(v: &T) -> RpcOut {
  encode_msg(v).map_err(|_| (500_u16, "encode"))
}

fn dec_msg<T: for<'a> icode::Decode<'a>>(p: &[u8]) -> Result<T, (u16, &'static str)> {
  decode_msg(p).map_err(|_| (400_u16, "bad req"))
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
    }
    let mut st = self.leases.borrow_mut();
    match method_id {
      M_LEASE_BEGIN_HANDOFF => {
        let Ok(r) = decode_msg::<LeaseBeginHandoffReq>(payload) else {
          return bad("bad handoff");
        };
        let next = st.epoch_hwm.get(&r.shard).copied().unwrap_or(0) + 1;
        st.epoch_hwm.insert(r.shard, next);
        grant(r.owner, next, 0, 0)
      }
      M_LEASE_PUBLISH => {
        let Ok(r) = decode_msg::<LeasePublishReq>(payload) else {
          return bad("bad publish");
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
          return bad("bad renew");
        };
        let Some(v) = st.leases.get_mut(&r.shard) else {
          return LeaseRpcResp::Err(WireLeaseErr::LeaseExpired);
        };
        v.seq += 1;
        v.ttl_ms = r.ttl_ms;
        grant(r.owner, r.epoch, v.seq, r.ttl_ms)
      }
      M_LEASE_REVOKE => {
        let Ok(r) = decode_msg::<LeaseRevokeReq>(payload) else {
          return bad("bad revoke");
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
    let enc_sync = |res: SrvResult<(u64, u32, TopoSnapshot)>, min_v: u64| match res {
      Ok((ver, shard_count, _)) if min_v > 0 && ver <= min_v => {
        enc_msg(&WireSyncResp::Unchanged { ver, shard_count })
      }
      Ok((ver, shard_count, snap)) => enc_msg(&WireSyncResp::Snapshot {
        ver,
        shard_count,
        snap: snap.to_wire(),
      }),
      Err(err) => enc_msg(&WireSyncResp::Err {
        message: err.to_string(),
      }),
    };
    match method {
      M_TOPO_INIT_FORMAT => {
        let r: WireInitFormatReq = dec_msg(payload)?;
        let sc = if r.requested_shard_count == 0 {
          4
        } else {
          r.requested_shard_count
        };
        let _ = self.coord.set_shard_format(sc, r.route_alg_ver).await;
        enc_msg(&WireInitFormatResp {
          ok: true,
          conflict: false,
          shard_count: sc,
          route_alg_ver: r.route_alg_ver,
          err: String::new(),
        })
      }
      M_TOPO_SNAPSHOT | M_TOPO_WAIT_UPDATE => {
        let r: WireSnapReq = dec_msg(payload)?;
        if method == M_TOPO_WAIT_UPDATE {
          self
            .coord
            .wait_for_update(
              r.min_ver,
              Duration::from_millis(r.wait_ms.clamp(10, 10_000)),
            )
            .await;
        }
        enc_sync(self.coord.build_snapshot().await, r.min_ver)
      }
      M_TOPO_ALLOC_INC => {
        let r: WireAllocIncReq = dec_msg(payload)?;
        let (Ok(loc), Ok(eps)) = (
          from_wire_locality(r.locality),
          from_wire_endpoint_li(r.endpoint_li),
        ) else {
          return Err((400, "bad net"));
        };
        let (roles, ready) = (
          NodeRoleMask::from_raw(r.roles),
          NodeRoleMask::from_raw(r.ready_roles),
        );
        let resp = match self
          .coord
          .allocate_incarnation_with_snapshot(NodeId::new(r.id), (loc, eps), roles, ready, r.active)
          .await
        {
          Ok((incarnation, ver, shard_count, snap)) => WireAllocIncResp {
            ok: true,
            incarnation,
            ver,
            shard_count,
            snap: Some(snap.to_wire()),
            err: String::new(),
          },
          Err(err) => WireAllocIncResp {
            err: err.to_string(),
            ..WireAllocIncResp::default()
          },
        };
        enc_msg(&resp)
      }
      M_TOPO_ANNOUNCE => {
        let r: WireAnnounceReq = dec_msg(payload)?;
        let (Ok(locality), Ok(endpoint_li)) = (
          from_wire_locality(r.locality),
          from_wire_endpoint_li(r.endpoint_li),
        ) else {
          return Err((400, "bad net"));
        };
        let upd = MemberUpdate {
          id: NodeId::new(r.id),
          incarnation: r.incarnation,
          locality,
          endpoint_li,
          roles: NodeRoleMask::from_raw(r.roles),
          ready_roles: NodeRoleMask::from_raw(r.ready_roles),
          active: r.active,
        };
        let res = self
          .coord
          .authoritative_announce(upd, r.grant_li, 4)
          .await
          .map(|(sc, snap)| (snap.ver.0, sc, snap));
        enc_sync(res, 0)
      }
      M_TOPO_HEARTBEAT => enc_msg(&WireHeartbeatResp {
        ok: true,
        reason: WireHeartbeatReject::None,
      }),
      _ => Err((404, "unknown topo op")),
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
    if svc == SVC_LEASE {
      if self.stats.borrow().drop_lease {
        return Ok(());
      }
      let p = encode_msg(&self.handle_lease(m, &first.payload))?;
      return write_rpc_frame(
        &mut stream,
        &RpcFrame::new(MsgKind::RespOk, SVC_LEASE, m, p),
        true,
      )
      .await;
    }
    if svc != SVC_TOPO {
      return send_rpc_err(&mut stream, svc, m, 404, "bad svc").await;
    }
    match self.handle_topo(m, &first.payload).await {
      Ok(p) => {
        write_rpc_frame(
          &mut stream,
          &RpcFrame::new(MsgKind::RespOk, SVC_TOPO, m, p),
          true,
        )
        .await
      }
      Err((code, msg)) => send_rpc_err(&mut stream, SVC_TOPO, m, code, msg).await,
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
  async fn new(tag: &str) -> Result<Self, Box<dyn Error>> {
    let seq = DIR_SEQ.with(|c| {
      c.set(c.get() + 1);
      c.get()
    });
    let nonce = SystemTime::now()
      .duration_since(UNIX_EPOCH)
      .map_or(0, |d| d.as_nanos());
    let path = env::temp_dir().join(format!("anydb-g12-{tag}-{}-{seq}-{nonce}", process::id()));
    let _ = fs::remove_dir_all(&path);
    fs::create_dir_all(&path)?;
    let (stop, coord) = (Shutdown::new(), NodeTopoCoord::new(4));
    let actor = coord.spawn_actor(&stop)?;
    Ok(Self {
      dir: TempDir(path),
      stop,
      coord,
      leases: Rc::new(RefCell::new(LeaseState::default())),
      handles: vec![actor],
    })
  }

  async fn spawn_witness(
    &mut self,
    bind_addr: SocketAddr,
    route: u8,
    w_stop: Option<&Shutdown>,
  ) -> Result<WitnessSpawn, Box<dyn Error>> {
    let endpoint = server_ep(bind_addr, route)?;
    let addr = endpoint.local_addr()?;
    let handler = MockLeaseWitness {
      coord: self.coord.clone(),
      leases: Rc::clone(&self.leases),
      stats: Rc::default(),
    };
    let stats = Rc::clone(&handler.stats);
    let core = RpcServerCore::new(ServerLimits::default());
    let task_stop = w_stop.unwrap_or(&self.stop).clone();
    let h = spawn_local(async move {
      loop {
        let conn = match select(task_stop.wait(), endpoint.accept()).await {
          Either::Left(()) | Either::Right(Err(_)) => break,
          Either::Right(Ok(conn)) => conn,
        };
        handler.stats.borrow_mut().accept_cnt += 1;
        core.spawn_conn(conn, handler.clone());
      }
      endpoint.close_now();
      core.shutdown().await;
      Ok(())
    });
    if w_stop.is_some() {
      Ok((addr, stats, Some(h)))
    } else {
      self.handles.push(h);
      Ok((addr, stats, None))
    }
  }

  async fn boot_kv(
    &mut self,
    route: u8,
    peers: Vec<(u32, SocketAddr)>,
  ) -> Result<KvNodeMesh, Box<dyn Error>> {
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
    cfg.engine.shared.data_dir = Some(self.dir.0.clone());
    cfg.engine.shared.worker_core_cnt = 1;
    cfg.engine.shared.node_id = Some(1);
    cfg.node.enabled_role_li = vec![NodeRole::Kv];
    cfg.node.peer_listen = Some(free_peer_block(v4_lo().ip())?);
    cfg.node.consensus_peer_li = peers;
    cfg.node.obj_peer_li = vec![obj_addr];
    cfg.node.shard_count = Some(4);
    cfg.node.init_shard_li = Some(vec![0]);
    cfg.dir_services.lease_ttl_ms = Some(1_200);
    cfg.node.dns_enabled = Some(false);
    cfg.node.mail_enabled = Some(false);
    if let Some(pg) = cfg.engine_li.iter_mut().find(|e| e.kind == EngineId::PG) {
      pg.enabled = false;
    }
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

  async fn reg(
    &self,
    id: u64,
    eps: NodeEndpointSet,
    r: NodeRoleMask,
  ) -> Result<u64, Box<dyn Error>> {
    Ok(
      self
        .coord
        .allocate_incarnation(NodeId(id), (Locality::default(), eps), r, r, true)
        .await?,
    )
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
    wait_mesh_topo(m, |s| {
      s.member_li.iter().any(|x| {
        x.id == NodeId(id)
          && x.roles.contains(NodeRoleMask::WITNESS) == r.contains(NodeRoleMask::WITNESS)
      })
    })
    .await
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
    assert!(
      Instant::now() < dl,
      "mesh topo timeout (ver={})",
      snap.ver.0
    );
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

async fn acq(mesh: &KvNodeMesh, shard_id: u64) -> Result<u64, Box<dyn Error>> {
  let (tx, rx) = mpmc::one_async();
  mesh
    .shard_ctrl_tx()
    .send(NodeShardCtrlCmd::Acquire {
      shard_id,
      reply: tx,
    })
    .await
    .map_err(|_| "send Acquire failed")?;
  Ok(
    timeout(TIMEOUT, rx.recv())
      .await?
      .map_err(|_| "Acquire reply lost")??,
  )
}

#[test]
fn update_endpoints_hot_ip_and_cross_family_lease_recovery() -> TestRes {
  Runtime::new()?.block_on(Box::pin(async {
    let (mut env, stop_a) = (WitnessEnv::new("hot-ip").await?, Shutdown::new());
    let (addr_a, sa, h_a) = env.spawn_witness(v4_lo(), 10, Some(&stop_a)).await?;
    let (addr_b, sb, _) = env.spawn_witness(alt_lo(), 11, None).await?;
    let ep_a = single_ep(addr_a, PlaneMask::CONTROL, 0)?;
    let inc10 = env.reg(10, ep_a, NodeRoleMask::WITNESS).await?;

    let mesh = env.boot_kv(12, vec![(10, addr_a)]).await?;
    wait_cond("renew on addr_a", || sa.borrow().renew_hits >= 1).await?;

    // Disjoint `UpdateEndpoints` replaces `addr_a` with `addr_b` (IPv6 `[::1]` when supported).
    let ep_b = single_ep(addr_b, PlaneMask::CONTROL, 1)?;
    env.hot_eps(&mesh, 10, inc10, ep_b).await?;

    stop_one(&stop_a, h_a).await;
    let _ = acq(&mesh, 1).await?;
    wait_cond("renew on updated endpoint", || sb.borrow().renew_hits >= 1).await?;
    assert!(sb.borrow().lease_hits >= 2);
    env.shutdown().await;
    Ok(())
  }))
}

#[test]
fn overlapping_expand_shrink_keeps_healthy_path_and_evicts_old_ip() -> TestRes {
  Runtime::new()?.block_on(Box::pin(async {
    let (mut env, stop_b) = (WitnessEnv::new("overlap").await?, Shutdown::new());
    let (ba, bb, bc) = (
      free_peer_block(v4_lo().ip())?,
      free_peer_block(v4_lo().ip())?,
      free_peer_block(v4_lo().ip())?,
    );
    let w_addr = |b: SocketAddr| SocketAddr::new(b.ip(), b.port() + 2);
    let (w_a, w_b, w_c) = (w_addr(ba), w_addr(bb), w_addr(bc));
    let (_, sa, _) = env.spawn_witness(w_a, 20, None).await?;
    let (_, sb, h_b) = env.spawn_witness(w_b, 21, Some(&stop_b)).await?;
    let (_, sc, _) = env.spawn_witness(w_c, 22, None).await?;

    // Co-located KV+Witness member advertises base `PlaneMask::ALL` endpoints (`+2` offset).
    let inc10 = env
      .reg(
        10,
        single_ep(ba, PlaneMask::ALL, 0)?,
        NodeRoleMask::DATA | NodeRoleMask::WITNESS,
      )
      .await?;
    let mesh = env.boot_kv(23, vec![(10, w_a)]).await?;
    assert!(sa.borrow().lease_hits >= 2);

    // 1. Overlapping expand `[ba(200)] -> [ba(200), bb(300)]`: dials `w_b`.
    let exp_eps = NodeEndpointSet::new([
      ep(ba, PlaneMask::ALL, 0, 200)?,
      ep(bb, PlaneMask::ALL, 1, 300)?,
    ])?;
    env.hot_eps(&mesh, 10, inc10, exp_eps).await?;
    let _ = acq(&mesh, 1).await?;
    assert_eq!(sb.borrow().accept_cnt, 1);
    let b_hits = sb.borrow().lease_hits;
    assert!(b_hits >= 1);

    // 2. Overlapping shrink+rotate `[ba, bb] -> [bb, bc]`: keeps `w_b`, evicts `w_a`.
    let rot_eps = NodeEndpointSet::new([
      ep(bb, PlaneMask::ALL, 1, 300)?,
      ep(bc, PlaneMask::ALL, 2, 100)?,
    ])?;
    env.hot_eps(&mesh, 10, inc10, rot_eps).await?;

    let _ = acq(&mesh, 2).await?;
    let a_hits = sa.borrow().lease_hits;
    assert_eq!(sb.borrow().accept_cnt, 1, "healthy w_b must be reused");
    assert!(sb.borrow().lease_hits > b_hits);

    // Subsequent RPC while `w_a` stays alive must not hit evicted `w_a`.
    let _ = acq(&mesh, 3).await?;
    assert_eq!(sa.borrow().lease_hits, a_hits);
    assert_eq!(sb.borrow().accept_cnt, 1);

    // Stopping `w_b` fails over onto newly expanded backup `w_c` (`bc + 2`).
    stop_one(&stop_b, h_b).await;
    let c_before = sc.borrow().lease_hits;
    wait_cond("failover to w_c", || sc.borrow().lease_hits > c_before).await?;
    env.shutdown().await;
    Ok(())
  }))
}

#[test]
fn dynamic_witness_join_leave_and_fail_cooldown_key_stability() -> TestRes {
  Runtime::new()?.block_on(Box::pin(async {
    let (mut env, stop_30) = (WitnessEnv::new("dynamic").await?, Shutdown::new());
    let (w20, s20, _) = env.spawn_witness(v4_lo(), 30, None).await?;
    let (w10, s10, _) = env.spawn_witness(v4_lo(), 31, None).await?;
    let (w30, s30, h30) = env.spawn_witness(v4_lo(), 32, Some(&stop_30)).await?;
    let (w, e) = (NodeRoleMask::WITNESS, NodeRoleMask::EMPTY);

    // Node 20 reports WITNESS; static Node 10 reports EMPTY (no WITNESS role).
    let (e20, e10, e30) = (
      single_ep(w20, PlaneMask::CONTROL, 0)?,
      single_ep(w10, PlaneMask::CONTROL, 0)?,
      single_ep(w30, PlaneMask::CONTROL, 0)?,
    );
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
    wait_cond("rejoined Node 20 clears cooldown", || {
      s20.borrow().lease_hits > h20
    })
    .await?;

    env.shutdown().await;
    Ok(())
  }))
}
