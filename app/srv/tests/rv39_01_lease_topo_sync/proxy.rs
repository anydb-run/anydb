use core::{cell::RefCell, error::Error, pin::pin, time::Duration};
use std::{
  env, fs,
  net::{IpAddr, Ipv4Addr, SocketAddr, TcpListener, UdpSocket},
  path::{Path, PathBuf},
  process,
  rc::Rc,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_kv_shard::lease_rpc::{
  LeasePublishReq, LeaseRenewReq, LeaseRevokeReq, LeaseRpcResp, LeaseViewReq, M_LEASE_PUBLISH,
  M_LEASE_RENEW, M_LEASE_REVOKE, M_LEASE_VIEW, SVC_LEASE, WireLeaseErr, WireLeaseView,
};
use anydb_net::Shutdown;
use anydb_runtime_meta::{AnyDbConfig, SharedEngineCfg};
use anydb_srv::{
  config::{ConfDirServicesCfg, DEFAULT_SHUTDOWN_GRACE_MS, DaemonCfg},
  error::Result as SvcResult,
  role::{CompiledRoleMask, NodeRole, NodeRoleCfg, validate_node_roles},
  server::{
    ListenerHandle,
    node::boot_node_obj,
    node_kv::{KvNodeMesh, NodeKvBootOpts, boot_node_kv_with_mesh},
    node_topo::{
      M_TOPO_REMOVE_GRANT_AT_EPOCH, M_TOPO_SHARD_OP, NodeShardCtrlCmd, SVC_TOPO, WireShardOpReq,
    },
    node_witness::{WitnessBootOpts, boot_node_witness_with_relay_and_cluster_identity},
  },
};
use hio::{Either, PlatDriver, current_net_core, select, spawn_local, time::sleep};
use hio_chan::{MAsyncRx, MAsyncTx, mpmc};
use hio_quic_plain::{DcidRoute, PlainCfg, PlainConn, PlainEndpoint, PlainStream};
use hio_rpc::{
  CallCtx, CallOpts, MsgKind, RpcClient, RpcConn, RpcErr, RpcFrame, RpcHandler, RpcResult,
  RpcServer, decode_msg, encode_msg, read_frame, send_err, write_frame,
};

pub type TestResult = Result<(), Box<dyn Error>>;
pub type CtrlTx = MAsyncTx<mpmc::Ring<NodeShardCtrlCmd>>;
pub type CtrlReply = SvcResult<u64>;
pub type CtrlReplyRx = MAsyncRx<mpmc::One<CtrlReply>>;

pub fn unique_dir(tag: &str) -> Result<PathBuf, Box<dyn Error>> {
  let nonce = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_nanos());
  let dir = env::temp_dir().join(format!("anydb-rv39-{tag}-{}-{nonce}", process::id()));
  let _ = fs::remove_dir_all(&dir);
  fs::create_dir_all(&dir)?;
  Ok(dir)
}

fn free_tcp_addr() -> Result<SocketAddr, Box<dyn Error>> {
  let listener = TcpListener::bind("127.0.0.1:0")?;
  Ok(listener.local_addr()?)
}

fn free_peer_block() -> Result<SocketAddr, Box<dyn Error>> {
  for _ in 0..48 {
    if let Ok(u0) = UdpSocket::bind("127.0.0.1:0") {
      let base = u0.local_addr()?.port();
      if base < 65000
        && let Ok(u1) = UdpSocket::bind(("127.0.0.1", base + 1))
        && let Ok(u2) = UdpSocket::bind(("127.0.0.1", base + 2))
      {
        drop((u0, u1, u2));
        return Ok(SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), base));
      }
    }
  }
  Err("failed to allocate 3 consecutive UDP ports".into())
}

fn peer_offset(base: SocketAddr, off: u16) -> SocketAddr {
  SocketAddr::new(base.ip(), base.port() + off)
}

fn base_cfg(dir: &Path) -> Result<DaemonCfg, Box<dyn Error>> {
  let engine = AnyDbConfig {
    shared: SharedEngineCfg {
      data_dir: Some(dir.to_path_buf()),
      worker_core_cnt: 1,
      ..SharedEngineCfg::default()
    },
    ..Default::default()
  };
  let node = NodeRoleCfg {
    dns_enabled: Some(false),
    mail_enabled: Some(false),
    ..Default::default()
  };
  Ok(DaemonCfg {
    engine,
    engine_li: Vec::new(),
    admin_listen: free_tcp_addr()?,
    uds_dir: None,
    admin_uds: None,
    node_key: None,
    conf_dir: dir.to_path_buf(),
    shutdown_grace_ms: DEFAULT_SHUTDOWN_GRACE_MS,
    node,
    dir_services: ConfDirServicesCfg::default(),
  })
}

#[derive(Default)]
pub struct ProxyState {
  pub fail_shard_op: bool,
  pub delayed_remove: Option<WireShardOpReq>,
  pub publish_cnt: u64,
  pub renew_cnt: u64,
  pub revoke_cnt: u64,
  pub revoke_done_cnt: u64,
  pub shard_op_fail_cnt: u64,
  pub shard_op_ok_cnt: u64,
  pub delay_cleanup_shard: Option<(u64, Duration)>,
  pub delay_revoke_shard: Option<(u64, Duration)>,
  pub delay_topo_shard: Option<(u64, Duration)>,
  pub inject_fenced_renew_shard: Option<u64>,
  pub inject_fenced_revoke_shard: Option<u64>,
  pub fenced_renew_cnt: u64,
  pub fenced_revoke_cnt: u64,
  pub watched_shard: Option<u64>,
  pub watched_publish_cnt: u64,
  pub watched_renew_ok_cnt: u64,
  pub watched_expired_cnt: u64,
}

#[derive(Clone)]
struct FaultTopoProxyHandler {
  upstream_addr: SocketAddr,
  upstream_ep: Rc<PlainEndpoint<PlatDriver>>,
  upstream_conn: Rc<RefCell<Option<PlainConn<PlatDriver>>>>,
  state: Rc<RefCell<ProxyState>>,
}

impl FaultTopoProxyHandler {
  async fn ensure_upstream(&self) -> RpcResult<PlainConn<PlatDriver>> {
    if let Some(conn) = self.upstream_conn.borrow().clone()
      && !conn.is_closed()
    {
      return Ok(conn);
    }
    let conn = self
      .upstream_ep
      .connect(self.upstream_addr)
      .await
      .map_err(|err| RpcErr::Transport(err.to_string().into()))?;
    *self.upstream_conn.borrow_mut() = Some(conn.clone());
    Ok(conn)
  }
}

impl RpcHandler<PlatDriver> for FaultTopoProxyHandler {
  async fn handle(
    &self,
    ctx: CallCtx,
    first: RpcFrame,
    mut stream: PlainStream<PlatDriver>,
  ) -> RpcResult<()> {
    let (inject_topo_err, inject_fenced, renew_shard, is_revoke, cleanup_delay) = {
      let mut st = self.state.borrow_mut();
      let mut renew_shard = None;
      let mut is_revoke = false;
      let mut inject_fenced = false;
      let mut cleanup_delay = None;
      let inject_topo_err = if first.service_id == SVC_LEASE {
        match first.method_id {
          M_LEASE_PUBLISH => {
            st.publish_cnt += 1;
            let req: LeasePublishReq = decode_msg(&first.payload)?;
            if st.watched_shard == Some(req.shard) {
              st.watched_publish_cnt += 1;
            }
          }
          M_LEASE_RENEW => {
            st.renew_cnt += 1;
            let req: LeaseRenewReq = decode_msg(&first.payload)?;
            renew_shard = Some(req.shard);
            if st.inject_fenced_renew_shard == Some(req.shard) {
              st.fenced_renew_cnt += 1;
              inject_fenced = true;
            }
          }
          M_LEASE_REVOKE => {
            st.revoke_cnt += 1;
            is_revoke = true;
            let req: LeaseRevokeReq = decode_msg(&first.payload)?;
            if st.inject_fenced_revoke_shard == Some(req.shard) {
              st.fenced_revoke_cnt += 1;
              inject_fenced = true;
            } else if let Some((shard, dur)) = st.delay_revoke_shard.or(st.delay_cleanup_shard)
              && shard == req.shard
            {
              cleanup_delay = Some(dur);
            }
          }
          _ => {}
        }
        false
      } else if first.service_id == SVC_TOPO
        && matches!(
          first.method_id,
          M_TOPO_SHARD_OP | M_TOPO_REMOVE_GRANT_AT_EPOCH
        )
      {
        let req: WireShardOpReq = decode_msg(&first.payload)?;
        if first.method_id == M_TOPO_REMOVE_GRANT_AT_EPOCH {
          st.delayed_remove.get_or_insert(req);
        }
        if req.remove
          && let Some((shard, dur)) = st.delay_topo_shard.or(st.delay_cleanup_shard)
          && shard == req.shard_id
        {
          cleanup_delay = Some(dur);
        }
        if st.fail_shard_op {
          st.shard_op_fail_cnt += 1;
          true
        } else {
          st.shard_op_ok_cnt += 1;
          false
        }
      } else {
        false
      };
      (
        inject_topo_err,
        inject_fenced,
        renew_shard,
        is_revoke,
        cleanup_delay,
      )
    };
    if inject_topo_err {
      return send_err(
        &mut stream,
        SVC_TOPO,
        first.method_id,
        503,
        "injected sync_grant_topo failure",
      )
      .await;
    }
    if inject_fenced {
      let payload = encode_msg(&LeaseRpcResp::Err(WireLeaseErr::Fenced))?;
      return write_frame(
        &mut stream,
        &RpcFrame::new(MsgKind::RespOk, SVC_LEASE, first.method_id, payload),
        true,
      )
      .await;
    }

    let conn = self.ensure_upstream().await?;
    let mut up = RpcConn::open_bidi(&conn)?;
    write_frame(&mut up, &first, true).await?;
    match select(ctx.cancelled(), read_frame(&mut up)).await {
      Either::Left(()) => Err(RpcErr::Canceled),
      Either::Right(Ok(Some(resp))) => {
        {
          let mut st = self.state.borrow_mut();
          if st.watched_shard.is_some() && renew_shard == st.watched_shard {
            match decode_msg::<LeaseRpcResp>(&resp.payload)? {
              LeaseRpcResp::Grant { .. } => st.watched_renew_ok_cnt += 1,
              LeaseRpcResp::Err(
                WireLeaseErr::LeaseExpired
                | WireLeaseErr::StaleEpoch { .. }
                | WireLeaseErr::NotFound(_),
              ) => st.watched_expired_cnt += 1,
              _ => {}
            }
          }
        }
        if let Some(delay) = cleanup_delay {
          let _ = select(ctx.cancelled(), sleep(delay)).await;
        }
        if is_revoke {
          self.state.borrow_mut().revoke_done_cnt += 1;
        }
        write_frame(&mut stream, &resp, true).await
      }
      Either::Right(Ok(None)) => Err(RpcErr::Closed),
      Either::Right(Err(err)) => Err(err),
    }
  }
}

pub async fn view_lease(
  rpc: &RpcClient<PlatDriver>,
  shard: u64,
) -> Result<Option<WireLeaseView>, Box<dyn Error>> {
  let resp = rpc
    .unary_with_opts(
      SVC_LEASE,
      M_LEASE_VIEW,
      &LeaseViewReq { shard, sync: true },
      CallOpts::default().with_timeout(Duration::from_secs(3)),
    )
    .await
    .map_err(|err| format!("lease view rpc failed: {err}"))?;
  match resp {
    LeaseRpcResp::View(view) => Ok(view),
    other => Err(format!("unexpected lease view resp: {other:?}").into()),
  }
}

// Binds a local IPv4 endpoint with a fixed route id.
pub fn bind_plain(dcid: u64) -> Result<(PlainEndpoint<PlatDriver>, SocketAddr), Box<dyn Error>> {
  let route_id = u8::try_from(dcid).map_err(|_| format!("endpoint route id overflow: {dcid}"))?;
  let ep = PlainEndpoint::bind(
    current_net_core(),
    SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
    PlainCfg::new(DcidRoute::new(0, route_id)),
  )
  .map_err(|err| format!("bind endpoint {dcid} failed: {err}"))?;
  let addr = ep
    .local_addr()
    .map_err(|err| format!("endpoint {dcid} local addr failed: {err}"))?;
  Ok((ep, addr))
}

// Binds a fresh endpoint and connects it to the witness for direct lease view reads.
pub async fn connect_witness(
  witness_addr: SocketAddr,
  dcid: u64,
) -> Result<(PlainEndpoint<PlatDriver>, RpcClient<PlatDriver>), Box<dyn Error>> {
  let (ep, _) = bind_plain(dcid)?;
  let conn = ep
    .connect(witness_addr)
    .await
    .map_err(|err| format!("connect witness for lease view failed: {err}"))?;
  Ok((ep, RpcClient::new(conn)))
}

// Witness, fault-injecting proxy and data node on core 0, with every lease and topo RPC proxied.
pub struct ProxyEnv {
  pub md: KvNodeMesh,
  pub proxy_state: Rc<RefCell<ProxyState>>,
  pub witness_addr: SocketAddr,
  pub data_addr: SocketAddr,
  pub handles: Vec<ListenerHandle>,
}

pub async fn boot_proxy_env(
  stop: &Shutdown,
  dw: &Path,
  dd: &Path,
  lease_ttl_ms: Option<u64>,
  dcid: u64,
) -> Result<ProxyEnv, Box<dyn Error>> {
  let (pw, pd) = (free_peer_block()?, free_peer_block()?);
  let witness_addr = peer_offset(pw, 2);
  let mut cw = base_cfg(dw)?;
  cw.engine.shared.node_id = Some(1);
  cw.node.enabled_role_li = vec![NodeRole::Consensus];
  cw.node.cluster_id = Some(1);
  cw.node.peer_listen = Some(pw);
  cw.node.shard_count = Some(8);
  cw.dir_services.lease_ttl_ms = lease_ttl_ms;
  let rw = validate_node_roles(&cw, CompiledRoleMask::current(), &[])?;
  let mw = KvNodeMesh::new(1, 8);
  let mut handles = Vec::new();
  let wh = boot_node_witness_with_relay_and_cluster_identity(
    &cw,
    rw,
    WitnessBootOpts {
      node_id: 1,
      core_idx: 0,
      relay: Some(mw.witness().clone()),
      cluster_identity: None,
    },
    stop,
  )
  .await?
  .ok_or("witness boot must return a listener handle")?;
  handles.push(wh);
  let (proxy_ep, proxy_addr) = bind_plain(dcid)?;
  let (up_ep, _) = bind_plain(dcid + 1)?;
  let proxy_state = Rc::new(RefCell::new(ProxyState::default()));
  let handler = FaultTopoProxyHandler {
    upstream_addr: witness_addr,
    upstream_ep: Rc::new(up_ep),
    upstream_conn: Rc::new(RefCell::new(None)),
    state: Rc::clone(&proxy_state),
  };
  let proxy_srv = RpcServer::new(proxy_ep);
  let proxy_stop = stop.clone();
  handles.push(spawn_local(async move {
    let mut fut = pin!(proxy_srv.serve(handler));
    let _ = select(proxy_stop.wait(), &mut fut).await;
    Ok(())
  }));

  let mut cd = base_cfg(dd)?;
  cd.engine.shared.node_id = Some(2);
  cd.node.enabled_role_li = vec![NodeRole::Obj, NodeRole::Kv];
  cd.node.peer_listen = Some(pd);
  cd.node.consensus_peer_li = vec![(1, proxy_addr)];
  cd.node.shard_count = Some(8);
  cd.node.init_shard_li = Some(Vec::new());
  cd.dir_services.lease_ttl_ms = lease_ttl_ms;
  let rd = validate_node_roles(&cd, CompiledRoleMask::current(), &[])?;
  let md = KvNodeMesh::new(1, 8);
  if let Some(dir) = cd.engine.shared.data_dir.as_deref() {
    let _ = md.plan_cache_budget_for_dir(dir);
  }
  let (od, mut h_d) = boot_node_obj(&cd, rd, 0, stop).await?;
  handles.append(&mut h_d);
  let (_kvd, mut h_kv) = boot_node_kv_with_mesh(
    &cd,
    rd,
    NodeKvBootOpts {
      node_id: 2,
      core_idx: 0,
      obj: od,
      mesh: Some(md.clone()),
    },
    stop,
  )
  .await?;
  handles.append(&mut h_kv);
  Ok(ProxyEnv {
    md,
    proxy_state,
    witness_addr,
    data_addr: pd,
    handles,
  })
}

pub async fn acquire_shard(ctrl: &CtrlTx, shard: u64) -> Result<u64, Box<dyn Error>> {
  let (tx, rx) = mpmc::one_async();
  let cmd = NodeShardCtrlCmd::Acquire {
    shard_id: shard,
    reply: tx,
  };
  ctrl
    .send(cmd)
    .await
    .map_err(|_| format!("send shard {shard} acquire failed"))?;
  let reply = rx.recv().await.map_err(|_| "acquire reply lost")?;
  reply.map_err(|err| format!("shard {shard} acquire failed: {err}").into())
}

// Control probe kinds fired at the lease coordinator while the shard 0 drain is pending.
#[derive(Debug, Clone, Copy)]
pub enum FloodProbe {
  DupDrain,
  Acquire,
  OnDemand,
  StaleDrain,
}

pub const FLOOD_PROBE_LI: [FloodProbe; 4] = [
  FloodProbe::DupDrain,
  FloodProbe::Acquire,
  FloodProbe::OnDemand,
  FloodProbe::StaleDrain,
];

pub async fn send_drain(
  ctrl: &CtrlTx,
  shard: u64,
  epoch: u64,
) -> Result<CtrlReplyRx, Box<dyn Error>> {
  let (tx, rx) = mpmc::one_async();
  let cmd = NodeShardCtrlCmd::Drain {
    shard_id: shard,
    expected_owner: 2,
    expected_epoch: epoch,
    reply: tx,
  };
  ctrl
    .send(cmd)
    .await
    .map_err(|_| format!("send shard {shard} drain failed"))?;
  Ok(rx)
}

pub async fn send_probe(
  ctrl: &CtrlTx,
  probe: FloodProbe,
  ep_a: u64,
  ep_b: u64,
) -> Result<CtrlReplyRx, Box<dyn Error>> {
  match probe {
    FloodProbe::DupDrain => send_drain(ctrl, 0, ep_a).await,
    FloodProbe::StaleDrain => send_drain(ctrl, 1, ep_b + 99).await,
    FloodProbe::Acquire | FloodProbe::OnDemand => {
      let (tx, rx) = mpmc::one_async();
      let cmd = if matches!(probe, FloodProbe::Acquire) {
        NodeShardCtrlCmd::Acquire {
          shard_id: 1,
          reply: tx,
        }
      } else {
        NodeShardCtrlCmd::AcquireOnDemand {
          shard_id: 1,
          reply: tx,
        }
      };
      ctrl
        .send(cmd)
        .await
        .map_err(|_| "send acquire probe failed")?;
      Ok(rx)
    }
  }
}
