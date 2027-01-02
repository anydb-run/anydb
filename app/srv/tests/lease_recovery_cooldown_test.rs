#![cfg(all(feature = "role-obj", feature = "role-kv", feature = "role-consensus"))]

use core::{cell::RefCell, error::Error, pin::pin, time::Duration};
use std::{
  collections::BTreeMap,
  env, fs,
  net::{IpAddr, Ipv4Addr, SocketAddr, TcpListener, UdpSocket},
  path::{Path, PathBuf},
  process,
  rc::Rc,
  time::{Instant, SystemTime, UNIX_EPOCH},
};

use anydb_kv_shard::lease_rpc::{
  LeaseBeginHandoffReq, LeaseRenewReq, LeaseRpcResp, M_LEASE_BEGIN_HANDOFF, M_LEASE_RENEW,
  SVC_LEASE, WireLeaseErr,
};
use anydb_net::Shutdown;
use anydb_runtime_meta::{AnyDbConfig, SharedEngineCfg};
use anydb_srv::{
  config::{ConfDirServicesCfg, DEFAULT_SHUTDOWN_GRACE_MS, DaemonCfg},
  role::{CompiledRoleMask, NodeRole, NodeRoleCfg, validate_node_roles},
  server::{
    ListenerHandle,
    node::boot_node_obj,
    node_kv::{KvNodeMesh, NodeKvBootOpts, boot_node_kv_with_mesh},
    node_topo::NodeShardCtrlCmd,
    node_witness::{WitnessBootOpts, boot_node_witness_with_relay_and_cluster_identity},
  },
};
use hio::{Either, PlatDriver, Runtime, current_net_core, select, spawn_local, time::sleep};
use hio_chan::{MAsyncTx, mpmc};
use hio_quic_plain::{DcidRoute, PlainCfg, PlainConn, PlainEndpoint, PlainStream};
use hio_rpc::{
  CallCtx, MsgKind, RpcConn, RpcErr, RpcFrame, RpcHandler, RpcResult, RpcServer, decode_msg,
  encode_msg, read_frame, write_frame,
};

type TestResult = Result<(), Box<dyn Error>>;

fn unique_dir(tag: &str) -> Result<PathBuf, Box<dyn Error>> {
  let nonce = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_nanos());
  let dir = env::temp_dir().join(format!("anydb-lease-cd-{tag}-{}-{nonce}", process::id()));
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

fn bind_plain(dcid: u8) -> Result<(PlainEndpoint<PlatDriver>, SocketAddr), Box<dyn Error>> {
  let ep = PlainEndpoint::bind(
    current_net_core(),
    SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
    PlainCfg::new(DcidRoute::new(0, dcid)),
  )?;
  let addr = ep.local_addr()?;
  Ok((ep, addr))
}

#[derive(Default)]
struct ProxyState {
  inject_fenced_renew_shard: Option<u64>,
  fenced_renew_cnt: u64,
  inject_lease_active_range: Option<(u64, u64)>,
  begin_handoff_cnt: BTreeMap<u64, u64>,
}

#[derive(Clone)]
struct CooldownProxyHandler {
  upstream_addr: SocketAddr,
  upstream_ep: Rc<PlainEndpoint<PlatDriver>>,
  upstream_conn: Rc<RefCell<Option<PlainConn<PlatDriver>>>>,
  state: Rc<RefCell<ProxyState>>,
}

impl CooldownProxyHandler {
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

impl RpcHandler<PlatDriver> for CooldownProxyHandler {
  async fn handle(
    &self,
    ctx: CallCtx,
    first: RpcFrame,
    mut stream: PlainStream<PlatDriver>,
  ) -> RpcResult<()> {
    let injected_err = if first.service_id == SVC_LEASE {
      match first.method_id {
        M_LEASE_BEGIN_HANDOFF => {
          let req: LeaseBeginHandoffReq = decode_msg(&first.payload)?;
          let mut st = self.state.borrow_mut();
          *st.begin_handoff_cnt.entry(req.shard).or_insert(0) += 1;
          if st
            .inject_lease_active_range
            .is_some_and(|(lo, hi)| req.shard >= lo && req.shard <= hi)
          {
            Some(WireLeaseErr::LeaseActive)
          } else {
            None
          }
        }
        M_LEASE_RENEW => {
          let req: LeaseRenewReq = decode_msg(&first.payload)?;
          let mut st = self.state.borrow_mut();
          if st.inject_fenced_renew_shard == Some(req.shard) {
            st.fenced_renew_cnt += 1;
            Some(WireLeaseErr::Fenced)
          } else {
            None
          }
        }
        _ => None,
      }
    } else {
      None
    };

    if let Some(err) = injected_err {
      let payload = encode_msg(&LeaseRpcResp::Err(err))?;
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
      Either::Right(Ok(Some(resp))) => write_frame(&mut stream, &resp, true).await,
      Either::Right(Ok(None)) => Err(RpcErr::Closed),
      Either::Right(Err(err)) => Err(err),
    }
  }
}

async fn send_ctrl_acq(
  ctrl: &MAsyncTx<mpmc::Ring<NodeShardCtrlCmd>>,
  shard_id: u64,
  on_demand: bool,
) -> Result<u64, String> {
  let (tx, rx) = mpmc::one_async();
  let cmd = if on_demand {
    NodeShardCtrlCmd::AcquireOnDemand {
      shard_id,
      reply: tx,
    }
  } else {
    NodeShardCtrlCmd::Acquire {
      shard_id,
      reply: tx,
    }
  };
  ctrl
    .send(cmd)
    .await
    .map_err(|_| String::from("send lost"))?;
  rx.recv()
    .await
    .map_err(|_| String::from("reply lost"))?
    .map_err(|e| e.to_string())
}

#[test]
fn lease_retire_and_active_lease_enforce_cooldown_without_4500ms_storm() -> TestResult {
  let dw = unique_dir("w")?;
  let dd = unique_dir("d")?;
  let res = Runtime::new()?.block_on(Box::pin(async {
    let stop = Shutdown::new();
    let (pw, pd) = (free_peer_block()?, free_peer_block()?);
    let witness_addr = peer_offset(pw, 2);
    let mut cw = base_cfg(&dw)?;
    cw.engine.shared.node_id = Some(1);
    cw.node.enabled_role_li = vec![NodeRole::Consensus];
    cw.node.cluster_id = Some(1);
    cw.node.peer_listen = Some(pw);
    cw.node.shard_count = Some(64);
    cw.dir_services.lease_ttl_ms = Some(2_000);
    let rw = validate_node_roles(&cw, CompiledRoleMask::current(), &[])?;
    let mw = KvNodeMesh::new(1, 64);
    let mut handles: Vec<ListenerHandle> = Vec::new();
    let wh = boot_node_witness_with_relay_and_cluster_identity(
      &cw,
      rw,
      WitnessBootOpts {
        node_id: 1,
        core_idx: 0,
        relay: Some(mw.witness().clone()),
        cluster_identity: None,
      },
      &stop,
    )
    .await?
    .ok_or("witness handle")?;
    handles.push(wh);

    let (proxy_ep, proxy_addr) = bind_plain(71)?;
    let (up_ep, _) = bind_plain(72)?;
    let proxy_state = Rc::new(RefCell::new(ProxyState::default()));
    let handler = CooldownProxyHandler {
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

    let mut cd = base_cfg(&dd)?;
    cd.engine.shared.node_id = Some(2);
    cd.node.enabled_role_li = vec![NodeRole::Obj, NodeRole::Kv];
    cd.node.peer_listen = Some(pd);
    cd.node.consensus_peer_li = vec![(1, proxy_addr)];
    cd.node.shard_count = Some(64);
    cd.node.init_shard_li = Some(Vec::new());
    cd.dir_services.lease_ttl_ms = Some(2_000);
    let rd = validate_node_roles(&cd, CompiledRoleMask::current(), &[])?;
    let md = KvNodeMesh::new(1, 64);
    if let Some(dir) = cd.engine.shared.data_dir.as_deref() {
      let _ = md.plan_cache_budget_for_dir(dir);
    }
    let (od, mut h_d) = boot_node_obj(&cd, rd, 0, &stop).await?;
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
      &stop,
    )
    .await?;
    handles.append(&mut h_kv);

    let ctrl = md.shard_ctrl_tx();

    // 1. Acquire shard 0, fence its renewal (`is_terminal_lease_err`), and verify post-retire cooldown.
    let ep0 = send_ctrl_acq(&ctrl, 0, false).await?;
    assert!(ep0 > 0);
    assert_eq!(md.lookup_shard_owner(0).await, Some(0));

    proxy_state.borrow_mut().inject_fenced_renew_shard = Some(0);
    let mut retired = false;
    for _ in 0..80 {
      if proxy_state.borrow().fenced_renew_cnt >= 1 && md.lookup_shard_owner(0).await.is_none() {
        retired = true;
        break;
      }
      sleep(Duration::from_millis(25)).await;
    }
    assert!(retired, "shard 0 must retire after fenced renew");
    proxy_state.borrow_mut().inject_fenced_renew_shard = None;
    proxy_state.borrow_mut().begin_handoff_cnt.insert(0, 0);

    let t0 = Instant::now();
    for on_demand in [true, true, true, false, false] {
      let err = send_ctrl_acq(&ctrl, 0, on_demand)
        .await
        .expect_err("retired shard must stay in cooldown");
      assert!(
        err.contains("active lease not expired") && err.contains("cooldown"),
        "unexpected post-retire error: {err}"
      );
    }
    assert!(
      t0.elapsed() < Duration::from_millis(250),
      "post-retire cooldown blocked too long: {:?}",
      t0.elapsed()
    );
    assert_eq!(
      proxy_state
        .borrow()
        .begin_handoff_cnt
        .get(&0)
        .copied()
        .unwrap_or(0),
      0,
      "post-retire cooldown must not hammer witness BeginHandoff"
    );

    // 2. Inject `LeaseActive` on shards 1..=8: must fail fast (<< 4500ms) after 1 attempt, then enter cooldown.
    proxy_state.borrow_mut().inject_lease_active_range = Some((1, 8));
    let t_s1 = Instant::now();
    let err_s1 = send_ctrl_acq(&ctrl, 1, true)
      .await
      .expect_err("LeaseActive must fail");
    assert!(
      err_s1.contains("active lease not expired"),
      "unexpected LeaseActive err: {err_s1}"
    );
    assert!(
      t_s1.elapsed() < Duration::from_millis(500),
      "AcquireOnDemand hit 4500ms block on LeaseActive: {:?}",
      t_s1.elapsed()
    );
    assert_eq!(
      proxy_state.borrow().begin_handoff_cnt.get(&1).copied(),
      Some(1),
      "AcquireOnDemand must probe witness at most once on LeaseActive"
    );

    let t_burst = Instant::now();
    for on_demand in [true, true, true, false, false] {
      let err = send_ctrl_acq(&ctrl, 1, on_demand)
        .await
        .expect_err("shard 1 must be in LeaseActive cooldown");
      assert!(
        err.contains("active lease not expired") && err.contains("cooldown"),
        "unexpected cooldown err: {err}"
      );
    }
    assert!(t_burst.elapsed() < Duration::from_millis(150));
    assert_eq!(
      proxy_state.borrow().begin_handoff_cnt.get(&1).copied(),
      Some(1),
      "cooldown burst must issue zero extra BeginHandoff RPCs"
    );

    // Explicit Acquire on shard 2 must also avoid spinning to DEFAULT_ACQUIRE_BUDGET on LeaseActive.
    let t_s2 = Instant::now();
    let err_s2 = send_ctrl_acq(&ctrl, 2, false)
      .await
      .expect_err("Acquire on LeaseActive must fail fast");
    assert!(err_s2.contains("active lease not expired"), "{err_s2}");
    assert!(t_s2.elapsed() < Duration::from_millis(500));
    assert_eq!(
      proxy_state.borrow().begin_handoff_cnt.get(&2).copied(),
      Some(1)
    );

    // Multi-shard burst across 3..=8 must fail fast with 1 attempt each and zero follow-up storms.
    let t_multi = Instant::now();
    for sid in 3..=8 {
      let _ = send_ctrl_acq(&ctrl, sid, true)
        .await
        .expect_err("LeaseActive");
    }
    for sid in 3..=8 {
      let _ = send_ctrl_acq(&ctrl, sid, true).await.expect_err("cooldown");
    }
    assert!(t_multi.elapsed() < Duration::from_millis(500));
    for sid in 3..=8 {
      assert_eq!(
        proxy_state.borrow().begin_handoff_cnt.get(&sid).copied(),
        Some(1),
        "shard {sid} hammered witness during LeaseActive cooldown"
      );
    }

    // 3. Clear LeaseActive injection and verify shard 1 recovers cleanly once cooldown expires.
    proxy_state.borrow_mut().inject_lease_active_range = None;
    let mut recovered = false;
    for _ in 0..30 {
      if send_ctrl_acq(&ctrl, 1, true).await.is_ok() {
        recovered = true;
        break;
      }
      sleep(Duration::from_millis(80)).await;
    }
    assert!(
      recovered,
      "shard 1 must recover once LeaseActive cooldown expires"
    );

    stop.trigger();
    for h in handles {
      let _ = h.await;
    }
    Ok::<(), Box<dyn Error>>(())
  }));
  let _ = fs::remove_dir_all(&dw);
  let _ = fs::remove_dir_all(&dd);
  res
}
