//! Regression test for RV39_01: shard Acquire must retain active_grant_li, renew, and drain cleanly
//! even when sync_grant_topo fails persistently.

#![cfg(all(feature = "role-obj", feature = "role-kv", feature = "role-consensus"))]

use core::{
  cell::{Cell, RefCell},
  error::Error,
  time::Duration,
};
use std::{
  env, fs,
  net::{IpAddr, Ipv4Addr, SocketAddr, TcpListener, UdpSocket},
  path::{Path, PathBuf},
  process,
  rc::Rc,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_kv_shard::lease_rpc::{
  LeaseRpcResp, LeaseViewReq, M_LEASE_PUBLISH, M_LEASE_RENEW, M_LEASE_REVOKE, M_LEASE_VIEW,
  SVC_LEASE, WireLeaseView,
};
use anydb_net::Shutdown;
use anydb_runtime::AnyDbConfig;
use anydb_srv::{
  config::{ConfDirServicesCfg, DEFAULT_SHUTDOWN_GRACE_MS, DaemonCfg, ValkeyCfg},
  role::{CompiledRoleMask, NodeRole, NodeRoleCfg, validate_node_roles},
  server::{
    node::boot_node_obj,
    node_kv::{KvNodeMesh, NodeKvBootOpts, boot_node_kv_with_mesh},
    node_topo::{M_TOPO_SHARD_OP, NodeShardCtrlCmd, SVC_TOPO},
    node_witness::boot_node_witness_with_relay,
  },
};
use hio::{Either, PlatDriver, current_net_core, select, spawn_local, time::sleep};
use hio_chan::mpmc;
use hio_quic_plain::{DcidRoute, PlainCfg, PlainConn, PlainEndpoint, PlainStream};
use hio_rpc::{
  CallCtx, CallOpts, RpcClient, RpcConn, RpcErr, RpcFrame, RpcHandler, RpcResult, RpcServer,
  read_frame, send_err, write_frame,
};

type TestResult = Result<(), Box<dyn Error>>;

thread_local! {
  static RV39_01_SEQ: Cell<u64> = const { Cell::new(0) };
}

fn unique_dir(tag: &str) -> Result<PathBuf, Box<dyn Error>> {
  let seq = RV39_01_SEQ.with(|c| {
    let n = c.get() + 1;
    c.set(n);
    n
  });
  let nonce = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |d| d.as_nanos());
  let dir = env::temp_dir().join(format!(
    "anydb-rv39-01-{tag}-{}-{nonce}-{seq}",
    process::id()
  ));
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
    data_dir: Some(dir.to_path_buf()),
    worker_core_cnt: 1,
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
    valkey: ValkeyCfg {
      inline_value_max_byte: 4096,
      gc_batch_size: 256,
      max_databases: 0,
      maxmemory: 0,
      maxmemory_policy: String::from("noeviction"),
      notify_keyspace_events: String::new(),
    },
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
struct ProxyState {
  fail_shard_op: bool,
  publish_cnt: u64,
  renew_cnt: u64,
  revoke_cnt: u64,
  shard_op_fail_cnt: u64,
  shard_op_ok_cnt: u64,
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
    let inject_topo_err = {
      let mut st = self.state.borrow_mut();
      if first.service_id == SVC_LEASE {
        match first.method_id {
          M_LEASE_PUBLISH => st.publish_cnt += 1,
          M_LEASE_RENEW => st.renew_cnt += 1,
          M_LEASE_REVOKE => st.revoke_cnt += 1,
          _ => {}
        }
        false
      } else if first.service_id == SVC_TOPO && first.method_id == M_TOPO_SHARD_OP {
        if st.fail_shard_op {
          st.shard_op_fail_cnt += 1;
          true
        } else {
          st.shard_op_ok_cnt += 1;
          false
        }
      } else {
        false
      }
    };
    if inject_topo_err {
      return send_err(
        &mut stream,
        SVC_TOPO,
        M_TOPO_SHARD_OP,
        503,
        "injected sync_grant_topo failure",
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

async fn view_lease(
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

#[test]
fn rv39_01_acquire_retains_active_grant_renews_and_drains_on_sync_grant_topo_failure() -> TestResult
{
  let dw = unique_dir("witness")?;
  let dd = unique_dir("data")?;
  let pw = free_peer_block()?;
  let pd = free_peer_block()?;
  let witness_addr = peer_offset(pw, 2);

  let mut cw = base_cfg(&dw)?;
  cw.engine.node_id = Some(1);
  cw.node.enabled_role_li = vec![NodeRole::Consensus];
  cw.node.peer_listen = Some(pw);
  cw.node.shard_count = Some(8);
  let rw = validate_node_roles(&cw, CompiledRoleMask::current(), &[])?;

  hio::Runtime::new()?.block_on(async {
    let stop = Shutdown::new();
    let mw = KvNodeMesh::new(1, 8);
    let mut handles = Vec::new();
    let wh = boot_node_witness_with_relay(&cw, rw, 1, 0, Some(mw.witness().clone()), &stop)
      .await?
      .ok_or("witness boot must return a listener handle")?;
    handles.push(wh);

    let proxy_ep = PlainEndpoint::bind(
      current_net_core(),
      SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
      PlainCfg::new(DcidRoute::new(0, 41)),
    )
    .map_err(|err| format!("bind proxy endpoint failed: {err}"))?;
    let proxy_addr = proxy_ep
      .local_addr()
      .map_err(|err| format!("proxy endpoint local addr failed: {err}"))?;
    let up_ep = PlainEndpoint::bind(
      current_net_core(),
      SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
      PlainCfg::new(DcidRoute::new(0, 42)),
    )
    .map_err(|err| format!("bind proxy upstream endpoint failed: {err}"))?;
    let proxy_state = Rc::new(RefCell::new(ProxyState::default()));
    let proxy_handler = FaultTopoProxyHandler {
      upstream_addr: witness_addr,
      upstream_ep: Rc::new(up_ep),
      upstream_conn: Rc::new(RefCell::new(None)),
      state: Rc::clone(&proxy_state),
    };
    let proxy_srv = RpcServer::new(proxy_ep);
    let proxy_stop = stop.clone();
    handles.push(spawn_local(async move {
      let mut fut = core::pin::pin!(proxy_srv.serve(proxy_handler));
      let _ = select(proxy_stop.wait(), &mut fut).await;
      Ok(())
    }));

    let mut cd = base_cfg(&dd)?;
    cd.engine.node_id = Some(2);
    cd.node.enabled_role_li = vec![NodeRole::Obj, NodeRole::Kv];
    cd.node.peer_listen = Some(pd);
    cd.node.consensus_peer_li = vec![(1, proxy_addr)];
    cd.node.shard_count = Some(8);
    cd.node.init_shard_li = Some(Vec::new());
    let rd = validate_node_roles(&cd, CompiledRoleMask::current(), &[])?;

    let md = KvNodeMesh::new(1, 8);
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

    // Inject persistent sync_grant_topo (`M_TOPO_SHARD_OP`) failure right after boot.
    proxy_state.borrow_mut().fail_shard_op = true;

    let ctrl = md.shard_ctrl_tx();
    let (tx1, rx1) = mpmc::one_async();
    ctrl
      .send(NodeShardCtrlCmd::Acquire {
        shard_id: 0,
        reply: tx1,
      })
      .await
      .map_err(|_| "send shard acquire control command failed")?;
    let acq_ep = rx1
      .recv()
      .await
      .map_err(|_| "receive shard acquire reply failed")?
      .map_err(|err| {
        format!("acquire must commit active_grant_li even when sync_grant_topo fails: {err}")
      })?;
    assert_eq!(md.lookup_shard_owner(0).await, Some(0));

    // Allow background topo_sync_tx initial + 50ms retry to observe the injected failure.
    sleep(Duration::from_millis(150)).await;
    assert!(
      proxy_state.borrow().shard_op_fail_cnt >= 2,
      "expected background sync_grant_topo to hit injected failure >= 2 times, got {}",
      proxy_state.borrow().shard_op_fail_cnt
    );
    assert_eq!(proxy_state.borrow().publish_cnt, 1);

    // Second Acquire must hit active_grant_li without re-acquiring a new epoch on witness.
    let (tx2, rx2) = mpmc::one_async();
    ctrl
      .send(NodeShardCtrlCmd::Acquire {
        shard_id: 0,
        reply: tx2,
      })
      .await
      .map_err(|_| "send second shard acquire control command failed")?;
    let acq_ep_2 = rx2
      .recv()
      .await
      .map_err(|_| "receive second shard acquire reply failed")?
      .map_err(|err| format!("second acquire must reuse active_grant_li: {err}"))?;
    assert_eq!(acq_ep_2, acq_ep);
    assert_eq!(proxy_state.borrow().publish_cnt, 1);

    // Wait past TTL/3 (5s) and verify witness lease was actively renewed (no silent expiry).
    sleep(Duration::from_millis(5_400)).await;
    assert!(
      proxy_state.borrow().renew_cnt >= 1,
      "active_grant_li must emit witness renew despite initial sync_grant_topo failure"
    );
    let view_ep = PlainEndpoint::bind(
      current_net_core(),
      SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
      PlainCfg::new(DcidRoute::new(0, 43)),
    )
    .map_err(|err| format!("bind lease view endpoint failed: {err}"))?;
    let w_conn = view_ep
      .connect(witness_addr)
      .await
      .map_err(|err| format!("connect witness for lease view failed: {err}"))?;
    let w_rpc = RpcClient::new(w_conn);
    let lv = view_lease(&w_rpc, 0)
      .await?
      .ok_or("witness lease view must carry a lease entry")?;
    assert_eq!(lv.owner, Some(2));
    assert_eq!(lv.epoch, acq_ep);
    assert!(lv.seq >= 2, "expected seq >= 2 after renew, got {}", lv.seq);

    // Recover topo sync and verify Drain finds the shard in active_grant_li and revokes it cleanly.
    proxy_state.borrow_mut().fail_shard_op = false;
    let (dtx, drx) = mpmc::one_async();
    ctrl
      .send(NodeShardCtrlCmd::Drain {
        shard_id: 0,
        expected_owner: Some(2),
        expected_epoch: Some(acq_ep),
        reply: dtx,
      })
      .await
      .map_err(|_| "send shard drain control command failed")?;
    let drained_ep = drx
      .recv()
      .await
      .map_err(|_| "receive shard drain reply failed")?
      .map_err(|err| format!("drain must find grant in active_grant_li: {err}"))?;
    assert_eq!(drained_ep, acq_ep);
    assert_eq!(proxy_state.borrow().revoke_cnt, 1);
    assert!(proxy_state.borrow().shard_op_ok_cnt >= 1);

    // Re-acquire after Drain now allocates a higher epoch and completes seed topo sync cleanly.
    let (tx3, rx3) = mpmc::one_async();
    ctrl
      .send(NodeShardCtrlCmd::Acquire {
        shard_id: 0,
        reply: tx3,
      })
      .await
      .map_err(|_| "send shard re-acquire control command failed")?;
    let acq_ep_3 = rx3
      .recv()
      .await
      .map_err(|_| "receive shard re-acquire reply failed")?
      .map_err(|err| format!("re-acquire must return a new epoch: {err}"))?;
    assert!(acq_ep_3 > acq_ep);
    sleep(Duration::from_millis(80)).await;
    assert!(proxy_state.borrow().shard_op_ok_cnt >= 2);

    stop.trigger();
    for h in handles {
      let _ = h.await;
    }
    Ok::<(), Box<dyn Error>>(())
  })?;
  let _ = fs::remove_dir_all(&dw);
  let _ = fs::remove_dir_all(&dd);
  Ok(())
}
