use core::{array::from_fn, pin::pin, time::Duration};
use std::{
  cell::RefCell,
  fs,
  net::{IpAddr, Ipv4Addr, SocketAddr},
  rc::Rc,
  sync::{
    Arc,
    atomic::{AtomicU64, Ordering},
    mpsc,
  },
  thread::{Builder as ThreadBuilder, JoinHandle},
};

use anydb_kv_shard::lease_rpc::{M_LEASE_REVOKE, SVC_LEASE};
use anydb_net::Shutdown;
use anydb_spi_kv::{KvStore, WriteCond, WriteItem, WriteOp};
use anydb_spi_type::NodeId;
use anydb_srv::{
  role::{CompiledRoleMask, validate_node_roles},
  server::{
    kv_adapter::NodeKvBackend,
    node_kv::boot_node_kv,
    node_topo::{
      M_SHARD_ACQUIRE, M_SHARD_DRAIN, SVC_TOPO, ShardCtrlReq, ShardCtrlResp, ShardDrainReq,
      fetch_snapshot_from_seeds,
    },
  },
};
use hio::{Either, PlatDriver, Runtime, current_net_core, select, spawn_local, time::sleep};
use hio_chan::{CloseHandle, mpmc};
use hio_quic_plain::{DcidRoute, PlainCfg, PlainConn, PlainEndpoint, PlainStream};
use hio_rpc::{
  CallCtx, CallOpts, RpcConn, RpcErr, RpcFrame, RpcHandler, RpcResult, RpcServer, read_frame,
  write_frame,
};

use crate::common::{
  TestCluster, compact_cfg, data_spec, discover_shard_keys, free_peer_block, lease_owner_view,
  peer_offset, rpc_connect_block, shard_ctrl_rpc_live, unique_dir, wait_data_nodes_active,
  witness_spec, write_shard_values,
};

/// Witness RPC proxy that counts revoke calls forwarded to the real witness.
#[derive(Clone)]
struct WitnessRevokeProxy {
  upstream_addr: SocketAddr,
  upstream_ep: Rc<PlainEndpoint<PlatDriver>>,
  upstream_conn: Rc<RefCell<Option<PlainConn<PlatDriver>>>>,
  revoke_cnt: Arc<AtomicU64>,
}

impl WitnessRevokeProxy {
  /// Reuses the upstream connection or retries briefly while the witness is still booting.
  async fn ensure_upstream(&self) -> RpcResult<PlainConn<PlatDriver>> {
    if let Some(conn) = self.upstream_conn.borrow().clone()
      && !conn.is_closing_or_closed()
    {
      return Ok(conn);
    }
    let mut last_err = String::from("158 witness upstream unavailable");
    for _ in 0..40 {
      match self.upstream_ep.connect(self.upstream_addr).await {
        Ok(conn) => {
          *self.upstream_conn.borrow_mut() = Some(conn.clone());
          return Ok(conn);
        }
        Err(err) => {
          last_err = err.to_string();
          sleep(Duration::from_millis(25)).await;
        }
      }
    }
    Err(RpcErr::Transport(last_err.into()))
  }
}

impl RpcHandler<PlatDriver> for WitnessRevokeProxy {
  async fn handle(
    &self,
    ctx: CallCtx,
    first: RpcFrame,
    mut stream: PlainStream<PlatDriver>,
  ) -> RpcResult<()> {
    if first.service_id == SVC_LEASE && first.method_id == M_LEASE_REVOKE {
      self.revoke_cnt.fetch_add(1, Ordering::SeqCst);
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

/// Spawns the counting witness proxy on a dedicated thread and returns its bound address.
fn spawn_witness_proxy(
  upstream_addr: SocketAddr,
  revoke_cnt: Arc<AtomicU64>,
) -> (SocketAddr, CloseHandle<mpmc::Null>, JoinHandle<()>) {
  let (stop_close, stop_rx) = mpmc::null_async();
  let (addr_tx, addr_rx) = mpsc::channel();
  let handle = ThreadBuilder::new()
    .name(String::from("158-witness-proxy"))
    .stack_size(8 * 1024 * 1024)
    .spawn(move || {
      Runtime::new()
        .expect("rt 158 proxy")
        .block_on(Box::pin(async move {
          let stop = Shutdown::new();
          let proxy_ep = PlainEndpoint::bind(
            current_net_core(),
            SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
            PlainCfg::new(DcidRoute::new(0, 31)),
          )
          .expect("bind 158 proxy ep");
          let proxy_addr = proxy_ep.local_addr().expect("158 proxy addr");
          let upstream_ep = PlainEndpoint::bind(
            current_net_core(),
            SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
            PlainCfg::new(DcidRoute::new(0, 32)),
          )
          .expect("bind 158 upstream ep");
          let handler = WitnessRevokeProxy {
            upstream_addr,
            upstream_ep: Rc::new(upstream_ep),
            upstream_conn: Rc::new(RefCell::new(None)),
            revoke_cnt,
          };
          let srv = RpcServer::new(proxy_ep);
          addr_tx.send(proxy_addr).expect("send 158 proxy addr");
          let stop_bg = stop.clone();
          spawn_local(async move {
            let _ = stop_rx.recv().await;
            stop_bg.trigger();
          });
          let mut serve = pin!(srv.serve(handler));
          let _ = select(stop.wait(), &mut serve).await;
        }));
    })
    .expect("spawn 158 witness proxy");
  let proxy_addr = addr_rx.recv().expect("recv 158 proxy addr");
  (proxy_addr, stop_close, handle)
}

fn drain_rpc(addr: SocketAddr, req: &ShardDrainReq) -> Result<ShardCtrlResp, RpcErr> {
  rpc_connect_block(addr, |rpc| async move {
    rpc
      .unary_with_opts(
        SVC_TOPO,
        M_SHARD_DRAIN,
        req,
        CallOpts::default().with_timeout(Duration::from_secs(12)),
      )
      .await
  })
}

async fn wait_owner(kv: &NodeKvBackend, key: &[u8], owner: NodeId) -> u64 {
  for _ in 0..200 {
    let _ = kv.get(key, None, None).await;
    if let Ok(f) = kv.shard_fence(key)
      && f.owner == owner
      && f.epoch.0 > 0
    {
      return f.epoch.0;
    }
    sleep(Duration::from_millis(50)).await;
  }
  panic!("shard did not converge to {owner:?}");
}

async fn wait_lease(seed: SocketAddr, shard: u64, owner: u64, epoch: u64) {
  for _ in 0..200 {
    if let Some(v) = lease_owner_view(seed, shard).await
      && v.owner == Some(owner)
      && v.epoch == epoch
    {
      return;
    }
    sleep(Duration::from_millis(20)).await;
  }
  panic!("witness lease did not converge to {owner}@{epoch}");
}

async fn wait_no_lease(seed: SocketAddr, shard: u64) {
  for _ in 0..200 {
    // Revoke clears the lease and may surface a fenced view with no owner at epoch 0.
    if lease_owner_view(seed, shard)
      .await
      .is_none_or(|v| v.owner.is_none() && v.epoch == 0)
    {
      return;
    }
    sleep(Duration::from_millis(20)).await;
  }
  panic!("witness lease for shard {shard} was not cleared");
}

async fn write_and_read(kv: &NodeKvBackend, key: &[u8], owner: NodeId, epoch: u64, val: &[u8]) {
  let f = [kv.shard_fence(key).expect("fence")];
  assert_eq!((f[0].owner, f[0].epoch.0), (owner, epoch));
  kv.write_batch(
    &f,
    &[WriteItem {
      key: key.to_vec(),
      op: WriteOp::Put(val.to_vec()),
      cond: WriteCond::None,
    }],
    None,
  )
  .await
  .expect("write");
  assert_eq!(
    kv.get(key, None, None).await.expect("read"),
    Some(val.to_vec())
  );
}

#[test]
fn if158_fenced_drain_rejects_bad_targets_and_reentry_replay() {
  let sc = 8_u32;
  let [pw, p1, p2] = from_fn(|_| free_peer_block());
  let w = peer_offset(pw, 2);
  let revoke_cnt = Arc::new(AtomicU64::new(0));
  let (proxy_addr, proxy_stop, proxy_handle) = spawn_witness_proxy(w, Arc::clone(&revoke_cnt));
  let mut cl = TestCluster::new();
  cl.add_witness(101, "158_w", pw, witness_spec(vec![(101, w)], false, sc));
  // Wait until the witness accepts snapshots so data nodes reach it through the proxy.
  Runtime::new()
    .expect("rt 158 witness wait")
    .block_on(Box::pin(async {
      for _ in 0..200 {
        if fetch_snapshot_from_seeds(&[w], 0).await.is_ok() {
          return;
        }
        sleep(Duration::from_millis(50)).await;
      }
      panic!("witness 101 did not start listening on {w}");
    }));
  let peers = vec![(101, proxy_addr)];
  cl.add_data(
    "158_d1",
    1,
    p1,
    data_spec(peers.clone(), vec![proxy_addr], vec![], sc),
  );
  cl.add_data(
    "158_d2",
    2,
    p2,
    data_spec(peers, vec![proxy_addr, p1], vec![peer_offset(p1, 1)], sc),
  );
  wait_data_nodes_active(w, &[1, 2]);
  let dc = unique_dir("158_cli");
  let mut cli_cfg = compact_cfg(&dc, vec![p1, p2], vec![peer_offset(p1, 1)]);
  // Query gateway allocation is a topology mutation, so compact clients must target witnesses.
  cli_cfg.node.consensus_peer_li = vec![(101, w)];
  let roles = validate_node_roles(&cli_cfg, CompiledRoleMask::current(), &[]).expect("roles");
  Runtime::new().expect("rt 158").block_on(Box::pin(async {
    let stop = Shutdown::new();
    let (kv_opt, hs) = boot_node_kv(&cli_cfg, roles, 99, 0, None, &stop)
      .await
      .expect("cli kv");
    let kv = kv_opt.expect("kv");
    let keys = discover_shard_keys(&kv, "if158-probe", sc.into()).await;
    write_shard_values(&kv, &keys).await;
    let (sid, k) = keys
      .iter()
      .find_map(|(&s, k)| (kv.shard_fence(k).ok()?.owner == NodeId(1)).then_some((s, k.clone())))
      .expect("shard owned by node 1");
    let e1 = wait_owner(&kv, &k, NodeId(1)).await;
    assert_eq!(
      revoke_cnt.load(Ordering::SeqCst),
      0,
      "initial shard convergence must not revoke any witness lease"
    );

    // Missing fields are rejected at the wire codec, zero owner/epoch at the handler.
    let missing = rpc_connect_block(p1, |rpc| async move {
      rpc
        .unary_with_opts::<_, ShardCtrlResp>(
          SVC_TOPO,
          M_SHARD_DRAIN,
          &ShardCtrlReq { shard_id: sid },
          CallOpts::default().with_timeout(Duration::from_secs(3)),
        )
        .await
    });
    assert!(
      matches!(missing, Err(RpcErr::Status { .. })),
      "drain without owner/epoch fields must be rejected: {missing:?}"
    );
    for (owner, epoch) in [(0, e1), (1, 0)] {
      let bad = drain_rpc(
        p1,
        &ShardDrainReq {
          shard_id: sid,
          expected_owner: owner,
          expected_epoch: epoch,
        },
      );
      assert!(
        matches!(bad, Err(RpcErr::Status { .. })),
        "zero owner/epoch ({owner}, {epoch}) must be rejected: {bad:?}"
      );
    }
    for (owner, epoch, why) in [(2, e1, "wrong owner"), (1, e1 + 1, "stale epoch")] {
      let bad = drain_rpc(
        p1,
        &ShardDrainReq {
          shard_id: sid,
          expected_owner: owner,
          expected_epoch: epoch,
        },
      )
      .expect("drain rpc");
      assert!(!bad.ok, "drain with {why} must be rejected: {bad:?}");
    }
    assert_eq!(
      revoke_cnt.load(Ordering::SeqCst),
      0,
      "rejected drain targets must not reach the witness revoke path"
    );
    wait_lease(w, sid, 1, e1).await;
    write_and_read(&kv, &k, NodeId(1), e1, b"e1-ok").await;

    // Legal drain revokes once; an immediate retry targets no live grant.
    let ok = drain_rpc(
      p1,
      &ShardDrainReq {
        shard_id: sid,
        expected_owner: 1,
        expected_epoch: e1,
      },
    )
    .expect("legal drain rpc");
    assert!(
      ok.ok && ok.epoch == e1,
      "legal fenced drain must revoke once: {ok:?}"
    );
    assert_eq!(
      revoke_cnt.load(Ordering::SeqCst),
      1,
      "legal drain must send exactly one witness revoke"
    );
    let retry = drain_rpc(
      p1,
      &ShardDrainReq {
        shard_id: sid,
        expected_owner: 1,
        expected_epoch: e1,
      },
    )
    .expect("retry drain rpc");
    assert!(
      !retry.ok,
      "immediate drain retry must be rejected: {retry:?}"
    );
    wait_no_lease(w, sid).await;

    // Handoff to node 2; replaying the stale (1, e1) command on either node must fail.
    let acq2 = shard_ctrl_rpc_live(p2, M_SHARD_ACQUIRE, &ShardCtrlReq { shard_id: sid }).await;
    assert!(acq2.ok && acq2.epoch > e1, "acquire on node 2: {acq2:?}");
    let e2 = wait_owner(&kv, &k, NodeId(2)).await;
    assert!(e2 > e1);
    for (addr, tag) in [(p1, "old owner"), (p2, "new owner")] {
      let replay = drain_rpc(
        addr,
        &ShardDrainReq {
          shard_id: sid,
          expected_owner: 1,
          expected_epoch: e1,
        },
      )
      .expect("replay drain rpc");
      assert!(
        !replay.ok,
        "stale (1, e1) replay on {tag} must be rejected: {replay:?}"
      );
    }
    assert_eq!(
      revoke_cnt.load(Ordering::SeqCst),
      1,
      "retry, handoff and stale (1, e1) replays must not revoke again"
    );
    wait_lease(w, sid, 2, e2).await;
    write_and_read(&kv, &k, NodeId(2), e2, b"e2-ok").await;

    // Hand shard back to node 1 at a higher epoch (same-shard re-entry).
    let drain2 = drain_rpc(
      p2,
      &ShardDrainReq {
        shard_id: sid,
        expected_owner: 2,
        expected_epoch: e2,
      },
    )
    .expect("drain node 2 rpc");
    assert!(
      drain2.ok && drain2.epoch == e2,
      "drain node 2 must revoke once: {drain2:?}"
    );
    assert_eq!(
      revoke_cnt.load(Ordering::SeqCst),
      2,
      "node 2 drain must send exactly one witness revoke"
    );
    let acq1 = shard_ctrl_rpc_live(p1, M_SHARD_ACQUIRE, &ShardCtrlReq { shard_id: sid }).await;
    assert!(acq1.ok && acq1.epoch > e2, "re-acquire on node 1: {acq1:?}");
    let e3 = wait_owner(&kv, &k, NodeId(1)).await;
    assert!(e3 > e2);
    let replay_back = drain_rpc(
      p1,
      &ShardDrainReq {
        shard_id: sid,
        expected_owner: 1,
        expected_epoch: e1,
      },
    )
    .expect("reentry replay rpc");
    assert!(
      !replay_back.ok,
      "stale (1, e1) replay after re-entry must be rejected: {replay_back:?}"
    );
    assert_eq!(
      revoke_cnt.load(Ordering::SeqCst),
      2,
      "stale (1, e1) replay must not revoke the re-entered (1, e3) grant"
    );
    wait_lease(w, sid, 1, e3).await;
    write_and_read(&kv, &k, NodeId(1), e3, b"e3-ok").await;

    stop.trigger();
    for h in hs {
      let _ = h.await;
    }
  }));
  cl.shutdown();
  drop(proxy_stop);
  proxy_handle.join().expect("join 158 witness proxy");
  let _ = fs::remove_dir_all(dc);
}
