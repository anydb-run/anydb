//! Cluster orchestration and drain/kill rejoin tests for IF37.

#[path = "if37_drain_kill/client.rs"]
mod client;
#[path = "if37_drain_kill/verify.rs"]
mod verify;

use core::{error::Error, time::Duration};
use std::{
  fs,
  net::{IpAddr, Ipv4Addr, SocketAddr},
  thread::{Builder as ThreadBuilder, JoinHandle, sleep as std_sleep},
  time::Instant,
};

use anydb_cluster_topo::TopoSnapshot;
use anydb_spi_cluster::MemberState;
use anydb_spi_type::NodeId;
use anydb_srv::{
  error::Result as SrvResult,
  role::NodeRole,
  server::{
    node_topo::{
      M_SHARD_ACQUIRE, M_SHARD_DRAIN, M_TOPO_SNAPSHOT, SVC_TOPO, ShardCtrlResp, ShardDrainReq,
      WireSnapReq, WireSyncResp,
    },
    run_generic_topology_until_unpinned,
  },
};
use client::{CliThreadArgs, spawn_cli_thread};
use hio::{Runtime, current_net_core, time::sleep};
use hio_chan::mpmc;
use hio_quic_plain::{DcidRoute, PlainCfg, PlainEndpoint};
use hio_rpc::{CallOpts, RpcClient};

use crate::common::{
  RoleCfgOpts, assert_witness_members_unchanged, free_peer_block, http_req, peer_off, role_cfg,
  send_uds_init_single, shard_ctrl_rpc, unique_dir, wait_healthz_status,
};

fn join_node(handle: JoinHandle<SrvResult<()>>, name: &str) -> Result<(), Box<dyn Error>> {
  handle
    .join()
    .map_err(|err| format!("{name} thread panicked: {err:?}"))??;
  Ok(())
}

fn run_if37_drain_or_kill_rejoin(kill_mode: bool) -> Result<(usize, u64, u64), Box<dyn Error>> {
  let (dw1, dw2, dw3, d9, d10, d11, uds_dir) = (
    unique_dir("37w1"),
    unique_dir("37w2"),
    unique_dir("37w3"),
    unique_dir("37o9"),
    unique_dir("37d10"),
    unique_dir("37d11"),
    unique_dir("37uds"),
  );
  let (pw1, pw2, pw3, p9, p10, p11) = (
    free_peer_block(),
    free_peer_block(),
    free_peer_block(),
    free_peer_block(),
    free_peer_block(),
    free_peer_block(),
  );
  let (w1, w2, w3, o9) = (
    peer_off(pw1, 2),
    peer_off(pw2, 2),
    peer_off(pw3, 2),
    peer_off(p9, 1),
  );
  let w_peers = vec![(1, w1), (2, w2), (3, w3)];
  let cw1 = role_cfg(RoleCfgOpts {
    id: 1,
    dir: &dw1,
    pb: pw1,
    roles: vec![NodeRole::Consensus],
    peers: w_peers.clone(),
    kv_seeds: Vec::new(),
    obj_peers: Vec::new(),
    uds: Some(dw1.join("admin.sock")),
  });
  let cw2 = role_cfg(RoleCfgOpts {
    id: 2,
    dir: &dw2,
    pb: pw2,
    roles: vec![NodeRole::Consensus],
    peers: w_peers.clone(),
    kv_seeds: Vec::new(),
    obj_peers: Vec::new(),
    uds: Some(dw2.join("admin.sock")),
  });
  let cw3 = role_cfg(RoleCfgOpts {
    id: 3,
    dir: &dw3,
    pb: pw3,
    roles: vec![NodeRole::Consensus],
    peers: w_peers.clone(),
    kv_seeds: Vec::new(),
    obj_peers: Vec::new(),
    uds: Some(dw3.join("admin.sock")),
  });
  let c9 = role_cfg(RoleCfgOpts {
    id: 9,
    dir: &d9,
    pb: p9,
    roles: vec![NodeRole::Obj],
    peers: Vec::new(),
    kv_seeds: Vec::new(),
    obj_peers: Vec::new(),
    uds: None,
  });
  let uds10 = uds_dir.join("admin.sock");
  let c10 = role_cfg(RoleCfgOpts {
    id: 10,
    dir: &d10,
    pb: p10,
    roles: vec![NodeRole::Kv],
    peers: w_peers.clone(),
    kv_seeds: vec![w1, w2, w3],
    obj_peers: vec![o9],
    uds: Some(uds10.clone()),
  });
  let c11 = role_cfg(RoleCfgOpts {
    id: 11,
    dir: &d11,
    pb: p11,
    roles: vec![NodeRole::Kv],
    peers: w_peers.clone(),
    kv_seeds: vec![w1, w2, w3],
    obj_peers: vec![o9],
    uds: None,
  });
  let c11_rejoin = role_cfg(RoleCfgOpts {
    id: 11,
    dir: &d11,
    pb: p11,
    roles: vec![NodeRole::Kv],
    peers: w_peers,
    kv_seeds: vec![w1, w2, w3],
    obj_peers: vec![o9],
    uds: None,
  });
  let (aw_li, a9, a10, a11) = (
    [cw1.admin_listen, cw2.admin_listen, cw3.admin_listen],
    c9.admin_listen,
    c10.admin_listen,
    c11.admin_listen,
  );

  let (
    (sw1_tx, sw1_rx),
    (sw2_tx, sw2_rx),
    (sw3_tx, sw3_rx),
    (s9_tx, s9_rx),
    (s10_tx, s10_rx),
    (s11_tx, s11_rx),
  ) = (
    mpmc::null_async(),
    mpmc::null_async(),
    mpmc::null_async(),
    mpmc::null_async(),
    mpmc::null_async(),
    mpmc::null_async(),
  );
  let hw1 = ThreadBuilder::new()
    .stack_size(8 * 1024 * 1024)
    .spawn(move || run_generic_topology_until_unpinned(cw1, sw1_rx))?;
  let hw2 = ThreadBuilder::new()
    .stack_size(8 * 1024 * 1024)
    .spawn(move || run_generic_topology_until_unpinned(cw2, sw2_rx))?;
  let hw3 = ThreadBuilder::new()
    .stack_size(8 * 1024 * 1024)
    .spawn(move || run_generic_topology_until_unpinned(cw3, sw3_rx))?;
  let aw_tok = [
    (aw_li[0], send_uds_init_single(&dw1.join("admin.sock"))),
    (aw_li[1], send_uds_init_single(&dw2.join("admin.sock"))),
    (aw_li[2], send_uds_init_single(&dw3.join("admin.sock"))),
  ];
  for (a, tok) in &aw_tok {
    for _ in 0..200 {
      if http_req(
        *a,
        &format!(
          "GET /api/v1/witness/status HTTP/1.1\r\nHost: {a}\r\nAuthorization: Bearer {tok}\r\nConnection: close\r\n\r\n"
        ),
      )
      .is_ok_and(|s| s.contains("\"member_li\":[1,2,3]"))
      {
        break;
      }
      std_sleep(Duration::from_millis(50));
    }
  }
  assert_witness_members_unchanged(&aw_tok);
  let h9 = ThreadBuilder::new()
    .stack_size(8 * 1024 * 1024)
    .spawn(move || run_generic_topology_until_unpinned(c9, s9_rx))?;
  assert!(
    wait_healthz_status(a9, "HTTP/1.1 200", 120),
    "obj node 9 ready"
  );
  let h10 = ThreadBuilder::new()
    .stack_size(8 * 1024 * 1024)
    .spawn(move || run_generic_topology_until_unpinned(c10, s10_rx))?;
  let h11 = ThreadBuilder::new()
    .stack_size(8 * 1024 * 1024)
    .spawn(move || run_generic_topology_until_unpinned(c11, s11_rx))?;
  let _ = send_uds_init_single(&uds10);
  assert!(
    wait_healthz_status(a10, "HTTP/1.1 200", 120) && wait_healthz_status(a11, "HTTP/1.1 200", 120),
    "kv nodes ready"
  );
  assert_witness_members_unchanged(&aw_tok);

  let (
    (ready_tx, ready_rx),
    (takeover_tx, takeover_rx),
    (rejoined_tx, rejoined_rx),
    (done_tx, done_rx),
  ) = (
    mpmc::one_async(),
    mpmc::one_async::<u64>(),
    mpmc::one_async::<()>(),
    mpmc::one_async::<()>(),
  );
  let cli_h = spawn_cli_thread(CliThreadArgs {
    w1,
    w2,
    w3,
    p10,
    p11,
    ready_tx,
    takeover_tx,
    rejoined_rx,
    done_tx,
  })?;

  let info = loop {
    if let Ok(r) = ready_rx.try_recv() {
      break r;
    }
    std_sleep(Duration::from_millis(20));
  };
  assert_witness_members_unchanged(&aw_tok);
  if !kill_mode {
    for &(sid, owner, ep0) in &info.shards_11 {
      assert_eq!(
        owner, 11,
        "active drain shard {sid} must bind the current owner"
      );
      assert!(
        ep0 > 0,
        "active drain shard {sid} must bind a non-zero epoch"
      );
      let ep: ShardCtrlResp = Runtime::new()?.block_on(Box::pin(async {
        let e = PlainEndpoint::bind(
          current_net_core(),
          SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
          PlainCfg::new(DcidRoute::new(0, 15)),
        )?;
        let resp: ShardCtrlResp = RpcClient::new(e.connect(p11).await?)
          .unary_with_opts(
            SVC_TOPO,
            M_SHARD_DRAIN,
            &ShardDrainReq {
              shard_id: sid,
              expected_owner: owner,
              expected_epoch: ep0,
            },
            CallOpts::default().with_timeout(Duration::from_secs(5)),
          )
          .await?;
        Ok::<_, Box<dyn Error>>(resp)
      }))?;
      assert!(
        ep.ok,
        "drain shard {sid} owner {owner} epoch {ep0} failed: {ep:?}"
      );
    }
    let acq = shard_ctrl_rpc(p10, M_SHARD_ACQUIRE, info.target_sid);
    assert!(
      acq.ok && acq.epoch > info.old_epoch,
      "acquire target shard on 10 failed: {acq:?}"
    );
    drop(s11_tx);
    join_node(h11, "h11")?;
  } else {
    drop(s11_tx);
    join_node(h11, "h11")?;
    let deadline = Instant::now() + Duration::from_secs(45);
    let mut took_over = false;
    while Instant::now() < deadline {
      if takeover_rx.try_recv().is_ok() {
        took_over = true;
        break;
      }
      std_sleep(Duration::from_millis(50));
    }
    let snap: TopoSnapshot = Runtime::new()?.block_on(Box::pin(async {
      let e = PlainEndpoint::bind(
        current_net_core(),
        SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
        PlainCfg::new(DcidRoute::new(0, 15)),
      )?;
      let wrpc = RpcClient::new(e.connect(w1).await?);
      let down_deadline = Instant::now() + Duration::from_secs(12);
      loop {
        let resp: WireSyncResp = wrpc
          .unary_with_opts(
            SVC_TOPO,
            M_TOPO_SNAPSHOT,
            &WireSnapReq::default(),
            CallOpts::default().with_timeout(Duration::from_secs(3)),
          )
          .await?;
        let snap = match resp {
          WireSyncResp::Snapshot { snap, .. } => {
            TopoSnapshot::from_wire(snap).expect("decode w1 snap")
          }
          other => return Err(format!("unexpected w1 snap response: {other:?}").into()),
        };
        if snap
          .member_li
          .iter()
          .any(|m| m.id == NodeId(11) && m.state == MemberState::Down)
          || Instant::now() >= down_deadline
        {
          break Ok::<_, Box<dyn Error>>(snap);
        }
        sleep(Duration::from_millis(100)).await;
      }
    }))?;
    assert!(
      took_over,
      "target shard {} not taken over within 45s; snap={:?}",
      info.target_sid, snap
    );
    assert!(
      snap
        .member_li
        .iter()
        .any(|m| m.id == NodeId(11) && m.state == MemberState::Down),
      "node 11 must be marked Down before rejoin"
    );
  }
  assert_witness_members_unchanged(&aw_tok);
  let a11_b = c11_rejoin.admin_listen;
  let (s11b_tx, s11b_rx) = mpmc::null_async();
  let h11b = ThreadBuilder::new()
    .stack_size(8 * 1024 * 1024)
    .spawn(move || run_generic_topology_until_unpinned(c11_rejoin, s11b_rx))?;
  assert!(
    wait_healthz_status(a11_b, "HTTP/1.1 200", 120),
    "rejoined node 11 ready"
  );
  assert_witness_members_unchanged(&aw_tok);
  let _ = rejoined_tx.try_send(());
  while done_rx.try_recv().is_err() {
    if cli_h.is_finished() {
      break;
    }
    std_sleep(Duration::from_millis(30));
  }
  let (old_inc, new_inc) = cli_h
    .join()
    .map_err(|err| format!("client thread panicked early: {err:?}"))??;
  assert_witness_members_unchanged(&aw_tok);
  // Stop KV nodes first so their drain probes still reach live witnesses.
  drop((s11b_tx, s10_tx, s9_tx));
  join_node(h11b, "h11b")?;
  join_node(h10, "h10")?;
  join_node(h9, "h9")?;
  drop((sw1_tx, sw2_tx, sw3_tx));
  join_node(hw1, "hw1")?;
  join_node(hw2, "hw2")?;
  join_node(hw3, "hw3")?;
  for d in [dw1, dw2, dw3, d9, d10, d11, uds_dir] {
    let _ = fs::remove_dir_all(d);
  }
  Ok((info.shards_11.len(), old_inc, new_inc))
}

#[test]
fn if37_a_graceful_drain_exit_and_same_node_rejoin() {
  let (drained_shards, old_inc, new_inc) =
    run_if37_drain_or_kill_rejoin(false).expect("if37_a_graceful_drain_exit_and_same_node_rejoin");
  assert!(drained_shards >= 1);
  assert!(new_inc > old_inc);
}

#[test]
fn if37_b_kill_timeout_evict_takeover_and_same_node_rejoin() {
  let (lost_shards, old_inc, new_inc) = run_if37_drain_or_kill_rejoin(true)
    .expect("if37_b_kill_timeout_evict_takeover_and_same_node_rejoin");
  assert!(lost_shards >= 1);
  assert!(new_inc > old_inc);
}
