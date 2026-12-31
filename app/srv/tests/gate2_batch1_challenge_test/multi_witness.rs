use core::time::Duration;
use std::{
  fs,
  net::SocketAddr,
  panic::resume_unwind,
  path::Path,
  thread::{Builder as ThreadBuilder, JoinHandle, sleep as std_sleep},
  time::Instant,
};

use anydb_admin_proto::AdminUdsRequest;
use anydb_cluster_topo::WireTopoSnapshot;
use anydb_kv_shard::lease_rpc::WireLeaseView;
use anydb_net::Shutdown;
use anydb_spi_kv::{KvStore, WriteCond, WriteItem, WriteOp};
use anydb_srv::{
  error::Result as SrvResult,
  role::{CompiledRoleMask, validate_node_roles},
  server::{
    node_kv::boot_node_kv,
    node_topo::{
      M_SHARD_ACQUIRE, M_TOPO_SHARD_OP, M_TOPO_SNAPSHOT, SVC_TOPO, ShardCtrlReq, ShardCtrlResp,
      WireShardOpReq, WireSnapReq, WireSyncResp,
    },
    run_generic_topology_until_unpinned,
  },
};
use hio::Runtime;
use hio_chan::mpmc;
use hio_rpc::{CallOpts, RpcClient};

use crate::common::{
  DataNodeSpec, compact_cfg, data_cfg, free_peer_block, peer_offset, rpc_connect_block,
  send_uds_init, send_witness_uds, try_witness_uds, unique_dir, wait_http_200, wait_view_lease,
  witness_cfg,
};

fn check_witness_alive(
  sock: &Path,
  handle: JoinHandle<SrvResult<()>>,
) -> JoinHandle<SrvResult<()>> {
  if handle.is_finished() {
    match handle.join() {
      Ok(Ok(())) => panic!("witness exited early before UDS {} ready", sock.display()),
      Ok(Err(err)) => panic!("witness exited early on UDS {}: {err:?}", sock.display()),
      Err(payload) => resume_unwind(payload),
    }
  }
  handle
}

fn wait_witness_member(
  sock: &Path,
  expect: &str,
  mut handle: JoinHandle<SrvResult<()>>,
) -> (String, JoinHandle<SrvResult<()>>) {
  let req = AdminUdsRequest::WitnessStatus;
  let mut last = String::new();
  for _ in 0..200 {
    handle = check_witness_alive(sock, handle);
    match try_witness_uds(sock, &req) {
      Ok(resp) => {
        last = resp.message;
        if resp.ok && last.contains(expect) {
          return (last, handle);
        }
      }
      Err(err) => last = err.to_string(),
    }
    std_sleep(Duration::from_millis(50));
  }
  handle = check_witness_alive(sock, handle);
  let alive = !handle.is_finished();
  panic!(
    "witness UDS {} missing {expect} (alive={alive}): {last}",
    sock.display()
  );
}

fn wait_witness_ready(
  sock: &Path,
  mut handle: JoinHandle<SrvResult<()>>,
) -> JoinHandle<SrvResult<()>> {
  let req = AdminUdsRequest::WitnessStatus;
  let mut last = String::new();
  for _ in 0..200 {
    handle = check_witness_alive(sock, handle);
    match try_witness_uds(sock, &req) {
      Ok(resp) => {
        if resp.ok {
          return handle;
        }
        last = resp.message;
      }
      Err(err) => last = err.to_string(),
    }
    std_sleep(Duration::from_millis(50));
  }
  handle = check_witness_alive(sock, handle);
  let alive = !handle.is_finished();
  panic!(
    "witness UDS {} not ready (alive={alive}): {last}",
    sock.display()
  );
}

fn snapshot(resp: WireSyncResp) -> WireTopoSnapshot {
  let WireSyncResp::Snapshot {
    ver,
    snap,
    shard_count,
  } = resp
  else {
    panic!("expected topology snapshot: {resp:?}");
  };
  assert_eq!(shard_count, 16);
  assert_eq!(ver, snap.ver);
  snap
}

async fn read_snapshot(rpc: &RpcClient<hio::PlatDriver>) -> WireTopoSnapshot {
  snapshot(
    rpc
      .unary_with_opts(
        SVC_TOPO,
        M_TOPO_SNAPSHOT,
        &WireSnapReq::default(),
        CallOpts::default().with_timeout(Duration::from_secs(5)),
      )
      .await
      .expect("read local witness topology"),
  )
}

fn assert_grant(snap: &WireTopoSnapshot, sid: u64, lease: &WireLeaseView) {
  let grant = snap
    .shard_override_li
    .iter()
    .find(|g| g.shard == sid)
    .unwrap_or_else(|| panic!("missing shard {sid} at topology version {}", snap.ver));
  assert_eq!(Some(grant.entry.owner), lease.owner, "shard {sid}");
  assert_eq!(grant.entry.epoch, lease.epoch, "shard {sid}");
  assert!(grant.ver > 0 && grant.ver <= snap.ver, "{grant:?}");
}

fn check_replica(addr: SocketAddr, sid: u64, min_ver: u64) -> WireLeaseView {
  rpc_connect_block(addr, |rpc| async move {
    let lease = wait_view_lease(&rpc, sid).await;
    let snap = read_snapshot(&rpc).await;
    assert!(
      snap.ver >= min_ver,
      "{addr} regressed to {} from {min_ver}",
      snap.ver
    );
    assert_grant(&snap, sid, &lease);
    lease
  })
}

#[test]
fn gate2_multi_witness_joint_compact_64_slots_leader_restart_and_learner_catchup() {
  {
    let (dw1, dw2, dw3, dw4) = (
      unique_dir("mw_w1"),
      unique_dir("mw_w2"),
      unique_dir("mw_w3"),
      unique_dir("mw_w4"),
    );
    let (dd1, dd2, dc) = (
      unique_dir("mw_d10"),
      unique_dir("mw_d11"),
      unique_dir("mw_cli"),
    );
    let (pw1, pw2, pw3, pw4) = (
      free_peer_block(),
      free_peer_block(),
      free_peer_block(),
      free_peer_block(),
    );
    let (pd1, pd2) = (free_peer_block(), free_peer_block());
    let (w1, w2, w3, w4) = (
      peer_offset(pw1, 2),
      peer_offset(pw2, 2),
      peer_offset(pw3, 2),
      peer_offset(pw4, 2),
    );
    let w_peers = vec![(1, w1), (2, w2), (3, w3)];

    let cw1 = witness_cfg(1, &dw1, pw1, w_peers.clone(), false, 16);
    let cw1_restart = cw1.clone();
    let cw2 = witness_cfg(2, &dw2, pw2, w_peers.clone(), false, 16);
    let cw2_restart = cw2.clone();
    let cw3 = witness_cfg(3, &dw3, pw3, w_peers.clone(), false, 16);
    let cw4 = witness_cfg(4, &dw4, pw4, w_peers.clone(), true, 16);
    let cw4_restart = cw4.clone();
    let ((sw1_tx, sw1_rx), (sw2_tx, sw2_rx), (sw3_tx, sw3_rx)) =
      (mpmc::null_async(), mpmc::null_async(), mpmc::null_async());
    let hw1 = ThreadBuilder::new()
      .stack_size(8 * 1024 * 1024)
      .spawn(move || run_generic_topology_until_unpinned(cw1, sw1_rx))
      .unwrap();
    let hw2 = ThreadBuilder::new()
      .stack_size(8 * 1024 * 1024)
      .spawn(move || run_generic_topology_until_unpinned(cw2, sw2_rx))
      .unwrap();
    let hw3 = ThreadBuilder::new()
      .stack_size(8 * 1024 * 1024)
      .spawn(move || run_generic_topology_until_unpinned(cw3, sw3_rx))
      .unwrap();
    let (_, hw1) = wait_witness_member(&dw1.join("admin.sock"), "\"member_li\":[1,2,3]", hw1);
    let (_, hw2) = wait_witness_member(&dw2.join("admin.sock"), "\"member_li\":[1,2,3]", hw2);
    let (_, hw3) = wait_witness_member(&dw3.join("admin.sock"), "\"member_li\":[1,2,3]", hw3);

    let initial_ver = rpc_connect_block(w1, |rpc| async move { read_snapshot(&rpc).await.ver });
    let uds1 = unique_dir("mw_uds").join("admin.sock");
    let cd1 = data_cfg(
      10,
      &dd1,
      pd1,
      DataNodeSpec {
        witness_peers: w_peers.clone(),
        kv_seeds: vec![w1, w2],
        obj_peers: Vec::new(),
        shard_count: 16,
        uds_path: Some(uds1.clone()),
      },
    );
    let cd2 = data_cfg(
      11,
      &dd2,
      pd2,
      DataNodeSpec {
        witness_peers: w_peers.clone(),
        kv_seeds: vec![w1, pd1],
        obj_peers: vec![peer_offset(pd1, 1)],
        shard_count: 16,
        uds_path: None,
      },
    );
    let (ad1, ad2) = (cd1.admin_listen, cd2.admin_listen);
    let ((sd1_tx, sd1_rx), (sd2_tx, sd2_rx)) = (mpmc::null_async(), mpmc::null_async());
    let hd1 = ThreadBuilder::new()
      .stack_size(8 * 1024 * 1024)
      .spawn(move || run_generic_topology_until_unpinned(cd1, sd1_rx))
      .unwrap();
    let _ = send_uds_init(&uds1);
    wait_http_200(ad1, "/healthz", "");
    let hd2 = ThreadBuilder::new()
      .stack_size(8 * 1024 * 1024)
      .spawn(move || run_generic_topology_until_unpinned(cd2, sd2_rx))
      .unwrap();
    wait_http_200(ad2, "/healthz", "");

    // Drive > 64 mixed TAG_LEASE + TAG_TOPO slots across the 3-witness quorum to trigger joint compaction.
    for sid in 0..16_u64 {
      let mut ok = false;
      for _ in 0..20 {
        for target_kv in [pd1, pd2] {
          let resp: ShardCtrlResp = rpc_connect_block(target_kv, |rpc| async move {
            rpc
              .unary_with_opts(
                SVC_TOPO,
                M_SHARD_ACQUIRE,
                &ShardCtrlReq { shard_id: sid },
                CallOpts::default().with_timeout(Duration::from_secs(5)),
              )
              .await
              .unwrap()
          });
          if resp.ok {
            ok = true;
            break;
          }
        }
        if ok {
          break;
        }
        std_sleep(Duration::from_millis(50));
      }
      assert!(ok, "failed to acquire shard {sid}");
    }

    // Replay the data nodes' real grants. Each proposal consumes a log slot,
    // but repeating an installed grant need not advance the topology version.
    let committed_ver = rpc_connect_block(w1, |rpc| async move {
      let mut ver = initial_ver;
      let mut leases = Vec::with_capacity(16);
      for sid in 0..16 {
        leases.push(wait_view_lease(&rpc, sid).await);
      }
      for (sid, lease) in leases.iter().enumerate().cycle().take(68) {
        let req = WireShardOpReq {
          shard_id: sid as u64,
          owner: lease.owner.expect("acquired shard must have an owner"),
          epoch: lease.epoch,
          remove: false,
        };
        let resp: WireSyncResp = rpc
          .unary_with_opts(
            SVC_TOPO,
            M_TOPO_SHARD_OP,
            &req,
            CallOpts::default().with_timeout(Duration::from_secs(5)),
          )
          .await
          .expect("topo shard op");
        let snap = snapshot(resp);
        assert!(
          snap.ver >= ver,
          "topology regressed to {} from {ver}",
          snap.ver
        );
        assert_grant(&snap, req.shard_id, lease);
        ver = snap.ver;
      }
      assert!(
        ver >= initial_ver + 16,
        "missing grant commits at version {ver}"
      );
      ver
    });

    // Kill witness 1 (primary leader/seed) after 64+ compacted slots; w2+w3 must still serve leases & KV.
    let mut cli_cfg = compact_cfg(&dc, vec![pd1, pd2], vec![peer_offset(pd1, 1)]);
    // Query gateway announcement is a topology mutation, so it must reach
    // witness endpoints; data peers only serve read-only topology calls.
    cli_cfg.node.consensus_peer_li = w_peers;
    let cli_roles =
      validate_node_roles(&cli_cfg, CompiledRoleMask::current(), &[]).expect("cli roles");
    let target_sid = Runtime::new().expect("rt w1").block_on(Box::pin(async {
      let stop = Shutdown::new();
      let (kv_opt, hs) = boot_node_kv(&cli_cfg, cli_roles, 99, 0, None, &stop)
        .await
        .expect("cli kv");
      let kv = kv_opt.expect("kv");
      let f = [kv.shard_fence(b"mw-key-1").expect("fence")];
      kv.write_batch(
        &f,
        &[WriteItem {
          key: b"mw-key-1".to_vec(),
          op: WriteOp::Put(b"v1".to_vec()),
          cond: WriteCond::None,
        }],
        None,
      )
      .await
      .expect("put before w1 kill");
      stop.trigger();
      for h in hs {
        let _ = h.await;
      }
      f[0].shard.0
    }));

    let seq_before = rpc_connect_block(w2, |rpc| async move {
      wait_view_lease(&rpc, target_sid).await.seq
    });
    drop(sw1_tx);
    hw1.join().unwrap().unwrap();
    let deadline = Instant::now() + Duration::from_millis(8_000);
    let mut v_mid = rpc_connect_block(
      w2,
      |rpc| async move { wait_view_lease(&rpc, target_sid).await },
    );
    while v_mid.seq <= seq_before && Instant::now() < deadline {
      std_sleep(Duration::from_millis(100));
      v_mid = rpc_connect_block(
        w2,
        |rpc| async move { wait_view_lease(&rpc, target_sid).await },
      );
    }
    assert!(
      v_mid.seq > seq_before,
      "lease seq must advance with w1 down: {seq_before} -> {}",
      v_mid.seq
    );

    // Restart witness 1 from compacted joint snapshot + catch up trailing commits from [w2, w3].
    let (sw1b_tx, sw1b_rx) = mpmc::null_async();
    let cw1b = cw1_restart.clone();
    let hw1b = ThreadBuilder::new()
      .stack_size(8 * 1024 * 1024)
      .spawn(move || run_generic_topology_until_unpinned(cw1b, sw1b_rx))
      .unwrap();
    let (st_w1b, hw1b) =
      wait_witness_member(&dw1.join("admin.sock"), "\"member_li\":[1,2,3]", hw1b);
    assert!(st_w1b.contains("\"member_li\":[1,2,3]"), "{st_w1b}");
    let v_w1b = check_replica(w1, target_sid, committed_ver);
    assert_eq!(v_w1b.owner, v_mid.owner);
    assert_eq!(v_w1b.epoch, v_mid.epoch);

    // Add learner w4 and reconfigure [1,2,3] -> [1,2,4]: w4 must install joint snapshot (both lease & topo!).
    let (sw4_tx, sw4_rx) = mpmc::null_async();
    let hw4 = ThreadBuilder::new()
      .stack_size(8 * 1024 * 1024)
      .spawn(move || run_generic_topology_until_unpinned(cw4, sw4_rx))
      .unwrap();
    let hw4 = wait_witness_ready(&dw4.join("admin.sock"), hw4);
    let add_resp = send_witness_uds(
      &dw1.join("admin.sock"),
      &AdminUdsRequest::WitnessAddCandidate {
        node_id: 4,
        addr: w4.to_string(),
      },
    );
    assert!(add_resp.ok, "{:?}", add_resp.message);
    let reconf_resp = send_witness_uds(
      &dw1.join("admin.sock"),
      &AdminUdsRequest::WitnessBeginReconfig {
        voters: vec![1, 2, 4],
        candidates: vec![(4, w4.to_string())],
      },
    );
    assert!(reconf_resp.ok, "{:?}", reconf_resp.message);

    let mut reconf_done = false;
    for _ in 0..400 {
      let resp = send_witness_uds(&dw1.join("admin.sock"), &AdminUdsRequest::WitnessStatus);
      if resp.ok && resp.message.contains("\"member_li\":[1,2,4]") {
        reconf_done = true;
        break;
      }
      std_sleep(Duration::from_millis(50));
    }
    assert!(
      reconf_done,
      "reconfig [1,2,3] -> [1,2,4] did not complete in 20s"
    );

    // Stop w3, verify w4 actually caught up both LeaseStateMachine and TopoView!
    drop(sw3_tx);
    hw3.join().unwrap().unwrap();
    let v_w4 = check_replica(w4, target_sid, committed_ver);
    assert_eq!(v_w4.owner, v_mid.owner);
    assert_eq!(v_w4.epoch, v_mid.epoch);

    // Full witness restart of [w1, w2, w4]: restart the reconfigured quorum after removing w3.
    drop(sw1b_tx);
    drop(sw2_tx);
    drop(sw4_tx);
    hw1b.join().unwrap().unwrap();
    hw2.join().unwrap().unwrap();
    hw4.join().unwrap().unwrap();

    let ((sw1c_tx, sw1c_rx), (sw2c_tx, sw2c_rx), (sw4c_tx, sw4c_rx)) =
      (mpmc::null_async(), mpmc::null_async(), mpmc::null_async());
    let hw1c = ThreadBuilder::new()
      .stack_size(8 * 1024 * 1024)
      .spawn(move || run_generic_topology_until_unpinned(cw1_restart, sw1c_rx))
      .unwrap();
    let hw2c = ThreadBuilder::new()
      .stack_size(8 * 1024 * 1024)
      .spawn(move || run_generic_topology_until_unpinned(cw2_restart, sw2c_rx))
      .unwrap();
    let hw4c = ThreadBuilder::new()
      .stack_size(8 * 1024 * 1024)
      .spawn(move || run_generic_topology_until_unpinned(cw4_restart, sw4c_rx))
      .unwrap();
    let (_, hw1c) = wait_witness_member(&dw1.join("admin.sock"), "\"member_li\":[1,2,4]", hw1c);
    let (_, hw2c) = wait_witness_member(&dw2.join("admin.sock"), "\"member_li\":[1,2,4]", hw2c);
    let hw4c = wait_witness_ready(&dw4.join("admin.sock"), hw4c);
    let v_after_restart = check_replica(w1, target_sid, committed_ver);
    assert_eq!(v_after_restart.owner, v_mid.owner);
    assert_eq!(v_after_restart.epoch, v_mid.epoch);

    // Stop data nodes first while witnesses stay alive so drain probes succeed.
    drop(sd1_tx);
    drop(sd2_tx);
    hd1.join().unwrap().unwrap();
    hd2.join().unwrap().unwrap();
    drop(sw1c_tx);
    drop(sw2c_tx);
    drop(sw4c_tx);
    hw1c.join().unwrap().unwrap();
    hw2c.join().unwrap().unwrap();
    hw4c.join().unwrap().unwrap();
    for d in [dw1, dw2, dw3, dw4, dd1, dd2, dc] {
      let _ = fs::remove_dir_all(d);
    }
  }
}
