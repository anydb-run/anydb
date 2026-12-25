use core::time::Duration;
use std::{
  fs,
  net::{IpAddr, Ipv4Addr, SocketAddr},
  thread::{Builder as ThreadBuilder, sleep as std_sleep},
};

use anydb_kv_shard::lease_rpc::{
  LeaseRevokeReq, LeaseRpcResp, LeaseViewReq, M_LEASE_REVOKE, M_LEASE_VIEW, SVC_LEASE,
};
use anydb_net::Shutdown;
use anydb_spi_kv::{KvStore, WriteCond, WriteItem, WriteOp};
use anydb_srv::{
  role::{CompiledRoleMask, NodeRole, validate_node_roles},
  server::{
    node::boot_node_obj,
    node_kv::{KvNodeMesh, NodeKvBootOpts, boot_node_kv_with_mesh},
    node_topo::{M_SHARD_ACQUIRE, NodeShardCtrlCmd, ShardCtrlReq},
    node_witness::boot_node_witness_with_relay,
    run_generic_topology_until_unpinned,
  },
};
use hio::{current_net_core, time::sleep};
use hio_chan::mpmc;
use hio_quic_plain::{DcidRoute, PlainCfg, PlainEndpoint};
use hio_rpc::{CallOpts, RpcClient};

use crate::common::{
  DataNodeSpec, base_cfg, data_cfg, free_peer_block, peer_offset, send_uds_init, shard_ctrl_rpc,
  unique_dir, view_lease, wait_healthz, wait_http_200, with_admin_token_env, witness_cfg,
};

#[test]
fn if162_if163_lease_renew_starvation_recovery_and_eviction() {
  let dir = unique_dir("162_163");
  let peer_base = free_peer_block();
  let mut cfg = base_cfg(&dir);
  cfg.engine.node_id = Some(1);
  cfg.node.enabled_role_li = vec![NodeRole::Obj, NodeRole::Kv, NodeRole::Consensus];
  cfg.node.peer_listen = Some(peer_base);
  cfg.node.shard_count = Some(2);
  cfg.node.init_shard_li = Some(vec![0, 1]);
  let roles = validate_node_roles(&cfg, CompiledRoleMask::current(), &[]).expect("roles");
  let witness_addr = peer_offset(peer_base, 2);

  hio::Runtime::new().expect("rt 162").block_on(async {
    let stop = Shutdown::new();
    let mesh = KvNodeMesh::new(1, 2);
    let (obj_opt, mut hs) = boot_node_obj(&cfg, roles, 0, &stop).await.expect("obj");
    if let Some(wh) =
      boot_node_witness_with_relay(&cfg, roles, 1, 0, Some(mesh.witness().clone()), &stop)
        .await
        .expect("witness")
    {
      hs.push(wh);
    }
    let (kv_opt, khs) = boot_node_kv_with_mesh(
      &cfg,
      roles,
      NodeKvBootOpts {
        node_id: 1,
        core_idx: 0,
        obj: obj_opt,
        mesh: Some(mesh.clone()),
      },
      &stop,
    )
    .await
    .expect("kv");
    hs.extend(khs);
    let kv = kv_opt.expect("kv");
    let shard_ctrl = mesh.shard_ctrl_tx();

    // IF163: Flood dual-shard Acquire for >3 TTLs (15.6s) and assert both shards reach seq >= 2 without starvation.
    for round in 0..125_u64 {
      let (tx, rx) = mpmc::one_async();
      shard_ctrl
        .send(NodeShardCtrlCmd::Acquire {
          shard_id: round % 2,
          reply: tx,
        })
        .await
        .expect("send");
      let epoch = rx.recv().await.expect("reply").expect("shard acquire");
      assert!(
        epoch > 0,
        "acquired shard epoch must be positive, got {epoch}"
      );
      sleep(Duration::from_millis(125)).await;
    }

    let s0_key = (0..256_u32)
      .map(|i| format!("if162-s0-{i}").into_bytes())
      .find(|k| kv.shard_fence(k).is_ok_and(|f| f.shard.0 == 0))
      .expect("s0 key");
    let ep = PlainEndpoint::bind(
      current_net_core(),
      SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
      PlainCfg::new(DcidRoute::new(0, 12)),
    )
    .expect("ep");
    let rpc = RpcClient::new(ep.connect(witness_addr).await.expect("conn witness"));
    let v0 = view_lease(&rpc, 0).await.expect("active shard 0 view");
    let v1 = view_lease(&rpc, 1).await.expect("active shard 1 view");
    assert!(
      v0.seq >= 2 && v1.seq >= 2,
      "IF163 dual-shard renewal must advance both views (s0={}, s1={})",
      v0.seq,
      v1.seq
    );
    let (cur_epoch, cur_seq) = (v0.epoch, v0.seq);
    let rev_resp: LeaseRpcResp = rpc
      .unary_with_opts(
        SVC_LEASE,
        M_LEASE_REVOKE,
        &LeaseRevokeReq {
          shard: 0,
          owner: 1,
          epoch: cur_epoch,
          seq: cur_seq,
        },
        CallOpts::default().with_timeout(Duration::from_secs(3)),
      )
      .await
      .expect("revoke rpc");
    assert!(
      matches!(rev_resp, LeaseRpcResp::Unit),
      "external revoke failed: {rev_resp:?}"
    );

    // Wait one renew cycle so ShardMgr observes terminal revoke error, then Acquire must re-acquire at higher epoch.
    let (acq_tx, acq_rx) = mpmc::one_async();
    sleep(Duration::from_millis(5_400)).await;
    shard_ctrl
      .send(NodeShardCtrlCmd::Acquire {
        shard_id: 0,
        reply: acq_tx,
      })
      .await
      .expect("send acq");
    let new_epoch = acq_rx
      .recv()
      .await
      .expect("acq reply")
      .expect("IF162 re-acquire must succeed");
    assert!(
      new_epoch > cur_epoch,
      "re-acquired epoch {new_epoch} must exceed {cur_epoch}"
    );

    let view2: LeaseRpcResp = rpc
      .unary_with_opts(
        SVC_LEASE,
        M_LEASE_VIEW,
        &LeaseViewReq {
          shard: 0,
          sync: true,
        },
        CallOpts::default().with_timeout(Duration::from_secs(3)),
      )
      .await
      .expect("view2 rpc");
    assert!(
      matches!(view2, LeaseRpcResp::View(Some(v)) if v.epoch == new_epoch),
      "witness view must advance to {new_epoch}: {view2:?}"
    );
    let mut fence = kv.shard_fence(&s0_key);
    for _ in 0..40 {
      if let Ok(f) = fence
        && f.epoch.get() == new_epoch
      {
        fence = Ok(f);
        break;
      }
      sleep(Duration::from_millis(50)).await;
      fence = kv.shard_fence(&s0_key);
    }
    let f = [fence.expect("fence")];
    kv.write_batch(
      &f,
      &[WriteItem {
        key: s0_key.clone(),
        op: WriteOp::Put(b"recovered".to_vec()),
        cond: WriteCond::None,
      }],
      None,
    )
    .await
    .expect("write after IF162 recovery");
    assert_eq!(
      kv.get(&s0_key, None, None).await.expect("get"),
      Some(b"recovered".to_vec())
    );

    stop.trigger();
    for h in hs {
      let _ = h.await;
    }
  });
  let _ = fs::remove_dir_all(&dir);
}

#[test]
fn if145_rpc_witness_evicts_closed_idle_conn_without_refcell_panic() {
  with_admin_token_env(
    "lease_renew::if145_rpc_witness_evicts_closed_idle_conn_without_refcell_panic",
    || {
      let (dw1, dw2, dw3, dd1) = (
        unique_dir("145_rc_w1"),
        unique_dir("145_rc_w2"),
        unique_dir("145_rc_w3"),
        unique_dir("145_rc_d10"),
      );
      let (pw1, pw2, pw3, pd1) = (
        free_peer_block(),
        free_peer_block(),
        free_peer_block(),
        free_peer_block(),
      );
      let (w1, w2, w3) = (
        peer_offset(pw1, 2),
        peer_offset(pw2, 2),
        peer_offset(pw3, 2),
      );
      let w_peers = vec![(1, w1), (2, w2), (3, w3)];

      let cw1 = witness_cfg(1, &dw1, pw1, w_peers.clone(), false, 4);
      let cw2 = witness_cfg(2, &dw2, pw2, w_peers.clone(), false, 4);
      let cw3 = witness_cfg(3, &dw3, pw3, w_peers.clone(), false, 4);
      let (aw1, aw2, aw3) = (cw1.admin_listen, cw2.admin_listen, cw3.admin_listen);

      let ((sw1_tx, sw1_rx), (sw2_tx, sw2_rx), (sw3_tx, sw3_rx)) =
        (mpmc::null_async(), mpmc::null_async(), mpmc::null_async());
      let hw1 = ThreadBuilder::new()
        .spawn(move || run_generic_topology_until_unpinned(cw1, sw1_rx))
        .unwrap();
      let hw2 = ThreadBuilder::new()
        .spawn(move || run_generic_topology_until_unpinned(cw2, sw2_rx))
        .unwrap();
      let hw3 = ThreadBuilder::new()
        .spawn(move || run_generic_topology_until_unpinned(cw3, sw3_rx))
        .unwrap();
      for a in [aw1, aw2, aw3] {
        wait_http_200(a, "/api/v1/witness/status");
      }

      let uds1 = unique_dir("145_rc_uds").join("admin.sock");
      let cd1 = data_cfg(
        10,
        &dd1,
        pd1,
        DataNodeSpec {
          witness_peers: w_peers,
          kv_seeds: vec![w1, w2],
          obj_peers: Vec::new(),
          shard_count: 4,
          uds_path: Some(uds1.clone()),
        },
      );
      let ad1 = cd1.admin_listen;
      let (sd1_tx, sd1_rx) = mpmc::null_async();
      let hd1 = ThreadBuilder::new()
        .spawn(move || run_generic_topology_until_unpinned(cd1, sd1_rx))
        .unwrap();
      send_uds_init(&uds1);
      wait_healthz(ad1);

      // Acquire shard 0 so `RpcWitnessLeaseAuthority` caches a live `RpcClient` to witness 1.
      let acq0 = shard_ctrl_rpc(pd1, M_SHARD_ACQUIRE, &ShardCtrlReq { shard_id: 0 });
      assert!(acq0.ok, "initial shard 0 acquire failed: {acq0:?}");

      // Gracefully stop witness 1 so its cached QUIC `RpcClient` transitions to closed/draining while idle.
      drop(sw1_tx);
      hw1.join().unwrap().unwrap();
      std_sleep(Duration::from_millis(200));

      // Subsequent acquire calls `RpcWitnessLeaseAuthority::get_client(0)` on the closed/draining cached client;
      // it must evict `conn_li[0]` without panicking `RefCell already borrowed` and fail over cleanly to w2/w3.
      let acq1 = shard_ctrl_rpc(pd1, M_SHARD_ACQUIRE, &ShardCtrlReq { shard_id: 1 });
      assert!(
        acq1.ok,
        "shard 1 acquire after idle witness close must succeed without RefCell panic: {acq1:?}"
      );

      drop(sd1_tx);
      drop(sw2_tx);
      drop(sw3_tx);
      hd1.join().unwrap().unwrap();
      hw2.join().unwrap().unwrap();
      hw3.join().unwrap().unwrap();
      for d in [dw1, dw2, dw3, dd1] {
        let _ = fs::remove_dir_all(d);
      }
    },
  );
}

#[test]
fn if145_renew_sorts_by_earliest_expiry_and_does_not_starve_tail_shards() {
  with_admin_token_env(
    "lease_renew::if145_renew_sorts_by_earliest_expiry_and_does_not_starve_tail_shards",
    || {
      let (dw1, dw2, dw3, dd1) = (
        unique_dir("145_tail_w1"),
        unique_dir("145_tail_w2"),
        unique_dir("145_tail_w3"),
        unique_dir("145_tail_d10"),
      );
      let (pw1, pw2, pw3, pd1) = (
        free_peer_block(),
        free_peer_block(),
        free_peer_block(),
        free_peer_block(),
      );
      let (w1, w2, w3) = (
        peer_offset(pw1, 2),
        peer_offset(pw2, 2),
        peer_offset(pw3, 2),
      );
      let w_peers = vec![(1, w1), (2, w2), (3, w3)];

      let cw1 = witness_cfg(1, &dw1, pw1, w_peers.clone(), false, 16);
      let cw2 = witness_cfg(2, &dw2, pw2, w_peers.clone(), false, 16);
      let cw3 = witness_cfg(3, &dw3, pw3, w_peers.clone(), false, 16);
      let (aw1, aw2, aw3) = (cw1.admin_listen, cw2.admin_listen, cw3.admin_listen);

      let ((sw1_tx, sw1_rx), (sw2_tx, sw2_rx), (sw3_tx, sw3_rx)) =
        (mpmc::null_async(), mpmc::null_async(), mpmc::null_async());
      let hw1 = ThreadBuilder::new()
        .spawn(move || run_generic_topology_until_unpinned(cw1, sw1_rx))
        .unwrap();
      let hw2 = ThreadBuilder::new()
        .spawn(move || run_generic_topology_until_unpinned(cw2, sw2_rx))
        .unwrap();
      let hw3 = ThreadBuilder::new()
        .spawn(move || run_generic_topology_until_unpinned(cw3, sw3_rx))
        .unwrap();
      for a in [aw1, aw2, aw3] {
        wait_http_200(a, "/api/v1/witness/status");
      }

      let uds1 = unique_dir("145_tail_uds").join("admin.sock");
      let cd1 = data_cfg(
        10,
        &dd1,
        pd1,
        DataNodeSpec {
          witness_peers: w_peers,
          kv_seeds: vec![w1, w2],
          obj_peers: Vec::new(),
          shard_count: 16,
          uds_path: Some(uds1.clone()),
        },
      );
      let ad1 = cd1.admin_listen;
      let (sd1_tx, sd1_rx) = mpmc::null_async();
      let hd1 = ThreadBuilder::new()
        .spawn(move || run_generic_topology_until_unpinned(cd1, sd1_rx))
        .unwrap();
      send_uds_init(&uds1);
      wait_healthz(ad1);

      for sid in 0..16_u64 {
        let acq = shard_ctrl_rpc(pd1, M_SHARD_ACQUIRE, &ShardCtrlReq { shard_id: sid });
        assert!(acq.ok, "initial shard {sid} acquire failed: {acq:?}");
      }

      // Stop primary witness 1 so remaining 2/3 quorum experiences failover while renewing all 16 shards across >1 TTL.
      drop(sw1_tx);
      hw1.join().unwrap().unwrap();
      hio::Runtime::new().expect("rt tail check").block_on(async {
        let ep = PlainEndpoint::bind(
          current_net_core(),
          SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
          PlainCfg::new(DcidRoute::new(0, 15)),
        )
        .expect("ep");
        let rpc = RpcClient::new(ep.connect(w2).await.expect("conn w2"));
        let mut all_renewed = false;
        for _ in 0..80 {
          let mut ok = true;
          for sid in [0_u64, 7, 15] {
            let Some(v) = view_lease(&rpc, sid).await else {
              ok = false;
              break;
            };
            if v.owner != Some(10) || v.seq < 2 {
              ok = false;
              break;
            }
          }
          if ok {
            all_renewed = true;
            break;
          }
          sleep(Duration::from_millis(250)).await;
        }
        assert!(
          all_renewed,
          "tail shards failed to renew across 2/3 witness failover within 20s"
        );
        for sid in [0_u64, 7, 15] {
          let v = view_lease(&rpc, sid)
            .await
            .expect("tail shard view must remain live");
          assert_eq!(
            v.owner,
            Some(10),
            "shard {sid} owner mismatch after witness failover"
          );
          assert!(
            v.seq >= 2,
            "tail shard {sid} starved without renewal: seq={}",
            v.seq
          );
        }
      });

      drop(sd1_tx);
      drop(sw2_tx);
      drop(sw3_tx);
      hd1.join().unwrap().unwrap();
      hw2.join().unwrap().unwrap();
      hw3.join().unwrap().unwrap();
      for d in [dw1, dw2, dw3, dd1] {
        let _ = fs::remove_dir_all(d);
      }
    },
  );
}
