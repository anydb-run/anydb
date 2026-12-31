use core::time::Duration;
use std::{
  fs,
  net::UdpSocket,
  thread::{Builder as ThreadBuilder, sleep as std_sleep},
};

use anydb_net::Shutdown;
use anydb_spi_kv::{KvErr, KvStore, WriteCond, WriteItem, WriteOp};
use anydb_srv::{
  error::Error as SrvError,
  role::{CompiledRoleMask, validate_node_roles},
  server::{
    node::boot_node_obj,
    node_kv::{KvNodeMesh, NodeKvBootOpts, boot_node_kv, boot_node_kv_with_mesh},
    node_topo::{M_SHARD_ACQUIRE, ShardCtrlReq, ShardCtrlResp},
    run_generic_topology_until_unpinned,
  },
};
use hio::{Runtime, time::sleep};
use hio_chan::mpmc;

use crate::common::{
  DataNodeSpec, compact_cfg, data_cfg, free_peer_block, peer_offset, rpc_connect_block,
  send_uds_init, shard_ctrl_rpc, unique_dir, view_lease, wait_healthz, wait_http_200, witness_cfg,
};

#[test]
fn if145_pure_witness_quorum_blocks_and_recovers_without_data_membership() {
  {
    let (dw1, dw2, dw3) = (
      unique_dir("145_w1"),
      unique_dir("145_w2"),
      unique_dir("145_w3"),
    );
    let (dd1, dd2, dd3, dc) = (
      unique_dir("145_d10"),
      unique_dir("145_d11"),
      unique_dir("145_d12"),
      unique_dir("145_cli"),
    );
    let (pw1, pw2, pw3) = (free_peer_block(), free_peer_block(), free_peer_block());
    let (pd1, pd2, pd3) = (free_peer_block(), free_peer_block(), free_peer_block());
    let (w1, w2, w3) = (
      peer_offset(pw1, 2),
      peer_offset(pw2, 2),
      peer_offset(pw3, 2),
    );
    let w_peers = vec![(1, w1), (2, w2), (3, w3)];

    let mut cw1 = witness_cfg(1, &dw1, pw1, w_peers.clone(), false, 16);
    let mut cw2 = witness_cfg(2, &dw2, pw2, w_peers.clone(), false, 16);
    let mut cw3 = witness_cfg(3, &dw3, pw3, w_peers.clone(), false, 16);
    // Short authority lease TTL keeps the multi-TTL failover proof well inside the test timeout.
    for cfg in [&mut cw1, &mut cw2, &mut cw3] {
      cfg.dir_services.lease_ttl_ms = Some(3_000);
    }
    let cw3_restart = cw3.clone();
    let (aw1, aw2, aw3) = (cw1.admin_listen, cw2.admin_listen, cw3.admin_listen);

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
    let tok_w1 = send_uds_init(&dw1.join("admin.sock"));
    let tok_w2 = send_uds_init(&dw2.join("admin.sock"));
    let tok_w3 = send_uds_init(&dw3.join("admin.sock"));
    for (a, tok) in [aw1, aw2, aw3].into_iter().zip([&tok_w1, &tok_w2, &tok_w3]) {
      let st = wait_http_200(a, "/api/v1/witness/status", tok);
      assert!(
        st.contains("\"member_li\":[1,2,3]"),
        "unexpected initial witness members: {st}"
      );
    }

    // Boot 2 pure OBJ+KV nodes pointing at the 3 witness replicas (no local Consensus role).
    let uds1 = unique_dir("145_uds").join("admin.sock");
    let mut cd1 = data_cfg(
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
    let mut cd2 = data_cfg(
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
    cd1.dir_services.lease_ttl_ms = Some(3_000);
    cd2.dir_services.lease_ttl_ms = Some(3_000);
    let (ad1, ad2) = (cd1.admin_listen, cd2.admin_listen);
    let ((sd1_tx, sd1_rx), (sd2_tx, sd2_rx)) = (mpmc::null_async(), mpmc::null_async());
    let hd1 = ThreadBuilder::new()
      .stack_size(8 * 1024 * 1024)
      .spawn(move || run_generic_topology_until_unpinned(cd1, sd1_rx))
      .unwrap();
    let _ = send_uds_init(&uds1);
    wait_healthz(ad1);
    let hd2 = ThreadBuilder::new()
      .stack_size(8 * 1024 * 1024)
      .spawn(move || run_generic_topology_until_unpinned(cd2, sd2_rx))
      .unwrap();
    wait_healthz(ad2);

    // Witness voter list must remain purely [1,2,3] even after DATA nodes join.
    let st_w1 = wait_http_200(aw1, "/api/v1/witness/status", &tok_w1);
    assert!(
      st_w1.contains("\"member_li\":[1,2,3]"),
      "data nodes polluted witness member_li: {st_w1}"
    );

    // Replace DATA node 11 with DATA node 12; witness membership must remain [1,2,3].
    drop(sd2_tx);
    hd2.join().unwrap().unwrap();
    let mut cd3 = data_cfg(
      12,
      &dd3,
      pd3,
      DataNodeSpec {
        witness_peers: w_peers,
        kv_seeds: vec![w1, pd1],
        obj_peers: vec![peer_offset(pd1, 1)],
        shard_count: 16,
        uds_path: None,
      },
    );
    cd3.dir_services.lease_ttl_ms = Some(3_000);
    let ad3 = cd3.admin_listen;
    let (sd3_tx, sd3_rx) = mpmc::null_async();
    let hd3 = ThreadBuilder::new()
      .stack_size(8 * 1024 * 1024)
      .spawn(move || run_generic_topology_until_unpinned(cd3, sd3_rx))
      .unwrap();
    wait_healthz(ad3);
    let st_after_data_replace = wait_http_200(aw1, "/api/v1/witness/status", &tok_w1);
    assert!(
      st_after_data_replace.contains("\"member_li\":[1,2,3]"),
      "data node replace changed witness member_li: {st_after_data_replace}"
    );

    // Verify KV R/W via Compact client, then P0-2 stop 1/3 witnesses (`w1`): leases must keep renewing >1 TTL & R/W stays live.
    let mut cli_cfg = compact_cfg(&dc, vec![pd1, pd3], vec![peer_offset(pd1, 1)]);
    // The compact client owns the first shard lease, so its expiry gates the failover proof.
    cli_cfg.dir_services.lease_ttl_ms = Some(3_000);
    let cli_roles =
      validate_node_roles(&cli_cfg, CompiledRoleMask::current(), &[]).expect("cli roles");
    let written_shard = Runtime::new().expect("rt cli").block_on(Box::pin(async {
      let stop = Shutdown::new();
      let (kv_opt, hs) = boot_node_kv(&cli_cfg, cli_roles, 99, 0, None, &stop)
        .await
        .expect("cli kv");
      let kv = kv_opt.expect("kv");
      let _ = kv
        .get(b"if145-k0", None, None)
        .await
        .expect("lazy acquire via get under 3 witnesses");
      let mut fence = Err(KvErr::Unavailable(Box::from("pending")));
      for _ in 0..30 {
        fence = kv.shard_fence(b"if145-k0");
        if fence.is_ok() {
          break;
        }
        sleep(Duration::from_millis(50)).await;
      }
      let f = [fence.expect("fence")];
      kv.write_batch(
        &f,
        &[WriteItem {
          key: b"if145-k0".to_vec(),
          op: WriteOp::Put(b"ok".to_vec()),
          cond: WriteCond::None,
        }],
        None,
      )
      .await
      .expect("put under 3 witnesses");
      assert_eq!(
        kv.get(b"if145-k0", None, None).await.expect("get"),
        Some(b"ok".to_vec())
      );
      stop.trigger();
      for h in hs {
        let _ = h.await;
      }
      f[0].shard.0
    }));

    // Stop witness 1 (primary connected peer): 2/3 witnesses remain; renewals & R/W must stay uninterrupted across >1 TTL.
    let seq_before_w1_stop = rpc_connect_block(w2, |rpc| async move {
      view_lease(&rpc, written_shard).await.expect("pre view").seq
    });
    drop(sw1_tx);
    hw1.join().unwrap().unwrap();
    let mut v_after = None;
    for _ in 0..75 {
      v_after = rpc_connect_block(
        w2,
        |rpc| async move { view_lease(&rpc, written_shard).await },
      );
      if v_after.as_ref().is_some_and(|v| v.seq > seq_before_w1_stop) {
        break;
      }
      std_sleep(Duration::from_millis(200));
    }
    let seq_after_w1_stop = v_after.as_ref().map_or(0, |v| v.seq);
    assert!(
      seq_after_w1_stop > seq_before_w1_stop,
      "P0-2: renew must failover across 2/3 witnesses: {seq_before_w1_stop} -> {v_after:?}"
    );
    Runtime::new().expect("rt p02").block_on(Box::pin(async {
      let stop = Shutdown::new();
      let (kv_opt, hs) = boot_node_kv(&cli_cfg, cli_roles, 94, 0, None, &stop)
        .await
        .expect("cli p02");
      let kv = kv_opt.expect("kv");
      let f = [kv
        .shard_fence(b"if145-k0")
        .expect("fence under 2/3 witnesses")];
      kv.write_batch(
        &f,
        &[WriteItem {
          key: b"if145-k0".to_vec(),
          op: WriteOp::Put(b"ok-failover".to_vec()),
          cond: WriteCond::None,
        }],
        None,
      )
      .await
      .expect("P0-2 write under 2/3 witnesses");
      assert_eq!(
        kv.get(b"if145-k0", None, None).await.expect("get"),
        Some(b"ok-failover".to_vec())
      );
      stop.trigger();
      for h in hs {
        let _ = h.await;
      }
    }));

    // Find an unacquired shard, then kill witness 3 (1/3 left): acquiring fresh shard must fail; recover w3 -> succeeds.
    let fresh_shard = rpc_connect_block(w2, |rpc| async move {
      let mut chosen = None;
      for sid in 0..16_u64 {
        if view_lease(&rpc, sid).await.is_none() {
          chosen = Some(sid);
          break;
        }
      }
      chosen.expect("at least one unacquired shard before quorum drop")
    });
    drop(sw3_tx);
    hw3.join().unwrap().unwrap();
    let acq_no_quorum = shard_ctrl_rpc(
      pd1,
      M_SHARD_ACQUIRE,
      &ShardCtrlReq {
        shard_id: fresh_shard,
      },
    );
    assert!(
      !acq_no_quorum.ok,
      "acquire with only 1/3 witness must fail without split-brain: {acq_no_quorum:?}"
    );

    let (sw3b_tx, sw3b_rx) = mpmc::null_async();
    let hw3b = ThreadBuilder::new()
      .stack_size(8 * 1024 * 1024)
      .spawn(move || run_generic_topology_until_unpinned(cw3_restart, sw3b_rx))
      .unwrap();
    let tok_w3 = send_uds_init(&dw3.join("admin.sock"));
    wait_http_200(aw3, "/api/v1/witness/status", &tok_w3);
    let mut acq_recovered = ShardCtrlResp {
      ok: false,
      epoch: 0,
      err: String::new(),
    };
    for _ in 0..40 {
      let resp = shard_ctrl_rpc(
        pd1,
        M_SHARD_ACQUIRE,
        &ShardCtrlReq {
          shard_id: fresh_shard,
        },
      );
      if resp.ok {
        acq_recovered = resp;
        break;
      }
      std_sleep(Duration::from_millis(100));
    }
    assert!(
      acq_recovered.ok,
      "acquire must recover once 2/3 witness quorum is back: {acq_recovered:?}"
    );

    drop(sd1_tx);
    drop(sd3_tx);
    drop(sw2_tx);
    drop(sw3b_tx);
    hd1.join().unwrap().unwrap();
    hd3.join().unwrap().unwrap();
    hw2.join().unwrap().unwrap();
    hw3b.join().unwrap().unwrap();
    for d in [dw1, dw2, dw3, dd1, dd2, dd3, dc] {
      let _ = fs::remove_dir_all(d);
    }
  }
}

#[test]
fn if157_bind_before_announce_and_port_release_on_boot_failure() {
  {
    let (dw1, dd_fail, dd_bad) = (
      unique_dir("157_w1"),
      unique_dir("157_fail"),
      unique_dir("157_bad"),
    );
    let pw1 = free_peer_block();
    let w1 = peer_offset(pw1, 2);
    let cw1 = witness_cfg(1, &dw1, pw1, vec![(1, w1)], false, 4);
    let aw1 = cw1.admin_listen;
    let (sw1_tx, sw1_rx) = mpmc::null_async();
    let hw1 = ThreadBuilder::new()
      .stack_size(8 * 1024 * 1024)
      .spawn(move || run_generic_topology_until_unpinned(cw1, sw1_rx))
      .unwrap();
    let tok_w1 = send_uds_init(&dw1.join("admin.sock"));
    let _ = wait_http_200(aw1, "/api/v1/witness/status", &tok_w1);

    // Case A: Hold KV RPC port (`peer + 0`) externally -> boot fails and witness never learns node 20 as active DATA.
    let p_conflict = free_peer_block();
    let _occupier = UdpSocket::bind(peer_offset(p_conflict, 0)).expect("occupy kv rpc port");
    let c_conflict = data_cfg(
      20,
      &dd_fail,
      p_conflict,
      DataNodeSpec {
        witness_peers: vec![(1, w1)],
        kv_seeds: vec![w1],
        obj_peers: Vec::new(),
        shard_count: 4,
        uds_path: None,
      },
    );
    let r_conflict =
      validate_node_roles(&c_conflict, CompiledRoleMask::current(), &[]).expect("roles");
    Runtime::new().expect("rt 157a").block_on(Box::pin(async {
      let stop = Shutdown::new();
      let mesh = KvNodeMesh::new(1, 4);
      if let Some(dir) = c_conflict.engine.shared.data_dir.as_deref() {
        let _ = mesh.plan_cache_budget_for_dir(dir);
      }
      let obj_store = boot_node_obj(&c_conflict, r_conflict, 0, &stop)
        .await
        .expect("obj");
      let res = boot_node_kv_with_mesh(
        &c_conflict,
        r_conflict,
        NodeKvBootOpts {
          node_id: 20,
          core_idx: 0,
          obj: obj_store.0,
          mesh: Some(mesh),
        },
        &stop,
      )
      .await;
      let Err(err) = res else {
        panic!("port conflict must fail KV boot with bind/server error");
      };
      assert!(
        matches!(
          err,
          SrvError::Io(_) | SrvError::Hio(_) | SrvError::Server(_)
        ),
        "port conflict must fail KV boot with bind/server error, got {err:?}"
      );
      stop.trigger();
      for h in obj_store.1 {
        let _ = h.await;
      }
    }));
    let chk_dir = unique_dir("157_chk");
    let chk_cfg = compact_cfg(&chk_dir, vec![w1], vec![w1]);
    let chk_roles =
      validate_node_roles(&chk_cfg, CompiledRoleMask::current(), &[]).expect("chk roles");
    Runtime::new().expect("rt 157chk").block_on(Box::pin(async {
      let stop = Shutdown::new();
      let chk_res = boot_node_kv(&chk_cfg, chk_roles, 97, 0, None, &stop).await;
      let Err(chk_err) = chk_res else {
        panic!("failed node 20 must never appear active in witness DATA ring");
      };
      assert!(
        matches!(
          chk_err,
          SrvError::Invalid(_) | SrvError::Server(_) | SrvError::Kv(_)
        ),
        "failed node 20 must never appear active in witness DATA ring, got {chk_err:?}"
      );
      stop.trigger();
    }));
    let _ = fs::remove_dir_all(&chk_dir);

    // Case B: Unreachable seed after KvRpcServer bound port -> boot fails and releases KV port cleanly.
    let p_release = free_peer_block();
    let dead_w = peer_offset(free_peer_block(), 2);
    let c_dead = data_cfg(
      21,
      &dd_bad,
      p_release,
      DataNodeSpec {
        witness_peers: vec![(9, dead_w)],
        kv_seeds: Vec::new(),
        obj_peers: Vec::new(),
        shard_count: 4,
        uds_path: None,
      },
    );
    let r_dead = validate_node_roles(&c_dead, CompiledRoleMask::current(), &[]).expect("roles");
    Runtime::new().expect("rt 157b").block_on(Box::pin(async {
      let stop = Shutdown::new();
      let mesh = KvNodeMesh::new(1, 4);
      if let Some(dir) = c_dead.engine.shared.data_dir.as_deref() {
        let _ = mesh.plan_cache_budget_for_dir(dir);
      }
      let obj_store = boot_node_obj(&c_dead, r_dead, 0, &stop).await.expect("obj");
      let res = boot_node_kv_with_mesh(
        &c_dead,
        r_dead,
        NodeKvBootOpts {
          node_id: 21,
          core_idx: 0,
          obj: obj_store.0,
          mesh: Some(mesh),
        },
        &stop,
      )
      .await;
      let Err(err) = res else {
        panic!("unreachable seed must fail KV boot with server/transport error");
      };
      assert!(
        matches!(
          err,
          SrvError::Server(_) | SrvError::Hio(_) | SrvError::Io(_)
        ),
        "unreachable seed must fail KV boot with server/transport error, got {err:?}"
      );
      stop.trigger();
      for h in obj_store.1 {
        let _ = h.await;
      }
    }));
    let rebind = UdpSocket::bind(peer_offset(p_release, 0));
    assert!(
      rebind.is_ok(),
      "bound KV RPC port must be released after failed boot: {:?}",
      rebind.err()
    );

    drop(sw1_tx);
    hw1.join().unwrap().unwrap();
    for d in [dw1, dd_fail, dd_bad] {
      let _ = fs::remove_dir_all(d);
    }
  }
}
