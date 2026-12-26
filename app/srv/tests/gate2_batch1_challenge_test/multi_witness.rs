use core::time::Duration;
use std::{
  fs,
  thread::{Builder as ThreadBuilder, sleep as std_sleep},
  time::Instant,
};

use anydb_net::Shutdown;
use anydb_spi_kv::{KvStore, WriteCond, WriteItem, WriteOp};
use anydb_srv::{
  role::{CompiledRoleMask, validate_node_roles},
  server::{
    node_kv::boot_node_kv,
    node_topo::{
      M_SHARD_ACQUIRE, M_TOPO_SHARD_OP, SVC_TOPO, ShardCtrlReq, ShardCtrlResp, WireShardOpReq,
      WireSyncResp,
    },
    run_generic_topology_until_unpinned,
  },
};
use hio_chan::mpmc;
use hio_rpc::CallOpts;

use crate::common::{
  DataNodeSpec, admin_token, compact_cfg, data_cfg, free_peer_block, http_post_json, http_req,
  peer_offset, rpc_connect_block, send_uds_init, unique_dir, wait_http_200, wait_view_lease,
  with_admin_token_env, witness_cfg,
};

#[test]
fn gate2_multi_witness_joint_compact_64_slots_leader_restart_and_learner_catchup() {
  with_admin_token_env(
    "multi_witness::gate2_multi_witness_joint_compact_64_slots_leader_restart_and_learner_catchup",
    || {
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
      let cw3_restart = cw3.clone();
      let cw4 = witness_cfg(4, &dw4, pw4, w_peers.clone(), true, 16);
      let (aw1, aw2, aw3, aw4) = (
        cw1.admin_listen,
        cw2.admin_listen,
        cw3.admin_listen,
        cw4.admin_listen,
      );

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
        let st = wait_http_200(a, "/api/v1/witness/status");
        assert!(st.contains("\"member_li\":[1,2,3]"), "{st}");
      }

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
          witness_peers: w_peers,
          kv_seeds: vec![w1, pd1],
          obj_peers: vec![peer_offset(pd1, 1)],
          shard_count: 16,
          uds_path: None,
        },
      );
      let (ad1, ad2) = (cd1.admin_listen, cd2.admin_listen);
      let ((sd1_tx, sd1_rx), (sd2_tx, sd2_rx)) = (mpmc::null_async(), mpmc::null_async());
      let hd1 = ThreadBuilder::new()
        .spawn(move || run_generic_topology_until_unpinned(cd1, sd1_rx))
        .unwrap();
      send_uds_init(&uds1);
      wait_http_200(ad1, "/healthz");
      let hd2 = ThreadBuilder::new()
        .spawn(move || run_generic_topology_until_unpinned(cd2, sd2_rx))
        .unwrap();
      wait_http_200(ad2, "/healthz");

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

      // Push > 64 TAG_TOPO + TAG_LEASE slots total via M_TOPO_SHARD_OP and KV writes.
      rpc_connect_block(w1, |rpc| async move {
        for round in 1..=68_u64 {
          let req = WireShardOpReq {
            shard_id: 0,
            owner: 10,
            epoch: round + 100,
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
          assert!(
            matches!(resp, WireSyncResp::Snapshot { .. }),
            "topo shard op failed: {resp:?}"
          );
        }
      });

      // Kill witness 1 (primary leader/seed) after 64+ compacted slots; w2+w3 must still serve leases & KV.
      let cli_cfg = compact_cfg(&dc, vec![pd1, pd2], vec![peer_offset(pd1, 1)]);
      let cli_roles =
        validate_node_roles(&cli_cfg, CompiledRoleMask::current(), &[]).expect("cli roles");
      let target_sid = hio::Runtime::new().expect("rt w1").block_on(async {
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
      });

      let seq_before = rpc_connect_block(w2, |rpc| async move {
        wait_view_lease(&rpc, target_sid).await.seq
      });
      drop(sw1_tx);
      hw1.join().unwrap().unwrap();
      let deadline = Instant::now() + Duration::from_millis(8_000);
      let mut v_mid =
        rpc_connect_block(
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
        .spawn(move || run_generic_topology_until_unpinned(cw1b, sw1b_rx))
        .unwrap();
      let st_w1b = wait_http_200(aw1, "/api/v1/witness/status");
      assert!(st_w1b.contains("\"member_li\":[1,2,3]"), "{st_w1b}");
      let v_w1b = rpc_connect_block(
        w1,
        |rpc| async move { wait_view_lease(&rpc, target_sid).await },
      );
      assert_eq!(v_w1b.owner, v_mid.owner);
      assert_eq!(v_w1b.epoch, v_mid.epoch);

      // Add learner w4 and reconfigure [1,2,3] -> [1,2,4]: w4 must install joint snapshot (both lease & topo!).
      let (sw4_tx, sw4_rx) = mpmc::null_async();
      let hw4 = ThreadBuilder::new()
        .spawn(move || run_generic_topology_until_unpinned(cw4, sw4_rx))
        .unwrap();
      let _ = wait_http_200(aw4, "/api/v1/witness/status");
      let add_resp = http_post_json(
        aw1,
        "/api/v1/witness/add-candidate",
        &format!("{{\"node_id\":4,\"addr\":\"{w4}\"}}"),
      );
      assert!(add_resp.starts_with("HTTP/1.1 200"), "{add_resp}");
      let reconf_resp = http_post_json(
        aw1,
        "/api/v1/witness/begin-reconfig",
        &format!("{{\"voters\":[1,2,4],\"candidates\":[{{\"node_id\":4,\"addr\":\"{w4}\"}}]}}"),
      );
      assert!(reconf_resp.starts_with("HTTP/1.1 200"), "{reconf_resp}");

      let tok = admin_token();
      let mut reconf_done = false;
      for _ in 0..400 {
        if let Ok(s) = http_req(
          aw1,
          &format!(
            "GET /api/v1/witness/status HTTP/1.1\r\nHost: {aw1}\r\nAuthorization: Bearer {tok}\r\nConnection: close\r\n\r\n"
          ),
        ) && s.contains("\"member_li\":[1,2,4]")
        {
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
      let v_w4 = rpc_connect_block(
        w4,
        |rpc| async move { wait_view_lease(&rpc, target_sid).await },
      );
      assert_eq!(v_w4.owner, v_mid.owner);
      assert_eq!(v_w4.epoch, v_mid.epoch);

      // Full witness restart of [w1, w2, w3]: restart w1, w2 & w3!
      drop(sw1b_tx);
      drop(sw2_tx);
      drop(sw4_tx);
      hw1b.join().unwrap().unwrap();
      hw2.join().unwrap().unwrap();
      hw4.join().unwrap().unwrap();

      let ((sw1c_tx, sw1c_rx), (sw2c_tx, sw2c_rx), (sw3c_tx, sw3c_rx)) =
        (mpmc::null_async(), mpmc::null_async(), mpmc::null_async());
      let hw1c = ThreadBuilder::new()
        .spawn(move || run_generic_topology_until_unpinned(cw1_restart, sw1c_rx))
        .unwrap();
      let hw2c = ThreadBuilder::new()
        .spawn(move || run_generic_topology_until_unpinned(cw2_restart, sw2c_rx))
        .unwrap();
      let hw3c = ThreadBuilder::new()
        .spawn(move || run_generic_topology_until_unpinned(cw3_restart, sw3c_rx))
        .unwrap();
      for a in [aw1, aw2] {
        let _ = wait_http_200(a, "/api/v1/witness/status");
      }
      let v_after_restart =
        rpc_connect_block(
          w1,
          |rpc| async move { wait_view_lease(&rpc, target_sid).await },
        );
      assert_eq!(v_after_restart.owner, v_mid.owner);
      assert_eq!(v_after_restart.epoch, v_mid.epoch);

      drop(sd1_tx);
      drop(sd2_tx);
      drop(sw1c_tx);
      drop(sw2c_tx);
      drop(sw3c_tx);
      hd1.join().unwrap().unwrap();
      hd2.join().unwrap().unwrap();
      hw1c.join().unwrap().unwrap();
      hw2c.join().unwrap().unwrap();
      hw3c.join().unwrap().unwrap();
      for d in [dw1, dw2, dw3, dw4, dd1, dd2, dc] {
        let _ = fs::remove_dir_all(d);
      }
    },
  );
}
