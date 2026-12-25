use core::time::Duration;
use std::{
  collections::{BTreeMap, BTreeSet},
  fs,
  thread::{Builder as ThreadBuilder, sleep as std_sleep},
};

use anydb_kv_rpc::{KvGetReq, KvGetResp, M_GET, SVC_KV};
use anydb_net::Shutdown;
use anydb_spi_kv::{KvStore, WriteCond, WriteItem, WriteOp};
use anydb_spi_type::NodeId;
use anydb_srv::{
  role::{CompiledRoleMask, validate_node_roles},
  server::{
    node_kv::boot_node_kv,
    node_topo::{M_SHARD_ACQUIRE, M_SHARD_DRAIN, ShardCtrlReq, ShardDrainReq},
    run_generic_topology_until_unpinned,
  },
};
use hio::time::sleep;
use hio_chan::mpmc;
use hio_rpc::{CallOpts, RpcErr};

use crate::common::{
  DataNodeSpec, admin_token, compact_cfg, data_cfg, free_peer_block, http_post_json, http_req,
  peer_offset, rpc_connect_block, send_uds_init, shard_ctrl_rpc, unique_dir, wait_healthz,
  wait_http_200, with_admin_token_env, witness_cfg,
};

#[test]
fn if146_if147_consistent_sharding_and_witness_reconfig_zero_migration() {
  with_admin_token_env(
    "sharding::if146_if147_consistent_sharding_and_witness_reconfig_zero_migration",
    || {
      let (dw1, dw2, dw3, dw4) = (
        unique_dir("146_w1"),
        unique_dir("146_w2"),
        unique_dir("146_w3"),
        unique_dir("146_w4"),
      );
      let (dd1, dd2, dc) = (
        unique_dir("146_d10"),
        unique_dir("146_d11"),
        unique_dir("146_cli"),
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
      let cw2 = witness_cfg(2, &dw2, pw2, w_peers.clone(), false, 16);
      let cw3 = witness_cfg(3, &dw3, pw3, w_peers.clone(), false, 16);
      let cw4 = witness_cfg(4, &dw4, pw4, w_peers.clone(), true, 16);
      let (aw1, aw2, aw3, aw4) = (
        cw1.admin_listen,
        cw2.admin_listen,
        cw3.admin_listen,
        cw4.admin_listen,
      );

      let ((sw1_tx, sw1_rx), (sw2_tx, sw2_rx), (sw3_tx, sw3_rx), (sw4_tx, sw4_rx)) = (
        mpmc::null_async(),
        mpmc::null_async(),
        mpmc::null_async(),
        mpmc::null_async(),
      );
      let hw1 = ThreadBuilder::new()
        .spawn(move || run_generic_topology_until_unpinned(cw1, sw1_rx))
        .unwrap();
      let hw2 = ThreadBuilder::new()
        .spawn(move || run_generic_topology_until_unpinned(cw2, sw2_rx))
        .unwrap();
      let hw3 = ThreadBuilder::new()
        .spawn(move || run_generic_topology_until_unpinned(cw3, sw3_rx))
        .unwrap();
      let hw4 = ThreadBuilder::new()
        .spawn(move || run_generic_topology_until_unpinned(cw4, sw4_rx))
        .unwrap();
      for a in [aw1, aw2, aw3, aw4] {
        let _ = wait_http_200(a, "/api/v1/witness/status");
      }

      let uds1 = unique_dir("146_uds").join("admin.sock");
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
      let cd2_restart = cd2.clone();
      let (ad1, ad2) = (cd1.admin_listen, cd2.admin_listen);
      let ((sd1_tx, sd1_rx), (sd2_tx, sd2_rx)) = (mpmc::null_async(), mpmc::null_async());
      let hd1 = ThreadBuilder::new()
        .spawn(move || run_generic_topology_until_unpinned(cd1, sd1_rx))
        .unwrap();
      let hd2 = ThreadBuilder::new()
        .spawn(move || run_generic_topology_until_unpinned(cd2, sd2_rx))
        .unwrap();

      // Wait until both DATA nodes 10 and 11 have announced readiness to witness w1, then warm all 16 shards via routed gets.
      for _ in 0..100 {
        let chk_dir = unique_dir("146_chk");
        let chk_cfg = compact_cfg(&chk_dir, vec![w1], vec![peer_offset(pd1, 1)]);
        let chk_roles =
          validate_node_roles(&chk_cfg, CompiledRoleMask::current(), &[]).expect("chk roles");
        let ready = hio::Runtime::new().expect("rt 146 chk").block_on(async {
          let stop = Shutdown::new();
          if let Ok((Some(kv), hs)) = boot_node_kv(&chk_cfg, chk_roles, 96, 0, None, &stop).await {
            let mut seen_nodes = BTreeSet::new();
            for i in 0..64_u32 {
              let k = format!("if146-ready-probe-{i}").into_bytes();
              if kv.get(&k, None, None).await.is_ok()
                && let Ok(f) = kv.shard_fence(&k)
              {
                seen_nodes.insert(f.owner);
              }
              if seen_nodes.len() >= 2 {
                break;
              }
            }
            stop.trigger();
            for h in hs {
              let _ = h.await;
            }
            seen_nodes.len() >= 2
          } else {
            false
          }
        });
        let _ = fs::remove_dir_all(&chk_dir);
        if ready {
          break;
        }
        std_sleep(Duration::from_millis(50));
      }

      let cli_cfg = compact_cfg(
        &dc,
        vec![pd1, pd2],
        vec![peer_offset(pd1, 1), peer_offset(pd2, 1)],
      );
      let cli_roles =
        validate_node_roles(&cli_cfg, CompiledRoleMask::current(), &[]).expect("cli roles");
      let shard_owners = hio::Runtime::new().expect("rt 146").block_on(async {
        let stop = Shutdown::new();
        let (kv_opt, hs) = boot_node_kv(&cli_cfg, cli_roles, 99, 0, None, &stop)
          .await
          .expect("cli kv");
        let kv = kv_opt.expect("kv");

        // Pick 16 representative keys covering all virtual shards 0..16 with zero NotHeld.
        let mut keys_by_shard: BTreeMap<u64, Vec<u8>> = BTreeMap::new();
        for i in 0..512_u32 {
          let k = format!("if146-shard-probe-{i}").into_bytes();
          let _ = kv
            .get(&k, None, None)
            .await
            .expect("IF146: routed get must succeed with 0 NotHeld");
          for _ in 0..20 {
            if let Ok(f) = kv.shard_fence(&k) {
              keys_by_shard.entry(f.shard.0).or_insert(k);
              break;
            }
            sleep(Duration::from_millis(20)).await;
          }
          if keys_by_shard.len() == 16 {
            break;
          }
        }
        assert_eq!(
          keys_by_shard.len(),
          16,
          "must find keys for all 16 virtual shards"
        );
        stop.trigger();
        for h in hs {
          let _ = h.await;
        }
        keys_by_shard
      });

      send_uds_init(&uds1);
      wait_healthz(ad1);
      wait_healthz(ad2);
      let dc_rw = unique_dir("146_cli_rw");
      let rw_cfg = compact_cfg(
        &dc_rw,
        vec![pd1, pd2],
        vec![peer_offset(pd1, 1), peer_offset(pd2, 1)],
      );
      let rw_roles =
        validate_node_roles(&rw_cfg, CompiledRoleMask::current(), &[]).expect("rw roles");
      let shard_owners = hio::Runtime::new().expect("rt 146 rw").block_on(async {
        let keys_by_shard = shard_owners;
        let stop = Shutdown::new();
        let (kv_opt, hs) = boot_node_kv(&rw_cfg, rw_roles, 95, 0, None, &stop)
          .await
          .expect("rw kv");
        let kv = kv_opt.expect("kv");

        let mut owners_before: BTreeMap<u64, NodeId> = BTreeMap::new();
        for (&sid, k) in &keys_by_shard {
          let mut last_err = None;
          for _ in 0..30 {
            let fence = match kv.shard_fence(k) {
              Ok(f) => f,
              Err(err) => {
                last_err = Some(err);
                let _ = kv.get(k, None, None).await;
                sleep(Duration::from_millis(100)).await;
                continue;
              }
            };
            let f = [fence];
            let val = format!("val-{sid}").into_bytes();
            match kv
              .write_batch(
                &f,
                &[WriteItem {
                  key: k.clone(),
                  op: WriteOp::Put(val.clone()),
                  cond: WriteCond::None,
                }],
                None,
              )
              .await
            {
              Ok(_) => {
                assert_eq!(kv.get(k, None, None).await.expect("get"), Some(val));
                owners_before.insert(sid, f[0].owner);
                last_err = None;
                break;
              }
              Err(err) => {
                last_err = Some(err);
                sleep(Duration::from_millis(100)).await;
              }
            }
          }
          assert!(last_err.is_none(), "shard {sid} write failed: {last_err:?}");
        }

        // Reconfigure witnesses from [1,2,3] -> [1,2,4]: DATA shard ownership must stay 100% identical.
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
        let mut reconf_status = String::new();
        for _ in 0..300 {
          let mut settled = true;
          for adm in [aw1, aw2, aw4] {
            let tok = admin_token();
            let Ok(s) = http_req(
              adm,
              &format!(
                "GET /api/v1/witness/status HTTP/1.1\r\nHost: {adm}\r\nAuthorization: Bearer {tok}\r\nConnection: close\r\n\r\n"
              ),
            ) else {
              settled = false;
              break;
            };
            if !s.contains("\"member_li\":[1,2,4]") {
              settled = false;
              break;
            }
            if adm == aw1 {
              reconf_status = s;
            }
          }
          if settled {
            break;
          }
          sleep(Duration::from_millis(50)).await;
        }
        assert!(
          reconf_status.contains("\"member_li\":[1,2,4]"),
          "witness reconfig must settle on [1,2,4] without DATA nodes: {reconf_status}"
        );

        for (&sid, k) in &keys_by_shard {
          let f = kv.shard_fence(k).expect("fence after witness reconfig");
          assert_eq!(
            owners_before.get(&sid),
            Some(&f.owner),
            "witness reconfig altered shard {sid} owner"
          );
          assert_eq!(
            kv.get(k, None, None).await.expect("get after reconfig"),
            Some(format!("val-{sid}").into_bytes())
          );
        }

        stop.trigger();
        for h in hs {
          let _ = h.await;
        }
        (owners_before, keys_by_shard)
      });

      // IF158 fenced drain + IF146 replay rejection & restarted old node must not reclaim drained shard.
      let (owners_before, keys_by_shard) = shard_owners;
      let (&drain_sid, _) = owners_before
        .iter()
        .find(|&(_, &o)| o == NodeId(11))
        .expect("node 11 owns shard");
      let k_drain = &keys_by_shard[&drain_sid];
      let stale_drain = shard_ctrl_rpc(
        pd2,
        M_SHARD_DRAIN,
        &ShardDrainReq {
          shard_id: drain_sid,
          expected_owner: Some(11),
          expected_epoch: Some(999_999),
        },
      );
      assert!(
        !stale_drain.ok,
        "drain with wrong expected_epoch must fail: {stale_drain:?}"
      );
      let wrong_owner = shard_ctrl_rpc(
        pd2,
        M_SHARD_DRAIN,
        &ShardDrainReq {
          shard_id: drain_sid,
          expected_owner: Some(10),
          expected_epoch: None,
        },
      );
      assert!(
        !wrong_owner.ok,
        "drain with wrong expected_owner must fail: {wrong_owner:?}"
      );
      let ok_drain = shard_ctrl_rpc(
        pd2,
        M_SHARD_DRAIN,
        &ShardDrainReq {
          shard_id: drain_sid,
          expected_owner: Some(11),
          expected_epoch: None,
        },
      );
      assert!(
        ok_drain.ok,
        "drain with matching owner must succeed: {ok_drain:?}"
      );
      let replay_req = KvGetReq {
        shard_id: drain_sid,
        epoch: Some(ok_drain.epoch),
        key: k_drain.clone(),
      };
      let replay_old = rpc_connect_block(pd2, |rpc| async move {
        rpc
          .unary_with_opts::<_, KvGetResp>(
            SVC_KV,
            M_GET,
            &replay_req,
            CallOpts::default().with_timeout(Duration::from_secs(3)),
          )
          .await
      });
      assert!(
        matches!(replay_old, Err(RpcErr::Status { .. })),
        "replay to drained old node must return RPC status error: {replay_old:?}"
      );
      let ok_acq = shard_ctrl_rpc(
        pd1,
        M_SHARD_ACQUIRE,
        &ShardCtrlReq {
          shard_id: drain_sid,
        },
      );
      assert!(
        ok_acq.ok && ok_acq.epoch > ok_drain.epoch,
        "acquire on target node must advance epoch: {ok_acq:?}"
      );

      // Restart old node 11 and ensure it does not steal back `drain_sid`.
      drop(sd2_tx);
      hd2.join().unwrap().unwrap();
      let (sd2b_tx, sd2b_rx) = mpmc::null_async();
      let hd2b = ThreadBuilder::new()
        .spawn(move || run_generic_topology_until_unpinned(cd2_restart, sd2b_rx))
        .unwrap();
      wait_healthz(ad2);
      std_sleep(Duration::from_millis(300));

      let dc2 = unique_dir("146_cli2");
      let cli2_cfg = compact_cfg(&dc2, vec![pd1, pd2], vec![peer_offset(pd1, 1)]);
      let cli2_roles =
        validate_node_roles(&cli2_cfg, CompiledRoleMask::current(), &[]).expect("cli2");
      hio::Runtime::new().expect("rt verify").block_on(async {
        let stop = Shutdown::new();
        let (kv_opt, hs) = boot_node_kv(&cli2_cfg, cli2_roles, 98, 0, None, &stop)
          .await
          .expect("cli2 kv");
        let kv = kv_opt.expect("kv");
        let f = kv.shard_fence(k_drain).expect("new owner fence");
        assert_eq!(
          f.owner,
          NodeId(10),
          "drained shard {drain_sid} must stay on node 10"
        );
        assert_eq!(
          kv.get(k_drain, None, None).await.expect("read moved shard"),
          Some(format!("val-{drain_sid}").into_bytes())
        );
        stop.trigger();
        for h in hs {
          let _ = h.await;
        }
      });

      drop(sd1_tx);
      drop(sd2b_tx);
      drop(sw1_tx);
      drop(sw2_tx);
      drop(sw3_tx);
      drop(sw4_tx);
      hd1.join().unwrap().unwrap();
      hd2b.join().unwrap().unwrap();
      hw1.join().unwrap().unwrap();
      hw2.join().unwrap().unwrap();
      hw3.join().unwrap().unwrap();
      hw4.join().unwrap().unwrap();
      for d in [dw1, dw2, dw3, dw4, dd1, dd2, dc, dc_rw, dc2] {
        let _ = fs::remove_dir_all(d);
      }
    },
  );
}
