use core::{array::from_fn, time::Duration};
use std::{
  collections::{BTreeMap, BTreeSet},
  fs,
  net::SocketAddr,
  thread::sleep as std_sleep,
};

use anydb_kv_rpc::{KvGetReq, KvGetResp, M_GET, SVC_KV};
use anydb_net::Shutdown;
use anydb_spi_kv::{KvStore, WriteCond, WriteItem, WriteOp};
use anydb_spi_type::NodeId;
use anydb_srv::{
  role::{
    CompiledRoleMask,
    NodeRole::{self, Consensus, Kv, Obj},
    validate_node_roles,
  },
  server::{
    node_kv::boot_node_kv,
    node_topo::{M_SHARD_ACQUIRE, M_SHARD_DRAIN, ShardCtrlReq, ShardDrainReq},
    run_generic_topology_until_unpinned as run_topo,
  },
};
use hio::{Runtime, time::sleep};
use hio_chan::mpmc;
use hio_rpc::{CallOpts, RpcErr};

use crate::common::{
  DataNodeSpec, NodeRoleSpec, TestCluster, collect_startup_claims, compact_cfg, data_cfg,
  data_spec, discover_shard_keys, free_peer_block, handoff_shard, http_post_json, http_req,
  kv_get_direct, lease_owner_view, peer_offset, rpc_connect_block, send_uds_init, shard_ctrl_rpc,
  shard_ctrl_rpc_live, spawn_8m, spawn_node, try_shard_ctrl_rpc, unique_dir,
  wait_data_node_rejoined, wait_data_nodes_active, wait_healthz, wait_http_200, witness_cfg,
  write_shard_values,
};

#[test]
fn if146_if147_consistent_sharding_and_witness_reconfig_zero_migration() {
  {
    let [dw1, dw2, dw3, dw4] = from_fn(|i| unique_dir(&format!("146_w{}", i + 1)));
    let dd1 = unique_dir("146_d10");
    let dd2 = unique_dir("146_d11");
    let dc = unique_dir("146_cli");
    let [pw1, pw2, pw3, pw4] = from_fn(|_| free_peer_block());
    let (pd1, pd2) = (free_peer_block(), free_peer_block());
    let [w1, w2, w3, w4] = [pw1, pw2, pw3, pw4].map(|p| peer_offset(p, 2));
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
    let hw1 = spawn_8m(move || run_topo(cw1, sw1_rx));
    let hw2 = spawn_8m(move || run_topo(cw2, sw2_rx));
    let hw3 = spawn_8m(move || run_topo(cw3, sw3_rx));
    let hw4 = spawn_8m(move || run_topo(cw4, sw4_rx));
    let w_tok = [
      send_uds_init(&dw1.join("admin.sock")),
      send_uds_init(&dw2.join("admin.sock")),
      send_uds_init(&dw3.join("admin.sock")),
      send_uds_init(&dw4.join("admin.sock")),
    ];
    for (a, tok) in [aw1, aw2, aw3, aw4].into_iter().zip(&w_tok) {
      let _ = wait_http_200(a, "/api/v1/witness/status", tok);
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
    let hd1 = spawn_8m(move || run_topo(cd1, sd1_rx));
    let hd2 = spawn_8m(move || run_topo(cd2, sd2_rx));

    // Wait until both DATA nodes 10 and 11 have announced readiness to witness w1, then warm all 16 shards via routed gets.
    for _ in 0..100 {
      let chk_dir = unique_dir("146_chk");
      let chk_cfg = compact_cfg(&chk_dir, vec![w1], vec![peer_offset(pd1, 1)]);
      let chk_roles =
        validate_node_roles(&chk_cfg, CompiledRoleMask::current(), &[]).expect("chk roles");
      let ready = Runtime::new()
        .expect("rt 146 chk")
        .block_on(Box::pin(async {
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
        }));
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
    let shard_owners = Runtime::new().expect("rt 146").block_on(Box::pin(async {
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
    }));

    let _ = send_uds_init(&uds1);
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
    let shard_owners = Runtime::new().expect("rt 146 rw").block_on(Box::pin(async {
        let keys_by_shard = shard_owners;
        let stop = Shutdown::new();
        let (kv_opt, hs) = boot_node_kv(&rw_cfg, rw_roles, 95, 0, None, &stop)
          .await
          .expect("rw kv");
        let kv = kv_opt.expect("kv");

        let mut owners_before: BTreeMap<u64, NodeId> = BTreeMap::new();
        let mut epochs_before: BTreeMap<u64, u64> = BTreeMap::new();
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
                epochs_before.insert(sid, f[0].epoch.0);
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
          &w_tok[0],
        );
        assert!(add_resp.starts_with("HTTP/1.1 200"), "{add_resp}");
        let reconf_resp = http_post_json(
          aw1,
          "/api/v1/witness/begin-reconfig",
          &format!("{{\"voters\":[1,2,4],\"candidates\":[{{\"node_id\":4,\"addr\":\"{w4}\"}}]}}"),
          &w_tok[0],
        );
        assert!(reconf_resp.starts_with("HTTP/1.1 200"), "{reconf_resp}");
        let mut reconf_status = String::new();
        for _ in 0..300 {
          let mut settled = true;
          for adm in [aw1, aw2, aw4] {
            let tok = if adm == aw1 {
              &w_tok[0]
            } else if adm == aw2 {
              &w_tok[1]
            } else {
              &w_tok[3]
            };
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
        (owners_before, epochs_before, keys_by_shard)
      }));

    // IF158 fenced drain + IF146 replay rejection & restarted old node must not reclaim drained shard.
    let (owners_before, epochs_before, keys_by_shard) = shard_owners;
    let (&drain_sid, _) = owners_before
      .iter()
      .find(|&(_, &o)| o == NodeId(11))
      .expect("node 11 owns shard");
    let drain_epoch = epochs_before[&drain_sid];
    let k_drain = &keys_by_shard[&drain_sid];
    let drain_req = |owner: u64, epoch: u64| ShardDrainReq {
      shard_id: drain_sid,
      expected_owner: owner,
      expected_epoch: epoch,
    };
    // Stale epoch, wrong owner, zero fields, and missing fields must never revoke the grant.
    assert!(!shard_ctrl_rpc(pd2, M_SHARD_DRAIN, &drain_req(11, drain_epoch + 1)).ok);
    assert!(!shard_ctrl_rpc(pd2, M_SHARD_DRAIN, &drain_req(10, drain_epoch)).ok);
    for req in [drain_req(0, drain_epoch), drain_req(11, 0)] {
      assert!(matches!(
        try_shard_ctrl_rpc(pd2, M_SHARD_DRAIN, &req),
        Err(RpcErr::Status { .. })
      ));
    }
    assert!(matches!(
      try_shard_ctrl_rpc(
        pd2,
        M_SHARD_DRAIN,
        &ShardCtrlReq {
          shard_id: drain_sid
        }
      ),
      Err(RpcErr::Status { .. })
    ));
    let ok_drain = shard_ctrl_rpc(pd2, M_SHARD_DRAIN, &drain_req(11, drain_epoch));
    assert!(
      ok_drain.ok && ok_drain.epoch == drain_epoch,
      "valid fenced drain must succeed once: {ok_drain:?}"
    );
    assert!(!shard_ctrl_rpc(pd2, M_SHARD_DRAIN, &drain_req(11, drain_epoch)).ok);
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
    let hd2b = spawn_8m(move || run_topo(cd2_restart, sd2b_rx));
    wait_healthz(ad2);
    std_sleep(Duration::from_millis(300));

    let dc2 = unique_dir("146_cli2");
    let cli2_cfg = compact_cfg(&dc2, vec![pd1, pd2], vec![peer_offset(pd1, 1)]);
    let cli2_roles =
      validate_node_roles(&cli2_cfg, CompiledRoleMask::current(), &[]).expect("cli2");
    Runtime::new().expect("rt verify").block_on(Box::pin(async {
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
      // Replaying the pre-exit drain on the rejoined node or the new owner must not revoke the grant.
      for (addr, req) in [
        (pd2, drain_req(11, drain_epoch)),
        (pd1, drain_req(10, ok_acq.epoch - 1)),
      ] {
        assert!(!shard_ctrl_rpc_live(addr, M_SHARD_DRAIN, &req).await.ok);
      }
      stop.trigger();
      for h in hs {
        let _ = h.await;
      }
    }));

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
  }
}

const SC8: u32 = 8;

/// Warms all eight unassigned shards on demand, then collects the claimed owners.
fn warm_claims(
  seed_w: SocketAddr,
  kv_seeds: Vec<SocketAddr>,
  obj_peers: Vec<SocketAddr>,
) -> BTreeMap<u64, u64> {
  let (_, startup_snap) = wait_data_nodes_active(seed_w, &[1, 2]);
  assert!(
    startup_snap.shard_override_li.is_empty(),
    "startup candidates must not derive from voting membership: {:?}",
    startup_snap.shard_override_li
  );
  let dir = unique_dir("146a_warm");
  let cfg = compact_cfg(&dir, kv_seeds, obj_peers);
  let roles = validate_node_roles(&cfg, CompiledRoleMask::current(), &[]).expect("warm roles");
  Runtime::new().expect("rt warm").block_on(Box::pin(async {
    let stop = Shutdown::new();
    let (kv_opt, hs) = boot_node_kv(&cfg, roles, 99, 0, None, &stop)
      .await
      .expect("warm kv");
    let kv = kv_opt.expect("kv");
    let _ = discover_shard_keys(&kv, "if146a-probe", SC8.into()).await;
    stop.trigger();
    for h in hs {
      let _ = h.await;
    }
  }));
  let _ = fs::remove_dir_all(&dir);
  for _ in 0..200 {
    let (sc, snap) = wait_data_nodes_active(seed_w, &[1, 2]);
    if snap.shard_override_li.len() == SC8 as usize {
      return collect_startup_claims(seed_w, &snap, sc);
    }
    std_sleep(Duration::from_millis(50));
  }
  panic!("unassigned shards were not claimed on demand");
}

fn roles_spec(roles: Vec<NodeRole>, learner: bool, init: Option<Vec<u64>>) -> NodeRoleSpec {
  NodeRoleSpec {
    roles,
    learner,
    init_shards: init,
  }
}

#[test]
fn if146_startup_claims_independent_of_voting_and_converge_without_init_list() {
  {
    let claims_1w = {
      let mut cl = TestCluster::new();
      let [pw, p1, p2] = from_fn(|_| free_peer_block());
      let w = peer_offset(pw, 2);
      cl.add_witness(101, "146a_w1", pw, vec![(101, w)], false, SC8);
      let s1 = data_spec(vec![(101, w)], vec![w], vec![], SC8);
      cl.add_data("146a_d1", 1, p1, s1);
      let s2 = data_spec(vec![(101, w)], vec![w, p1], vec![peer_offset(p1, 1)], SC8);
      cl.add_data("146a_d2", 2, p2, s2);
      let claims = warm_claims(w, vec![p1, p2], vec![peer_offset(p1, 1)]);
      cl.shutdown();
      claims
    };
    {
      let mut cl = TestCluster::new();
      let [pw1, pw2, pw3, p1, p2] = from_fn(|_| free_peer_block());
      let [w1, w2, w3] = [pw1, pw2, pw3].map(|p| peer_offset(p, 2));
      let wp = vec![(101, w1), (102, w2), (103, w3)];
      for (id, base) in [(101, pw1), (102, pw2), (103, pw3)] {
        cl.add_witness(id, "146a_w2", base, wp.clone(), false, SC8);
      }
      let d1s = data_spec(wp.clone(), vec![w1, w2], vec![], SC8);
      cl.add_data("146a_d1b", 1, p1, d1s);
      let d2s = data_spec(wp.clone(), vec![w1, p1], vec![peer_offset(p1, 1)], SC8);
      cl.add_data("146a_d2b", 2, p2, d2s);
      let claims_3w = warm_claims(w1, vec![p1, p2], vec![peer_offset(p1, 1)]);
      assert_eq!(claims_3w, claims_1w, "pure witness count changed claims");
      cl.shutdown();
    }
    {
      let coloc = roles_spec(vec![Obj, Kv, Consensus], false, None);
      for (with_third, reverse) in [(false, false), (true, false), (false, true)] {
        let mut cl = TestCluster::new();
        let [p1, p2, p3] = from_fn(|_| free_peer_block());
        let (w1, w2, w3) = (peer_offset(p1, 2), peer_offset(p2, 2), peer_offset(p3, 2));
        let mut peers = vec![(1, w1), (2, w2)];
        if with_third {
          peers.push((3, w3));
          cl.add_witness(3, "146a_co3_w3", p3, peers.clone(), false, SC8);
        }
        if reverse {
          peers.reverse();
        }
        let mk = || data_spec(peers.clone(), vec![], vec![], SC8);
        cl.add_roles("146a_co_d1", &coloc, 1, p1, mk());
        cl.add_roles("146a_co_d2", &coloc, 2, p2, mk());
        let claims = warm_claims(w1, vec![p1, p2], vec![peer_offset(p1, 1)]);
        assert_eq!(
          claims, claims_1w,
          "co-located third={with_third} reverse={reverse} changed claims"
        );
        cl.shutdown();
      }
    }
    {
      let mut cl = TestCluster::new();
      let [p1, p2, p3, p4] = from_fn(|_| free_peer_block());
      let (w2, w3, w4) = (peer_offset(p2, 2), peer_offset(p3, 2), peer_offset(p4, 2));
      let peers = vec![(2, w2), (3, w3), (4, w4)];
      let learner = roles_spec(vec![Kv, Consensus], true, None);
      let voter = roles_spec(vec![Obj, Kv, Consensus], false, None);
      cl.add_witness(3, "146a_lw3", p3, peers.clone(), false, SC8);
      cl.add_witness(4, "146a_lw4", p4, peers.clone(), false, SC8);
      let ps = || data_spec(peers.clone(), vec![], vec![], SC8);
      let p1s = data_spec(peers.clone(), vec![], vec![peer_offset(p2, 1)], SC8);
      let l2_adm = cl.add_roles("146a_l2", &voter, 2, p2, ps());
      wait_healthz(l2_adm);
      cl.add_roles("146a_l1", &learner, 1, p1, p1s);
      let claims = warm_claims(w2, vec![p1, p2], vec![peer_offset(p2, 1)]);
      assert_eq!(
        claims, claims_1w,
        "learner co-located layout changed claims"
      );
      let dc = unique_dir("146a_cli");
      let cli_cfg = compact_cfg(&dc, vec![p1, p2], vec![peer_offset(p2, 1)]);
      let roles = validate_node_roles(&cli_cfg, CompiledRoleMask::current(), &[]).expect("roles");
      Runtime::new().expect("rt 146a").block_on(Box::pin(async {
        let stop = Shutdown::new();
        let (kv_opt, hs) = boot_node_kv(&cli_cfg, roles, 99, 0, None, &stop)
          .await
          .expect("cli kv");
        let kv = kv_opt.expect("kv");
        let keys = discover_shard_keys(&kv, "if146a-probe", SC8.into()).await;
        let mut owners = BTreeMap::new();
        for (&sid, k) in &keys {
          owners.insert(sid, kv.shard_fence(k).expect("fence").owner.0);
        }
        write_shard_values(&kv, &keys).await;
        for (&sid, k) in &keys {
          let holder = owners[&sid];
          let peer_non_holder = if holder == 1 { p2 } else { p1 };
          assert!(matches!(
            kv_get_direct(peer_non_holder, sid, k.to_vec()).await,
            Err(RpcErr::Status { .. })
          ));
          assert_eq!(
            lease_owner_view(w2, sid).await.and_then(|v| v.owner),
            Some(holder)
          );
          assert_eq!(
            kv.get(k, None, None).await.expect("read all 8"),
            Some(format!("val-{sid}").into_bytes())
          );
        }
        let (&sid0, k0) = keys.iter().next().expect("shard key");
        let owner0 = owners[&sid0];
        let before = lease_owner_view(w2, sid0).await.expect("view before");
        assert_eq!(before.owner, Some(owner0));
        let (owner_base, target_base, target_id) = if owner0 == 1 {
          (p1, p2, 2_u64)
        } else {
          (p2, p1, 1_u64)
        };
        handoff_shard(owner_base, owner0, before.epoch, target_base, sid0).await;
        assert!(matches!(
          kv_get_direct(owner_base, sid0, k0.to_vec()).await,
          Err(RpcErr::Status { .. })
        ));
        let mut converged = false;
        for _ in 0..80 {
          let _ = kv.get(k0, None, None).await;
          if let Ok(f) = kv.shard_fence(k0)
            && f.owner == NodeId(target_id)
          {
            converged = true;
            break;
          }
          sleep(Duration::from_millis(100)).await;
        }
        assert!(
          converged,
          "original client did not converge to owner {target_id}"
        );
        assert_eq!(
          kv.get(k0, None, None).await.expect("read after handoff"),
          Some(format!("val-{sid0}").into_bytes())
        );
        stop.trigger();
        for h in hs {
          let _ = h.await;
        }
      }));
      cl.shutdown();
      let _ = fs::remove_dir_all(dc);
    }
  }
}

#[test]
fn if146_restart_with_init_list_and_learner_never_reclaims_handoff() {
  {
    let expected: BTreeMap<u64, u64> = (0..8).map(|s| (s, 1 + u64::from(s >= 4))).collect();
    let (d1, d2) = (unique_dir("146b_l1"), unique_dir("146b_l2"));
    let [p1, p2] = from_fn(|_| free_peer_block());
    let w2 = peer_offset(p2, 2);
    let peers = vec![(2, w2)];
    let l1 = roles_spec(vec![Kv, Consensus], true, Some(vec![0, 1, 2, 3]));
    let v2 = roles_spec(vec![Obj, Kv, Consensus], false, Some(vec![4, 5, 6, 7]));
    let s1 = data_spec(peers.clone(), vec![], vec![peer_offset(p2, 1)], SC8);
    let s2 = data_spec(peers.clone(), vec![], vec![], SC8);
    let cfg1 = l1.build(1, &d1, p1, s1);
    let cfg1_restart = cfg1.clone();
    let cfg2 = v2.build(2, &d2, p2, s2);
    let adm2 = cfg2.admin_listen;
    let n2 = spawn_node(cfg2);
    wait_healthz(adm2);
    let n1 = spawn_node(cfg1);
    let (sc, snap) = wait_data_nodes_active(w2, &[1, 2]);
    let claims_learner = collect_startup_claims(w2, &snap, sc);
    assert_eq!(
      claims_learner, expected,
      "learner startup claims must follow init_shard_li"
    );
    let old_inc = snap
      .member_li
      .iter()
      .find(|m| m.id == NodeId(1))
      .map_or(0, |m| m.incarnation);
    {
      let mut vc = TestCluster::new();
      let [q1, q2] = from_fn(|_| free_peer_block());
      let (x1, x2) = (peer_offset(q1, 2), peer_offset(q2, 2));
      let voters = vec![(1, x1), (2, x2)];
      let v1 = roles_spec(vec![Obj, Kv, Consensus], false, Some(vec![0, 1, 2, 3]));
      let vn2 = roles_spec(vec![Obj, Kv, Consensus], false, Some(vec![4, 5, 6, 7]));
      let vs2 = data_spec(voters.clone(), vec![], vec![], SC8);
      let vs1 = data_spec(voters.clone(), vec![], vec![], SC8);
      vc.add_roles("146b_v2", &vn2, 2, q2, vs2);
      vc.add_roles("146b_v1", &v1, 1, q1, vs1);
      let (vsc, vsnap) = wait_data_nodes_active(x1, &[1, 2]);
      let claims_voter = collect_startup_claims(x1, &vsnap, vsc);
      assert_eq!(
        claims_voter, claims_learner,
        "learner toggle changed claims"
      );
      vc.shutdown();
    }
    let dc = unique_dir("146b_cli");
    let cli_cfg = compact_cfg(&dc, vec![p1, p2], vec![peer_offset(p2, 1)]);
    let roles = validate_node_roles(&cli_cfg, CompiledRoleMask::current(), &[]).expect("roles");
    let (keys, ep0) = Runtime::new().expect("rt 146b").block_on(Box::pin(async {
      let stop = Shutdown::new();
      let (kv_opt, hs) = boot_node_kv(&cli_cfg, roles, 98, 0, None, &stop)
        .await
        .expect("cli kv");
      let kv = kv_opt.expect("kv");
      let keys = discover_shard_keys(&kv, "if146b-probe", SC8.into()).await;
      write_shard_values(&kv, &keys).await;
      let ep0 = kv
        .shard_fence(&keys[&0_u64])
        .expect("fence shard 0")
        .epoch
        .0;
      stop.trigger();
      for h in hs {
        let _ = h.await;
      }
      (keys, ep0)
    }));
    let drain = shard_ctrl_rpc(
      p1,
      M_SHARD_DRAIN,
      &ShardDrainReq {
        shard_id: 0,
        expected_owner: 1,
        expected_epoch: ep0,
      },
    );
    assert!(drain.ok, "drain shard 0 from node 1 failed: {drain:?}");
    let acq = shard_ctrl_rpc(p2, M_SHARD_ACQUIRE, &ShardCtrlReq { shard_id: 0 });
    assert!(
      acq.ok && acq.epoch > drain.epoch,
      "acquire shard 0 on node 2 failed: {acq:?}"
    );
    n1.shutdown();
    let n1b = spawn_node(cfg1_restart);
    let (rsc, rsnap) = wait_data_node_rejoined(w2, 1, old_inc);
    let claims_after = collect_startup_claims(w2, &rsnap, rsc);
    let mut want = expected.clone();
    want.insert(0, 2);
    assert_eq!(
      claims_after, want,
      "restarted learner must not reclaim handed-off shard 0"
    );
    assert_eq!(claims_after.get(&0), Some(&2));
    for sid in 1..4_u64 {
      assert_eq!(
        claims_after.get(&sid),
        Some(&1),
        "shard {sid} must stay on node 1"
      );
    }
    let dc2 = unique_dir("146b_cli2");
    let cli2_cfg = compact_cfg(&dc2, vec![p1, p2], vec![peer_offset(p2, 1)]);
    let roles2 = validate_node_roles(&cli2_cfg, CompiledRoleMask::current(), &[]).expect("roles");
    Runtime::new()
      .expect("rt 146b read")
      .block_on(Box::pin(async {
        let stop = Shutdown::new();
        let (kv_opt, hs) = boot_node_kv(&cli2_cfg, roles2, 97, 0, None, &stop)
          .await
          .expect("cli2 kv");
        let kv = kv_opt.expect("kv");
        for (&sid, k) in &keys {
          let mut got = None;
          for _ in 0..50 {
            if let Ok(Some(v)) = kv.get(k, None, None).await {
              got = Some(v);
              break;
            }
            sleep(Duration::from_millis(100)).await;
          }
          assert_eq!(got, Some(format!("val-{sid}").into_bytes()), "shard {sid}");
        }
        stop.trigger();
        for h in hs {
          let _ = h.await;
        }
      }));
    n1b.shutdown();
    n2.shutdown();
    for d in [d1, d2, dc, dc2] {
      let _ = fs::remove_dir_all(d);
    }
  }
}
