use core::{
  cell::{Cell, RefCell},
  time::Duration,
};
use std::{
  collections::BTreeMap,
  fs, mem,
  net::{IpAddr, Ipv4Addr, SocketAddr},
  rc::Rc,
  thread::{Builder as ThreadBuilder, sleep as std_sleep},
  time::Instant,
};

use anydb_cluster_route::ClusterRouter;
use anydb_cluster_topo::{
  OverrideReason, OwnerOverride, TopoSnapshot, TopoView, single_endpoint_set, to_wire_endpoint_li,
  to_wire_locality,
};
use anydb_kv_rpc::{KvGetReq, KvGetResp, KvRpcClient, M_GET, SVC_KV};
use anydb_kv_shard::lease_rpc::{
  LeaseRpcResp, LeaseViewReq, M_LEASE_VIEW, SVC_LEASE, WireLeaseView,
};
use anydb_net::Shutdown;
use anydb_spi_cluster::{MemberState, NodeRoleMask};
use anydb_spi_kv::{KvErr, KvStore, ShardFence, WriteCond, WriteItem, WriteOp};
use anydb_spi_type::{DeadlineMs, Epoch, Locality, NetClass, NodeId, PlaneMask, ShardId};
use anydb_srv::{
  role::NodeRole,
  server::{
    kv_adapter::{NodeKvBackend, NodeLocalKv, RemoteKvStore},
    node_topo::{
      M_SHARD_DRAIN, M_TOPO_ANNOUNCE, M_TOPO_HEARTBEAT, M_TOPO_LIFECYCLE, M_TOPO_SNAPSHOT,
      SVC_TOPO, ShardCtrlResp, ShardDrainReq, TopoSyncArgs, WireAnnounceReq, WireHeartbeatReject,
      WireHeartbeatReq, WireHeartbeatResp, WireLifecycleReq, WireShardGrant, WireSnapReq,
      WireSyncResp, build_remote_kv_client, spawn_topo_sync_loops,
    },
    run_generic_topology_until_unpinned,
  },
};
use hio::{Runtime, current_net_core, spawn_local, time::sleep};
use hio_chan::mpmc;
use hio_quic_plain::{DcidRoute, PlainCfg, PlainEndpoint};
use hio_rpc::{CallOpts, RpcClient, RpcErr};

use crate::common::{
  RoleCfgOpts, assert_confirmed_no_duplicate, assert_witness_members_unchanged, free_peer_block,
  http_req, peer_off, reconcile_uncertain_writes, role_cfg, send_uds_init_single, unique_dir,
  wait_healthz_status, wait_shard_fence_retry,
};

#[test]
fn if37_c_three_kv_nodes_heartbeat_timeout_and_isolation() {
  {
    let (dw1, dw2, dw3, d9, d10, d11, d12, uds_dir) = (
      unique_dir("37cw1"),
      unique_dir("37cw2"),
      unique_dir("37cw3"),
      unique_dir("37co9"),
      unique_dir("37cd10"),
      unique_dir("37cd11"),
      unique_dir("37cd12"),
      unique_dir("37cuds"),
    );
    let (pw1, pw2, pw3, p9, p10, p11, p12) = (
      free_peer_block(),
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
    let c12 = role_cfg(RoleCfgOpts {
      id: 12,
      dir: &d12,
      pb: p12,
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
    let (aw_li, a9, a10, a11, a12) = (
      [cw1.admin_listen, cw2.admin_listen, cw3.admin_listen],
      c9.admin_listen,
      c10.admin_listen,
      c11.admin_listen,
      c12.admin_listen,
    );

    let (
      (sw1_tx, sw1_rx),
      (sw2_tx, sw2_rx),
      (sw3_tx, sw3_rx),
      (s9_tx, s9_rx),
      (s10_tx, s10_rx),
      (s11_tx, s11_rx),
      (s12_tx, s12_rx),
    ) = (
      mpmc::null_async(),
      mpmc::null_async(),
      mpmc::null_async(),
      mpmc::null_async(),
      mpmc::null_async(),
      mpmc::null_async(),
      mpmc::null_async(),
    );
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
    let aw_tok = [
      (aw_li[0], send_uds_init_single(&dw1.join("admin.sock"))),
      (aw_li[1], send_uds_init_single(&dw2.join("admin.sock"))),
      (aw_li[2], send_uds_init_single(&dw3.join("admin.sock"))),
    ];
    for (a, tok) in &aw_tok {
      for _ in 0..240 {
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
      .spawn(move || run_generic_topology_until_unpinned(c9, s9_rx))
      .unwrap();
    assert!(
      wait_healthz_status(a9, "HTTP/1.1 200", 240),
      "obj node 9 ready"
    );
    let h10 = ThreadBuilder::new()
      .stack_size(8 * 1024 * 1024)
      .spawn(move || run_generic_topology_until_unpinned(c10, s10_rx))
      .unwrap();
    let h11 = ThreadBuilder::new()
      .stack_size(8 * 1024 * 1024)
      .spawn(move || run_generic_topology_until_unpinned(c11, s11_rx))
      .unwrap();
    let h12 = ThreadBuilder::new()
      .stack_size(8 * 1024 * 1024)
      .spawn(move || run_generic_topology_until_unpinned(c12, s12_rx))
      .unwrap();
    let _ = send_uds_init_single(&uds10);
    assert!(
      wait_healthz_status(a10, "HTTP/1.1 200", 240)
        && wait_healthz_status(a11, "HTTP/1.1 200", 240)
        && wait_healthz_status(a12, "HTTP/1.1 200", 240),
      "all 3 pure KV nodes ready"
    );
    assert_witness_members_unchanged(&aw_tok);

    struct Ready3 {
      target_sid: u64,
      old_inc_11: u64,
    }
    let (
      (ready_tx, ready_rx),
      (takeover_tx, takeover_rx),
      (rejoined_tx, rejoined_rx),
      (done_tx, done_rx),
    ) = (
      mpmc::one_async::<Ready3>(),
      mpmc::one_async::<(NodeId, u64)>(),
      mpmc::one_async::<()>(),
      mpmc::one_async::<()>(),
    );

    let cli_h = ThreadBuilder::new()
        .stack_size(8 * 1024 * 1024)
        .spawn(move || {
          Runtime::new().expect("rt if37c cli").block_on(Box::pin(async move {
      let stop = Shutdown::new();
      let (client, ep, tracked) = build_remote_kv_client(95, &[w1, w2, w3], 0).await.expect("build client");
      let sync_hs = spawn_topo_sync_loops(TopoSyncArgs { client: Rc::clone(&client), ep, self_node: NodeId(95), seed_addrs: vec![w1, w2, w3], tracked, local_topo: None }, &stop).expect("sync");
      let kv = NodeKvBackend::remote(RemoteKvStore::new(Rc::clone(&client)).expect("remote kv"));

      let (mut keys_by_shard, mut owners) = (BTreeMap::new(), BTreeMap::new());
      for i in 0..1024_u32 {
        let k = format!("if37c-probe-{i}").into_bytes();
        let _ = kv.get(&k, None, None).await;
        if let Ok(f) = kv.shard_fence(&k) {
          keys_by_shard.entry(f.shard.0).or_insert(k);
          owners.insert(f.shard.0, f.owner);
        }
        if keys_by_shard.len() == 8 { break; }
      }
      assert_eq!(keys_by_shard.len(), 8);
      let (&target_sid, _) = owners.iter().find(|&(_, &o)| o == NodeId(11)).expect("shard on 11");
      let (&survivor_sid, _) = owners.iter().find(|&(_, &o)| o == NodeId(10) || o == NodeId(12)).expect("shard on survivor");
      let k_target = keys_by_shard[&target_sid].clone();
      let old_epoch = kv.shard_fence(&k_target).expect("old fence").epoch.0;
      let snap0 = client.topo_snapshot();
      let old_inc_11 = snap0.member_li.iter().find(|m| m.id == NodeId(11)).expect("m11").incarnation;
      let inc_10_init = snap0.member_li.iter().find(|m| m.id == NodeId(10)).expect("m10").incarnation;
      let inc_12_init = snap0.member_li.iter().find(|m| m.id == NodeId(12)).expect("m12").incarnation;

      // Establish old connection to p11 BEFORE node 11 disconnects.
      let old_ep = PlainEndpoint::bind(current_net_core(), SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0), PlainCfg::new(DcidRoute::new(0, 21))).expect("old ep");
      let old_conn_11 = RpcClient::new(old_ep.connect(p11).await.expect("old conn 11"));
      let _: KvGetResp = old_conn_11.unary_with_opts(SVC_KV, M_GET, &KvGetReq { shard_id: target_sid, epoch: Some(old_epoch), key: k_target.clone() }, CallOpts::default().with_timeout(Duration::from_secs(2))).await.expect("old conn pre-kill");

      let (rw_stop, confirmed, uncertain, tk_tx) = (
        Rc::new(Cell::new(false)), Rc::new(RefCell::new(Vec::<(Vec<u8>, Vec<u8>)>::new())),
        Rc::new(RefCell::new(Vec::<(Vec<u8>, Vec<u8>)>::new())), Rc::new(RefCell::new(Some(takeover_tx))),
      );
      let spawn_writer = |sid: u64, tag: &'static str, watch_takeover: bool| {
        let (kv_w, rws, conf, unc, tk) = (kv.clone(), Rc::clone(&rw_stop), Rc::clone(&confirmed), Rc::clone(&uncertain), Rc::clone(&tk_tx));
        let static_router = ClusterRouter::new(NodeId(95), 8, TopoView::default()).unwrap();
        spawn_local(async move {
          let (mut seq, mut probe) = (0_u64, 0_u64);
          while !rws.get() {
            seq += 1;
            let k = loop { probe += 1; let cand = format!("if37c-{tag}-{seq}-{probe}").into_bytes(); if static_router.shard_for_key(&cand) == Ok(ShardId(sid)) { break cand; } };
            let v = format!("val-{tag}-{seq}").into_bytes();
            let fence = match kv_w.shard_fence(&k) {
              Ok(f) => f,
              Err(_) => { let _ = kv_w.get(&k, None, None).await; sleep(Duration::from_millis(50)).await; continue; }
            };
            match kv_w.write_batch(&[fence], &[WriteItem { key: k.clone(), op: WriteOp::Put(v.clone()), cond: WriteCond::IfAbsent }], None).await {
              Ok(_) => {
                if let Ok(Some(got)) = kv_w.get(&k, None, None).await { assert_eq!(got, v); }
                conf.borrow_mut().push((k, v));
                if watch_takeover && fence.owner != NodeId(11) && fence.epoch.0 > old_epoch && let Some(tx) = tk.borrow_mut().take() {
                  let _ = tx.try_send((fence.owner, fence.epoch.0));
                }
                sleep(Duration::from_millis(200)).await;
              }
              Err(_) => { unc.borrow_mut().push((k, v)); sleep(Duration::from_millis(200)).await; }
            }
          }
        })
      };
      let (wt, wo) = (spawn_writer(target_sid, "t", true), spawn_writer(survivor_sid, "s", false));
      while confirmed.borrow().len() < 8 { sleep(Duration::from_millis(20)).await; }
      let _ = ready_tx.try_send(Ready3 { target_sid, old_inc_11 });

      let _ = rejoined_rx.recv().await;
      let mut new_inc_11 = 0_u64;
      for _ in 0..160 {
        let s = client.topo_snapshot();
        if let Some(m) = s.member_li.iter().find(|m| m.id == NodeId(11)) && m.incarnation > old_inc_11 && m.state == MemberState::Active && client.has_peer(NodeId(11)) {
          new_inc_11 = m.incarnation;
          break;
        }
        sleep(Duration::from_millis(50)).await;
      }
      assert!(new_inc_11 > old_inc_11, "node 11 must rejoin with higher incarnation");
      sleep(Duration::from_millis(200)).await;
      rw_stop.set(true);
      wt.await.expect("writer target panicked");
      wo.await.expect("writer survivor panicked");

      // Surviving KV nodes 10 and 12 never restarted.
      let cur_snap = client.topo_snapshot();
      let m10 = cur_snap.member_li.iter().find(|m| m.id == NodeId(10)).expect("m10");
      let m12 = cur_snap.member_li.iter().find(|m| m.id == NodeId(12)).expect("m12");
      assert_eq!((m10.incarnation, m10.state), (inc_10_init, MemberState::Active));
      assert_eq!((m12.incarnation, m12.state), (inc_12_init, MemberState::Active));

      // Delayed old-incarnation heartbeat, announce, and MarkDown lifecycle must all be rejected by witness.
      let w_ep = PlainEndpoint::bind(current_net_core(), SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0), PlainCfg::new(DcidRoute::new(0, 22))).expect("w ep");
      let w_rpc = RpcClient::new(w_ep.connect(w1).await.expect("conn w1"));
      let hb_resp: WireHeartbeatResp = w_rpc
        .unary_with_opts(
          SVC_TOPO,
          M_TOPO_HEARTBEAT,
          &WireHeartbeatReq {
            node_id: 11,
            incarnation: old_inc_11,
          },
          CallOpts::default().with_timeout(Duration::from_secs(2)),
        )
        .await
        .expect("stale hb rpc");
      assert!(
        !hb_resp.ok && hb_resp.reason == WireHeartbeatReject::StaleOrDownMember,
        "stale heartbeat must be rejected: {hb_resp:?}"
      );

      let ep_wire = to_wire_endpoint_li(&single_endpoint_set(p11, NetClass::Private, PlaneMask::ALL).unwrap());
      let stale_ann = WireAnnounceReq {
        id: 11,
        incarnation: old_inc_11,
        locality: to_wire_locality(Locality::default()),
        endpoint_li: ep_wire,
        roles: NodeRoleMask::DATA.raw(),
        ready_roles: NodeRoleMask::DATA.raw(),
        active: true,
        grant_li: vec![WireShardGrant {
          shard_id: target_sid,
          owner: 11,
          epoch: old_epoch,
        }],
      };
      let ann_resp: WireSyncResp = w_rpc
        .unary_with_opts(
          SVC_TOPO,
          M_TOPO_ANNOUNCE,
          &stale_ann,
          CallOpts::default().with_timeout(Duration::from_secs(3)),
        )
        .await
        .expect("stale ann rpc");
      assert!(
        matches!(ann_resp, WireSyncResp::Err { ref message } if !message.is_empty()),
        "stale announce must be rejected: {ann_resp:?}"
      );
      // Isolate the stale incarnation from the revoked lease in the first request.
      let stale_member = WireAnnounceReq {
        grant_li: Vec::new(),
        ..stale_ann
      };
      let member_resp: WireSyncResp = w_rpc
        .unary_with_opts(
          SVC_TOPO,
          M_TOPO_ANNOUNCE,
          &stale_member,
          CallOpts::default().with_timeout(Duration::from_secs(3)),
        )
        .await
        .expect("stale member rpc");
      assert!(
        matches!(member_resp, WireSyncResp::Err { ref message } if message.contains("stale member incarnation")),
        "stale incarnation alone must reject the announcement: {member_resp:?}"
      );

      let stale_md_req = WireLifecycleReq::MarkDown {
        node_id: 11,
        incarnation: old_inc_11,
        now_ms: 1,
      };
      let md_resp: WireSyncResp = w_rpc
        .unary_with_opts(
          SVC_TOPO,
          M_TOPO_LIFECYCLE,
          &stale_md_req,
          CallOpts::default().with_timeout(Duration::from_secs(3)),
        )
        .await
        .expect("stale markdown rpc");
      assert!(
        matches!(md_resp, WireSyncResp::Err { ref message } if !message.is_empty()),
        "stale MarkDown lifecycle must be rejected: {md_resp:?}"
      );

      // Connection isolation on same NodeId(11) + same socket p11: old_conn_11 fails, new_conn_11 works.
      let old_conn_get = old_conn_11.unary_with_opts::<_, KvGetResp>(SVC_KV, M_GET, &KvGetReq { shard_id: target_sid, epoch: Some(old_epoch), key: k_target.clone() }, CallOpts::default().with_timeout(Duration::from_millis(800))).await;
      assert!(
        matches!(
          old_conn_get,
          Err(RpcErr::Closed | RpcErr::Draining | RpcErr::Transport(_) | RpcErr::Timeout)
        ),
        "old connection must fail after rejoin: {old_conn_get:?}"
      );
      let old_conn_topo = old_conn_11
        .unary_with_opts::<_, WireSyncResp>(
          SVC_TOPO,
          M_TOPO_SNAPSHOT,
          &WireSnapReq::default(),
          CallOpts::default().with_timeout(Duration::from_millis(800)),
        )
        .await;
      assert!(
        matches!(
          old_conn_topo,
          Err(RpcErr::Closed | RpcErr::Draining | RpcErr::Transport(_) | RpcErr::Timeout)
        ),
        "old topo connection must fail after rejoin: {old_conn_topo:?}"
      );

      let new_ep = PlainEndpoint::bind(current_net_core(), SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0), PlainCfg::new(DcidRoute::new(0, 23))).expect("new ep");
      let new_conn_11 = RpcClient::new(new_ep.connect(p11).await.expect("new conn 11"));
      let new_snap_resp: WireSyncResp = new_conn_11
        .unary_with_opts(
          SVC_TOPO,
          M_TOPO_SNAPSHOT,
          &WireSnapReq::default(),
          CallOpts::default().with_timeout(Duration::from_secs(2)),
        )
        .await
        .expect("new conn topo works");
      assert!(
        matches!(new_snap_resp, WireSyncResp::Snapshot { .. }),
        "expected snapshot, got {new_snap_resp:?}"
      );

      // Stale writes strictly return NotOwner or StaleEpoch.
      let cur_fence = wait_shard_fence_retry(&kv, &k_target).await.expect("cur fence");
      assert!(cur_fence.owner != NodeId(11) && cur_fence.epoch.0 > old_epoch, "unexpected owner/epoch: {cur_fence:?}");
      let r_not_owner = kv.write_batch(&[ShardFence::new(ShardId(target_sid), NodeId(11), Epoch::new(old_epoch))], &[WriteItem { key: k_target.clone(), op: WriteOp::Put(b"stale1".to_vec()), cond: WriteCond::None }], None).await;
      assert!(matches!(r_not_owner, Err(KvErr::NotOwner { expected, actual: NodeId(11) }) if expected == cur_fence.owner), "expected NotOwner, got {r_not_owner:?}");
      let r_stale_ep = kv.write_batch(&[ShardFence::new(ShardId(target_sid), cur_fence.owner, Epoch::new(old_epoch))], &[WriteItem { key: k_target.clone(), op: WriteOp::Put(b"stale2".to_vec()), cond: WriteCond::None }], None).await;
      assert!(matches!(r_stale_ep, Err(KvErr::StaleEpoch { expected, actual }) if expected == cur_fence.epoch && actual.0 == old_epoch), "expected StaleEpoch, got {r_stale_ep:?}");

      // The reachable surviving owner must reject the pre-failover epoch on its own link.
      let survivor_peer = if cur_fence.owner == NodeId(10) { p10 } else { p12 };
      let survivor_inc = cur_snap.member_li.iter().find(|m| m.id == cur_fence.owner).expect("survivor member").incarnation;
      let surv_ep = PlainEndpoint::bind(current_net_core(), SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0), PlainCfg::new(DcidRoute::new(0, 26))).expect("survivor ep");
      let mut surv_tv = TopoView::default();
      let _ = surv_tv.join_member(cur_fence.owner, survivor_inc, single_endpoint_set(survivor_peer, NetClass::Private, PlaneMask::ALL).unwrap(), NodeRoleMask::DATA, DeadlineMs(1));
      let _ = surv_tv.activate_member(cur_fence.owner, survivor_inc, NodeRoleMask::DATA, DeadlineMs(2));
      let sv_surv = surv_tv.ver();
      let _ = surv_tv.set_shard_override_at_ver(ShardId(target_sid), OwnerOverride { owner: cur_fence.owner, epoch: Epoch::new(old_epoch), expire_ms: None, reason: OverrideReason::Failover }, sv_surv);
      let surv_cli = Rc::new(KvRpcClient::new(ClusterRouter::new(NodeId(93), 8, surv_tv).unwrap(), NodeLocalKv::default(), Duration::from_secs(3), 1));
      let _ = surv_cli.add_peer(cur_fence.owner, RpcClient::new(surv_ep.connect(survivor_peer).await.expect("conn survivor")));
      let surv_kv = NodeKvBackend::remote(RemoteKvStore::new(surv_cli).unwrap());
      let stale_f_surv = ShardFence::new(ShardId(target_sid), cur_fence.owner, Epoch::new(old_epoch));
      let r_surv_stale = surv_kv.write_batch(&[stale_f_surv], &[WriteItem { key: k_target.clone(), op: WriteOp::Put(b"stale3".to_vec()), cond: WriteCond::None }], None).await;
      assert!(matches!(r_surv_stale, Err(KvErr::StaleEpoch { expected, actual }) if expected == cur_fence.epoch && actual.0 == old_epoch), "surviving owner must reject the stale epoch with StaleEpoch, got {r_surv_stale:?}");

      // The reachable rejoined node 11 must reject stale authorization explicitly instead of dropping the link.
      let rejoin_ep = PlainEndpoint::bind(current_net_core(), SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0), PlainCfg::new(DcidRoute::new(0, 27))).expect("rejoin ep");
      let mut stale_11_tv = TopoView::default();
      let _ = stale_11_tv.join_member(NodeId(11), new_inc_11, single_endpoint_set(p11, NetClass::Private, PlaneMask::ALL).unwrap(), NodeRoleMask::DATA, DeadlineMs(1));
      let _ = stale_11_tv.activate_member(NodeId(11), new_inc_11, NodeRoleMask::DATA, DeadlineMs(2));
      let sv11 = stale_11_tv.ver();
      let _ = stale_11_tv.set_shard_override_at_ver(ShardId(target_sid), OwnerOverride { owner: NodeId(11), epoch: Epoch::new(old_epoch), expire_ms: None, reason: OverrideReason::Failover }, sv11);
      let stale_11_cli = Rc::new(KvRpcClient::new(ClusterRouter::new(NodeId(94), 8, stale_11_tv).unwrap(), NodeLocalKv::default(), Duration::from_secs(3), 1));
      let _ = stale_11_cli.add_peer(NodeId(11), RpcClient::new(rejoin_ep.connect(p11).await.expect("rejoin conn 11")));
      let stale_11_kv = NodeKvBackend::remote(RemoteKvStore::new(stale_11_cli).unwrap());
      let stale_f_11 = ShardFence::new(ShardId(target_sid), NodeId(11), Epoch::new(old_epoch));
      let r_p11_stale = stale_11_kv.write_batch(&[stale_f_11], &[WriteItem { key: k_target.clone(), op: WriteOp::Put(b"stale4".to_vec()), cond: WriteCond::None }], None).await;
      assert!(matches!(r_p11_stale, Err(KvErr::StaleEpoch { .. } | KvErr::NotOwner { .. })), "rejoined node 11 must reject stale authorization explicitly, got {r_p11_stale:?}");
      let p11_rpc = RpcClient::new(rejoin_ep.connect(p11).await.expect("drain conn 11"));
      let stale_drain: ShardCtrlResp = p11_rpc.unary_with_opts(SVC_TOPO, M_SHARD_DRAIN, &ShardDrainReq { shard_id: target_sid, expected_owner: 11, expected_epoch: old_epoch }, CallOpts::default().with_timeout(Duration::from_secs(5))).await.expect("stale drain rpc");
      assert!(!stale_drain.ok && !stale_drain.err.is_empty(), "rejoined node 11 must refuse delayed drain: {stale_drain:?}");

      // Rejected stale requests must leave node 11 active and the witness lease view free of old residue.
      let post_snap = client.topo_snapshot();
      let m11_post = post_snap.member_li.iter().find(|m| m.id == NodeId(11)).expect("m11 post");
      assert_eq!((m11_post.incarnation, m11_post.state), (new_inc_11, MemberState::Active), "rejoined node 11 must stay active: {m11_post:?}");
      let lease_ep = PlainEndpoint::bind(current_net_core(), SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0), PlainCfg::new(DcidRoute::new(0, 28))).expect("lease ep");
      let lease_rpc = RpcClient::new(lease_ep.connect(w1).await.expect("conn w1 lease"));
      for sid in 0..8_u64 {
        let mut last_lv = None;
        for _ in 0..80 {
          let v: Option<WireLeaseView> = match lease_rpc.unary_with_opts(SVC_LEASE, M_LEASE_VIEW, &LeaseViewReq { shard: sid, sync: true }, CallOpts::default().with_timeout(Duration::from_secs(3))).await.expect("lease view") {
            LeaseRpcResp::View(v) => v,
            other => panic!("unexpected lease view: {other:?}"),
          };
          last_lv = v;
          if !v.is_some_and(|lv| lv.owner == Some(11) && lv.epoch <= old_epoch) { break; }
          sleep(Duration::from_millis(100)).await;
        }
        if let Some(lv) = last_lv {
          assert!(!(lv.owner == Some(11) && lv.epoch <= old_epoch), "stale lease residue on shard {sid}: {lv:?}");
          if sid == target_sid { assert!(lv.owner != Some(11) && lv.epoch > old_epoch, "target shard lease mismatch: {lv:?}"); }
        }
      }

      // Zero confirmed write loss, zero duplicates, and uncertain writes converged cleanly.
      let (confirmed_li, uncertain_li) = (mem::take(&mut *confirmed.borrow_mut()), mem::take(&mut *uncertain.borrow_mut()));
      for (k, v) in &confirmed_li { assert_eq!(kv.get(k, None, None).await.expect("read confirmed"), Some(v.clone()), "confirmed write lost"); }
      assert_confirmed_no_duplicate(&kv, &confirmed_li).await;
      reconcile_uncertain_writes(&kv, &uncertain_li).await;

      stop.trigger();
      for h in sync_hs { let _ = h.await; }
      let _ = done_tx.try_send(());
    }));
  }).unwrap();

    let info = loop {
      if let Ok(r) = ready_rx.try_recv() {
        break r;
      }
      std_sleep(Duration::from_millis(20));
    };
    assert_witness_members_unchanged(&aw_tok);

    // Stop node 11 without drain -> heartbeat timeout auto MarkDown + proactive survivor takeover (< 20s, zero 30s QUIC hang).
    drop(s11_tx);
    h11.join().unwrap().unwrap();
    let deadline = Instant::now() + Duration::from_secs(20);
    let mut took_over = false;
    while Instant::now() < deadline {
      if takeover_rx.try_recv().is_ok() {
        took_over = true;
        break;
      }
      std_sleep(Duration::from_millis(50));
    }
    if !took_over {
      let resp: WireSyncResp = Runtime::new().unwrap().block_on(Box::pin(async {
        let e = PlainEndpoint::bind(
          current_net_core(),
          SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
          PlainCfg::new(DcidRoute::new(0, 25)),
        )
        .unwrap();
        RpcClient::new(e.connect(w1).await.unwrap())
          .unary_with_opts(
            SVC_TOPO,
            M_TOPO_SNAPSHOT,
            &WireSnapReq::default(),
            CallOpts::default().with_timeout(Duration::from_secs(3)),
          )
          .await
          .unwrap()
      }));
      let snap = match resp {
        WireSyncResp::Snapshot { snap, .. } => {
          TopoSnapshot::from_wire(snap).expect("decode w1 snap")
        }
        other => panic!("unexpected w1 snap response: {other:?}"),
      };
      panic!(
        "target shard {} not taken over within 20s; snap={snap:?}",
        info.target_sid
      );
    }

    // While node 11 is Down, delayed old heartbeat + old announce must both be rejected, witness member_li unchanged,
    // and all 8 shards must be owned by surviving nodes (zero stranded tombstones / orphaned shard 0).
    Runtime::new().unwrap().block_on(Box::pin(async {
    let e = PlainEndpoint::bind(current_net_core(), SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0), PlainCfg::new(DcidRoute::new(0, 24))).unwrap();
    let wrpc = RpcClient::new(e.connect(w1).await.unwrap());
    let mut snap = TopoView::default().snapshot();
    let wait_all = Instant::now() + Duration::from_secs(12);
    while Instant::now() < wait_all {
      let snap_wire: WireSyncResp = wrpc
        .unary_with_opts(
          SVC_TOPO,
          M_TOPO_SNAPSHOT,
          &WireSnapReq::default(),
          CallOpts::default().with_timeout(Duration::from_secs(3)),
        )
        .await
        .unwrap();
      if let WireSyncResp::Snapshot { snap: w, .. } = snap_wire {
        snap = TopoSnapshot::from_wire(w).expect("decode w1 snap");
      }
      let all_recovered = (0..8_u64).all(|sid| {
        snap.shard_override_li.iter().any(|(s, ov, _)| s.0 == sid && ov.owner != NodeId(11))
      });
      let node_11_down = snap
        .member_li
        .iter()
        .any(|m| m.id == NodeId(11) && m.state == MemberState::Down);
      if all_recovered && node_11_down { break; }
      hio_exec::sleep(Duration::from_millis(100)).await;
    }
    assert!(snap.member_li.iter().any(|m| m.id == NodeId(11) && m.state == MemberState::Down), "node 11 must be Down: {snap:?}");
    for sid in 0..8_u64 {
      assert!(
        snap.shard_override_li.iter().any(|(s, ov, _)| s.0 == sid && ov.owner != NodeId(11)),
        "orphan shard {sid} must be proactively taken over by survivor without poisoned conn: {snap:?}"
      );
    }
    let hb_resp: WireHeartbeatResp = wrpc
      .unary_with_opts(
        SVC_TOPO,
        M_TOPO_HEARTBEAT,
        &WireHeartbeatReq {
          node_id: 11,
          incarnation: info.old_inc_11,
        },
        CallOpts::default().with_timeout(Duration::from_secs(2)),
      )
      .await
      .unwrap();
    assert!(!hb_resp.ok, "heartbeat for Down member must be rejected: {hb_resp:?}");
  }));
    assert_witness_members_unchanged(&aw_tok);

    let a11_b = c11_rejoin.admin_listen;
    let (s11b_tx, s11b_rx) = mpmc::null_async();
    let h11b = ThreadBuilder::new()
      .stack_size(8 * 1024 * 1024)
      .spawn(move || run_generic_topology_until_unpinned(c11_rejoin, s11b_rx))
      .unwrap();
    assert!(
      wait_healthz_status(a11_b, "HTTP/1.1 200", 240),
      "rejoined node 11 ready"
    );
    assert_witness_members_unchanged(&aw_tok);
    let _ = rejoined_tx.try_send(());
    while done_rx.try_recv().is_err() {
      assert!(!cli_h.is_finished(), "client thread panicked early");
      std_sleep(Duration::from_millis(30));
    }
    cli_h.join().unwrap();
    assert_witness_members_unchanged(&aw_tok);

    // Stop KV nodes first so their drain probes still reach live witnesses.
    drop((s11b_tx, s12_tx, s10_tx, s9_tx));
    h11b.join().unwrap().unwrap();
    h12.join().unwrap().unwrap();
    h10.join().unwrap().unwrap();
    h9.join().unwrap().unwrap();
    drop((sw1_tx, sw2_tx, sw3_tx));
    hw1.join().unwrap().unwrap();
    hw2.join().unwrap().unwrap();
    hw3.join().unwrap().unwrap();
    for d in [dw1, dw2, dw3, d9, d10, d11, d12, uds_dir] {
      let _ = fs::remove_dir_all(d);
    }
  }
}
