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
      M_SHARD_ACQUIRE, M_SHARD_DRAIN, M_TOPO_ANNOUNCE, M_TOPO_SNAPSHOT, SVC_TOPO, ShardCtrlResp,
      ShardDrainReq, TopoSyncArgs, WireAnnounceReq, WireShardGrant, WireSnapReq, WireSyncResp,
      build_remote_kv_client, spawn_topo_sync_loops,
    },
    run_generic_topology_until_unpinned,
  },
};
use hio::{current_net_core, spawn_local, time::sleep};
use hio_chan::mpmc;
use hio_quic_plain::{DcidRoute, PlainCfg, PlainEndpoint};
use hio_rpc::{CallOpts, RpcClient, RpcErr};

use crate::common::{
  RoleCfgOpts, admin_token, assert_witness_members_unchanged, free_peer_block, http_req, peer_off,
  role_cfg, send_uds_init_single, shard_ctrl_rpc, unique_dir, wait_healthz_status,
  wait_shard_fence_retry, with_admin_token_env,
};

struct If37Ready {
  target_sid: u64,
  shards_11: Vec<u64>,
  old_epoch: u64,
}

fn run_if37_drain_or_kill_rejoin(kill_mode: bool) {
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
    uds: None,
  });
  let cw2 = role_cfg(RoleCfgOpts {
    id: 2,
    dir: &dw2,
    pb: pw2,
    roles: vec![NodeRole::Consensus],
    peers: w_peers.clone(),
    kv_seeds: Vec::new(),
    obj_peers: Vec::new(),
    uds: None,
  });
  let cw3 = role_cfg(RoleCfgOpts {
    id: 3,
    dir: &dw3,
    pb: pw3,
    roles: vec![NodeRole::Consensus],
    peers: w_peers.clone(),
    kv_seeds: Vec::new(),
    obj_peers: Vec::new(),
    uds: None,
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
    .spawn(move || run_generic_topology_until_unpinned(cw1, sw1_rx))
    .unwrap();
  let hw2 = ThreadBuilder::new()
    .spawn(move || run_generic_topology_until_unpinned(cw2, sw2_rx))
    .unwrap();
  let hw3 = ThreadBuilder::new()
    .spawn(move || run_generic_topology_until_unpinned(cw3, sw3_rx))
    .unwrap();
  let tok = admin_token();
  for a in aw_li {
    for _ in 0..200 {
      if http_req(
        a,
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
  assert_witness_members_unchanged(&aw_li);
  let h9 = ThreadBuilder::new()
    .spawn(move || run_generic_topology_until_unpinned(c9, s9_rx))
    .unwrap();
  assert!(
    wait_healthz_status(a9, "HTTP/1.1 200", 120),
    "obj node 9 ready"
  );
  let h10 = ThreadBuilder::new()
    .spawn(move || run_generic_topology_until_unpinned(c10, s10_rx))
    .unwrap();
  let h11 = ThreadBuilder::new()
    .spawn(move || run_generic_topology_until_unpinned(c11, s11_rx))
    .unwrap();
  send_uds_init_single(&uds10);
  assert!(
    wait_healthz_status(a10, "HTTP/1.1 200", 120) && wait_healthz_status(a11, "HTTP/1.1 200", 120),
    "kv nodes ready"
  );
  assert_witness_members_unchanged(&aw_li);

  let (
    (ready_tx, ready_rx),
    (takeover_tx, takeover_rx),
    (rejoined_tx, rejoined_rx),
    (done_tx, done_rx),
  ) = (
    mpmc::one_async::<If37Ready>(),
    mpmc::one_async::<u64>(),
    mpmc::one_async::<()>(),
    mpmc::one_async::<()>(),
  );
  let cli_h = ThreadBuilder::new().spawn(move || {
    hio::Runtime::new().expect("rt if37 cli").block_on(async move {
      let stop = Shutdown::new();
      let (client, ep, tracked) = build_remote_kv_client(98, &[w1, w2, w3], 0).await.expect("build client");
      let sync_hs = spawn_topo_sync_loops(TopoSyncArgs { client: Rc::clone(&client), ep, self_node: NodeId(98), seed_addrs: vec![w1, w2, w3], tracked, local_topo: None }, &stop).expect("sync");
      let kv = NodeKvBackend::remote(RemoteKvStore::new(Rc::clone(&client)).expect("remote kv"));

      let (mut keys_by_shard, mut owners) = (BTreeMap::new(), BTreeMap::new());
      for i in 0..512_u32 {
        let k = format!("if37-probe-{i}").into_bytes();
        let _ = kv.get(&k, None, None).await;
        if let Ok(f) = kv.shard_fence(&k) { keys_by_shard.entry(f.shard.0).or_insert(k); owners.insert(f.shard.0, f.owner); }
        if keys_by_shard.len() == 8 { break; }
      }
      assert_eq!(keys_by_shard.len(), 8, "all 8 shards warmed");
      let (&target_sid, _) = owners.iter().find(|&(_, &o)| o == NodeId(11)).expect("shard on 11");
      let (&other_sid, _) = owners.iter().find(|&(_, &o)| o == NodeId(10)).expect("shard on 10");
      let shards_11: Vec<u64> = owners.iter().filter(|&(_, &o)| o == NodeId(11)).map(|(&s, _)| s).collect();
      let k_target = keys_by_shard[&target_sid].clone();
      let old_epoch = kv.shard_fence(&k_target).expect("old fence").epoch.0;
      let old_snap = client.topo_snapshot();
      let old_inc_11 = old_snap.member_li.iter().find(|m| m.id == NodeId(11)).expect("m11").incarnation;
      let inc_10_init = old_snap.member_li.iter().find(|m| m.id == NodeId(10)).expect("m10").incarnation;

      let old_ep = PlainEndpoint::bind(current_net_core(), SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0), PlainCfg::new(DcidRoute::new(0, 13))).expect("old ep");
      let old_conn_11 = RpcClient::new(old_ep.connect(p11).await.expect("old conn 11"));
      let _: KvGetResp = old_conn_11.unary_with_opts(SVC_KV, M_GET, &KvGetReq { shard_id: target_sid, epoch: Some(old_epoch), key: k_target.clone() }, CallOpts::default().with_timeout(Duration::from_secs(2))).await.expect("old conn live pre-exit");

      let (rw_stop, confirmed, uncertain, tk_tx) = (
        Rc::new(Cell::new(false)), Rc::new(RefCell::new(Vec::<(Vec<u8>, Vec<u8>)>::new())),
        Rc::new(RefCell::new(Vec::<(Vec<u8>, Vec<u8>)>::new())), Rc::new(RefCell::new(Some(takeover_tx))),
      );
      let spawn_writer = |sid: u64, tag: &'static str, watch_takeover: bool| {
        let (kv_w, rws, conf, unc, tk) = (kv.clone(), Rc::clone(&rw_stop), Rc::clone(&confirmed), Rc::clone(&uncertain), Rc::clone(&tk_tx));
        let static_router = ClusterRouter::new(NodeId(98), 8, TopoView::default()).unwrap();
        spawn_local(async move {
          let (mut seq, mut probe) = (0_u64, 0_u64);
          while !rws.get() {
            seq += 1;
            let k = loop { probe += 1; let cand = format!("if37-{tag}-{seq}-{probe}").into_bytes(); if static_router.shard_for_key(&cand) == Ok(ShardId(sid)) { break cand; } };
            let v = format!("val-{tag}-{seq}").into_bytes();
            let fence = match kv_w.shard_fence(&k) {
              Ok(f) => f,
              Err(_) => { let _ = kv_w.get(&k, None, None).await; sleep(Duration::from_millis(50)).await; continue; }
            };
            match kv_w.write_batch(&[fence], &[WriteItem { key: k.clone(), op: WriteOp::Put(v.clone()), cond: WriteCond::None }], None).await {
              Ok(_) => {
                if let Ok(Some(got)) = kv_w.get(&k, None, None).await { assert_eq!(got, v); }
                conf.borrow_mut().push((k, v));
                if watch_takeover && fence.owner == NodeId(10) && fence.epoch.0 > old_epoch && let Some(tx) = tk.borrow_mut().take() { let _ = tx.try_send(fence.epoch.0); }
                sleep(Duration::from_millis(120)).await;
              }
              Err(_) => { unc.borrow_mut().push((k, v)); sleep(Duration::from_millis(120)).await; }
            }
          }
        })
      };
      let (wt, wo) = (spawn_writer(target_sid, "t", true), spawn_writer(other_sid, "o", false));
      while confirmed.borrow().len() < 8 { sleep(Duration::from_millis(20)).await; }
      let _ = ready_tx.try_send(If37Ready { target_sid, shards_11, old_epoch });

      let _ = rejoined_rx.recv().await;
      let mut new_inc_11 = 0_u64;
      for _ in 0..120 {
        let s = client.topo_snapshot();
        if let Some(m) = s.member_li.iter().find(|m| m.id == NodeId(11)) && m.incarnation > old_inc_11 && m.state == MemberState::Active && client.has_peer(NodeId(11)) {
          new_inc_11 = m.incarnation; break;
        }
        sleep(Duration::from_millis(50)).await;
      }
      assert!(new_inc_11 > old_inc_11, "node 11 must rejoin with higher incarnation: {new_inc_11} vs {old_inc_11}");
      sleep(Duration::from_millis(200)).await;
      rw_stop.set(true);
      wt.await.expect("writer target panicked");
      wo.await.expect("writer other panicked");

      // 1. Survivor restart count == 0.
      let cur_snap = client.topo_snapshot();
      let m10 = cur_snap.member_li.iter().find(|m| m.id == NodeId(10)).expect("m10");
      assert_eq!((m10.incarnation, m10.state), (inc_10_init, MemberState::Active), "surviving node 10 restarted");

      // 2. Old connection from before exit/kill must fail (0 old connections surviving).
      let old_conn_res = old_conn_11.unary_with_opts::<_, KvGetResp>(SVC_KV, M_GET, &KvGetReq { shard_id: target_sid, epoch: Some(old_epoch), key: k_target.clone() }, CallOpts::default().with_timeout(Duration::from_millis(800))).await;
      assert!(
        matches!(
          old_conn_res,
          Err(RpcErr::Closed | RpcErr::Transport(_) | RpcErr::Timeout)
        ),
        "old connection must fail after exit/kill: {old_conn_res:?}"
      );

      // 3. Delayed old M_TOPO_ANNOUNCE with old_inc_11 must be rejected by witness.
      let w_ep = PlainEndpoint::bind(current_net_core(), SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0), PlainCfg::new(DcidRoute::new(0, 14))).expect("w ep");
      let w_rpc = RpcClient::new(w_ep.connect(w1).await.expect("conn w1"));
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
        "delayed old announce must be rejected: {ann_resp:?}"
      );

      // 4. Delayed stale routing hint must be ignored.
      let mut check_router = ClusterRouter::new(NodeId(97), 8, TopoView::default()).unwrap();
      let _ = check_router.install_snapshot(&cur_snap).unwrap();
      check_router.apply_stale_hint(ShardId(target_sid), NodeId(11), Epoch::new(old_epoch), None).unwrap();
      let rt_after_hint = check_router.route(&k_target, DeadlineMs(1)).unwrap();
      assert!(rt_after_hint.owner == NodeId(10) && rt_after_hint.shard_epoch.is_some_and(|e| e.0 > old_epoch), "stale hint redirected route: {rt_after_hint:?}");

      // 5. All stale writes must return KvErr::StaleEpoch or KvErr::NotOwner (never generic disconnect).
      let stale_f_11 = ShardFence::new(ShardId(target_sid), NodeId(11), Epoch::new(old_epoch));
      let r_not_owner = kv.write_batch(&[stale_f_11], &[WriteItem { key: k_target.clone(), op: WriteOp::Put(b"stale1".to_vec()), cond: WriteCond::None }], None).await;
      assert!(matches!(r_not_owner, Err(KvErr::NotOwner { expected: NodeId(10), actual: NodeId(11) })), "expected NotOwner, got {r_not_owner:?}");
      let stale_f_10 = ShardFence::new(ShardId(target_sid), NodeId(10), Epoch::new(old_epoch));
      let r_stale_ep = kv.write_batch(&[stale_f_10], &[WriteItem { key: k_target.clone(), op: WriteOp::Put(b"stale2".to_vec()), cond: WriteCond::None }], None).await;
      assert!(matches!(r_stale_ep, Err(KvErr::StaleEpoch { expected, actual }) if expected.0 > old_epoch && actual.0 == old_epoch), "expected StaleEpoch, got {r_stale_ep:?}");

      let mut stale_tv = TopoView::default();
      let _ = stale_tv.join_member(NodeId(10), inc_10_init, single_endpoint_set(p10, NetClass::Private, PlaneMask::ALL).unwrap(), NodeRoleMask::DATA, DeadlineMs(1));
      let _ = stale_tv.activate_member(NodeId(10), inc_10_init, NodeRoleMask::DATA, DeadlineMs(2));
      let sv = stale_tv.ver();
      let _ = stale_tv.set_shard_override_at_ver(ShardId(target_sid), OwnerOverride { owner: NodeId(10), epoch: Epoch::new(old_epoch), expire_ms: None, reason: OverrideReason::Failover }, sv);
      let stale_cli = Rc::new(KvRpcClient::new(ClusterRouter::new(NodeId(96), 8, stale_tv).unwrap(), NodeLocalKv::default(), Duration::from_secs(2), 1));
      let _ = stale_cli.add_peer(NodeId(10), RpcClient::new(old_ep.connect(p10).await.expect("conn p10")));
      let stale_kv = NodeKvBackend::remote(RemoteKvStore::new(stale_cli).unwrap());
      let r_srv_stale = stale_kv.write_batch(&[stale_f_10], &[WriteItem { key: k_target.clone(), op: WriteOp::Put(b"stale3".to_vec()), cond: WriteCond::None }], None).await;
      assert!(matches!(r_srv_stale, Err(KvErr::StaleEpoch { expected, actual }) if expected.0 > old_epoch && actual.0 == old_epoch), "server must reject stale epoch with StaleEpoch, got {r_srv_stale:?}");

      // 6. Zero old lease residue on witness.
      for sid in 0..8_u64 {
        let mut last_lv = None;
        for _ in 0..80 {
          let v: Option<WireLeaseView> = match w_rpc.unary_with_opts(SVC_LEASE, M_LEASE_VIEW, &LeaseViewReq { shard: sid, sync: true }, CallOpts::default().with_timeout(Duration::from_secs(3))).await.expect("view") {
            LeaseRpcResp::View(v) => v, other => panic!("unexpected view: {other:?}"),
          };
          last_lv = v;
          if !v.is_some_and(|lv| lv.owner == Some(11) && lv.epoch <= old_epoch) { break; }
          sleep(Duration::from_millis(100)).await;
        }
        if let Some(lv) = last_lv {
          assert!(!(lv.owner == Some(11) && lv.epoch <= old_epoch), "stale lease residue on shard {sid}: {lv:?}");
          if sid == target_sid { assert!(lv.owner == Some(10) && lv.epoch > old_epoch, "target shard lease mismatch: {lv:?}"); }
        }
      }

      // 7. Zero confirmed write loss & every uncertain write converges cleanly.
      assert_eq!(wait_shard_fence_retry(&kv, &k_target).await.expect("final fence").owner, NodeId(10));
      let (confirmed_li, uncertain_li) = (mem::take(&mut *confirmed.borrow_mut()), mem::take(&mut *uncertain.borrow_mut()));
      for (k, v) in &confirmed_li { assert_eq!(kv.get(k, None, None).await.expect("read confirmed"), Some(v.clone()), "confirmed write lost"); }
      for (k, v) in &uncertain_li {
        let got = kv.get(k, None, None).await.expect("reconcile uncertain");
        assert!(got.is_none() || got.as_ref() == Some(v), "uncertain write corrupted: {got:?}");
      }

      stop.trigger(); for h in sync_hs { let _ = h.await; }
      let _ = done_tx.try_send(());
    });
  }).unwrap();

  let info = loop {
    if let Ok(r) = ready_rx.try_recv() {
      break r;
    }
    std_sleep(Duration::from_millis(20));
  };
  assert_witness_members_unchanged(&aw_li);
  if !kill_mode {
    for &sid in &info.shards_11 {
      let ep: ShardCtrlResp = hio::Runtime::new().unwrap().block_on(async {
        let e = PlainEndpoint::bind(
          current_net_core(),
          SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
          PlainCfg::new(DcidRoute::new(0, 15)),
        )
        .unwrap();
        RpcClient::new(e.connect(p11).await.unwrap())
          .unary_with_opts(
            SVC_TOPO,
            M_SHARD_DRAIN,
            &ShardDrainReq {
              shard_id: sid,
              expected_owner: Some(11),
              expected_epoch: None,
            },
            CallOpts::default().with_timeout(Duration::from_secs(5)),
          )
          .await
          .unwrap()
      });
      assert!(ep.ok, "drain shard {sid} failed: {ep:?}");
    }
    let acq = shard_ctrl_rpc(p10, M_SHARD_ACQUIRE, info.target_sid);
    assert!(
      acq.ok && acq.epoch > info.old_epoch,
      "acquire target shard on 10 failed: {acq:?}"
    );
    drop(s11_tx);
    h11.join().unwrap().unwrap();
  } else {
    drop(s11_tx);
    h11.join().unwrap().unwrap();
    let deadline = Instant::now() + Duration::from_secs(45);
    let mut took_over = false;
    while Instant::now() < deadline {
      if takeover_rx.try_recv().is_ok() {
        took_over = true;
        break;
      }
      std_sleep(Duration::from_millis(50));
    }
    let snap: TopoSnapshot = hio::Runtime::new().unwrap().block_on(async {
      let e = PlainEndpoint::bind(
        current_net_core(),
        SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
        PlainCfg::new(DcidRoute::new(0, 15)),
      )
      .unwrap();
      let wrpc = RpcClient::new(e.connect(w1).await.unwrap());
      let down_deadline = Instant::now() + Duration::from_secs(12);
      loop {
        let resp: WireSyncResp = wrpc
          .unary_with_opts(
            SVC_TOPO,
            M_TOPO_SNAPSHOT,
            &WireSnapReq::default(),
            CallOpts::default().with_timeout(Duration::from_secs(3)),
          )
          .await
          .unwrap();
        let snap = match resp {
          WireSyncResp::Snapshot { snap, .. } => {
            TopoSnapshot::from_wire(snap).expect("decode w1 snap")
          }
          other => panic!("unexpected w1 snap response: {other:?}"),
        };
        if snap
          .member_li
          .iter()
          .any(|m| m.id == NodeId(11) && m.state == MemberState::Down)
          || Instant::now() >= down_deadline
        {
          break snap;
        }
        sleep(Duration::from_millis(100)).await;
      }
    });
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
  assert_witness_members_unchanged(&aw_li);
  let a11_b = c11_rejoin.admin_listen;
  let (s11b_tx, s11b_rx) = mpmc::null_async();
  let h11b = ThreadBuilder::new()
    .spawn(move || run_generic_topology_until_unpinned(c11_rejoin, s11b_rx))
    .unwrap();
  assert!(
    wait_healthz_status(a11_b, "HTTP/1.1 200", 120),
    "rejoined node 11 ready"
  );
  assert_witness_members_unchanged(&aw_li);
  let _ = rejoined_tx.try_send(());
  while done_rx.try_recv().is_err() {
    assert!(!cli_h.is_finished(), "client thread panicked early");
    std_sleep(Duration::from_millis(30));
  }
  cli_h.join().unwrap();
  assert_witness_members_unchanged(&aw_li);
  drop((s11b_tx, s10_tx, s9_tx, sw1_tx, sw2_tx, sw3_tx));
  h11b.join().unwrap().unwrap();
  h10.join().unwrap().unwrap();
  h9.join().unwrap().unwrap();
  hw1.join().unwrap().unwrap();
  hw2.join().unwrap().unwrap();
  hw3.join().unwrap().unwrap();
  for d in [dw1, dw2, dw3, d9, d10, d11, uds_dir] {
    let _ = fs::remove_dir_all(d);
  }
}

#[test]
fn if37_a_graceful_drain_exit_and_same_node_rejoin() {
  with_admin_token_env(
    "if37_drain_kill::if37_a_graceful_drain_exit_and_same_node_rejoin",
    || {
      run_if37_drain_or_kill_rejoin(false);
    },
  );
}

#[test]
fn if37_b_kill_timeout_evict_takeover_and_same_node_rejoin() {
  with_admin_token_env(
    "if37_drain_kill::if37_b_kill_timeout_evict_takeover_and_same_node_rejoin",
    || {
      run_if37_drain_or_kill_rejoin(true);
    },
  );
}
