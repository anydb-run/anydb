//! Remote client worker, post-rejoin fence verification, and witness-down observation flow.

use core::{
  cell::{Cell, RefCell},
  mem::take,
  time::Duration,
};
use std::{collections::BTreeMap, net::SocketAddr, rc::Rc, time::Instant};

use anydb_cluster_route::ClusterRouter;
use anydb_cluster_topo::{
  OverrideReason, OwnerOverride, TopoSnapshot, TopoView, single_endpoint_set, to_wire_endpoint_li,
  to_wire_locality,
};
use anydb_kv_rpc::{KvGetReq, KvGetResp, KvRpcClient, M_GET, SVC_KV};
use anydb_kv_shard::lease_rpc::{LeaseRpcResp, LeaseViewReq, M_LEASE_VIEW, SVC_LEASE};
use anydb_net::Shutdown;
use anydb_spi_cluster::{MemberState, NodeRoleMask};
use anydb_spi_kv::{KvErr, KvStore, ShardFence, WriteCond};
use anydb_spi_type::{DeadlineMs, Epoch, Locality, NetClass, NodeId, PlaneMask, ShardId};
use anydb_srv::server::{
  kv_adapter::{NodeKvBackend, NodeLocalKv, RemoteKvStore},
  node_topo::{
    M_SHARD_DRAIN, M_TOPO_ANNOUNCE, M_TOPO_HEARTBEAT, M_TOPO_LIFECYCLE, M_TOPO_SNAPSHOT, SVC_TOPO,
    ShardCtrlResp, ShardDrainReq, TopoSyncArgs, WireAnnounceReq, WireHeartbeatReject,
    WireHeartbeatReq, WireHeartbeatResp, WireLifecycleReq, WireShardGrant, WireSnapReq,
    WireSyncResp, build_remote_kv_client, spawn_topo_sync_loops,
  },
};
use hio::{Runtime, spawn_local, time::sleep};
use hio_chan::{MAsyncRx, MAsyncTx, mpmc};
use hio_rpc::{CallOpts, RpcClient, RpcErr};

use super::harness::{bind_ep, opts_3s, put_val, wait_shard_fence_retry};

struct RejoinCtx {
  target_sid: u64,
  old_epoch: u64,
  old_inc_11: u64,
  new_inc_11: u64,
}

async fn verify_post_rejoin(
  kv: &NodeKvBackend,
  w1: SocketAddr,
  p11: SocketAddr,
  ctx: RejoinCtx,
  k_target: &[u8],
) {
  let RejoinCtx {
    target_sid,
    old_epoch,
    old_inc_11,
    new_inc_11,
  } = ctx;
  let w_ep = bind_ep(24);
  let w_rpc = RpcClient::new(w_ep.connect(w1).await.expect("conn w1"));
  let eps = single_endpoint_set(p11, NetClass::Private, PlaneMask::ALL).unwrap();
  let stale_ann = WireAnnounceReq {
    id: 11,
    incarnation: old_inc_11,
    locality: to_wire_locality(Locality::default()),
    endpoint_li: to_wire_endpoint_li(&eps),
    roles: NodeRoleMask::DATA.raw(),
    ready_roles: NodeRoleMask::DATA.raw(),
    active: true,
    grant_li: vec![WireShardGrant {
      shard_id: target_sid,
      owner: 11,
      epoch: old_epoch,
    }],
  };
  let r_ann: WireSyncResp = w_rpc
    .unary_with_opts(SVC_TOPO, M_TOPO_ANNOUNCE, &stale_ann, opts_3s())
    .await
    .expect("stale ann");
  assert!(matches!(r_ann, WireSyncResp::Err { ref message } if !message.is_empty()));

  let r_hb: WireHeartbeatResp = w_rpc
    .unary_with_opts(
      SVC_TOPO,
      M_TOPO_HEARTBEAT,
      &WireHeartbeatReq {
        node_id: 11,
        incarnation: old_inc_11,
      },
      opts_3s(),
    )
    .await
    .expect("stale hb");
  assert!(!r_hb.ok && r_hb.reason == WireHeartbeatReject::StaleOrDownMember);

  let r_md: WireSyncResp = w_rpc
    .unary_with_opts(
      SVC_TOPO,
      M_TOPO_LIFECYCLE,
      &WireLifecycleReq::MarkDown {
        node_id: 11,
        incarnation: old_inc_11,
        now_ms: 1,
      },
      opts_3s(),
    )
    .await
    .expect("stale markdown");
  assert!(matches!(r_md, WireSyncResp::Err { ref message } if !message.is_empty()));

  let sf11 = ShardFence::new(ShardId(target_sid), NodeId(11), Epoch::new(old_epoch));
  let sf10 = ShardFence::new(ShardId(target_sid), NodeId(10), Epoch::new(old_epoch));
  assert!(matches!(
    put_val(kv, sf11, k_target, b"s1", WriteCond::None).await,
    Err(KvErr::NotOwner {
      expected: NodeId(10),
      actual: NodeId(11)
    })
  ));
  assert!(matches!(
    put_val(kv, sf10, k_target, b"s2", WriteCond::None).await,
    Err(KvErr::StaleEpoch { expected, actual }) if expected.0 > old_epoch && actual.0 == old_epoch
  ));

  let rejoin_ep = bind_ep(26);
  let mut tv = TopoView::default();
  let (dl1, dl2) = (DeadlineMs(1), DeadlineMs(2));
  let _ = tv.join_member(NodeId(11), new_inc_11, eps, NodeRoleMask::DATA, dl1);
  let _ = tv.activate_member(NodeId(11), new_inc_11, NodeRoleMask::DATA, dl2);
  let ov = OwnerOverride {
    owner: NodeId(11),
    epoch: Epoch::new(old_epoch),
    expire_ms: None,
    reason: OverrideReason::Failover,
  };
  let sv = tv.ver();
  let _ = tv.set_shard_override_at_ver(ShardId(target_sid), ov, sv);
  let cli = Rc::new(KvRpcClient::new(
    ClusterRouter::new(NodeId(94), 8, tv).unwrap(),
    NodeLocalKv::default(),
    Duration::from_secs(3),
    1,
  ));
  let c11 = RpcClient::new(rejoin_ep.connect(p11).await.expect("rejoin conn 11"));
  let _ = cli.add_peer(NodeId(11), c11);
  let stale_11_kv = NodeKvBackend::remote(RemoteKvStore::new(cli).unwrap());
  assert!(matches!(
    put_val(&stale_11_kv, sf11, k_target, b"s4", WriteCond::None).await,
    Err(KvErr::StaleEpoch { .. } | KvErr::NotOwner { .. })
  ));

  let p11_rpc = RpcClient::new(rejoin_ep.connect(p11).await.expect("drain conn 11"));
  let dreq = ShardDrainReq {
    shard_id: target_sid,
    expected_owner: 11,
    expected_epoch: old_epoch,
  };
  let dr: ShardCtrlResp = p11_rpc
    .unary_with_opts(SVC_TOPO, M_SHARD_DRAIN, &dreq, opts_3s())
    .await
    .expect("stale drain rpc");
  assert!(!dr.ok && !dr.err.is_empty());

  for sid in 0..8_u64 {
    let mut last = None;
    for _ in 0..80 {
      let lreq = LeaseViewReq {
        shard: sid,
        sync: true,
      };
      let LeaseRpcResp::View(v) = w_rpc
        .unary_with_opts(SVC_LEASE, M_LEASE_VIEW, &lreq, opts_3s())
        .await
        .expect("view")
      else {
        panic!("unexpected lease view");
      };
      last = v;
      if !v.is_some_and(|lv| lv.owner == Some(11) && lv.epoch <= old_epoch) {
        break;
      }
      sleep(Duration::from_millis(100)).await;
    }
    if let Some(lv) = last {
      assert!(!(lv.owner == Some(11) && lv.epoch <= old_epoch));
      if sid == target_sid {
        assert!(lv.owner == Some(10) && lv.epoch > old_epoch);
      }
    }
  }
}

pub(super) async fn run_cli_worker(
  w_li: [SocketAddr; 3],
  p11: SocketAddr,
  ready_tx: MAsyncTx<mpmc::One<(u64, u64)>>,
  takeover_tx: MAsyncTx<mpmc::One<u64>>,
  rejoined_rx: MAsyncRx<mpmc::One<()>>,
  done_tx: MAsyncTx<mpmc::One<()>>,
) {
  let stop = Shutdown::new();
  let (client, ep, tracked) = build_remote_kv_client(98, &w_li, 0).await.expect("client");
  let args = TopoSyncArgs {
    client: Rc::clone(&client),
    ep,
    self_node: NodeId(98),
    seed_addrs: w_li.to_vec(),
    tracked,
    local_topo: None,
  };
  let sync_hs = spawn_topo_sync_loops(args, &stop).expect("sync");
  let kv = NodeKvBackend::remote(RemoteKvStore::new(Rc::clone(&client)).expect("remote kv"));

  let (mut keys_by_shard, mut owners) = (BTreeMap::new(), BTreeMap::new());
  for i in 0..512_u32 {
    let k = format!("if37-sk-probe-{i}").into_bytes();
    let _ = kv.get(&k, None, None).await;
    if let Ok(f) = kv.shard_fence(&k) {
      keys_by_shard.entry(f.shard.0).or_insert(k);
      owners.insert(f.shard.0, f.owner);
    }
    if keys_by_shard.len() == 8 {
      break;
    }
  }
  assert_eq!(keys_by_shard.len(), 8, "all 8 shards warmed");
  let (&target_sid, _) = owners.iter().find(|&(_, &o)| o == NodeId(11)).expect("s11");
  let (&other_sid, _) = owners.iter().find(|&(_, &o)| o == NodeId(10)).expect("s10");
  let k_target = keys_by_shard[&target_sid].clone();
  let old_epoch = kv.shard_fence(&k_target).expect("old fence").epoch.0;
  let snap0 = client.topo_snapshot();
  let inc = |id: u64| {
    snap0
      .member_li
      .iter()
      .find(|m| m.id == NodeId(id))
      .expect("m")
      .incarnation
  };
  let (old_inc_11, inc_10_init) = (inc(11), inc(10));

  let old_ep = bind_ep(23);
  let old_conn_11 = RpcClient::new(old_ep.connect(p11).await.expect("old conn 11"));
  let pre_req = KvGetReq {
    shard_id: target_sid,
    epoch: Some(old_epoch),
    key: k_target.clone(),
  };
  let _: KvGetResp = old_conn_11
    .unary_with_opts(SVC_KV, M_GET, &pre_req, opts_3s())
    .await
    .expect("live");

  let rw_stop = Rc::new(Cell::new(false));
  let confirmed = Rc::new(RefCell::new(Vec::<(Vec<u8>, Vec<u8>)>::new()));
  let uncertain = Rc::new(RefCell::new(Vec::<(Vec<u8>, Vec<u8>)>::new()));
  let tk_tx = Rc::new(RefCell::new(Some(takeover_tx)));
  let spawn_writer = |sid: u64, tag: &'static str, watch: bool| {
    let (kv_w, rws, conf, unc, tk) = (
      kv.clone(),
      Rc::clone(&rw_stop),
      Rc::clone(&confirmed),
      Rc::clone(&uncertain),
      Rc::clone(&tk_tx),
    );
    let router = ClusterRouter::new(NodeId(98), 8, TopoView::default()).unwrap();
    spawn_local(async move {
      let (mut seq, mut probe) = (0_u64, 0_u64);
      while !rws.get() {
        seq += 1;
        let k = loop {
          probe += 1;
          let cand = format!("if37sk-{tag}-{seq}-{probe}").into_bytes();
          if router.shard_for_key(&cand) == Ok(ShardId(sid)) {
            break cand;
          }
        };
        let v = format!("val-{tag}-{seq}").into_bytes();
        let Ok(fence) = kv_w.shard_fence(&k) else {
          let _ = kv_w.get(&k, None, None).await;
          sleep(Duration::from_millis(50)).await;
          continue;
        };
        match put_val(&kv_w, fence, &k, &v, WriteCond::IfAbsent).await {
          Ok(()) => {
            if let Ok(Some(got)) = kv_w.get(&k, None, None).await {
              assert_eq!(got, v);
            }
            conf.borrow_mut().push((k, v));
            if watch
              && fence.owner == NodeId(10)
              && fence.epoch.0 > old_epoch
              && let Some(tx) = tk.borrow_mut().take()
            {
              let _ = tx.try_send(fence.epoch.0);
            }
          }
          Err(_) => unc.borrow_mut().push((k, v)),
        }
        sleep(Duration::from_millis(100)).await;
      }
    })
  };
  let (wt, wo) = (
    spawn_writer(target_sid, "t", true),
    spawn_writer(other_sid, "o", false),
  );
  while confirmed.borrow().len() < 8 {
    sleep(Duration::from_millis(20)).await;
  }
  let _ = ready_tx.try_send((target_sid, old_epoch));

  let _ = rejoined_rx.recv().await;
  let mut new_inc_11 = 0_u64;
  for _ in 0..120 {
    let snap = client.topo_snapshot();
    if let Some(m) = snap.member_li.iter().find(|m| m.id == NodeId(11))
      && m.incarnation > old_inc_11
      && m.state == MemberState::Active
      && client.has_peer(NodeId(11))
    {
      new_inc_11 = m.incarnation;
      break;
    }
    sleep(Duration::from_millis(50)).await;
  }
  assert!(new_inc_11 > old_inc_11, "bad rejoin inc {new_inc_11}");
  sleep(Duration::from_millis(200)).await;
  rw_stop.set(true);
  wt.await.expect("writer target");
  wo.await.expect("writer other");

  let cur_snap = client.topo_snapshot();
  let m10 = cur_snap
    .member_li
    .iter()
    .find(|m| m.id == NodeId(10))
    .expect("m10");
  assert_eq!(
    (m10.incarnation, m10.state),
    (inc_10_init, MemberState::Active)
  );

  let old_res = old_conn_11
    .unary_with_opts::<_, KvGetResp>(
      SVC_KV,
      M_GET,
      &pre_req,
      CallOpts::default().with_timeout(Duration::from_millis(800)),
    )
    .await;
  assert!(matches!(
    old_res,
    Err(RpcErr::Closed | RpcErr::Transport(_) | RpcErr::Timeout)
  ));

  let ctx = RejoinCtx {
    target_sid,
    old_epoch,
    old_inc_11,
    new_inc_11,
  };
  verify_post_rejoin(&kv, w_li[0], p11, ctx, &k_target).await;

  let final_fence = wait_shard_fence_retry(&kv, &k_target).await.expect("final");
  assert_eq!(final_fence.owner, NodeId(10));
  let confirmed_li = take(&mut *confirmed.borrow_mut());
  let uncertain_li = take(&mut *uncertain.borrow_mut());
  for (k, v) in &confirmed_li {
    assert_eq!(
      kv.get(k, None, None).await.expect("confirmed").as_ref(),
      Some(v)
    );
  }
  if let Some((k, v)) = confirmed_li.last() {
    let fence = wait_shard_fence_retry(&kv, k).await.expect("dup fence");
    assert!(matches!(
      put_val(&kv, fence, k, b"if37-dup", WriteCond::IfAbsent).await,
      Err(KvErr::AlreadyExists)
    ));
    assert_eq!(
      kv.get(k, None, None).await.expect("dup read").as_ref(),
      Some(v)
    );
  }
  for (k, v) in &uncertain_li {
    let fence = wait_shard_fence_retry(&kv, k).await.expect("unc fence");
    let seal = b"if37-sigkill-seal";
    match put_val(&kv, fence, k, seal, WriteCond::IfAbsent).await {
      Ok(()) => assert_eq!(
        kv.get(k, None, None).await.expect("seal"),
        Some(seal.to_vec())
      ),
      Err(KvErr::AlreadyExists) => {
        assert_eq!(kv.get(k, None, None).await.expect("unc").as_ref(), Some(v));
      }
      Err(other) => panic!("uncertain write failed for {k:?}: {other:?}"),
    }
  }
  stop.trigger();
  for h in sync_hs {
    let _ = h.await;
  }
  let _ = done_tx.try_send(());
}

pub(super) fn wait_witness_down(w1: SocketAddr) -> TopoSnapshot {
  Runtime::new().expect("rt snap").block_on(Box::pin(async {
    let (e, dl) = (bind_ep(25), Instant::now() + Duration::from_secs(12));
    let wrpc = RpcClient::new(e.connect(w1).await.expect("conn w1 snap"));
    loop {
      let WireSyncResp::Snapshot { snap, .. } = wrpc
        .unary_with_opts(
          SVC_TOPO,
          M_TOPO_SNAPSHOT,
          &WireSnapReq::default(),
          opts_3s(),
        )
        .await
        .expect("snap")
      else {
        panic!("unexpected snap");
      };
      let snap = TopoSnapshot::from_wire(snap).expect("decode snap");
      if snap
        .member_li
        .iter()
        .any(|m| m.id == NodeId(11) && m.state == MemberState::Down)
        || Instant::now() >= dl
      {
        break snap;
      }
      sleep(Duration::from_millis(100)).await;
    }
  }))
}
