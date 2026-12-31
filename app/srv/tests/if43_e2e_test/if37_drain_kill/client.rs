//! Client workload driver, rejoin coordination, and pre-rejoin checks for IF37.

use core::{
  cell::{Cell, RefCell},
  error::Error,
  time::Duration,
};
use std::{
  collections::BTreeMap,
  mem,
  net::{IpAddr, Ipv4Addr, SocketAddr},
  rc::Rc,
  thread::{Builder as ThreadBuilder, JoinHandle},
};

use anydb_cluster_route::ClusterRouter;
use anydb_cluster_topo::{TopoView, single_endpoint_set, to_wire_endpoint_li, to_wire_locality};
use anydb_kv_rpc::{
  KvGetReq, KvGetResp, KvTxnCommitReq, KvTxnPrepareItem, KvTxnPrepareReq, M_GET, SVC_KV,
};
use anydb_net::Shutdown;
use anydb_spi_cluster::{MemberState, NodeRoleMask};
use anydb_spi_kv::{KvStore, KvTxn, WriteCond, WriteOp};
use anydb_spi_type::{Locality, NetClass, NodeId, PlaneMask, ShardId};
use anydb_srv::server::{
  kv_adapter::{NodeKvBackend, RemoteKvStore},
  node_topo::{
    M_TOPO_ANNOUNCE, M_TOPO_HEARTBEAT, M_TOPO_LIFECYCLE, SVC_TOPO, TopoSyncArgs, WireAnnounceReq,
    WireHeartbeatReject, WireHeartbeatReq, WireHeartbeatResp, WireLifecycleReq, WireShardGrant,
    WireSyncResp, build_remote_kv_client, spawn_topo_sync_loops,
  },
};
use hio::{Runtime, current_net_core, spawn_local, time::sleep};
use hio_chan::{MAsyncRx, MAsyncTx, mpmc::One};
use hio_quic_plain::{DcidRoute, PlainCfg, PlainEndpoint};
use hio_rpc::{CallBudget, CallOpts, RpcClient, RpcErr};
use hlc_clock::HlcTs;

use super::verify::{PostRejoinArgs, verify_post_rejoin};

pub(super) struct If37Ready {
  pub(super) target_sid: u64,
  pub(super) shards_11: Vec<(u64, u64, u64)>,
  pub(super) old_epoch: u64,
}

pub(super) struct PendingTxn {
  pub(super) key: Vec<u8>,
  pub(super) val: Vec<u8>,
  pub(super) txn_id: u64,
  pub(super) start_ts: HlcTs,
}

pub(super) struct CliThreadArgs {
  pub(super) w1: SocketAddr,
  pub(super) w2: SocketAddr,
  pub(super) w3: SocketAddr,
  pub(super) p10: SocketAddr,
  pub(super) p11: SocketAddr,
  pub(super) ready_tx: MAsyncTx<One<If37Ready>>,
  pub(super) takeover_tx: MAsyncTx<One<u64>>,
  pub(super) rejoined_rx: MAsyncRx<One<()>>,
  pub(super) done_tx: MAsyncTx<One<()>>,
}

pub(super) type CliJoinHandle = JoinHandle<Result<(u64, u64), String>>;

pub(super) fn spawn_cli_thread(args: CliThreadArgs) -> Result<CliJoinHandle, Box<dyn Error>> {
  let handle = ThreadBuilder::new()
    .stack_size(8 * 1024 * 1024)
    .spawn(move || run_cli_async(args).map_err(|err| err.to_string()))?;
  Ok(handle)
}

fn run_cli_async(args: CliThreadArgs) -> Result<(u64, u64), Box<dyn Error>> {
  let CliThreadArgs {
    w1,
    w2,
    w3,
    p10,
    p11,
    ready_tx,
    takeover_tx,
    rejoined_rx,
    done_tx,
  } = args;
  Runtime::new().expect("rt if37 cli").block_on(Box::pin(async move {
    let stop = Shutdown::new();
    let (client, ep, tracked) = build_remote_kv_client(98, &[w1, w2, w3], 0)
      .await
      .expect("build client");
    let sync_hs = spawn_topo_sync_loops(
      TopoSyncArgs {
        client: Rc::clone(&client),
        ep,
        self_node: NodeId(98),
        seed_addrs: vec![w1, w2, w3],
        tracked,
        local_topo: None,
      },
      &stop,
    )
    .expect("sync");
    let kv = NodeKvBackend::remote(RemoteKvStore::new(Rc::clone(&client)).expect("remote kv"));

    let (mut keys_by_shard, mut owners) = (BTreeMap::new(), BTreeMap::new());
    for i in 0..512_u32 {
      let k = format!("if37-probe-{i}").into_bytes();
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
    let (&target_sid, _) = owners
      .iter()
      .find(|&(_, &o)| o == NodeId(11))
      .expect("shard on 11");
    let (&other_sid, _) = owners
      .iter()
      .find(|&(_, &o)| o == NodeId(10))
      .expect("shard on 10");
    let k_target = keys_by_shard[&target_sid].clone();
    let old_epoch = kv.shard_fence(&k_target).expect("old fence").epoch.0;
    let old_snap = client.topo_snapshot();
    let old_inc_11 = old_snap
      .member_li
      .iter()
      .find(|m| m.id == NodeId(11))
      .expect("m11")
      .incarnation;
    let inc_10_init = old_snap
      .member_li
      .iter()
      .find(|m| m.id == NodeId(10))
      .expect("m10")
      .incarnation;

    let old_ep = PlainEndpoint::bind(
      current_net_core(),
      SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
      PlainCfg::new(DcidRoute::new(0, 13)),
    )
    .expect("old ep");
    let old_conn_11 = RpcClient::new(old_ep.connect(p11).await.expect("old conn 11"));
    let _: KvGetResp = old_conn_11
      .unary_with_opts(
        SVC_KV,
        M_GET,
        &KvGetReq {
          shard_id: target_sid,
          epoch: Some(old_epoch),
          key: k_target.clone(),
        },
        CallOpts::default().with_timeout(Duration::from_secs(2)),
      )
      .await
      .expect("old conn live pre-exit");

    let (rw_stop, confirmed, uncertain, tk_tx) = (
      Rc::new(Cell::new(false)),
      Rc::new(RefCell::new(Vec::<(Vec<u8>, Vec<u8>)>::new())),
      Rc::new(RefCell::new(Vec::<PendingTxn>::new())),
      Rc::new(RefCell::new(Some(takeover_tx))),
    );
    let next_txn_id = Rc::new(Cell::new(0x3700_0000_0000_0000_u64));
    let spawn_writer = |sid: u64, tag: &'static str, watch_takeover: bool| -> Result<_, Box<dyn Error>> {
      let (kv_w, client_w, rws, conf, unc, tk, txn_seq) = (
        kv.clone(),
        Rc::clone(&client),
        Rc::clone(&rw_stop),
        Rc::clone(&confirmed),
        Rc::clone(&uncertain),
        Rc::clone(&tk_tx),
        Rc::clone(&next_txn_id),
      );
      let static_router = ClusterRouter::new(NodeId(98), 8, TopoView::default())?;
      Ok(spawn_local(async move {
        let (mut seq, mut probe) = (0_u64, 0_u64);
        while !rws.get() {
          seq += 1;
          let k = loop {
            probe += 1;
            let cand = format!("if37-{tag}-{seq}-{probe}").into_bytes();
            if static_router.shard_for_key(&cand) == Ok(ShardId(sid)) {
              break cand;
            }
          };
          let v = format!("val-{tag}-{seq}").into_bytes();
          let fence = match kv_w.shard_fence(&k) {
            Ok(f) => f,
            Err(_) => {
              let _ = kv_w.get(&k, None, None).await;
              sleep(Duration::from_millis(50)).await;
              continue;
            }
          };
          let start_ts = match kv_w.begin(None).await {
            Ok(txn) => txn.start_ts(),
            Err(_) => {
              sleep(Duration::from_millis(50)).await;
              continue;
            }
          };
          let txn_id = {
            let id = txn_seq.get().wrapping_add(1);
            txn_seq.set(id);
            id
          };
          let prep_req = KvTxnPrepareReq {
            shard_id: fence.shard.0,
            epoch: Some(fence.epoch.0),
            txn_id,
            start_ms: start_ts.physical_ms,
            start_log: start_ts.logical,
            primary_key: k.clone(),
            is_primary: true,
            lock_ttl_ms: 5_000,
            item_li: vec![KvTxnPrepareItem::from_parts(
              k.clone(),
              WriteOp::Put(v.clone()),
              WriteCond::IfAbsent,
              0,
              start_ts,
            )],
          };
          let budget = CallBudget::from_timeout(client_w.timeout());
          let write_res = match client_w
            .txn_prepare_fenced(fence.owner, fence.shard, fence.epoch, prep_req, budget)
            .await
          {
            Ok(prep) => {
              let commit_req = KvTxnCommitReq {
                shard_id: fence.shard.0,
                epoch: Some(fence.epoch.0),
                txn_id,
                start_ms: start_ts.physical_ms,
                start_log: start_ts.logical,
                commit_ms: prep.observed_ms,
                commit_log: prep.observed_log,
              };
              client_w
                .txn_commit_fenced(
                  fence.owner,
                  fence.shard,
                  fence.epoch,
                  commit_req,
                  CallBudget::from_timeout(client_w.timeout()),
                )
                .await
                .map(|_| ())
            }
            Err(err) => Err(err),
          };
          match write_res {
            Ok(()) => {
              if let Ok(Some(got)) = kv_w.get(&k, None, None).await {
                assert_eq!(got, v);
              }
              conf.borrow_mut().push((k, v));
              if watch_takeover
                && fence.owner == NodeId(10)
                && fence.epoch.0 > old_epoch
                && let Some(tx) = tk.borrow_mut().take()
              {
                let _ = tx.try_send(fence.epoch.0);
              }
              sleep(Duration::from_millis(120)).await;
            }
            Err(_) => {
              unc.borrow_mut().push(PendingTxn {
                key: k,
                val: v,
                txn_id,
                start_ts,
              });
              sleep(Duration::from_millis(120)).await;
            }
          }
        }
      }))
    };
    let (wt, wo) = (
      spawn_writer(target_sid, "t", true)?,
      spawn_writer(other_sid, "o", false)?,
    );
    while confirmed.borrow().len() < 8 {
      sleep(Duration::from_millis(20)).await;
    }
    let shards_11: Vec<(u64, u64, u64)> = owners
      .iter()
      .filter(|&(_, &o)| o == NodeId(11))
      .map(|(&s, _)| {
        let f = kv
          .shard_fence(&keys_by_shard[&s])
          .expect("active shard 11 fence");
        (s, f.owner.0, f.epoch.0)
      })
      .collect();
    assert!(
      !shards_11.is_empty()
        && shards_11
          .iter()
          .all(|&(_, owner, epoch)| owner == 11 && epoch > 0),
      "active drain must bind exact owner and epoch: {shards_11:?}"
    );
    let _ = ready_tx.try_send(If37Ready {
      target_sid,
      shards_11,
      old_epoch,
    });

    let _ = rejoined_rx.recv().await;
    let mut new_inc_11 = 0_u64;
    for _ in 0..120 {
      let s = client.topo_snapshot();
      if let Some(m) = s.member_li.iter().find(|m| m.id == NodeId(11))
        && m.incarnation > old_inc_11
        && m.state == MemberState::Active
        && client.has_peer(NodeId(11))
      {
        new_inc_11 = m.incarnation;
        break;
      }
      sleep(Duration::from_millis(50)).await;
    }
    assert!(
      new_inc_11 > old_inc_11,
      "node 11 must rejoin with higher incarnation: {new_inc_11} vs {old_inc_11}"
    );
    sleep(Duration::from_millis(200)).await;
    rw_stop.set(true);
    wt.await.expect("writer target panicked");
    wo.await.expect("writer other panicked");

    // 1. Survivor restart count == 0.
    let cur_snap = client.topo_snapshot();
    let m10 = cur_snap
      .member_li
      .iter()
      .find(|m| m.id == NodeId(10))
      .expect("m10");
    assert_eq!(
      (m10.incarnation, m10.state),
      (inc_10_init, MemberState::Active),
      "surviving node 10 restarted"
    );

    // 2. Old connection from before exit/kill must close at the transport layer.
    // This is connection closure only, never an authorization verdict: reachable-server
    // authorization rejection is asserted separately against w1 and rejoined p11 below.
    let old_conn_res = old_conn_11
      .unary_with_opts::<_, KvGetResp>(
        SVC_KV,
        M_GET,
        &KvGetReq {
          shard_id: target_sid,
          epoch: Some(old_epoch),
          key: k_target.clone(),
        },
        CallOpts::default().with_timeout(Duration::from_millis(800)),
      )
      .await;
    assert!(
      matches!(
        old_conn_res,
        Err(RpcErr::Closed | RpcErr::Draining | RpcErr::Transport(_) | RpcErr::Timeout)
      ),
      "old connection must fail after exit/kill: {old_conn_res:?}"
    );

    // 3. Delayed old M_TOPO_ANNOUNCE with old_inc_11 must be rejected by witness.
    let w_ep = PlainEndpoint::bind(
      current_net_core(),
      SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
      PlainCfg::new(DcidRoute::new(0, 14)),
    )
    .expect("w ep");
    let w_rpc = RpcClient::new(w_ep.connect(w1).await.expect("conn w1"));
    let ep_wire = to_wire_endpoint_li(&single_endpoint_set(p11, NetClass::Private, PlaneMask::ALL)?);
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
      matches!(
        &ann_resp,
        WireSyncResp::Err { message }
          if message.as_str() == "invalid configuration: announcement contains an unpublished lease"
      ),
      "delayed old announce must be rejected for its unpublished lease: {ann_resp:?}"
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
    let stale_member_msg =
      format!("invalid configuration: stale member incarnation {old_inc_11} for node 11");
    assert!(
      matches!(
        &member_resp,
        WireSyncResp::Err { message }
          if message.as_str() == stale_member_msg.as_str()
      ),
      "stale incarnation alone must reject the announcement: {member_resp:?}"
    );
    let stale_hb: WireHeartbeatResp = w_rpc
      .unary_with_opts(
        SVC_TOPO,
        M_TOPO_HEARTBEAT,
        &WireHeartbeatReq {
          node_id: 11,
          incarnation: old_inc_11,
        },
        CallOpts::default().with_timeout(Duration::from_secs(3)),
      )
      .await
      .expect("stale hb rpc");
    assert!(
      !stale_hb.ok && stale_hb.reason == WireHeartbeatReject::StaleOrDownMember,
      "delayed old heartbeat must be rejected: {stale_hb:?}"
    );
    let stale_md = WireLifecycleReq::MarkDown {
      node_id: 11,
      incarnation: old_inc_11,
      now_ms: 1,
    };
    let md_resp: WireSyncResp = w_rpc
      .unary_with_opts(
        SVC_TOPO,
        M_TOPO_LIFECYCLE,
        &stale_md,
        CallOpts::default().with_timeout(Duration::from_secs(3)),
      )
      .await
      .expect("stale markdown rpc");
    let stale_md_msg = format!("invalid configuration: stale incarnation {old_inc_11} != {new_inc_11}");
    assert!(
      matches!(
        &md_resp,
        WireSyncResp::Err { message }
          if message.as_str() == stale_md_msg.as_str()
      ),
      "delayed old MarkDown must be rejected for its stale incarnation: {md_resp:?}"
    );

    let confirmed_li = mem::take(&mut *confirmed.borrow_mut());
    let uncertain_li = mem::take(&mut *uncertain.borrow_mut());
    verify_post_rejoin(PostRejoinArgs {
      client: &client,
      kv: &kv,
      old_ep: &old_ep,
      w_rpc: &w_rpc,
      p10,
      p11,
      k_target: &k_target,
      target_sid,
      old_epoch,
      new_inc_11,
      inc_10_init,
      confirmed_li: &confirmed_li,
      uncertain_li: &uncertain_li,
    })
    .await?;

    stop.trigger();
    for h in sync_hs {
      let _ = h.await;
    }
    let _ = done_tx.try_send(());
    Ok((old_inc_11, new_inc_11))
  }))
}
