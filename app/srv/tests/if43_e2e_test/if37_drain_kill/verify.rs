//! Post-rejoin routing, fencing, witness residue, and transaction convergence checks for IF37.

use core::{error::Error, time::Duration};
use std::{
  net::{IpAddr, Ipv4Addr, SocketAddr},
  rc::Rc,
  time::Instant,
};

use anydb_cluster_route::ClusterRouter;
use anydb_cluster_topo::{OverrideReason, OwnerOverride, TopoView, single_endpoint_set};
use anydb_kv_rpc::{
  KvGetReq, KvGetResp, KvRpcClient, KvRpcErr, KvTxnAbortReq, M_GET, SVC_KV, TXN_STATUS_ABORTED,
  TXN_STATUS_COMMITTED, TXN_STATUS_PENDING, TXN_STATUS_UNKNOWN, decode_err,
};
use anydb_kv_shard::lease_rpc::{
  LeaseRpcResp, LeaseViewReq, M_LEASE_VIEW, SVC_LEASE, WireLeaseView,
};
use anydb_spi_cluster::{MemberState, NodeRoleMask};
use anydb_spi_kv::{KvErr, KvStore, ShardFence, WriteCond, WriteItem, WriteOp};
use anydb_spi_type::{DeadlineMs, Epoch, NetClass, NodeId, PlaneMask, ShardId};
use anydb_srv::server::{
  kv_adapter::{NodeKvBackend, NodeLocalKv, RemoteKvStore},
  node_topo::{M_SHARD_DRAIN, SVC_TOPO, ShardCtrlReq, ShardCtrlResp, ShardDrainReq},
};
use hio::{PlatDriver, current_net_core, time::sleep};
use hio_quic_plain::{DcidRoute, PlainCfg, PlainEndpoint};
use hio_rpc::{CallOpts, RpcClient, RpcErr};

use super::client::PendingTxn;
use crate::common::{assert_confirmed_no_duplicate, wait_shard_fence_retry};

pub(super) struct PostRejoinArgs<'a> {
  pub(super) client: &'a Rc<KvRpcClient<PlatDriver, NodeLocalKv>>,
  pub(super) kv: &'a NodeKvBackend,
  pub(super) old_ep: &'a PlainEndpoint<PlatDriver>,
  pub(super) w_rpc: &'a RpcClient<PlatDriver>,
  pub(super) p10: SocketAddr,
  pub(super) p11: SocketAddr,
  pub(super) k_target: &'a [u8],
  pub(super) target_sid: u64,
  pub(super) old_epoch: u64,
  pub(super) new_inc_11: u64,
  pub(super) inc_10_init: u64,
  pub(super) confirmed_li: &'a [(Vec<u8>, Vec<u8>)],
  pub(super) uncertain_li: &'a [PendingTxn],
}

pub(super) async fn verify_post_rejoin(ctx: PostRejoinArgs<'_>) -> Result<(), Box<dyn Error>> {
  let PostRejoinArgs {
    client,
    kv,
    old_ep,
    w_rpc,
    p10,
    p11,
    k_target,
    target_sid,
    old_epoch,
    new_inc_11,
    inc_10_init,
    confirmed_li,
    uncertain_li,
  } = ctx;
  let cur_snap = client.topo_snapshot();
  let k_target_vec = k_target.to_vec();

  // 4. Delayed stale routing hint must be ignored.
  let mut check_router = ClusterRouter::new(NodeId(97), 8, TopoView::default())?;
  let _ = check_router.install_snapshot(&cur_snap)?;
  check_router.apply_stale_hint(ShardId(target_sid), NodeId(11), Epoch::new(old_epoch), None)?;
  let rt_after_hint = check_router.route(k_target, DeadlineMs(1))?;
  assert!(
    rt_after_hint.owner == NodeId(10) && rt_after_hint.shard_epoch.is_some_and(|e| e.0 > old_epoch),
    "stale hint redirected route: {rt_after_hint:?}"
  );

  // 5. All stale writes must return KvErr::StaleEpoch or KvErr::NotOwner (never generic disconnect).
  let cur_fence = wait_shard_fence_retry(kv, k_target)
    .await
    .expect("current handoff fence");
  assert!(
    cur_fence.shard == ShardId(target_sid)
      && cur_fence.owner == NodeId(10)
      && cur_fence.epoch.0 > old_epoch,
    "target shard must already be owned by node 10 after handoff: {cur_fence:?}"
  );
  let stale_f_11 = ShardFence::new(ShardId(target_sid), NodeId(11), Epoch::new(old_epoch));
  let r_not_owner = kv
    .write_batch(
      &[stale_f_11],
      &[WriteItem {
        key: k_target_vec.clone(),
        op: WriteOp::Put(b"stale1".to_vec()),
        cond: WriteCond::None,
      }],
      None,
    )
    .await;
  assert!(
    matches!(r_not_owner, Err(KvErr::NotOwner { expected, actual }) if expected == cur_fence.owner && actual == NodeId(11)),
    "expected NotOwner({}, 11), got {r_not_owner:?}",
    cur_fence.owner
  );
  let stale_f_10 = ShardFence::new(ShardId(target_sid), NodeId(10), Epoch::new(old_epoch));
  let r_stale_ep = kv
    .write_batch(
      &[stale_f_10],
      &[WriteItem {
        key: k_target_vec.clone(),
        op: WriteOp::Put(b"stale2".to_vec()),
        cond: WriteCond::None,
      }],
      None,
    )
    .await;
  assert!(
    matches!(r_stale_ep, Err(KvErr::StaleEpoch { expected, actual }) if expected == cur_fence.epoch && actual.0 == old_epoch),
    "expected StaleEpoch({}, {old_epoch}), got {r_stale_ep:?}",
    cur_fence.epoch
  );

  let mut stale_tv = TopoView::default();
  let _ = stale_tv.join_member(
    NodeId(10),
    inc_10_init,
    single_endpoint_set(p10, NetClass::Private, PlaneMask::ALL)?,
    NodeRoleMask::DATA,
    DeadlineMs(1),
  );
  let _ = stale_tv.activate_member(NodeId(10), inc_10_init, NodeRoleMask::DATA, DeadlineMs(2));
  let sv = stale_tv.ver();
  let _ = stale_tv.set_shard_override_at_ver(
    ShardId(target_sid),
    OwnerOverride {
      owner: NodeId(10),
      epoch: Epoch::new(old_epoch),
      expire_ms: None,
      reason: OverrideReason::Failover,
    },
    sv,
  );
  let stale_cli = Rc::new(KvRpcClient::new(
    ClusterRouter::new(NodeId(96), 8, stale_tv)?,
    NodeLocalKv::default(),
    Duration::from_secs(2),
    1,
  ));
  let _ = stale_cli.add_peer(
    NodeId(10),
    RpcClient::new(old_ep.connect(p10).await.expect("conn p10")),
  );
  let stale_kv = NodeKvBackend::remote(RemoteKvStore::new(stale_cli)?);
  let r_srv_stale = stale_kv
    .write_batch(
      &[stale_f_10],
      &[WriteItem {
        key: k_target_vec.clone(),
        op: WriteOp::Put(b"stale3".to_vec()),
        cond: WriteCond::None,
      }],
      None,
    )
    .await;
  assert!(
    matches!(r_srv_stale, Err(KvErr::StaleEpoch { expected, actual }) if expected == cur_fence.epoch && actual.0 == old_epoch),
    "server must reject stale epoch with StaleEpoch({}, {old_epoch}), got {r_srv_stale:?}",
    cur_fence.epoch
  );

  // Reachable rejoined node 11 must answer stale authorization with an explicit rejection.
  let rejoin_ep = PlainEndpoint::bind(
    current_net_core(),
    SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0),
    PlainCfg::new(DcidRoute::new(0, 16)),
  )
  .expect("rejoin ep");
  let p11_rpc = RpcClient::new(
    rejoin_ep
      .connect(p11)
      .await
      .expect("reachable rejoin conn 11"),
  );
  let mut stale_11_tv = TopoView::default();
  let _ = stale_11_tv.join_member(
    NodeId(11),
    new_inc_11,
    single_endpoint_set(p11, NetClass::Private, PlaneMask::ALL)?,
    NodeRoleMask::DATA,
    DeadlineMs(1),
  );
  let _ = stale_11_tv.activate_member(NodeId(11), new_inc_11, NodeRoleMask::DATA, DeadlineMs(2));
  let sv11 = stale_11_tv.ver();
  let _ = stale_11_tv.set_shard_override_at_ver(
    ShardId(target_sid),
    OwnerOverride {
      owner: NodeId(11),
      epoch: Epoch::new(old_epoch),
      expire_ms: None,
      reason: OverrideReason::Failover,
    },
    sv11,
  );
  let stale_11_cli = Rc::new(KvRpcClient::new(
    ClusterRouter::new(NodeId(94), 8, stale_11_tv)?,
    NodeLocalKv::default(),
    Duration::from_secs(3),
    1,
  ));
  let _ = stale_11_cli.add_peer(
    NodeId(11),
    RpcClient::new(rejoin_ep.connect(p11).await.expect("rejoin conn 11")),
  );
  let stale_11_kv = NodeKvBackend::remote(RemoteKvStore::new(stale_11_cli)?);
  let r_p11_auth = stale_11_kv
    .write_batch(
      &[stale_f_11],
      &[WriteItem {
        key: k_target_vec.clone(),
        op: WriteOp::Put(b"stale4".to_vec()),
        cond: WriteCond::None,
      }],
      None,
    )
    .await;
  assert!(
    matches!(r_p11_auth, Err(KvErr::StaleEpoch { expected, actual }) if expected == Epoch::new(0) && actual == Epoch::new(0)),
    "rejoined node 11 must reject stale authorization with the NotHeld-derived StaleEpoch(0, 0), got {r_p11_auth:?}"
  );
  let raw_stale_auth = p11_rpc
    .unary_with_opts::<_, KvGetResp>(
      SVC_KV,
      M_GET,
      &KvGetReq {
        shard_id: target_sid,
        epoch: Some(old_epoch),
        key: k_target_vec.clone(),
      },
      CallOpts::default().with_timeout(Duration::from_secs(2)),
    )
    .await;
  match raw_stale_auth {
    Err(RpcErr::Status { code, msg }) => {
      let err = decode_err(code, &msg);
      assert_eq!(
        err,
        KvRpcErr::NotHeld(ShardId(target_sid)),
        "reachable rejoined node 11 must reject stale epoch with the exact NotHeld reason: {err:?}"
      );
    }
    other => {
      return Err(
        format!(
          "reachable rejoined node 11 must return an application status for stale epoch, got {other:?}"
        )
        .into(),
      );
    }
  }

  // A delayed drain for the pre-exit ownership must be refused by the reachable rejoined node.
  let stale_drain: ShardCtrlResp = p11_rpc
    .unary_with_opts(
      SVC_TOPO,
      M_SHARD_DRAIN,
      &ShardDrainReq {
        shard_id: target_sid,
        expected_owner: 11,
        expected_epoch: old_epoch,
      },
      CallOpts::default().with_timeout(Duration::from_secs(5)),
    )
    .await
    .expect("stale drain rpc");
  let not_held_err = format!("invalid configuration: shard {target_sid} not held on this node");
  assert!(
    !stale_drain.ok && stale_drain.err == not_held_err,
    "rejoined node 11 must refuse delayed drain with the exact not-held reason: {stale_drain:?}"
  );
  // Missing fields, wrong owner, stale epoch, and replay against the new owner must revoke zero grants.
  let missing_drain = p11_rpc
    .unary_with_opts::<_, ShardCtrlResp>(
      SVC_TOPO,
      M_SHARD_DRAIN,
      &ShardCtrlReq {
        shard_id: target_sid,
      },
      CallOpts::default().with_timeout(Duration::from_secs(5)),
    )
    .await;
  assert!(
    matches!(&missing_drain, Err(RpcErr::Status { code, msg }) if *code == 400 && &**msg == "bad shard drain req"),
    "drain without owner/epoch fields must be rejected with the exact bad-req reason: {missing_drain:?}"
  );
  let p10_rpc = RpcClient::new(rejoin_ep.connect(p10).await.expect("drain conn 10"));
  let replay_new_owner: ShardCtrlResp = p10_rpc
    .unary_with_opts(
      SVC_TOPO,
      M_SHARD_DRAIN,
      &ShardDrainReq {
        shard_id: target_sid,
        expected_owner: 11,
        expected_epoch: old_epoch,
      },
      CallOpts::default().with_timeout(Duration::from_secs(5)),
    )
    .await
    .expect("replay drain rpc");
  let owner_mismatch_err = format!(
    "invalid configuration: shard {target_sid} drain owner mismatch: expected 11, local 10"
  );
  assert!(
    !replay_new_owner.ok && replay_new_owner.err == owner_mismatch_err,
    "new owner 10 must refuse delayed (11, {old_epoch}) drain with the exact owner-mismatch reason: {replay_new_owner:?}"
  );
  let stale_epoch_drain: ShardCtrlResp = p10_rpc
    .unary_with_opts(
      SVC_TOPO,
      M_SHARD_DRAIN,
      &ShardDrainReq {
        shard_id: target_sid,
        expected_owner: 10,
        expected_epoch: old_epoch,
      },
      CallOpts::default().with_timeout(Duration::from_secs(5)),
    )
    .await
    .expect("stale epoch drain rpc");
  let stale_epoch_err = format!(
    "invalid configuration: shard {target_sid} stale drain epoch: expected {old_epoch}, current {}",
    cur_fence.epoch.0
  );
  assert!(
    !stale_epoch_drain.ok && stale_epoch_drain.err == stale_epoch_err,
    "new owner 10 must refuse stale-epoch drain with the exact stale-epoch reason: {stale_epoch_drain:?}"
  );

  // Rejected stale requests must leave the rejoined member active and the authoritative view intact.
  let post_snap = client.topo_snapshot();
  let m11_post = post_snap
    .member_li
    .iter()
    .find(|m| m.id == NodeId(11))
    .expect("m11 post");
  assert_eq!(
    (m11_post.incarnation, m11_post.state),
    (new_inc_11, MemberState::Active),
    "rejoined node 11 must stay active: {m11_post:?}"
  );
  let mut post_router = ClusterRouter::new(NodeId(92), 8, TopoView::default())?;
  let _ = post_router.install_snapshot(&post_snap)?;
  let post_rt = post_router.route(k_target, DeadlineMs(1))?;
  assert!(
    post_rt.owner == NodeId(10) && post_rt.shard_epoch.is_some_and(|e| e.0 > old_epoch),
    "target shard must stay on node 10 after rejected stale requests: {post_rt:?}"
  );

  // 6. Zero old lease residue on witness.
  for sid in 0..8_u64 {
    let mut last_lv = None;
    for _ in 0..80 {
      let v: Option<WireLeaseView> = match w_rpc
        .unary_with_opts(
          SVC_LEASE,
          M_LEASE_VIEW,
          &LeaseViewReq {
            shard: sid,
            sync: true,
          },
          CallOpts::default().with_timeout(Duration::from_secs(3)),
        )
        .await
        .expect("view")
      {
        LeaseRpcResp::View(v) => v,
        other => return Err(format!("unexpected view: {other:?}").into()),
      };
      last_lv = v;
      if !v.is_some_and(|lv| lv.owner == Some(11) && lv.epoch <= old_epoch) {
        break;
      }
      sleep(Duration::from_millis(100)).await;
    }
    if let Some(lv) = last_lv {
      assert!(
        !(lv.owner == Some(11) && lv.epoch <= old_epoch),
        "stale lease residue on shard {sid}: {lv:?}"
      );
      if sid == target_sid {
        assert!(
          lv.owner == Some(10) && lv.epoch > old_epoch,
          "target shard lease mismatch: {lv:?}"
        );
      }
    }
  }

  // 7. Zero confirmed write loss, zero duplicates, and every uncertain write converges cleanly.
  assert_eq!(
    wait_shard_fence_retry(kv, k_target)
      .await
      .expect("final fence")
      .owner,
    NodeId(10)
  );
  for (k, v) in confirmed_li {
    assert_eq!(
      kv.get(k, None, None).await.expect("read confirmed"),
      Some(v.clone()),
      "confirmed write lost"
    );
  }
  assert_confirmed_no_duplicate(kv, confirmed_li).await;
  for pending in uncertain_li {
    let mut decided = None;
    let mut last_err = None;
    let deadline = Instant::now() + Duration::from_secs(20);
    while Instant::now() < deadline {
      let now_ms = hio_exec::try_now_ms().expect("monotonic clock for txn decision");
      match client
        .txn_status(
          &pending.key,
          pending.txn_id,
          pending.start_ts.physical_ms,
          pending.start_ts.logical,
          now_ms,
        )
        .await
      {
        Ok(resp) if resp.status == TXN_STATUS_COMMITTED || resp.status == TXN_STATUS_ABORTED => {
          decided = Some(resp.status);
          break;
        }
        Ok(resp) if resp.status == TXN_STATUS_UNKNOWN => {
          // No durable transaction record exists on the authoritative shard.
          decided = Some(TXN_STATUS_UNKNOWN);
          break;
        }
        Ok(resp) if resp.status == TXN_STATUS_PENDING => {
          let abort_req = KvTxnAbortReq {
            shard_id: 0,
            epoch: None,
            txn_id: pending.txn_id,
            start_ms: pending.start_ts.physical_ms,
            start_log: pending.start_ts.logical,
            primary_key: pending.key.clone(),
          };
          match client.txn_abort(&pending.key, abort_req, now_ms).await {
            Ok(()) => {
              decided = Some(TXN_STATUS_ABORTED);
              break;
            }
            Err(KvRpcErr::Conflict) => {
              last_err = Some(String::from("pending commit outran abort"));
            }
            Err(err) => {
              last_err = Some(err.to_string());
            }
          }
          sleep(Duration::from_millis(100)).await;
        }
        Ok(resp) => {
          return Err(
            format!(
              "unexpected txn status {} for {:?}",
              resp.status, pending.key
            )
            .into(),
          );
        }
        Err(err) => {
          last_err = Some(err.to_string());
          sleep(Duration::from_millis(100)).await;
        }
      }
    }
    match decided {
      Some(status) if status == TXN_STATUS_COMMITTED => {
        let got = kv
          .get(&pending.key, None, None)
          .await
          .expect("read committed pending write");
        assert_eq!(
          got.as_ref(),
          Some(&pending.val),
          "committed pending write lost: {:?}",
          pending.key
        );
      }
      Some(status) if status == TXN_STATUS_ABORTED || status == TXN_STATUS_UNKNOWN => {
        let got = kv
          .get(&pending.key, None, None)
          .await
          .expect("read aborted pending write");
        assert_eq!(
          got, None,
          "aborted pending write left a value: {:?}",
          pending.key
        );
      }
      Some(status) => {
        return Err(format!("unexpected pending decision {status} for {:?}", pending.key).into());
      }
      None => {
        return Err(
          format!(
            "pending write did not converge for {:?}: {}",
            pending.key,
            last_err.as_deref().unwrap_or("deadline")
          )
          .into(),
        );
      }
    }
  }
  // The post-handoff grant must serve fresh writes and reads after the stale replays.
  let mut new_grant_val = None;
  for i in 0..40_u32 {
    let Ok(fence) = kv.shard_fence(k_target) else {
      sleep(Duration::from_millis(50)).await;
      continue;
    };
    assert_eq!(fence.owner, NodeId(10), "target shard must stay on node 10");
    let val = format!("if37-new-grant-{i}").into_bytes();
    if kv
      .write_batch(
        &[fence],
        &[WriteItem {
          key: k_target_vec.clone(),
          op: WriteOp::Put(val.clone()),
          cond: WriteCond::None,
        }],
        None,
      )
      .await
      .is_ok()
    {
      new_grant_val = Some(val);
      break;
    }
    sleep(Duration::from_millis(50)).await;
  }
  let new_grant_val = new_grant_val.expect("new grant write must succeed");
  assert_eq!(
    kv.get(k_target, None, None).await.expect("read new grant"),
    Some(new_grant_val),
    "new grant must read back"
  );
  Ok(())
}
