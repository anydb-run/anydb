//! Atomic member announcements and fenced shard publication across witness restarts.

use std::{fs, net::SocketAddr, time::Duration};

use anydb_cluster_topo::TopoSnapshot;
use anydb_net::Shutdown;
use anydb_spi_cluster::{MemberState, NodeRoleMask};
use anydb_spi_type::{Epoch, Locality, NodeId, ShardId};
use anydb_srv::{
  error::Error as SrvError,
  server::{
    node_topo::{
      M_TOPO_ALLOC_INC, M_TOPO_ANNOUNCE, M_TOPO_LIFECYCLE, M_TOPO_REMOVE_GRANT_AT_EPOCH,
      M_TOPO_SHARD_OP, M_TOPO_SNAPSHOT, MemberUpdate, NodeTopoCoord, SVC_TOPO, WireAllocIncReq,
      WireAllocIncResp, WireAnnounceReq, WireLifecycleReq, WireShardGrant, WireShardOpReq,
      WireSnapReq, WireSyncResp, fetch_snapshot_from_seeds,
    },
    node_witness::{
      WitnessBootOpts, WitnessRelayMesh, boot_node_witness_with_relay_and_cluster_identity,
    },
  },
};
use hio::Runtime;
use hio_rpc::RpcClient;

use super::{
  support::{
    ep_str, ep_wire, free_peer_block_3, loc_w, loopback_ep, mk_witness_cfg, witness_test_dir,
  },
  witness_and_sync::{admit_pair, publish, revoke},
};

fn grant(shard_id: u64, epoch: u64) -> WireShardGrant {
  WireShardGrant {
    shard_id,
    owner: 11,
    epoch,
  }
}

#[test]
fn if149_rejected_announce_preserves_member_grant_and_watermark() {
  Runtime::new().unwrap().block_on(Box::pin(async {
    let stop = Shutdown::new();
    let coord = NodeTopoCoord::new(8);
    let _actor = coord.spawn_actor(&stop).unwrap();
    let id = NodeId(11);
    let endpoint_li = ep_str("127.0.0.1:19111");
    let incarnation = coord
      .allocate_incarnation(
        id,
        (Locality::default(), endpoint_li.clone()),
        NodeRoleMask::DATA,
        NodeRoleMask::EMPTY,
        false,
      )
      .await
      .unwrap();
    let active = MemberUpdate {
      id,
      incarnation,
      locality: Locality::default(),
      endpoint_li,
      roles: NodeRoleMask::DATA,
      ready_roles: NodeRoleMask::DATA,
      active: true,
    };
    let drain = MemberUpdate {
      active: false,
      ..active.clone()
    };
    let reject = async |update, grant_li| {
      let before = coord.snapshot().await.unwrap();
      // A rejected request must not even resize the shard space.
      let result = coord.authoritative_announce(update, grant_li, 16).await;
      assert!(matches!(&result, Err(SrvError::Invalid(_))), "{result:?}");
      assert_eq!(coord.snapshot().await.unwrap(), before);
    };
    for second in [2, 1, 3] {
      reject(
        active.clone(),
        vec![grant(2, 2), grant(3, 1), grant(2, second)],
      )
      .await;
    }
    reject(
      MemberUpdate {
        roles: NodeRoleMask::QUERY,
        ready_roles: NodeRoleMask::QUERY,
        ..active.clone()
      },
      Vec::new(),
    )
    .await;

    let (_, snap) = coord
      .authoritative_announce(active.clone(), vec![grant(2, 2), grant(3, 1)], 8)
      .await
      .unwrap();
    assert_eq!(snap.member_li[0].state, MemberState::Active);
    assert_eq!(
      snap.shard_max_epoch_li,
      [(ShardId(2), Epoch(2)), (ShardId(3), Epoch(1))]
    );
    let current = vec![grant(2, 2), grant(3, 1)];
    reject(active.clone(), current.clone()).await;
    let moved = MemberUpdate {
      endpoint_li: ep_str("127.0.0.1:19112"),
      ..active.clone()
    };
    assert!(matches!(
      coord.authoritative_announce(moved, current, 8).await,
      Err(SrvError::Invalid(_))
    ));
    assert_eq!(coord.snapshot().await.unwrap().1, snap);
    reject(active.clone(), vec![grant(4, 1), grant(2, 1)]).await;
    reject(drain.clone(), vec![grant(4, 1)]).await;

    let (_, snap) = coord
      .authoritative_announce(drain.clone(), Vec::new(), 8)
      .await
      .unwrap();
    assert_eq!(snap.member_li[0].state, MemberState::Draining);
    assert!(snap.shard_override_li.is_empty());
    let retried = coord
      .authoritative_announce(drain.clone(), Vec::new(), 8)
      .await
      .unwrap();
    assert_eq!(retried, (8, snap));
    reject(active.clone(), vec![grant(2, 3)]).await;
    reject(drain, vec![grant(2, 3)]).await;
    coord.mark_down_member(id, incarnation).await.unwrap();
    reject(active.clone(), vec![grant(2, 3)]).await;

    let (_, snap) = coord
      .authoritative_announce(
        MemberUpdate {
          incarnation: incarnation + 1,
          ..active
        },
        vec![grant(2, 3)],
        8,
      )
      .await
      .unwrap();
    assert_eq!(snap.member_li[0].incarnation, incarnation + 1);
    assert_eq!(snap.member_li[0].state, MemberState::Active);
    assert_eq!(
      coord.shard_owner(ShardId(2)).await.unwrap(),
      Some((id, Some(Epoch(3))))
    );
    stop.trigger();
  }));
}

#[test]
fn if149_witness_replays_rejection_and_valid_multi_shard_announce() {
  let dir = witness_test_dir("atomic-announce");
  let peer = free_peer_block_3();
  let addr = SocketAddr::new(peer.ip(), peer.port() + 2);
  let (cfg, roles) = mk_witness_cfg(&dir, peer);
  let mut saved = None;
  for restart in [false, true] {
    Runtime::new().unwrap().block_on(Box::pin(async {
      let stop = Shutdown::new();
      let wh = boot_node_witness_with_relay_and_cluster_identity(
        &cfg,
        roles,
        WitnessBootOpts {
          node_id: 1,
          core_idx: 0,
          relay: Some(WitnessRelayMesh::new(1)),
          cluster_identity: None,
        },
        &stop,
      )
      .await
      .unwrap()
      .unwrap();
      let ep = loopback_ep(8);
      let rpc = RpcClient::new(ep.connect(addr).await.unwrap());
      let announce = async |grant_li| {
        rpc
          .unary::<WireAnnounceReq, WireSyncResp>(
            SVC_TOPO,
            M_TOPO_ANNOUNCE,
            &WireAnnounceReq {
              id: 11,
              incarnation: 1,
              locality: loc_w(),
              endpoint_li: ep_wire("127.0.0.1:19511"),
              roles: NodeRoleMask::DATA.raw(),
              ready_roles: NodeRoleMask::DATA.raw(),
              active: true,
              grant_li,
            },
            Some(Duration::from_secs(5)),
          )
          .await
          .unwrap()
      };
      if !restart {
        for sid in [2, 3, 4] {
          publish(&rpc, sid, 11, 1).await;
        }
        let before = fetch_snapshot_from_seeds(&[addr], 0).await.unwrap();
        let failed = announce(vec![grant(2, 1), grant(2, 1)]).await;
        let WireSyncResp::Err { message } = failed else {
          panic!("duplicate grant accepted: {failed:?}");
        };
        assert!(message.contains("duplicate announce shard"), "{message}");
        assert_eq!(fetch_snapshot_from_seeds(&[addr], 0).await.unwrap(), before);
        let accepted = announce(vec![grant(2, 1), grant(3, 1)]).await;
        let WireSyncResp::Snapshot {
          ver,
          shard_count,
          snap,
        } = accepted
        else {
          panic!("valid grants rejected: {accepted:?}");
        };
        let snap = TopoSnapshot::from_wire(snap).unwrap();
        assert_eq!(snap.ver.0, ver);
        assert_eq!(snap.member_li[0].state, MemberState::Active);
        assert_eq!(snap.shard_override_li.len(), 2);
        for (sid, (shard, entry, _)) in [2, 3].into_iter().zip(&snap.shard_override_li) {
          assert_eq!(
            (*shard, entry.owner, entry.epoch),
            (ShardId(sid), NodeId(11), Epoch(1))
          );
        }
        saved = Some((shard_count, snap));
      }
      // The client did not receive the successful reply and resends the same packet.
      let repeated = announce(vec![grant(2, 1), grant(3, 1)]).await;
      let WireSyncResp::Snapshot {
        ver,
        shard_count,
        snap,
      } = repeated
      else {
        panic!("committed announcement retry rejected: {repeated:?}");
      };
      let expected = saved.as_ref().unwrap();
      assert_eq!(ver, expected.1.ver.0);
      assert_eq!(
        &(shard_count, TopoSnapshot::from_wire(snap).unwrap()),
        expected
      );
      for invalid in [
        vec![grant(2, 1), grant(2, 1)],
        vec![grant(4, 1), grant(2, 1)],
      ] {
        assert!(matches!(announce(invalid).await, WireSyncResp::Err { .. }));
      }
      assert_no_delta(&rpc, ver, shard_count).await;
      assert_eq!(
        &fetch_snapshot_from_seeds(&[addr], 0).await.unwrap(),
        saved.as_ref().unwrap()
      );
      stop.trigger();
      let _ = wh.await;
    }));
  }
  let _ = fs::remove_dir_all(dir);
}

#[test]
fn if210_only_matching_grant_removal_commits_once_across_restart() {
  use hio_rpc::RpcErr;

  let dir = witness_test_dir("conditional-clear");
  let peer_base = free_peer_block_3();
  let addr = SocketAddr::new(peer_base.ip(), peer_base.port() + 2);
  let (cfg, roles) = mk_witness_cfg(&dir, peer_base);
  let before_restart = Runtime::new().unwrap().block_on(Box::pin(async {
    let stop = Shutdown::new();
    let wh = boot_node_witness_with_relay_and_cluster_identity(
      &cfg,
      roles,
      WitnessBootOpts {
        node_id: 1,
        core_idx: 0,
        relay: Some(WitnessRelayMesh::new(1)),
        cluster_identity: None,
      },
      &stop,
    )
    .await
    .unwrap()
    .unwrap();
    let ep = loopback_ep(8);
    let rpc = RpcClient::new(ep.connect(addr).await.unwrap());
    admit_pair(&rpc).await;
    let apply = async |method, owner, epoch, remove| {
      let req = WireShardOpReq {
        shard_id: 0,
        owner,
        epoch,
        remove,
      };
      rpc
        .unary::<_, WireSyncResp>(SVC_TOPO, method, &req, Some(Duration::from_secs(5)))
        .await
    };
    let commit = async |method, owner, epoch, remove| {
      let response = apply(method, owner, epoch, remove).await.unwrap();
      assert!(
        matches!(response, WireSyncResp::Snapshot { .. }),
        "{response:?}"
      );
      fetch_snapshot_from_seeds(&[addr], 0).await.unwrap().1
    };
    let clear = M_TOPO_REMOVE_GRANT_AT_EPOCH;
    let seq = publish(&rpc, 0, 11, 1).await;
    let first = commit(M_TOPO_SHARD_OP, 11, 1, false).await;
    revoke(&rpc, 11, 1, seq).await;
    let seq = publish(&rpc, 0, 11, 2).await;
    revoke(&rpc, 11, 2, seq).await;
    let seq = publish(&rpc, 0, 11, 3).await;
    let newer = commit(M_TOPO_SHARD_OP, 11, 3, false).await;
    assert_eq!(newer.ver.0, first.ver.0 + 1);
    assert_eq!(commit(clear, 11, 1, true).await, newer);
    assert_eq!(commit(M_TOPO_SHARD_OP, 11, 1, true).await, newer);
    revoke(&rpc, 11, 3, seq).await;
    publish(&rpc, 0, 12, 4).await;
    let moved = commit(M_TOPO_SHARD_OP, 12, 4, false).await;
    assert_eq!(commit(clear, 11, 4, true).await, moved);
    assert_eq!(commit(clear, 11, 3, true).await, moved);
    for (method, epoch, remove) in [
      (clear, 0, true),
      (clear, 4, false),
      (M_TOPO_SHARD_OP, 0, true),
    ] {
      assert!(matches!(
        apply(method, 12, epoch, remove).await,
        Err(RpcErr::Status { code: 400, .. })
      ));
    }
    assert_eq!(
      fetch_snapshot_from_seeds(&[addr], 0).await.unwrap().1,
      moved
    );
    let cleared = commit(clear, 12, 4, true).await;
    assert_eq!(cleared.ver.0, moved.ver.0 + 1);
    assert!(cleared.shard_override_li.is_empty());
    assert!(cleared.shard_max_epoch_li.contains(&(ShardId(0), Epoch(4))));
    assert_eq!(commit(clear, 12, 4, true).await, cleared);
    stop.trigger();
    let _ = wh.await;
    cleared
  }));
  Runtime::new().unwrap().block_on(Box::pin(async {
    let stop = Shutdown::new();
    let wh = boot_node_witness_with_relay_and_cluster_identity(
      &cfg,
      roles,
      WitnessBootOpts {
        node_id: 1,
        core_idx: 0,
        relay: Some(WitnessRelayMesh::new(1)),
        cluster_identity: None,
      },
      &stop,
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(
      fetch_snapshot_from_seeds(&[addr], 0).await.unwrap().1,
      before_restart
    );
    stop.trigger();
    let _ = wh.await;
  }));
  let _ = fs::remove_dir_all(&dir);
}

#[test]
fn if232_revoked_lease_cannot_be_announced_late_after_restart() {
  let dir = witness_test_dir("late-grant");
  let peer = free_peer_block_3();
  let addr = SocketAddr::new(peer.ip(), peer.port() + 2);
  let (cfg, roles) = mk_witness_cfg(&dir, peer);
  let mut saved = None;
  for restart in [false, true] {
    Runtime::new().unwrap().block_on(Box::pin(async {
      let stop = Shutdown::new();
      let wh = boot_node_witness_with_relay_and_cluster_identity(
        &cfg,
        roles,
        WitnessBootOpts {
          node_id: 1,
          core_idx: 0,
          relay: Some(WitnessRelayMesh::new(1)),
          cluster_identity: None,
        },
        &stop,
      )
      .await
      .unwrap()
      .unwrap();
      let ep = loopback_ep(8);
      let rpc = RpcClient::new(ep.connect(addr).await.unwrap());
      let timeout = Some(Duration::from_secs(5));
      let apply = async |owner, epoch, remove| {
        let method = if remove {
          M_TOPO_REMOVE_GRANT_AT_EPOCH
        } else {
          M_TOPO_SHARD_OP
        };
        let response: WireSyncResp = rpc
          .unary(
            SVC_TOPO,
            method,
            &WireShardOpReq {
              shard_id: 0,
              owner,
              epoch,
              remove,
            },
            timeout,
          )
          .await
          .unwrap();
        assert!(
          matches!(response, WireSyncResp::Snapshot { .. }),
          "{response:?}"
        );
        fetch_snapshot_from_seeds(&[addr], 0).await.unwrap().1
      };
      if !restart {
        admit_pair(&rpc).await;
        let seq = publish(&rpc, 0, 11, 1).await;
        revoke(&rpc, 11, 1, seq).await;
        saved = Some(apply(11, 1, true).await);
      }
      let cleared = saved.as_ref().unwrap();
      assert!(cleared.shard_override_li.is_empty());
      assert_eq!(
        &fetch_snapshot_from_seeds(&[addr], 0).await.unwrap().1,
        cleared
      );
      assert_eq!(
        &apply(11, 1, false).await,
        cleared,
        "late first announcement"
      );
      assert_eq!(&apply(11, u64::MAX, true).await, cleared);
      if restart {
        publish(&rpc, 0, 12, 2).await;
        assert_eq!(&apply(11, 2, false).await, cleared);
        let active = apply(12, 2, false).await;
        assert_eq!(active.ver.0, cleared.ver.0 + 1);
        assert_eq!(active.shard_override_li.len(), 1);
        assert_eq!(apply(11, 1, true).await, active);
      }
      stop.trigger();
      let _ = wh.await;
    }));
  }
  let _ = fs::remove_dir_all(&dir);
}

async fn assert_no_delta(rpc: &RpcClient<hio::PlatDriver>, ver: u64, shard_count: u32) {
  let delta: WireSyncResp = rpc
    .unary(
      SVC_TOPO,
      M_TOPO_SNAPSHOT,
      &WireSnapReq {
        min_ver: ver,
        wait_ms: 0,
      },
      Some(Duration::from_secs(5)),
    )
    .await
    .unwrap();
  assert_eq!(delta, WireSyncResp::Unchanged { ver, shard_count });
}

#[test]
fn if232_active_rejoin_rejects_delayed_first_grant_from_old_incarnation() {
  let (base_ver, fresh_ver, override_cnt) = check_active_rejoin(false);
  assert_eq!(fresh_ver, base_ver + 1);
  assert_eq!(override_cnt, 1);
}

#[test]
fn if232_active_rejoin_does_not_inherit_old_shard_override() {
  let (base_ver, fresh_ver, override_cnt) = check_active_rejoin(true);
  assert_eq!(fresh_ver, base_ver + 1);
  assert_eq!(override_cnt, 1);
}

fn check_active_rejoin(announced: bool) -> (u64, u64, usize) {
  let dir = witness_test_dir("active-rejoin");
  let peer = free_peer_block_3();
  let addr = SocketAddr::new(peer.ip(), peer.port() + 2);
  let (cfg, roles) = mk_witness_cfg(&dir, peer);
  let (activated, after, delta, fresh) = Runtime::new().unwrap().block_on(Box::pin(async {
    let stop = Shutdown::new();
    let wh = boot_node_witness_with_relay_and_cluster_identity(
      &cfg,
      roles,
      WitnessBootOpts {
        node_id: 1,
        core_idx: 0,
        relay: Some(WitnessRelayMesh::new(1)),
        cluster_identity: None,
      },
      &stop,
    )
    .await
    .unwrap()
    .unwrap();
    let ep = loopback_ep(8);
    let rpc = RpcClient::new(ep.connect(addr).await.unwrap());
    let timeout = Some(Duration::from_secs(5));
    admit_pair(&rpc).await;
    let seq = publish(&rpc, 0, 11, 1).await;
    let announce_shard = async |epoch| {
      let response: WireSyncResp = rpc
        .unary(
          SVC_TOPO,
          M_TOPO_SHARD_OP,
          &WireShardOpReq {
            shard_id: 0,
            owner: 11,
            epoch,
            remove: false,
          },
          timeout,
        )
        .await
        .unwrap();
      assert!(
        matches!(response, WireSyncResp::Snapshot { .. }),
        "{response:?}"
      );
      fetch_snapshot_from_seeds(&[addr], 0).await.unwrap().1
    };
    if announced {
      let old = announce_shard(1).await;
      assert_eq!(old.shard_override_li.len(), 1);
      assert_eq!(old.shard_override_li[0].1.epoch, Epoch(1));
    }

    // The new process is admitted before the previous lease is revoked.
    // Its endpoint changes, but no new storage lease has been acquired yet.
    let admission: WireAllocIncResp = rpc
      .unary(
        SVC_TOPO,
        M_TOPO_ALLOC_INC,
        &WireAllocIncReq {
          id: 11,
          locality: loc_w(),
          endpoint_li: ep_wire("127.0.0.1:19611"),
          roles: NodeRoleMask::DATA.raw(),
          ready_roles: NodeRoleMask::EMPTY.raw(),
          active: false,
          now_ms: 2,
        },
        timeout,
      )
      .await
      .unwrap();
    assert!(admission.ok, "{}", admission.err);
    assert_eq!(admission.incarnation, 2);
    let ready: WireSyncResp = rpc
      .unary(
        SVC_TOPO,
        M_TOPO_ANNOUNCE,
        &WireAnnounceReq {
          id: 11,
          incarnation: admission.incarnation,
          locality: loc_w(),
          endpoint_li: ep_wire("127.0.0.1:19611"),
          roles: NodeRoleMask::DATA.raw(),
          ready_roles: NodeRoleMask::DATA.raw(),
          active: true,
          grant_li: Vec::new(),
        },
        timeout,
      )
      .await
      .unwrap();
    let WireSyncResp::Snapshot { snap, .. } = ready else {
      panic!("second incarnation could not become active: {ready:?}");
    };
    let activated = TopoSnapshot::from_wire(snap).unwrap();
    let member = activated
      .member_li
      .iter()
      .find(|m| m.id == NodeId(11))
      .unwrap();
    assert_eq!((member.incarnation, member.state), (2, MemberState::Active));
    let after = announce_shard(1).await;
    let delta: WireSyncResp = rpc
      .unary(
        SVC_TOPO,
        M_TOPO_SNAPSHOT,
        &WireSnapReq {
          min_ver: activated.ver.0,
          wait_ms: 0,
        },
        timeout,
      )
      .await
      .unwrap();

    // A fresh grant for the very same node must still be routable.
    revoke(&rpc, 11, 1, seq).await;
    publish(&rpc, 0, 11, 2).await;
    let fresh = announce_shard(2).await;
    stop.trigger();
    let _ = wh.await;
    (activated, after, delta, fresh)
  }));
  fs::remove_dir_all(dir).unwrap();
  assert!(
    activated.shard_override_li.is_empty(),
    "inherited old grant"
  );
  assert_eq!(after, activated, "late grant changed the new incarnation");
  assert_eq!(
    delta,
    WireSyncResp::Unchanged {
      ver: activated.ver.0,
      shard_count: 8
    }
  );
  assert_eq!(fresh.ver.0, activated.ver.0 + 1);
  assert_eq!(fresh.shard_override_li.len(), 1);
  let (shard, entry, _) = &fresh.shard_override_li[0];
  assert_eq!(
    (*shard, entry.owner, entry.epoch),
    (ShardId(0), NodeId(11), Epoch(2))
  );
  (activated.ver.0, fresh.ver.0, fresh.shard_override_li.len())
}

#[test]
fn if232_delayed_first_grant_cannot_route_to_retiring_member() {
  let dir = witness_test_dir("retiring-grant");
  let peer = free_peer_block_3();
  let addr = SocketAddr::new(peer.ip(), peer.port() + 2);
  let (cfg, roles) = mk_witness_cfg(&dir, peer);
  let mut saved = None;
  for restart in [false, true] {
    Runtime::new().unwrap().block_on(Box::pin(async {
      let stop = Shutdown::new();
      let wh = boot_node_witness_with_relay_and_cluster_identity(
        &cfg,
        roles,
        WitnessBootOpts {
          node_id: 1,
          core_idx: 0,
          relay: Some(WitnessRelayMesh::new(1)),
          cluster_identity: None,
        },
        &stop,
      )
      .await
      .unwrap()
      .unwrap();
      let ep = loopback_ep(8);
      let rpc = RpcClient::new(ep.connect(addr).await.unwrap());
      let timeout = Some(Duration::from_secs(5));
      if !restart {
        admit_pair(&rpc).await;
        publish(&rpc, 0, 11, 1).await;
        let drain = WireAnnounceReq {
          id: 11,
          incarnation: 1,
          locality: loc_w(),
          endpoint_li: ep_wire("127.0.0.1:19511"),
          roles: NodeRoleMask::DATA.raw(),
          ready_roles: NodeRoleMask::EMPTY.raw(),
          active: false,
          grant_li: Vec::new(),
        };
        let reply: WireSyncResp = rpc
          .unary(SVC_TOPO, M_TOPO_ANNOUNCE, &drain, timeout)
          .await
          .unwrap();
        assert!(matches!(reply, WireSyncResp::Snapshot { .. }), "{reply:?}");
      }
      let (sc, before) = fetch_snapshot_from_seeds(&[addr], 0).await.unwrap();
      if let Some(ref expected) = saved {
        assert_eq!(&before, expected);
      }
      assert_eq!(before.member_li[0].state, MemberState::Draining);
      assert!(before.shard_override_li.is_empty());
      let late = async |expected: &TopoSnapshot| {
        // The lease is still published. No shard watermark exists yet.
        let req = WireShardOpReq {
          shard_id: 0,
          owner: 11,
          epoch: 1,
          remove: false,
        };
        let resp: WireSyncResp = rpc
          .unary(SVC_TOPO, M_TOPO_SHARD_OP, &req, timeout)
          .await
          .unwrap();
        assert!(matches!(resp, WireSyncResp::Snapshot { .. }), "{resp:?}");
        assert_no_delta(&rpc, expected.ver.0, sc).await;
        assert_eq!(
          &fetch_snapshot_from_seeds(&[addr], 0).await.unwrap().1,
          expected
        );
      };
      late(&before).await;
      if restart {
        let down = WireLifecycleReq::MarkDown {
          node_id: 11,
          incarnation: 1,
          now_ms: 2,
        };
        let reply: WireSyncResp = rpc
          .unary(SVC_TOPO, M_TOPO_LIFECYCLE, &down, timeout)
          .await
          .unwrap();
        assert!(matches!(reply, WireSyncResp::Snapshot { .. }), "{reply:?}");
        let down = fetch_snapshot_from_seeds(&[addr], 0).await.unwrap().1;
        assert_eq!(down.member_li[0].state, MemberState::Down);
        late(&down).await;
        // A reused node id is not yet a routable owner in its new incarnation.
        let admission: WireAllocIncResp = rpc
          .unary(
            SVC_TOPO,
            M_TOPO_ALLOC_INC,
            &WireAllocIncReq {
              id: 11,
              locality: loc_w(),
              endpoint_li: ep_wire("127.0.0.1:19511"),
              roles: NodeRoleMask::DATA.raw(),
              ready_roles: NodeRoleMask::EMPTY.raw(),
              active: false,
              now_ms: 3,
            },
            timeout,
          )
          .await
          .unwrap();
        assert!(admission.ok, "{}", admission.err);
        assert_eq!(admission.incarnation, 2);
        let joining = fetch_snapshot_from_seeds(&[addr], 0).await.unwrap().1;
        assert_eq!(joining.member_li[0].state, MemberState::Joining);
        late(&joining).await;
      }
      saved = Some(before);
      stop.trigger();
      let _ = wh.await;
    }));
  }
  let _ = fs::remove_dir_all(&dir);
}
