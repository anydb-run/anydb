//! Regression tests for `LR2_34`: `RetryState::finish_stale` clears a rejected
//! `round_hint` matching `stale.target` without clobbering newer buffered gap hints.

use std::net::{IpAddr, Ipv4Addr, SocketAddr};

use anydb_cluster_route::{
  ClusterRouter, RetrySelector, RetryState, RouteErr, RouteSource, StaleInfo, StaleStep,
};
use anydb_cluster_topo::{
  OverrideReason, OwnerOverride, TopoDelta, TopoOp, TopoView, single_endpoint_set,
};
use anydb_spi_cluster::{MemberState, NodeRoleMask};
use anydb_spi_type::{DeadlineMs, Epoch, Locality, NetClass, NodeId, PlaneMask, ShardId, TopoVer};

fn make_router(shard_override: Option<(ShardId, NodeId, Epoch)>) -> ClusterRouter {
  let mut view = TopoView::new(64);
  let mut ops: Vec<TopoOp> = [1_u64, 2, 3]
    .into_iter()
    .map(|id| TopoOp::UpsertMember {
      id: NodeId(id),
      incarnation: 1,
      locality: Locality::default(),
      endpoint_li: single_endpoint_set(
        SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 7100 + id as u16),
        NetClass::Private,
        PlaneMask::ALL,
      )
      .unwrap(),
      state: MemberState::Active,
      roles: NodeRoleMask::DATA,
      ready_roles: NodeRoleMask::DATA,
      last_seen_ms: DeadlineMs(10),
    })
    .collect();
  if let Some((shard, owner, epoch)) = shard_override {
    ops.push(TopoOp::SetShardOverride {
      shard,
      entry: OwnerOverride {
        owner,
        epoch,
        expire_ms: None,
        reason: OverrideReason::Failover,
      },
    });
  }
  view
    .apply_ordered(TopoDelta {
      ver: TopoVer(1),
      op_li: ops,
    })
    .unwrap();
  ClusterRouter::new(NodeId(1), 16, view).unwrap()
}

fn override_delta(ver: TopoVer, shard: ShardId, owner: NodeId, epoch: Epoch) -> TopoDelta {
  TopoDelta {
    ver,
    op_li: vec![TopoOp::SetShardOverride {
      shard,
      entry: OwnerOverride {
        owner,
        epoch,
        expire_ms: None,
        reason: OverrideReason::Failover,
      },
    }],
  }
}

#[test]
fn lr2_34_finish_stale_clears_rejected_round_hint_after_refresh() {
  let key = b"lr2-34-hot-key";
  let shard = make_router(None).shard_for_key(key).unwrap();

  // Part 1: Direct RetryState sequence matching steps 1-5 of LR2_34.
  let mut router = make_router(Some((shard, NodeId(1), Epoch(5))));
  let mut state = RetryState::new();
  let mut sel = RetrySelector::Key(key);

  let t1 = state.resolve(&router, &mut sel, DeadlineMs(20)).unwrap();
  assert_eq!(t1.owner, NodeId(1));
  assert_eq!(t1.shard_epoch, Some(Epoch(5)));
  assert_eq!(t1.source, RouteSource::ShardOverride);

  // Inflated ephemeral hint sends retry to (N2, Epoch(10)).
  let stale1 = StaleInfo {
    target: t1,
    shard,
    expected: Epoch(10),
    hint_owner: Some(NodeId(2)),
  };
  assert_eq!(
    state
      .prepare_stale(&router, &mut sel, stale1, DeadlineMs(20), 4)
      .unwrap(),
    StaleStep::RetryNow
  );
  let t2 = state.resolve(&router, &mut sel, DeadlineMs(20)).unwrap();
  assert_eq!(t2.owner, NodeId(2));
  assert_eq!(t2.shard_epoch, Some(Epoch(10)));
  assert_eq!(t2.source, RouteSource::ShardHint);

  // N2 rejects with lower real epoch (N3, Epoch(8)), triggering authoritative refresh.
  let stale2 = StaleInfo {
    target: t2,
    shard,
    expected: Epoch(8),
    hint_owner: Some(NodeId(3)),
  };
  assert_eq!(
    state
      .prepare_stale(&router, &mut sel, stale2, DeadlineMs(20), 4)
      .unwrap(),
    StaleStep::NeedRefresh
  );

  // Refresh advances topology to ver=2 (N3, Epoch(8)).
  let applied = state
    .apply_delta(
      &mut router,
      shard,
      DeadlineMs(20),
      override_delta(TopoVer(2), shard, NodeId(3), Epoch(8)),
    )
    .unwrap();
  assert!(applied);

  state
    .finish_stale(&router, &mut sel, stale2, DeadlineMs(20), true)
    .unwrap();
  let converged = state.resolve(&router, &mut sel, DeadlineMs(20)).unwrap();
  assert_eq!(converged.owner, NodeId(3));
  assert_eq!(converged.shard_epoch, Some(Epoch(8)));
  assert_eq!(converged.route_ver, TopoVer(2));
  assert_eq!(converged.source, RouteSource::ShardOverride);

  // Part 2: End-to-end RetryState loop converges instead of returning StaleEpoch.
  let mut e2e_router = make_router(Some((shard, NodeId(1), Epoch(5))));
  let mut seen = Vec::new();
  let mut e2e_state = RetryState::new();
  let mut e2e_sel = RetrySelector::Key(key);
  let out = loop {
    let target = e2e_state
      .resolve(&e2e_router, &mut e2e_sel, DeadlineMs(20))
      .unwrap();
    seen.push((target.owner, target.shard_epoch, target.source));
    let res = match target.owner {
      NodeId(1) => Err(RouteErr::StaleEpoch {
        shard,
        expected: Epoch(10),
        hint_owner: Some(NodeId(2)),
      }),
      NodeId(2) => Err(RouteErr::StaleEpoch {
        shard,
        expected: Epoch(8),
        hint_owner: Some(NodeId(3)),
      }),
      _ => Ok(target),
    };
    match res {
      Ok(val) => break val,
      Err(RouteErr::StaleEpoch {
        shard: s,
        expected,
        hint_owner,
      }) => {
        let stale = StaleInfo {
          target,
          shard: s,
          expected,
          hint_owner,
        };
        if e2e_state
          .prepare_stale(&e2e_router, &mut e2e_sel, stale, DeadlineMs(20), 4)
          .unwrap()
          == StaleStep::NeedRefresh
        {
          let applied = e2e_state
            .apply_delta(
              &mut e2e_router,
              stale.shard,
              DeadlineMs(20),
              override_delta(TopoVer(2), shard, NodeId(3), Epoch(8)),
            )
            .unwrap();
          e2e_state
            .finish_stale(&e2e_router, &mut e2e_sel, stale, DeadlineMs(20), applied)
            .unwrap();
        }
      }
      Err(err) => panic!("unexpected error: {err}"),
    }
  };

  assert_eq!(out.owner, NodeId(3));
  assert_eq!(out.shard_epoch, Some(Epoch(8)));
  assert_eq!(out.route_ver, TopoVer(2));
  assert_eq!(out.source, RouteSource::ShardOverride);
  assert_eq!(
    seen,
    vec![
      (NodeId(1), Some(Epoch(5)), RouteSource::ShardOverride),
      (NodeId(2), Some(Epoch(10)), RouteSource::ShardHint),
      (NodeId(3), Some(Epoch(8)), RouteSource::ShardOverride),
    ]
  );
}

#[test]
fn lr2_34_finish_stale_clears_rejected_round_hint_without_new_delta() {
  let key = b"lr2-34-duplicate-ver";
  let shard = make_router(None).shard_for_key(key).unwrap();
  // Router is already at authoritative ver=2 (N3, Epoch(8)).
  let mut router = make_router(Some((shard, NodeId(1), Epoch(5))));
  assert!(
    router
      .apply_delta_owned(override_delta(TopoVer(2), shard, NodeId(3), Epoch(8)))
      .unwrap()
  );
  let mut state = RetryState::new();
  let mut sel = RetrySelector::Key(key);

  let t1 = state.resolve(&router, &mut sel, DeadlineMs(20)).unwrap();
  let stale1 = StaleInfo {
    target: t1,
    shard,
    expected: Epoch(10),
    hint_owner: Some(NodeId(2)),
  };
  assert_eq!(
    state
      .prepare_stale(&router, &mut sel, stale1, DeadlineMs(20), 4)
      .unwrap(),
    StaleStep::RetryNow
  );
  let t2 = state.resolve(&router, &mut sel, DeadlineMs(20)).unwrap();
  assert_eq!(t2.owner, NodeId(2));
  assert_eq!(t2.shard_epoch, Some(Epoch(10)));
  assert_eq!(t2.source, RouteSource::ShardHint);

  let stale2 = StaleInfo {
    target: t2,
    shard,
    expected: Epoch(8),
    hint_owner: Some(NodeId(3)),
  };
  assert_eq!(
    state
      .prepare_stale(&router, &mut sel, stale2, DeadlineMs(20), 4)
      .unwrap(),
    StaleStep::NeedRefresh
  );

  // Duplicate delta at ver=2 yields applied_refresh == false.
  let applied = state
    .apply_delta(
      &mut router,
      shard,
      DeadlineMs(20),
      override_delta(TopoVer(2), shard, NodeId(3), Epoch(8)),
    )
    .unwrap();
  assert!(!applied);

  state
    .finish_stale(&router, &mut sel, stale2, DeadlineMs(20), false)
    .unwrap();
  let converged = state.resolve(&router, &mut sel, DeadlineMs(20)).unwrap();
  assert_eq!(converged.owner, NodeId(3));
  assert_eq!(converged.shard_epoch, Some(Epoch(8)));
  assert_eq!(converged.route_ver, TopoVer(2));
  assert_eq!(converged.source, RouteSource::ShardOverride);
}

#[test]
fn lr2_34_finish_stale_preserves_newer_buffered_gap_hint() {
  let key = b"lr2-34-buffered-gap";
  let shard = make_router(None).shard_for_key(key).unwrap();
  let mut router = make_router(Some((shard, NodeId(1), Epoch(5))));
  let mut state = RetryState::new();
  let mut sel = RetrySelector::Key(key);

  let t1 = state.resolve(&router, &mut sel, DeadlineMs(20)).unwrap();
  let stale1 = StaleInfo {
    target: t1,
    shard,
    expected: Epoch(10),
    hint_owner: Some(NodeId(2)),
  };
  assert_eq!(
    state
      .prepare_stale(&router, &mut sel, stale1, DeadlineMs(20), 4)
      .unwrap(),
    StaleStep::RetryNow
  );
  let t2 = state.resolve(&router, &mut sel, DeadlineMs(20)).unwrap();
  assert_eq!(t2.owner, NodeId(2));
  assert_eq!(t2.shard_epoch, Some(Epoch(10)));
  assert_eq!(t2.source, RouteSource::ShardHint);

  let stale2 = StaleInfo {
    target: t2,
    shard,
    expected: Epoch(8),
    hint_owner: Some(NodeId(3)),
  };
  assert_eq!(
    state
      .prepare_stale(&router, &mut sel, stale2, DeadlineMs(20), 4)
      .unwrap(),
    StaleStep::NeedRefresh
  );

  // Buffered gap delta (ver=3 skipping ver=2) writes a newer hint (N3, Epoch(12)).
  let applied = state
    .apply_delta(
      &mut router,
      shard,
      DeadlineMs(20),
      override_delta(TopoVer(3), shard, NodeId(3), Epoch(12)),
    )
    .unwrap();
  assert!(!applied);

  state
    .finish_stale(&router, &mut sel, stale2, DeadlineMs(20), false)
    .unwrap();
  let next = state.resolve(&router, &mut sel, DeadlineMs(20)).unwrap();
  assert_eq!(next.owner, NodeId(3));
  assert_eq!(next.shard_epoch, Some(Epoch(12)));
  assert_eq!(next.source, RouteSource::ShardHint);
}
