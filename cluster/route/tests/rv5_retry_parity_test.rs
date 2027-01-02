//! Parity tests for `RV5_03`: `ClusterRouter::route_with_retry` vs `route_with_retry_async`
//! share the exact same retry decision state across hint and refresh sequences.

use std::{
  cell::{Cell, RefCell},
  future::Future,
  net::{IpAddr, Ipv4Addr, SocketAddr},
  pin::pin,
  rc::Rc,
  task::{Context, Poll, Waker},
};

use anydb_cluster_route::{
  ClusterRouter, RetrySelector, RetryState, RouteErr, RouteSource, StaleInfo, StaleStep,
};
use anydb_cluster_topo::{
  OverrideReason, OwnerOverride, TopoDelta, TopoOp, TopoView, single_endpoint_set,
};
use anydb_spi_cluster::{MemberState, NodeRoleMask};
use anydb_spi_type::{DeadlineMs, Epoch, Locality, NetClass, NodeId, PlaneMask, ShardId, TopoVer};

fn block_on_ready<F: Future>(fut: F) -> F::Output {
  let mut pinned = pin!(fut);
  let mut cx = Context::from_waker(Waker::noop());
  loop {
    if let Poll::Ready(val) = pinned.as_mut().poll(&mut cx) {
      return val;
    }
  }
}

fn ep(id: u8) -> anydb_spi_type::NodeEndpointSet {
  single_endpoint_set(
    SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 7000 + u16::from(id)),
    NetClass::Private,
    PlaneMask::ALL,
  )
  .unwrap()
}

fn make_router() -> ClusterRouter {
  let mut view = TopoView::new(64);
  let ops = [1_u64, 2, 3]
    .into_iter()
    .map(|id| TopoOp::UpsertMember {
      id: NodeId(id),
      incarnation: 1,
      locality: Locality::default(),
      endpoint_li: single_endpoint_set(
        SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 7000 + id as u16),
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
  view
    .apply_ordered(TopoDelta {
      ver: TopoVer(1),
      op_li: ops,
    })
    .unwrap();
  ClusterRouter::new(NodeId(1), 16, view).unwrap()
}

#[test]
fn rv5_03_sync_and_async_retry_produce_identical_outcomes() {
  let base = make_router();
  let shard = base.shard_for_key(b"hot-key").unwrap();
  let initial_owner = base.route(b"hot-key", DeadlineMs(20)).unwrap().owner;
  let next_owner = if initial_owner == NodeId(1) {
    NodeId(2)
  } else {
    NodeId(1)
  };
  let final_owner = NodeId(3);

  let mut sync_r = base.clone();
  let sync_calls = Cell::new(0_u32);
  let sync_seen = RefCell::new(Vec::new());
  let sync_refreshed = Cell::new(0_u32);
  let sync_out = sync_r
    .route_with_retry(
      b"hot-key",
      DeadlineMs(20),
      3,
      |target| {
        sync_seen
          .borrow_mut()
          .push((target.owner, target.shard_epoch));
        let step = sync_calls.get();
        sync_calls.set(step + 1);
        match step {
          0 => Err(RouteErr::StaleEpoch {
            shard,
            expected: Epoch(2),
            hint_owner: Some(next_owner),
          }),
          1 => Err(RouteErr::StaleEpoch {
            shard,
            expected: Epoch(3),
            hint_owner: Some(NodeId(99)), // non-routable triggers authoritative refresh
          }),
          _ => Ok(target.owner),
        }
      },
      |_s| {
        sync_refreshed.set(sync_refreshed.get() + 1);
        Some(TopoDelta {
          ver: TopoVer(2),
          op_li: vec![TopoOp::SetShardOverride {
            shard,
            entry: OwnerOverride {
              owner: final_owner,
              epoch: Epoch(3),
              expire_ms: Some(DeadlineMs(1_000)),
              reason: OverrideReason::Failover,
            },
          }],
        })
      },
    )
    .unwrap();

  let mut async_r = base;
  let async_calls = Rc::new(Cell::new(0_u32));
  let async_seen = Rc::new(RefCell::new(Vec::new()));
  let async_refreshed = Rc::new(Cell::new(0_u32));
  let async_out = block_on_ready(async {
    let ac = Rc::clone(&async_calls);
    let as_ = Rc::clone(&async_seen);
    let ar = Rc::clone(&async_refreshed);
    async_r
      .route_with_retry_async(
        b"hot-key",
        DeadlineMs(20),
        3,
        move |target| {
          let ac = Rc::clone(&ac);
          let as_ = Rc::clone(&as_);
          async move {
            as_.borrow_mut().push((target.owner, target.shard_epoch));
            let step = ac.get();
            ac.set(step + 1);
            match step {
              0 => Err(RouteErr::StaleEpoch {
                shard,
                expected: Epoch(2),
                hint_owner: Some(next_owner),
              }),
              1 => Err(RouteErr::StaleEpoch {
                shard,
                expected: Epoch(3),
                hint_owner: Some(NodeId(99)),
              }),
              _ => Ok(target.owner),
            }
          }
        },
        move |_s| {
          let ar = Rc::clone(&ar);
          async move {
            ar.set(ar.get() + 1);
            Some(TopoDelta {
              ver: TopoVer(2),
              op_li: vec![TopoOp::SetShardOverride {
                shard,
                entry: OwnerOverride {
                  owner: final_owner,
                  epoch: Epoch(3),
                  expire_ms: Some(DeadlineMs(1_000)),
                  reason: OverrideReason::Failover,
                },
              }],
            })
          }
        },
      )
      .await
      .unwrap()
  });

  assert_eq!(sync_out, final_owner);
  assert_eq!(async_out, sync_out);
  assert_eq!(
    async_seen.borrow().as_slice(),
    sync_seen.borrow().as_slice()
  );
  assert_eq!(async_calls.get(), sync_calls.get());
  assert_eq!(async_refreshed.get(), sync_refreshed.get());

  // Verify stale exhaustion parity when exec keeps failing with no progress.
  let mut sync_fail = make_router();
  let sync_err = sync_fail
    .route_with_retry::<(), _, _>(
      b"k",
      DeadlineMs(20),
      2,
      |_| {
        Err(RouteErr::StaleEpoch {
          shard: ShardId(0),
          expected: Epoch(1),
          hint_owner: None,
        })
      },
      |_| None,
    )
    .unwrap_err();
  let mut async_fail = make_router();
  let async_err = block_on_ready(async {
    async_fail
      .route_with_retry_async::<(), _, _, _, _>(
        b"k",
        DeadlineMs(20),
        2,
        |_| async {
          Err(RouteErr::StaleEpoch {
            shard: ShardId(0),
            expected: Epoch(1),
            hint_owner: None,
          })
        },
        |_| async { None },
      )
      .await
  })
  .unwrap_err();
  assert_eq!(format!("{sync_err:?}"), format!("{async_err:?}"));
}

#[test]
fn rv15_route_shard_and_retry_state_shard_selector_precedence() {
  let mut router = make_router();
  let shard = ShardId(3);

  // 1. DefaultHash resolves cleanly with `shard_epoch == None`.
  let base = router.route_shard(shard, DeadlineMs(10)).unwrap();
  assert_eq!(base.shard, shard);
  assert_eq!(base.source, RouteSource::DefaultHash);
  assert_eq!(base.shard_epoch, None);

  // 2. Active ShardOverride overrides owner & epoch, and `RetryState` adopts valid hints.
  let alt_owner = if base.owner == NodeId(1) {
    NodeId(2)
  } else {
    NodeId(1)
  };
  let mut state = RetryState::new();
  let mut sel = RetrySelector::Shard {
    initial: Some(base),
    shard,
  };
  assert_eq!(
    state.resolve(&router, &mut sel, DeadlineMs(10)).unwrap(),
    base
  );
  state.adopt_hint_if_needed(&router, base, shard, Epoch(4), Some(alt_owner));
  let hinted = state.resolve(&router, &mut sel, DeadlineMs(10)).unwrap();
  assert_eq!(hinted.owner, alt_owner);
  assert_eq!(hinted.shard_epoch, Some(Epoch(4)));
  assert_eq!(hinted.source, RouteSource::ShardHint);

  // 3. Authoritative override pointing to non-routable member must fail closed (`NotRoutable`).
  router
    .apply_ordered(TopoDelta {
      ver: TopoVer(2),
      op_li: vec![TopoOp::SetShardOverride {
        shard,
        entry: OwnerOverride {
          owner: NodeId(99),
          epoch: Epoch(5),
          expire_ms: None,
          reason: OverrideReason::Failover,
        },
      }],
    })
    .unwrap();
  assert_eq!(
    router.route_shard(shard, DeadlineMs(10)),
    Err(RouteErr::NotRoutable(NodeId(99)))
  );
}

#[test]
fn rv35_05_unrelated_delta_aborts_stale_retry_immediately_sync_and_async() {
  let mut base = make_router();
  let target_shard = ShardId(1);
  let unrelated_shard = ShardId(99);
  base
    .apply_ordered(TopoDelta {
      ver: TopoVer(2),
      op_li: vec![TopoOp::SetShardOverride {
        shard: target_shard,
        entry: OwnerOverride {
          owner: NodeId(1),
          epoch: Epoch(5),
          expire_ms: None,
          reason: OverrideReason::Failover,
        },
      }],
    })
    .unwrap();
  let key = (0..1024_u32)
    .map(|i| format!("k_{i}").into_bytes())
    .find(|k| base.shard_for_key(k).unwrap() == target_shard)
    .expect("find key mapping to shard 1");

  let mut sync_r = base.clone();
  let sync_calls = Cell::new(0_u32);
  let sync_refreshes = Cell::new(0_u32);
  let sync_ver = Cell::new(3_u64);
  let sync_err = sync_r
    .route_with_retry::<(), _, _>(
      &key,
      DeadlineMs(20),
      5,
      |_target| {
        sync_calls.set(sync_calls.get() + 1);
        Err(RouteErr::StaleEpoch {
          shard: target_shard,
          expected: Epoch(6),
          hint_owner: None,
        })
      },
      |_shard| {
        sync_refreshes.set(sync_refreshes.get() + 1);
        let ver = sync_ver.get();
        sync_ver.set(ver + 1);
        Some(TopoDelta {
          ver: TopoVer(ver),
          op_li: vec![TopoOp::SetShardOverride {
            shard: unrelated_shard,
            entry: OwnerOverride {
              owner: NodeId(2),
              epoch: Epoch(ver),
              expire_ms: None,
              reason: OverrideReason::Failover,
            },
          }],
        })
      },
    )
    .unwrap_err();
  assert_eq!(
    sync_err,
    RouteErr::StaleEpoch {
      shard: target_shard,
      expected: Epoch(6),
      hint_owner: None,
    }
  );
  assert_eq!(sync_calls.get(), 1);
  assert_eq!(sync_refreshes.get(), 1);

  let mut async_r = base;
  let async_calls = Rc::new(Cell::new(0_u32));
  let async_refreshes = Rc::new(Cell::new(0_u32));
  let async_ver = Rc::new(Cell::new(3_u64));
  let async_err = block_on_ready(async {
    let ac = Rc::clone(&async_calls);
    let ar = Rc::clone(&async_refreshes);
    let av = Rc::clone(&async_ver);
    async_r
      .route_with_retry_async::<(), _, _, _, _>(
        &key,
        DeadlineMs(20),
        5,
        move |_target| {
          let ac = Rc::clone(&ac);
          async move {
            ac.set(ac.get() + 1);
            Err(RouteErr::StaleEpoch {
              shard: target_shard,
              expected: Epoch(6),
              hint_owner: None,
            })
          }
        },
        move |_shard| {
          let ar = Rc::clone(&ar);
          let av = Rc::clone(&av);
          async move {
            ar.set(ar.get() + 1);
            let ver = av.get();
            av.set(ver + 1);
            Some(TopoDelta {
              ver: TopoVer(ver),
              op_li: vec![TopoOp::SetShardOverride {
                shard: unrelated_shard,
                entry: OwnerOverride {
                  owner: NodeId(2),
                  epoch: Epoch(ver),
                  expire_ms: None,
                  reason: OverrideReason::Failover,
                },
              }],
            })
          }
        },
      )
      .await
  })
  .unwrap_err();
  assert_eq!(async_err, sync_err);
  assert_eq!(async_calls.get(), 1);
  assert_eq!(async_refreshes.get(), 1);
}

#[test]
fn rv35_05_out_of_order_buffered_gap_hint_stays_monotonic() {
  let mut router = make_router();
  let shard = ShardId(1);
  router
    .apply_ordered(TopoDelta {
      ver: TopoVer(2),
      op_li: vec![TopoOp::SetShardOverride {
        shard,
        entry: OwnerOverride {
          owner: NodeId(1),
          epoch: Epoch(3),
          expire_ms: None,
          reason: OverrideReason::Failover,
        },
      }],
    })
    .unwrap();

  let mut state = RetryState::new();
  // Higher-epoch gap delta (ver=5, epoch=10) arrives before lower-epoch gap delta (ver=4, epoch=7).
  assert!(
    !state
      .apply_delta(
        &mut router,
        shard,
        DeadlineMs(10),
        TopoDelta {
          ver: TopoVer(5),
          op_li: vec![TopoOp::SetShardOverride {
            shard,
            entry: OwnerOverride {
              owner: NodeId(2),
              epoch: Epoch(10),
              expire_ms: None,
              reason: OverrideReason::Failover,
            },
          }],
        },
      )
      .unwrap()
  );
  assert!(
    !state
      .apply_delta(
        &mut router,
        shard,
        DeadlineMs(10),
        TopoDelta {
          ver: TopoVer(4),
          op_li: vec![TopoOp::SetShardOverride {
            shard,
            entry: OwnerOverride {
              owner: NodeId(3),
              epoch: Epoch(7),
              expire_ms: None,
              reason: OverrideReason::Failover,
            },
          }],
        },
      )
      .unwrap()
  );

  let mut sel = RetrySelector::Shard {
    initial: None,
    shard,
  };
  let resolved = state.resolve(&router, &mut sel, DeadlineMs(10)).unwrap();
  assert_eq!(resolved.owner, NodeId(2));
  assert_eq!(resolved.shard_epoch, Some(Epoch(10)));
}

#[test]
fn cs3_06_finish_stale_adopts_newly_activated_hint_after_unrelated_refresh() {
  let mut topo = TopoView::default();
  topo
    .join_member(NodeId(1), 1, ep(1), NodeRoleMask::DATA, DeadlineMs(1))
    .unwrap();
  topo
    .activate_member(NodeId(1), 1, NodeRoleMask::DATA, DeadlineMs(2))
    .unwrap();
  // Node 2 is initially Joining (non-routable when StaleEpoch hint arrives).
  topo
    .join_member(NodeId(2), 1, ep(2), NodeRoleMask::DATA, DeadlineMs(3))
    .unwrap();

  let mut router = ClusterRouter::new(NodeId(1), 16, topo).unwrap();
  let key = b"cs3-06-hint-after-activate";
  let shard = router.shard_for_key(key).unwrap();
  let base_ver = router.topo().ver();

  // Delta at ver+1 activates Node 2 without setting a shard override yet.
  let activate_delta = TopoDelta {
    ver: TopoVer(base_ver.0 + 1),
    op_li: vec![TopoOp::UpsertMember {
      id: NodeId(2),
      incarnation: 1,
      locality: Locality::default(),
      endpoint_li: ep(2),
      state: MemberState::Active,
      roles: NodeRoleMask::DATA,
      ready_roles: NodeRoleMask::DATA,
      last_seen_ms: DeadlineMs(10),
    }],
  };

  let mut seen_targets = Vec::new();
  let out = router
    .route_with_retry(
      key,
      DeadlineMs(20),
      3,
      |target| {
        seen_targets.push(target);
        if target.owner == NodeId(1) {
          Err(RouteErr::StaleEpoch {
            shard,
            expected: Epoch(2),
            hint_owner: Some(NodeId(2)),
          })
        } else {
          Ok(target)
        }
      },
      |_| Some(activate_delta.clone()),
    )
    .unwrap();

  assert_eq!(out.owner, NodeId(2));
  assert_eq!(out.shard_epoch, Some(Epoch(2)));
  assert_eq!(out.source, RouteSource::ShardHint);
  assert_eq!(seen_targets.len(), 2);
}

#[test]
fn cs3_06_async_retry_samples_live_clock_across_refresh_and_drops_expired_override() {
  let mut topo = TopoView::default();
  for id in [NodeId(1), NodeId(2), NodeId(3)] {
    topo
      .join_member(id, 1, ep(id.0 as u8), NodeRoleMask::DATA, DeadlineMs(id.0))
      .unwrap();
    topo
      .activate_member(id, 1, NodeRoleMask::DATA, DeadlineMs(id.0 + 10))
      .unwrap();
  }
  let mut router = ClusterRouter::new(NodeId(1), 16, topo).unwrap();
  let key = b"cs3-06-clock-expiry";
  let default_owner = router.route(key, DeadlineMs(1_000)).unwrap().owner;
  let override_owner = if default_owner == NodeId(2) {
    NodeId(3)
  } else {
    NodeId(2)
  };
  let shard = router.shard_for_key(key).unwrap();
  let cur_ver = router.topo().ver();
  router
    .topo_mut()
    .set_shard_override_at_ver(
      shard,
      OwnerOverride {
        owner: override_owner,
        epoch: Epoch(5),
        expire_ms: Some(DeadlineMs(1_050)),
        reason: OverrideReason::Failover,
      },
      cur_ver,
    )
    .unwrap();

  let clock_ms = Cell::new(1_000_u64);
  let mut state = RetryState::new();
  let mut selector = RetrySelector::Key(key);
  let target1 = state
    .resolve(&router, &mut selector, DeadlineMs(clock_ms.get()))
    .unwrap();
  assert_eq!(target1.owner, override_owner);
  let stale = StaleInfo {
    target: target1,
    shard,
    expected: Epoch(6),
    hint_owner: None,
  };
  let step = state
    .prepare_stale(&router, &mut selector, stale, DeadlineMs(clock_ms.get()), 2)
    .unwrap();
  assert_eq!(step, StaleStep::NeedRefresh);
  // Refresh spans across override expire_ms = 1050.
  clock_ms.set(1_100);
  state
    .finish_stale(
      &router,
      &mut selector,
      stale,
      DeadlineMs(clock_ms.get()),
      false,
    )
    .unwrap();
  let final_target = state
    .resolve(&router, &mut selector, DeadlineMs(clock_ms.get()))
    .unwrap();
  assert_eq!(final_target.owner, default_owner);
  assert_eq!(final_target.source, RouteSource::DefaultHash);
}

#[test]
fn cs3_06_gap_prefix_override_does_not_hijack_shard_round_hint() {
  let mut router = make_router();
  let unrelated_key = b"unrelated/key";
  let shard = router.shard_for_key(unrelated_key).unwrap();
  let base_ver = router.topo().ver();

  let mut state = RetryState::new();
  // Buffered gap delta (ver+2) installs a SetPrefixOverride targeting `shard`.
  let gap_delta = TopoDelta {
    ver: TopoVer(base_ver.0 + 2),
    op_li: vec![TopoOp::SetPrefixOverride {
      prefix: b"only/this/".to_vec(),
      target_shard: shard,
      entry: OwnerOverride {
        owner: NodeId(3),
        epoch: Epoch(9),
        expire_ms: None,
        reason: OverrideReason::HotSplit,
      },
    }],
  };
  assert!(
    !state
      .apply_delta(&mut router, shard, DeadlineMs(10), gap_delta)
      .unwrap()
  );

  let mut sel = RetrySelector::Key(unrelated_key);
  let target = state.resolve(&router, &mut sel, DeadlineMs(10)).unwrap();
  assert_eq!(target.source, RouteSource::DefaultHash);
}

#[test]
fn cs3_06_apply_delta_owned_advances_contiguous_ver_without_cloning() {
  let mut router = make_router();
  let key = b"cs3-06-owned-delta";
  let shard = router.shard_for_key(key).unwrap();
  let next_ver = TopoVer(router.topo().ver().0 + 1);
  let delta = TopoDelta {
    ver: next_ver,
    op_li: vec![TopoOp::SetShardOverride {
      shard,
      entry: OwnerOverride {
        owner: NodeId(3),
        epoch: Epoch(11),
        expire_ms: None,
        reason: OverrideReason::Failover,
      },
    }],
  };
  assert!(router.apply_delta_owned(delta).unwrap());
  let resolved = router.route(key, DeadlineMs(10)).unwrap();
  assert_eq!(resolved.owner, NodeId(3));
  assert_eq!(resolved.shard_epoch, Some(Epoch(11)));
  assert_eq!(resolved.source, RouteSource::ShardOverride);
}

#[test]
fn gv1_14_finish_stale_respects_applied_refresh_false_and_true() {
  let router = make_router();
  let key = b"gv1-14-finish-stale";
  let shard = router.shard_for_key(key).unwrap();
  let mut sel = RetrySelector::Key(key);
  let mut state = RetryState::new();
  let first = state.resolve(&router, &mut sel, DeadlineMs(10)).unwrap();
  let next_owner = if first.owner == NodeId(1) {
    NodeId(2)
  } else {
    NodeId(1)
  };

  let stale_no_hint = StaleInfo {
    target: first,
    shard,
    expected: Epoch(4),
    hint_owner: None,
  };
  let err = state
    .finish_stale(&router, &mut sel, stale_no_hint, DeadlineMs(10), false)
    .unwrap_err();
  assert_eq!(
    err,
    RouteErr::StaleEpoch {
      shard,
      expected: Epoch(4),
      hint_owner: None,
    }
  );

  let stale_with_hint = StaleInfo {
    target: first,
    shard,
    expected: Epoch(5),
    hint_owner: Some(next_owner),
  };
  state
    .finish_stale(&router, &mut sel, stale_with_hint, DeadlineMs(10), false)
    .unwrap();
  let resolved = state.resolve(&router, &mut sel, DeadlineMs(10)).unwrap();
  assert_eq!(resolved.owner, next_owner);
  assert_eq!(resolved.source, RouteSource::ShardHint);
}

#[test]
fn gv1_14_route_with_retry_err_async_uses_deterministic_injected_deadline() {
  let mut router = make_router();
  let key = b"gv1-14-async-deadline";
  let shard = router.shard_for_key(key).unwrap();
  let cur_ver = router.topo().ver();
  router
    .topo_mut()
    .set_shard_override_at_ver(
      shard,
      OwnerOverride {
        owner: NodeId(3),
        epoch: Epoch(7),
        expire_ms: Some(DeadlineMs(1_050)),
        reason: OverrideReason::Failover,
      },
      cur_ver,
    )
    .unwrap();

  let out = block_on_ready(router.route_with_retry_async(
    key,
    DeadlineMs(1_000),
    1,
    |target| async move { Ok(target) },
    |_| async move { None },
  ))
  .unwrap();
  assert_eq!(out.owner, NodeId(3));
  assert_eq!(out.shard_epoch, Some(Epoch(7)));
  assert_eq!(out.source, RouteSource::ShardOverride);
}
