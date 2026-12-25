//! Tests for `RV5_03`: `TopoView` non-member override fast path, linear batch ring transitions,
//! and authoritative `shard_max_epoch` preservation across `ClearShardOverride`.

use std::{
  net::{IpAddr, Ipv4Addr, SocketAddr},
  rc::Rc,
  time::Instant,
};

use anydb_cluster_topo::{
  ApplyOutcome, OverrideReason, OwnerOverride, TopoDelta, TopoErr, TopoOp, TopoView,
  single_endpoint_set,
};
use anydb_spi_cluster::{MemberState, NodeRoleMask};
use anydb_spi_type::{DeadlineMs, Epoch, Locality, NetClass, NodeId, PlaneMask, ShardId, TopoVer};

fn member_op(id: u64, inc: u64, state: MemberState, ready: NodeRoleMask) -> TopoOp {
  let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 9000 + (id as u16 % 1000));
  TopoOp::UpsertMember {
    id: NodeId(id),
    incarnation: inc,
    locality: Locality::default(),
    endpoint_li: single_endpoint_set(addr, NetClass::Private, PlaneMask::ALL).unwrap(),
    state,
    roles: NodeRoleMask::DATA,
    ready_roles: ready,
    last_seen_ms: DeadlineMs(100),
  }
}

#[test]
fn rv5_03_shard_overrides_skip_member_rebuild_and_clear_updates_max_epoch() {
  let mut view = TopoView::new(16_384);
  let mut ops = Vec::with_capacity(1000);
  for id in 1..=1000_u64 {
    ops.push(member_op(id, 1, MemberState::Active, NodeRoleMask::DATA));
  }
  assert!(matches!(
    view
      .apply_ordered(TopoDelta {
        ver: TopoVer(1),
        op_li: ops,
      })
      .unwrap(),
    ApplyOutcome::Applied(_)
  ));

  let before = view.cluster_topo();
  assert_eq!(before.member_li.len(), 1000);
  let t0 = Instant::now();

  let mut cur_ver = view.ver();
  for idx in 1..=10_000_u64 {
    let shard = ShardId(idx % 32);
    let epoch = Epoch(idx);
    let delta = view
      .set_shard_override_at_ver(
        shard,
        OwnerOverride {
          owner: NodeId((idx % 1000) + 1),
          epoch,
          expire_ms: Some(DeadlineMs(1_000_000)),
          reason: OverrideReason::Failover,
        },
        cur_ver,
      )
      .unwrap();
    cur_ver = delta.ver;
  }
  let elapsed = t0.elapsed();
  assert!(
    elapsed.as_millis() < 500,
    "10k shard overrides on 1000 members took {elapsed:?} (expected O(1) per override)"
  );

  let after = view.cluster_topo();
  assert_eq!(after.ver, cur_ver);
  assert_eq!(after.member_li.len(), 1000);
  assert!(Rc::ptr_eq(&after, &view.cluster_topo()));
  assert!(
    Rc::ptr_eq(&before.member_li, &after.member_li),
    "pure shard overrides must reuse shared Rc<[MemberInfo]> without cloning members"
  );

  // ClearShardOverride must preserve shard_max_epoch even after compact_tombstones.
  let clear_delta = view.clear_shard_override(ShardId(7), cur_ver).unwrap();
  let max_ep = view.shard_max_epoch(ShardId(7)).unwrap();
  view.compact_tombstones(clear_delta.ver);
  assert_eq!(view.shard_max_epoch(ShardId(7)), Some(max_ep));
  let stale = view.set_shard_override_at_ver(
    ShardId(7),
    OwnerOverride {
      owner: NodeId(2),
      epoch: max_ep,
      expire_ms: Some(DeadlineMs(2_000_000)),
      reason: OverrideReason::Failover,
    },
    clear_delta.ver,
  );
  assert!(matches!(stale, Err(TopoErr::StaleEpoch { .. })));
}

#[test]
fn rv5_03_batch_1000_member_toggles_converge_linearly() {
  let mut view = TopoView::new(128);
  let mut init_ops = Vec::with_capacity(1000);
  for id in 1..=1000_u64 {
    let ready = if id <= 500 {
      NodeRoleMask::DATA
    } else {
      NodeRoleMask::EMPTY
    };
    init_ops.push(member_op(id, 1, MemberState::Active, ready));
  }
  view
    .apply_ordered(TopoDelta {
      ver: TopoVer(1),
      op_li: init_ops,
    })
    .unwrap();

  // Single batch toggles 1..=1000 multiple times (including net zero-change flips).
  let mut batch_ops = Vec::with_capacity(2000);
  for id in 1..=500_u64 {
    batch_ops.push(member_op(id, 2, MemberState::Draining, NodeRoleMask::EMPTY));
    batch_ops.push(member_op(id, 3, MemberState::Active, NodeRoleMask::DATA));
  }
  for id in 501..=1000_u64 {
    batch_ops.push(member_op(id, 2, MemberState::Active, NodeRoleMask::DATA));
  }
  view
    .apply_ordered(TopoDelta {
      ver: TopoVer(2),
      op_li: batch_ops,
    })
    .unwrap();

  assert_eq!(view.active_data_member_li().len(), 1000);
  let ring = view.ring().expect("ring must exist");
  assert_eq!(ring.node_count(), 1000);
}
