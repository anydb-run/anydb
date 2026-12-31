//! Active local shard lease fencing on topology member down or incarnation advance (`SR1_03`).

use anydb_cluster_topo::TopoSnapshot;
use anydb_spi_cluster::{DriverErr, LeaseGrant, LeaseSpi, MemberState};
use anydb_spi_type::ShardId;

use super::LeaseLoopState;

impl<L: LeaseSpi + Clone + 'static> LeaseLoopState<L> {
  /// Records the local node's initial live incarnation before any topology update fires.
  pub(super) fn seed_self_incarnation(&mut self, snap: &TopoSnapshot) {
    if self.self_incarnation.is_some() {
      return;
    }
    if let Some(member) = snap
      .member_li
      .iter()
      .find(|m| m.id == self.spi_node && m.state != MemberState::Down)
    {
      self.self_incarnation = Some(member.incarnation);
    }
  }

  /// Retires one held local lease grant after fencing, revocation, or expiry.
  pub(super) async fn retire_local_grant(&mut self, shard: u64, cur: LeaseGrant, err: &DriverErr) {
    let sid = ShardId::new(shard);
    self.abort_shard_recovery(shard);
    self.bump_shard_gen(shard);
    self.note_lease_retired(shard, cur, err);
    self.active_grant_li.remove(&shard);
    if let Some(detail) = self.mgr.unconfirmed_read_guard(sid, cur.epoch) {
      log::warn!(
        "shard {sid} core {} retiring fenced lease epoch {} after read guard loss: {detail}",
        self.core_idx,
        cur.epoch
      );
    }
    self.mgr.remove_held_if_revoked(sid, cur.epoch);
    self.mesh.remove_shard_owner(shard).await;
    self.retire_grant(cur, None).await;
    self.notify_commit_wake();
  }

  /// Immediately retires all local shard grants when `local_topo` reports `self` as `Down`
  /// or at a strictly higher member incarnation.
  pub(super) async fn fence_grants_if_self_fenced(&mut self) {
    if self.stop.hit() {
      return;
    }
    let Ok((_, snap)) = self.mesh.topo.snapshot().await else {
      return;
    };
    let Some(member) = snap.member_li.iter().find(|m| m.id == self.spi_node) else {
      return;
    };
    let is_down = member.state == MemberState::Down;
    let prev_inc = self.self_incarnation;
    let inc_advanced = prev_inc.is_some_and(|prev| member.incarnation > prev);
    if !is_down && prev_inc.is_none_or(|prev| member.incarnation > prev) {
      self.self_incarnation = Some(member.incarnation);
    }
    if (!is_down && !inc_advanced) || self.active_grant_li.is_empty() {
      return;
    }
    let grant_li: Vec<(u64, LeaseGrant)> = self
      .active_grant_li
      .iter()
      .map(|(&shard, &grant)| (shard, grant))
      .collect();
    log::warn!(
      "node {} core {} fencing {} local shard lease(s) on topo update: state={:?} prev_inc={prev_inc:?} cur_inc={}",
      self.spi_node.0,
      self.core_idx,
      grant_li.len(),
      member.state,
      member.incarnation
    );
    for (shard, cur) in grant_li {
      self
        .retire_local_grant(shard, cur, &DriverErr::Fenced)
        .await;
    }
    self.next_renew_at = self.compute_next_renew_at(false);
  }
}
