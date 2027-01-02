//! State machine mutations and announcement validation helpers for [`TopoState`].

use anydb_cluster_topo::{ApplyOutcome, OverrideReason, OwnerOverride, TopoDelta, TopoOp};
use anydb_spi_cluster::{MemberState, NodeRoleMask};
use anydb_spi_type::{DeadlineMs, Epoch, NodeId, ShardId, TopoVer};
use ihash::{HashSet, HashSetExt};

use super::{
  super::{
    MemberUpdate, WireShardGrant,
    format::{commit_recovered_snapshot, exec_init_format, validate_shard_format},
  },
  TopoMut, TopoMutOut, TopoState, invalid, srv,
};
use crate::error::{Error, Result};

impl TopoState {
  fn rejoin_member(&mut self, u: &MemberUpdate, now: DeadlineMs) -> Result<()> {
    if let Some(ex) = self.view.member(u.id) {
      if ex.state != MemberState::Down {
        self
          .view
          .mark_down(u.id, ex.incarnation, now)
          .map_err(srv)?;
      }
      self.clear_member_shard_overrides(u.id)?;
    }
    self
      .view
      .join_member_in_locality(
        u.id,
        u.incarnation,
        (u.locality, u.endpoint_li.clone()),
        u.roles,
        now,
      )
      .map_err(srv)?;
    if u.active {
      self
        .view
        .activate_member(u.id, u.incarnation, u.ready_roles, now)
        .map_err(srv)?;
    }
    self.incarnation_hwm_map.insert(u.id, u.incarnation);
    Ok(())
  }

  fn clear_member_shard_overrides(&mut self, id: NodeId) -> Result<()> {
    let mut shard_li: Vec<ShardId> = self
      .shard_override_owner_map
      .iter()
      .filter_map(|(&shard, &owner)| (owner == id).then_some(shard))
      .collect();
    if shard_li.is_empty() {
      return Ok(());
    }
    shard_li.sort_unstable_by_key(|shard| shard.0);
    let op_li: Vec<TopoOp> = shard_li
      .iter()
      .map(|&shard| TopoOp::ClearShardOverride { shard })
      .collect();
    let next_ver = TopoVer(self.view.ver().0.saturating_add(1));
    self
      .view
      .apply_ordered(TopoDelta {
        ver: next_ver,
        op_li,
      })
      .map_err(srv)?;
    for shard in shard_li {
      self.shard_override_owner_map.remove(&shard);
    }
    Ok(())
  }

  fn validate_announce(
    &self,
    u: &MemberUpdate,
    grant_li: &[WireShardGrant],
    shard_count: u32,
  ) -> Result<bool> {
    if u.endpoint_li.validate().is_err() || u.incarnation == 0 || !u.roles.contains(u.ready_roles) {
      return Err(invalid(String::from("invalid member announce fields")));
    }
    if u.active && u.ready_roles != u.roles {
      return Err(invalid(String::from(
        "active member announce must have ready_roles == roles",
      )));
    }
    let member = self.view.member(u.id);
    let known_hwm = self.incarnation_hwm_map.get(&u.id).copied().unwrap_or(0);
    if u.incarnation < known_hwm.max(member.map_or(0, |m| m.incarnation)) {
      return Err(Error::Invalid(format!(
        "stale member incarnation {} for node {}",
        u.incarnation, u.id.0
      )));
    }
    if !grant_li.is_empty() && (!u.active || !u.ready_roles.contains(NodeRoleMask::DATA)) {
      return Err(invalid(String::from(
        "only active data members may announce shard grants",
      )));
    }
    if let Some(m) = member
      && u.incarnation == m.incarnation
    {
      // Fan-out to multiple witnesses can repeat an empty drain request.
      if m.state == MemberState::Down || (m.state == MemberState::Draining && u.active) {
        return Err(Error::Invalid(format!(
          "cannot announce {:?} member {} at incarnation {}",
          m.state, u.id.0, u.incarnation
        )));
      }
      if u.active && !m.roles.contains(u.ready_roles) {
        return Err(invalid(String::from(
          "announce readiness exceeds registered member roles",
        )));
      }
    }
    // A second grant for the same shard would see the old watermark here
    // but the first grant's watermark during application.
    let mut seen = (grant_li.len() > 1).then(|| HashSet::with_capacity(grant_li.len()));
    let mut repeated = 0;
    for g in grant_li {
      if let Some(set) = &mut seen
        && !set.insert(g.shard_id)
      {
        return Err(invalid(format!("duplicate announce shard {}", g.shard_id)));
      }
      if g.owner != u.id.0 {
        return Err(Error::Invalid(format!(
          "announce shard {} owner {} != member {}",
          g.shard_id, g.owner, u.id.0
        )));
      }
      let shard = ShardId::new(g.shard_id);
      let epoch = Epoch::new(g.epoch);
      let current = self.view.match_shard_override(shard, DeadlineMs(0));
      let retired = self
        .retired_grant_map
        .get(&shard)
        .is_some_and(|&(o, ep)| o == u.id && epoch <= ep);
      if retired {
        return Err(invalid(format!(
          "stale grant epoch {} for shard {}",
          g.epoch, g.shard_id
        )));
      }
      if let Some(max) = self.view.shard_max_epoch(shard)
        && epoch <= max
      {
        if epoch == max && current == Some((u.id, epoch)) {
          repeated += 1;
          continue;
        }
        return Err(invalid(format!(
          "stale grant epoch {} for shard {}",
          g.epoch, g.shard_id
        )));
      }
      if let Some((cur, _)) = current
        && cur != u.id
      {
        return Err(Error::Invalid(format!(
          "announce shard {} currently owned by {}",
          g.shard_id, cur.0
        )));
      }
    }
    if repeated == 0 {
      return Ok(false);
    }
    // A lost reply may cause another seed to receive the same announcement.
    // A retry may observe existing state, never resize, reactivate or add a grant.
    if repeated != grant_li.len()
      || (shard_count != 0 && shard_count != self.shard_count)
      || !member.is_some_and(|m| {
        m.state == MemberState::Active
          && m.incarnation == u.incarnation
          && m.locality == u.locality
          && m.endpoint_li == u.endpoint_li
          && m.roles == u.roles
          && m.ready_roles == u.ready_roles
      })
    {
      return Err(Error::Invalid("inconsistent announcement retry".into()));
    }
    Ok(true)
  }

  /// Returns the fail-closed conflict when a committed shard domain disagrees with a requested count.
  fn domain_conflict(&self, shard_count: u32) -> Option<Error> {
    (self.format_committed && shard_count > 0 && shard_count != self.shard_count).then(|| {
      Error::Invalid(format!(
        "shard format conflict: committed shard_count {} differs from requested {shard_count}",
        self.shard_count
      ))
    })
  }

  fn announce(
    &mut self,
    u: MemberUpdate,
    grant_li: Vec<WireShardGrant>,
    shard_count: u32,
    now: u64,
  ) -> Result<TopoMutOut> {
    if shard_count > 0 {
      validate_shard_format(shard_count, self.route_alg_ver)?;
    }
    if let Some(err) = self.domain_conflict(shard_count) {
      return Err(err);
    }
    if self.validate_announce(&u, &grant_li, shard_count)? {
      return Ok(TopoMutOut::Snap(self.shard_count, self.view.snapshot()));
    }
    let ts = DeadlineMs::new(now);
    let mut changed = shard_count > 0 && self.shard_count != shard_count;
    match self.view.member(u.id) {
      None => {
        self.rejoin_member(&u, ts)?;
        changed = true;
      }
      Some(ex) if u.incarnation > ex.incarnation => {
        self.rejoin_member(&u, ts)?;
        changed = true;
      }
      Some(ex) => {
        if u.active && (ex.state == MemberState::Joining || ex.ready_roles != u.ready_roles) {
          self
            .view
            .activate_member(u.id, u.incarnation, u.ready_roles, ts)
            .map_err(srv)?;
          changed = true;
        } else if !u.active && ex.state == MemberState::Active {
          self
            .view
            .begin_drain(u.id, u.incarnation, ts)
            .map_err(srv)?;
          if grant_li.is_empty() {
            self.clear_member_shard_overrides(u.id)?;
          }
          changed = true;
        }
      }
    }
    for g in grant_li {
      let shard = ShardId::new(g.shard_id);
      let owner = NodeId::new(g.owner);
      let ver = self.view.ver();
      let ov = OwnerOverride {
        owner,
        epoch: Epoch::new(g.epoch),
        expire_ms: None,
        reason: OverrideReason::Failover,
      };
      self
        .view
        .set_shard_override_at_ver(shard, ov, ver)
        .map_err(srv)?;
      self.shard_override_owner_map.insert(shard, owner);
      self.prune_retired_for(shard);
      changed = true;
    }
    if shard_count > 0 {
      self.shard_count = shard_count;
    }
    self.format_committed = true;
    if changed {
      self.wake_waiters();
    }
    Ok(TopoMutOut::Snap(self.shard_count, self.view.snapshot()))
  }

  pub(in super::super) fn upsert_grant(
    &mut self,
    shard: ShardId,
    owner: NodeId,
    epoch: Epoch,
  ) -> Result<TopoMutOut> {
    // Membership or an earlier-incarnation lease may retire before revoke reaches the log.
    if self.view.member(owner).is_some_and(|m| {
      m.state != MemberState::Active || !m.ready_roles.contains(NodeRoleMask::DATA)
    }) || self
      .retired_grant_map
      .get(&shard)
      .is_some_and(|&(o, ep)| o == owner && epoch <= ep)
    {
      return Ok(TopoMutOut::Changed(false));
    }
    if self
      .view
      .shard_max_epoch(shard)
      .is_some_and(|cur| epoch <= cur)
    {
      return Ok(TopoMutOut::Changed(false));
    }
    let ver = self.view.ver();
    self
      .view
      .set_shard_override_at_ver(
        shard,
        OwnerOverride {
          owner,
          epoch,
          expire_ms: None,
          reason: OverrideReason::Failover,
        },
        ver,
      )
      .map_err(srv)?;
    self.shard_override_owner_map.insert(shard, owner);
    self.prune_retired_for(shard);
    self.wake_waiters();
    Ok(TopoMutOut::Changed(true))
  }

  pub(in super::super) fn exec(&mut self, cmd: TopoMut) -> Result<TopoMutOut> {
    match cmd {
      TopoMut::SetShardCount(sc) => {
        validate_shard_format(sc, self.route_alg_ver)?;
        if let Some(err) = self.domain_conflict(sc) {
          return Err(err);
        }
        let ch = self.shard_count != sc;
        if ch {
          self.shard_count = sc;
          self.wake_waiters();
        }
        self.format_committed = true;
        Ok(TopoMutOut::Changed(ch))
      }
      TopoMut::InitFormat {
        shard_count,
        route_alg_ver,
      } => exec_init_format(self, shard_count, route_alg_ver),
      TopoMut::AllocInc {
        id,
        locality,
        endpoint_li,
        roles,
        ready_roles,
        active,
        now,
      } => {
        if endpoint_li.validate().is_err() || !roles.contains(ready_roles) {
          return Err(invalid(String::from("invalid allocate_incarnation args")));
        }
        let next_inc = self
          .incarnation_hwm_map
          .get(&id)
          .copied()
          .unwrap_or(0)
          .max(self.view.member(id).map_or(0, |m| m.incarnation))
          .saturating_add(1)
          .max(1);
        let u = MemberUpdate {
          id,
          incarnation: next_inc,
          locality,
          endpoint_li,
          roles,
          ready_roles,
          active,
        };
        self.rejoin_member(&u, DeadlineMs::new(now))?;
        self.format_committed = true;
        self.wake_waiters();
        let (ver, sc, snap) = self.snapshot();
        Ok(TopoMutOut::Inc(next_inc, ver, sc, snap))
      }
      TopoMut::Announce {
        update: u,
        grant_li,
        shard_count,
        now,
      } => self.announce(u, grant_li, shard_count, now),
      TopoMut::UpdateEndpoints {
        id,
        incarnation,
        endpoint_li,
        expected_ver,
        now,
      } => {
        let changed = self
          .view
          .update_endpoints(
            id,
            incarnation,
            endpoint_li,
            expected_ver,
            DeadlineMs::new(now),
          )
          .map_err(srv)?
          .is_some();
        if changed {
          self.wake_waiters();
        }
        Ok(TopoMutOut::Changed(changed))
      }
      TopoMut::UpsertGrant {
        shard,
        owner,
        epoch,
      } => self.upsert_grant(shard, owner, epoch),
      TopoMut::RemoveGrant {
        shard,
        owner,
        epoch,
      } => {
        if self
          .view
          .match_shard_override(shard, DeadlineMs(0))
          .is_none_or(|(cur, ep)| cur != owner || epoch.is_some_and(|expected| expected != ep))
        {
          return Ok(TopoMutOut::Changed(false));
        }
        let ver = self.view.ver();
        self.view.clear_shard_override(shard, ver).map_err(srv)?;
        self.shard_override_owner_map.remove(&shard);
        self.wake_waiters();
        Ok(TopoMutOut::Changed(true))
      }
      TopoMut::RedirectGrant {
        shard,
        owner,
        epoch,
        target_owner,
      } => {
        if self
          .view
          .match_shard_override(shard, DeadlineMs(0))
          .is_none_or(|(cur, ep)| cur != owner || ep != epoch)
        {
          return Ok(TopoMutOut::Changed(false));
        }
        #[cfg(any(feature = "role-consensus", feature = "role-kv"))]
        let ring_owner = self
          .view
          .ring()
          .map(|r| NodeId(r.route_shard(memento_hash::ShardId(shard.0)).0));
        #[cfg(not(any(feature = "role-consensus", feature = "role-kv")))]
        let ring_owner: Option<NodeId> = None;
        let members = self.view.cluster_topo();
        let successor = super::select_drain_successor_from_members(
          shard,
          owner,
          target_owner,
          ring_owner,
          &members.member_li,
        )?;
        let ver = self.view.ver();
        self
          .view
          .redirect_shard_override_at_ver(shard, owner, successor, epoch, ver)
          .map_err(srv)?;
        self.shard_override_owner_map.insert(shard, successor);
        self.wake_waiters();
        Ok(TopoMutOut::Changed(true))
      }
      TopoMut::BeginDrain {
        id,
        incarnation,
        now,
      } => {
        self
          .view
          .begin_drain(id, incarnation, DeadlineMs::new(now))
          .map_err(srv)?;
        self.wake_waiters();
        Ok(TopoMutOut::Changed(true))
      }
      TopoMut::MarkDown {
        id,
        incarnation,
        now,
      } => {
        let Some(ex) = self.view.member(id) else {
          return Ok(TopoMutOut::Changed(false));
        };
        if ex.incarnation != incarnation {
          return Err(invalid(format!(
            "stale incarnation {incarnation} != {}",
            ex.incarnation
          )));
        }
        if ex.state == MemberState::Down {
          return Ok(TopoMutOut::Changed(false));
        }
        self
          .view
          .mark_down(id, incarnation, DeadlineMs::new(now))
          .map_err(srv)?;
        self.clear_member_shard_overrides(id)?;
        self.wake_waiters();
        Ok(TopoMutOut::Changed(true))
      }
      TopoMut::MergeSnapshot { shard_count, snap } => {
        if shard_count > 0 {
          validate_shard_format(shard_count, self.route_alg_ver)?;
        }
        if let Some(err) = self.domain_conflict(shard_count) {
          return Err(err);
        }
        if snap.ver < self.view.ver() {
          return Ok(TopoMutOut::Changed(false));
        }
        let prev_ver = self.view.ver();
        let installed = self.view.install_snapshot(&snap).map_err(srv)?;
        if !installed {
          return Ok(TopoMutOut::Changed(false));
        }
        for m in &snap.member_li {
          let slot = self.incarnation_hwm_map.entry(m.id).or_insert(0);
          *slot = (*slot).max(m.incarnation);
        }
        self.shard_override_owner_map.clear();
        for &(shard, ov, _) in &snap.shard_override_li {
          self.shard_override_owner_map.insert(shard, ov.owner);
        }
        self.prune_all_retired();
        let changed = commit_recovered_snapshot(self, shard_count, snap.ver > prev_ver);
        if changed {
          self.wake_waiters();
        }
        Ok(TopoMutOut::Changed(changed))
      }
      TopoMut::ApplyOps(op_li) => {
        if op_li.is_empty() {
          return Ok(TopoMutOut::Changed(false));
        }
        for op in &op_li {
          match op {
            TopoOp::UpsertMember { id, .. } if id.0 == 0 => {
              return Err(invalid(String::from("member node_id must be non-zero")));
            }
            TopoOp::SetShardOverride { entry, .. } | TopoOp::SetPrefixOverride { entry, .. }
              if entry.owner.0 == 0 =>
            {
              return Err(invalid(String::from(
                "shard owner node_id must be non-zero",
              )));
            }
            _ => {}
          }
        }
        let next_ver = TopoVer(self.view.ver().0.saturating_add(1));
        let out = self
          .view
          .apply_ordered(TopoDelta {
            ver: next_ver,
            op_li,
          })
          .map_err(srv)?;
        let changed = if let ApplyOutcome::Applied(ref delta_li) = out {
          for delta in delta_li {
            for op in &delta.op_li {
              match op {
                TopoOp::UpsertMember {
                  id, incarnation, ..
                } => {
                  let slot = self.incarnation_hwm_map.entry(*id).or_insert(0);
                  *slot = (*slot).max(*incarnation);
                }
                TopoOp::SetShardOverride { shard, entry } => {
                  self.shard_override_owner_map.insert(*shard, entry.owner);
                }
                TopoOp::ClearShardOverride { shard } => {
                  self.shard_override_owner_map.remove(shard);
                }
                _ => {}
              }
            }
          }
          !delta_li.is_empty()
        } else {
          false
        };
        if changed {
          self.wake_waiters();
        }
        Ok(TopoMutOut::Changed(changed))
      }
    }
  }
}
