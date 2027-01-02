//! Deterministic replicated lease state machine and thin `SVC_LEASE` RPC protocol.

mod barrier;
pub mod codec;
mod early_ring;
pub mod host;
mod propose;
pub mod rpc;

use std::collections::BTreeSet;

use anydb_spi_cluster::{DriverErr, DriverResult, LeaseGrant, Slot as SpiSlot};
use anydb_spi_type::{DeadlineMs, Epoch, NodeId, ShardId};
use ihash::{HashMap, HashMapExt, HashSet, HashSetExt};

use self::rpc::WireLeaseView;
pub use self::{
  barrier::map_lease_drop_reason,
  codec::{
    LeaseCmd, MAX_LEASE_CMD_BYTES, ShardAuthEntry, ShardLeaseState, decode_cmd, decode_snapshot,
    decode_snapshot_each, encode_cmd, encode_cmd_into, try_encode_snapshot,
    try_encode_snapshot_entries,
  },
};

/// Authoritative consensus-replicated lease status for one shard.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ShardAuthView {
  /// Highest monotonically fenced epoch decided by the consensus quorum.
  pub fenced_epoch: Epoch,
  /// Currently serviceable published lease, or `None` while recovering / revoked.
  pub serviceable: Option<LeaseGrant>,
}

#[derive(Debug, Clone, Copy, Default)]
struct RuntimeShardEntry {
  auth: ShardAuthEntry,
  obs_at_ms: Option<u64>,
}

/// Pure deterministic state machine tracking authoritative shard lease ownership across log slots.
#[derive(Default)]
pub struct LeaseStateMachine {
  /// Highest contiguous consensus slot applied to this state machine.
  pub last_slot: Option<SpiSlot>,
  shard_map: HashMap<u64, RuntimeShardEntry>,
  ordered_shards: BTreeSet<u64>,
  down_members: BTreeSet<u64>,
  retired_grants: HashMap<u64, (u64, u64)>,
}

impl LeaseStateMachine {
  /// Creates an empty lease state machine starting before slot 0.
  #[must_use]
  pub fn new() -> Self {
    Self {
      last_slot: None,
      shard_map: HashMap::new(),
      ordered_shards: BTreeSet::new(),
      down_members: BTreeSet::new(),
      retired_grants: HashMap::new(),
    }
  }

  fn record_retired_grant(&mut self, shard: u64, owner: u64, epoch: u64) {
    match self.retired_grants.get_mut(&shard) {
      Some(entry) if entry.1 >= epoch => {}
      Some(entry) => *entry = (owner, epoch),
      None => {
        self.retired_grants.insert(shard, (owner, epoch));
      }
    }
  }

  fn retire_serviceable_for_owner(&mut self, owner: u64) {
    let mut retired = Vec::new();
    for (&shard, entry) in &self.shard_map {
      if let ShardLeaseState::Serviceable {
        owner: s_owner,
        epoch: s_epoch,
        ..
      } = entry.auth.state
        && s_owner == owner
      {
        retired.push((shard, s_epoch));
      }
    }
    for (shard, epoch) in retired {
      self.record_retired_grant(shard, owner, epoch);
    }
  }

  /// Iterates zero-allocation over all `Pending` or `Serviceable` leases owned by `owner`,
  /// invoking `f(shard, epoch)` in deterministic shard order.
  pub fn for_each_owner_lease(&self, owner: u64, mut f: impl FnMut(u64, u64)) {
    for &shard in &self.ordered_shards {
      if let Some(entry) = self.shard_map.get(&shard)
        && let ShardLeaseState::Serviceable {
          owner: s_owner,
          epoch,
          ..
        }
        | ShardLeaseState::Pending {
          owner: s_owner,
          epoch,
        } = entry.auth.state
        && s_owner == owner
      {
        f(shard, epoch);
      }
    }
  }

  /// Replaces the down-member set and merges retired lease grants from committed topology state.
  /// When `reset_retired` is `true` (after snapshot install), prior retired entries are cleared.
  pub fn sync_member_liveness(
    &mut self,
    down_members: impl IntoIterator<Item = u64>,
    retired_grants: impl IntoIterator<Item = (u64, u64, u64)>,
    reset_retired: bool,
  ) {
    self.down_members.clear();
    if reset_retired {
      self.retired_grants.clear();
    }
    for (shard, owner, epoch) in retired_grants {
      self.record_retired_grant(shard, owner, epoch);
    }
    for owner in down_members {
      self.down_members.insert(owner);
      self.retire_serviceable_for_owner(owner);
    }
  }

  /// Returns `true` when `owner` is marked `Down` in the synced topology state.
  #[must_use]
  pub fn is_member_down(&self, owner: u64) -> bool {
    self.down_members.contains(&owner)
  }

  /// Returns `true` when `(shard, owner, epoch)` is retired and cannot be renewed.
  #[must_use]
  pub fn is_grant_retired(&self, shard: u64, owner: u64, epoch: u64) -> bool {
    self
      .retired_grants
      .get(&shard)
      .is_some_and(|&(r_owner, r_epoch)| r_owner == owner && epoch <= r_epoch)
  }

  fn expect_next_slot(&self, slot: SpiSlot) -> DriverResult<()> {
    match self.last_slot {
      None if slot.0 == 0 => Ok(()),
      None => Err(DriverErr::Internal(
        format!("non-zero initial lease slot {}", slot.0).into(),
      )),
      Some(prev) => {
        let expected = prev
          .0
          .checked_add(1)
          .ok_or_else(|| DriverErr::Internal("lease slot overflow".into()))?;
        if slot.0 == expected {
          Ok(())
        } else {
          Err(DriverErr::Internal(
            format!(
              "non-contiguous lease slot: expected {expected}, got {}",
              slot.0
            )
            .into(),
          ))
        }
      }
    }
  }

  /// Replaces state from a verified snapshot through `through` and restarts local TTL observation.
  pub fn apply_snapshot(
    &mut self,
    through: SpiSlot,
    state_byte: &[u8],
    local_now_ms: u64,
  ) -> DriverResult<()> {
    if self.last_slot.is_some_and(|prev| prev >= through) {
      return Err(DriverErr::Internal("duplicate lease snapshot slot".into()));
    }
    let mut next_map = HashMap::new();
    let mut next_ordered = BTreeSet::new();
    let mut seen_empty = HashSet::new();
    decode_snapshot_each(state_byte, |shard, auth| {
      if auth.fenced_epoch == 0 && matches!(auth.state, ShardLeaseState::Empty) {
        if !seen_empty.insert(shard) || next_map.contains_key(&shard) {
          return Err(DriverErr::Internal(
            "corrupt lease snapshot: duplicate shard".into(),
          ));
        }
        return Ok(());
      }
      if seen_empty.contains(&shard) {
        return Err(DriverErr::Internal(
          "corrupt lease snapshot: duplicate shard".into(),
        ));
      }
      let obs_at_ms =
        matches!(auth.state, ShardLeaseState::Serviceable { .. }).then_some(local_now_ms);
      if next_map
        .insert(shard, RuntimeShardEntry { auth, obs_at_ms })
        .is_some()
      {
        return Err(DriverErr::Internal(
          "corrupt lease snapshot: duplicate shard".into(),
        ));
      }
      next_ordered.insert(shard);
      Ok(())
    })?;
    self.shard_map = next_map;
    self.ordered_shards = next_ordered;
    self.down_members.clear();
    self.retired_grants.clear();
    self.last_slot = Some(through);
    Ok(())
  }

  /// Advances `last_slot` across a non-lease configuration transition slot.
  pub fn apply_config_slot(&mut self, slot: SpiSlot) -> DriverResult<()> {
    self.expect_next_slot(slot)?;
    self.last_slot = Some(slot);
    Ok(())
  }

  /// Advances `last_slot` across a non-lease multiplexed log slot (for example `TAG_TOPO`).
  pub fn apply_skip_slot(&mut self, slot: SpiSlot) -> DriverResult<()> {
    self.expect_next_slot(slot)?;
    self.last_slot = Some(slot);
    Ok(())
  }

  /// Serializes the deterministic shard lease map into a canonical snapshot payload,
  /// failing cleanly if entry count exceeds `u32::MAX`.
  pub fn try_export_snapshot(&self) -> DriverResult<Vec<u8>> {
    codec::try_encode_snapshot_iter(
      self.ordered_shards.len(),
      self
        .ordered_shards
        .iter()
        .filter_map(|shard| self.shard_map.get(shard).map(|entry| (*shard, entry.auth))),
    )
  }

  /// Applies one committed [`LeaseCmd`] at `slot`, returning the per-command business outcome.
  pub fn apply_cmd(
    &mut self,
    slot: SpiSlot,
    cmd: LeaseCmd,
    local_now_ms: u64,
  ) -> Result<DriverResult<Option<LeaseGrant>>, DriverErr> {
    self
      .apply_cmd_with_seq(slot, cmd, local_now_ms)
      .map(|res| res.map(|opt| opt.map(|(grant, _)| grant)))
  }

  /// Applies one committed [`LeaseCmd`] at `slot`, returning `(LeaseGrant, seq)` for grant commands.
  pub(crate) fn apply_cmd_with_seq(
    &mut self,
    slot: SpiSlot,
    cmd: LeaseCmd,
    local_now_ms: u64,
  ) -> Result<DriverResult<Option<(LeaseGrant, u64)>>, DriverErr> {
    self.expect_next_slot(slot)?;
    self.last_slot = Some(slot);
    let biz_res = match cmd {
      LeaseCmd::Barrier => Ok(None),
      LeaseCmd::BeginHandoff {
        shard,
        owner,
        expected_epoch,
        expected_gen,
        elapsed_ms,
      } => {
        if self.is_member_down(owner) {
          Err(DriverErr::Fenced)
        } else if let Some(entry) = self.shard_map.get_mut(&shard) {
          if let ShardLeaseState::Serviceable {
            owner: s_owner,
            epoch: s_epoch,
            seq: s_seq,
            ttl_ms: s_ttl_ms,
          } = entry.auth.state
            && !(s_epoch == expected_epoch && s_seq == expected_gen && elapsed_ms >= s_ttl_ms)
          {
            if s_owner != owner {
              Err(DriverErr::NotLeader {
                hint: Some(NodeId(s_owner)),
              })
            } else if s_epoch != expected_epoch {
              Err(DriverErr::StaleEpoch {
                expected: Epoch(s_epoch),
                actual: Epoch(expected_epoch),
              })
            } else {
              Err(DriverErr::LeaseActive)
            }
          } else if !matches!(entry.auth.state, ShardLeaseState::Serviceable { .. })
            && expected_epoch != entry.auth.fenced_epoch
          {
            Err(DriverErr::StaleEpoch {
              expected: Epoch(entry.auth.fenced_epoch),
              actual: Epoch(expected_epoch),
            })
          } else if let Some(new_epoch) = entry.auth.fenced_epoch.checked_add(1) {
            entry.auth.fenced_epoch = new_epoch;
            entry.auth.state = ShardLeaseState::Pending {
              owner,
              epoch: new_epoch,
            };
            entry.obs_at_ms = None;
            Ok(Some((
              LeaseGrant {
                shard: ShardId(shard),
                owner: NodeId(owner),
                epoch: Epoch(new_epoch),
                expire_ms: DeadlineMs(0),
              },
              0,
            )))
          } else {
            Err(DriverErr::InvalidInput("lease epoch overflow".into()))
          }
        } else if expected_epoch != 0 {
          Err(DriverErr::StaleEpoch {
            expected: Epoch(0),
            actual: Epoch(expected_epoch),
          })
        } else {
          let new_epoch = 1;
          self.shard_map.insert(
            shard,
            RuntimeShardEntry {
              auth: ShardAuthEntry {
                fenced_epoch: new_epoch,
                state: ShardLeaseState::Pending {
                  owner,
                  epoch: new_epoch,
                },
              },
              obs_at_ms: None,
            },
          );
          self.ordered_shards.insert(shard);
          Ok(Some((
            LeaseGrant {
              shard: ShardId(shard),
              owner: NodeId(owner),
              epoch: Epoch(new_epoch),
              expire_ms: DeadlineMs(0),
            },
            0,
          )))
        }
      }
      LeaseCmd::Publish {
        shard,
        owner,
        epoch,
        ttl_ms,
      } => {
        if self.is_member_down(owner) {
          Err(DriverErr::Fenced)
        } else if let Some(entry) = self.shard_map.get_mut(&shard) {
          if entry.auth.fenced_epoch != epoch {
            Err(DriverErr::StaleEpoch {
              expected: Epoch(entry.auth.fenced_epoch),
              actual: Epoch(epoch),
            })
          } else if ttl_ms == 0 {
            Err(DriverErr::InvalidInput("lease ttl_ms must be > 0".into()))
          } else {
            match entry.auth.state {
              ShardLeaseState::Pending {
                owner: p_owner,
                epoch: p_epoch,
              } if p_owner == owner && p_epoch == epoch => {
                let seq = 1;
                entry.auth.state = ShardLeaseState::Serviceable {
                  owner,
                  epoch,
                  seq,
                  ttl_ms,
                };
                entry.obs_at_ms = Some(local_now_ms);
                if self
                  .retired_grants
                  .get(&shard)
                  .is_some_and(|&(_, r_epoch)| epoch > r_epoch)
                {
                  self.retired_grants.remove(&shard);
                }
                Ok(Some((
                  LeaseGrant {
                    shard: ShardId(shard),
                    owner: NodeId(owner),
                    epoch: Epoch(epoch),
                    expire_ms: DeadlineMs(local_now_ms.saturating_add(ttl_ms)),
                  },
                  seq,
                )))
              }
              ShardLeaseState::Serviceable {
                owner: s_owner,
                epoch: s_epoch,
                seq: s_seq,
                ttl_ms: s_ttl_ms,
              } if s_owner == owner && s_epoch == epoch => {
                if s_seq != 1 {
                  Err(DriverErr::InvalidInput("superseded lease grant".into()))
                } else if s_ttl_ms != ttl_ms {
                  Err(DriverErr::InvalidInput("mismatched lease ttl_ms".into()))
                } else {
                  // Idempotent retry after a prior Publish committed and its reply was lost.
                  let expire_ms = entry.obs_at_ms.map_or(0, |t| t.saturating_add(s_ttl_ms));
                  Ok(Some((
                    LeaseGrant {
                      shard: ShardId(shard),
                      owner: NodeId(owner),
                      epoch: Epoch(epoch),
                      expire_ms: DeadlineMs(expire_ms),
                    },
                    s_seq,
                  )))
                }
              }
              _ => Err(DriverErr::InvalidInput(
                "missing matching pending lease handoff".into(),
              )),
            }
          }
        } else if epoch != 0 {
          Err(DriverErr::StaleEpoch {
            expected: Epoch(0),
            actual: Epoch(epoch),
          })
        } else if ttl_ms == 0 {
          Err(DriverErr::InvalidInput("lease ttl_ms must be > 0".into()))
        } else {
          Err(DriverErr::InvalidInput(
            "missing matching pending lease handoff".into(),
          ))
        }
      }
      LeaseCmd::Renew {
        shard,
        owner,
        epoch,
        prev_gen,
        ttl_ms,
      } => {
        let down_or_retired =
          self.is_member_down(owner) || self.is_grant_retired(shard, owner, epoch);
        if prev_gen == 0 {
          Err(DriverErr::InvalidInput("lease prev_gen must be > 0".into()))
        } else if let Some(entry) = self.shard_map.get_mut(&shard) {
          if entry.auth.fenced_epoch != epoch {
            Err(DriverErr::StaleEpoch {
              expected: Epoch(entry.auth.fenced_epoch),
              actual: Epoch(epoch),
            })
          } else if ttl_ms == 0 {
            Err(DriverErr::InvalidInput("lease ttl_ms must be > 0".into()))
          } else if let ShardLeaseState::Serviceable {
            owner: s_owner,
            seq: s_seq,
            ttl_ms: s_ttl_ms,
            ..
          } = entry.auth.state
          {
            if s_owner != owner {
              Err(DriverErr::NotLeader {
                hint: Some(NodeId(s_owner)),
              })
            } else if down_or_retired {
              Err(DriverErr::Fenced)
            } else if s_seq == prev_gen {
              if let Some(next_seq) = s_seq.checked_add(1) {
                entry.auth.state = ShardLeaseState::Serviceable {
                  owner,
                  epoch,
                  seq: next_seq,
                  ttl_ms,
                };
                entry.obs_at_ms = Some(local_now_ms);
                Ok(Some((
                  LeaseGrant {
                    shard: ShardId(shard),
                    owner: NodeId(owner),
                    epoch: Epoch(epoch),
                    expire_ms: DeadlineMs(local_now_ms.saturating_add(ttl_ms)),
                  },
                  next_seq,
                )))
              } else {
                Err(DriverErr::InvalidInput("lease seq overflow".into()))
              }
            } else if prev_gen > 0 && prev_gen.checked_add(1) == Some(s_seq) {
              if s_ttl_ms != ttl_ms {
                Err(DriverErr::InvalidInput("mismatched lease ttl_ms".into()))
              } else {
                // Idempotent retry after a prior Renew committed and its reply was lost.
                let expire_ms = entry.obs_at_ms.map_or(0, |t| t.saturating_add(s_ttl_ms));
                Ok(Some((
                  LeaseGrant {
                    shard: ShardId(shard),
                    owner: NodeId(owner),
                    epoch: Epoch(epoch),
                    expire_ms: DeadlineMs(expire_ms),
                  },
                  s_seq,
                )))
              }
            } else {
              Err(DriverErr::InvalidInput("superseded lease grant".into()))
            }
          } else {
            Err(not_found(ShardId(shard)))
          }
        } else if epoch != 0 {
          Err(DriverErr::StaleEpoch {
            expected: Epoch(0),
            actual: Epoch(epoch),
          })
        } else if ttl_ms == 0 {
          Err(DriverErr::InvalidInput("lease ttl_ms must be > 0".into()))
        } else {
          Err(not_found(ShardId(shard)))
        }
      }
      LeaseCmd::Revoke {
        shard,
        owner,
        epoch,
        seq,
      } => {
        let Some(entry) = self.shard_map.get_mut(&shard) else {
          return Ok(if epoch != 0 {
            Err(DriverErr::StaleEpoch {
              expected: Epoch(0),
              actual: Epoch(epoch),
            })
          } else {
            Err(not_found(ShardId(shard)))
          });
        };
        if entry.auth.fenced_epoch != epoch {
          Err(DriverErr::StaleEpoch {
            expected: Epoch(entry.auth.fenced_epoch),
            actual: Epoch(epoch),
          })
        } else if let ShardLeaseState::Serviceable {
          owner: s_owner,
          seq: s_seq,
          ..
        } = entry.auth.state
        {
          if s_owner != owner {
            Err(DriverErr::NotLeader {
              hint: Some(NodeId(s_owner)),
            })
          } else if s_seq != seq {
            Err(DriverErr::InvalidInput("superseded lease grant".into()))
          } else {
            entry.auth.state = ShardLeaseState::Empty;
            entry.obs_at_ms = None;
            Ok(None)
          }
        } else {
          Err(not_found(ShardId(shard)))
        }
      }
    };
    Ok(biz_res)
  }

  /// Computes `(expected_epoch, expected_gen, elapsed_ms)` for a `BeginHandoff` proposal.
  pub fn begin_handoff_args(
    &self,
    shard: ShardId,
    _owner: NodeId,
    local_now_ms: u64,
  ) -> (u64, u64, u64) {
    let Some(entry) = self.shard_map.get(&shard.0) else {
      return (0, 0, 0);
    };
    match entry.auth.state {
      ShardLeaseState::Serviceable { epoch, seq, .. } => {
        let elapsed_ms = entry
          .obs_at_ms
          .map_or(0, |obs_at| local_now_ms.saturating_sub(obs_at));
        (epoch, seq, elapsed_ms)
      }
      ShardLeaseState::Empty | ShardLeaseState::Pending { .. } => (entry.auth.fenced_epoch, 0, 0),
    }
  }

  /// Returns the current lifecycle state for `shard` (`Empty` when absent).
  pub fn lease_state(&self, shard: ShardId) -> ShardLeaseState {
    self
      .shard_map
      .get(&shard.0)
      .map_or(ShardLeaseState::Empty, |e| e.auth.state)
  }

  /// Builds a [`WireLeaseView`] from a single `shard_map` lookup without `observed_mono` probing.
  pub fn wire_view(&self, shard: ShardId) -> Option<WireLeaseView> {
    let entry = self.shard_map.get(&shard.0)?;
    let (owner, epoch, seq, ttl_ms) = match entry.auth.state {
      ShardLeaseState::Serviceable {
        owner,
        epoch,
        seq,
        ttl_ms,
      } => (Some(owner), epoch, seq, ttl_ms),
      ShardLeaseState::Empty | ShardLeaseState::Pending { .. } => (None, 0, 0, 0),
    };
    Some(WireLeaseView {
      fenced_epoch: entry.auth.fenced_epoch,
      owner,
      epoch,
      seq,
      ttl_ms,
    })
  }

  /// Validates that `shard` is currently serviceable for `(owner, epoch, expected_gen)`.
  pub fn validate_serviceable_exact(
    &self,
    shard: ShardId,
    owner: NodeId,
    epoch: Epoch,
    expected_gen: u64,
  ) -> DriverResult<()> {
    let Some(entry) = self.shard_map.get(&shard.0) else {
      return Err(not_found(shard));
    };
    if entry.auth.fenced_epoch != epoch.0 {
      return Err(DriverErr::StaleEpoch {
        expected: Epoch(entry.auth.fenced_epoch),
        actual: epoch,
      });
    }
    let ShardLeaseState::Serviceable {
      owner: s_owner,
      seq: s_seq,
      ..
    } = entry.auth.state
    else {
      return Err(not_found(shard));
    };
    if s_owner != owner.0 {
      return Err(DriverErr::NotLeader {
        hint: Some(NodeId(s_owner)),
      });
    }
    if s_seq != expected_gen {
      return Err(DriverErr::InvalidInput("superseded lease grant".into()));
    }
    Ok(())
  }

  /// Builds a [`ShardAuthView`] for `shard` using local observation timestamps.
  pub fn view(&self, shard: ShardId) -> Option<ShardAuthView> {
    let entry = self.shard_map.get(&shard.0)?;
    let serviceable = match entry.auth.state {
      ShardLeaseState::Serviceable {
        owner,
        epoch,
        seq: _,
        ttl_ms,
      } => {
        let expire_ms = entry.obs_at_ms.map_or(0, |t| t.saturating_add(ttl_ms));
        Some(LeaseGrant {
          shard,
          owner: NodeId(owner),
          epoch: Epoch(epoch),
          expire_ms: DeadlineMs(expire_ms),
        })
      }
      ShardLeaseState::Empty | ShardLeaseState::Pending { .. } => None,
    };
    Some(ShardAuthView {
      fenced_epoch: Epoch(entry.auth.fenced_epoch),
      serviceable,
    })
  }
}

/// Builds a canonical `NotFound` error for `shard`.
pub fn not_found(shard: ShardId) -> DriverErr {
  DriverErr::NotFound(format!("shard {shard} lease not found").into())
}

/// Validates that `grant` matches the authoritative `view`.
pub fn validate_view_against_grant(
  grant: LeaseGrant,
  view: Option<ShardAuthView>,
) -> DriverResult<()> {
  let Some(v) = view else {
    return Err(not_found(grant.shard));
  };
  if grant.epoch != v.fenced_epoch {
    return Err(DriverErr::StaleEpoch {
      expected: v.fenced_epoch,
      actual: grant.epoch,
    });
  }
  let Some(s) = v.serviceable else {
    return Err(not_found(grant.shard));
  };
  if grant.owner != s.owner {
    return Err(DriverErr::NotLeader {
      hint: Some(s.owner),
    });
  }
  Ok(())
}
