//! Deterministic replicated lease state machine and thin `SVC_LEASE` RPC protocol.

pub mod codec;
pub mod host;
mod propose;
pub mod rpc;

use anydb_spi_cluster::{DriverErr, DriverResult, LeaseGrant, Slot as SpiSlot};
use anydb_spi_type::{DeadlineMs, Epoch, NodeId, ShardId};
use ihash::{HashMap, HashMapExt};

pub use self::codec::{
  LeaseCmd, MAX_LEASE_CMD_BYTES, ShardAuthEntry, ShardLeaseState, decode_cmd, decode_snapshot,
  encode_cmd, encode_cmd_into, encode_snapshot, try_encode_snapshot, try_encode_snapshot_entries,
};
use self::rpc::WireLeaseView;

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
}

impl LeaseStateMachine {
  /// Creates an empty lease state machine starting before slot 0.
  #[must_use]
  pub fn new() -> Self {
    Self {
      last_slot: None,
      shard_map: HashMap::new(),
    }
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
    let decoded = decode_snapshot(state_byte)?;
    if self.last_slot.is_some_and(|prev| prev >= through) {
      return Err(DriverErr::Internal("duplicate lease snapshot slot".into()));
    }
    self.shard_map.clear();
    self.shard_map.reserve(decoded.len());
    for (shard, auth) in decoded {
      let obs_at_ms = matches!(auth.state, ShardLeaseState::Serviceable { .. })
        .then_some(local_now_ms);
      self.shard_map.insert(shard, RuntimeShardEntry { auth, obs_at_ms });
    }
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
    let mut entry_li: Vec<(u64, ShardAuthEntry)> =
      self.shard_map.iter().map(|(&k, v)| (k, v.auth)).collect();
    entry_li.sort_unstable_by_key(|(k, _)| *k);
    try_encode_snapshot_entries(&entry_li)
  }

  /// Serializes the deterministic shard lease map into a canonical snapshot payload.
  pub fn export_snapshot(&self) -> Vec<u8> {
    self.try_export_snapshot().unwrap_or_default()
  }

  /// Applies one committed [`LeaseCmd`] at `slot`, returning the per-command business outcome.
  pub fn apply_cmd(
    &mut self,
    slot: SpiSlot,
    cmd: LeaseCmd,
    local_now_ms: u64,
  ) -> Result<DriverResult<Option<LeaseGrant>>, DriverErr> {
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
        let entry = self.shard_map.entry(shard).or_default();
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
            Err(DriverErr::InvalidInput("active lease not expired".into()))
          }
        } else if !matches!(entry.auth.state, ShardLeaseState::Serviceable { .. })
          && expected_epoch != entry.auth.fenced_epoch
        {
          Err(DriverErr::StaleEpoch {
            expected: Epoch(entry.auth.fenced_epoch),
            actual: Epoch(expected_epoch),
          })
        } else {
          let new_epoch = entry
            .auth
            .fenced_epoch
            .checked_add(1)
            .ok_or_else(|| DriverErr::InvalidInput("lease epoch overflow".into()))?;
          entry.auth.fenced_epoch = new_epoch;
          entry.auth.state = ShardLeaseState::Pending {
            owner,
            epoch: new_epoch,
          };
          entry.obs_at_ms = None;
          Ok(Some(LeaseGrant {
            shard: ShardId(shard),
            owner: NodeId(owner),
            epoch: Epoch(new_epoch),
            expire_ms: DeadlineMs(0),
          }))
        }
      }
      LeaseCmd::Publish {
        shard,
        owner,
        epoch,
        ttl_ms,
      } => {
        let entry = self.shard_map.entry(shard).or_default();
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
              Ok(Some(LeaseGrant {
                shard: ShardId(shard),
                owner: NodeId(owner),
                epoch: Epoch(epoch),
                expire_ms: DeadlineMs(local_now_ms.saturating_add(ttl_ms)),
              }))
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
                Ok(Some(LeaseGrant {
                  shard: ShardId(shard),
                  owner: NodeId(owner),
                  epoch: Epoch(epoch),
                  expire_ms: DeadlineMs(expire_ms),
                }))
              }
            }
            _ => Err(DriverErr::InvalidInput(
              "missing matching pending lease handoff".into(),
            )),
          }
        }
      }
      LeaseCmd::Renew {
        shard,
        owner,
        epoch,
        prev_gen,
        ttl_ms,
      } => {
        let entry = self.shard_map.entry(shard).or_default();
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
          } else if s_seq == prev_gen {
            let next_seq = s_seq
              .checked_add(1)
              .ok_or_else(|| DriverErr::InvalidInput("lease seq overflow".into()))?;
            entry.auth.state = ShardLeaseState::Serviceable {
              owner,
              epoch,
              seq: next_seq,
              ttl_ms,
            };
            entry.obs_at_ms = Some(local_now_ms);
            Ok(Some(LeaseGrant {
              shard: ShardId(shard),
              owner: NodeId(owner),
              epoch: Epoch(epoch),
              expire_ms: DeadlineMs(local_now_ms.saturating_add(ttl_ms)),
            }))
          } else if prev_gen.checked_add(1) == Some(s_seq) {
            if s_ttl_ms != ttl_ms {
              Err(DriverErr::InvalidInput("mismatched lease ttl_ms".into()))
            } else {
              // Idempotent retry after a prior Renew committed and its reply was lost.
              let expire_ms = entry.obs_at_ms.map_or(0, |t| t.saturating_add(s_ttl_ms));
              Ok(Some(LeaseGrant {
                shard: ShardId(shard),
                owner: NodeId(owner),
                epoch: Epoch(epoch),
                expire_ms: DeadlineMs(expire_ms),
              }))
            }
          } else {
            Err(DriverErr::InvalidInput("superseded lease grant".into()))
          }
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
        let entry = self.shard_map.entry(shard).or_default();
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
