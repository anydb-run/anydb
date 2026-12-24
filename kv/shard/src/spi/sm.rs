//! Deterministic replicated state machine and grant validation for [`super::ShardLeaseClient`].

use anydb_kv_lsm::LsmErr;
use anydb_spi_cluster::{DriverErr, DriverResult, LeaseGrant, Slot as SpiSlot};
use anydb_spi_type::{DeadlineMs, Epoch, NodeId, ShardId};
use ihash::{HashMap, HashMapExt};

use crate::{
  error::ShardErr,
  lease_codec::{
    LeaseCmd, PendingHandoff, ServiceableLease, ShardAuthEntry, decode_snapshot, encode_snapshot,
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

pub(super) struct LeaseStateMachine {
  pub(super) last_slot: Option<SpiSlot>,
  shards: HashMap<u64, ShardAuthEntry>,
}

impl LeaseStateMachine {
  pub(super) fn new() -> Self {
    Self {
      last_slot: None,
      shards: HashMap::new(),
    }
  }

  pub(super) fn apply_snapshot(&mut self, through: SpiSlot, state_byte: &[u8]) -> DriverResult<()> {
    let shards = decode_snapshot(state_byte)?;
    if self.last_slot.is_some_and(|prev| prev >= through) {
      return Err(DriverErr::Internal("duplicate lease snapshot slot".into()));
    }
    self.shards = shards;
    self.last_slot = Some(through);
    Ok(())
  }

  pub(super) fn apply_config_slot(&mut self, slot: SpiSlot) -> DriverResult<()> {
    if self.last_slot.is_some_and(|prev| prev >= slot) {
      return Err(DriverErr::Internal("duplicate lease config slot".into()));
    }
    self.last_slot = Some(slot);
    Ok(())
  }

  pub(super) fn export_snapshot(&self) -> Vec<u8> {
    encode_snapshot(&self.shards)
  }

  pub(super) fn apply_cmd(
    &mut self,
    slot: SpiSlot,
    cmd: LeaseCmd,
  ) -> Result<DriverResult<Option<LeaseGrant>>, DriverErr> {
    if self.last_slot.is_some_and(|prev| prev >= slot) {
      return Err(DriverErr::Internal("duplicate lease slot".into()));
    }
    self.last_slot = Some(slot);
    let biz_res = match cmd {
      LeaseCmd::Barrier => Ok(None),
      LeaseCmd::BeginHandoff {
        shard,
        owner,
        now_ms,
      } => {
        let entry = self.shards.entry(shard).or_default();
        if let Some(s) = entry.serviceable
          && now_ms < s.expire_ms
          && s.owner != owner
        {
          Err(DriverErr::NotLeader {
            hint: Some(NodeId(s.owner)),
          })
        } else {
          entry.fenced_epoch = entry.fenced_epoch.saturating_add(1);
          let new_epoch = entry.fenced_epoch;
          entry.serviceable = None;
          entry.pending = Some(PendingHandoff {
            owner,
            epoch: new_epoch,
          });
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
        expire_ms,
      } => {
        let entry = self.shards.entry(shard).or_default();
        if entry.fenced_epoch != epoch {
          Err(DriverErr::StaleEpoch {
            expected: Epoch(entry.fenced_epoch),
            actual: Epoch(epoch),
          })
        } else {
          match entry.pending {
            Some(p) if p.owner == owner && p.epoch == epoch => {
              entry.pending = None;
              entry.serviceable = Some(ServiceableLease {
                owner,
                epoch,
                expire_ms,
              });
              Ok(Some(LeaseGrant {
                shard: ShardId(shard),
                owner: NodeId(owner),
                epoch: Epoch(epoch),
                expire_ms: DeadlineMs(expire_ms),
              }))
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
        prev_expire_ms,
        now_ms,
        next_expire_ms,
      } => {
        let entry = self.shards.entry(shard).or_default();
        if entry.fenced_epoch != epoch {
          Err(DriverErr::StaleEpoch {
            expected: Epoch(entry.fenced_epoch),
            actual: Epoch(epoch),
          })
        } else if let Some(s) = entry.serviceable {
          if s.owner != owner {
            Err(DriverErr::NotLeader {
              hint: Some(NodeId(s.owner)),
            })
          } else if s.expire_ms != prev_expire_ms {
            Err(DriverErr::InvalidInput("superseded lease grant".into()))
          } else if now_ms >= s.expire_ms {
            Err(DriverErr::LeaseExpired)
          } else {
            entry.serviceable = Some(ServiceableLease {
              owner,
              epoch,
              expire_ms: next_expire_ms,
            });
            Ok(Some(LeaseGrant {
              shard: ShardId(shard),
              owner: NodeId(owner),
              epoch: Epoch(epoch),
              expire_ms: DeadlineMs(next_expire_ms),
            }))
          }
        } else {
          Err(not_found(ShardId(shard)))
        }
      }
      LeaseCmd::Revoke {
        shard,
        owner,
        epoch,
        expire_ms,
      } => {
        let entry = self.shards.entry(shard).or_default();
        if entry.fenced_epoch != epoch {
          Err(DriverErr::StaleEpoch {
            expected: Epoch(entry.fenced_epoch),
            actual: Epoch(epoch),
          })
        } else if let Some(s) = entry.serviceable {
          if s.owner != owner {
            Err(DriverErr::NotLeader {
              hint: Some(NodeId(s.owner)),
            })
          } else if s.expire_ms != expire_ms {
            Err(DriverErr::InvalidInput("superseded lease grant".into()))
          } else {
            entry.serviceable = None;
            entry.pending = None;
            Ok(None)
          }
        } else {
          Err(not_found(ShardId(shard)))
        }
      }
    };
    Ok(biz_res)
  }

  pub(super) fn view(&self, shard: ShardId) -> Option<ShardAuthView> {
    let entry = self.shards.get(&shard.0)?;
    Some(ShardAuthView {
      fenced_epoch: Epoch(entry.fenced_epoch),
      serviceable: entry.serviceable.map(|s| LeaseGrant {
        shard,
        owner: NodeId(s.owner),
        epoch: Epoch(s.epoch),
        expire_ms: DeadlineMs(s.expire_ms),
      }),
    })
  }
}

pub(super) fn not_found(shard: ShardId) -> DriverErr {
  DriverErr::NotFound(format!("shard {shard} lease not found").into())
}

pub(super) fn map_shard_err(err: ShardErr) -> DriverErr {
  match err {
    ShardErr::ShardNotHeld(id) => DriverErr::NotFound(format!("shard {id} lease not found").into()),
    ShardErr::Draining(_) => DriverErr::Fenced,
    ShardErr::LeaseExpired(_) => DriverErr::LeaseExpired,
    ShardErr::Fenced {
      expected, actual, ..
    }
    | ShardErr::Lsm(LsmErr::Fenced { expected, actual }) => DriverErr::StaleEpoch { expected, actual },
    ShardErr::Lsm(other) => DriverErr::Io(other.to_string().into()),
    ShardErr::InvalidCfg(msg) => DriverErr::Internal(msg),
  }
}

pub(super) fn validate_view_against_grant(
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
  if grant.expire_ms != s.expire_ms {
    return Err(DriverErr::InvalidInput("superseded lease grant".into()));
  }
  Ok(())
}
