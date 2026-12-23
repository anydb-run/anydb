//! Authoritative object-store-backed `anydb_spi_cluster::LeaseSpi` adapter for [`ShardMgr`].

use anydb_kv_lsm::LsmErr;
use anydb_spi_cluster::{DriverErr, DriverResult, LeaseGrant, LeaseSpi};
use anydb_spi_obj::{ObjErr, ObjKey, ObjStore, PutCond};
use anydb_spi_type::{DeadlineMs, Epoch as SpiEpoch, NodeId as SpiNodeId, ShardId as SpiShardId};
use hio_trait::FsExtDriver;
use memento_hash::ShardId;

use crate::{error::ShardErr, mgr::ShardMgr};

const LEASE_RECORD_LEN: usize = 1 + 8 + 8 + 8;

#[derive(Clone, Copy)]
struct LeaseRecord {
  active: bool,
  owner: u64,
  epoch: u64,
  expire_ms: u64,
}

impl LeaseRecord {
  fn encode(self) -> [u8; LEASE_RECORD_LEN] {
    let mut buf = [0_u8; LEASE_RECORD_LEN];
    buf[0] = u8::from(self.active);
    buf[1..9].copy_from_slice(&self.owner.to_le_bytes());
    buf[9..17].copy_from_slice(&self.epoch.to_le_bytes());
    buf[17..25].copy_from_slice(&self.expire_ms.to_le_bytes());
    buf
  }

  fn decode(bytes: &[u8]) -> DriverResult<Self> {
    if bytes.len() != LEASE_RECORD_LEN {
      return Err(DriverErr::Internal("corrupt shard lease record length".into()));
    }
    let active = match bytes[0] {
      0 => false,
      1 => true,
      _ => return Err(DriverErr::Internal("corrupt shard lease active flag".into())),
    };
    let owner = u64::from_le_bytes([
      bytes[1], bytes[2], bytes[3], bytes[4], bytes[5], bytes[6], bytes[7], bytes[8],
    ]);
    let epoch = u64::from_le_bytes([
      bytes[9], bytes[10], bytes[11], bytes[12], bytes[13], bytes[14], bytes[15], bytes[16],
    ]);
    let expire_ms = u64::from_le_bytes([
      bytes[17], bytes[18], bytes[19], bytes[20], bytes[21], bytes[22], bytes[23], bytes[24],
    ]);
    Ok(Self {
      active,
      owner,
      epoch,
      expire_ms,
    })
  }
}

fn lease_key(shard: SpiShardId) -> DriverResult<ObjKey> {
  ObjKey::parse(&format!("lease/shard_{}", shard.0))
    .map_err(|err| DriverErr::Internal(err.to_string().into()))
}

fn map_obj_err(err: ObjErr) -> DriverErr {
  match err {
    ObjErr::NotFound => DriverErr::NotFound("shard lease not found".into()),
    ObjErr::StaleEpoch { expected, actual } => DriverErr::StaleEpoch { expected, actual },
    ObjErr::AlreadyExists | ObjErr::VersionConflict { .. } => {
      DriverErr::Internal("lease CAS conflict".into())
    }
    other => DriverErr::Io(other.to_string().into()),
  }
}

fn map_shard_err(err: ShardErr) -> DriverErr {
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

fn not_found(shard: SpiShardId) -> DriverErr {
  DriverErr::NotFound(format!("shard {shard} lease not found").into())
}

fn validate_grant(grant: LeaseGrant, rec: LeaseRecord) -> DriverResult<()> {
  if grant.epoch.0 != rec.epoch {
    return Err(DriverErr::StaleEpoch {
      expected: SpiEpoch(rec.epoch),
      actual: grant.epoch,
    });
  }
  if !rec.active {
    return Err(not_found(grant.shard));
  }
  if grant.owner.0 != rec.owner {
    return Err(DriverErr::NotLeader {
      hint: Some(SpiNodeId(rec.owner)),
    });
  }
  if grant.expire_ms.0 != rec.expire_ms {
    return Err(DriverErr::InvalidInput("superseded lease grant".into()));
  }
  Ok(())
}

impl<O: ObjStore + Clone, D: FsExtDriver> ShardMgr<O, D> {
  async fn read_lease_record(&self, shard: SpiShardId) -> DriverResult<Option<(u64, LeaseRecord)>> {
    let key = lease_key(shard)?;
    let meta = match self.obj.head(&key).await {
      Ok(m) => m,
      Err(ObjErr::NotFound) => return Ok(None),
      Err(err) => return Err(map_obj_err(err)),
    };
    let bytes = match self.obj.get(&key).await {
      Ok(b) => b,
      Err(ObjErr::NotFound) => return Ok(None),
      Err(err) => return Err(map_obj_err(err)),
    };
    let rec = LeaseRecord::decode(&bytes)?;
    Ok(Some((meta.version, rec)))
  }
}

impl<O: ObjStore + Clone, D: FsExtDriver> LeaseSpi for ShardMgr<O, D> {
  async fn acquire(&mut self, shard: SpiShardId, owner: SpiNodeId) -> DriverResult<LeaseGrant> {
    let key = lease_key(shard)?;
    let now_ms = self.now_ms();
    let existing = self.read_lease_record(shard).await?;
    let (next_epoch, cond) = match existing {
      Some((ver, rec)) => {
        if rec.active && now_ms < rec.expire_ms && rec.owner != owner.0 {
          return Err(DriverErr::NotLeader {
            hint: Some(SpiNodeId(rec.owner)),
          });
        }
        (rec.epoch.saturating_add(1), PutCond::if_version(ver))
      }
      None => (1_u64, PutCond::if_absent()),
    };

    let expire_ms = now_ms.saturating_add(self.lease_ttl_ms);
    let next_rec = LeaseRecord {
      active: true,
      owner: owner.0,
      epoch: next_epoch,
      expire_ms,
    };
    self
      .obj
      .put(&key, &next_rec.encode(), cond)
      .await
      .map_err(map_obj_err)?;

    let shard_id = ShardId(shard.0);
    if owner.0 == self.self_node.0 {
      let lease = self
        .acquire_or_takeover_with_ttl(shard_id, SpiEpoch(next_epoch), now_ms, self.lease_ttl_ms)
        .await
        .map_err(map_shard_err)?;
      return Ok(LeaseGrant {
        shard,
        owner: SpiNodeId(lease.owner.0),
        epoch: lease.epoch,
        expire_ms: DeadlineMs(lease.expire_ms),
      });
    }

    self.held_map.borrow_mut().remove(&shard_id);
    self
      .obj
      .fence_epoch(&format!("shard:{}", shard.0), SpiEpoch(next_epoch))
      .await
      .map_err(map_obj_err)?;

    Ok(LeaseGrant {
      shard,
      owner,
      epoch: SpiEpoch(next_epoch),
      expire_ms: DeadlineMs(expire_ms),
    })
  }

  async fn renew(&mut self, grant: LeaseGrant) -> DriverResult<LeaseGrant> {
    let key = lease_key(grant.shard)?;
    let (ver, rec) = self
      .read_lease_record(grant.shard)
      .await?
      .ok_or_else(|| not_found(grant.shard))?;
    validate_grant(grant, rec)?;

    let now_ms = self.now_ms();
    if now_ms >= rec.expire_ms {
      return Err(DriverErr::LeaseExpired);
    }

    let next_expire = now_ms
      .saturating_add(self.lease_ttl_ms)
      .max(rec.expire_ms.saturating_add(1));
    let updated = LeaseRecord {
      active: true,
      owner: rec.owner,
      epoch: rec.epoch,
      expire_ms: next_expire,
    };
    self
      .obj
      .put(&key, &updated.encode(), PutCond::if_version(ver))
      .await
      .map_err(map_obj_err)?;

    if grant.owner.0 == self.self_node.0
      && let Some(held) = self.held_map.borrow_mut().get_mut(&ShardId(grant.shard.0))
      && held.lease.epoch == grant.epoch
    {
      if held.draining {
        return Err(DriverErr::Fenced);
      }
      held.lease.expire_ms = next_expire;
    }

    Ok(LeaseGrant {
      expire_ms: DeadlineMs(next_expire),
      ..grant
    })
  }

  async fn revoke(&mut self, grant: LeaseGrant) -> DriverResult<()> {
    let key = lease_key(grant.shard)?;
    let (ver, rec) = self
      .read_lease_record(grant.shard)
      .await?
      .ok_or_else(|| not_found(grant.shard))?;
    validate_grant(grant, rec)?;

    let shard_id = ShardId(grant.shard.0);
    if grant.owner.0 == self.self_node.0 && self.held_map.borrow().contains_key(&shard_id) {
      self.drain_shard(shard_id).await.map_err(map_shard_err)?;
    }

    let cleared = LeaseRecord {
      active: false,
      owner: rec.owner,
      epoch: rec.epoch,
      expire_ms: 0,
    };
    self
      .obj
      .put(&key, &cleared.encode(), PutCond::if_version(ver))
      .await
      .map_err(map_obj_err)?;
    Ok(())
  }

  async fn verify(&self, grant: LeaseGrant) -> DriverResult<LeaseGrant> {
    let (_, rec) = self
      .read_lease_record(grant.shard)
      .await?
      .ok_or_else(|| not_found(grant.shard))?;
    validate_grant(grant, rec)?;

    let now_ms = self.now_ms();
    if now_ms >= rec.expire_ms {
      return Err(DriverErr::LeaseExpired);
    }

    if grant.owner.0 == self.self_node.0
      && let Some(held) = self.held_map.borrow().get(&ShardId(grant.shard.0))
      && held.draining
    {
      return Err(DriverErr::Fenced);
    }

    Ok(grant)
  }
}
