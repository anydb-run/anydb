//! Error mapping for reader lease registration, renewal, admission, and read protection.

use anydb_kv_shard::{ReadProtectionKind, ShardErr};
use anydb_spi_obj::ObjStore;
use anydb_spi_type::{Epoch, ShardId};
use hio_trait::FsExtDriver;
use hlc_clock::WallClock;

use super::{ShardKvStore, map_shard_err};
use crate::proto::KvRpcErr;

/// Lifecycle phase governing how [`ShardKvStore::map_guard_err`] maps guard failures.
#[derive(Clone, Copy)]
pub(super) enum GuardErrCtx {
  /// One-shot unleased read (`Guard` not tied to a registered reader lease).
  Unregistered,
  /// `M_READER_REGISTER` establishing read protection for `expected_epoch` before registration.
  Registering(Epoch),
  /// Subsequent read under an already registered [`anydb_kv_shard::ReaderLease`].
  Registered,
}

impl<O: ObjStore + Clone + 'static, D: FsExtDriver, W: WallClock> ShardKvStore<O, D, W> {
  pub(super) fn map_guard_err(&self, shard: ShardId, ctx: GuardErrCtx, err: ShardErr) -> KvRpcErr {
    match ctx {
      GuardErrCtx::Unregistered => map_shard_err(err),
      GuardErrCtx::Registering(expected_epoch) => {
        self.map_register_reader_err(shard, expected_epoch, err)
      }
      GuardErrCtx::Registered => self.map_reader_err(shard, err),
    }
  }
  /// Maps a [`ShardErr`] from registered reader lifecycle or read-guard operations into [`KvRpcErr`].
  pub fn map_reader_err(&self, shard: ShardId, err: ShardErr) -> KvRpcErr {
    match err {
      ShardErr::ShardNotHeld(s) | ShardErr::Draining(s) => KvRpcErr::NotHeld(s),
      ShardErr::LeaseExpired(s) => self.map_expired_reader_lease(s, None),
      ShardErr::Fenced {
        shard, expected, ..
      } => KvRpcErr::StaleEpoch {
        shard,
        expected,
        hint_owner: self.mgr.lease(shard).map(|l| l.owner),
      },
      ShardErr::SnapshotTooOld { .. } => KvRpcErr::SnapshotTooOld,
      ShardErr::ReadProtection {
        shard: err_shard,
        kind,
        reason,
      } => self.map_read_protection_err(err_shard, kind, reason),
      other => {
        let _ = shard;
        KvRpcErr::Internal(other.to_string().into())
      }
    }
  }

  pub(super) fn map_register_reader_err(
    &self,
    shard: ShardId,
    expected_epoch: Epoch,
    err: ShardErr,
  ) -> KvRpcErr {
    match err {
      ShardErr::LeaseExpired(s) => self.map_expired_reader_lease(s, Some(expected_epoch)),
      other => self.map_reader_err(shard, other),
    }
  }

  fn map_expired_reader_lease(&self, shard: ShardId, register_epoch: Option<Epoch>) -> KvRpcErr {
    let now_ms = match self.live_now_ms() {
      Ok(now_ms) => now_ms,
      Err(err) => return err,
    };
    match self.mgr.engine(shard, now_ms) {
      Ok(eng) => {
        if let Some(expected_epoch) = register_epoch {
          if eng.epoch() != expected_epoch {
            return KvRpcErr::StaleEpoch {
              shard,
              expected: eng.epoch(),
              hint_owner: self.mgr.lease(shard).map(|l| l.owner),
            };
          }
          // `register_reader` does not hold a pre-existing reader lease; exceeding `ttl_ms`
          // before admission or hitting a concurrent shard renewal is transient, not pruned history.
          return KvRpcErr::Unavailable("reader registration lease window elapsed".into());
        }
        KvRpcErr::SnapshotTooOld
      }
      Err(ShardErr::ShardNotHeld(_) | ShardErr::Draining(_) | ShardErr::LeaseExpired(_)) => {
        KvRpcErr::NotHeld(shard)
      }
      Err(other) => map_shard_err(other),
    }
  }

  fn map_read_protection_err(
    &self,
    shard: ShardId,
    kind: ReadProtectionKind,
    reason: Box<str>,
  ) -> KvRpcErr {
    match kind {
      ReadProtectionKind::Transient => KvRpcErr::Unavailable(reason),
      ReadProtectionKind::Invalid => KvRpcErr::Internal(reason),
      ReadProtectionKind::TerminalLease => KvRpcErr::SnapshotTooOld,
      ReadProtectionKind::Fenced => {
        if let Some(lease) = self.mgr.lease(shard) {
          KvRpcErr::StaleEpoch {
            shard,
            expected: lease.epoch,
            hint_owner: Some(lease.owner),
          }
        } else {
          KvRpcErr::NotHeld(shard)
        }
      }
    }
  }
}
