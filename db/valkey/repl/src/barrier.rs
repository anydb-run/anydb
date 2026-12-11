//! PD 9 GC barrier lifecycle pinned while a snapshot streams.

use anydb_base::{EngineKind, KeyspaceSlot, Tso};
use anydb_cdc::SafePointRegistration;
use anydb_valkey_store::ValkeyKeyspace;

use crate::error::{Error, Result};

/// Lifecycle of one snapshot barrier.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BarrierState {
  /// Built but not yet installed.
  Idle,
  /// Installed and protecting the snapshot watermark.
  Pinned,
  /// Removed after the snapshot finished or the replica disconnected.
  Released,
}

/// PD 9 GC barrier held for the lifetime of one RDB snapshot transfer.
///
/// The registration is namespaced by keyspace, slot and compute-node nonce, so
/// two subscribers of the same keyspace never overwrite each other. This type
/// wraps that real [`SafePointRegistration`] and owns the validated watermark
/// and lifecycle, rejecting every illegal transition. Arming and deleting the
/// PD entry itself stays with the caller that owns a `GcPd` handle: the
/// registration and the current safe point are exposed here, so the next layer
/// can drive PD without a second copy of the registration.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SnapshotBarrier {
  registration: SafePointRegistration,
  pinned_ts: Tso,
  state: BarrierState,
}

impl SnapshotBarrier {
  /// Builds an idle barrier for one Valkey keyspace slot.
  ///
  /// # Errors
  ///
  /// Rejects a zero watermark, because PD 9 refuses a zero GC barrier.
  pub fn new(
    keyspace: &ValkeyKeyspace,
    slot_id: u64,
    node_nonce: u64,
    pinned_ts: Tso,
  ) -> Result<Self> {
    let registration = SafePointRegistration::new(
      keyspace.codec(),
      KeyspaceSlot::Engine(EngineKind::Valkey),
      slot_id,
      node_nonce,
    );
    Self::from_registration(registration, pinned_ts)
  }

  /// Builds an idle barrier around a registration created by the caller.
  ///
  /// # Errors
  ///
  /// Rejects a zero watermark and a registration for a non-Valkey slot.
  pub fn from_registration(registration: SafePointRegistration, pinned_ts: Tso) -> Result<Self> {
    if pinned_ts == Tso::ZERO {
      return Err(Error::Barrier("snapshot safe point must be positive"));
    }
    if registration.engine() != Some(EngineKind::Valkey) {
      return Err(Error::Barrier("snapshot barrier is not valkey scoped"));
    }
    Ok(Self {
      registration,
      pinned_ts,
      state: BarrierState::Idle,
    })
  }

  /// Installs the barrier at the snapshot watermark.
  ///
  /// # Errors
  ///
  /// Rejects a second install of the same barrier.
  pub fn pin(&mut self) -> Result<()> {
    if self.state != BarrierState::Idle {
      return Err(Error::Barrier("snapshot barrier is already armed"));
    }
    self.state = BarrierState::Pinned;
    Ok(())
  }

  /// Raises the protected watermark while the snapshot still trails.
  ///
  /// Returns the safe point the caller must arm on PD.
  ///
  /// # Errors
  ///
  /// Rejects a watermark below the current one, which would regress the PD 9
  /// barrier, and a zero watermark.
  pub fn advance(&mut self, ts: Tso) -> Result<Tso> {
    if self.state != BarrierState::Pinned {
      return Err(Error::Barrier("snapshot barrier is not armed"));
    }
    if ts == Tso::ZERO {
      return Err(Error::Barrier("snapshot safe point must be positive"));
    }
    if ts < self.pinned_ts {
      return Err(Error::Barrier("snapshot safe point would regress"));
    }
    self.pinned_ts = ts;
    Ok(ts)
  }

  /// Removes the barrier after a completed transfer.
  ///
  /// Returns the real registration whose PD entry the caller must delete.
  ///
  /// # Errors
  ///
  /// Rejects a release of a barrier that was never pinned.
  pub fn release(&mut self) -> Result<SafePointRegistration> {
    match self.state {
      BarrierState::Pinned | BarrierState::Released => {
        self.state = BarrierState::Released;
        Ok(self.registration.clone())
      }
      BarrierState::Idle => Err(Error::Barrier("snapshot barrier is not armed")),
    }
  }

  /// Releases the barrier when a replica disconnects mid-transfer.
  ///
  /// # Errors
  ///
  /// Forwards [`Self::release`].
  pub fn cancel(&mut self) -> Result<SafePointRegistration> {
    self.release()
  }

  /// Validated PD registration.
  #[inline]
  #[must_use]
  pub const fn registration(&self) -> &SafePointRegistration {
    &self.registration
  }

  /// Safe point the caller must arm on PD.
  #[inline]
  #[must_use]
  pub const fn safe_point(&self) -> Tso {
    self.pinned_ts
  }

  /// Consumes the barrier into its real registration after release.
  #[inline]
  #[must_use]
  pub fn into_registration(self) -> SafePointRegistration {
    self.registration
  }

  /// Current lifecycle state.
  #[inline]
  #[must_use]
  pub const fn state(&self) -> BarrierState {
    self.state
  }

  /// Watermark currently protected by the barrier.
  #[inline]
  #[must_use]
  pub const fn pinned_ts(&self) -> Tso {
    self.pinned_ts
  }

  /// Whether the barrier is installed.
  #[inline]
  #[must_use]
  pub const fn is_pinned(&self) -> bool {
    matches!(self.state, BarrierState::Pinned)
  }
}
