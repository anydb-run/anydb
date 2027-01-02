//! Slot lease renewal, fencing and GC barrier maintenance.
//!
//! A worker may only touch the shared GC barrier after its `SYS_REPL_SLOT`
//! compare-and-put won. A fenced worker therefore fails before it can move a
//! barrier another worker now owns, and the installed timestamp never regresses
//! below the last value this stream published.

use anydb_base::tso_physical_ms;
use anydb_cdc::SafePointRegistration;
use anydb_pg_proto::ReplMsg;
use hio_exec::try_spawn_local;

use crate::{
  backend::{ReplConfig, ReplWrite},
  error::{Error, Result},
  lsn::LsnTsoCodec,
  sink::{NS_PER_MS, PgReplSink, ReplBackend, mono_now_ns},
  slot::{SlotIdentity, SlotState, safe_point, service_id, slot_key},
};

impl<B: ReplBackend + 'static> PgReplSink<B> {
  /// Renews the slot lease and GC safe point at most once per third of the TTL.
  ///
  /// The slot compare-and-put runs before the GC barrier update, so a worker
  /// whose lease was replaced can never redirect the shared safe point. The
  /// check itself is allocation- and RPC-free until the interval elapses, so an
  /// idle 10 ms poll loop no longer issues a KV `Get` per tick.
  pub async fn maintain(&mut self) -> Result<()> {
    let interval_ns = (self.cfg.lease_ttl_ms / 3).max(1).saturating_mul(NS_PER_MS);
    let now_ns = mono_now_ns()?;
    if self
      .last_maintain_ns
      .is_some_and(|last_ns| now_ns.saturating_sub(last_ns) < interval_ns)
    {
      return Ok(());
    }
    let tso = self.backend.current_tso().await?;
    let ts_ms = tso_physical_ms(tso);
    let Some(raw) = self.backend.get(&self.slot_key).await? else {
      return Err(Error::SlotMissing(self.slot.name.clone()));
    };
    let persisted = SlotState::decode(&raw)?;
    self.slot.check_lease(&persisted, ts_ms)?;
    let mut candidate = persisted;
    candidate.renew(self.slot.lease_epoch, ts_ms, self.cfg.lease_ttl_ms)?;
    let encoded = candidate.encode()?;
    if !self
      .backend
      .compare_and_put(&self.slot_key, Some(&raw), &encoded)
      .await?
    {
      return self.fenced_error().await;
    }
    self.slot = candidate;
    self.last_maintain_ns = Some(now_ns);
    self.arm_safe_point().await
  }

  /// Installs the GC barrier for the confirmed position.
  ///
  /// `engine/cdc` namespaces every barrier by keyspace, engine and slot and
  /// pins the keyspace `txn_safe_point`; the identifier of this sink must match
  /// that scheme before it may write. The protected timestamp also advances
  /// monotonically, so a stale confirmed position can never move an already
  /// installed barrier backwards.
  async fn arm_safe_point(&mut self) -> Result<()> {
    if !SafePointRegistration::is_namespaced(self.backend.keyspace_id(), &self.service_id) {
      return Err(Error::Protocol(
        "GC safe point service id is not keyspace scoped".into(),
      ));
    }
    let requested = safe_point(self.slot.confirmed_commit_ts);
    if requested < self.safe_point_ts {
      return Err(Error::Protocol("GC safe point would move backwards".into()));
    }
    self
      .backend
      .update_service_safe_point(&self.service_id, requested, self.cfg.safe_point_ttl_s)
      .await?;
    self.safe_point_ts = requested;
    Ok(())
  }

  /// Builds a fencing error from the freshly persisted epoch.
  async fn fenced_error(&self) -> Result<()> {
    let persisted_epoch =
      read_persisted_epoch(&self.backend, &self.slot_key, &self.slot.name).await?;
    Err(Error::LeaseFenced(
      self.slot.name.clone(),
      self.slot.lease_epoch,
      persisted_epoch,
    ))
  }

  /// Persists the slot and releases its lease, never overwriting a new owner.
  pub async fn persist_finish(&mut self) -> Result<()> {
    let Some(raw) = self.backend.get(&self.slot_key).await? else {
      self.release_lease();
      return Ok(());
    };
    let persisted = SlotState::decode(&raw)?;
    if persisted.creation_gen != self.slot.creation_gen
      || persisted.session_id != self.slot.session_id
      || persisted.temporary != self.slot.temporary
      || persisted.lease_epoch != self.slot.lease_epoch
      || persisted.lease_owner != self.slot.lease_owner
    {
      self.release_lease();
      return Ok(());
    }
    if self.slot.temporary {
      // A temporary slot never outlives its stream; remove both rows atomically
      // and clear its GC safe point once so caller-visible failures propagate
      // without retrying past transient mock faults.
      let snapshot = self
        .slot
        .snapshot_key(self.cfg.org_id.get(), self.cfg.db_id.get());
      let write_li = [
        ReplWrite::Delete {
          key: self.slot_key.clone(),
        },
        ReplWrite::Delete { key: snapshot },
      ];
      let guard_li = [(self.slot_key.clone(), Some(raw))];
      let deleted = self.backend.write_atomic(&guard_li, &write_li).await;
      self.release_lease();
      if !deleted? {
        return self.fenced_error().await;
      }
      let service = service_id(
        self.backend.keyspace_id(),
        self.cfg.org_id.get(),
        self.cfg.db_id.get(),
        self.slot.slot_id,
        self.slot.creation_gen,
      );
      self.backend.delete_service_safe_point(&service).await?;
      return Ok(());
    }
    let mut released = persisted;
    released.release();
    let encoded = released.encode()?;
    if !self
      .backend
      .compare_and_put(&self.slot_key, Some(&raw), &encoded)
      .await?
    {
      self.release_lease();
      return self.fenced_error().await;
    }
    self.slot = released;
    self.release_lease();
    Ok(())
  }

  /// Applies one subscriber feedback frame.
  pub async fn on_standby_status(&mut self, data: &[u8]) -> Result<()> {
    let message = ReplMsg::parse(data).map_err(|err| Error::Protocol(err.to_string()))?;
    match message {
      ReplMsg::StandbyStatusUpdate {
        flush_lsn,
        reply_requested,
        ..
      } => {
        self.confirm(flush_lsn).await?;
        if reply_requested {
          let wal_end = self.safe_wal_end()?;
          self.emit_keepalive(wal_end, true)?;
        }
        Ok(())
      }
      // Hot-standby feedback is meaningful only to a physical standby; consuming
      // it keeps a standard PostgreSQL 19 subscriber connected.
      ReplMsg::HotStandbyFeedback { .. } => Ok(()),
      _ => Err(Error::Protocol(
        "expected StandbyStatusUpdate or HotStandbyFeedback".into(),
      )),
    }
  }

  /// Persists a confirmed flush position and renews the GC safe point.
  pub(super) async fn confirm(&mut self, flush_lsn: u64) -> Result<()> {
    let flush_ts = LsnTsoCodec::lsn_to_commit_ts(flush_lsn)?;
    if flush_ts > self.last_commit_ts {
      return Err(Error::Protocol(
        "subscriber confirmed a position that was never sent".into(),
      ));
    }
    let interval_ns = (self.cfg.lease_ttl_ms / 3).max(1).saturating_mul(NS_PER_MS);
    let now_ns = mono_now_ns()?;
    if flush_lsn <= self.slot.confirmed_flush_lsn
      && self
        .last_maintain_ns
        .is_some_and(|last_ns| now_ns.saturating_sub(last_ns) < interval_ns)
    {
      return Ok(());
    }
    let Some(raw) = self.backend.get(&self.slot_key).await? else {
      return Err(Error::SlotMissing(self.slot.name.clone()));
    };
    let persisted = SlotState::decode(&raw)?;
    // Lease expiry must follow the globally monotonic HLC-TSO clock, not this
    // node's wall clock, and is checked before any state progress is built.
    let tso = self.backend.current_tso().await?;
    let ts_ms = tso_physical_ms(tso);
    self.slot.check_lease(&persisted, ts_ms)?;
    let mut candidate = persisted;
    candidate.acknowledge(flush_lsn)?;
    candidate.renew(self.slot.lease_epoch, ts_ms, self.cfg.lease_ttl_ms)?;
    let encoded = candidate.encode()?;
    if !self
      .backend
      .compare_and_put(&self.slot_key, Some(&raw), &encoded)
      .await?
    {
      return self.fenced_error().await;
    }
    self.slot = candidate;
    self.last_maintain_ns = Some(now_ns);
    self.arm_safe_point().await
  }
}

/// Reads the persisted fencing epoch of a slot row, failing closed on missing or corrupt state.
async fn read_persisted_epoch<B: ReplBackend>(
  backend: &B,
  key: &[u8],
  slot_name: &str,
) -> Result<u64> {
  match backend.get(key).await? {
    Some(raw) => Ok(SlotState::decode(&raw)?.lease_epoch),
    None => Err(Error::SlotMissing(slot_name.to_owned())),
  }
}

/// Owned snapshot of the slot lease fields needed for an asynchronous release.
struct LeaseReleaseTarget<B: ReplBackend + 'static> {
  backend: B,
  key: Vec<u8>,
  identity: SlotIdentity,
  lease_epoch: u64,
  lease_owner: u64,
  service_id: String,
  snapshot: Option<Vec<u8>>,
}

/// Outcomes of attempting to release a guarded slot lease.
enum ReleaseOutcome {
  /// The slot was released, or another owner already replaced it (disarm drop).
  Done(Result<()>),
  /// A transient backend error occurred before the slot row changed (keep drop armed).
  Retryable(Error),
}

/// Performs the fenced release or temporary-slot deletion against the KV backend.
async fn release_lease_target<B: ReplBackend + 'static>(
  target: LeaseReleaseTarget<B>,
) -> ReleaseOutcome {
  let raw = match target.backend.get(&target.key).await {
    Ok(Some(raw)) => raw,
    Ok(None) => return ReleaseOutcome::Done(Ok(())),
    Err(err) => return ReleaseOutcome::Retryable(err),
  };
  let persisted = match SlotState::decode(&raw) {
    Ok(persisted) => persisted,
    Err(err) => return ReleaseOutcome::Done(Err(err)),
  };
  if !target.identity.matches(&persisted)
    || persisted.lease_epoch != target.lease_epoch
    || persisted.lease_owner != target.lease_owner
  {
    return ReleaseOutcome::Done(Ok(()));
  }
  if let Some(snapshot) = target.snapshot {
    let write_li = [
      ReplWrite::Delete {
        key: target.key.clone(),
      },
      ReplWrite::Delete { key: snapshot },
    ];
    let guard_li = [(target.key.clone(), Some(raw))];
    match target.backend.write_atomic(&guard_li, &write_li).await {
      Ok(true) => {
        let safe_res = target
          .backend
          .delete_service_safe_point(&target.service_id)
          .await;
        ReleaseOutcome::Done(safe_res)
      }
      Ok(false) => {
        let epoch_res =
          read_persisted_epoch(&target.backend, &target.key, &target.identity.name).await;
        ReleaseOutcome::Done(match epoch_res {
          Ok(persisted_epoch) => Err(Error::LeaseFenced(
            target.identity.name,
            target.lease_epoch,
            persisted_epoch,
          )),
          Err(err) => Err(err),
        })
      }
      Err(err) => ReleaseOutcome::Retryable(err),
    }
  } else {
    // Release the freshest persisted row so a confirmed position advanced
    // by this stream is preserved instead of reverting to the stream start.
    let mut released = persisted;
    released.release();
    let encoded = match released.encode() {
      Ok(encoded) => encoded,
      Err(err) => return ReleaseOutcome::Done(Err(err)),
    };
    match target
      .backend
      .compare_and_put(&target.key, Some(&raw), &encoded)
      .await
    {
      Ok(true) => ReleaseOutcome::Done(Ok(())),
      Ok(false) => {
        let epoch_res =
          read_persisted_epoch(&target.backend, &target.key, &target.identity.name).await;
        ReleaseOutcome::Done(match epoch_res {
          Ok(persisted_epoch) => Err(Error::LeaseFenced(
            target.identity.name,
            target.lease_epoch,
            persisted_epoch,
          )),
          Err(err) => Err(err),
        })
      }
      Err(err) => ReleaseOutcome::Retryable(err),
    }
  }
}

/// RAII ownership of one replication slot lease.
///
/// The guard releases the lease with the same fenced compare-and-put the
/// stream used before, so a cancelled `START_REPLICATION` can never leave the
/// slot owned until its TTL expires. `disarm` marks an explicit release so the
/// drop stays allocation- and RPC-free on the normal path.
pub(crate) struct SlotLeaseGuard<B: ReplBackend + 'static> {
  backend: B,
  slot_key: Vec<u8>,
  identity: SlotIdentity,
  lease_epoch: u64,
  lease_owner: u64,
  service_id: String,
  snapshot: Option<Vec<u8>>,
  armed: bool,
}

impl<B: ReplBackend + 'static> SlotLeaseGuard<B> {
  /// Builds the guard only when this stream actually owns the lease.
  pub(super) fn new(
    backend: &B,
    cfg: &ReplConfig,
    slot: &SlotState,
    slot_key: &[u8],
    service_id: &str,
  ) -> Option<Self> {
    super::owns_lease(slot).then(|| Self {
      backend: backend.clone(),
      slot_key: slot_key.to_vec(),
      identity: SlotIdentity::of(slot),
      lease_epoch: slot.lease_epoch,
      lease_owner: slot.lease_owner,
      service_id: service_id.to_owned(),
      snapshot: slot
        .temporary
        .then(|| slot.snapshot_key(cfg.org_id.get(), cfg.db_id.get())),
      armed: true,
    })
  }

  /// Builds the guard directly from a slot state, deriving its catalog and service keys.
  pub(crate) fn for_slot(backend: &B, cfg: &ReplConfig, slot: &SlotState) -> Option<Self> {
    let key = slot_key(cfg.org_id.get(), cfg.db_id.get(), &slot.name);
    let service = service_id(
      backend.keyspace_id(),
      cfg.org_id.get(),
      cfg.db_id.get(),
      slot.slot_id,
      slot.creation_gen,
    );
    Self::new(backend, cfg, slot, &key, &service)
  }

  /// Disarms the guard once the caller released the lease explicitly.
  pub(crate) fn disarm(&mut self) {
    self.armed = false;
  }

  /// Builds an owned target snapshot for asynchronous cleanup.
  fn release_target(&self) -> LeaseReleaseTarget<B> {
    LeaseReleaseTarget {
      backend: self.backend.clone(),
      key: self.slot_key.clone(),
      identity: self.identity.clone(),
      lease_epoch: self.lease_epoch,
      lease_owner: self.lease_owner,
      service_id: self.service_id.clone(),
      snapshot: self.snapshot.clone(),
    }
  }

  /// Explicitly releases the guarded slot lease and returns any failure.
  pub(crate) async fn release_now(&mut self) -> Result<()> {
    if !self.armed {
      return Ok(());
    }
    match release_lease_target(self.release_target()).await {
      ReleaseOutcome::Done(res) => {
        self.armed = false;
        res
      }
      ReleaseOutcome::Retryable(err) => Err(err),
    }
  }
}

impl<B: ReplBackend + 'static> Drop for SlotLeaseGuard<B> {
  /// Releases the slot lease when the stream is dropped without `finish`.
  ///
  /// A cancelled `START_REPLICATION` can drop the stream between the lease
  /// compare-and-put and the first frame. The cleanup runs on the local
  /// executor because the backend is `!Send`; when no executor is active the
  /// lease simply expires with its TTL.
  fn drop(&mut self) {
    if !self.armed {
      return;
    }
    let target = self.release_target();
    let _ = try_spawn_local(async move {
      let _ = release_lease_target(target).await;
    });
  }
}
