//! Resumable historical reader lease state shared by remote transactions and adapters.

use core::future::Future;
use std::{
  cell::{Cell, RefCell, RefMut},
  rc::Rc,
};

use anydb_kv_rpc::{
  KvLocalStore, KvRpcErr, LeasedScanCursor, ReaderLeaseSnapshot, SnapshotReader, map_rpc_to_kv_err,
};
use anydb_spi_kv::{KeyRange, KvErr, KvPair, KvResult, VersionedVal};
use anydb_spi_type::{DeadlineMs, Epoch};
use hio::PlatDriver;
use hio_exec::try_spawn_local;
#[cfg(feature = "quic-mtls")]
use hio_rpc::PeerRpcConn;
use hio_sync::Notify;
use hlc_clock::{HlcTs, SysWallClock};

use super::KvCoordHandle;

/// Sentinel timestamp selecting the unleased latest-value fast path.
pub(in crate::server) const LATEST: HlcTs = HlcTs::new(u64::MAX, u32::MAX);
/// Bounded server-side TTL for historical reader leases held by remote transactions.
pub(in crate::server) const READER_LEASE_TTL_MS: u64 = 30_000;

type RemoteCoord<'a, S> = &'a KvCoordHandle<S>;

enum LeasedCursor<'b, 'a, S: KvLocalStore + 'static> {
  Plain(LeasedScanCursor<'b, 'a, PlatDriver, S, SysWallClock>),
  #[cfg(feature = "quic-mtls")]
  Peer(LeasedScanCursor<'b, 'a, PlatDriver, S, SysWallClock, PeerRpcConn<PlatDriver>>),
}

impl<S: KvLocalStore + 'static> LeasedCursor<'_, '_, S> {
  async fn renew_if_due(&mut self, deadline: Option<DeadlineMs>) -> Result<bool, KvRpcErr> {
    match self {
      Self::Plain(c) => c.renew_if_due(deadline).await,
      #[cfg(feature = "quic-mtls")]
      Self::Peer(c) => c.renew_if_due(deadline).await,
    }
  }

  async fn next_page(&mut self) -> Result<(Vec<KvPair>, bool), KvRpcErr> {
    match self {
      Self::Plain(c) => c.next_page().await,
      #[cfg(feature = "quic-mtls")]
      Self::Peer(c) => c.next_page().await,
    }
  }
}

pub(super) enum ResumedReader<'a, S: KvLocalStore + 'static> {
  Plain(SnapshotReader<'a, PlatDriver, S, SysWallClock>),
  #[cfg(feature = "quic-mtls")]
  Peer(SnapshotReader<'a, PlatDriver, S, SysWallClock, PeerRpcConn<PlatDriver>>),
}

impl<'a, S: KvLocalStore + 'static> ResumedReader<'a, S> {
  fn into_snapshot(self) -> ReaderLeaseSnapshot {
    match self {
      Self::Plain(r) => r.into_snapshot(),
      #[cfg(feature = "quic-mtls")]
      Self::Peer(r) => r.into_snapshot(),
    }
  }

  async fn renew_if_due(&mut self, deadline: Option<DeadlineMs>) -> Result<bool, KvRpcErr> {
    match self {
      Self::Plain(r) => r.renew_if_due(deadline).await,
      #[cfg(feature = "quic-mtls")]
      Self::Peer(r) => r.renew_if_due(deadline).await,
    }
  }

  async fn get(
    &mut self,
    key: &[u8],
    deadline: Option<DeadlineMs>,
  ) -> Result<Option<Vec<u8>>, KvRpcErr> {
    match self {
      Self::Plain(r) => r.get(key, deadline).await,
      #[cfg(feature = "quic-mtls")]
      Self::Peer(r) => r.get(key, deadline).await,
    }
  }

  async fn get_versioned(
    &mut self,
    key: &[u8],
    deadline: Option<DeadlineMs>,
  ) -> Result<Option<VersionedVal>, KvRpcErr> {
    match self {
      Self::Plain(r) => r.get_versioned(key, deadline).await,
      #[cfg(feature = "quic-mtls")]
      Self::Peer(r) => r.get_versioned(key, deadline).await,
    }
  }

  async fn batch_get(
    &mut self,
    key_li: &[&[u8]],
    deadline: Option<DeadlineMs>,
  ) -> Result<Vec<Option<Vec<u8>>>, KvRpcErr> {
    match self {
      Self::Plain(r) => r.batch_get(key_li, deadline).await,
      #[cfg(feature = "quic-mtls")]
      Self::Peer(r) => r.batch_get(key_li, deadline).await,
    }
  }

  async fn scan_page(
    &mut self,
    range: &KeyRange,
    deadline: Option<DeadlineMs>,
  ) -> Result<(Vec<KvPair>, bool), KvRpcErr> {
    match self {
      Self::Plain(r) => r.scan_page(range, deadline).await,
      #[cfg(feature = "quic-mtls")]
      Self::Peer(r) => r.scan_page(range, deadline).await,
    }
  }

  fn scan_cursor(
    &mut self,
    range: KeyRange,
    deadline: Option<DeadlineMs>,
  ) -> Result<LeasedCursor<'_, 'a, S>, KvRpcErr> {
    match self {
      Self::Plain(r) => r.scan_cursor(range, deadline).map(LeasedCursor::Plain),
      #[cfg(feature = "quic-mtls")]
      Self::Peer(r) => r.scan_cursor(range, deadline).map(LeasedCursor::Peer),
    }
  }

  fn scan_keys_cursor(
    &mut self,
    range: KeyRange,
    deadline: Option<DeadlineMs>,
  ) -> Result<LeasedCursor<'_, 'a, S>, KvRpcErr> {
    match self {
      Self::Plain(r) => r.scan_keys_cursor(range, deadline).map(LeasedCursor::Plain),
      #[cfg(feature = "quic-mtls")]
      Self::Peer(r) => r.scan_keys_cursor(range, deadline).map(LeasedCursor::Peer),
    }
  }

  async fn release(self) -> Result<(), KvRpcErr> {
    match self {
      Self::Plain(r) => r.release().await,
      #[cfg(feature = "quic-mtls")]
      Self::Peer(r) => r.release().await,
    }
  }
}

fn map_reader_err(err: KvRpcErr) -> KvErr {
  map_rpc_to_kv_err(err, Epoch::new(0))
}

/// One-shot read result paired with lease release outcome without hiding read failures.
///
/// A release failure fails an otherwise successful read because the read is replayable, while a
/// committed mutation such as range delete keeps its success and only logs the release failure.
pub(in crate::server) fn finish_one_shot<R>(
  read_res: KvResult<R>,
  release_err: Option<KvErr>,
) -> KvResult<R> {
  match (read_res, release_err) {
    (Ok(val), None) => Ok(val),
    (Ok(_), Some(err)) => Err(err),
    (Err(err), Some(release_err)) => {
      log::warn!("reader lease release failed after read error: {release_err}");
      Err(err)
    }
    (Err(err), None) => Err(err),
  }
}

/// Holds a `ReaderLeaseSnapshot` across requests for one pinned historical timestamp.
///
/// Concurrent `&self` reads serialize on a single-flight token, so exactly one resumed
/// [`SnapshotReader`] owns the snapshot at a time. The owner always hands the snapshot back to
/// the slot through [`ReaderGuard`], including when the read future is cancelled.
pub(in crate::server) struct ReaderLeaseSlot {
  read_ts: HlcTs,
  snapshot: RefCell<Option<ReaderLeaseSnapshot>>,
  in_flight: Cell<bool>,
  wake: Notify,
}

impl ReaderLeaseSlot {
  /// Creates a slot that skips reader leases only for [`LATEST`] and leases every other `read_ts`.
  pub(in crate::server) fn new(read_ts: HlcTs) -> Self {
    let snapshot =
      (read_ts != LATEST).then(|| ReaderLeaseSnapshot::new(read_ts, READER_LEASE_TTL_MS));
    Self {
      read_ts,
      snapshot: RefCell::new(snapshot),
      in_flight: Cell::new(false),
      wake: Notify::new(),
    }
  }

  fn is_latest(&self) -> bool {
    self.read_ts == LATEST
  }

  /// Attempts to claim the single-flight token synchronously for an in-process bypass read.
  pub(in crate::server) fn try_enter_flight(&self) -> Option<LocalFlightGuard<'_>> {
    if self.in_flight.get() {
      return None;
    }
    self.in_flight.set(true);
    Some(LocalFlightGuard { slot: self })
  }

  /// Borrows the underlying `ReaderLeaseSnapshot` mutably while holding [`LocalFlightGuard`].
  pub(in crate::server) fn snapshot_borrow_mut(&self) -> RefMut<'_, Option<ReaderLeaseSnapshot>> {
    self.snapshot.borrow_mut()
  }

  /// Waits until no other read owns the slot, then claims the single-flight token.
  ///
  /// Waiting never borrows the snapshot, so a queued reader cannot observe a temporarily
  /// empty slot and report a missing snapshot while another reader is in flight.
  async fn claim_flight(&self) {
    loop {
      if !self.in_flight.get() {
        self.in_flight.set(true);
        return;
      }
      self.wake.notified().await;
    }
  }

  /// Resumes the held snapshot under the single-flight token.
  async fn acquire<'s, 'a, S: KvLocalStore + 'static>(
    &'s self,
    coord: RemoteCoord<'a, S>,
  ) -> KvResult<ReaderGuard<'s, 'a, S>> {
    self.claim_flight().await;
    let mut guard = ReaderGuard {
      slot: self,
      reader: None,
    };
    let snapshot = { self.snapshot.borrow_mut().take() };
    let Some(snapshot) = snapshot else {
      return Err(KvErr::Internal(Box::from(
        "historical reader lease snapshot missing",
      )));
    };
    // Resuming consumes the snapshot, so keep a copy to preserve the bound leases on failure.
    let bound = snapshot.clone();
    match coord.open_reader_resumed(snapshot) {
      Ok(reader) => {
        guard.reader = Some(reader);
        Ok(guard)
      }
      Err(err) => {
        let mut invalidated = bound;
        invalidated.invalidated = true;
        *self.snapshot.borrow_mut() = Some(invalidated);
        Err(map_reader_err(err))
      }
    }
  }

  /// Removes and returns the held snapshot when it still carries active reader leases.
  pub(in crate::server) fn take_bound_snapshot(&self) -> Option<ReaderLeaseSnapshot> {
    if self.is_latest() {
      return None;
    }
    let bound = self
      .snapshot
      .borrow()
      .as_ref()
      .is_some_and(|snapshot| !snapshot.active_map.is_empty());
    if !bound {
      return None;
    }
    self.snapshot.borrow_mut().take()
  }

  /// Releases `snapshot` leases on a detached task for callers that can no longer await.
  pub(in crate::server) fn spawn_release<S: KvLocalStore + 'static>(
    coord: &Rc<KvCoordHandle<S>>,
    snapshot: ReaderLeaseSnapshot,
    origin: &'static str,
  ) {
    let coord = Rc::clone(coord);
    let spawned = try_spawn_local(async move {
      match coord.open_reader_resumed(snapshot) {
        Ok(reader) => {
          if let Err(err) = reader.release().await {
            log::warn!("{origin}: background reader lease release failed: {err}");
          }
        }
        Err(err) => {
          log::warn!("{origin}: background reader lease resume failed: {err}");
        }
      }
    });
    if spawned.is_err() {
      log::warn!("{origin}: background reader lease release unavailable; leases expire by ttl");
    }
  }

  /// Point read at the slot timestamp through a resumed leased reader.
  pub(in crate::server) async fn get<S: KvLocalStore + 'static>(
    &self,
    coord: RemoteCoord<'_, S>,
    key: &[u8],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Option<Vec<u8>>> {
    if self.is_latest() {
      return coord
        .get_versioned_at(key, self.read_ts, deadline)
        .await
        .map(|opt| opt.map(|val| val.val))
        .map_err(map_reader_err);
    }
    let mut guard = self.acquire(coord).await?;
    let reader = guard.reader_mut()?;
    reader
      .renew_if_due(deadline)
      .await
      .map_err(map_reader_err)?;
    reader.get(key, deadline).await.map_err(map_reader_err)
  }

  /// Versioned point read at the slot timestamp through a resumed leased reader.
  pub(in crate::server) async fn get_versioned<S: KvLocalStore + 'static>(
    &self,
    coord: RemoteCoord<'_, S>,
    key: &[u8],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Option<VersionedVal>> {
    if self.is_latest() {
      return coord
        .get_versioned_at(key, self.read_ts, deadline)
        .await
        .map_err(map_reader_err);
    }
    let mut guard = self.acquire(coord).await?;
    let reader = guard.reader_mut()?;
    reader
      .renew_if_due(deadline)
      .await
      .map_err(map_reader_err)?;
    reader
      .get_versioned(key, deadline)
      .await
      .map_err(map_reader_err)
  }

  /// Batched point read at the slot timestamp through a resumed leased reader.
  pub(in crate::server) async fn batch_get<S: KvLocalStore + 'static>(
    &self,
    coord: RemoteCoord<'_, S>,
    key_li: &[&[u8]],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    if self.is_latest() {
      return coord
        .batch_get_at(key_li, self.read_ts, deadline)
        .await
        .map_err(map_reader_err);
    }
    let mut guard = self.acquire(coord).await?;
    let reader = guard.reader_mut()?;
    reader
      .renew_if_due(deadline)
      .await
      .map_err(map_reader_err)?;
    reader
      .batch_get(key_li, deadline)
      .await
      .map_err(map_reader_err)
  }

  /// Single-page scan at the slot timestamp through a resumed leased reader.
  pub(in crate::server) async fn scan_page<S: KvLocalStore + 'static>(
    &self,
    coord: RemoteCoord<'_, S>,
    range: &KeyRange,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<(Vec<KvPair>, bool)> {
    if self.is_latest() {
      return coord
        .scan_page(range, self.read_ts, deadline)
        .await
        .map_err(map_reader_err);
    }
    let mut guard = self.acquire(coord).await?;
    let reader = guard.reader_mut()?;
    reader
      .renew_if_due(deadline)
      .await
      .map_err(map_reader_err)?;
    reader
      .scan_page(range, deadline)
      .await
      .map_err(map_reader_err)
  }

  /// Streams leased snapshot cursor pages of `range`, handing each page to `on_page`.
  ///
  /// `key_only` requests keys with empty values so range deletion never transfers business values.
  /// The resumed reader stays inside [`ReaderGuard`], so an error or cancellation keeps the
  /// bound snapshot recoverable instead of leaking leases untracked.
  pub(in crate::server) async fn scan_pages<S, F, Fut>(
    &self,
    coord: RemoteCoord<'_, S>,
    range: KeyRange,
    deadline: Option<DeadlineMs>,
    key_only: bool,
    mut on_page: F,
  ) -> KvResult<()>
  where
    S: KvLocalStore + 'static,
    F: FnMut(Vec<KvPair>) -> Fut,
    Fut: Future<Output = KvResult<()>>,
  {
    if self.is_latest() {
      return Err(KvErr::Internal(Box::from(
        "leased scan_pages requires an active reader lease slot",
      )));
    }
    let mut guard = self.acquire(coord).await?;
    let reader = guard.reader_mut()?;
    let mut cursor = if key_only {
      reader.scan_keys_cursor(range, deadline)
    } else {
      reader.scan_cursor(range, deadline)
    }
    .map_err(map_reader_err)?;
    loop {
      cursor
        .renew_if_due(deadline)
        .await
        .map_err(map_reader_err)?;
      let (pairs, has_more) = cursor.next_page().await.map_err(map_reader_err)?;
      if pairs.is_empty() {
        return Ok(());
      }
      on_page(pairs).await?;
      if !has_more {
        return Ok(());
      }
    }
  }

  /// Releases any bound reader leases through a resumed reader without hiding the first error.
  pub(in crate::server) async fn release<S: KvLocalStore + 'static>(
    &self,
    coord: RemoteCoord<'_, S>,
  ) -> Option<KvErr> {
    if self.is_latest() {
      return None;
    }
    self.claim_flight().await;
    let _guard: ReaderGuard<'_, '_, S> = ReaderGuard {
      slot: self,
      reader: None,
    };
    let snapshot = { self.snapshot.borrow_mut().take() };
    let snapshot = snapshot?;
    if snapshot.active_map.is_empty() {
      return None;
    }
    // Resuming consumes the snapshot, so keep a copy to restore the bound leases on failure.
    let bound = snapshot.clone();
    match coord.open_reader_resumed(snapshot) {
      Ok(reader) => reader.release().await.err().map(map_reader_err),
      Err(err) => {
        let mut invalidated = bound;
        invalidated.invalidated = true;
        *self.snapshot.borrow_mut() = Some(invalidated);
        Some(map_reader_err(err))
      }
    }
  }
}

/// Releases [`ReaderLeaseSlot`] single-flight ownership when an in-process bypass future drops.
pub(in crate::server) struct LocalFlightGuard<'s> {
  slot: &'s ReaderLeaseSlot,
}

impl Drop for LocalFlightGuard<'_> {
  fn drop(&mut self) {
    self.slot.in_flight.set(false);
    self.slot.wake.notify_waiter_li();
  }
}

/// Owns a resumed [`SnapshotReader`] and returns it to the slot on drop or cancellation.
///
/// Holding this guard also owns the slot's single-flight token, so dropping it releases the
/// next queued reader after the snapshot is stored back.
struct ReaderGuard<'s, 'a, S: KvLocalStore + 'static> {
  slot: &'s ReaderLeaseSlot,
  reader: Option<ResumedReader<'a, S>>,
}

impl<'a, S: KvLocalStore + 'static> ReaderGuard<'_, 'a, S> {
  fn reader_mut(&mut self) -> KvResult<&mut ResumedReader<'a, S>> {
    self
      .reader
      .as_mut()
      .ok_or_else(|| KvErr::Internal(Box::from("resumed historical reader unavailable")))
  }
}

impl<S: KvLocalStore + 'static> Drop for ReaderGuard<'_, '_, S> {
  fn drop(&mut self) {
    // Runs on the normal path, on error, and on cancellation of the awaiting read future.
    if let Some(reader) = self.reader.take() {
      *self.slot.snapshot.borrow_mut() = Some(reader.into_snapshot());
    }
    self.slot.in_flight.set(false);
    self.slot.wake.notify_waiter_li();
  }
}
