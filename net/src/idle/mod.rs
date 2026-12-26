//! Three-tier single-core idle connection pool backed by [`hio_conn::IdleConnPool`].

pub mod table;

use core::time::Duration;

use anydb_spi_net::IdleSessionSpi;
use anydb_spi_type::{DeadlineMs, TenantId};
use hio::{
  PlatDriver, current_net_core,
  idle::{IdleEvent, IdleKey},
};
use hio_conn::{
  IdleConnPool as HioIdleConnPool, IdleParkReq as HioIdleParkReq, IdleResume as HioIdleResume,
  IdleSweep as HioIdleSweep, IdleTake as HioIdleTake, IdleWake, ResumedConn as HioResumedConn,
};
pub use table::IdleSlotHandle;

use self::table::IdleSessionBridge;
use crate::{
  error::{Error, Result},
  server::{IdleParkReq, ResumedConn},
  stream::{from_hio_idle_tls, to_hio_idle_tls},
};

/// Result of removing one connection from the idle pool.
pub enum IdleTake<S> {
  /// The connection is ready to resume execution.
  Resumed(Box<ResumedConn<S>>),
  /// The peer hung up while parked; caller releases resources for `id`.
  Closed(u64),
}

/// Outcome of resolving one idle readiness event.
pub struct IdleResume<S> {
  /// Resumed connection or peer hangup notification.
  pub take: Option<IdleTake<S>>,
  /// Connection identifier whose slot must still be released after an unpark or rehydrate error.
  pub lost_id: Option<u64>,
  /// Unpark or rehydrate failure, if any.
  pub err: Option<Error>,
}

impl<S> Default for IdleResume<S> {
  fn default() -> Self {
    Self {
      take: None,
      lost_id: None,
      err: None,
    }
  }
}

/// Batch outcome returned by an idle sweep or a shutdown drain batch.
pub struct IdleSweep<S> {
  inner: HioIdleSweep<PlatDriver, IdleSessionBridge<S>>,
  /// First deep-sleep, unpark or rehydrate error encountered, if any.
  pub first_err: Option<Error>,
}

impl<S> IdleSweep<S> {
  /// Number of aborted or drained connections ready for graceful termination.
  #[inline]
  #[must_use]
  pub fn resumed_len(&self) -> usize {
    self.inner.resumed_li.len()
  }

  /// Number of connections whose parked idle deadline elapsed.
  #[inline]
  #[must_use]
  pub fn expired_len(&self) -> usize {
    self.inner.expired_li.len()
  }

  /// Removed connection identifiers whose slot must still be released.
  #[inline]
  #[must_use]
  pub fn lost_id_li(&self) -> &[u64] {
    &self.inner.lost_id_li
  }

  /// Iterates over the connection identifiers in `resumed_li` without moving them.
  #[inline]
  pub fn resumed_ids(&self) -> impl Iterator<Item = u64> + '_ {
    self.inner.resumed_li.iter().map(|conn| conn.id)
  }

  /// Iterates over the connection identifiers in `expired_li` without moving them.
  #[inline]
  pub fn expired_ids(&self) -> impl Iterator<Item = u64> + '_ {
    self.inner.expired_li.iter().map(|conn| conn.id)
  }

  /// Drains and converts resumed connections in place without allocating a secondary `Vec`.
  #[inline]
  pub fn take_resumed(&mut self) -> impl ExactSizeIterator<Item = ResumedConn<S>> + '_ {
    self.inner.resumed_li.drain(..).map(from_hio_resumed)
  }

  /// Drains and converts expired connections in place without allocating a secondary `Vec`.
  #[inline]
  pub fn take_expired(&mut self) -> impl ExactSizeIterator<Item = ResumedConn<S>> + '_ {
    self.inner.expired_li.drain(..).map(from_hio_resumed)
  }
}

/// Converts an AnyDB park request into a `hio_conn` park request.
#[inline]
pub(crate) fn to_hio_park_req<S>(
  req: IdleParkReq<S>,
) -> HioIdleParkReq<PlatDriver, IdleSessionBridge<S>> {
  HioIdleParkReq {
    io: req.io,
    tls: to_hio_idle_tls(req.tls),
    abort: req.abort,
    session: IdleSessionBridge(req.session),
    idle_timeout_ms: req.idle_timeout_ms,
    deep_delay_ms: req.deep_delay_ms,
    tenant_id: req.tenant_id.map(TenantId::nonzero),
    deadline_ms: req.deadline_ms.map(DeadlineMs::get),
  }
}

/// Converts a `hio_conn` resumed connection into its AnyDB equivalent.
#[inline]
pub(crate) fn from_hio_resumed<S>(
  conn: HioResumedConn<PlatDriver, IdleSessionBridge<S>>,
) -> ResumedConn<S> {
  ResumedConn {
    id: conn.id,
    io: conn.io,
    tls: from_hio_idle_tls(conn.tls),
    abort: conn.abort,
    rx_prefix: conn.rx_prefix,
    session: conn.session.0,
  }
}

/// Converts a `hio_conn` resume outcome into an AnyDB resume outcome.
fn from_hio_resume<S>(outcome: HioIdleResume<PlatDriver, IdleSessionBridge<S>>) -> IdleResume<S> {
  IdleResume {
    take: outcome.take.map(|take| match take {
      HioIdleTake::Resumed(conn) => IdleTake::Resumed(Box::new(from_hio_resumed(*conn))),
      HioIdleTake::Closed(id) => IdleTake::Closed(id),
    }),
    lost_id: outcome.lost_id,
    err: outcome.err.map(Error::from),
  }
}

/// Wraps a `hio_conn` sweep outcome without secondary `Vec` allocations.
impl<S> IdleSweep<S> {
  fn from_hio(mut inner: HioIdleSweep<PlatDriver, IdleSessionBridge<S>>) -> Self {
    let first_err = inner.first_err.take().map(Error::from);
    Self { inner, first_err }
  }
}

/// Protocol-agnostic per-core three-tier idle connection pool.
pub struct IdleConnPool<S: IdleSessionSpi> {
  /// Underlying `hio_conn` idle connection pool.
  inner: HioIdleConnPool<PlatDriver, IdleSessionBridge<S>>,
  /// Shared slot handle wrapping the underlying table.
  slots: IdleSlotHandle<S>,
}

impl<S: IdleSessionSpi + 'static> IdleConnPool<S> {
  /// Creates an empty idle connection pool on the calling core.
  ///
  /// The legacy `_sweep` duration is retained only for downstream API compatibility;
  /// `hio_conn::IdleConnPool` drives expirations via its timing wheel.
  ///
  /// # Errors
  ///
  /// Returns the driver failure of the underlying idle set.
  pub fn new(_sweep: Duration, batch: usize) -> Result<Self> {
    let inner = HioIdleConnPool::new(current_net_core(), batch)?;
    let slots = IdleSlotHandle::from_hio(inner.slot_handle());
    Ok(Self { inner, slots })
  }

  /// Dehydrates and parks one connection under `id`.
  ///
  /// # Errors
  ///
  /// Returns [`Error::IdleWouldBlock`] when buffered state prevents parking,
  /// or underlying socket registration errors.
  pub fn park(&mut self, id: u64, req: IdleParkReq<S>) -> Result<()> {
    self.inner.park(id, to_hio_park_req(req))?;
    Ok(())
  }

  /// Dehydrates and settles one connection into the idle pool under `id`.
  ///
  /// # Errors
  ///
  /// Returns [`Error::IdleWouldBlock`] if the connection remains unsettled
  /// after the retry budget, or underlying socket registration errors.
  pub async fn park_settled(&mut self, id: u64, req: IdleParkReq<S>) -> Result<()> {
    self.inner.park_settled(id, to_hio_park_req(req)).await?;
    Ok(())
  }

  /// Dehydrates and settles one connection, returning its parked [`IdleKey`].
  ///
  /// # Errors
  ///
  /// Returns [`Error::IdleWouldBlock`] or underlying socket errors.
  pub async fn park_settled_keyed(&mut self, id: u64, req: IdleParkReq<S>) -> Result<IdleKey> {
    let key = self
      .inner
      .park_settled_keyed(id, to_hio_park_req(req))
      .await?;
    Ok(key)
  }

  /// Dehydrates and parks one connection, returning its [`IdleKey`].
  ///
  /// # Errors
  ///
  /// Returns [`Error::IdleWouldBlock`] or underlying socket errors.
  pub fn park_keyed(&mut self, id: u64, req: IdleParkReq<S>) -> Result<IdleKey> {
    let key = self.inner.park_keyed(id, to_hio_park_req(req))?;
    Ok(key)
  }

  /// Non-blocking inline read from a parked plain or kTLS connection.
  ///
  /// # Errors
  ///
  /// Returns socket read errors or `WouldBlock`.
  #[inline]
  pub fn try_recv(&mut self, key: IdleKey, buf: &mut [u8]) -> Result<usize> {
    Ok(self.inner.try_recv(key, buf)?)
  }

  /// Non-blocking inline write to a parked plain or kTLS connection.
  ///
  /// # Errors
  ///
  /// Returns socket write errors or `WouldBlock`.
  #[inline]
  pub fn try_send(&mut self, key: IdleKey, buf: &[u8]) -> Result<usize> {
    Ok(self.inner.try_send(key, buf)?)
  }

  /// Re-arms readiness monitoring on `key` after an inline exchange.
  ///
  /// # Errors
  ///
  /// Returns underlying readiness re-arm errors.
  #[inline]
  pub fn rearm(&mut self, key: IdleKey) -> Result<()> {
    Ok(self.inner.rearm(key)?)
  }

  /// Re-arms readiness monitoring across a batch of keys.
  ///
  /// # Errors
  ///
  /// Returns underlying readiness re-arm errors.
  #[inline]
  pub fn rearm_batch(&mut self, key_li: &[IdleKey]) -> Result<()> {
    Ok(self.inner.rearm_batch(key_li)?)
  }

  /// Whether reclaimable pages await the 1 Hz reclaim tick.
  #[inline]
  #[must_use]
  pub fn reclaim_pending(&self) -> bool {
    self.inner.reclaim_pending()
  }

  /// Active and total capacity of the internal timing wheel.
  #[inline]
  #[must_use]
  pub fn wheel_node_stat(&self) -> (usize, usize) {
    self.inner.wheel_node_stat()
  }

  /// Executes one 1 Hz reclaim tick and returns whether an empty page was freed.
  #[inline]
  pub fn reclaim_tick(&mut self) -> bool {
    self.inner.reclaim_tick()
  }

  /// Awaits the next readiness batch or sweep deadline.
  ///
  /// # Errors
  ///
  /// Returns the driver failure of the readiness wait.
  #[inline]
  pub async fn next_event(&mut self) -> Result<IdleWake> {
    Ok(self.inner.next_event().await?)
  }

  /// Ready events written by the last [`Self::next_event`] call.
  #[inline]
  #[must_use]
  pub fn event_slice(&self, cnt: usize) -> &[IdleEvent] {
    self.inner.event_slice(cnt)
  }

  /// Unparks and rehydrates one connection from a readiness event.
  #[inline]
  pub fn resume_event(&mut self, event: IdleEvent) -> IdleResume<S> {
    from_hio_resume(self.inner.resume_event(event))
  }

  /// Resolves aborted connections and every timing-wheel deadline that elapsed.
  #[inline]
  pub fn sweep(&mut self) -> IdleSweep<S> {
    IdleSweep::from_hio(self.inner.sweep())
  }

  /// Number of currently parked connections.
  #[inline]
  #[must_use]
  pub fn len(&self) -> usize {
    self.inner.len()
  }

  /// Whether no connection is parked.
  #[inline]
  #[must_use]
  pub fn is_empty(&self) -> bool {
    self.inner.is_empty()
  }

  /// Number of allocated slot metadata pages.
  #[inline]
  #[must_use]
  pub fn slot_page_cnt(&self) -> usize {
    self.inner.slot_page_cnt()
  }

  /// Immediately releases all reclaimable idle storage pages.
  #[inline]
  pub fn reclaim_idle(&mut self) -> usize {
    self.inner.reclaim_idle()
  }

  /// Cloneable handle to the shared parked-slot table.
  #[inline]
  #[must_use]
  pub fn slot_handle(&self) -> IdleSlotHandle<S> {
    self.slots.clone()
  }

  /// Total bytes retained across parked hot and deep overlays.
  #[inline]
  #[must_use]
  pub fn overlay_byte(&self) -> usize {
    self.inner.overlay_byte()
  }

  /// Returns the tenant owning the parked connection for `key`, if set.
  #[inline]
  #[must_use]
  pub fn slot_tenant(&self, key: IdleKey) -> Option<TenantId> {
    self
      .inner
      .with_slot(key, |slot| slot.tenant_id().map(TenantId::from_nonzero))?
  }

  /// Returns the pool-relative monotonic idle deadline in milliseconds for `key` (`0` = unlimited).
  #[inline]
  #[must_use]
  pub fn slot_idle_deadline_ms(&self, key: IdleKey) -> Option<u64> {
    self.inner.with_slot(key, |slot| slot.idle_deadline_ms())
  }
}
