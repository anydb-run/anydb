//! Three-tier single-core idle connection pool backed by `hio_conn::IdleConnPool`.

pub mod table;

use anydb_spi_net::IdleSessionSpi;
use anydb_spi_type::{DeadlineMs, TenantId};
use hio_conn::{
  IdleConnPool as HioIdleConnPool, IdleParkReq as HioIdleParkReq, IdleSweep as HioIdleSweep,
  IdleTake as HioIdleTake, IdleWake, ResumedConn as HioResumedConn,
};
use hio_net::try_current_net_core;
use hio_trait::{IdleEvent, IdleKey};
pub use table::IdleSlotHandle;

use self::table::IdleSessionBridge;
use crate::{
  Error, PlatDriver, Result,
  server::{IdleParkReq, ResumedConn},
  stream::{from_hio_tls, into_hio_tls},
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
  #[inline]
  #[must_use]
  pub fn resumed_len(&self) -> usize {
    self.inner.resumed_li.len()
  }

  #[inline]
  #[must_use]
  pub fn expired_len(&self) -> usize {
    self.inner.expired_li.len()
  }

  #[inline]
  #[must_use]
  pub fn lost_id_li(&self) -> &[u64] {
    &self.inner.lost_id_li
  }

  #[inline]
  pub fn resumed_ids(&self) -> impl Iterator<Item = u64> + '_ {
    self.inner.resumed_li.iter().map(|conn| conn.id)
  }

  #[inline]
  pub fn expired_ids(&self) -> impl Iterator<Item = u64> + '_ {
    self.inner.expired_li.iter().map(|conn| conn.id)
  }

  #[inline]
  pub fn take_resumed(&mut self) -> impl ExactSizeIterator<Item = ResumedConn<S>> + '_ {
    self.inner.resumed_li.drain(..).map(from_hio_resumed)
  }
}

#[inline]
fn to_hio_park_req<S>(req: IdleParkReq<S>) -> HioIdleParkReq<PlatDriver, IdleSessionBridge<S>> {
  HioIdleParkReq {
    io: req.io,
    tls: into_hio_tls(req.tls),
    abort: req.abort,
    session: IdleSessionBridge(req.session),
    idle_timeout_ms: req.idle_timeout_ms,
    deep_delay_ms: req.deep_delay_ms,
    tenant_id: req.tenant_id.map(TenantId::nonzero),
    deadline_ms: req.deadline_ms.map(DeadlineMs::get),
  }
}

#[inline]
pub(crate) fn from_hio_resumed<S>(
  conn: HioResumedConn<PlatDriver, IdleSessionBridge<S>>,
) -> ResumedConn<S> {
  ResumedConn {
    id: conn.id,
    io: conn.io,
    tls: from_hio_tls(conn.tls),
    abort: conn.abort,
    rx_prefix: conn.rx_prefix,
    session: conn.session.0,
  }
}

/// Protocol-agnostic per-core three-tier idle connection pool.
pub struct IdleConnPool<S: IdleSessionSpi> {
  inner: HioIdleConnPool<PlatDriver, IdleSessionBridge<S>>,
  slots: IdleSlotHandle<S>,
}

impl<S: IdleSessionSpi + 'static> IdleConnPool<S> {
  /// Creates an empty idle connection pool on the calling core.
  pub fn new(batch: usize) -> Result<Self> {
    let core =
      try_current_net_core::<PlatDriver>().ok_or(Error::State("no hio executor on this thread"))?;
    let inner = HioIdleConnPool::new(core, batch)?;
    let slots = IdleSlotHandle::from_hio(inner.slot_handle());
    Ok(Self { inner, slots })
  }

  pub fn park(&mut self, id: u64, req: IdleParkReq<S>) -> Result<()> {
    self.inner.park(id, to_hio_park_req(req))
  }

  pub async fn park_settled(&mut self, id: u64, req: IdleParkReq<S>) -> Result<()> {
    self.inner.park_settled(id, to_hio_park_req(req)).await
  }

  pub async fn park_settled_keyed(&mut self, id: u64, req: IdleParkReq<S>) -> Result<IdleKey> {
    self
      .inner
      .park_settled_keyed(id, to_hio_park_req(req))
      .await
  }

  pub fn park_keyed(&mut self, id: u64, req: IdleParkReq<S>) -> Result<IdleKey> {
    self.inner.park_keyed(id, to_hio_park_req(req))
  }

  #[inline]
  pub fn try_recv(&mut self, key: IdleKey, buf: &mut [u8]) -> Result<usize> {
    self.inner.try_recv(key, buf)
  }

  #[inline]
  pub fn try_send(&mut self, key: IdleKey, buf: &[u8]) -> Result<usize> {
    self.inner.try_send(key, buf)
  }

  #[inline]
  pub fn rearm(&mut self, key: IdleKey) -> Result<()> {
    self.inner.rearm(key)
  }

  #[inline]
  #[must_use]
  pub fn reclaim_pending(&self) -> bool {
    self.inner.reclaim_pending()
  }

  #[inline]
  #[must_use]
  pub fn wheel_node_stat(&self) -> (usize, usize) {
    self.inner.wheel_node_stat()
  }

  #[inline]
  pub fn reclaim_tick(&mut self) -> bool {
    self.inner.reclaim_tick()
  }

  #[inline]
  pub async fn next_event(&mut self) -> Result<IdleWake> {
    self.inner.next_event().await
  }

  #[inline]
  #[must_use]
  pub fn event_slice(&self, cnt: usize) -> &[IdleEvent] {
    self.inner.event_slice(cnt)
  }

  #[inline]
  #[must_use]
  pub fn len(&self) -> usize {
    self.inner.len()
  }

  #[inline]
  #[must_use]
  pub fn is_empty(&self) -> bool {
    self.inner.is_empty()
  }

  #[inline]
  #[must_use]
  pub fn slot_page_cnt(&self) -> usize {
    self.inner.slot_page_cnt()
  }

  #[inline]
  pub fn reclaim_idle(&mut self) -> usize {
    self.inner.reclaim_idle()
  }

  #[inline]
  #[must_use]
  pub fn overlay_byte(&self) -> usize {
    self.inner.overlay_byte()
  }

  #[inline]
  pub fn resume_event(&mut self, event: IdleEvent) -> IdleResume<S> {
    let outcome = self.inner.resume_event(event);
    IdleResume {
      take: outcome.take.map(|take| match take {
        HioIdleTake::Resumed(conn) => IdleTake::Resumed(Box::new(from_hio_resumed(*conn))),
        HioIdleTake::Closed(id) => IdleTake::Closed(id),
      }),
      lost_id: outcome.lost_id,
      err: outcome.err,
    }
  }

  #[inline]
  pub fn sweep(&mut self) -> IdleSweep<S> {
    let mut inner = self.inner.sweep();
    let first_err = inner.first_err.take();
    IdleSweep { inner, first_err }
  }

  #[inline]
  #[must_use]
  pub fn slot_handle(&self) -> IdleSlotHandle<S> {
    self.slots.clone()
  }

  #[inline]
  #[must_use]
  pub fn slot_tenant(&self, key: IdleKey) -> Option<TenantId> {
    self
      .inner
      .with_slot(key, |slot| slot.tenant_id().map(TenantId::from_nonzero))?
  }

  #[inline]
  #[must_use]
  pub fn slot_idle_deadline_ms(&self, key: IdleKey) -> Option<u64> {
    self.inner.with_slot(key, |slot| slot.idle_deadline_ms())
  }
}
