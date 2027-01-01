//! Tenant-plane mail bridge adapting SMTP auth, routing, delivery, and per-core
//! lock-free usage ring buffering to storage.

#[path = "mail_auth_dns.rs"]
mod mail_auth_dns;
#[cfg(feature = "worker_workerd")]
#[path = "mail_worker.rs"]
mod mail_worker;

use core::{cell::RefCell, mem::take, pin::pin, result::Result as CoreResult, time::Duration};
use std::{net::SocketAddr, rc::Rc};

use anydb_base::now_ms;
use anydb_mail_core::{DkimKeyring, MailPlane};
use anydb_mail_route::MailIpConfig;
#[cfg(not(feature = "worker_workerd"))]
use anydb_mail_server::NoopInboundWorkerSpi;
use anydb_mail_server::{
  DnsAuthVerifier, Error as MailServerError, MAIL_USAGE_HOUR_MS, MAIL_USAGE_SUBJECT_MAIL_DOMAIN,
  MAIL_USAGE_SUBJECT_MAIL_GROUP, MAIL_USAGE_SUBJECT_TENANT, MailOutboxScheduler, MailServer,
  MailServerConfig, MailUsageBatch, MailUsageBucketKey, MailUsageCounters, MailUsageDelta,
  MailUsageSink, OutboxAttemptCompleteReq, OutboxDispatchOutcome, OutboxSendResultsReq,
  OutboxTickOutcome, Result as MailServerResult, flush_mail_usage_batch, fold_mail_usage_to_rollup,
};
use anydb_net::Shutdown;
use anydb_spi_kv::{CdcSource, KvStore};
use anydb_spi_obj::ObjStore;
use anydb_spi_type::TenantId;
use anydb_tenant::TenantPlane;
use hio_chan::{LocalRx, LocalTx, TrySendErr, spsc};
use hio_exec::{Either, JoinHandle, cold_pin, select, sleep, spawn_local};
use hio_smtp::{
  DeliverReply, EnvelopeVerdict, InboundMeta, RouteDecision, SmtpAuthSpi, SmtpDeliverSpi,
  SmtpRouteSpi, SubmitMeta,
};
use ihash::HashMapExt;
use log::warn;
use sd_reload::DrainGate;

use self::mail_auth_dns::{HioAuthDnsSpi, run_mail_outbound_loop};
#[cfg(feature = "worker_workerd")]
use self::mail_worker::{DynInboundWorker, workerd_inbound_worker};
use super::{TenantPlaneEmitter, map_mail_kv_err, prepare_inbound_tenants, wait_stop_or_drain};
use crate::error::{Error, Result};

const MAIL_USAGE_RING_CAP: usize = 4_096;
/// Maximum number of bucket keys retained in pending and overflow aggregation batches.
pub const MAIL_USAGE_OVERFLOW_CAP: usize = 16_384;
const MAIL_USAGE_DROP_WARN_STRIDE: u64 = 1_024;
const MAIL_USAGE_FLUSH_INTERVAL: Duration = Duration::from_secs(15);
const MAIL_USAGE_FOLD_AUDIT_MS: u64 = 300_000;

/// Tracks the sealed UTC hour cutoff consumed by the production usage loop.
#[derive(Debug, Clone, Copy, Default)]
pub struct MailUsageFoldState {
  last_sealed_hour: u64,
  last_fold_ms: u64,
}

impl MailUsageFoldState {
  fn next_sealed_before(&self, now_ms: u64) -> Option<u64> {
    let sealed_before = now_ms / MAIL_USAGE_HOUR_MS;
    if sealed_before == 0 {
      return None;
    }
    let advanced = sealed_before > self.last_sealed_hour;
    let audit_due = self.last_fold_ms == 0
      || now_ms.saturating_sub(self.last_fold_ms) >= MAIL_USAGE_FOLD_AUDIT_MS;
    (advanced || audit_due).then_some(sealed_before)
  }

  fn commit(&mut self, sealed_before: u64, now_ms: u64) {
    self.last_sealed_hour = self.last_sealed_hour.max(sealed_before);
    self.last_fold_ms = now_ms;
  }
}

/// Folds sealed `EngineId::MAIL` delta hours into `usage_rollup` when the hour
/// boundary advances or the periodic audit interval elapses.
pub async fn fold_sealed_mail_usage<B: KvStore>(
  kv: &B,
  state: &mut MailUsageFoldState,
  now_ms: u64,
) -> MailServerResult<usize> {
  let Some(sealed_before) = state.next_sealed_before(now_ms) else {
    return Ok(0);
  };
  let folded = fold_mail_usage_to_rollup(kv, sealed_before).await?;
  state.commit(sealed_before, now_ms);
  Ok(folded)
}

/// Per-core lock-free sender carrying raw [`MailUsageDelta`] samples from SMTP tasks.
pub type MailUsageSender = LocalTx<spsc::Ring<MailUsageDelta>>;

/// Per-core lock-free receiver carrying raw [`MailUsageDelta`] samples from SMTP tasks.
pub type MailUsageReceiver = LocalRx<spsc::Ring<MailUsageDelta>>;

/// Folds `delta` into `overflow`, strictly bounding new bucket keys at `cap` while
/// still accumulating increments in place for keys already tracked in `overflow`.
/// Returns the number of bucket keys dropped because `overflow` already reached `cap`.
pub fn fold_delta_into_bounded_overflow(
  overflow: &mut MailUsageBatch,
  delta: &MailUsageDelta,
  cap: usize,
) -> u64 {
  if delta.is_zero() {
    return 0;
  }
  let mut dropped = 0_u64;
  let hour_ts = delta.hour_ts();
  let inc = MailUsageCounters {
    req_cnt: delta.msg_cnt,
    in_byte: delta.in_byte,
    out_byte: delta.out_byte,
  };
  let tid = delta.tenant_id.get();
  for (subject_kind, subject_id) in [
    (MAIL_USAGE_SUBJECT_TENANT, tid),
    (MAIL_USAGE_SUBJECT_MAIL_DOMAIN, delta.domain_id),
    (MAIL_USAGE_SUBJECT_MAIL_GROUP, delta.quota_group_id),
  ] {
    if subject_id == 0 {
      continue;
    }
    let key = MailUsageBucketKey {
      tenant_id: tid,
      subject_kind,
      subject_id,
      hour_ts,
    };
    if let Some(cur) = overflow.get_mut(&key) {
      cur.add(inc);
    } else if overflow.len() < cap {
      overflow.insert(key, inc);
    } else {
      dropped = dropped.saturating_add(1);
    }
  }
  dropped
}

/// Merges `src` into `dst`, strictly bounding new bucket keys at `cap` while still
/// accumulating counters in place for keys already tracked in `dst`. Returns the
/// number of bucket keys dropped because `dst` already reached `cap`.
fn merge_mail_usage_batch_bounded(
  dst: &mut MailUsageBatch,
  src: MailUsageBatch,
  cap: usize,
) -> u64 {
  let mut dropped = 0_u64;
  for (key, counters) in src {
    if counters.is_zero() {
      continue;
    }
    if let Some(cur) = dst.get_mut(&key) {
      cur.add(counters);
    } else if dst.len() < cap {
      dst.insert(key, counters);
    } else {
      dropped = dropped.saturating_add(1);
    }
  }
  dropped
}

/// Per-core zero-lock [`MailUsageSink`] pushing into `usage_sender` with bounded overflow.
pub struct MailBridgeUsageSink {
  usage_sender: MailUsageSender,
  overflow: Rc<RefCell<MailUsageBatch>>,
  overflow_cap: usize,
}

impl MailBridgeUsageSink {
  /// Builds a sink forwarding deltas into `usage_sender` and `overflow` up to `overflow_cap`.
  #[must_use]
  pub fn new(
    usage_sender: MailUsageSender,
    overflow: Rc<RefCell<MailUsageBatch>>,
    overflow_cap: usize,
  ) -> Self {
    Self {
      usage_sender,
      overflow,
      overflow_cap,
    }
  }
}

impl MailUsageSink for MailBridgeUsageSink {
  #[inline]
  fn record(&self, delta: MailUsageDelta) {
    if delta.is_zero() {
      return;
    }
    if let Err(err) = self.usage_sender.try_send(delta) {
      let rejected = match err {
        TrySendErr::Full(d) | TrySendErr::Closed(d) => d,
      };
      let mut overflow = self.overflow.borrow_mut();
      fold_delta_into_bounded_overflow(&mut overflow, &rejected, self.overflow_cap);
    }
  }
}

/// Bounded per-core mail usage aggregation state drained into KV by the usage loop.
pub struct MailUsageRingState<B: KvStore + CdcSource + Clone> {
  backend: B,
  usage_rx: MailUsageReceiver,
  overflow: Rc<RefCell<MailUsageBatch>>,
  pending: MailUsageBatch,
  dropped_buckets: u64,
}

impl<B: KvStore + CdcSource + Clone> MailUsageRingState<B> {
  /// Builds a ring state consuming `usage_rx` and folding `overflow` into bounded pending.
  #[must_use]
  pub fn new(
    backend: B,
    usage_rx: MailUsageReceiver,
    overflow: Rc<RefCell<MailUsageBatch>>,
  ) -> Self {
    Self {
      backend,
      usage_rx,
      overflow,
      pending: MailUsageBatch::new(),
      dropped_buckets: 0,
    }
  }

  /// Returns the number of bucket keys currently retained in pending.
  #[must_use]
  pub fn pending_len(&self) -> usize {
    self.pending.len()
  }

  /// Returns a copy of the pending counters for `key`, if the bucket is tracked.
  #[must_use]
  pub fn pending_get(&self, key: &MailUsageBucketKey) -> Option<MailUsageCounters> {
    self.pending.get(key).copied()
  }

  /// Returns the total number of bucket keys dropped because pending reached its cap.
  #[must_use]
  pub fn dropped_buckets(&self) -> u64 {
    self.dropped_buckets
  }

  /// Counts dropped pending buckets into `mail_usage_dropped_buckets` and emits a
  /// throttled warning once per `MAIL_USAGE_DROP_WARN_STRIDE` dropped buckets.
  fn note_dropped_buckets(&mut self, dropped: u64) {
    if dropped == 0 {
      return;
    }
    let before = self.dropped_buckets;
    let after = before.saturating_add(dropped);
    self.dropped_buckets = after;
    if before == 0 || after / MAIL_USAGE_DROP_WARN_STRIDE > before / MAIL_USAGE_DROP_WARN_STRIDE {
      warn!(
        "mail_usage_dropped_buckets={after} mail usage pending reached cap \
         {MAIL_USAGE_OVERFLOW_CAP}; KV usage flush is failing"
      );
    }
  }

  /// Drains queued deltas and overflow buckets into the bounded pending batch.
  pub fn drain_into_pending(&mut self) {
    while let Ok(delta) = self.usage_rx.try_recv() {
      let dropped =
        fold_delta_into_bounded_overflow(&mut self.pending, &delta, MAIL_USAGE_OVERFLOW_CAP);
      self.note_dropped_buckets(dropped);
    }
    let taken = {
      let mut overflow = self.overflow.borrow_mut();
      if overflow.is_empty() {
        None
      } else {
        Some(take(&mut *overflow))
      }
    };
    if let Some(overflow) = taken {
      let dropped =
        merge_mail_usage_batch_bounded(&mut self.pending, overflow, MAIL_USAGE_OVERFLOW_CAP);
      self.note_dropped_buckets(dropped);
    }
  }

  /// Flushes pending counters into KV, re-injecting them when the flush fails.
  pub async fn flush_kv(&mut self) -> CoreResult<(), String> {
    self.drain_into_pending();
    if self.pending.is_empty() {
      return Ok(());
    }
    let to_flush = take(&mut self.pending);
    if let Err(err) = flush_mail_usage_batch(&self.backend, &to_flush).await {
      let dropped =
        merge_mail_usage_batch_bounded(&mut self.pending, to_flush, MAIL_USAGE_OVERFLOW_CAP);
      self.note_dropped_buckets(dropped);
      return Err(err.to_string());
    }
    Ok(())
  }
}

async fn run_mail_usage_loop<B: KvStore + CdcSource + Clone + 'static>(
  mut state: MailUsageRingState<B>,
  stop: Shutdown,
  gate: Option<DrainGate>,
) {
  let mut halt_wait = pin!(wait_stop_or_drain(&stop, gate.as_ref()));
  let mut fold_state = MailUsageFoldState::default();
  loop {
    let mut tick = pin!(sleep(MAIL_USAGE_FLUSH_INTERVAL));
    match select(&mut halt_wait, &mut tick).await {
      Either::Left(()) => break,
      Either::Right(()) => {
        if let Err(err) = state.flush_kv().await {
          warn!("mail periodic usage flush failed: {err}");
        }
        let now = now_ms();
        if let Err(err) = fold_sealed_mail_usage(&state.backend, &mut fold_state, now).await {
          warn!("mail periodic usage rollup fold failed: {err}");
        }
      }
    }
  }
  if let Err(err) = state.flush_kv().await {
    warn!("mail shutdown usage flush failed: {err}");
  }
  let now = now_ms();
  if let Err(err) = fold_sealed_mail_usage(&state.backend, &mut fold_state, now).await {
    warn!("mail shutdown usage rollup fold failed: {err}");
  }
}

#[cfg(feature = "worker_workerd")]
type BridgeWorkerSpi = DynInboundWorker;
#[cfg(not(feature = "worker_workerd"))]
type BridgeWorkerSpi = NoopInboundWorkerSpi;

type BridgeMailServer<B, O> = MailServer<
  B,
  O,
  TenantPlaneEmitter<B>,
  DnsAuthVerifier<HioAuthDnsSpi>,
  MailBridgeUsageSink,
  BridgeWorkerSpi,
>;

pub(super) struct TenantMailBridge<B: KvStore + CdcSource + Clone, O: ObjStore> {
  backend: B,
  mail: BridgeMailServer<B, O>,
  tenant: Rc<TenantPlane<B>>,
  usage_state: RefCell<Option<MailUsageRingState<B>>>,
}

impl<B: KvStore + CdcSource + Clone + 'static, O: ObjStore + 'static> TenantMailBridge<B, O> {
  pub(super) fn plane_rc(&self) -> Rc<MailPlane<B, O>> {
    self.mail.plane_rc()
  }

  pub(super) fn hostname(&self) -> String {
    self.mail.cfg().hostname.clone()
  }

  pub(super) async fn tick_outbox_and_bounce(
    &self,
    sched: &mut MailOutboxScheduler,
    tenant_id: TenantId,
    now_ms: u64,
  ) -> MailServerResult<OutboxTickOutcome> {
    self
      .mail
      .tick_outbox_and_bounce(sched, tenant_id, now_ms)
      .await
  }

  pub(super) async fn complete_outbox_send_results(
    &self,
    sched: &mut MailOutboxScheduler,
    req: &OutboxSendResultsReq<'_>,
  ) -> MailServerResult<OutboxDispatchOutcome> {
    self.mail.complete_outbox_send_results(sched, req).await
  }

  pub(super) async fn complete_outbox_attempt(
    &self,
    sched: &mut MailOutboxScheduler,
    req: &OutboxAttemptCompleteReq<'_>,
  ) -> MailServerResult<OutboxDispatchOutcome> {
    self.mail.complete_outbox_attempt(sched, req).await
  }

  pub(super) fn spawn_usage_task(
    &self,
    stop: &Shutdown,
    gate: Option<DrainGate>,
  ) -> Option<JoinHandle<()>> {
    let state = self.usage_state.borrow_mut().take()?;
    let task_stop = stop.clone();
    Some(spawn_local(cold_pin(move || async move {
      run_mail_usage_loop(state, task_stop, gate).await;
    })))
  }

  pub(super) fn spawn_outbound_task(
    self: &Rc<Self>,
    ip_cfg: Option<MailIpConfig>,
    stop: &Shutdown,
    gate: Option<DrainGate>,
  ) -> Option<JoinHandle<()>> {
    let ip_cfg = ip_cfg?;
    let concurrency = usize::from(self.mail.cfg().outbound_concurrency.max(1));
    let bridge = Rc::clone(self);
    let backend = self.backend.clone();
    let task_stop = stop.clone();
    Some(spawn_local(cold_pin(move || async move {
      run_mail_outbound_loop(bridge, backend, ip_cfg, concurrency, task_stop, gate).await;
    })))
  }
}

impl<B: KvStore + CdcSource + Clone, O: ObjStore> SmtpAuthSpi for TenantMailBridge<B, O> {
  type Principal = <BridgeMailServer<B, O> as SmtpAuthSpi>::Principal;
  type Err = MailServerError;
  async fn verify(
    &self,
    host: &str,
    user: &str,
    pass: &[u8],
  ) -> CoreResult<Option<Self::Principal>, Self::Err> {
    self.mail.verify(host, user, pass).await
  }
}

impl<B: KvStore + CdcSource + Clone, O: ObjStore> SmtpRouteSpi for TenantMailBridge<B, O> {
  type RouteCtx = <BridgeMailServer<B, O> as SmtpRouteSpi>::RouteCtx;
  type Err = MailServerError;
  async fn check_mail_from(
    &self,
    peer: SocketAddr,
    ehlo: &str,
    sender: &str,
  ) -> CoreResult<EnvelopeVerdict, Self::Err> {
    self.mail.check_mail_from(peer, ehlo, sender).await
  }
  async fn check_rcpt_to(
    &self,
    peer: SocketAddr,
    ehlo: &str,
    sender: &str,
    rcpt: &str,
  ) -> CoreResult<RouteDecision<Self::RouteCtx>, Self::Err> {
    self.mail.check_rcpt_to(peer, ehlo, sender, rcpt).await
  }
}

impl<B: KvStore + CdcSource + Clone, O: ObjStore> SmtpDeliverSpi for TenantMailBridge<B, O> {
  type Tx = <BridgeMailServer<B, O> as SmtpDeliverSpi>::Tx;
  type Err = MailServerError;
  type RouteCtx = <BridgeMailServer<B, O> as SmtpDeliverSpi>::RouteCtx;
  type Principal = <BridgeMailServer<B, O> as SmtpDeliverSpi>::Principal;

  async fn begin_inbound(
    &self,
    meta: &InboundMeta<Self::RouteCtx>,
  ) -> CoreResult<Self::Tx, Self::Err> {
    self.tenant.sync_gate_cdc().await.map_err(map_mail_kv_err)?;
    prepare_inbound_tenants(
      &*self.tenant,
      meta.rcpt_li.iter().map(|(_, ctx)| ctx.tenant_id),
    )
    .await?;
    self.mail.begin_inbound(meta).await
  }
  async fn begin_submit(
    &self,
    meta: &SubmitMeta<Self::Principal>,
  ) -> CoreResult<Self::Tx, Self::Err> {
    self.tenant.sync_gate_cdc().await.map_err(map_mail_kv_err)?;
    self
      .tenant
      .prepare_tenant(meta.principal.tenant_id)
      .await
      .map_err(map_mail_kv_err)?;
    self.mail.begin_submit(meta).await
  }
  async fn check_submit_sender(
    &self,
    peer: SocketAddr,
    ehlo: &str,
    principal: &Self::Principal,
    sender: &str,
  ) -> CoreResult<EnvelopeVerdict, Self::Err> {
    self
      .mail
      .check_submit_sender(peer, ehlo, principal, sender)
      .await
  }
  async fn write_chunk(&self, tx: &mut Self::Tx, chunk: &[u8]) -> CoreResult<(), Self::Err> {
    self.mail.write_chunk(tx, chunk).await
  }
  async fn commit(&self, tx: Self::Tx) -> CoreResult<DeliverReply, Self::Err> {
    self.mail.commit(tx).await
  }
  async fn abort(&self, tx: Self::Tx) {
    self.mail.abort(tx).await
  }
  fn map_deliver_err(&self, err: &Self::Err) -> (u16, String) {
    self.mail.map_deliver_err(err)
  }
}

pub(super) fn build_mail_bridge<
  B: KvStore + CdcSource + Clone + 'static,
  O: ObjStore + Clone + 'static,
>(
  backend: B,
  obj: O,
  mail_cfg: &MailServerConfig,
  dkim_keyring: DkimKeyring,
) -> Result<Rc<TenantMailBridge<B, O>>> {
  if dkim_keyring.active_ver().is_none() {
    return Err(Error::Invalid(String::from(
      "mail service requires a non-empty DkimKeyring",
    )));
  }
  let bucket_resource_id = mail_cfg
    .bucket_resource_id
    .filter(|&id| id > 0)
    .ok_or_else(|| {
      Error::Invalid(String::from(
        "mail service requires a non-zero bucket_resource_id",
      ))
    })?;
  let tenant = Rc::new(
    TenantPlane::new(backend.clone())
      .map_err(|err| Error::Invalid(format!("mail tenant plane init failed: {err}")))?,
  );
  #[cfg(feature = "worker_workerd")]
  let worker = workerd_inbound_worker(backend.clone(), obj.clone(), bucket_resource_id);
  let plane = MailPlane::new(backend.clone(), obj)
    .map_err(|err| Error::Invalid(format!("mail plane init failed: {err}")))?
    .with_dkim_keyring(dkim_keyring);

  let (usage_sender, usage_rx) = spsc::bounded_local_async::<MailUsageDelta>(MAIL_USAGE_RING_CAP);
  let overflow = Rc::new(RefCell::new(MailUsageBatch::new()));
  let usage_sink =
    MailBridgeUsageSink::new(usage_sender, Rc::clone(&overflow), MAIL_USAGE_OVERFLOW_CAP);
  let usage_state = MailUsageRingState::new(backend.clone(), usage_rx, overflow);

  let builder = MailServer::try_with_parts(
    plane,
    mail_cfg.clone(),
    TenantPlaneEmitter(Rc::clone(&tenant)),
  )
  .and_then(|srv| srv.try_with_bucket_resource_id(bucket_resource_id))
  .map(|srv| {
    srv
      .with_verifier(DnsAuthVerifier::new(HioAuthDnsSpi::from_system()))
      .with_usage_sink(usage_sink)
  })
  .map_err(|err| Error::Invalid(format!("mail server init failed: {err}")))?;
  #[cfg(feature = "worker_workerd")]
  let mail = builder.with_worker_handler(worker);
  #[cfg(not(feature = "worker_workerd"))]
  let mail = builder;
  Ok(Rc::new(TenantMailBridge {
    backend,
    mail,
    tenant,
    usage_state: RefCell::new(Some(usage_state)),
  }))
}
