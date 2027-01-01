//! SMTP 25/465/587 mail service integrated with AnyDB mail tables, object storage,
//! per-core authentication cache, DKIM signing and path-event triggers.

#![forbid(unsafe_code)]

mod arf;
mod auth;
mod authcheck;
mod authcheck_hdr;
pub mod cert;
mod config;
mod deliver;
mod dispatch;
mod dsn;
mod error;
mod events;
mod forward;
mod forward_http;
mod loop_guard;
mod module;
mod outbound;
mod route;
mod smtp_spi;
mod spool;
mod usage;
mod util;
mod worker_sync;

use core::{future::Future, num::NonZeroU64, result::Result as CoreResult};
use std::{cell::RefCell, net::IpAddr, rc::Rc};

use anydb_mail_core::{
  BIND_MODE_BOTH, BIND_MODE_SEND_ONLY, MailPlane, OutboxRecord, VERIFY_DEGRADED, VERIFY_VERIFIED,
};
pub use anydb_mail_route::{AttemptOutcome, MailOutboxScheduler, SchedulerCfg};
use anydb_spi_kv::KvStore;
use anydb_spi_obj::{ObjKey, ObjStore};
use anydb_spi_proto::EventEmitSpi;
use anydb_spi_type::TenantId;
pub use anydb_spi_worker::{
  EmailBlobRef, HeaderItem, InboundEmailAction, InboundEmailEvent, WorkerErr,
};
pub use arf::{
  ArfReport, INLINE_SPOOL_CAP_BYTE, MAX_ARF_RCPTS_PER_MSG, MemBudget, MemReservation,
  parse_arf_feedback, parse_arf_feedback_parsed,
};
pub use auth::{
  AUTH_FAIL_BACKOFF_MS, AUTH_FAIL_LIMIT, AUTH_IP_FAIL_LIMIT, AUTH_SCRATCH_BLOCK_CNT,
  AUTH_SCRATCH_BYTE, AuthState, AuthStats, MailPrincipal, auth_fail_backoff_ms,
};
#[cfg(feature = "recv")]
pub use authcheck::DnsAuthVerifier;
pub use authcheck::{
  AUTH_MASK_ARC_PASS, AUTH_MASK_DKIM_PASS, AUTH_MASK_DMARC_PASS, AUTH_MASK_SPF_PASS, AuthDnsErr,
  AuthDnsSpi, AuthReport, InboundAuthInput, InboundAuthSpi, LocalAuthVerifier, MAX_ARC_KEY_QUERIES,
  MAX_DKIM_KEY_QUERIES, MAX_DKIM_SIG_EVALS,
};
pub use cert::{MailCertSnapshot, MailCertStore, load_cert_snapshot_async};
pub use config::{MailServerConfig, load_server_config, parse_server_config};
pub use deliver::{FLAG_DMARC_QUARANTINE, FOLDER_JUNK_QUARANTINE};
#[cfg(feature = "send")]
pub use dispatch::OutboxSendResultsReq;
pub use dispatch::{OutboxAttemptCompleteReq, OutboxDispatchOutcome, OutboxTickOutcome};
pub use dsn::{
  DsnBuildReq, DsnOutcome, OutboxFailureReq, build_rfc3464_dsn, process_outbox_failure,
};
pub use error::{Error, Result};
pub use events::{
  ARC_STATUS_FAIL, ARC_STATUS_NONE, ARC_STATUS_PASS, ARC_STATUS_TEMP_ERR, MailEventPayload,
  MailEventStage, encode_arc_status, stage_mail_event_in_txn,
};
pub use forward::resolve_quota_group_id;
pub use forward_http::{
  FORWARD_CONFIRM_PATH, FORWARD_OPTOUT_PATH, ForwardHttpReq, ForwardHttpResp, QueueVerifyEmailReq,
  VerifyEmailBuild, VerifyEmailBuildReq, build_forward_verify_email, decode_forward_token_hex,
  dispatch_forward_http, encode_forward_token_hex, handle_forward_confirm_get,
  handle_forward_confirm_post, handle_forward_optout_post, queue_forward_verify_email,
};
use ihash::{HashSet as IHashSet, HashSetExt as _};
pub use loop_guard::{
  DEFAULT_LOOP_DEDUP_CAP, DEFAULT_LOOP_DEDUP_TTL_MS, DEFAULT_MAX_INTERNAL_FORWARD_HOPS,
  DEFAULT_MAX_RECEIVED_HOPS, LOOP_DEDUP_MAX_FORWARDS_IN_WINDOW, build_loop_secret,
  format_anydb_loop_header, parse_delivered_to_set, should_suppress_auto_reply,
};
pub use mail_auth_core::{DmarcPolicyAction, SrsCodec};
pub use module::MailServerModule;
#[cfg(feature = "send")]
pub use outbound::dkim_material_for;
pub use outbound::{
  MailSourcePicker, SmtpBounceReportReq, SrcIpBounceReq, helo_for_source, try_helo_for_source,
};
pub use route::{MailRouteCtx, RouteAction, RouteOutcome, SRS_MAX_AGE_DAYS};
use s3fifo::S3Fifo;
pub use spool::{DeliverMode, DeliverTx, InboundTxReq, SubmitTxReq};
pub use usage::{
  MAIL_USAGE_GRANULARITY_LIFETIME, MAIL_USAGE_HOUR_MS, MAIL_USAGE_SUBJECT_MAIL_DOMAIN,
  MAIL_USAGE_SUBJECT_MAIL_GROUP, MAIL_USAGE_SUBJECT_TENANT, MailSubtreeUsageReport,
  MailTrafficSummary, MailUsageBatch, MailUsageBucketKey, MailUsageCounters, MailUsageDelta,
  MailUsageHandle, MailUsagePoint, MailUsageSink, NoopMailUsageSink, collect_tenant_subtree,
  flush_mail_usage_batch, fold_delta_into_batch, fold_mail_usage_to_rollup, merge_mail_usage_batch,
  query_mail_usage_scoped, query_mail_usage_subtree, record_forward_success, record_inbound_accept,
  record_inbound_reject, record_outbound_bounce, record_outbound_success,
};
pub use worker_sync::{DEFAULT_WORKER_SYNC_TIMEOUT_MS, InboundWorkerSpi, NoopInboundWorkerSpi};

use crate::{
  cert::resolve_preloaded_cert_store,
  forward::{MailUsageEmitReq, emit_resolved_usage_point},
  loop_guard::{ForwardLoopCheckReq, LoopGuard},
};

const QUOTA_GROUP_CACHE_CAP: usize = 1024;
const QUOTA_GROUP_CACHE_TTL_MS: u64 = 5_000;
const QUOTA_GROUP_CACHE_WEIGHT: usize = 1;

type QuotaGroupCacheKey = (u64, u64, Option<u64>);
type QuotaGroupCache = S3Fifo<QuotaGroupCacheKey, (u64, u64)>;

/// Terminal outbox failure notification handled by [`MailServer::handle_outbox_failure`].
#[derive(Debug, Clone)]
pub struct OutboxFailNotice<'a> {
  /// Owning tenant identifier.
  pub tenant_id: TenantId,
  /// Permanently failed outbox record (`OUTBOX_FAILED`).
  pub outbox: &'a OutboxRecord,
  /// SMTP numeric reply code when available.
  pub smtp_code: Option<u16>,
  /// Optional RFC 3463 enhanced status code.
  pub enhanced_code: Option<&'a str>,
  /// Diagnostic reply string.
  pub diagnostic: &'a str,
  /// Optional original message headers attached as `text/rfc822-headers`.
  pub orig_headers: Option<&'a [u8]>,
  /// Failure timestamp in milliseconds.
  pub now_ms: u64,
}

/// Mail SMTP service core generic over storage, object, event, auth, usage and worker backends.
pub struct MailServer<
  S: KvStore + Clone,
  O: ObjStore,
  E: EventEmitSpi,
  V: InboundAuthSpi = LocalAuthVerifier,
  U: MailUsageSink = NoopMailUsageSink,
  W: InboundWorkerSpi = NoopInboundWorkerSpi,
> {
  pub(crate) plane: Rc<MailPlane<S, O>>,
  pub(crate) cfg: MailServerConfig,
  pub(crate) auth: AuthState,
  pub(crate) emitter: E,
  pub(crate) verifier: V,
  pub(crate) picker: MailSourcePicker<S, O>,
  pub(crate) cert: MailCertStore,
  pub(crate) mem_budget: MemBudget,
  pub(crate) srs: Option<SrsCodec>,
  pub(crate) orphan_spool_keys: Rc<RefCell<Vec<ObjKey>>>,
  pub(crate) bucket_resource_id: Option<NonZeroU64>,
  pub(crate) usage: U,
  pub(crate) loop_secret: [u8; 32],
  pub(crate) loop_guard: RefCell<LoopGuard>,
  pub(crate) worker: W,
  pub(crate) worker_timeout_ms: u64,
  pub(crate) quota_group_cache: RefCell<QuotaGroupCache>,
}

/// Validates and builds the [`SrsCodec`] from explicit `srs_secret` or keyed `boot_key`.
pub fn build_srs_codec(cfg: &MailServerConfig, boot_key: &[u8; 32]) -> Result<SrsCodec> {
  let secret: [u8; 32] = match cfg.srs_secret {
    Some(s) => {
      if s == [0u8; 32] {
        return Err(Error::Config("srs_secret must not be all-zero"));
      }
      s
    }
    None => {
      if *boot_key == [0u8; 32] {
        return Err(Error::Config("boot_key must not be all-zero"));
      }
      let mut hasher = blake3::Hasher::new_keyed(boot_key);
      hasher.update(b"anydb-mail-srs-v1");
      *hasher.finalize().as_bytes()
    }
  };
  SrsCodec::new(&secret).map_err(|_| Error::Config("invalid srs_secret"))
}

impl<S: KvStore + Clone, O: ObjStore, E: EventEmitSpi> MailServer<S, O, E, LocalAuthVerifier> {
  /// Creates one per-core mail service with explicit event emitter and strict config validation.
  pub fn try_with_parts(plane: MailPlane<S, O>, cfg: MailServerConfig, emitter: E) -> Result<Self> {
    if cfg.max_msg_byte == 0 {
      return Err(Error::Config("max_msg_byte must be non-zero"));
    }
    let bucket_resource_id = match cfg.bucket_resource_id {
      Some(id) => {
        Some(NonZeroU64::new(id).ok_or(Error::Config("mail bucket_resource_id must be non-zero"))?)
      }
      None => None,
    };
    let auth = AuthState::with_boot_key(
      plane.auth_boot_key(),
      cfg.auth_cache_ttl_ms,
      cfg.auth_cache_max_byte,
    );
    let mem_budget = MemBudget::new(cfg.mem_budget_byte);
    let srs = build_srs_codec(&cfg, auth.boot_key())?;
    let loop_secret = build_loop_secret(&cfg, auth.boot_key())?;
    let loop_guard = RefCell::new(LoopGuard::new(
      loop_secret,
      cfg.max_internal_forward_hops,
      cfg.loop_dedup_ttl_ms,
    ));
    let plane = Rc::new(plane);
    let picker = MailSourcePicker::new(Rc::clone(&plane));
    let cert = resolve_preloaded_cert_store(
      cfg.tls_cert_path.as_deref(),
      cfg.tls_key_path.as_deref(),
      cfg.tls_cert_snapshot.as_ref(),
    )?;
    Ok(Self {
      plane,
      cfg,
      auth,
      emitter,
      verifier: LocalAuthVerifier,
      picker,
      cert,
      mem_budget,
      srs: Some(srs),
      orphan_spool_keys: Rc::new(RefCell::new(Vec::new())),
      bucket_resource_id,
      usage: NoopMailUsageSink,
      loop_secret,
      loop_guard,
      worker: NoopInboundWorkerSpi,
      worker_timeout_ms: DEFAULT_WORKER_SYNC_TIMEOUT_MS,
      quota_group_cache: RefCell::new(S3Fifo::new(QUOTA_GROUP_CACHE_CAP)),
    })
  }

  /// Creates one per-core mail service after asynchronously preloading TLS PEM snapshots.
  pub async fn try_with_parts_async<F, Fut, Err>(
    plane: MailPlane<S, O>,
    mut cfg: MailServerConfig,
    emitter: E,
    read_file: F,
  ) -> Result<Self>
  where
    F: FnMut(&str) -> Fut,
    Fut: Future<Output = CoreResult<String, Err>>,
  {
    if cfg.max_msg_byte == 0 {
      return Err(Error::Config("max_msg_byte must be non-zero"));
    }
    if cfg.bucket_resource_id == Some(0) {
      return Err(Error::Config("mail bucket_resource_id must be non-zero"));
    }
    cfg.preload_tls_async(read_file).await?;
    Self::try_with_parts(plane, cfg, emitter)
  }
}

impl<S, O, E, V, U, W> MailServer<S, O, E, V, U, W>
where
  S: KvStore + Clone,
  O: ObjStore,
  E: EventEmitSpi,
  V: InboundAuthSpi,
  U: MailUsageSink,
  W: InboundWorkerSpi,
{
  /// Replaces the inbound authentication verifier.
  #[must_use]
  pub fn with_verifier<V2: InboundAuthSpi>(self, verifier: V2) -> MailServer<S, O, E, V2, U, W> {
    MailServer {
      plane: self.plane,
      cfg: self.cfg,
      auth: self.auth,
      emitter: self.emitter,
      verifier,
      picker: self.picker,
      cert: self.cert,
      mem_budget: self.mem_budget,
      srs: self.srs,
      orphan_spool_keys: self.orphan_spool_keys,
      bucket_resource_id: self.bucket_resource_id,
      usage: self.usage,
      loop_secret: self.loop_secret,
      loop_guard: self.loop_guard,
      worker: self.worker,
      worker_timeout_ms: self.worker_timeout_ms,
      quota_group_cache: self.quota_group_cache,
    }
  }

  /// Installs a zero-lock per-core usage metering sink.
  #[must_use]
  pub fn with_usage_sink<U2: MailUsageSink>(self, usage: U2) -> MailServer<S, O, E, V, U2, W> {
    MailServer {
      plane: self.plane,
      cfg: self.cfg,
      auth: self.auth,
      emitter: self.emitter,
      verifier: self.verifier,
      picker: self.picker,
      cert: self.cert,
      mem_budget: self.mem_budget,
      srs: self.srs,
      orphan_spool_keys: self.orphan_spool_keys,
      bucket_resource_id: self.bucket_resource_id,
      usage,
      loop_secret: self.loop_secret,
      loop_guard: self.loop_guard,
      worker: self.worker,
      worker_timeout_ms: self.worker_timeout_ms,
      quota_group_cache: self.quota_group_cache,
    }
  }

  /// Installs a synchronous SMTP `DATA` route-worker handler (`EM1_05`).
  #[must_use]
  pub fn with_worker_handler<W2: InboundWorkerSpi>(
    self,
    worker: W2,
  ) -> MailServer<S, O, E, V, U, W2> {
    MailServer {
      plane: self.plane,
      cfg: self.cfg,
      auth: self.auth,
      emitter: self.emitter,
      verifier: self.verifier,
      picker: self.picker,
      cert: self.cert,
      mem_budget: self.mem_budget,
      srs: self.srs,
      orphan_spool_keys: self.orphan_spool_keys,
      bucket_resource_id: self.bucket_resource_id,
      usage: self.usage,
      loop_secret: self.loop_secret,
      loop_guard: self.loop_guard,
      worker,
      worker_timeout_ms: self.worker_timeout_ms,
      quota_group_cache: self.quota_group_cache,
    }
  }

  /// Overrides the synchronous route-worker execution timeout ceiling in milliseconds.
  #[must_use]
  pub const fn with_worker_timeout_ms(mut self, timeout_ms: u64) -> Self {
    self.worker_timeout_ms = if timeout_ms == 0 {
      DEFAULT_WORKER_SYNC_TIMEOUT_MS
    } else {
      timeout_ms
    };
    self
  }

  /// Borrows the installed synchronous worker handler.
  #[must_use]
  pub const fn worker_handler(&self) -> &W {
    &self.worker
  }

  /// Returns the configured synchronous worker execution timeout in milliseconds.
  #[must_use]
  pub const fn worker_timeout_ms(&self) -> u64 {
    self.worker_timeout_ms
  }

  /// Returns the derived 32-byte `X-AnyDB-Loop` keyed BLAKE3 secret.
  #[must_use]
  pub const fn loop_secret(&self) -> &[u8; 32] {
    &self.loop_secret
  }

  pub(crate) fn check_forward_loop(&self, req: &ForwardLoopCheckReq<'_>) -> Result<usize> {
    self.loop_guard.borrow_mut().check_and_record_forward(req)
  }

  /// Borrows the installed usage metering sink.
  #[must_use]
  pub const fn usage_sink(&self) -> &U {
    &self.usage
  }

  async fn resolve_cached_quota_group(
    &self,
    tenant_id: TenantId,
    domain_id: u64,
    account_id: Option<u64>,
  ) -> Result<u64> {
    let now_ms = anydb_mail_core::current_ms();
    let key: QuotaGroupCacheKey = (tenant_id.get(), domain_id, account_id);
    let cached = {
      let mut cache = self.quota_group_cache.borrow_mut();
      match cache.get(&key).copied() {
        Some((qid, exp_ms)) if now_ms <= exp_ms => Some(qid),
        Some(_) => {
          let _ = cache.remove(&key);
          None
        }
        None => None,
      }
    };
    if let Some(qid) = cached {
      return Ok(qid);
    }
    let qid = resolve_quota_group_id(&self.plane, tenant_id, domain_id, account_id).await?;
    let exp_ms = now_ms.saturating_add(QUOTA_GROUP_CACHE_TTL_MS);
    let _ =
      self
        .quota_group_cache
        .borrow_mut()
        .insert(key, (qid, exp_ms), QUOTA_GROUP_CACHE_WEIGHT);
    Ok(qid)
  }

  pub(crate) async fn emit_usage(&self, mut req: MailUsageEmitReq) -> Result<()> {
    if req.quota_group_id == 0 {
      req.quota_group_id = self
        .resolve_cached_quota_group(req.tenant_id, req.domain_id, req.account_id)
        .await?;
    }
    emit_resolved_usage_point(&self.usage, req);
    Ok(())
  }

  pub(crate) async fn emit_dmarc_reject(
    &self,
    routes: &[(String, &MailRouteCtx)],
    raw_bytes: u64,
    now_ms: u64,
  ) -> Result<()> {
    let mut seen: IHashSet<(u64, u64)> = IHashSet::new();
    for (_, route) in routes {
      if seen.insert((route.tenant_id.get(), route.domain_id)) {
        self
          .emit_usage(MailUsageEmitReq {
            tenant_id: route.tenant_id,
            domain_id: route.domain_id,
            account_id: None,
            quota_group_id: 0,
            point: MailUsagePoint::InboundReject,
            msg_cnt: 1,
            byte_len: raw_bytes,
            now_ms,
          })
          .await?;
      }
    }
    Ok(())
  }

  pub(crate) async fn emit_inbound_accept(
    &self,
    route: &MailRouteCtx,
    account_id: Option<u64>,
    raw_bytes: u64,
    now_ms: u64,
  ) -> Result<()> {
    self
      .emit_usage(MailUsageEmitReq {
        tenant_id: route.tenant_id,
        domain_id: route.domain_id,
        account_id,
        quota_group_id: 0,
        point: MailUsagePoint::InboundAccept,
        msg_cnt: 1,
        byte_len: raw_bytes,
        now_ms,
      })
      .await
  }

  /// Sets the owning resource bucket id used for raw object references.
  ///
  /// Passing `0` clears the binding so message persistence fails closed instead
  /// of writing an invalid zero resource identifier.
  #[must_use]
  pub fn with_bucket_resource_id(mut self, bucket_resource_id: u64) -> Self {
    self.bucket_resource_id = NonZeroU64::new(bucket_resource_id);
    self
  }

  /// Sets and validates a strictly non-zero owning resource bucket id.
  pub fn try_with_bucket_resource_id(mut self, bucket_resource_id: u64) -> Result<Self> {
    self.bucket_resource_id = Some(
      NonZeroU64::new(bucket_resource_id)
        .ok_or(Error::Config("mail bucket_resource_id must be non-zero"))?,
    );
    Ok(self)
  }

  /// Returns the configured non-zero object bucket resource id, if bound.
  #[must_use]
  pub fn bucket_resource_id(&self) -> Option<u64> {
    self.bucket_resource_id.map(NonZeroU64::get)
  }

  pub(crate) fn require_bucket_resource_id(&self) -> Result<u64> {
    self
      .bucket_resource_id
      .map(NonZeroU64::get)
      .ok_or(Error::Config(
        "mail bucket_resource_id must be configured non-zero",
      ))
  }

  /// Returns the shared mail control plane.
  #[must_use]
  pub fn plane(&self) -> &MailPlane<S, O> {
    &self.plane
  }

  /// Returns a shared handle to the mail control plane.
  #[must_use]
  pub fn plane_rc(&self) -> Rc<MailPlane<S, O>> {
    Rc::clone(&self.plane)
  }

  /// Returns active service configuration.
  #[must_use]
  pub fn cfg(&self) -> &MailServerConfig {
    &self.cfg
  }

  /// Returns the TLS certificate loader.
  #[must_use]
  pub fn cert_store(&self) -> &MailCertStore {
    &self.cert
  }

  /// Returns the outbound source picker adapter.
  #[must_use]
  pub fn picker(&self) -> &MailSourcePicker<S, O> {
    &self.picker
  }

  /// Returns authentication cache statistics.
  #[must_use]
  pub fn auth_stats(&self) -> AuthStats {
    self.auth.stats()
  }

  /// Returns the active authentication cache TTL in milliseconds.
  #[must_use]
  pub const fn auth_cache_ttl_ms(&self) -> u64 {
    self.auth.ttl_ms()
  }

  /// Returns the active authentication cache byte budget.
  #[must_use]
  pub const fn auth_cache_max_byte(&self) -> usize {
    self.auth.cache_max_byte()
  }

  /// Invalidates cached credentials for one account after a password change or disable.
  pub fn invalidate_account(&self, tenant_id: TenantId, account_id: u64) {
    self.auth.invalidate_account(tenant_id, account_id);
  }

  /// Authenticates one mailbox credential.
  pub async fn authenticate(
    &self,
    host: &str,
    user: &str,
    password: &[u8],
  ) -> Result<Option<MailPrincipal>> {
    self
      .auth
      .authenticate(&self.plane, host, user, password)
      .await
  }

  /// Returns the shared per-core transaction memory budget.
  #[must_use]
  pub fn mem_budget(&self) -> &MemBudget {
    &self.mem_budget
  }

  /// Returns the active SRS address codec when available.
  #[must_use]
  pub fn srs_codec(&self) -> Option<&SrsCodec> {
    self.srs.as_ref()
  }

  /// Evaluates route rules and SRS bounce addresses for one recipient.
  pub async fn route_recipient(&self, recipient: &str, now_ms: u64) -> Result<RouteOutcome> {
    let Some((tenant_id, domain_id, ..)) = route::resolve_recipient(&self.plane, recipient).await?
    else {
      return Ok(RouteOutcome::PermFail {
        code: 550,
        msg: "5.1.2 domain not found".to_owned(),
      });
    };
    let outcome = route::evaluate_route_with_srs(
      &self.plane,
      tenant_id,
      domain_id,
      recipient,
      self.srs.as_ref(),
      now_ms,
    )
    .await?;
    match outcome {
      RouteOutcome::PermFail { .. } => {
        self
          .emit_usage(MailUsageEmitReq {
            tenant_id,
            domain_id,
            account_id: None,
            quota_group_id: 0,
            point: MailUsagePoint::InboundReject,
            msg_cnt: 1,
            byte_len: 0,
            now_ms,
          })
          .await?;
      }
      RouteOutcome::Accept(ref ctx) => {
        let acct_id = match ctx.action {
          RouteAction::Mailbox { account_id } => Some(account_id),
          _ => None,
        };
        let _ = self
          .resolve_cached_quota_group(tenant_id, domain_id, acct_id)
          .await?;
      }
      RouteOutcome::TempFail { .. } => {}
    }
    Ok(outcome)
  }

  pub(crate) async fn handle_outbox_failure_scoped(
    &self,
    notice: &OutboxFailNotice<'_>,
    mark_message_bounced: bool,
  ) -> Result<DsnOutcome> {
    let bucket_resource_id = self.require_bucket_resource_id()?;
    process_outbox_failure(
      &self.plane,
      &OutboxFailureReq {
        tenant_id: notice.tenant_id,
        outbox: notice.outbox,
        smtp_code: notice.smtp_code,
        enhanced_code: notice.enhanced_code,
        diagnostic: notice.diagnostic,
        orig_headers: notice.orig_headers,
        reporting_mta: &self.cfg.hostname,
        bucket_resource_id,
        now_ms: notice.now_ms,
        mark_message_bounced,
      },
    )
    .await
  }

  /// Handles a permanent outbox failure (`OUTBOX_FAILED`), applying hard-bounce suppression,
  /// marking `MessageRecord` bounced, and dispatching an RFC 3464 DSN with Null Reverse-Path.
  pub async fn handle_outbox_failure(&self, notice: &OutboxFailNotice<'_>) -> Result<DsnOutcome> {
    self.handle_outbox_failure_scoped(notice, true).await
  }

  /// Rejects delivery when domain or account sending gates are closed.
  pub async fn check_send_gate(&self, principal: &MailPrincipal) -> Result<()> {
    let Some(domain) = self
      .plane
      .get_domain(principal.tenant_id, principal.domain_id)
      .await?
    else {
      return Err(Error::PermissionDenied);
    };
    let check = self
      .plane
      .get_domain_check(principal.tenant_id, principal.domain_id)
      .await?;
    if !domain.user_send_enabled
      || !matches!(domain.bind_mode, BIND_MODE_SEND_ONLY | BIND_MODE_BOTH)
      || !check.is_some_and(|check| {
        check.send_gate_ok && matches!(check.send_verify_state, VERIFY_VERIFIED | VERIFY_DEGRADED)
      })
    {
      return Err(Error::PermissionDenied);
    }
    let Some(account) = self
      .plane
      .get_account(principal.tenant_id, principal.account_id)
      .await?
    else {
      return Err(Error::PermissionDenied);
    };
    if !account.enabled || !account.send_enabled {
      return Err(Error::PermissionDenied);
    }
    let _ = self
      .resolve_cached_quota_group(
        principal.tenant_id,
        principal.domain_id,
        Some(principal.account_id),
      )
      .await?;
    Ok(())
  }

  /// Returns the FCrDNS EHLO host name matching `src_ip`.
  #[must_use]
  pub fn outbound_helo_host(&self, src_ip: IpAddr, sender_domain: &str) -> String {
    helo_for_source(src_ip, sender_domain, &self.cfg.hostname)
  }

  /// Returns the FCrDNS EHLO host name matching `src_ip`, failing closed on invalid inputs.
  pub fn try_outbound_helo_host(&self, src_ip: IpAddr, sender_domain: &str) -> Result<String> {
    try_helo_for_source(src_ip, sender_domain, &self.cfg.hostname)
  }

  /// Returns all active DKIM signing materials for a sender domain (`ML20`).
  #[cfg(feature = "send")]
  pub async fn outbound_dkim_key(
    &self,
    sender_domain: &str,
  ) -> Result<Vec<hio_smtp::DkimSignMaterial>> {
    dkim_material_for(&self.plane, sender_domain).await
  }

  /// Updates runtime configuration after a graceful SIGHUP reload while preserving auth backoff/epoch state.
  pub fn reload_config(&mut self, cfg: MailServerConfig) -> Result<()> {
    if cfg.max_msg_byte == 0 {
      return Err(Error::Config("max_msg_byte must be non-zero"));
    }
    let next_bucket = match cfg.bucket_resource_id {
      Some(id) => {
        Some(NonZeroU64::new(id).ok_or(Error::Config("mail bucket_resource_id must be non-zero"))?)
      }
      None => self.bucket_resource_id,
    };
    let next_cert = resolve_preloaded_cert_store(
      cfg.tls_cert_path.as_deref(),
      cfg.tls_key_path.as_deref(),
      cfg.tls_cert_snapshot.as_ref(),
    )?;
    let next_srs = build_srs_codec(&cfg, self.auth.boot_key())?;
    let next_loop_secret = build_loop_secret(&cfg, self.auth.boot_key())?;
    let next_loop_guard = LoopGuard::new(
      next_loop_secret,
      cfg.max_internal_forward_hops,
      cfg.loop_dedup_ttl_ms,
    );
    self
      .auth
      .reconfigure(cfg.auth_cache_ttl_ms, cfg.auth_cache_max_byte);
    self.mem_budget.set_limit(cfg.mem_budget_byte);
    self.cert = next_cert;
    self.srs = Some(next_srs);
    self.loop_secret = next_loop_secret;
    *self.loop_guard.borrow_mut() = next_loop_guard;
    self.bucket_resource_id = next_bucket;
    self.cfg = cfg;
    Ok(())
  }

  /// Reloads runtime configuration after asynchronously preloading TLS PEM snapshots.
  pub async fn reload_config_async<F, Fut, Err>(
    &mut self,
    mut cfg: MailServerConfig,
    read_file: F,
  ) -> Result<()>
  where
    F: FnMut(&str) -> Fut,
    Fut: Future<Output = CoreResult<String, Err>>,
  {
    if cfg.max_msg_byte == 0 {
      return Err(Error::Config("max_msg_byte must be non-zero"));
    }
    if cfg.bucket_resource_id == Some(0) {
      return Err(Error::Config("mail bucket_resource_id must be non-zero"));
    }
    cfg.preload_tls_async(read_file).await?;
    self.reload_config(cfg)
  }
}
