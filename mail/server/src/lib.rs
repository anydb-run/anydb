//! SMTP 25/465/587 mail service integrated with AnyDB mail tables, object storage,
//! per-core authentication cache, DKIM signing and path-event triggers.

#![forbid(unsafe_code)]

mod arf;
mod auth;
mod authcheck;
mod authcheck_hdr;
mod cert;
mod config;
mod deliver;
mod dispatch;
mod dsn;
mod error;
mod events;
mod forward;
mod module;
mod outbound;
mod route;
mod spool;
mod util;

use core::num::NonZeroU64;
use std::{
  cell::RefCell,
  net::{IpAddr, SocketAddr},
  rc::Rc,
  result::Result as StdResult,
};

use anydb_mail_core as mail_core;
use anydb_mail_core::{MailPlane, OutboxRecord, VERIFY_VERIFIED};
use anydb_spi_kv::KvStore;
use anydb_spi_obj::{ObjKey, ObjStore};
use anydb_spi_proto::EventEmitSpi;
use anydb_spi_type::TenantId;
pub use arf::{
  ArfReport, INLINE_SPOOL_CAP_BYTE, MAX_ARF_RCPTS_PER_MSG, MemBudget, MemReservation,
  parse_arf_feedback, parse_arf_feedback_parsed,
};
pub use auth::{
  AUTH_FAIL_BACKOFF_MS, AUTH_FAIL_LIMIT, AUTH_IP_FAIL_LIMIT, AUTH_SCRATCH_BLOCK_CNT,
  AUTH_SCRATCH_BYTE, AuthState, AuthStats, MailPrincipal,
};
#[cfg(feature = "recv")]
pub use authcheck::DnsAuthVerifier;
pub use authcheck::{
  AUTH_MASK_ARC_PASS, AUTH_MASK_DKIM_PASS, AUTH_MASK_DMARC_PASS, AUTH_MASK_SPF_PASS, AuthDnsErr,
  AuthDnsSpi, AuthReport, InboundAuthInput, InboundAuthSpi, LocalAuthVerifier, MAX_ARC_KEY_QUERIES,
  MAX_DKIM_KEY_QUERIES, MAX_DKIM_SIG_EVALS,
};
pub use cert::MailCertStore;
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
  encode_arc_status,
};
pub use mail_auth_core::SrsCodec;
pub use mail_core::MailEmailBinding;
pub use module::MailServerModule;
#[cfg(feature = "send")]
pub use outbound::dkim_material_for;
pub use outbound::{MailSourcePicker, SmtpBounceReportReq, SrcIpBounceReq, helo_for_source};
pub use route::{MailRouteCtx, RouteAction, RouteOutcome, SRS_MAX_AGE_DAYS};
pub use spool::{DeliverMode, DeliverTx, InboundTxReq, SubmitTxReq};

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

/// Mail SMTP service core generic over storage, object, event and auth backends.
pub struct MailServer<
  S: KvStore + Clone,
  O: ObjStore,
  E: EventEmitSpi,
  V: InboundAuthSpi = LocalAuthVerifier,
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
    let plane = Rc::new(plane);
    let picker = MailSourcePicker::new(Rc::clone(&plane));
    let cert = MailCertStore::new(cfg.tls_cert_path.clone(), cfg.tls_key_path.clone());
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
    })
  }
}

impl<S, O, E, V> MailServer<S, O, E, V>
where
  S: KvStore + Clone,
  O: ObjStore,
  E: EventEmitSpi,
  V: InboundAuthSpi,
{
  /// Replaces the event emitter used by path triggers.
  #[must_use]
  pub fn with_emitter<E2: EventEmitSpi>(self, emitter: E2) -> MailServer<S, O, E2, V> {
    MailServer {
      plane: self.plane,
      cfg: self.cfg,
      auth: self.auth,
      emitter,
      verifier: self.verifier,
      picker: self.picker,
      cert: self.cert,
      mem_budget: self.mem_budget,
      srs: self.srs,
      orphan_spool_keys: self.orphan_spool_keys,
      bucket_resource_id: self.bucket_resource_id,
    }
  }

  /// Replaces the inbound authentication verifier.
  #[must_use]
  pub fn with_verifier<V2: InboundAuthSpi>(self, verifier: V2) -> MailServer<S, O, E, V2> {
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
    }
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
    route::evaluate_route_with_srs(
      &self.plane,
      tenant_id,
      domain_id,
      recipient,
      self.srs.as_ref(),
      now_ms,
    )
    .await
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
      || !check.is_some_and(|check| check.send_gate_ok && check.verify_state == VERIFY_VERIFIED)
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
    Ok(())
  }

  /// Returns the FCrDNS EHLO host name matching `src_ip`.
  #[must_use]
  pub fn outbound_helo_host(&self, src_ip: IpAddr, sender_domain: &str) -> String {
    helo_for_source(src_ip, sender_domain, &self.cfg.hostname)
  }

  /// Returns all active DKIM signing materials for a sender domain (`ML20`).
  #[cfg(feature = "send")]
  pub async fn outbound_dkim_key(
    &self,
    sender_domain: &str,
  ) -> Result<Vec<hio_smtp::DkimSignMaterial>> {
    dkim_material_for(&self.plane, sender_domain).await
  }

  /// Builds the hio_smtp listener configuration for one protocol role.
  #[cfg(all(feature = "recv", feature = "send"))]
  #[must_use]
  pub fn smtp_server_cfg(&self, role: hio_smtp::ServerRole) -> hio_smtp::SmtpServerCfg {
    let mut cfg = hio_smtp::SmtpServerCfg::new(role, self.cfg.hostname.clone());
    cfg.max_msg_byte = self.cfg.max_msg_byte;
    cfg.enable_starttls = !matches!(role, hio_smtp::ServerRole::Submit465);
    cfg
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
    self.cert = MailCertStore::new(cfg.tls_cert_path.clone(), cfg.tls_key_path.clone());
    self
      .auth
      .reconfigure(cfg.auth_cache_ttl_ms, cfg.auth_cache_max_byte);
    self.mem_budget.set_limit(cfg.mem_budget_byte);
    self.srs = Some(build_srs_codec(&cfg, self.auth.boot_key())?);
    self.bucket_resource_id = next_bucket;
    self.cfg = cfg;
    Ok(())
  }
}

#[cfg(feature = "send")]
impl<S, O, E, V> hio_smtp::SmtpAuthSpi for MailServer<S, O, E, V>
where
  S: KvStore + Clone,
  O: ObjStore,
  E: EventEmitSpi,
  V: InboundAuthSpi,
{
  type Principal = MailPrincipal;
  type Err = Error;

  async fn verify(
    &self,
    host: &str,
    user: &str,
    pass: &[u8],
  ) -> StdResult<Option<Self::Principal>, Self::Err> {
    self.authenticate(host, user, pass).await
  }
}

#[cfg(feature = "recv")]
impl<S, O, E, V> hio_smtp::SmtpRouteSpi for MailServer<S, O, E, V>
where
  S: KvStore + Clone,
  O: ObjStore,
  E: EventEmitSpi,
  V: InboundAuthSpi,
{
  type RouteCtx = MailRouteCtx;
  type Err = Error;

  async fn check_mail_from(
    &self,
    _peer: SocketAddr,
    _ehlo: &str,
    _sender: &str,
  ) -> StdResult<hio_smtp::EnvelopeVerdict, Self::Err> {
    Ok(hio_smtp::EnvelopeVerdict::Accept)
  }

  async fn check_rcpt_to(
    &self,
    _peer: SocketAddr,
    _ehlo: &str,
    _sender: &str,
    rcpt: &str,
  ) -> StdResult<hio_smtp::RouteDecision<Self::RouteCtx>, Self::Err> {
    let now_ms = mail_core::current_ms();
    match self.route_recipient(rcpt, now_ms).await? {
      RouteOutcome::Accept(ctx) => Ok(hio_smtp::RouteDecision::Accept(ctx)),
      RouteOutcome::TempFail { code, msg } => Ok(hio_smtp::RouteDecision::TempFail { code, msg }),
      RouteOutcome::PermFail { code, msg } => Ok(hio_smtp::RouteDecision::PermFail { code, msg }),
    }
  }
}

impl<S, O, E, V> hio_smtp::SmtpDeliverSpi for MailServer<S, O, E, V>
where
  S: KvStore + Clone,
  O: ObjStore,
  E: EventEmitSpi,
  V: InboundAuthSpi,
{
  type Tx = DeliverTx;
  type Err = Error;
  #[cfg(feature = "recv")]
  type RouteCtx = MailRouteCtx;
  #[cfg(feature = "send")]
  type Principal = MailPrincipal;

  #[cfg(feature = "recv")]
  async fn begin_inbound(
    &self,
    meta: &hio_smtp::InboundMeta<Self::RouteCtx>,
  ) -> StdResult<Self::Tx, Self::Err> {
    let rcpt_li = meta
      .rcpt_li
      .iter()
      .map(|(rcpt, ctx)| (rcpt.clone(), ctx.clone()))
      .collect();
    Ok(self.begin_inbound_tx(InboundTxReq {
      peer: meta.peer,
      helo: &meta.ehlo,
      sender: &meta.sender,
      rcpt_li,
      tls_used: meta.tls_used,
    }))
  }

  #[cfg(feature = "send")]
  async fn begin_submit(
    &self,
    meta: &hio_smtp::SubmitMeta<Self::Principal>,
  ) -> StdResult<Self::Tx, Self::Err> {
    self.check_send_gate(&meta.principal).await?;
    Ok(self.begin_submit_tx(SubmitTxReq {
      peer: meta.peer,
      helo: &meta.ehlo,
      sender: &meta.sender,
      rcpt_li: meta.rcpt_li.clone(),
      principal: meta.principal.clone(),
      tls_used: meta.tls_used,
    }))
  }

  #[cfg(feature = "send")]
  async fn check_submit_sender(
    &self,
    _peer: SocketAddr,
    _ehlo: &str,
    principal: &Self::Principal,
    sender: &str,
  ) -> StdResult<hio_smtp::EnvelopeVerdict, Self::Err> {
    if self
      .verify_submit_sender_addr(principal, sender)
      .await
      .is_err()
    {
      return Ok(hio_smtp::EnvelopeVerdict::PermFail {
        code: 553,
        msg: "5.7.1 Sender address not owned by authenticated user".to_owned(),
      });
    }
    Ok(hio_smtp::EnvelopeVerdict::Accept)
  }

  async fn write_chunk(&self, tx: &mut Self::Tx, chunk: &[u8]) -> StdResult<(), Self::Err> {
    self.append_chunk_async(tx, chunk).await
  }

  async fn commit(&self, tx: Self::Tx) -> StdResult<hio_smtp::DeliverReply, Self::Err> {
    let queue_id = self.commit_tx(tx).await?;
    Ok(hio_smtp::DeliverReply::queued(queue_id))
  }

  async fn abort(&self, tx: Self::Tx) {
    self.abort_tx_async(tx).await;
  }

  fn map_deliver_err(&self, err: &Self::Err) -> (u16, String) {
    match err {
      Error::PermissionDenied => (550, "5.7.1 sender or identity policy denied".to_owned()),
      Error::DmarcRejected => (550, "5.7.1 rejected by DMARC policy".to_owned()),
      Error::LoopDepthExceeded | Error::Mail(mail_core::Error::LoopDepthExceeded) => {
        (550, "5.4.6 routing loop or hop depth exceeded".to_owned())
      }
      Error::TooLarge => (552, "5.3.4 message exceeds size or buffer limit".to_owned()),
      Error::QuotaExceeded | Error::Mail(mail_core::Error::QuotaExceeded) => {
        (550, "5.7.1 daily send or storage quota exceeded".to_owned())
      }
      Error::Suppressed | Error::Mail(mail_core::Error::Suppressed) => {
        (550, "5.1.1 recipient address suppressed".to_owned())
      }
      Error::TempError(reason) => (451, format!("4.3.0 {reason}")),
      other => (451, format!("4.3.0 {other}")),
    }
  }
}

#[cfg(feature = "send")]
impl<S, O, E, V> hio_smtp::SmtpOutboundSpi for MailServer<S, O, E, V>
where
  S: KvStore + Clone,
  O: ObjStore,
  E: EventEmitSpi,
  V: InboundAuthSpi,
{
  type Picker = MailSourcePicker<S, O>;
  type Err = Error;

  fn picker(&self) -> &Self::Picker {
    &self.picker
  }

  async fn helo_host(&self, src_ip: IpAddr, sender_domain: &str) -> StdResult<String, Self::Err> {
    Ok(self.outbound_helo_host(src_ip, sender_domain))
  }

  async fn dkim_key(
    &self,
    sender_domain: &str,
  ) -> StdResult<Vec<hio_smtp::DkimSignMaterial>, Self::Err> {
    self.outbound_dkim_key(sender_domain).await
  }
}
