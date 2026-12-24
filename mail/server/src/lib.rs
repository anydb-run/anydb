//! SMTP 25/465/587 mail service integrated with AnyDB mail tables, object storage,
//! per-core authentication cache, DKIM signing and path-event triggers.

#![forbid(unsafe_code)]

mod auth;
mod authcheck;
mod cert;
mod config;
mod deliver;
mod error;
mod events;
mod module;
mod outbound;
mod route;
mod util;

use std::{
  net::{IpAddr, SocketAddr},
  rc::Rc,
  result::Result as StdResult,
};

use anydb_mail_core as mail_core;
use anydb_mail_core::{MailPlane, VERIFY_VERIFIED};
use anydb_spi_kv::KvStore;
use anydb_spi_obj::ObjStore;
use anydb_spi_proto::EventEmitSpi;
use anydb_spi_type::TenantId;
pub use auth::{
  AUTH_FAIL_BACKOFF_MS, AUTH_FAIL_LIMIT, AUTH_SCRATCH_BLOCK_CNT, AUTH_SCRATCH_BYTE, AuthState,
  AuthStats, MailPrincipal,
};
pub use authcheck::{
  AUTH_MASK_DKIM_PASS, AUTH_MASK_DMARC_PASS, AUTH_MASK_SPF_PASS, InboundAuthSpi, LocalAuthVerifier,
};
pub use cert::MailCertStore;
pub use config::{MailServerConfig, load_server_config, parse_server_config};
pub use deliver::{DeliverMode, DeliverTx, InboundTxReq, SubmitTxReq};
pub use error::{Error, Result};
pub use events::{MailEventPayload, NoopEventEmitter};
pub use mail_core::MailEmailBinding;
pub use module::MailServerModule;
#[cfg(feature = "send")]
pub use outbound::dkim_material_for;
pub use outbound::{MailSourcePicker, helo_for_source};
pub use route::{MailRouteCtx, RouteAction, RouteOutcome};

/// Evaluates whether a recipient is accepted on a server instance.
pub async fn route_recipient_for_test<S, O, E, V>(
  server: &MailServer<S, O, E, V>,
  recipient: &str,
  now_ms: u64,
) -> bool
where
  S: KvStore + Clone,
  O: ObjStore,
  E: EventEmitSpi,
  V: InboundAuthSpi,
{
  server.route_recipient_for_test(recipient, now_ms).await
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
  pub(crate) bucket_resource_id: u64,
}

impl<S: KvStore + Clone, O: ObjStore> MailServer<S, O, NoopEventEmitter, LocalAuthVerifier> {
  /// Test helper creating a mail service without tenant event emission (`#[doc(hidden)]`).
  #[doc(hidden)]
  pub fn new(plane: MailPlane<S, O>, cfg: MailServerConfig) -> Self {
    Self::with_parts(plane, cfg, NoopEventEmitter)
  }
}

impl<S: KvStore + Clone, O: ObjStore, E: EventEmitSpi> MailServer<S, O, E, LocalAuthVerifier> {
  /// Creates one per-core mail service with explicit event emitter (`IF137`).
  pub fn with_parts(plane: MailPlane<S, O>, cfg: MailServerConfig, emitter: E) -> Self {
    let auth = AuthState::with_boot_key(
      plane.auth_boot_key(),
      cfg.auth_cache_ttl_ms,
      cfg.auth_cache_max_byte,
    );
    let plane = Rc::new(plane);
    let picker = MailSourcePicker::new(Rc::clone(&plane));
    let cert = MailCertStore::new(cfg.tls_cert_path.clone(), cfg.tls_key_path.clone());
    Self {
      plane,
      cfg,
      auth,
      emitter,
      verifier: LocalAuthVerifier,
      picker,
      cert,
      bucket_resource_id: 1,
    }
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
      bucket_resource_id: self.bucket_resource_id,
    }
  }

  /// Sets the owning resource bucket id used for raw object references.
  #[must_use]
  pub fn with_bucket_resource_id(mut self, bucket_resource_id: u64) -> Self {
    self.bucket_resource_id = bucket_resource_id;
    self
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

  /// Evaluates route rules for one recipient address.
  pub async fn route_recipient(&self, recipient: &str, now_ms: u64) -> Result<RouteOutcome> {
    let Some((tenant_id, domain_id, ..)) = route::resolve_recipient(&self.plane, recipient).await?
    else {
      return Ok(RouteOutcome::PermFail {
        code: 550,
        msg: "5.1.2 domain not found".to_owned(),
      });
    };
    route::evaluate_route(&self.plane, tenant_id, domain_id, recipient, now_ms).await
  }

  /// Test helper returning whether a recipient is accepted.
  pub async fn route_recipient_for_test(&self, recipient: &str, now_ms: u64) -> bool {
    matches!(
      self.route_recipient(recipient, now_ms).await,
      Ok(RouteOutcome::Accept(_))
    )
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

  /// Returns active DKIM signing material for a sender domain.
  #[cfg(feature = "send")]
  pub async fn outbound_dkim_key(
    &self,
    sender_domain: &str,
  ) -> Result<Option<hio_smtp::DkimSignMaterial>> {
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

  /// Updates runtime configuration after a graceful SIGHUP reload.
  pub fn reload_config(&mut self, cfg: MailServerConfig) -> Result<()> {
    if cfg.max_msg_byte == 0 {
      return Err(Error::Config("max_msg_byte must be non-zero"));
    }
    self.cert = MailCertStore::new(cfg.tls_cert_path.clone(), cfg.tls_key_path.clone());
    self.auth = AuthState::new(cfg.auth_cache_ttl_ms, cfg.auth_cache_max_byte)?;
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

  async fn write_chunk(&self, tx: &mut Self::Tx, chunk: &[u8]) -> StdResult<(), Self::Err> {
    self.append_chunk(tx, chunk)
  }

  async fn commit(&self, tx: Self::Tx) -> StdResult<hio_smtp::DeliverReply, Self::Err> {
    let queue_id = self.commit_tx(tx).await?;
    Ok(hio_smtp::DeliverReply::queued(queue_id))
  }

  async fn abort(&self, tx: Self::Tx) {
    self.abort_tx(tx);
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
  ) -> StdResult<Option<hio_smtp::DkimSignMaterial>, Self::Err> {
    self.outbound_dkim_key(sender_domain).await
  }
}
