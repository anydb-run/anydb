//! Outbound source IP picker, FCrDNS EHLO host name and DKIM material adapters (`ML25`).

use core::{
  future::poll_fn,
  marker::PhantomData,
  mem,
  net::IpAddr,
  ops::{Deref, DerefMut},
  result::Result as StdResult,
  task::{Poll, Waker},
};
use std::{
  cell::RefCell,
  collections::VecDeque,
  net::{Ipv4Addr, Ipv6Addr, SocketAddr},
  rc::Rc,
};

use anydb_mail_core::{
  DKIM_ACTIVE, DKIM_ALG_ED25519, DKIM_ALG_RSA2048, ED25519_SEED_LEN, MailPlane, RSA_PQ_SECRET_LEN,
  decrypt_secret, dkim_aad,
};
use anydb_mail_route::{
  DEFAULT_V6_COOLDOWN_MS, SourceChoice, SourceOutcome, SourceOutcomeAction, SourceReq,
  SourceRouter, classify_bounce, report_source_outcome,
};
use anydb_spi_kv::KvStore;
use anydb_spi_obj::ObjStore;
use anydb_spi_type::TenantId;
use hio_conn::{DialContext, DialOutcome, SourceIpPickerSpi};
use s3fifo::S3Fifo;

use crate::{
  error::{Error, Result},
  util::{lookup_global_domain, split_mailbox},
};

const ACTIVE_PICK_CAP: usize = 4096;
const PENDING_WARMUP_CAP: usize = 256;

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct PickKey {
  domain_norm: Box<str>,
  ip: IpAddr,
}

type ActivePickCache = S3Fifo<PickKey, (TenantId, u64, SourceChoice)>;

#[derive(Default)]
struct LocalRouterState {
  router: Option<SourceRouter>,
  locked: bool,
  waiters: VecDeque<Waker>,
  pending_warmups: VecDeque<(u64, u64)>,
}

struct LocalRouterMutex {
  state: Rc<RefCell<LocalRouterState>>,
}

struct LocalRouterGuard<'a> {
  _marker: PhantomData<&'a ()>,
  state: Rc<RefCell<LocalRouterState>>,
  router: SourceRouter,
}

impl LocalRouterMutex {
  fn new() -> Self {
    Self {
      state: Rc::new(RefCell::new(LocalRouterState {
        router: Some(SourceRouter::new()),
        locked: false,
        waiters: VecDeque::new(),
        pending_warmups: VecDeque::new(),
      })),
    }
  }

  fn register_warmup(&self, host_id: u64, started_ms: u64) {
    let mut st = self.state.borrow_mut();
    if let Some(router) = st.router.as_mut() {
      router.register_warmup(host_id, started_ms);
    } else if let Some(entry) = st
      .pending_warmups
      .iter_mut()
      .find(|(queued_host, _)| *queued_host == host_id)
    {
      entry.1 = started_ms;
    } else {
      if st.pending_warmups.len() >= PENDING_WARMUP_CAP {
        st.pending_warmups.pop_front();
      }
      st.pending_warmups.push_back((host_id, started_ms));
    }
  }

  async fn lock(&self) -> LocalRouterGuard<'_> {
    let state = Rc::clone(&self.state);
    poll_fn(|cx| {
      let mut st = state.borrow_mut();
      if !st.locked
        && let Some(mut router) = st.router.take()
      {
        while let Some((host_id, started_ms)) = st.pending_warmups.pop_front() {
          router.register_warmup(host_id, started_ms);
        }
        st.locked = true;
        return Poll::Ready(LocalRouterGuard {
          _marker: PhantomData,
          state: Rc::clone(&state),
          router,
        });
      }
      if !st.waiters.iter().any(|queued| queued.will_wake(cx.waker())) {
        st.waiters.push_back(cx.waker().clone());
      }
      Poll::Pending
    })
    .await
  }
}

impl Deref for LocalRouterGuard<'_> {
  type Target = SourceRouter;

  fn deref(&self) -> &Self::Target {
    &self.router
  }
}

impl DerefMut for LocalRouterGuard<'_> {
  fn deref_mut(&mut self) -> &mut Self::Target {
    &mut self.router
  }
}

impl Drop for LocalRouterGuard<'_> {
  fn drop(&mut self) {
    let mut router = mem::replace(&mut self.router, SourceRouter::new());
    let waiters: Vec<Waker> = {
      let mut st = self.state.borrow_mut();
      while let Some((host_id, started_ms)) = st.pending_warmups.pop_front() {
        router.register_warmup(host_id, started_ms);
      }
      st.router = Some(router);
      st.locked = false;
      st.waiters.drain(..).collect()
    };
    for waker in waiters {
      waker.wake();
    }
  }
}

/// SMTP bounce outcome request applied to outbound source IPv6 health (`ML25`).
#[derive(Debug, Clone)]
pub struct SmtpBounceReportReq<'a> {
  /// Owning domain tenant.
  pub tenant_id: TenantId,
  /// Sending mail domain identifier.
  pub domain_id: u64,
  /// Source choice that sent the attempt.
  pub choice: &'a SourceChoice,
  /// SMTP numeric status code.
  pub smtp_code: Option<u16>,
  /// Optional RFC 3463 enhanced status code.
  pub enhanced_code: Option<&'a str>,
  /// Diagnostic message text.
  pub diagnostic: &'a str,
  /// Event timestamp in milliseconds.
  pub now_ms: u64,
}

/// Source-IP indexed SMTP bounce report applied concurrently via [`MailSourcePicker::report_bounce_for_src_ip`] (`ML25`).
#[derive(Debug, Clone)]
pub struct SrcIpBounceReq<'a> {
  /// Sending domain name matching the original source pick.
  pub sender_domain: &'a str,
  /// Bound local IP address used on the failed delivery attempt.
  pub src_ip: IpAddr,
  /// SMTP numeric status code.
  pub smtp_code: Option<u16>,
  /// Optional RFC 3463 enhanced status code.
  pub enhanced_code: Option<&'a str>,
  /// Diagnostic reply message.
  pub diagnostic: &'a str,
  /// Event timestamp in milliseconds.
  pub now_ms: u64,
}

/// Source picker adapter injected into `hio_smtp::SmtpOutboundSpi`.
pub struct MailSourcePicker<S: KvStore + Clone, O: ObjStore> {
  plane: Rc<MailPlane<S, O>>,
  router: LocalRouterMutex,
  active_picks: RefCell<ActivePickCache>,
  last_choice: RefCell<Option<SourceChoice>>,
  pick_cnt: RefCell<u64>,
  outcome_cnt: RefCell<u64>,
  outcome_err_cnt: RefCell<u64>,
  last_outcome_err: RefCell<Option<String>>,
}

impl<S: KvStore + Clone, O: ObjStore> MailSourcePicker<S, O> {
  /// Creates one per-core picker bound to the shared mail plane.
  #[must_use]
  pub fn new(plane: Rc<MailPlane<S, O>>) -> Self {
    Self {
      plane,
      router: LocalRouterMutex::new(),
      active_picks: RefCell::new(S3Fifo::new(ACTIVE_PICK_CAP)),
      last_choice: RefCell::new(None),
      pick_cnt: RefCell::new(0),
      outcome_cnt: RefCell::new(0),
      outcome_err_cnt: RefCell::new(0),
      last_outcome_err: RefCell::new(None),
    }
  }

  /// Registers warmup ramp tracking on `host_id` starting at `started_ms`.
  pub fn register_warmup(&self, host_id: u64, started_ms: u64) {
    self.router.register_warmup(host_id, started_ms);
  }

  /// Returns the number of source picks performed.
  #[must_use]
  pub fn pick_cnt(&self) -> u64 {
    *self.pick_cnt.borrow()
  }

  /// Returns the number of dial outcomes reported.
  #[must_use]
  pub fn outcome_cnt(&self) -> u64 {
    *self.outcome_cnt.borrow()
  }

  /// Returns the number of dial outcome persistence failures recorded.
  #[must_use]
  pub fn outcome_err_cnt(&self) -> u64 {
    *self.outcome_err_cnt.borrow()
  }

  /// Returns the most recent dial outcome persistence error diagnostic, when any.
  #[must_use]
  pub fn last_outcome_err(&self) -> Option<String> {
    self.last_outcome_err.borrow().clone()
  }

  /// Returns the last selected source choice for diagnostics.
  #[must_use]
  pub fn last_choice(&self) -> Option<SourceChoice> {
    self.last_choice.borrow().clone()
  }

  /// Converts a selected source choice into a bind address.
  pub fn choice_to_ip(choice: &SourceChoice) -> Option<IpAddr> {
    match choice {
      SourceChoice::LocalV6 { ipv6, .. } | SourceChoice::PeerV6 { ipv6, .. } => {
        Some(IpAddr::V6(Ipv6Addr::from(*ipv6)))
      }
      SourceChoice::Ipv4 { ipv4, .. } => Some(IpAddr::V4(Ipv4Addr::from(*ipv4))),
      SourceChoice::Unavailable => None,
    }
  }

  async fn pick_for(&self, ctx: &DialContext<'_>) -> Result<Option<IpAddr>> {
    let Some((_, domain_norm)) = split_mailbox(&format!("postmaster@{}", ctx.sender_domain))?
    else {
      return Ok(None);
    };
    let Some((tenant_id, domain_id)) = lookup_global_domain(&self.plane, &domain_norm).await?
    else {
      return Ok(None);
    };
    let preferred_host_id = self
      .plane
      .get_domain(tenant_id, domain_id)
      .await?
      .and_then(|domain| domain.preferred_host_id);
    let target_only_v4 = matches!(ctx.target_addr, SocketAddr::V4(_));
    let now_ms = anydb_mail_core::current_ms();

    let mut router = self.router.lock().await;
    let choice = router
      .select_source(
        &self.plane,
        &SourceReq {
          tenant_id,
          root: TenantId::ROOT,
          domain_id,
          preferred_host_id,
          target_only_v4,
          now_ms,
        },
      )
      .await?;

    let ip = Self::choice_to_ip(&choice);
    if let Some(bind_ip) = ip {
      let key = PickKey {
        domain_norm: domain_norm.into_boxed_str(),
        ip: bind_ip,
      };
      self
        .active_picks
        .borrow_mut()
        .insert(key, (tenant_id, domain_id, choice.clone()), 1);
    }
    *self.last_choice.borrow_mut() = Some(choice);
    *self.pick_cnt.borrow_mut() += 1;
    Ok(ip)
  }

  /// Applies SMTP reply bounce classification directly onto IPv6 lease health (`ML25`).
  pub async fn report_smtp_bounce(
    &self,
    req: &SmtpBounceReportReq<'_>,
  ) -> Result<SourceOutcomeAction> {
    let verdict = classify_bounce(req.smtp_code, req.enhanced_code, req.diagnostic);
    Ok(
      report_source_outcome(
        &self.plane,
        req.tenant_id,
        req.domain_id,
        req.choice,
        SourceOutcome::FromBounce(verdict),
        req.now_ms,
      )
      .await?,
    )
  }

  /// Correlates a failed outbound `src_ip` with its cached [`SourceChoice`] and updates
  /// IPv6 lease health (`Active -> Cooldown -> Retired`) concurrently across multiple tasks.
  pub async fn report_bounce_for_src_ip(
    &self,
    req: &SrcIpBounceReq<'_>,
  ) -> Result<Option<SourceOutcomeAction>> {
    let domain_norm = req
      .sender_domain
      .trim()
      .trim_end_matches('.')
      .to_ascii_lowercase();
    let key = PickKey {
      domain_norm: domain_norm.into_boxed_str(),
      ip: req.src_ip,
    };
    let meta = self.active_picks.borrow_mut().get(&key).cloned();
    let Some((tenant_id, domain_id, choice)) = meta else {
      return Ok(None);
    };
    let action = self
      .report_smtp_bounce(&SmtpBounceReportReq {
        tenant_id,
        domain_id,
        choice: &choice,
        smtp_code: req.smtp_code,
        enhanced_code: req.enhanced_code,
        diagnostic: req.diagnostic,
        now_ms: req.now_ms,
      })
      .await?;
    Ok(Some(action))
  }
}

impl<S: KvStore + Clone, O: ObjStore> SourceIpPickerSpi for MailSourcePicker<S, O> {
  type Err = Error;

  async fn pick_source(&self, ctx: &DialContext<'_>) -> StdResult<Option<IpAddr>, Self::Err> {
    self.pick_for(ctx).await
  }

  async fn report_outcome(&self, ctx: &DialContext<'_>, src: Option<IpAddr>, outcome: DialOutcome) {
    *self.outcome_cnt.borrow_mut() += 1;
    let now_ms = anydb_mail_core::current_ms();
    let domain_norm = ctx
      .sender_domain
      .trim()
      .trim_end_matches('.')
      .to_ascii_lowercase();
    let key_dom = domain_norm.clone();
    let meta = src.and_then(|ip| {
      let key = PickKey {
        domain_norm: key_dom.into_boxed_str(),
        ip,
      };
      self.active_picks.borrow_mut().get(&key).cloned()
    });
    let Some((tenant_id, domain_id, choice)) = meta else {
      return;
    };
    let src_outcome = match outcome {
      DialOutcome::Connected => SourceOutcome::Success,
      DialOutcome::ConnectRefused | DialOutcome::Timeout => SourceOutcome::SoftFail {
        cooldown_ms: DEFAULT_V6_COOLDOWN_MS,
      },
      DialOutcome::Other => SourceOutcome::SoftFail {
        cooldown_ms: DEFAULT_V6_COOLDOWN_MS / 2,
      },
    };
    if let Err(err) = report_source_outcome(
      &self.plane,
      tenant_id,
      domain_id,
      &choice,
      src_outcome,
      now_ms,
    )
    .await
    {
      *self.outcome_err_cnt.borrow_mut() += 1;
      *self.last_outcome_err.borrow_mut() =
        Some(format!("domain={domain_norm} src={src:?} err={err}"));
    }
  }
}

/// Derives the FCrDNS EHLO host name matching one selected source address.
pub fn helo_for_source(src_ip: IpAddr, sender_domain: &str, fallback_host: &str) -> String {
  match src_ip {
    IpAddr::V6(addr) => {
      let octets = addr.octets();
      let iid = u64::from_be_bytes(octets[8..].try_into().unwrap_or([0u8; 8]));
      v6pool::encode_fcrdns(iid, "mail", sender_domain).unwrap_or_else(|_| fallback_host.to_owned())
    }
    IpAddr::V4(_) => fallback_host.to_owned(),
  }
}

#[cfg(feature = "send")]
async fn decrypt_active_dkim_slot<S: KvStore + Clone, O: ObjStore>(
  plane: &MailPlane<S, O>,
  tenant_id: TenantId,
  domain_id: u64,
  sender_domain: &str,
  record: &anydb_mail_core::DkimKeyRecord,
) -> Result<hio_smtp::DkimSignMaterial> {
  let selector = format!("s{}", record.slot + 1);
  let key = match record.alg {
    DKIM_ALG_RSA2048 => {
      let secret = plane
        .dkim_export_rsa_secret(tenant_id, domain_id, record.slot)
        .await?;
      if secret.len() != RSA_PQ_SECRET_LEN {
        return Err(Error::Config("invalid DKIM secret length"));
      }
      let pq: [u8; RSA_PQ_SECRET_LEN] = secret
        .as_slice()
        .try_into()
        .map_err(|_| Error::Config("invalid DKIM secret bytes"))?;
      let rsa = mail_auth_core::rsa_pq_from_bytes(&pq)
        .map_err(|_| Error::Config("invalid DKIM key pair"))?;
      mail_auth_core::DkimKey::Rsa(rsa)
    }
    DKIM_ALG_ED25519 => {
      let enc_key_ver = u32::from(record.enc_key_ver);
      let aad = dkim_aad(
        tenant_id.get(),
        domain_id,
        record.slot,
        u64::from(record.generation),
        enc_key_ver,
      );
      let plain = decrypt_secret(plane.dkim_keyring(), enc_key_ver, &aad, &record.enc_secret)?;
      let seed: [u8; ED25519_SEED_LEN] = plain
        .as_slice()
        .try_into()
        .map_err(|_| Error::Config("invalid Ed25519 DKIM secret length"))?;
      mail_auth_core::DkimKey::Ed25519(mail_auth_core::ed25519_from_seed(&seed))
    }
    _ => return Err(Error::Config("unsupported DKIM algorithm tag")),
  };
  Ok(hio_smtp::DkimSignMaterial {
    domain: sender_domain.to_owned(),
    selector,
    key,
    header_li: Vec::new(),
  })
}

/// Decrypts all active DKIM slots (`RSA-2048` and/or `Ed25519`) into signing materials (`ML20`).
#[cfg(feature = "send")]
pub async fn dkim_material_for<S: KvStore + Clone, O: ObjStore>(
  plane: &MailPlane<S, O>,
  sender_domain: &str,
) -> Result<Vec<hio_smtp::DkimSignMaterial>> {
  let Some((tenant_id, domain_id)) = lookup_global_domain(plane, sender_domain).await? else {
    return Ok(Vec::new());
  };
  let mut out = Vec::new();
  for slot in 0_u8..2 {
    if let Some(record) = plane.get_dkim_key(tenant_id, domain_id, slot).await?
      && record.state == DKIM_ACTIVE
    {
      out
        .push(decrypt_active_dkim_slot(plane, tenant_id, domain_id, sender_domain, &record).await?);
    }
  }
  Ok(out)
}
