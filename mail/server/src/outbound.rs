//! Outbound source IP picker, FCrDNS EHLO host name and DKIM material adapters.

use core::{net::IpAddr, result::Result as StdResult};
use std::{
  cell::RefCell,
  net::{Ipv4Addr, Ipv6Addr, SocketAddr},
  rc::Rc,
};

use anydb_kv_spi::KvStore;
use anydb_mail_core::{DKIM_ACTIVE, MailPlane, RSA_PQ_SECRET_LEN};
use anydb_mail_route::{SourceChoice, SourceReq, select_source};
use anydb_obj_api::ObjStore;
use anydb_tenant_spi::TenantId;
use hio_conn::{DialContext, DialOutcome, SourceIpPickerSpi};

use crate::{
  error::{Error, Result},
  util::{lookup_global_domain, split_mailbox},
};

/// Source picker adapter injected into `hio_smtp::SmtpOutboundSpi`.
pub struct MailSourcePicker<S: KvStore + Clone, O: ObjStore> {
  plane: Rc<MailPlane<S, O>>,
  last_choice: RefCell<Option<SourceChoice>>,
  pick_cnt: RefCell<u64>,
  outcome_cnt: RefCell<u64>,
}

impl<S: KvStore + Clone, O: ObjStore> MailSourcePicker<S, O> {
  /// Creates one per-core picker bound to the shared mail plane.
  #[must_use]
  pub fn new(plane: Rc<MailPlane<S, O>>) -> Self {
    Self {
      plane,
      last_choice: RefCell::new(None),
      pick_cnt: RefCell::new(0),
      outcome_cnt: RefCell::new(0),
    }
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
    let choice = select_source(
      &self.plane,
      &SourceReq {
        tenant_id,
        root: TenantId::ROOT,
        domain_id,
        preferred_host_id,
        target_only_v4,
        now_ms: anydb_mail_core::current_ms(),
      },
    )
    .await?;
    let ip = Self::choice_to_ip(&choice);
    *self.last_choice.borrow_mut() = Some(choice);
    *self.pick_cnt.borrow_mut() += 1;
    Ok(ip)
  }
}

impl<S: KvStore + Clone, O: ObjStore> SourceIpPickerSpi for MailSourcePicker<S, O> {
  type Err = Error;

  async fn pick_source(&self, ctx: &DialContext<'_>) -> StdResult<Option<IpAddr>, Self::Err> {
    self.pick_for(ctx).await
  }

  async fn report_outcome(
    &self,
    _ctx: &DialContext<'_>,
    _src: Option<IpAddr>,
    _outcome: DialOutcome,
  ) {
    *self.outcome_cnt.borrow_mut() += 1;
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

/// Decrypts the active DKIM slot into signing material for one tenant domain.
#[cfg(feature = "send")]
pub async fn dkim_material_for<S: KvStore + Clone, O: ObjStore>(
  plane: &MailPlane<S, O>,
  sender_domain: &str,
) -> Result<Option<hio_smtp::DkimSignMaterial>> {
  let Some((tenant_id, domain_id)) = lookup_global_domain(plane, sender_domain).await? else {
    return Ok(None);
  };
  let mut active = None;
  for slot in 0_u8..2 {
    if let Some(record) = plane.get_dkim_key(tenant_id, domain_id, slot).await?
      && record.state == DKIM_ACTIVE
    {
      active = Some(record);
      break;
    }
  }
  let Some(record) = active else {
    return Ok(None);
  };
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
  let key =
    mail_auth_core::rsa_pq_from_bytes(&pq).map_err(|_| Error::Config("invalid DKIM key pair"))?;
  Ok(Some(hio_smtp::DkimSignMaterial {
    domain: sender_domain.to_owned(),
    selector: format!("s{}", record.slot + 1),
    key: mail_auth_core::DkimKey::Rsa(key),
    header_li: Vec::new(),
  }))
}
