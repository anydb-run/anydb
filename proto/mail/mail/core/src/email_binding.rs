//! In-process Email Workers binding backed by [`MailPlane`].

use anydb_spi_kv::KvStore;
use anydb_spi_obj::ObjStore;
use anydb_spi_tenant::TriggerCtx;
use anydb_spi_type::TenantId;
use anydb_spi_worker::{
  EMAIL_HDR_ENVELOPE_BCC, EMAIL_HDR_RAW_MIME, EmailBinding, EmailBlobRef, OutboundEmailReq,
  OutboundEmailRes, WorkerErr, WorkerResult,
};
use ihash::{HashSet as IHashSet, HashSetExt};
pub use smtp_codec::split_mailbox_norm;
use smtp_codec::{
  collect_outbound_recipients, collect_raw_sender_domains, reject_ctl_or_nul,
  reject_reserved_raw_mime_headers, validate_raw_mime, validate_rfc5322_header_name,
};

use crate::{
  BIND_MODE_BOTH, BIND_MODE_SEND_ONLY, DomainCheckRecord, Error, MAX_MAIL_HOP_DEPTH, MailPlane,
  OutboundMessageInput, Result, VERIFY_DEGRADED, VERIFY_VERIFIED, mailbox::CreateAccountReq,
  platform::current_ms,
};

const MAX_READ_CHUNK_BYTE: usize = 4 * 1024 * 1024;
const DEFAULT_QUOTA_BYTE: u64 = 1024 * 1024 * 1024;

/// Target domain paired with normalized, deduplicated recipient addresses (`(domain_norm, rcpt_li)`).
pub type DomainRecipientGroup = (String, Vec<String>);

/// Normalizes, deduplicates, and groups recipient addresses by target domain in arrival order.
pub fn group_recipients_by_domain<'a, I>(raw_rcpts: I) -> Result<Vec<DomainRecipientGroup>>
where
  I: IntoIterator<Item = &'a str>,
{
  let mut seen: IHashSet<String> = IHashSet::new();
  let mut domain_groups: Vec<DomainRecipientGroup> = Vec::new();
  for raw_rcpt in raw_rcpts {
    let Some((rcpt_local, rcpt_domain)) = split_mailbox_norm(raw_rcpt) else {
      return Err(Error::InvalidArgument("invalid recipient address"));
    };
    let norm = format!("{rcpt_local}@{rcpt_domain}");
    if !seen.insert(norm.clone()) {
      continue;
    }
    if let Some((_, list)) = domain_groups
      .iter_mut()
      .find(|(dom, _)| dom == &rcpt_domain)
    {
      list.push(norm);
    } else {
      domain_groups.push((rcpt_domain, vec![norm]));
    }
  }
  if domain_groups.is_empty() {
    return Err(Error::InvalidArgument("outbound email has no recipients"));
  }
  Ok(domain_groups)
}

fn header_denied(msg: String) -> WorkerErr {
  WorkerErr::EmailDenied(msg.into())
}

fn is_internal_envelope_header(name: &str) -> bool {
  name.eq_ignore_ascii_case(EMAIL_HDR_ENVELOPE_BCC) || name.eq_ignore_ascii_case(EMAIL_HDR_RAW_MIME)
}

fn send_gate_ready(check: Option<&DomainCheckRecord>) -> bool {
  check.is_some_and(|chk| {
    chk.send_gate_ok && matches!(chk.send_verify_state, VERIFY_VERIFIED | VERIFY_DEGRADED)
  })
}

fn build_raw_rfc5322(req: &OutboundEmailReq) -> WorkerResult<Vec<u8>> {
  reject_ctl_or_nul("from", &req.from).map_err(header_denied)?;
  reject_ctl_or_nul("to", &req.to).map_err(header_denied)?;
  reject_ctl_or_nul("subject", &req.subject).map_err(header_denied)?;
  for hdr in &req.header_li {
    validate_rfc5322_header_name(&hdr.name).map_err(header_denied)?;
    reject_ctl_or_nul(&hdr.name, &hdr.val).map_err(header_denied)?;
    if hdr.name.eq_ignore_ascii_case("bcc") {
      return Err(WorkerErr::EmailDenied(Box::from(
        "Bcc header is forbidden; use bcc envelope field",
      )));
    }
    if hdr.name.eq_ignore_ascii_case("from") {
      return Err(WorkerErr::EmailDenied(Box::from(
        "From header override is forbidden",
      )));
    }
  }
  if req.is_raw_mime() {
    validate_raw_mime(&req.body).map_err(header_denied)?;
    reject_reserved_raw_mime_headers(&req.body).map_err(header_denied)?;
    return Ok(req.body.clone());
  }
  let mut out = Vec::with_capacity(256 + req.body.len());
  out.extend_from_slice(format!("From: {}\r\n", req.from).as_bytes());
  if !req.to.trim().is_empty() {
    out.extend_from_slice(format!("To: {}\r\n", req.to).as_bytes());
  }
  out.extend_from_slice(format!("Subject: {}\r\n", req.subject).as_bytes());
  for hdr in &req.header_li {
    if is_internal_envelope_header(&hdr.name) {
      continue;
    }
    out.extend_from_slice(format!("{}: {}\r\n", hdr.name, hdr.val).as_bytes());
  }
  out.extend_from_slice(b"\r\n");
  out.extend_from_slice(&req.body);
  Ok(out)
}

/// Concrete `anydb_spi_worker::EmailBinding` backend backed by [`MailPlane`].
pub struct MailEmailBinding<S: KvStore + Clone, O: ObjStore> {
  plane: MailPlane<S, O>,
  tenant_id: TenantId,
  bucket_resource_id: u64,
}

impl<S: KvStore + Clone, O: ObjStore> MailEmailBinding<S, O> {
  /// Builds an email binding over `plane` for `tenant_id`.
  pub fn new(plane: MailPlane<S, O>, tenant_id: TenantId, bucket_resource_id: u64) -> Self {
    Self {
      plane,
      tenant_id,
      bucket_resource_id,
    }
  }

  /// Borrows the underlying mail control plane.
  #[inline]
  pub fn plane(&self) -> &MailPlane<S, O> {
    &self.plane
  }

  async fn validate_raw_sender_domains(&self, raw: &[u8]) -> WorkerResult<()> {
    for sender in
      collect_raw_sender_domains(raw).map_err(|msg| WorkerErr::EmailDenied(msg.into_boxed_str()))?
    {
      let mut candidate = sender.domain.as_str();
      let mut owned = None;
      loop {
        if let Some(record) = self
          .plane
          .domain_by_name(self.tenant_id, candidate)
          .await
          .map_err(|err| WorkerErr::Db(err.to_string().into()))?
        {
          owned = Some(record);
          break;
        }
        let Some((_, parent)) = candidate.split_once('.') else {
          break;
        };
        if !parent.contains('.') {
          break;
        }
        candidate = parent;
      }
      let Some(record) = owned else {
        return Err(WorkerErr::EmailDenied(
          format!("raw MIME {} domain not owned by tenant", sender.header).into_boxed_str(),
        ));
      };
      if !record.user_send_enabled
        || !matches!(record.bind_mode, BIND_MODE_SEND_ONLY | BIND_MODE_BOTH)
      {
        return Err(WorkerErr::EmailDenied(
          format!("raw MIME {} domain send disabled", sender.header).into_boxed_str(),
        ));
      }
      let check = self
        .plane
        .get_domain_check(self.tenant_id, record.domain_id)
        .await
        .map_err(|err| WorkerErr::Db(err.to_string().into()))?;
      if !send_gate_ready(check.as_ref()) {
        return Err(WorkerErr::EmailDenied(
          format!("raw MIME {} domain send gate not ready", sender.header).into_boxed_str(),
        ));
      }
    }
    Ok(())
  }
}

impl<S: KvStore + Clone, O: ObjStore> EmailBinding for MailEmailBinding<S, O> {
  async fn send_email(
    &self,
    _binding: &str,
    req: OutboundEmailReq,
    ctx: TriggerCtx,
  ) -> WorkerResult<OutboundEmailRes> {
    let next_hop_depth = ctx.hop_depth.saturating_add(1);
    if next_hop_depth >= MAX_MAIL_HOP_DEPTH {
      return Err(WorkerErr::LoopDepthExceeded);
    }
    let raw_eml = build_raw_rfc5322(&req)?;
    if req.is_raw_mime() {
      self.validate_raw_sender_domains(&raw_eml).await?;
    }
    let (from_local, from_domain) = split_mailbox_norm(&req.from)
      .ok_or_else(|| WorkerErr::EmailDenied(Box::from("invalid sender mailbox address")))?;
    let raw_rcpts = collect_outbound_recipients(
      req.to.as_ref(),
      req
        .header_li
        .iter()
        .map(|hdr| (hdr.name.as_ref(), hdr.val.as_ref())),
    )
    .ok_or_else(|| WorkerErr::EmailDenied(Box::from("invalid recipient address")))?;
    let domain_groups = group_recipients_by_domain(raw_rcpts.iter().map(String::as_str))
      .map_err(|err| WorkerErr::EmailDenied(err.to_string().into()))?;
    let all_rcpts: Vec<String> = domain_groups
      .iter()
      .flat_map(|(_, rcpts)| rcpts.iter().cloned())
      .collect();
    let accepted = u32::try_from(all_rcpts.len())
      .map_err(|_| WorkerErr::EmailDenied(Box::from("too many recipients")))?;

    let domain = self
      .plane
      .domain_by_name(self.tenant_id, &from_domain)
      .await
      .map_err(|err| WorkerErr::Db(err.to_string().into()))?
      .ok_or_else(|| WorkerErr::EmailDenied(Box::from("sender domain not found")))?;
    if !domain.user_send_enabled
      || !matches!(domain.bind_mode, BIND_MODE_SEND_ONLY | BIND_MODE_BOTH)
    {
      return Err(WorkerErr::EmailDenied(Box::from(
        "sender domain send disabled",
      )));
    }
    let check = self
      .plane
      .get_domain_check(self.tenant_id, domain.domain_id)
      .await
      .map_err(|err| WorkerErr::Db(err.to_string().into()))?;
    if !send_gate_ready(check.as_ref()) {
      return Err(WorkerErr::EmailDenied(Box::from(
        "sender domain send gate not ready",
      )));
    }

    let account = self
      .plane
      .account_by_local(self.tenant_id, domain.domain_id, &from_local)
      .await
      .map_err(|err| WorkerErr::Db(err.to_string().into()))?
      .ok_or_else(|| WorkerErr::EmailDenied(Box::from("sender account not found")))?;

    for rcpt in &all_rcpts {
      if self
        .plane
        .is_recipient_suppressed(self.tenant_id, account.account_id, rcpt)
        .await
        .map_err(|err| WorkerErr::Db(err.to_string().into()))?
      {
        return Err(WorkerErr::EmailDenied(Box::from("recipient suppressed")));
      }
    }

    let now_ms = current_ms();
    let rfc_id = format!("<{}.{}@{from_domain}>", ctx.trace_id.max(1), now_ms);
    let (msg, outbox_li) = self
      .plane
      .store_outbound_groups(
        self.tenant_id,
        account.account_id,
        &OutboundMessageInput {
          envelope_from: &req.from,
          envelope_to_li: &all_rcpts,
          rcpt_domain: &domain_groups[0].0,
          raw_eml: &raw_eml,
          rfc_message_id: Some(&rfc_id),
          subject: Some(&req.subject),
          bucket_resource_id: self.bucket_resource_id,
          trace_id: ctx.trace_id,
          hop_depth: next_hop_depth,
          now_ms,
        },
        &domain_groups,
      )
      .await
      .map_err(|err| match err {
        Error::LoopDepthExceeded => WorkerErr::LoopDepthExceeded,
        Error::QuotaExceeded | Error::Suppressed | Error::PermissionDenied => {
          WorkerErr::EmailDenied(err.to_string().into())
        }
        other => WorkerErr::Db(other.to_string().into()),
      })?;

    Ok(OutboundEmailRes {
      message_id: msg.message_id,
      outbox_id: outbox_li[0].outbox_id,
      accepted,
    })
  }

  async fn read_email_raw(
    &self,
    blob: &EmailBlobRef,
    offset: u64,
    len: usize,
  ) -> WorkerResult<Vec<u8>> {
    if len > MAX_READ_CHUNK_BYTE {
      return Err(WorkerErr::BodyTooLarge {
        limit: MAX_READ_CHUNK_BYTE,
      });
    }
    if blob.tenant_id != self.tenant_id {
      return Err(WorkerErr::EmailDenied(Box::from(
        "email blob tenant mismatch",
      )));
    }
    let data = self
      .plane
      .read_referenced_raw(self.tenant_id, blob.account_id, blob.message_id)
      .await
      .map_err(|err| WorkerErr::Db(err.to_string().into()))?;
    let start = usize::try_from(offset)
      .map_err(|_| WorkerErr::EmailDenied(Box::from("offset out of range")))?;
    let end = start
      .checked_add(len)
      .ok_or_else(|| WorkerErr::EmailDenied(Box::from("range overflow")))?;
    if end > data.len() {
      return Err(WorkerErr::EmailDenied(Box::from(
        "range outside raw message",
      )));
    }
    Ok(data[start..end].to_vec())
  }

  async fn create_account(&self, tenant_id: TenantId, address: &str) -> WorkerResult<u64> {
    if tenant_id != self.tenant_id {
      return Err(WorkerErr::EmailDenied(Box::from(
        "email account tenant mismatch",
      )));
    }
    let (local_part, domain_name) = split_mailbox_norm(address)
      .ok_or_else(|| WorkerErr::EmailDenied(Box::from("invalid mailbox address")))?;
    let domain = self
      .plane
      .domain_by_name(tenant_id, &domain_name)
      .await
      .map_err(|err| WorkerErr::Db(err.to_string().into()))?
      .ok_or_else(|| WorkerErr::EmailDenied(Box::from("mailbox domain not found")))?;
    let mut pw_seed = [0u8; 16];
    getrandom::fill(&mut pw_seed).map_err(|_| WorkerErr::Db(Box::from("os entropy failure")))?;
    let account = self
      .plane
      .create_account(&CreateAccountReq {
        tenant_id,
        domain_id: domain.domain_id,
        local_part: &local_part,
        principal_id: None,
        password: &pw_seed,
        storage_quota_byte: DEFAULT_QUOTA_BYTE,
        now_ms: current_ms(),
      })
      .await
      .map_err(|err| WorkerErr::Db(err.to_string().into()))?;
    Ok(account.account_id)
  }
}
