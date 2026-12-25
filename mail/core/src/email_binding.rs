//! In-process Email Workers binding backed by [`MailPlane`].

use anydb_spi_kv::KvStore;
use anydb_spi_obj::ObjStore;
use anydb_spi_tenant::TriggerCtx;
use anydb_spi_type::TenantId;
use anydb_spi_worker::{
  EmailBinding, EmailBlobRef, OutboundEmailReq, OutboundEmailRes, WorkerErr, WorkerResult,
};

use crate::{
  Error, MAX_MAIL_HOP_DEPTH, MailPlane, OutboundMessageInput, domain::normalize_domain,
  mailbox::CreateAccountReq, platform::current_ms,
};

const MAX_READ_CHUNK_BYTE: usize = 4 * 1024 * 1024;
const DEFAULT_QUOTA_BYTE: u64 = 1024 * 1024 * 1024;

fn split_mailbox(raw: &str) -> WorkerResult<(String, String)> {
  let trimmed = raw
    .trim()
    .trim_start_matches('<')
    .trim_end_matches('>')
    .trim();
  let Some((local, domain)) = trimmed.rsplit_once('@') else {
    return Err(WorkerErr::EmailDenied(Box::from("invalid mailbox address")));
  };
  let local = local.trim().to_ascii_lowercase();
  let domain = normalize_domain(domain)
    .map_err(|_| WorkerErr::EmailDenied(Box::from("invalid mailbox domain")))?;
  if local.is_empty() {
    return Err(WorkerErr::EmailDenied(Box::from("empty local part")));
  }
  Ok((local, domain))
}

fn build_raw_rfc5322(req: &OutboundEmailReq) -> Vec<u8> {
  let mut out = Vec::with_capacity(256 + req.body.len());
  out.extend_from_slice(format!("From: {}\r\n", req.from).as_bytes());
  out.extend_from_slice(format!("To: {}\r\n", req.to).as_bytes());
  out.extend_from_slice(format!("Subject: {}\r\n", req.subject).as_bytes());
  for hdr in &req.header_li {
    out.extend_from_slice(format!("{}: {}\r\n", hdr.name, hdr.val).as_bytes());
  }
  out.extend_from_slice(b"\r\n");
  out.extend_from_slice(&req.body);
  out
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
    let (from_local, from_domain) = split_mailbox(&req.from)?;
    let domain = self
      .plane
      .domain_by_name(self.tenant_id, &from_domain)
      .await
      .map_err(|err| WorkerErr::Db(err.to_string().into()))?
      .ok_or_else(|| WorkerErr::EmailDenied(Box::from("sender domain not found")))?;

    let now_ms = current_ms();
    let account = match self
      .plane
      .account_by_local(self.tenant_id, domain.domain_id, &from_local)
      .await
      .map_err(|err| WorkerErr::Db(err.to_string().into()))?
    {
      Some(found) => found,
      None => {
        let mut pw_seed = [0u8; 16];
        getrandom::fill(&mut pw_seed)
          .map_err(|_| WorkerErr::Db(Box::from("os entropy failure")))?;
        self
          .plane
          .create_account(&CreateAccountReq {
            tenant_id: self.tenant_id,
            domain_id: domain.domain_id,
            local_part: &from_local,
            password: &pw_seed,
            principal_id: None,
            storage_quota_byte: DEFAULT_QUOTA_BYTE,
            now_ms,
          })
          .await
          .map_err(|err| WorkerErr::Db(err.to_string().into()))?
      }
    };

    let rcpt_li: Vec<String> = req
      .to
      .split(',')
      .map(str::trim)
      .filter(|addr| !addr.is_empty())
      .map(str::to_owned)
      .collect();
    if rcpt_li.is_empty() {
      return Err(WorkerErr::EmailDenied(Box::from(
        "outbound email has no recipients",
      )));
    }
    let accepted = u32::try_from(rcpt_li.len())
      .map_err(|_| WorkerErr::EmailDenied(Box::from("too many recipients")))?;
    let (_, rcpt_domain) = split_mailbox(&rcpt_li[0])?;
    let raw_eml = build_raw_rfc5322(&req);
    let rfc_id = format!("<{}.{}@{from_domain}>", ctx.trace_id.max(1), now_ms);
    let (msg, outbox) = self
      .plane
      .store_outbound_message(
        self.tenant_id,
        account.account_id,
        &OutboundMessageInput {
          envelope_from: &req.from,
          envelope_to_li: &rcpt_li,
          rcpt_domain: &rcpt_domain,
          raw_eml: &raw_eml,
          rfc_message_id: Some(&rfc_id),
          subject: Some(&req.subject),
          bucket_resource_id: self.bucket_resource_id,
          trace_id: ctx.trace_id,
          hop_depth: next_hop_depth,
          now_ms,
        },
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
      outbox_id: outbox.outbox_id,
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
    let (local_part, domain_name) = split_mailbox(address)?;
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
