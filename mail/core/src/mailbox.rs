//! Mail accounts, route rules, messages, attachments and outbox tasks.

use anydb_spi_obj::{ObjKey, ObjStore, PutMode};
use anydb_spi_type::TenantId;
use anydb_spi_tenant::{SysScanReq, sys_table_id};

use crate::{
  error::{Error, Result},
  key::{
    account_local_index, account_pk, account_principal_index, attachment_object_key, attachment_pk,
    blob_ref, message_folder_index, message_pk, message_received_index, message_rfc_index,
    outbox_dispatch_index, outbox_pk, raw_object_key, route_rule_pk,
  },
  model::{
    ACTION_MAILBOX, AccountRecord, AttachmentInput, AttachmentRecord, DIRECTION_INBOUND,
    DIRECTION_OUTBOUND, InboundMessageInput, MESSAGE_QUEUED, MESSAGE_STORED, MessageRecord,
    OUTBOX_PENDING, ObjBlobRef, OutboxRecord, RouteRuleRecord, placement_for_size,
  },
  platform::{MailPlane, now_ms as platform_now_ms},
};

/// Request arguments for creating one mail account.
pub struct CreateAccountReq<'a> {
  /// Owning tenant.
  pub tenant_id: TenantId,
  /// Owning domain identifier.
  pub domain_id: u64,
  /// Raw local part before normalization.
  pub local_part: &'a str,
  /// Plaintext password hashed on insert.
  pub password: &'a [u8],
  /// Optional linked login principal.
  pub principal_id: Option<u64>,
  /// Per-account storage quota in bytes; `0` means unlimited.
  pub storage_quota_byte: u64,
  /// Creation timestamp.
  pub now_ms: u64,
}

/// Request arguments for creating one route rule.
pub struct RouteRuleReq<'a> {
  /// Owning tenant.
  pub tenant_id: TenantId,
  /// Owning domain identifier.
  pub domain_id: u64,
  /// Rule priority, lower wins.
  pub priority: u32,
  /// Match kind constant.
  pub match_kind: u8,
  /// Match pattern.
  pub match_pattern: &'a str,
  /// Action constant.
  pub action: u8,
  /// Optional action target text.
  pub action_target: &'a str,
  /// Whether matching stops further rules.
  pub stop_on_match: bool,
}

/// Request arguments for scheduling one outbox task.
pub struct OutboxReq<'a> {
  /// Owning tenant.
  pub tenant_id: TenantId,
  /// Sending domain identifier.
  pub domain_id: u64,
  /// Optional sending account identifier.
  pub account_id: Option<u64>,
  /// Message identifier.
  pub message_id: u64,
  /// Envelope sender.
  pub envelope_from: &'a str,
  /// Destination recipient domain.
  pub rcpt_domain: &'a str,
  /// Destination recipient addresses.
  pub rcpt_to_li: &'a [String],
  /// Raw message object reference.
  pub raw_blob_ref: ObjBlobRef,
  /// Causal trace identifier.
  pub trace_id: u64,
  /// Causal hop depth.
  pub hop_depth: u8,
  /// Creation timestamp.
  pub now_ms: u64,
}

/// Request arguments for storing one outbound submission message.
pub struct OutboundMessageInput<'a> {
  /// Envelope sender.
  pub envelope_from: &'a str,
  /// Destination recipient addresses.
  pub envelope_to_li: &'a [String],
  /// Destination recipient domain.
  pub rcpt_domain: &'a str,
  /// Raw RFC 5322 message bytes.
  pub raw_eml: &'a [u8],
  /// Optional pre-parsed RFC Message-ID.
  pub rfc_message_id: Option<&'a str>,
  /// Optional pre-parsed subject.
  pub subject: Option<&'a str>,
  /// Owning resource bucket id for the raw blob reference.
  pub bucket_resource_id: u64,
  /// Causal trace identifier.
  pub trace_id: u64,
  /// Causal hop depth.
  pub hop_depth: u8,
  /// Creation timestamp.
  pub now_ms: u64,
}

/// Parses one raw RFC 5322 message through the streaming MIME parser.
pub fn parse_mail_raw(raw: &[u8]) -> Result<mime_stream::ParsedMail> {
  let mut parser = mime_stream::MimeParser::new(mime_stream::ParserCfg::default());
  parser
    .feed(raw)
    .map_err(|_| Error::InvalidRow("mime parse failure"))?;
  parser
    .finish()
    .map_err(|_| Error::InvalidRow("mime finish failure"))
}

impl<S: anydb_spi_kv::KvStore + Clone, O: ObjStore> MailPlane<S, O> {
  /// Creates one mail account with an insert-time 49-byte DRS KDF hash.
  pub async fn create_account(&self, req: &CreateAccountReq<'_>) -> Result<AccountRecord> {
    let tenant_id = req.tenant_id;
    let domain_id = req.domain_id;
    let now_ms = req.now_ms;
    let local_norm = req.local_part.trim().to_ascii_lowercase();
    if local_norm.is_empty()
      || local_norm.len() > 64
      || !local_norm.bytes().all(|byte| {
        byte.is_ascii_lowercase()
          || byte.is_ascii_digit()
          || matches!(byte, b'.' | b'_' | b'-' | b'+')
      })
    {
      return Err(Error::InvalidArgument("local part syntax"));
    }
    if self.get_domain(tenant_id, domain_id).await?.is_none() {
      return Err(Error::NotFound);
    }
    let account_id = self.alloc_id(b"mail_account_id").await?;
    let pw_hash = drs_kdf::hash(req.password)?;
    let record = AccountRecord {
      account_id,
      tenant_id: tenant_id.get(),
      domain_id,
      local_part_norm: local_norm.clone(),
      principal_id: req.principal_id,
      pw_hash,
      storage_quota_byte: req.storage_quota_byte,
      storage_used_byte: 0,
      daily_send_limit: 500,
      send_enabled: true,
      recv_enabled: true,
      enabled: true,
      uid_validity: 1,
      next_uid: 1,
      created_ms: now_ms,
      updated_ms: now_ms,
    };
    self.put_account(tenant_id, &record).await?;
    Ok(record)
  }

  /// Replaces one account password with a fresh 49-byte DRS KDF hash.
  pub async fn set_account_password(
    &self,
    tenant_id: TenantId,
    account_id: u64,
    password: &[u8],
    now_ms: u64,
  ) -> Result<AccountRecord> {
    let Some(mut account) = self.get_account(tenant_id, account_id).await? else {
      return Err(Error::NotFound);
    };
    account.pw_hash = drs_kdf::hash(password)?;
    account.updated_ms = now_ms;
    self.put_account(tenant_id, &account).await?;
    Ok(account)
  }

  /// Loads one account row.
  pub async fn get_account(
    &self,
    tenant_id: TenantId,
    account_id: u64,
  ) -> Result<Option<AccountRecord>> {
    let Some(raw) = self
      .account
      .get(&self.store, tenant_id, &account_pk(account_id))
      .await?
    else {
      return Ok(None);
    };
    Ok(Some(
      icode::decode(&raw).map_err(|_| Error::InvalidRow("account decode"))?,
    ))
  }

  async fn put_account(&self, tenant_id: TenantId, record: &AccountRecord) -> Result<()> {
    let mut index_li = vec![anydb_sys_table::IndexEntry {
      id: 1,
      key: account_local_index(record.domain_id, &record.local_part_norm),
    }];
    if let Some(principal_id) = record.principal_id {
      index_li.push(anydb_sys_table::IndexEntry {
        id: 2,
        key: account_principal_index(principal_id),
      });
    }
    let payload = icode::encode(record);
    self
      .account
      .put(
        &self.store,
        anydb_sys_table::PutReq {
          tenant_id,
          primary_key: account_pk(record.account_id),
          payload,
          index_li,
          policy: anydb_sys_table::WritePolicy::Upsert,
        },
      )
      .await?;
    Ok(())
  }

  /// Looks up an account by domain and normalized local part.
  pub async fn account_by_local(
    &self,
    tenant_id: TenantId,
    domain_id: u64,
    local_part_norm: &str,
  ) -> Result<Option<AccountRecord>> {
    let value = account_local_index(domain_id, local_part_norm);
    let Some((_, payload)) = self
      .account
      .get_by_index(&self.store, tenant_id, 1, &value)
      .await?
    else {
      return Ok(None);
    };
    Ok(Some(
      icode::decode(&payload).map_err(|_| Error::InvalidRow("account decode"))?,
    ))
  }

  /// Creates one route rule for a domain.
  pub async fn create_route_rule(&self, req: &RouteRuleReq<'_>) -> Result<RouteRuleRecord> {
    let tenant_id = req.tenant_id;
    let rule_id = self.alloc_id(b"mail_route_rule_id").await?;
    let record = RouteRuleRecord {
      rule_id,
      domain_id: req.domain_id,
      priority: req.priority,
      match_kind: req.match_kind,
      match_pattern: req.match_pattern.to_owned(),
      action: req.action,
      action_target: req.action_target.to_owned(),
      stop_on_match: req.stop_on_match,
      enabled: true,
    };
    let payload = icode::encode(&record);
    self
      .route_rule
      .put(
        &self.store,
        anydb_sys_table::PutReq {
          tenant_id,
          primary_key: route_rule_pk(req.domain_id, req.priority, rule_id),
          payload,
          index_li: Vec::new(),
          policy: anydb_sys_table::WritePolicy::CreateOnly,
        },
      )
      .await?;
    Ok(record)
  }

  /// Lists route rules for one domain in priority order.
  pub async fn route_rules_of(
    &self,
    tenant_id: TenantId,
    domain_id: u64,
  ) -> Result<Vec<RouteRuleRecord>> {
    let mut req = SysScanReq::new(sys_table_id::MAIL_ROUTE_RULE, tenant_id);
    req.limit = 10_000;
    let mut cursor = self.route_rule.scan(self.store.clone(), req).await?;
    let mut out = Vec::new();
    while let Some(row) = cursor.next_row().await? {
      let stored = anydb_sys_table::decode_stored(&row.value)
        .map_err(|_| Error::InvalidRow("route rule value decode"))?;
      let record: RouteRuleRecord =
        icode::decode(&stored.payload).map_err(|_| Error::InvalidRow("route rule decode"))?;
      if record.domain_id == domain_id {
        out.push(record);
      }
    }
    out.sort_by_key(|rule| rule.priority);
    Ok(out)
  }

  /// Stores one inbound message and all attachments in object storage.
  pub async fn store_inbound_message(
    &self,
    tenant_id: TenantId,
    account_id: u64,
    input: &InboundMessageInput<'_>,
    attachment_li: &[AttachmentInput<'_>],
  ) -> Result<MessageRecord> {
    let Some(mut account) = self.get_account(tenant_id, account_id).await? else {
      return Err(Error::NotFound);
    };
    let _parsed = parse_mail_raw(input.raw_eml)?;
    let message_id = self.alloc_id(b"mail_message_id").await?;
    let raw_key_text = raw_object_key(tenant_id.get(), account_id, message_id);
    let raw_key = ObjKey::parse(&raw_key_text)?;
    let _meta = self
      .obj
      .put(&raw_key, input.raw_eml, PutMode::Overwrite)
      .await?;
    let raw_blob_ref = blob_ref(
      input.bucket_resource_id,
      &raw_key_text,
      input.raw_eml,
      placement_for_size(input.raw_eml.len()),
    );
    let attachment_cnt = u16::try_from(attachment_li.len())
      .map_err(|_| Error::InvalidArgument("too many attachments"))?;
    let mut total_size = input.raw_eml.len() as u64;
    for (index, attachment) in attachment_li.iter().enumerate() {
      let part_idx =
        u16::try_from(index).map_err(|_| Error::InvalidArgument("attachment index overflow"))?;
      let key_text = attachment_object_key(tenant_id.get(), account_id, message_id, part_idx);
      let key = ObjKey::parse(&key_text)?;
      let _meta = self
        .obj
        .put(&key, attachment.data, PutMode::Overwrite)
        .await?;
      let blob_ref = blob_ref(
        input.bucket_resource_id,
        &key_text,
        attachment.data,
        placement_for_size(attachment.data.len()),
      );
      let record = AttachmentRecord {
        account_id,
        message_id,
        part_idx,
        file_name: attachment.file_name.to_owned(),
        content_type_code: attachment.content_type_code,
        content_type_raw: attachment.content_type_raw.map(str::to_owned),
        disposition: attachment.disposition,
        size_byte: attachment.data.len() as u64,
        blob_ref,
      };
      let payload = icode::encode(&record);
      self
        .attachment
        .put(
          &self.store,
          anydb_sys_table::PutReq {
            tenant_id,
            primary_key: attachment_pk(account_id, message_id, part_idx),
            payload,
            index_li: Vec::new(),
            policy: anydb_sys_table::WritePolicy::CreateOnly,
          },
        )
        .await?;
      total_size = total_size.saturating_add(attachment.data.len() as u64);
    }
    let new_used = account.storage_used_byte.saturating_add(total_size);
    if account.storage_quota_byte > 0 && new_used > account.storage_quota_byte {
      return Err(Error::QuotaExceeded);
    }
    let record = MessageRecord {
      message_id,
      account_id,
      domain_id: account.domain_id,
      direction: DIRECTION_INBOUND,
      state: MESSAGE_STORED,
      envelope_from: input.envelope_from.to_owned(),
      envelope_to_li: input.envelope_to_li.to_vec(),
      rfc_message_id: input.rfc_message_id.to_owned(),
      subject: input.subject.to_owned(),
      snippet: input.snippet.to_owned(),
      auth_result_mask: input.auth_result_mask,
      raw_blob_ref,
      total_size_byte: total_size,
      attachment_cnt,
      folder_id: 0,
      uid_validity: account.uid_validity,
      mailbox_uid: account.next_uid,
      flag_mask: 0,
      mod_seq: 1,
      created_ms: input.now_ms,
    };
    let payload = icode::encode(&record);
    self
      .message
      .put(
        &self.store,
        anydb_sys_table::PutReq {
          tenant_id,
          primary_key: message_pk(account_id, message_id),
          payload,
          index_li: vec![
            anydb_sys_table::IndexEntry {
              id: 1,
              key: message_received_index(account_id, input.now_ms),
            },
            anydb_sys_table::IndexEntry {
              id: 2,
              key: message_folder_index(account_id, 0, account.next_uid),
            },
            anydb_sys_table::IndexEntry {
              id: 3,
              key: message_rfc_index(
                account.domain_id,
                ihash::hash64(input.rfc_message_id.as_bytes()),
              ),
            },
          ],
          policy: anydb_sys_table::WritePolicy::CreateOnly,
        },
      )
      .await?;
    account.storage_used_byte = new_used;
    account.next_uid = account.next_uid.saturating_add(1);
    account.updated_ms = input.now_ms;
    self.put_account(tenant_id, &account).await?;
    Ok(record)
  }

  /// Loads one message row.
  pub async fn get_message(
    &self,
    tenant_id: TenantId,
    account_id: u64,
    message_id: u64,
  ) -> Result<Option<MessageRecord>> {
    let Some(raw) = self
      .message
      .get(&self.store, tenant_id, &message_pk(account_id, message_id))
      .await?
    else {
      return Ok(None);
    };
    Ok(Some(
      icode::decode(&raw).map_err(|_| Error::InvalidRow("message decode"))?,
    ))
  }

  /// Deletes one message row plus attachment rows and releases account quota.
  pub async fn delete_message(
    &self,
    tenant_id: TenantId,
    account_id: u64,
    message_id: u64,
  ) -> Result<bool> {
    let Some(record) = self.get_message(tenant_id, account_id, message_id).await? else {
      return Ok(false);
    };
    let mut req = SysScanReq::new(sys_table_id::MAIL_ATTACHMENT, tenant_id);
    req.limit = 10_000;
    let mut cursor = self.attachment.scan(self.store.clone(), req).await?;
    let mut part_li = Vec::new();
    while let Some(row) = cursor.next_row().await? {
      let stored = anydb_sys_table::decode_stored(&row.value)
        .map_err(|_| Error::InvalidRow("attachment value decode"))?;
      let attachment: AttachmentRecord =
        icode::decode(&stored.payload).map_err(|_| Error::InvalidRow("attachment decode"))?;
      if attachment.account_id == account_id && attachment.message_id == message_id {
        part_li.push(attachment.part_idx);
      }
    }
    for part_idx in part_li {
      self
        .attachment
        .delete(
          &self.store,
          tenant_id,
          &attachment_pk(account_id, message_id, part_idx),
        )
        .await?;
    }
    let removed = self
      .message
      .delete(&self.store, tenant_id, &message_pk(account_id, message_id))
      .await?;
    if removed && let Some(mut account) = self.get_account(tenant_id, account_id).await? {
      account.storage_used_byte = account
        .storage_used_byte
        .saturating_sub(record.total_size_byte);
      account.updated_ms = platform_now_ms();
      self.put_account(tenant_id, &account).await?;
    }
    Ok(removed)
  }

  /// Loads one attachment row.
  pub async fn get_attachment(
    &self,
    tenant_id: TenantId,
    account_id: u64,
    message_id: u64,
    part_idx: u16,
  ) -> Result<Option<AttachmentRecord>> {
    let Some(raw) = self
      .attachment
      .get(
        &self.store,
        tenant_id,
        &attachment_pk(account_id, message_id, part_idx),
      )
      .await?
    else {
      return Ok(None);
    };
    Ok(Some(
      icode::decode(&raw).map_err(|_| Error::InvalidRow("attachment decode"))?,
    ))
  }

  /// Reads the original `.eml` bytes back from object storage.
  pub async fn read_message_raw(
    &self,
    tenant_id: TenantId,
    account_id: u64,
    message_id: u64,
  ) -> Result<Vec<u8>> {
    let Some(record) = self.get_message(tenant_id, account_id, message_id).await? else {
      return Err(Error::NotFound);
    };
    let key_text = raw_object_key(tenant_id.get(), account_id, message_id);
    let key = ObjKey::parse(&key_text)?;
    let data = self.obj.get(&key).await?;
    if ihash::hash256(&data) != record.raw_blob_ref.content_hash {
      return Err(Error::InvalidRow("raw message content hash mismatch"));
    }
    Ok(data)
  }

  /// Reads one attachment payload back from object storage.
  pub async fn read_attachment(
    &self,
    tenant_id: TenantId,
    account_id: u64,
    message_id: u64,
    part_idx: u16,
  ) -> Result<Vec<u8>> {
    let Some(record) = self
      .get_attachment(tenant_id, account_id, message_id, part_idx)
      .await?
    else {
      return Err(Error::NotFound);
    };
    let key_text = attachment_object_key(tenant_id.get(), account_id, message_id, part_idx);
    let key = ObjKey::parse(&key_text)?;
    let data = self.obj.get(&key).await?;
    if ihash::hash256(&data) != record.blob_ref.content_hash {
      return Err(Error::InvalidRow("attachment content hash mismatch"));
    }
    Ok(data)
  }

  /// Stores one outbound message body and schedules its first outbox task.
  pub async fn store_outbound_message(
    &self,
    tenant_id: TenantId,
    account_id: u64,
    req: &OutboundMessageInput<'_>,
  ) -> Result<(MessageRecord, OutboxRecord)> {
    let Some(mut account) = self.get_account(tenant_id, account_id).await? else {
      return Err(Error::NotFound);
    };
    let parsed = parse_mail_raw(req.raw_eml)?;
    let message_id = self.alloc_id(b"mail_message_id").await?;
    let raw_key_text = raw_object_key(tenant_id.get(), account_id, message_id);
    let raw_key = ObjKey::parse(&raw_key_text)?;
    let _meta = self
      .obj
      .put(&raw_key, req.raw_eml, PutMode::Overwrite)
      .await?;
    let raw_blob_ref = blob_ref(
      req.bucket_resource_id,
      &raw_key_text,
      req.raw_eml,
      placement_for_size(req.raw_eml.len()),
    );
    let total_size = req.raw_eml.len() as u64;
    let new_used = account.storage_used_byte.saturating_add(total_size);
    if account.storage_quota_byte > 0 && new_used > account.storage_quota_byte {
      return Err(Error::QuotaExceeded);
    }
    let subject = req
      .subject
      .map(str::to_owned)
      .or_else(|| parsed.subject.clone())
      .unwrap_or_default();
    let rfc_message_id = req
      .rfc_message_id
      .map(str::to_owned)
      .or_else(|| parsed.message_id.clone())
      .unwrap_or_default();
    let record = MessageRecord {
      message_id,
      account_id,
      domain_id: account.domain_id,
      direction: DIRECTION_OUTBOUND,
      state: MESSAGE_QUEUED,
      envelope_from: req.envelope_from.to_owned(),
      envelope_to_li: req.envelope_to_li.to_vec(),
      rfc_message_id: rfc_message_id.clone(),
      subject,
      snippet: parsed.snippet.clone(),
      auth_result_mask: 0,
      raw_blob_ref,
      total_size_byte: total_size,
      attachment_cnt: 0,
      folder_id: 0,
      uid_validity: account.uid_validity,
      mailbox_uid: account.next_uid,
      flag_mask: 0,
      mod_seq: 1,
      created_ms: req.now_ms,
    };
    let payload = icode::encode(&record);
    self
      .message
      .put(
        &self.store,
        anydb_sys_table::PutReq {
          tenant_id,
          primary_key: message_pk(account_id, message_id),
          payload,
          index_li: vec![
            anydb_sys_table::IndexEntry {
              id: 1,
              key: message_received_index(account_id, req.now_ms),
            },
            anydb_sys_table::IndexEntry {
              id: 2,
              key: message_folder_index(account_id, 0, account.next_uid),
            },
            anydb_sys_table::IndexEntry {
              id: 3,
              key: message_rfc_index(account.domain_id, ihash::hash64(rfc_message_id.as_bytes())),
            },
          ],
          policy: anydb_sys_table::WritePolicy::CreateOnly,
        },
      )
      .await?;
    account.storage_used_byte = new_used;
    account.next_uid = account.next_uid.saturating_add(1);
    account.updated_ms = req.now_ms;
    self.put_account(tenant_id, &account).await?;
    let outbox = self
      .create_outbox(&OutboxReq {
        tenant_id,
        domain_id: account.domain_id,
        account_id: Some(account_id),
        message_id,
        envelope_from: req.envelope_from,
        rcpt_domain: req.rcpt_domain,
        rcpt_to_li: req.envelope_to_li,
        raw_blob_ref,
        trace_id: req.trace_id,
        hop_depth: req.hop_depth,
        now_ms: req.now_ms,
      })
      .await?;
    Ok((record, outbox))
  }

  /// Creates one scheduled outbox delivery task.
  pub async fn create_outbox(&self, req: &OutboxReq<'_>) -> Result<OutboxRecord> {
    let tenant_id = req.tenant_id;
    let outbox_id = self.alloc_id(b"mail_outbox_id").await?;
    let record = OutboxRecord {
      outbox_id,
      shard_bucket: (outbox_id % 64) as u16,
      domain_id: req.domain_id,
      account_id: req.account_id,
      message_id: req.message_id,
      envelope_from: req.envelope_from.to_owned(),
      rcpt_domain: req.rcpt_domain.to_owned(),
      rcpt_to_li: req.rcpt_to_li.to_vec(),
      raw_blob_ref: req.raw_blob_ref,
      state: OUTBOX_PENDING,
      attempt_cnt: 0,
      next_attempt_ms: req.now_ms,
      lease_owner_host_id: 0,
      lease_until_ms: 0,
      last_host_id: None,
      last_src_v4: None,
      last_src_v6: None,
      last_mx_host: String::new(),
      last_smtp_code: None,
      last_err_code: 0,
      trace_id: req.trace_id,
      hop_depth: req.hop_depth,
      created_ms: req.now_ms,
      updated_ms: req.now_ms,
    };
    let payload = icode::encode(&record);
    self
      .outbox
      .put(
        &self.store,
        anydb_sys_table::PutReq {
          tenant_id,
          primary_key: outbox_pk(outbox_id),
          payload,
          index_li: vec![anydb_sys_table::IndexEntry {
            id: 1,
            key: outbox_dispatch_index(record.shard_bucket, record.next_attempt_ms),
          }],
          policy: anydb_sys_table::WritePolicy::CreateOnly,
        },
      )
      .await?;
    Ok(record)
  }

  /// Inserts or replaces one outbox row and refreshes its dispatch index.
  pub async fn put_outbox(&self, tenant_id: TenantId, record: &OutboxRecord) -> Result<()> {
    let payload = icode::encode(record);
    self
      .outbox
      .put(
        &self.store,
        anydb_sys_table::PutReq {
          tenant_id,
          primary_key: outbox_pk(record.outbox_id),
          payload,
          index_li: vec![anydb_sys_table::IndexEntry {
            id: 1,
            key: outbox_dispatch_index(record.shard_bucket, record.next_attempt_ms),
          }],
          policy: anydb_sys_table::WritePolicy::Upsert,
        },
      )
      .await?;
    Ok(())
  }

  /// Loads one outbox row.
  pub async fn get_outbox(
    &self,
    tenant_id: TenantId,
    outbox_id: u64,
  ) -> Result<Option<OutboxRecord>> {
    let Some(raw) = self
      .outbox
      .get(&self.store, tenant_id, &outbox_pk(outbox_id))
      .await?
    else {
      return Ok(None);
    };
    Ok(Some(
      icode::decode(&raw).map_err(|_| Error::InvalidRow("outbox decode"))?,
    ))
  }

  /// Creates a minimal mailbox route action for a domain.
  pub async fn add_mailbox_route(
    &self,
    tenant_id: TenantId,
    domain_id: u64,
    priority: u32,
    pattern: &str,
    account_id: u64,
  ) -> Result<RouteRuleRecord> {
    self
      .create_route_rule(&RouteRuleReq {
        tenant_id,
        domain_id,
        priority,
        match_kind: 0,
        match_pattern: pattern,
        action: ACTION_MAILBOX,
        action_target: &account_id.to_string(),
        stop_on_match: true,
      })
      .await
  }
}
