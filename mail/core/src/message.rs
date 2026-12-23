//! Mail message storage, MIME parsing, attachment handling and outbound submission.

use anydb_spi_kv::KvStore;
use anydb_spi_obj::{ObjKey, ObjStore, PutCond};
use anydb_spi_rel::{RelRow, RelStaticTable, RelTxn, ShardKey};
use anydb_spi_type::TenantId;

use crate::{
  error::{Error, Result},
  key::{attachment_object_key, blob_ref, raw_object_key},
  mailbox::OutboxReq,
  model::{
    AttachmentInput, AttachmentRecord, AttachmentRecordKey, DIRECTION_INBOUND,
    DIRECTION_OUTBOUND, InboundMessageInput, MESSAGE_QUEUED, MESSAGE_STORED, MessageRecord,
    MessageRecordKey, OutboxRecord, placement_for_size,
  },
  platform::{MailPlane, current_ms},
};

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

impl<S: KvStore + Clone, O: ObjStore> MailPlane<S, O> {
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
    let message_id = self.alloc_id("mail_message_id").await?;
    let raw_key_text = raw_object_key(tenant_id.get(), account_id, message_id);
    let raw_key = ObjKey::parse(&raw_key_text)?;
    let _meta = self
      .obj
      .put(&raw_key, input.raw_eml, PutCond::overwrite())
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
    let mut attachment_rows = Vec::with_capacity(attachment_li.len());
    for (index, attachment) in attachment_li.iter().enumerate() {
      let part_idx =
        u16::try_from(index).map_err(|_| Error::InvalidArgument("attachment index overflow"))?;
      let key_text = attachment_object_key(tenant_id.get(), account_id, message_id, part_idx);
      let key = ObjKey::parse(&key_text)?;
      let _meta = self
        .obj
        .put(&key, attachment.data, PutCond::overwrite())
        .await?;
      let b_ref = blob_ref(
        input.bucket_resource_id,
        &key_text,
        attachment.data,
        placement_for_size(attachment.data.len()),
      );
      attachment_rows.push(AttachmentRecord {
        account_id,
        message_id,
        part_idx,
        tenant_id: tenant_id.get(),
        file_name: attachment.file_name.to_owned(),
        content_type_code: attachment.content_type_code,
        content_type_raw: attachment.content_type_raw.map(str::to_owned),
        disposition: attachment.disposition,
        size_byte: attachment.data.len() as u64,
        blob_raw: icode::encode(&b_ref),
      });
      total_size = total_size.saturating_add(attachment.data.len() as u64);
    }

    let new_used = account.storage_used_byte.saturating_add(total_size);
    if account.storage_quota_byte > 0 && new_used > account.storage_quota_byte {
      return Err(Error::QuotaExceeded);
    }

    let record = MessageRecord {
      message_id,
      account_id,
      tenant_id: tenant_id.get(),
      domain_id: account.domain_id,
      direction: DIRECTION_INBOUND,
      state: MESSAGE_STORED,
      envelope_from: input.envelope_from.to_owned(),
      envelope_to_raw: icode::encode(&input.envelope_to_li.to_vec()),
      rfc_message_id: input.rfc_message_id.to_owned(),
      subject: input.subject.to_owned(),
      snippet: input.snippet.to_owned(),
      auth_result_mask: input.auth_result_mask,
      raw_blob_raw: icode::encode(&raw_blob_ref),
      total_size_byte: total_size,
      attachment_cnt,
      folder_id: 0,
      uid_validity: account.uid_validity,
      mailbox_uid: account.next_uid,
      flag_mask: 0,
      mod_seq: 1,
      created_ms: input.now_ms,
    };

    let mut txn = self.begin_for(tenant_id, MessageRecord::TABLE).await?;
    for row in &attachment_rows {
      AttachmentRecord::put(&mut txn, row).await?;
    }
    MessageRecord::put(&mut txn, &record).await?;
    txn.commit().await?;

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
    let txn = self.begin_for(tenant_id, MessageRecord::TABLE).await?;
    let key = MessageRecordKey {
      tenant_id: tenant_id.get(),
      account_id,
      message_id,
    };
    Ok(MessageRecord::get(&txn, &key).await?)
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
    let shard = ShardKey::from_u64(tenant_id.get());
    let mut txn = self.begin_for(tenant_id, MessageRecord::TABLE).await?;
    for attachment in self.scan_shard_rows::<AttachmentRecord>(&txn, &shard).await? {
      if attachment.account_id == account_id && attachment.message_id == message_id {
        AttachmentRecord::remove(
          &mut txn,
          &AttachmentRecordKey {
            tenant_id: tenant_id.get(),
            account_id,
            message_id,
            part_idx: attachment.part_idx,
          },
        )
        .await?;
      }
    }
    let removed = if let Some(_found) = MessageRecord::get(
      &txn,
      &MessageRecordKey {
        tenant_id: tenant_id.get(),
        account_id,
        message_id,
      },
    )
    .await?
    {
      MessageRecord::remove(
        &mut txn,
        &MessageRecordKey {
          tenant_id: tenant_id.get(),
          account_id,
          message_id,
        },
      )
      .await?;
      true
    } else {
      false
    };
    txn.commit().await?;

    if removed && let Some(mut account) = self.get_account(tenant_id, account_id).await? {
      account.storage_used_byte = account
        .storage_used_byte
        .saturating_sub(record.total_size_byte);
      account.updated_ms = current_ms();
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
    let txn = self.begin_for(tenant_id, AttachmentRecord::TABLE).await?;
    let key = AttachmentRecordKey {
      tenant_id: tenant_id.get(),
      account_id,
      message_id,
      part_idx,
    };
    Ok(AttachmentRecord::get(&txn, &key).await?)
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
    let blob_ref = record.raw_blob_ref()?;
    let key_text = raw_object_key(tenant_id.get(), account_id, message_id);
    let key = ObjKey::parse(&key_text)?;
    let data = self.obj.get(&key).await?;
    if ihash::hash256(&data) != blob_ref.content_hash {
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
    let b_ref = record.blob_ref()?;
    let key_text = attachment_object_key(tenant_id.get(), account_id, message_id, part_idx);
    let key = ObjKey::parse(&key_text)?;
    let data = self.obj.get(&key).await?;
    if ihash::hash256(&data) != b_ref.content_hash {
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
    let message_id = self.alloc_id("mail_message_id").await?;
    let raw_key_text = raw_object_key(tenant_id.get(), account_id, message_id);
    let raw_key = ObjKey::parse(&raw_key_text)?;
    let _meta = self
      .obj
      .put(&raw_key, req.raw_eml, PutCond::overwrite())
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
      tenant_id: tenant_id.get(),
      domain_id: account.domain_id,
      direction: DIRECTION_OUTBOUND,
      state: MESSAGE_QUEUED,
      envelope_from: req.envelope_from.to_owned(),
      envelope_to_raw: icode::encode(&req.envelope_to_li.to_vec()),
      rfc_message_id,
      subject,
      snippet: parsed.snippet.clone(),
      auth_result_mask: 0,
      raw_blob_raw: icode::encode(&raw_blob_ref),
      total_size_byte: total_size,
      attachment_cnt: 0,
      folder_id: 0,
      uid_validity: account.uid_validity,
      mailbox_uid: account.next_uid,
      flag_mask: 0,
      mod_seq: 1,
      created_ms: req.now_ms,
    };

    let mut txn = self.begin_for(tenant_id, MessageRecord::TABLE).await?;
    MessageRecord::put(&mut txn, &record).await?;
    txn.commit().await?;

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

    account.storage_used_byte = new_used;
    account.next_uid = account.next_uid.saturating_add(1);
    account.updated_ms = req.now_ms;
    self.put_account(tenant_id, &account).await?;
    Ok((record, outbox))
  }
}
