//! Mail message storage, MIME parsing, attachment handling and outbound submission.

use std::result::Result as StdResult;

use anydb_spi_kv::{KvErr, KvStore, WriteCond};
use anydb_spi_obj::{ObjKey, ObjStore, PutCond};
use anydb_spi_rel::{
  RelErr, RelKey, RelRow, RelScan, RelStaticTable, RelTxn, RowBatch, RowRange, ShardKey,
  decode_static_row_with,
};
use anydb_spi_type::{RowScratch, TenantId};

use crate::{
  error::{Error, Result},
  key::{attachment_object_key, blob_ref, forward_object_key, raw_object_key, worker_object_key},
  mailbox::OutboxReq,
  model::{
    AccountRecord, AccountRecordKey, AttachmentInput, AttachmentRecord, AttachmentRecordKey,
    DIRECTION_INBOUND, DIRECTION_OUTBOUND, InboundMessageInput, MAX_MAIL_HOP_DEPTH, MESSAGE_QUEUED,
    MESSAGE_STORED, MailDomainRecord, MailDomainRecordKey, MessageRecord, MessageRecordKey,
    OutboxRecord, QUOTA_SCOPE_ACCOUNT, QUOTA_SCOPE_DOMAIN, placement_for_size,
  },
  platform::{MailPlane, RelTxnRawWriter, current_ms},
  quota::{QuotaBumpReq, check_and_bump_quota_in_txn},
  reclaim::{
    ActivePublishGuard, MailObjReclaimEntry, RECLAIM_BODY_MAILBOX, RECLAIM_KIND_PENDING_DELETE,
    RECLAIM_KIND_PENDING_PUBLISH, reclaim_key,
  },
};

const TXN_RETRY_LIMIT: usize = 8;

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
  /// Stores one inbound message, attachments, account quota/UID update, and caller raw writes
  /// inside a single `KvRelTxn`.
  pub async fn store_inbound_message_with<F, E>(
    &self,
    tenant_id: TenantId,
    account_id: u64,
    input: &InboundMessageInput<'_>,
    attachment_li: &[AttachmentInput<'_>],
    mut stage: F,
  ) -> StdResult<MessageRecord, E>
  where
    F: FnMut(&mut RelTxnRawWriter<'_, S>, &MessageRecord) -> StdResult<(), E>,
    E: From<Error>,
  {
    let Some(initial_account) = self.get_account(tenant_id, account_id).await? else {
      return Err(Error::NotFound.into());
    };
    let _parsed = parse_mail_raw(input.raw_eml)?;
    let attachment_cnt = u16::try_from(attachment_li.len())
      .map_err(|_| Error::InvalidArgument("too many attachments"))?;
    let mut total_size = input.raw_eml.len() as u64;
    for attachment in attachment_li {
      total_size = total_size
        .checked_add(attachment.data.len() as u64)
        .ok_or(Error::QuotaExceeded)?;
    }
    let preflight_used = initial_account
      .storage_used_byte
      .checked_add(total_size)
      .ok_or(Error::QuotaExceeded)?;
    if initial_account.storage_quota_byte > 0 && preflight_used > initial_account.storage_quota_byte
    {
      return Err(Error::QuotaExceeded.into());
    }

    let message_id = self.alloc_id("mail_message_id").await?;
    let _publish_guard = ActivePublishGuard::enter(&self.active_publish_set, message_id);
    self
      .put_reclaim_entry(&MailObjReclaimEntry {
        kind: RECLAIM_KIND_PENDING_PUBLISH,
        body_kind: RECLAIM_BODY_MAILBOX,
        tenant_id: tenant_id.get(),
        account_id,
        message_id,
        attachment_cnt,
        part_idx_li: Vec::new(),
        raw_pending: true,
        created_ms: input.now_ms,
      })
      .await?;

    let raw_key_text = raw_object_key(tenant_id.get(), account_id, message_id);
    let raw_key = ObjKey::parse(&raw_key_text).map_err(Error::from)?;
    let _meta = self
      .obj
      .put(&raw_key, input.raw_eml, PutCond::overwrite())
      .await
      .map_err(Error::from)?;
    let raw_blob_ref = blob_ref(
      input.bucket_resource_id,
      &raw_key_text,
      input.raw_eml,
      placement_for_size(input.raw_eml.len()),
    );
    let mut attachment_rows = Vec::with_capacity(attachment_li.len());
    for (index, attachment) in attachment_li.iter().enumerate() {
      let part_idx =
        u16::try_from(index).map_err(|_| Error::InvalidArgument("attachment index overflow"))?;
      let key_text = attachment_object_key(tenant_id.get(), account_id, message_id, part_idx);
      let key = ObjKey::parse(&key_text).map_err(Error::from)?;
      let _meta = self
        .obj
        .put(&key, attachment.data, PutCond::overwrite())
        .await
        .map_err(Error::from)?;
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
    }

    let envelope_to_raw = icode::encode(&input.envelope_to_li.to_vec());
    let raw_blob_raw = icode::encode(&raw_blob_ref);
    let acct_key = AccountRecordKey {
      tenant_id: tenant_id.get(),
      account_id,
    };

    for attempt in 0..TXN_RETRY_LIMIT {
      let mut txn = self.begin_for(tenant_id, MessageRecord::TABLE).await?;
      let Some(mut account) = AccountRecord::get(&txn, &acct_key)
        .await
        .map_err(Error::from)?
      else {
        let _ = txn.rollback().await;
        return Err(Error::NotFound.into());
      };
      let Some(new_used) = account.storage_used_byte.checked_add(total_size) else {
        let _ = txn.rollback().await;
        return Err(Error::QuotaExceeded.into());
      };
      if account.storage_quota_byte > 0 && new_used > account.storage_quota_byte {
        let _ = txn.rollback().await;
        return Err(Error::QuotaExceeded.into());
      }

      let record = MessageRecord {
        message_id,
        account_id,
        tenant_id: tenant_id.get(),
        domain_id: account.domain_id,
        direction: DIRECTION_INBOUND,
        state: MESSAGE_STORED,
        envelope_from: input.envelope_from.to_owned(),
        envelope_to_raw: envelope_to_raw.clone(),
        rfc_message_id: input.rfc_message_id.to_owned(),
        subject: input.subject.to_owned(),
        snippet: input.snippet.to_owned(),
        auth_result_mask: input.auth_result_mask,
        raw_blob_raw: raw_blob_raw.clone(),
        total_size_byte: total_size,
        attachment_cnt,
        folder_id: 0,
        uid_validity: account.uid_validity,
        mailbox_uid: account.next_uid,
        flag_mask: 0,
        mod_seq: 1,
        created_ms: input.now_ms,
      };
      account.storage_used_byte = new_used;
      account.next_uid = account.next_uid.saturating_add(1);
      account.updated_ms = input.now_ms;

      for row in &attachment_rows {
        AttachmentRecord::put(&mut txn, row)
          .await
          .map_err(Error::from)?;
      }
      MessageRecord::put(&mut txn, &record)
        .await
        .map_err(Error::from)?;
      AccountRecord::put(&mut txn, &account)
        .await
        .map_err(Error::from)?;
      let mut writer = RelTxnRawWriter::new(&mut txn);
      if let Err(err) = stage(&mut writer, &record) {
        let _ = txn.rollback().await;
        return Err(err);
      }

      match txn.commit().await {
        Ok(_) => {
          let _ = self
            .delete_reclaim_entry(tenant_id, account_id, message_id)
            .await;
          return Ok(record);
        }
        Err(RelErr::Kv(kv)) if matches!(*kv, KvErr::Conflict) && attempt + 1 < TXN_RETRY_LIMIT => {
          continue;
        }
        Err(err) => return Err(Error::from(err).into()),
      }
    }
    Err(Error::Conflict.into())
  }

  /// Stores one inbound message and all attachments in object storage.
  pub async fn store_inbound_message(
    &self,
    tenant_id: TenantId,
    account_id: u64,
    input: &InboundMessageInput<'_>,
    attachment_li: &[AttachmentInput<'_>],
  ) -> Result<MessageRecord> {
    self
      .store_inbound_message_with(tenant_id, account_id, input, attachment_li, |_, _| {
        Ok::<(), Error>(())
      })
      .await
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

  /// Deletes one message row plus its attachment rows and releases account quota atomically.
  pub async fn delete_message(
    &self,
    tenant_id: TenantId,
    account_id: u64,
    message_id: u64,
  ) -> Result<bool> {
    let shard = ShardKey::from_u64(tenant_id.get());
    let start_handle = AttachmentRecordKey {
      tenant_id: tenant_id.get(),
      account_id,
      message_id,
      part_idx: 0,
    }
    .to_handle()
    .into_vec();
    let end_handle = if let Some(next_msg) = message_id.checked_add(1) {
      AttachmentRecordKey {
        tenant_id: tenant_id.get(),
        account_id,
        message_id: next_msg,
        part_idx: 0,
      }
      .to_handle()
      .into_vec()
    } else if let Some(next_acct) = account_id.checked_add(1) {
      AttachmentRecordKey {
        tenant_id: tenant_id.get(),
        account_id: next_acct,
        message_id: 0,
        part_idx: 0,
      }
      .to_handle()
      .into_vec()
    } else {
      Vec::new()
    };

    let msg_key = MessageRecordKey {
      tenant_id: tenant_id.get(),
      account_id,
      message_id,
    };
    let acct_key = AccountRecordKey {
      tenant_id: tenant_id.get(),
      account_id,
    };

    for attempt in 0..TXN_RETRY_LIMIT {
      let mut txn = self.begin_for(tenant_id, MessageRecord::TABLE).await?;
      let Some(record) = MessageRecord::get(&txn, &msg_key).await? else {
        txn.rollback().await?;
        return Ok(false);
      };

      let range = RowRange::forward(
        shard.clone(),
        start_handle.clone(),
        end_handle.clone(),
        usize::MAX,
      );
      let mut scan = txn.scan(AttachmentRecord::TABLE, &range).await?;
      let mut batch = RowBatch::new();
      let mut scratch = RowScratch::new();
      let mut part_li = Vec::new();
      while scan.next_batch(&mut batch, 256).await? > 0 {
        for raw in batch.iter() {
          scratch.clear();
          let attachment = decode_static_row_with::<AttachmentRecord>(raw.val, &mut scratch)?;
          if attachment.account_id == account_id && attachment.message_id == message_id {
            part_li.push(attachment.part_idx);
          }
        }
      }
      drop(scan);

      for &part_idx in &part_li {
        AttachmentRecord::remove(
          &mut txn,
          &AttachmentRecordKey {
            tenant_id: tenant_id.get(),
            account_id,
            message_id,
            part_idx,
          },
        )
        .await?;
      }
      MessageRecord::remove(&mut txn, &msg_key).await?;

      let pending_delete = MailObjReclaimEntry {
        kind: RECLAIM_KIND_PENDING_DELETE,
        body_kind: RECLAIM_BODY_MAILBOX,
        tenant_id: tenant_id.get(),
        account_id,
        message_id,
        attachment_cnt: record.attachment_cnt,
        part_idx_li: part_li,
        raw_pending: true,
        created_ms: record.created_ms,
      };
      txn.put_raw_cond(
        reclaim_key(tenant_id, account_id, message_id),
        icode::encode(&pending_delete),
        WriteCond::None,
      )?;

      if let Some(mut account) = AccountRecord::get(&txn, &acct_key).await? {
        account.storage_used_byte = account
          .storage_used_byte
          .saturating_sub(record.total_size_byte);
        account.updated_ms = current_ms();
        AccountRecord::put(&mut txn, &account).await?;
      }

      match txn.commit().await {
        Ok(_) => return Ok(true),
        Err(RelErr::Kv(kv)) if matches!(*kv, KvErr::Conflict) && attempt + 1 < TXN_RETRY_LIMIT => {
          continue;
        }
        Err(err) => return Err(err.into()),
      }
    }
    Err(Error::Conflict)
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
    let data = self.obj.get(&key).await?.data;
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
    let data = self.obj.get(&key).await?.data;
    if ihash::hash256(&data) != b_ref.content_hash {
      return Err(Error::InvalidRow("attachment content hash mismatch"));
    }
    Ok(data)
  }

  /// Stores one outbound message, its outbox task, account quota/UID update, and caller raw
  /// writes inside a single `KvRelTxn`.
  pub async fn store_outbound_message_with<F, E>(
    &self,
    tenant_id: TenantId,
    account_id: u64,
    req: &OutboundMessageInput<'_>,
    mut stage: F,
  ) -> StdResult<(MessageRecord, OutboxRecord), E>
  where
    F: FnMut(&mut RelTxnRawWriter<'_, S>, &MessageRecord, &OutboxRecord) -> StdResult<(), E>,
    E: From<Error>,
  {
    if req.hop_depth >= MAX_MAIL_HOP_DEPTH {
      return Err(Error::LoopDepthExceeded.into());
    }
    let Some(initial_account) = self.get_account(tenant_id, account_id).await? else {
      return Err(Error::NotFound.into());
    };
    let parsed = parse_mail_raw(req.raw_eml)?;
    let rcpt_delta =
      u32::try_from(req.envelope_to_li.len().max(1)).map_err(|_| Error::QuotaExceeded)?;
    let total_size = req.raw_eml.len() as u64;
    let preflight_used = initial_account
      .storage_used_byte
      .checked_add(total_size)
      .ok_or(Error::QuotaExceeded)?;
    if initial_account.storage_quota_byte > 0 && preflight_used > initial_account.storage_quota_byte
    {
      return Err(Error::QuotaExceeded.into());
    }

    let message_id = self.alloc_id("mail_message_id").await?;
    let _publish_guard = ActivePublishGuard::enter(&self.active_publish_set, message_id);
    self
      .put_reclaim_entry(&MailObjReclaimEntry {
        kind: RECLAIM_KIND_PENDING_PUBLISH,
        body_kind: RECLAIM_BODY_MAILBOX,
        tenant_id: tenant_id.get(),
        account_id,
        message_id,
        attachment_cnt: 0,
        part_idx_li: Vec::new(),
        raw_pending: true,
        created_ms: req.now_ms,
      })
      .await?;

    let raw_key_text = raw_object_key(tenant_id.get(), account_id, message_id);
    let raw_key = ObjKey::parse(&raw_key_text).map_err(Error::from)?;
    let _meta = self
      .obj
      .put(&raw_key, req.raw_eml, PutCond::overwrite())
      .await
      .map_err(Error::from)?;
    let raw_blob_ref = blob_ref(
      req.bucket_resource_id,
      &raw_key_text,
      req.raw_eml,
      placement_for_size(req.raw_eml.len()),
    );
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
    let envelope_to_raw = icode::encode(&req.envelope_to_li.to_vec());
    let raw_blob_raw = icode::encode(&raw_blob_ref);
    let outbox_template = self
      .alloc_outbox_record(&OutboxReq {
        tenant_id,
        domain_id: initial_account.domain_id,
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

    let acct_key = AccountRecordKey {
      tenant_id: tenant_id.get(),
      account_id,
    };

    for attempt in 0..TXN_RETRY_LIMIT {
      let mut txn = self.begin_for(tenant_id, MessageRecord::TABLE).await?;
      let Some(mut account) = AccountRecord::get(&txn, &acct_key)
        .await
        .map_err(Error::from)?
      else {
        let _ = txn.rollback().await;
        return Err(Error::NotFound.into());
      };
      let Some(new_used) = account.storage_used_byte.checked_add(total_size) else {
        let _ = txn.rollback().await;
        return Err(Error::QuotaExceeded.into());
      };
      if account.storage_quota_byte > 0 && new_used > account.storage_quota_byte {
        let _ = txn.rollback().await;
        return Err(Error::QuotaExceeded.into());
      }
      if let Err(err) = self
        .ensure_rcpts_not_suppressed_in_txn(&txn, tenant_id, account_id, req.envelope_to_li)
        .await
      {
        let _ = txn.rollback().await;
        return Err(err.into());
      }
      if let Err(err) = check_and_bump_quota_in_txn(
        &mut txn,
        QuotaBumpReq {
          tenant_id,
          scope_kind: QUOTA_SCOPE_ACCOUNT,
          scope_id: account_id,
          limit: account.daily_send_limit,
          delta: rcpt_delta,
          now_ms: req.now_ms,
        },
      )
      .await
      {
        let _ = txn.rollback().await;
        return Err(err.into());
      }
      let dom_key = MailDomainRecordKey {
        tenant_id: tenant_id.get(),
        domain_id: account.domain_id,
      };
      if let Some(domain) = MailDomainRecord::get(&txn, &dom_key)
        .await
        .map_err(Error::from)?
        && let Err(err) = check_and_bump_quota_in_txn(
          &mut txn,
          QuotaBumpReq {
            tenant_id,
            scope_kind: QUOTA_SCOPE_DOMAIN,
            scope_id: domain.domain_id,
            limit: domain.daily_send_quota,
            delta: rcpt_delta,
            now_ms: req.now_ms,
          },
        )
        .await
      {
        let _ = txn.rollback().await;
        return Err(err.into());
      }

      let record = MessageRecord {
        message_id,
        account_id,
        tenant_id: tenant_id.get(),
        domain_id: account.domain_id,
        direction: DIRECTION_OUTBOUND,
        state: MESSAGE_QUEUED,
        envelope_from: req.envelope_from.to_owned(),
        envelope_to_raw: envelope_to_raw.clone(),
        rfc_message_id: rfc_message_id.clone(),
        subject: subject.clone(),
        snippet: parsed.snippet.clone(),
        auth_result_mask: 0,
        raw_blob_raw: raw_blob_raw.clone(),
        total_size_byte: total_size,
        attachment_cnt: 0,
        folder_id: 0,
        uid_validity: account.uid_validity,
        mailbox_uid: account.next_uid,
        flag_mask: 0,
        mod_seq: 1,
        created_ms: req.now_ms,
      };
      let mut outbox = outbox_template.clone();
      outbox.domain_id = account.domain_id;
      account.storage_used_byte = new_used;
      account.next_uid = account.next_uid.saturating_add(1);
      account.updated_ms = req.now_ms;

      MessageRecord::put(&mut txn, &record)
        .await
        .map_err(Error::from)?;
      OutboxRecord::put(&mut txn, &outbox)
        .await
        .map_err(Error::from)?;
      AccountRecord::put(&mut txn, &account)
        .await
        .map_err(Error::from)?;
      let mut writer = RelTxnRawWriter::new(&mut txn);
      if let Err(err) = stage(&mut writer, &record, &outbox) {
        let _ = txn.rollback().await;
        return Err(err);
      }

      match txn.commit().await {
        Ok(_) => {
          let _ = self
            .delete_reclaim_entry(tenant_id, account_id, message_id)
            .await;
          return Ok((record, outbox));
        }
        Err(RelErr::Kv(kv)) if matches!(*kv, KvErr::Conflict) && attempt + 1 < TXN_RETRY_LIMIT => {
          continue;
        }
        Err(err) => return Err(Error::from(err).into()),
      }
    }
    Err(Error::Conflict.into())
  }

  /// Stores one outbound message body and schedules its first outbox task.
  pub async fn store_outbound_message(
    &self,
    tenant_id: TenantId,
    account_id: u64,
    req: &OutboundMessageInput<'_>,
  ) -> Result<(MessageRecord, OutboxRecord)> {
    self
      .store_outbound_message_with(tenant_id, account_id, req, |_, _, _| Ok::<(), Error>(()))
      .await
  }

  /// Reads raw `.eml` bytes referenced by an outbox row even if the mailbox row was deleted.
  pub async fn read_outbox_raw(&self, tenant_id: TenantId, outbox_id: u64) -> Result<Vec<u8>> {
    let Some(outbox) = self.get_outbox(tenant_id, outbox_id).await? else {
      return Err(Error::NotFound);
    };
    let blob_ref = outbox.raw_blob_ref()?;
    let key_text = match (outbox.account_id, outbox.message_id) {
      (Some(account_id), message_id) if message_id > 0 => {
        raw_object_key(tenant_id.get(), account_id, message_id)
      }
      (None, 0) => forward_object_key(tenant_id.get(), outbox_id),
      _ => return Err(Error::NotFound),
    };
    let key = ObjKey::parse(&key_text)?;
    let data = self.obj.get(&key).await?.data;
    if ihash::hash256(&data) != blob_ref.content_hash {
      return Err(Error::InvalidRow(
        "outbox raw message content hash mismatch",
      ));
    }
    Ok(data)
  }

  /// Reads raw `.eml` bytes when the message row exists or an active outbox/event reference remains.
  pub async fn read_referenced_raw(
    &self,
    tenant_id: TenantId,
    account_id: u64,
    message_id: u64,
  ) -> Result<Vec<u8>> {
    if account_id > 0
      && let Ok(data) = self
        .read_message_raw(tenant_id, account_id, message_id)
        .await
    {
      return Ok(data);
    }
    let ref_set = self.collect_active_raw_refs(tenant_id).await?;
    if !ref_set.contains(tenant_id, account_id, message_id) {
      return Err(Error::NotFound);
    }
    let key_text = if account_id == 0 {
      worker_object_key(tenant_id.get(), message_id)
    } else {
      raw_object_key(tenant_id.get(), account_id, message_id)
    };
    let key = ObjKey::parse(&key_text)?;
    let data = self.obj.get(&key).await?.data;
    if let Some(expected_hash) = ref_set.content_hash(tenant_id, account_id, message_id)
      && ihash::hash256(&data) != expected_hash
    {
      return Err(Error::InvalidRow("raw message content hash mismatch"));
    }
    Ok(data)
  }
}
