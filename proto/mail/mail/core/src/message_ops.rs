//! Mail message reads, attachment reads, and tombstone-aware deletion (`ML28`).

use anydb_spi_kv::{KvErr, KvStore, WriteCond};
use anydb_spi_obj::{ObjErr, ObjKey, ObjStore};
use anydb_spi_rel::{
  RelErr, RelKey, RelRow, RelScan, RelStaticTable, RelTxn, RowBatch, RowRange, ShardKey,
  decode_static_row_at,
};
use anydb_spi_type::{RowScratch, TenantId};

use crate::{
  error::{Error, Result},
  key::{attachment_object_key, forward_object_key, raw_object_key, worker_object_key},
  model::{
    AccountRecord, AccountRecordKey, AttachmentInput, AttachmentRecord, AttachmentRecordKey,
    InboundMessageInput, MessageRecord, MessageRecordKey,
  },
  model_folder::{FOLDER_INBOX, MSG_FLAG_SEEN, MailFolderRecord, MailFolderRecordKey},
  model_meta::{MailMessageMetaRecord, MailMessageMetaRecordKey},
  model_sync::MailSyncStateRecord,
  platform::{MailPlane, current_ms},
  reclaim::{
    CandidateRefFilter, MailObjReclaimEntry, RECLAIM_BODY_MAILBOX, RECLAIM_KIND_PENDING_DELETE,
    reclaim_key,
  },
  sync::{bump_email_mod_seq, load_or_init_sync_state_in_txn, record_vanished_in_txn},
};

const TXN_RETRY_LIMIT: usize = 8;

/// Pre-parsed inbound delivery request reusing a single [`mime_stream::ParsedMail`] (`ML13`, `ML28`).
pub struct ParsedInboundReq<'a> {
  /// Message metadata and raw RFC 5322 bytes.
  pub input: &'a InboundMessageInput<'a>,
  /// Pre-parsed MIME structure guaranteeing single-pass parsing across recipients.
  pub parsed: &'a mime_stream::ParsedMail,
  /// Extracted attachment slices referencing `input.raw_eml`.
  pub attachment_li: &'a [AttachmentInput<'a>],
  /// Target destination folder identifier (`FOLDER_INBOX` by default).
  pub folder_id: u32,
  /// Initial IMAP system flag bitmask (`0` by default).
  pub flag_mask: u32,
}

impl<'a> ParsedInboundReq<'a> {
  /// Builds an unread inbound request targeting `FOLDER_INBOX`.
  #[must_use]
  pub const fn inbox(
    input: &'a InboundMessageInput<'a>,
    parsed: &'a mime_stream::ParsedMail,
    attachment_li: &'a [AttachmentInput<'a>],
  ) -> Self {
    Self {
      input,
      parsed,
      attachment_li,
      folder_id: FOLDER_INBOX,
      flag_mask: 0,
    }
  }

  /// Overrides the target folder identifier (`FOLDER_INBOX`, `FOLDER_JUNK`, etc.).
  #[must_use]
  pub const fn with_folder(mut self, folder_id: u32) -> Self {
    self.folder_id = folder_id;
    self
  }

  /// Overrides initial IMAP flags on the inserted message.
  #[must_use]
  pub const fn with_flags(mut self, flag_mask: u32) -> Self {
    self.flag_mask = flag_mask;
    self
  }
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

impl<S: KvStore + Clone, O: ObjStore> MailPlane<S, O> {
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

  /// Deletes one message row plus its attachments, records a [`crate::MailVanishedRecord`] tombstone
  /// with monotonic `mod_seq`, updates folder counters, and releases account quota atomically (`ML28`).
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
    let meta_key = MailMessageMetaRecordKey {
      tenant_id: tenant_id.get(),
      account_id,
      message_id,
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
          let attachment = decode_static_row_at::<AttachmentRecord>(
            AttachmentRecord::TABLE,
            raw.shard,
            raw.handle,
            raw.val,
            &mut scratch,
          )?;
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
      if MailMessageMetaRecord::get(&txn, &meta_key).await?.is_some() {
        MailMessageMetaRecord::remove(&mut txn, &meta_key).await?;
      }

      let del_ms = current_ms();
      let mut sync =
        load_or_init_sync_state_in_txn(&mut txn, tenant_id, account_id, del_ms).await?;
      let mod_seq = bump_email_mod_seq(&mut sync, del_ms);
      record_vanished_in_txn(&mut txn, &record, mod_seq, del_ms).await?;
      MailSyncStateRecord::put(&mut txn, &sync).await?;

      let folder_key = MailFolderRecordKey {
        tenant_id: tenant_id.get(),
        account_id,
        folder_id: record.folder_id,
      };
      if let Some(mut folder) = MailFolderRecord::get(&txn, &folder_key).await? {
        folder.total_cnt = folder.total_cnt.saturating_sub(1);
        if (record.flag_mask & MSG_FLAG_SEEN) == 0 {
          folder.unread_cnt = folder.unread_cnt.saturating_sub(1);
        }
        folder.size_byte = folder.size_byte.saturating_sub(record.storage_size_byte);
        folder.highest_mod_seq = mod_seq;
        folder.updated_ms = del_ms;
        MailFolderRecord::put(&mut txn, &folder).await?;
      }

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
        publish_token: 0,
        lease_until_ms: 0,
      };
      txn.put_raw_cond(
        reclaim_key(tenant_id, account_id, message_id),
        icode::encode(&pending_delete),
        WriteCond::None,
      )?;

      if let Some(mut account) = AccountRecord::get(&txn, &acct_key).await? {
        account.storage_used_byte = account
          .storage_used_byte
          .saturating_sub(record.storage_size_byte);
        account.updated_ms = del_ms;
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
    if account_id > 0 {
      match self
        .read_message_raw(tenant_id, account_id, message_id)
        .await
      {
        Ok(data) => return Ok(data),
        Err(Error::NotFound | Error::Obj(ObjErr::NotFound)) => {}
        Err(err) => return Err(err),
      }
    }
    let filter = CandidateRefFilter::for_single(tenant_id, account_id, message_id);
    let ref_set = self
      .collect_active_raw_refs_for(tenant_id, Some(&filter))
      .await?;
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
