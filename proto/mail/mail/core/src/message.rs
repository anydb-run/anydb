//! Mail message storage, MIME parsing, folder/UID/mod_seq allocation, and outbound submission (`ML28`).

use std::result::Result as StdResult;

use anydb_spi_kv::{KeyVersion, KvErr, KvStore};
use anydb_spi_obj::{ObjKey, ObjStore, PutCond};
use anydb_spi_rel::{RelErr, RelRow, RelStaticTable, RelTxn};
use anydb_spi_type::TenantId;

use crate::{
  error::{Error, Result},
  folder::ensure_target_folder_in_txn,
  key::{attachment_object_key, blob_ref, raw_object_key},
  mailbox::OutboxReq,
  model::{
    AccountRecord, AccountRecordKey, AttachmentInput, AttachmentRecord, DIRECTION_INBOUND,
    DIRECTION_OUTBOUND, InboundMessageInput, MAX_MAIL_HOP_DEPTH, MESSAGE_QUEUED, MESSAGE_STORED,
    MailDomainRecord, MailDomainRecordKey, MessageRecord, OutboxRecord, placement_for_size,
  },
  model_folder::{BLOB_KIND_MAILBOX, FOLDER_INBOX, FOLDER_SENT, MSG_FLAG_SEEN, MailFolderRecord},
  model_infra::MailAllocCategory,
  model_sync::MailSyncStateRecord,
  platform::{MailPlane, RelTxnRawWriter},
  quota::{QuotaTrafficKind, QuotaTreeReq, check_and_bump_quota_tree_in_txn},
  sync::{bump_email_mod_seq, load_or_init_sync_state_in_txn},
  thread::ThreadAssignReq,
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
  /// Stores one inbound message, attachments, folder UID/mod_seq/thread metadata, and caller raw
  /// writes inside a single `KvRelTxn`.
  pub async fn store_inbound_message_with<F, E>(
    &self,
    tenant_id: TenantId,
    account_id: u64,
    input: &InboundMessageInput<'_>,
    attachment_li: &[AttachmentInput<'_>],
    stage: F,
  ) -> StdResult<MessageRecord, E>
  where
    F: FnMut(&mut RelTxnRawWriter<'_, S>, &MessageRecord) -> StdResult<(), E>,
    E: From<Error>,
  {
    let parsed = parse_mail_raw(input.raw_eml)?;
    self
      .store_inbound_message_parsed_with(
        tenant_id,
        account_id,
        &ParsedInboundReq::inbox(input, &parsed, attachment_li),
        stage,
      )
      .await
  }

  /// Single-pass variant of [`Self::store_inbound_message_with`] reusing a pre-parsed
  /// [`mime_stream::ParsedMail`] across multi-recipient local delivery (`ML13`, `ML28`).
  pub async fn store_inbound_message_parsed_with<F, E>(
    &self,
    tenant_id: TenantId,
    account_id: u64,
    req: &ParsedInboundReq<'_>,
    mut stage: F,
  ) -> StdResult<MessageRecord, E>
  where
    F: FnMut(&mut RelTxnRawWriter<'_, S>, &MessageRecord) -> StdResult<(), E>,
    E: From<Error>,
  {
    let input = req.input;
    let attachment_li = req.attachment_li;
    let Some(initial_account) = self.get_account(tenant_id, account_id).await? else {
      return Err(Error::NotFound.into());
    };
    let attachment_cnt = u16::try_from(attachment_li.len())
      .map_err(|_| Error::InvalidArgument("too many attachments"))?;
    let raw_size_byte = input.raw_eml.len() as u64;
    let mut storage_size_byte = raw_size_byte;
    for attachment in attachment_li {
      storage_size_byte = storage_size_byte
        .checked_add(attachment.data.len() as u64)
        .ok_or(Error::QuotaExceeded)?;
    }
    let preflight_used = initial_account
      .storage_used_byte
      .checked_add(storage_size_byte)
      .ok_or(Error::QuotaExceeded)?;
    if initial_account.storage_quota_byte > 0 && preflight_used > initial_account.storage_quota_byte
    {
      return Err(Error::QuotaExceeded.into());
    }

    let message_id = self.alloc_id(MailAllocCategory::Message).await?;
    let mut publish = self
      .begin_pending_publish(
        tenant_id,
        account_id,
        message_id,
        attachment_cnt,
        input.now_ms,
      )
      .await?;

    let publish_res: StdResult<MessageRecord, E> = async {
      let raw_key_text = raw_object_key(tenant_id.get(), account_id, message_id);
      let raw_key = ObjKey::parse(&raw_key_text).map_err(Error::from)?;
      let _meta = self
        .obj
        .put(&raw_key, input.raw_eml, PutCond::overwrite())
        .await
        .map_err(Error::from)?;
      publish.written_raw = true;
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
        publish.written_att_cnt = part_idx.saturating_add(1);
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
        if let Err(err) = Self::verify_and_consume_publish_in_txn(&mut txn, &mut publish).await {
          let _ = txn.rollback().await;
          return Err(err.into());
        }
        let Some(mut account) = AccountRecord::get(&txn, &acct_key)
          .await
          .map_err(Error::from)?
        else {
          let _ = txn.rollback().await;
          return Err(Error::NotFound.into());
        };
        let Some(new_used) = account.storage_used_byte.checked_add(storage_size_byte) else {
          let _ = txn.rollback().await;
          return Err(Error::QuotaExceeded.into());
        };
        if account.storage_quota_byte > 0 && new_used > account.storage_quota_byte {
          let _ = txn.rollback().await;
          return Err(Error::QuotaExceeded.into());
        }

        let mut folder = match ensure_target_folder_in_txn(
          &mut txn,
          tenant_id,
          account_id,
          req.folder_id,
          input.now_ms,
        )
        .await
        {
          Ok(f) => f,
          Err(err) => {
            let _ = txn.rollback().await;
            return Err(err.into());
          }
        };
        let mut sync =
          load_or_init_sync_state_in_txn(&mut txn, tenant_id, account_id, input.now_ms).await?;
        let mod_seq = bump_email_mod_seq(&mut sync, input.now_ms);
        let mailbox_uid = folder.next_uid.max(1);
        folder.next_uid = mailbox_uid.saturating_add(1);
        folder.highest_mod_seq = mod_seq;
        folder.total_cnt = folder.total_cnt.saturating_add(1);
        if (req.flag_mask & MSG_FLAG_SEEN) == 0 {
          folder.unread_cnt = folder.unread_cnt.saturating_add(1);
        }
        folder.size_byte = folder.size_byte.saturating_add(storage_size_byte);
        folder.updated_ms = input.now_ms;

        let thread_id = Self::assign_thread_and_meta_in_txn(
          &mut txn,
          &mut sync,
          &ThreadAssignReq {
            tenant_id,
            account_id,
            message_id,
            attachment_cnt,
            raw_size_byte,
            raw_eml: input.raw_eml,
            parsed_mail: Some(req.parsed),
            rfc_message_id: input.rfc_message_id,
            subject: input.subject,
            internal_date_ms: input.now_ms,
          },
        )
        .await?;
        folder.highest_mod_seq = folder.highest_mod_seq.max(sync.last_mod_seq);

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
          raw_size_byte,
          storage_size_byte,
          attachment_cnt,
          folder_id: folder.folder_id,
          uid_validity: folder.uid_validity,
          mailbox_uid,
          flag_mask: req.flag_mask,
          keyword_mask: 0,
          create_seq: mod_seq,
          mod_seq,
          thread_id,
          blob_kind: BLOB_KIND_MAILBOX,
          internal_date_ms: input.now_ms,
          created_ms: input.now_ms,
        };
        account.storage_used_byte = new_used;
        account.updated_ms = input.now_ms;

        let dom_key = MailDomainRecordKey {
          tenant_id: tenant_id.get(),
          domain_id: account.domain_id,
        };
        let domain = MailDomainRecord::get(&txn, &dom_key)
          .await
          .map_err(Error::from)?;
        let _inbound_permit = match check_and_bump_quota_tree_in_txn(
          &mut txn,
          QuotaTreeReq {
            burst_windows: &self.burst_windows,
            tenant_id,
            account: Some(&account),
            domain: domain.as_ref(),
            traffic: QuotaTrafficKind::Inbound {
              payload_byte: raw_size_byte,
            },
            now_ms: input.now_ms,
          },
        )
        .await
        {
          Ok(permit) => permit,
          Err(err) => {
            let _ = txn.rollback().await;
            return Err(err.into());
          }
        };

        for row in &attachment_rows {
          AttachmentRecord::put(&mut txn, row)
            .await
            .map_err(Error::from)?;
        }
        MailSyncStateRecord::put(&mut txn, &sync)
          .await
          .map_err(Error::from)?;
        MailFolderRecord::put(&mut txn, &folder)
          .await
          .map_err(Error::from)?;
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
          Ok(commit_res) => {
            publish.publish_version = KeyVersion::from_hlc(commit_res.commit_ts);
            return Ok(record);
          }
          Err(RelErr::Kv(kv))
            if matches!(*kv, KvErr::Conflict) && attempt + 1 < TXN_RETRY_LIMIT =>
          {
            continue;
          }
          Err(RelErr::Kv(kv)) if matches!(*kv, KvErr::Undetermined) => {
            publish.skip_abort_on_err = true;
            return Err(Error::Kv(KvErr::Undetermined).into());
          }
          Err(RelErr::Kv(kv)) if matches!(*kv, KvErr::VersionMismatch | KvErr::KeyNotFound) => {
            publish.skip_abort_on_err = true;
            publish.revoked_by_cleaner = true;
            return Err(Error::Conflict.into());
          }
          Err(err) => return Err(Error::from(err).into()),
        }
      }
      Err(Error::Conflict.into())
    }
    .await;

    match publish_res {
      Ok(record) => {
        let commit_ver = publish.publish_version;
        self.finish_pending_publish(publish, commit_ver).await;
        Ok(record)
      }
      Err(err) => {
        self.abort_pending_publish(&mut publish).await;
        Err(err)
      }
    }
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

  async fn store_outbound_inner<F, E>(
    &self,
    tenant_id: TenantId,
    account_id: u64,
    req: &OutboundMessageInput<'_>,
    groups: &[(&str, &[String])],
    mut stage: F,
  ) -> StdResult<(MessageRecord, Vec<OutboxRecord>), E>
  where
    F: FnMut(&mut RelTxnRawWriter<'_, S>, &MessageRecord, &OutboxRecord) -> StdResult<(), E>,
    E: From<Error>,
  {
    if req.hop_depth >= MAX_MAIL_HOP_DEPTH {
      return Err(Error::LoopDepthExceeded.into());
    }
    if groups.is_empty() {
      return Err(Error::InvalidArgument("outbound message requires recipients").into());
    }
    let Some(initial_account) = self.get_account(tenant_id, account_id).await? else {
      return Err(Error::NotFound.into());
    };
    let parsed = parse_mail_raw(req.raw_eml)?;
    let rcpt_delta =
      u32::try_from(req.envelope_to_li.len().max(1)).map_err(|_| Error::QuotaExceeded)?;
    let raw_size_byte = req.raw_eml.len() as u64;
    let storage_size_byte = raw_size_byte;
    let preflight_used = initial_account
      .storage_used_byte
      .checked_add(storage_size_byte)
      .ok_or(Error::QuotaExceeded)?;
    if initial_account.storage_quota_byte > 0 && preflight_used > initial_account.storage_quota_byte
    {
      return Err(Error::QuotaExceeded.into());
    }

    let message_id = self.alloc_id(MailAllocCategory::Message).await?;
    let mut publish = self
      .begin_pending_publish(tenant_id, account_id, message_id, 0, req.now_ms)
      .await?;

    let publish_res: StdResult<(MessageRecord, Vec<OutboxRecord>), E> = async {
      let raw_key_text = raw_object_key(tenant_id.get(), account_id, message_id);
      let raw_key = ObjKey::parse(&raw_key_text).map_err(Error::from)?;
      let _meta = self
        .obj
        .put(&raw_key, req.raw_eml, PutCond::overwrite())
        .await
        .map_err(Error::from)?;
      publish.written_raw = true;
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
      let mut outbox_templates = Vec::with_capacity(groups.len());
      for (rcpt_domain, rcpt_li) in groups {
        outbox_templates.push(
          self
            .alloc_outbox_record(&OutboxReq {
              tenant_id,
              domain_id: initial_account.domain_id,
              account_id: Some(account_id),
              message_id,
              envelope_from: req.envelope_from,
              rcpt_domain,
              rcpt_to_li: rcpt_li,
              raw_blob_ref,
              trace_id: req.trace_id,
              hop_depth: req.hop_depth,
              now_ms: req.now_ms,
            })
            .await?,
        );
      }

      let acct_key = AccountRecordKey {
        tenant_id: tenant_id.get(),
        account_id,
      };

      for attempt in 0..TXN_RETRY_LIMIT {
        let mut txn = self.begin_for(tenant_id, MessageRecord::TABLE).await?;
        if let Err(err) = Self::verify_and_consume_publish_in_txn(&mut txn, &mut publish).await {
          let _ = txn.rollback().await;
          return Err(err.into());
        }
        let Some(mut account) = AccountRecord::get(&txn, &acct_key)
          .await
          .map_err(Error::from)?
        else {
          let _ = txn.rollback().await;
          return Err(Error::NotFound.into());
        };
        let Some(new_used) = account.storage_used_byte.checked_add(storage_size_byte) else {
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
        let dom_key = MailDomainRecordKey {
          tenant_id: tenant_id.get(),
          domain_id: account.domain_id,
        };
        let domain = MailDomainRecord::get(&txn, &dom_key)
          .await
          .map_err(Error::from)?;
        let burst_permit = match check_and_bump_quota_tree_in_txn(
          &mut txn,
          QuotaTreeReq {
            burst_windows: &self.burst_windows,
            tenant_id,
            account: Some(&account),
            domain: domain.as_ref(),
            traffic: QuotaTrafficKind::Outbound {
              rcpt_cnt: rcpt_delta,
              payload_byte: raw_size_byte,
            },
            now_ms: req.now_ms,
          },
        )
        .await
        {
          Ok(permit) => permit,
          Err(err) => {
            let _ = txn.rollback().await;
            return Err(err.into());
          }
        };

        let mut sent_folder =
          ensure_target_folder_in_txn(&mut txn, tenant_id, account_id, FOLDER_SENT, req.now_ms)
            .await?;
        let mut sync =
          load_or_init_sync_state_in_txn(&mut txn, tenant_id, account_id, req.now_ms).await?;
        let mod_seq = bump_email_mod_seq(&mut sync, req.now_ms);
        let mailbox_uid = sent_folder.next_uid.max(1);
        sent_folder.next_uid = mailbox_uid.saturating_add(1);
        sent_folder.highest_mod_seq = mod_seq;
        sent_folder.total_cnt = sent_folder.total_cnt.saturating_add(1);
        sent_folder.size_byte = sent_folder.size_byte.saturating_add(storage_size_byte);
        sent_folder.updated_ms = req.now_ms;

        let thread_id = Self::assign_thread_and_meta_in_txn(
          &mut txn,
          &mut sync,
          &ThreadAssignReq {
            tenant_id,
            account_id,
            message_id,
            attachment_cnt: 0,
            raw_size_byte,
            raw_eml: req.raw_eml,
            parsed_mail: Some(&parsed),
            rfc_message_id: &rfc_message_id,
            subject: &subject,
            internal_date_ms: req.now_ms,
          },
        )
        .await?;
        sent_folder.highest_mod_seq = sent_folder.highest_mod_seq.max(sync.last_mod_seq);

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
          raw_size_byte,
          storage_size_byte,
          attachment_cnt: 0,
          folder_id: sent_folder.folder_id,
          uid_validity: sent_folder.uid_validity,
          mailbox_uid,
          flag_mask: MSG_FLAG_SEEN,
          keyword_mask: 0,
          create_seq: mod_seq,
          mod_seq,
          thread_id,
          blob_kind: BLOB_KIND_MAILBOX,
          internal_date_ms: req.now_ms,
          created_ms: req.now_ms,
        };
        let mut outbox_li = Vec::with_capacity(outbox_templates.len());
        for tmpl in &outbox_templates {
          let mut outbox = tmpl.clone();
          outbox.domain_id = account.domain_id;
          OutboxRecord::put(&mut txn, &outbox)
            .await
            .map_err(Error::from)?;
          outbox_li.push(outbox);
        }
        account.storage_used_byte = new_used;
        account.updated_ms = req.now_ms;

        MailSyncStateRecord::put(&mut txn, &sync)
          .await
          .map_err(Error::from)?;
        MailFolderRecord::put(&mut txn, &sent_folder)
          .await
          .map_err(Error::from)?;
        MessageRecord::put(&mut txn, &record)
          .await
          .map_err(Error::from)?;
        AccountRecord::put(&mut txn, &account)
          .await
          .map_err(Error::from)?;
        let mut writer = RelTxnRawWriter::new(&mut txn);
        if let Err(err) = stage(&mut writer, &record, &outbox_li[0]) {
          let _ = txn.rollback().await;
          return Err(err);
        }

        match txn.commit().await {
          Ok(commit_res) => {
            burst_permit.commit();
            publish.publish_version = KeyVersion::from_hlc(commit_res.commit_ts);
            return Ok((record, outbox_li));
          }
          Err(RelErr::Kv(kv))
            if matches!(*kv, KvErr::Conflict) && attempt + 1 < TXN_RETRY_LIMIT =>
          {
            continue;
          }
          Err(RelErr::Kv(kv)) if matches!(*kv, KvErr::Undetermined) => {
            publish.skip_abort_on_err = true;
            return Err(Error::Kv(KvErr::Undetermined).into());
          }
          Err(RelErr::Kv(kv)) if matches!(*kv, KvErr::VersionMismatch | KvErr::KeyNotFound) => {
            publish.skip_abort_on_err = true;
            publish.revoked_by_cleaner = true;
            return Err(Error::Conflict.into());
          }
          Err(err) => return Err(Error::from(err).into()),
        }
      }
      Err(Error::Conflict.into())
    }
    .await;

    match publish_res {
      Ok(out) => {
        let commit_ver = publish.publish_version;
        self.finish_pending_publish(publish, commit_ver).await;
        Ok(out)
      }
      Err(err) => {
        self.abort_pending_publish(&mut publish).await;
        Err(err)
      }
    }
  }

  /// Stores one outbound message, its outbox task, folder/UID/mod_seq/thread metadata, account
  /// quota update, and caller raw writes inside a single `KvRelTxn`.
  pub async fn store_outbound_message_with<F, E>(
    &self,
    tenant_id: TenantId,
    account_id: u64,
    req: &OutboundMessageInput<'_>,
    stage: F,
  ) -> StdResult<(MessageRecord, OutboxRecord), E>
  where
    F: FnMut(&mut RelTxnRawWriter<'_, S>, &MessageRecord, &OutboxRecord) -> StdResult<(), E>,
    E: From<Error>,
  {
    let groups = [(req.rcpt_domain, req.envelope_to_li)];
    let (record, mut outbox_li) = self
      .store_outbound_inner(tenant_id, account_id, req, &groups, stage)
      .await?;
    let primary = outbox_li
      .drain(..)
      .next()
      .ok_or(Error::InvalidArgument("missing primary outbox record"))?;
    Ok((record, primary))
  }

  /// Stores one outbound message body and atomically queues one outbox task per target domain
  /// sharing the same `raw_blob_ref` inside a single `KvRelTxn`.
  pub async fn store_outbound_groups(
    &self,
    tenant_id: TenantId,
    account_id: u64,
    req: &OutboundMessageInput<'_>,
    domain_groups: &[(String, Vec<String>)],
  ) -> Result<(MessageRecord, Vec<OutboxRecord>)> {
    let slices: Vec<(&str, &[String])> = domain_groups
      .iter()
      .map(|(dom, rcpts)| (dom.as_str(), rcpts.as_slice()))
      .collect();
    self
      .store_outbound_inner(tenant_id, account_id, req, &slices, |_, _, _| {
        Ok::<(), Error>(())
      })
      .await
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
}
