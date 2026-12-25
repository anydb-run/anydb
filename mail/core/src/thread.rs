//! RFC 5256 base-subject normalization, header thread linkage (`mail_thread`), and lazy message metadata (`ML28`).

use core::str::from_utf8;

use anydb_spi_kv::KvStore;
use anydb_spi_obj::ObjStore;
use anydb_spi_rel::{
  RelIndex, RelKey, RelRow, RelScan, RelStaticTable, RelTxn, RowBatch, RowRange, ShardKey,
  decode_static_row_with,
};
use anydb_spi_type::{Datum, IndexId, RowScratch, TenantId};
use anydb_store::KvRelTxn;

use crate::{
  error::{Error, Result},
  folder::ensure_target_folder_in_txn,
  model::{MessageRecord, MessageRecordKey},
  model_folder::MailFolderRecord,
  model_meta::{
    MailMessageMetaRecord, MailMessageMetaRecordKey, MailThreadRecord, MailThreadRecordKey,
  },
  model_sync::MailSyncStateRecord,
  platform::MailPlane,
  sync::{bump_email_mod_seq, load_or_init_sync_state_in_txn},
};

const MAX_THREAD_REFS: usize = 64;
const THREAD_IDX_ID: IndexId = IndexId::new(1);

/// Parsed RFC 5322 threading and date hints extracted from raw message headers.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ParsedThreadMeta {
  /// Normalized `Message-ID` (lowercase without angle brackets).
  pub message_id_norm: String,
  /// Normalized `In-Reply-To` first token when present.
  pub in_reply_to_norm: String,
  /// Normalized `References` chain ordered from ancestor to immediate parent.
  pub references_li: Vec<String>,
  /// RFC 5256 base subject with `Re:`/`Fwd:`/`[tag]` prefixes stripped.
  pub subject_base: String,
  /// Extracted `Date` timestamp in milliseconds (or caller fallback when absent/invalid).
  pub sent_at_ms: u64,
}

/// Transaction input for thread assignment and [`MailMessageMetaRecord`] persistence.
pub(crate) struct ThreadAssignReq<'a> {
  pub tenant_id: TenantId,
  pub account_id: u64,
  pub message_id: u64,
  pub attachment_cnt: u16,
  pub raw_size_byte: u64,
  pub raw_eml: &'a [u8],
  pub parsed_mail: Option<&'a mime_stream::ParsedMail>,
  pub rfc_message_id: &'a str,
  pub subject: &'a str,
  pub internal_date_ms: u64,
}

fn parse_references_only(raw_eml: &[u8]) -> Vec<String> {
  let mut references_li: Vec<String> = Vec::new();
  let mut idx = 0usize;
  let mut start = 0usize;
  let mut in_refs = false;
  while idx < raw_eml.len() {
    if raw_eml[idx] == b'\n' {
      let end = if idx > start && raw_eml[idx - 1] == b'\r' {
        idx - 1
      } else {
        idx
      };
      if end == start {
        break;
      }
      if let Ok(line) = from_utf8(&raw_eml[start..end]) {
        if line.starts_with(' ') || line.starts_with('\t') {
          if in_refs {
            for norm in extract_msg_id_li(line.trim()) {
              if !references_li.iter().any(|existing| existing == &norm)
                && references_li.len() < MAX_THREAD_REFS
              {
                references_li.push(norm);
              }
            }
          }
        } else if let Some((name, val)) = line.split_once(':') {
          in_refs = name.trim().eq_ignore_ascii_case("references");
          if in_refs {
            for norm in extract_msg_id_li(val.trim()) {
              if !references_li.iter().any(|existing| existing == &norm)
                && references_li.len() < MAX_THREAD_REFS
              {
                references_li.push(norm);
              }
            }
          }
        } else {
          in_refs = false;
        }
      } else {
        in_refs = false;
      }
      start = idx + 1;
    }
    idx += 1;
  }
  references_li
}

/// Normalizes one RFC `Message-ID` token (extracts `<...>` content and lowercases).
#[must_use]
pub fn normalize_msg_id(raw: &str) -> Option<String> {
  let trimmed = raw.trim();
  let inner = if let Some(start) = trimmed.find('<') {
    let rest = &trimmed[start + 1..];
    rest.split('>').next().unwrap_or("")
  } else {
    trimmed
  };
  let clean = inner.trim().to_ascii_lowercase();
  if clean.is_empty() || clean.len() > 256 || !clean.contains('@') {
    return None;
  }
  Some(clean)
}

fn extract_msg_id_li(raw: &str) -> Vec<String> {
  let mut out = Vec::new();
  let mut rest = raw;
  while let Some(open) = rest.find('<') {
    let after = &rest[open + 1..];
    let Some(close) = after.find('>') else {
      break;
    };
    if let Some(norm) = normalize_msg_id(&after[..close])
      && !out.iter().any(|existing| existing == &norm)
    {
      out.push(norm);
      if out.len() >= MAX_THREAD_REFS {
        break;
      }
    }
    rest = &after[close + 1..];
  }
  if out.is_empty() && !raw.trim().is_empty() {
    for tok in raw.split_whitespace() {
      if let Some(norm) = normalize_msg_id(tok)
        && !out.iter().any(|existing| existing == &norm)
      {
        out.push(norm);
        if out.len() >= MAX_THREAD_REFS {
          break;
        }
      }
    }
  }
  out
}

/// Normalizes a subject line per RFC 5256 base-subject rules (iteratively strips `Re:` / `Fwd:` / `[tag]`).
#[must_use]
pub fn normalize_subject_base(raw_subject: &str) -> String {
  let mut collapsed = String::with_capacity(raw_subject.len());
  let mut prev_space = true;
  for ch in raw_subject.chars() {
    if ch.is_whitespace() {
      if !prev_space {
        collapsed.push(' ');
        prev_space = true;
      }
    } else {
      collapsed.push(ch);
      prev_space = false;
    }
  }
  let mut s = collapsed.trim().to_owned();
  loop {
    let before = s.len();
    let lower = s.to_ascii_lowercase();
    for prefix in ["re:", "fwd:", "fw:", "aw:", "sv:"] {
      if lower.starts_with(prefix) {
        s = s[prefix.len()..].trim_start().to_owned();
        break;
      }
    }
    if s.len() == before
      && lower.starts_with("re[")
      && let Some(end) = s.find("]:")
      && end <= 8
    {
      s = s[end + 2..].trim_start().to_owned();
    }
    if s.len() == before
      && s.starts_with('[')
      && let Some(end) = s.find(']')
      && end + 1 < s.len()
    {
      let after = s[end + 1..].trim_start();
      if !after.is_empty() {
        s = after.to_owned();
      }
    }
    if s.len() == before {
      break;
    }
  }
  s.trim().to_owned()
}

/// Extracts normalized threading identifiers (`Message-ID`, `In-Reply-To`, `References`) and `subject_base`.
#[must_use]
pub fn parse_thread_headers(
  raw_eml: &[u8],
  fallback_subject: &str,
  fallback_msg_id: &str,
  now_ms: u64,
) -> ParsedThreadMeta {
  let mut hdr_lines: Vec<String> = Vec::new();
  let mut idx = 0usize;
  let mut start = 0usize;
  while idx < raw_eml.len() {
    if raw_eml[idx] == b'\n' {
      let end = if idx > start && raw_eml[idx - 1] == b'\r' {
        idx - 1
      } else {
        idx
      };
      if end == start {
        break;
      }
      if let Ok(line) = from_utf8(&raw_eml[start..end]) {
        if (line.starts_with(' ') || line.starts_with('\t')) && !hdr_lines.is_empty() {
          if let Some(last) = hdr_lines.last_mut() {
            last.push(' ');
            last.push_str(line.trim());
          }
        } else {
          hdr_lines.push(line.to_owned());
        }
      }
      start = idx + 1;
    }
    idx += 1;
  }

  let mut message_id_norm = normalize_msg_id(fallback_msg_id).unwrap_or_default();
  let mut in_reply_to_norm = String::new();
  let mut references_li: Vec<String> = Vec::new();
  let mut subject_raw = fallback_subject.to_owned();
  let mut date_ms = now_ms;

  for line in hdr_lines {
    let Some((name, val)) = line.split_once(':') else {
      continue;
    };
    let name = name.trim();
    let val = val.trim();
    if name.eq_ignore_ascii_case("message-id") && message_id_norm.is_empty() {
      if let Some(norm) = normalize_msg_id(val) {
        message_id_norm = norm;
      }
    } else if name.eq_ignore_ascii_case("in-reply-to") && in_reply_to_norm.is_empty() {
      if let Some(norm) = extract_msg_id_li(val).into_iter().next() {
        in_reply_to_norm = norm;
      }
    } else if name.eq_ignore_ascii_case("references") {
      for norm in extract_msg_id_li(val) {
        if !references_li.iter().any(|existing| existing == &norm)
          && references_li.len() < MAX_THREAD_REFS
        {
          references_li.push(norm);
        }
      }
    } else if name.eq_ignore_ascii_case("subject") && subject_raw.is_empty() {
      subject_raw = val.to_owned();
    } else if name.eq_ignore_ascii_case("date")
      && let Some(parsed_ms) = parse_rfc2822_date_ms(val)
    {
      date_ms = parsed_ms;
    }
  }

  ParsedThreadMeta {
    message_id_norm,
    in_reply_to_norm,
    references_li,
    subject_base: normalize_subject_base(&subject_raw),
    sent_at_ms: date_ms,
  }
}

fn parse_rfc2822_date_ms(raw: &str) -> Option<u64> {
  let clean = raw.split_once(',').map_or(raw, |(_, rest)| rest).trim();
  let mut parts = clean.split_whitespace();
  let day = parts.next()?.parse::<i64>().ok()?;
  let mon_str = parts.next()?;
  let year = parts.next()?.parse::<i64>().ok()?;
  let time_str = parts.next()?;
  let tz_str = parts.next().unwrap_or("+0000");

  let month: i64 = match mon_str.to_ascii_lowercase().as_str() {
    "jan" => 1,
    "feb" => 2,
    "mar" => 3,
    "apr" => 4,
    "may" => 5,
    "jun" => 6,
    "jul" => 7,
    "aug" => 8,
    "sep" => 9,
    "oct" => 10,
    "nov" => 11,
    "dec" => 12,
    _ => return None,
  };
  let mut tparts = time_str.split(':');
  let hour = tparts.next()?.parse::<i64>().ok()?;
  let min = tparts.next()?.parse::<i64>().ok()?;
  let sec = tparts.next().unwrap_or("0").parse::<i64>().ok()?;
  if !(1..=31).contains(&day)
    || !(1970..=9999).contains(&year)
    || !(0..24).contains(&hour)
    || !(0..60).contains(&min)
    || !(0..61).contains(&sec)
  {
    return None;
  }

  let tz_offset_secs: i64 = if tz_str.len() == 5
    && (tz_str.starts_with('+') || tz_str.starts_with('-'))
    && let (Ok(th), Ok(tm)) = (tz_str[1..3].parse::<i64>(), tz_str[3..5].parse::<i64>())
  {
    let total = th * 3_600 + tm * 60;
    if tz_str.starts_with('-') {
      -total
    } else {
      total
    }
  } else {
    0
  };

  // Howard Hinnant days-from-civil algorithm.
  let y = year - i64::from(month <= 2);
  let era = if y >= 0 { y } else { y - 399 } / 400;
  let yoe = y - era * 400;
  let doy = (153 * (month + if month > 2 { -3 } else { 9 }) + 2) / 5 + day - 1;
  let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
  let days = era * 146_097 + doe - 719_468;
  let secs = days * 86_400 + hour * 3_600 + min * 60 + sec - tz_offset_secs;
  u64::try_from(secs.max(0))
    .ok()
    .map(|s| s.saturating_mul(1_000))
}

fn thread_meta_from_req(req: &ThreadAssignReq<'_>) -> ParsedThreadMeta {
  if let Some(parsed) = req.parsed_mail {
    let fallback_mid = if req.rfc_message_id.trim().is_empty() {
      parsed.message_id.as_deref().unwrap_or("")
    } else {
      req.rfc_message_id
    };
    let subject_raw = if req.subject.trim().is_empty() {
      parsed.subject.as_deref().unwrap_or("")
    } else {
      req.subject
    };
    let in_reply_to_norm = parsed
      .in_reply_to
      .as_deref()
      .and_then(|v| extract_msg_id_li(v).into_iter().next())
      .unwrap_or_default();
    let sent_at_ms = parsed
      .date
      .as_deref()
      .and_then(parse_rfc2822_date_ms)
      .unwrap_or(req.internal_date_ms);
    return ParsedThreadMeta {
      message_id_norm: normalize_msg_id(fallback_mid).unwrap_or_default(),
      in_reply_to_norm,
      references_li: parse_references_only(req.raw_eml),
      subject_base: normalize_subject_base(subject_raw),
      sent_at_ms,
    };
  }
  parse_thread_headers(
    req.raw_eml,
    req.subject,
    req.rfc_message_id,
    req.internal_date_ms,
  )
}

struct ThreadMergeCtx<'a> {
  tenant_id: TenantId,
  account_id: u64,
  chosen_thread_id: u64,
  old_thread_ids: &'a [u64],
  now_ms: u64,
}

impl<S: KvStore + Clone, O: ObjStore> MailPlane<S, O> {
  async fn merge_thread_clusters_in_txn(
    &self,
    txn: &mut KvRelTxn<S>,
    sync: &mut MailSyncStateRecord,
    ctx: &ThreadMergeCtx<'_>,
  ) -> Result<()> {
    let tenant_id = ctx.tenant_id;
    let account_id = ctx.account_id;
    let chosen_thread_id = ctx.chosen_thread_id;
    let old_thread_ids = ctx.old_thread_ids;
    let now_ms = ctx.now_ms;
    let shard = ShardKey::from_u64(tenant_id.get());
    for &old_tid in old_thread_ids {
      let key_li = [
        Datum::Uint8(tenant_id.get()),
        Datum::Uint8(account_id),
        Datum::Uint8(old_tid),
      ];
      let handle_li = self
        .rel
        .lookup(txn, MailThreadRecord::TABLE, &shard, THREAD_IDX_ID, &key_li)
        .await?;
      for handle in handle_li {
        let mut decoded = MailThreadRecordKey::decode(handle.as_slice())?;
        decoded.tenant_id = tenant_id.get();
        if let Some(mut anchor) = MailThreadRecord::get(txn, &decoded).await?
          && anchor.account_id == account_id
          && anchor.thread_id == old_tid
        {
          anchor.thread_id = chosen_thread_id;
          anchor.updated_ms = now_ms;
          MailThreadRecord::put(txn, &anchor).await?;
        }
      }
    }

    let shard = ShardKey::from_u64(tenant_id.get());
    let msg_start = MessageRecordKey {
      tenant_id: tenant_id.get(),
      account_id,
      message_id: 0,
    }
    .to_handle()
    .into_vec();
    let msg_end = if let Some(next_acct) = account_id.checked_add(1) {
      MessageRecordKey {
        tenant_id: tenant_id.get(),
        account_id: next_acct,
        message_id: 0,
      }
      .to_handle()
      .into_vec()
    } else {
      Vec::new()
    };
    let msg_range = RowRange::forward(shard.clone(), msg_start, msg_end, usize::MAX);
    let mut msg_scan = txn.scan(MessageRecord::TABLE, &msg_range).await?;
    let mut batch = RowBatch::new();
    let mut scratch = RowScratch::new();
    let mut migrated_msgs = Vec::new();
    while msg_scan.next_batch(&mut batch, 256).await? > 0 {
      for raw in batch.iter() {
        scratch.clear();
        let row = decode_static_row_with::<MessageRecord>(raw.val, &mut scratch)?;
        if row.account_id == account_id && old_thread_ids.contains(&row.thread_id) {
          migrated_msgs.push(row);
        }
      }
    }
    drop(msg_scan);

    for mut msg in migrated_msgs {
      let mod_seq = bump_email_mod_seq(sync, now_ms);
      sync.thread_state_mod_seq = mod_seq;
      msg.thread_id = chosen_thread_id;
      msg.mod_seq = mod_seq;
      let mut folder =
        ensure_target_folder_in_txn(txn, tenant_id, account_id, msg.folder_id, now_ms).await?;
      if mod_seq > folder.highest_mod_seq {
        folder.highest_mod_seq = mod_seq;
        folder.updated_ms = now_ms;
        MailFolderRecord::put(txn, &folder).await?;
      }
      MessageRecord::put(txn, &msg).await?;
    }

    let meta_start = MailMessageMetaRecordKey {
      tenant_id: tenant_id.get(),
      account_id,
      message_id: 0,
    }
    .to_handle()
    .into_vec();
    let meta_end = if let Some(next_acct) = account_id.checked_add(1) {
      MailMessageMetaRecordKey {
        tenant_id: tenant_id.get(),
        account_id: next_acct,
        message_id: 0,
      }
      .to_handle()
      .into_vec()
    } else {
      Vec::new()
    };
    let meta_range = RowRange::forward(shard, meta_start, meta_end, usize::MAX);
    let mut meta_scan = txn.scan(MailMessageMetaRecord::TABLE, &meta_range).await?;
    let mut migrated_metas = Vec::new();
    while meta_scan.next_batch(&mut batch, 256).await? > 0 {
      for raw in batch.iter() {
        scratch.clear();
        let row = decode_static_row_with::<MailMessageMetaRecord>(raw.val, &mut scratch)?;
        if row.account_id == account_id && old_thread_ids.contains(&row.thread_id) {
          migrated_metas.push(row);
        }
      }
    }
    drop(meta_scan);

    for mut meta in migrated_metas {
      meta.thread_id = chosen_thread_id;
      meta.updated_ms = now_ms;
      MailMessageMetaRecord::put(txn, &meta).await?;
    }
    Ok(())
  }

  /// Resolves or merges a thread equivalence class inside `txn` and persists [`MailMessageMetaRecord`].
  pub(crate) async fn assign_thread_and_meta_in_txn(
    &self,
    txn: &mut KvRelTxn<S>,
    sync: &mut MailSyncStateRecord,
    req: &ThreadAssignReq<'_>,
  ) -> Result<u64> {
    let meta = thread_meta_from_req(req);
    let mut candidate_ids: Vec<String> = Vec::with_capacity(meta.references_li.len() + 2);
    if !meta.message_id_norm.is_empty() {
      candidate_ids.push(meta.message_id_norm.clone());
    }
    if !meta.in_reply_to_norm.is_empty() && !candidate_ids.contains(&meta.in_reply_to_norm) {
      candidate_ids.push(meta.in_reply_to_norm.clone());
    }
    for r in &meta.references_li {
      if !candidate_ids.contains(r) {
        candidate_ids.push(r.clone());
      }
    }

    let mut found_thread_ids: Vec<u64> = Vec::new();
    for cid in &candidate_ids {
      let key = MailThreadRecordKey {
        tenant_id: req.tenant_id.get(),
        account_id: req.account_id,
        msg_id_norm: cid.clone(),
      };
      if let Some(existing) = MailThreadRecord::get(txn, &key).await?
        && !found_thread_ids.contains(&existing.thread_id)
      {
        found_thread_ids.push(existing.thread_id);
      }
    }
    let chosen_thread_id = found_thread_ids
      .iter()
      .copied()
      .min()
      .unwrap_or(req.message_id);
    let old_thread_ids: Vec<u64> = found_thread_ids
      .into_iter()
      .filter(|&tid| tid != chosen_thread_id)
      .collect();
    if !old_thread_ids.is_empty() {
      self
        .merge_thread_clusters_in_txn(
          txn,
          sync,
          &ThreadMergeCtx {
            tenant_id: req.tenant_id,
            account_id: req.account_id,
            chosen_thread_id,
            old_thread_ids: &old_thread_ids,
            now_ms: req.internal_date_ms,
          },
        )
        .await?;
    }

    for cid in candidate_ids {
      let key = MailThreadRecordKey {
        tenant_id: req.tenant_id.get(),
        account_id: req.account_id,
        msg_id_norm: cid.clone(),
      };
      let should_put = match MailThreadRecord::get(txn, &key).await? {
        None => true,
        Some(prev) => prev.thread_id != chosen_thread_id,
      };
      if should_put {
        let row = MailThreadRecord {
          account_id: req.account_id,
          msg_id_norm: cid,
          tenant_id: req.tenant_id.get(),
          thread_id: chosen_thread_id,
          subject_base: meta.subject_base.clone(),
          updated_ms: req.internal_date_ms,
        };
        MailThreadRecord::put(txn, &row).await?;
      }
    }

    let env_summary = icode::encode(&(req.subject, meta.message_id_norm.as_str(), meta.sent_at_ms));
    let body_summary = icode::encode(&(req.attachment_cnt, req.raw_size_byte));
    let meta_row = MailMessageMetaRecord {
      account_id: req.account_id,
      message_id: req.message_id,
      tenant_id: req.tenant_id.get(),
      internal_date_ms: req.internal_date_ms,
      sent_at_ms: meta.sent_at_ms,
      save_date_ms: req.internal_date_ms,
      thread_id: chosen_thread_id,
      subject_base: meta.subject_base,
      message_id_norm: meta.message_id_norm,
      in_reply_to_norm: meta.in_reply_to_norm,
      references_raw: icode::encode(&meta.references_li),
      envelope_compact: env_summary,
      bodystructure_compact: body_summary,
      updated_ms: req.internal_date_ms,
    };
    MailMessageMetaRecord::put(txn, &meta_row).await?;
    Ok(chosen_thread_id)
  }

  /// Loads the extended metadata row for one message when populated.
  pub async fn get_message_meta(
    &self,
    tenant_id: TenantId,
    account_id: u64,
    message_id: u64,
  ) -> Result<Option<MailMessageMetaRecord>> {
    let txn = self
      .begin_for(tenant_id, MailMessageMetaRecord::TABLE)
      .await?;
    let key = MailMessageMetaRecordKey {
      tenant_id: tenant_id.get(),
      account_id,
      message_id,
    };
    let row_res = MailMessageMetaRecord::get(&txn, &key).await;
    let _ = txn.rollback().await;
    Ok(row_res?)
  }

  /// Lazily populates [`MailMessageMetaRecord`] and updates `MessageRecord.thread_id` plus `mod_seq` if changed.
  pub async fn ensure_message_meta(
    &self,
    tenant_id: TenantId,
    account_id: u64,
    message_id: u64,
  ) -> Result<MailMessageMetaRecord> {
    if let Some(existing) = self
      .get_message_meta(tenant_id, account_id, message_id)
      .await?
    {
      return Ok(existing);
    }
    let Some(msg) = self.get_message(tenant_id, account_id, message_id).await? else {
      return Err(Error::NotFound);
    };
    let raw_eml = self
      .read_message_raw(tenant_id, account_id, message_id)
      .await?;
    let mut txn = self
      .begin_for(tenant_id, MailMessageMetaRecord::TABLE)
      .await?;
    let stage_res: Result<()> = async {
      let mut sync =
        load_or_init_sync_state_in_txn(&mut txn, tenant_id, account_id, msg.internal_date_ms)
          .await?;
      let prev_mod_seq = sync.last_mod_seq;
      let thread_id = self
        .assign_thread_and_meta_in_txn(
          &mut txn,
          &mut sync,
          &ThreadAssignReq {
            tenant_id,
            account_id,
            message_id,
            attachment_cnt: msg.attachment_cnt,
            raw_size_byte: msg.raw_size_byte,
            raw_eml: &raw_eml,
            parsed_mail: None,
            rfc_message_id: &msg.rfc_message_id,
            subject: &msg.subject,
            internal_date_ms: msg.internal_date_ms,
          },
        )
        .await?;
      if msg.thread_id != thread_id {
        let key = MessageRecordKey {
          tenant_id: tenant_id.get(),
          account_id,
          message_id,
        };
        if let Some(mut fresh) = MessageRecord::get(&txn, &key).await? {
          let mod_seq = bump_email_mod_seq(&mut sync, msg.internal_date_ms);
          sync.thread_state_mod_seq = mod_seq;
          fresh.thread_id = thread_id;
          fresh.mod_seq = mod_seq;
          let mut folder = ensure_target_folder_in_txn(
            &mut txn,
            tenant_id,
            account_id,
            fresh.folder_id,
            msg.internal_date_ms,
          )
          .await?;
          if mod_seq > folder.highest_mod_seq {
            folder.highest_mod_seq = mod_seq;
            folder.updated_ms = msg.internal_date_ms;
            MailFolderRecord::put(&mut txn, &folder).await?;
          }
          MessageRecord::put(&mut txn, &fresh).await?;
        }
      }
      if sync.last_mod_seq != prev_mod_seq {
        MailSyncStateRecord::put(&mut txn, &sync).await?;
      }
      Ok(())
    }
    .await;
    if let Err(err) = stage_res {
      let _ = txn.rollback().await;
      return Err(err);
    }
    txn.commit().await?;
    self
      .get_message_meta(tenant_id, account_id, message_id)
      .await?
      .ok_or(Error::NotFound)
  }

  /// Lists normalized `Message-ID` thread entries assigned to `thread_id` within `account_id`.
  pub async fn list_thread_anchors(
    &self,
    tenant_id: TenantId,
    account_id: u64,
    thread_id: u64,
  ) -> Result<Vec<MailThreadRecord>> {
    let txn = self.begin_for(tenant_id, MailThreadRecord::TABLE).await?;
    let res: Result<Vec<MailThreadRecord>> = async {
      let shard = ShardKey::from_u64(tenant_id.get());
      let key_li = [
        Datum::Uint8(tenant_id.get()),
        Datum::Uint8(account_id),
        Datum::Uint8(thread_id),
      ];
      let handle_li = self
        .rel
        .lookup(
          &txn,
          MailThreadRecord::TABLE,
          &shard,
          THREAD_IDX_ID,
          &key_li,
        )
        .await?;
      let mut out = Vec::with_capacity(handle_li.len());
      for handle in handle_li {
        let mut decoded = MailThreadRecordKey::decode(handle.as_slice())?;
        decoded.tenant_id = tenant_id.get();
        if let Some(row) = MailThreadRecord::get(&txn, &decoded).await?
          && row.account_id == account_id
          && row.thread_id == thread_id
        {
          out.push(row);
        }
      }
      out.sort_by(|a, b| a.msg_id_norm.cmp(&b.msg_id_norm));
      Ok(out)
    }
    .await;
    let _ = txn.rollback().await;
    res
  }
}
