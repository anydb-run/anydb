//! RFC 5256 base-subject normalization, header thread linkage (`mail_thread`), and lazy message metadata (`ML28`).

use core::str::from_utf8;

use anydb_spi_kv::KvStore;
use anydb_spi_obj::ObjStore;
use anydb_spi_rel::{RelIndex, RelKey, RelRow, RelStaticTable, RelTxn};
use anydb_spi_type::{Datum, IndexId, TenantId};
use anydb_store::KvRelTxn;

use crate::{
  error::{Error, Result},
  model::{MessageRecord, MessageRecordKey},
  model_meta::{
    MailMessageMetaRecord, MailMessageMetaRecordKey, MailThreadRecord, MailThreadRecordKey,
  },
  platform::MailPlane,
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
  pub rfc_message_id: &'a str,
  pub subject: &'a str,
  pub internal_date_ms: u64,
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
    if s.len() == before && lower.starts_with("re[")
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
  let clean = raw
    .split_once(',')
    .map_or(raw, |(_, rest)| rest)
    .trim();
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
    if tz_str.starts_with('-') { -total } else { total }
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
  u64::try_from(secs.max(0)).ok().map(|s| s.saturating_mul(1_000))
}

/// Resolves or creates a thread cluster inside `txn` and persists [`MailMessageMetaRecord`].
pub(crate) async fn assign_thread_and_meta_in_txn<S: KvStore>(
  txn: &mut KvRelTxn<S>,
  req: &ThreadAssignReq<'_>,
) -> Result<u64> {
  let meta = parse_thread_headers(
    req.raw_eml,
    req.subject,
    req.rfc_message_id,
    req.internal_date_ms,
  );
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

  let mut thread_id: Option<u64> = None;
  for cid in &candidate_ids {
    let key = MailThreadRecordKey {
      tenant_id: req.tenant_id.get(),
      account_id: req.account_id,
      msg_id_norm: cid.clone(),
    };
    if let Some(existing) = MailThreadRecord::get(txn, &key).await? {
      thread_id = Some(thread_id.map_or(existing.thread_id, |cur| cur.min(existing.thread_id)));
    }
  }
  let chosen_thread_id = thread_id.unwrap_or(req.message_id);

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

impl<S: KvStore + Clone, O: ObjStore> MailPlane<S, O> {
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
    Ok(MailMessageMetaRecord::get(&txn, &key).await?)
  }

  /// Lazily populates [`MailMessageMetaRecord`] and updates `MessageRecord.thread_id` if missing.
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
    let thread_id = assign_thread_and_meta_in_txn(
      &mut txn,
      &ThreadAssignReq {
        tenant_id,
        account_id,
        message_id,
        attachment_cnt: msg.attachment_cnt,
        raw_size_byte: msg.raw_size_byte,
        raw_eml: &raw_eml,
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
        fresh.thread_id = thread_id;
        MessageRecord::put(&mut txn, &fresh).await?;
      }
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
    let key_li = [
      Datum::Uint8(tenant_id.get()),
      Datum::Uint8(account_id),
      Datum::Uint8(thread_id),
    ];
    let handle_li = self
      .rel
      .lookup(&txn, MailThreadRecord::TABLE, THREAD_IDX_ID, &key_li)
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
}
