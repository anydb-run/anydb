//! Static `rel` table definitions for custom keywords, extended message metadata, and threads (`ML28`).

use anydb_spi_rel::{StaticTable, TableSchema};
use rel_derive::RelTable;

use crate::error::{Error, Result};

/// Maximum custom keyword slots tracked per account (`MessageRecord.keyword_mask` width).
pub const MAX_CUSTOM_KEYWORDS: usize = 64;

/// Per-account custom keyword dictionary mapping names to `keyword_mask` bit slots (`mail_keyword_dict`, id 50).
#[derive(Debug, Clone, PartialEq, Eq, Default, RelTable)]
#[rel_table(
  id = 50,
  name = "mail_keyword_dict",
  shard_by = "tenant_id",
  pk = ["account_id", "slot"],
  cdc = "none",
  write_policy = "control_plane_only"
)]
#[rel_index(
  id = 1,
  name = "idx_mail_keyword_name",
  cols = ["tenant_id", "account_id", "keyword_norm"],
  unique = true
)]
pub struct MailKeywordDictRecord {
  /// Owning account identifier.
  pub account_id: u64,
  /// Bit index `0..64` inside `MessageRecord.keyword_mask`.
  pub slot: u8,
  /// Owning tenant identifier.
  pub tenant_id: u64,
  /// Display keyword preserved as registered (e.g. `$Important`).
  pub keyword: String,
  /// Normalized lowercase keyword for case-insensitive lookup.
  pub keyword_norm: String,
  /// Creation timestamp in milliseconds.
  pub created_ms: u64,
}

/// Extended per-message IMAP/JMAP metadata populated lazily or on ingest (`mail_message_meta`, id 51).
#[derive(Debug, Clone, PartialEq, Eq, Default, RelTable)]
#[rel_table(
  id = 51,
  name = "mail_message_meta",
  shard_by = "tenant_id",
  pk = ["account_id", "message_id"],
  cdc = "none",
  write_policy = "control_plane_only"
)]
pub struct MailMessageMetaRecord {
  /// Owning account identifier.
  pub account_id: u64,
  /// Owning message identifier.
  pub message_id: u64,
  /// Owning tenant identifier.
  pub tenant_id: u64,
  /// IMAP `INTERNALDATE` / arrival timestamp in milliseconds.
  pub internal_date_ms: u64,
  /// Header `Date` timestamp in milliseconds (or `internal_date_ms` fallback).
  pub sent_at_ms: u64,
  /// Folder save timestamp in milliseconds (`SAVEDATE`, updated on move).
  pub save_date_ms: u64,
  /// Assigned thread identifier.
  pub thread_id: u64,
  /// Normalized base subject stripped of `Re:`/`Fwd:`/`[tag]` prefixes (`RFC 5256`).
  pub subject_base: String,
  /// Normalized `Message-ID` token (without angle brackets, lowercase).
  pub message_id_norm: String,
  /// Normalized `In-Reply-To` token when present.
  pub in_reply_to_norm: String,
  /// Compact `icode`-encoded normalized `References` tokens (`Vec<String>`).
  pub references_raw: Vec<u8>,
  /// Compact pre-encoded IMAP `ENVELOPE` summary (`icode` payload).
  pub envelope_compact: Vec<u8>,
  /// Compact pre-encoded IMAP `BODYSTRUCTURE` summary (`icode` payload).
  pub bodystructure_compact: Vec<u8>,
  /// Last update timestamp in milliseconds.
  pub updated_ms: u64,
}

impl MailMessageMetaRecord {
  /// Decodes normalized RFC 5322 `References` Message-ID tokens.
  pub fn references_li(&self) -> Result<Vec<String>> {
    if self.references_raw.is_empty() {
      return Ok(Vec::new());
    }
    icode::decode(&self.references_raw).map_err(|_| Error::InvalidRow("meta references decode"))
  }
}

/// Thread anchor mapping normalized RFC `Message-ID` tokens to a stable `thread_id` (`mail_thread`, id 52).
#[derive(Debug, Clone, PartialEq, Eq, Default, RelTable)]
#[rel_table(
  id = 52,
  name = "mail_thread",
  shard_by = "tenant_id",
  pk = ["account_id", "msg_id_norm"],
  cdc = "none",
  write_policy = "control_plane_only"
)]
#[rel_index(
  id = 1,
  name = "idx_mail_thread_id",
  cols = ["tenant_id", "account_id", "thread_id"],
  unique = false
)]
pub struct MailThreadRecord {
  /// Owning account identifier.
  pub account_id: u64,
  /// Normalized RFC `Message-ID` (lowercase, angle brackets removed).
  pub msg_id_norm: String,
  /// Owning tenant identifier.
  pub tenant_id: u64,
  /// Canonical thread identifier assigned to this `Message-ID` chain.
  pub thread_id: u64,
  /// Normalized base subject associated with the thread root.
  pub subject_base: String,
  /// Last update timestamp in milliseconds.
  pub updated_ms: u64,
}

/// Static schema constants for keyword, message meta, and thread tables (50..=52).
pub const MAIL_KEYWORD_DICT_SCHEMA: TableSchema = MailKeywordDictRecord::SCHEMA;
pub const MAIL_MESSAGE_META_SCHEMA: TableSchema = MailMessageMetaRecord::SCHEMA;
pub const MAIL_THREAD_SCHEMA: TableSchema = MailThreadRecord::SCHEMA;

/// Domain pending state expired after 7 days without verification (`next_check_ms = 0`).
pub const VERIFY_EXPIRED: u8 = 4;

/// Verification trigger kind: periodic patrol.
pub const TRIGGER_KIND_SCHEDULED: u8 = 1;
/// Verification trigger kind: user manual refresh.
pub const TRIGGER_KIND_MANUAL: u8 = 2;
/// Verification trigger kind: automatic 5m/15m/30m follow-up after manual refresh.
pub const TRIGGER_KIND_FOLLOWUP: u8 = 3;
/// Verification trigger kind: initial binding fast-window check.
pub const TRIGGER_KIND_BINDING: u8 = 4;

/// 16-bucket distributed DNS verification due queue (`mail_verify_queue`, id 57).
#[derive(Debug, Clone, PartialEq, Eq, Default, RelTable)]
#[rel_table(
  id = 57,
  name = "mail_verify_queue",
  shard_by = "bucket_id",
  pk = ["due_ms", "tenant_id", "domain_id"],
  cdc = "none",
  write_policy = "control_plane_only"
)]
pub struct MailVerifyQueueRecord {
  /// Hash bucket (`0..16`) derived from `domain_id`.
  pub bucket_id: u8,
  /// Due check timestamp in milliseconds (always `> 0`; `next_check_ms == 0` is never enqueued).
  pub due_ms: u64,
  /// Owning tenant identifier.
  pub tenant_id: u64,
  /// Target domain identifier.
  pub domain_id: u64,
}

/// Static schema descriptor for `mail_verify_queue` (id 57).
pub const MAIL_VERIFY_QUEUE_SCHEMA: TableSchema = MailVerifyQueueRecord::SCHEMA;
