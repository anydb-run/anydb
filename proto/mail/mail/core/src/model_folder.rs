//! Static `rel` table definition and constants for per-account IMAP/JMAP mail folders (`ML28`).

use anydb_spi_rel::{StaticTable, TableSchema};
use rel_derive::RelTable;

/// System `Inbox` folder identifier.
pub const FOLDER_INBOX: u32 = 1;
/// System `Sent` folder identifier.
pub const FOLDER_SENT: u32 = 2;
/// System `Drafts` folder identifier.
pub const FOLDER_DRAFTS: u32 = 3;
/// System `Junk` folder identifier (aligned with `FOLDER_JUNK_QUARANTINE`).
pub const FOLDER_JUNK: u32 = 4;
/// System `Trash` folder identifier.
pub const FOLDER_TRASH: u32 = 5;
/// System `Archive` folder identifier.
pub const FOLDER_ARCHIVE: u32 = 6;
/// First per-account custom folder identifier.
pub const FIRST_CUSTOM_FOLDER_ID: u32 = 100;

/// Folder special-use bit: no special role.
pub const SPECIAL_USE_NONE: u16 = 0;
/// Folder special-use bit: `\Inbox` / JMAP `inbox`.
pub const SPECIAL_USE_INBOX: u16 = 1 << 0;
/// Folder special-use bit: `\Sent` / JMAP `sent`.
pub const SPECIAL_USE_SENT: u16 = 1 << 1;
/// Folder special-use bit: `\Drafts` / JMAP `drafts`.
pub const SPECIAL_USE_DRAFTS: u16 = 1 << 2;
/// Folder special-use bit: `\Junk` / JMAP `junk`.
pub const SPECIAL_USE_JUNK: u16 = 1 << 3;
/// Folder special-use bit: `\Trash` / JMAP `trash`.
pub const SPECIAL_USE_TRASH: u16 = 1 << 4;
/// Folder special-use bit: `\Archive` / JMAP `archive`.
pub const SPECIAL_USE_ARCHIVE: u16 = 1 << 5;
/// Folder special-use bit: `\All`.
pub const SPECIAL_USE_ALL: u16 = 1 << 6;
/// Folder special-use bit: `\Flagged`.
pub const SPECIAL_USE_FLAGGED: u16 = 1 << 7;

/// Standard IMAP system flag bit: `\Seen`.
pub const MSG_FLAG_SEEN: u32 = 1 << 0;
/// Standard IMAP system flag bit: `\Answered`.
pub const MSG_FLAG_ANSWERED: u32 = 1 << 1;
/// Standard IMAP system flag bit: `\Flagged`.
pub const MSG_FLAG_FLAGGED: u32 = 1 << 2;
/// Standard IMAP system flag bit: `\Deleted`.
pub const MSG_FLAG_DELETED: u32 = 1 << 3;
/// Standard IMAP system flag bit: `\Draft`.
pub const MSG_FLAG_DRAFT: u32 = 1 << 4;
/// Reserved policy flag bit: `$Junk` / DMARC quarantine (`1 << 4` is `Draft` in IMAP; `1 << 5` avoids collision while preserving `FLAG_DMARC_QUARANTINE`).
pub const MSG_FLAG_JUNK: u32 = 1 << 5;

/// Blob locator kind: standard mailbox stored body (`G00` reservation).
pub const BLOB_KIND_MAILBOX: u8 = 0;
/// Blob locator kind: independent staging/upload object (`G00` reservation).
pub const BLOB_KIND_STAGING: u8 = 1;

/// Per-account mailbox folder state (`mail_folder`, id 47).
#[derive(Debug, Clone, PartialEq, Eq, Default, RelTable)]
#[rel_table(
  id = 47,
  name = "mail_folder",
  shard_by = "tenant_id",
  pk = ["account_id", "folder_id"],
  cdc = "none",
  write_policy = "control_plane_only"
)]
#[rel_index(
  id = 1,
  name = "idx_mail_folder_name",
  cols = ["tenant_id", "account_id", "parent_id", "name_norm"],
  unique = true
)]
pub struct MailFolderRecord {
  /// Owning account identifier.
  pub account_id: u64,
  /// Folder identifier within the account (`1..=6` system, `>= 100` custom).
  pub folder_id: u32,
  /// Owning tenant identifier.
  pub tenant_id: u64,
  /// Parent folder identifier (`0` denotes root level).
  pub parent_id: u32,
  /// Display folder name.
  pub name: String,
  /// Case-folded normalized folder name.
  pub name_norm: String,
  /// RFC 6154 / JMAP role bitmask (`SPECIAL_USE_*`).
  pub special_use_mask: u16,
  /// Subscription visibility for IMAP `LSUB` / `LIST (SUBSCRIBED)` and JMAP `isSubscribed`.
  pub subscribed: bool,
  /// Per-folder immutable IMAP `UIDVALIDITY` (`>= 1`).
  pub uid_validity: u32,
  /// Per-folder strictly monotonic IMAP `UIDNEXT` (`>= 1`).
  pub next_uid: u64,
  /// Per-folder highest modification sequence (`CONDSTORE` / `QRESYNC`).
  pub highest_mod_seq: u64,
  /// Total messages currently in this folder (`IMAP EXISTS` / JMAP `totalEmails`).
  pub total_cnt: u64,
  /// Unseen messages currently in this folder (`IMAP UNSEEN` / JMAP `unreadEmails`).
  pub unread_cnt: u64,
  /// Cumulative quota storage bytes inside this folder.
  pub size_byte: u64,
  /// Whether this row is a built-in protected system folder.
  pub is_system: bool,
  /// Creation timestamp in milliseconds.
  pub created_ms: u64,
  /// Last update timestamp in milliseconds.
  pub updated_ms: u64,
}

/// Default system folder descriptor `(folder_id, name, special_use_mask)`.
pub const DEFAULT_SYSTEM_FOLDERS: &[(u32, &str, u16)] = &[
  (FOLDER_INBOX, "Inbox", SPECIAL_USE_INBOX),
  (FOLDER_SENT, "Sent", SPECIAL_USE_SENT),
  (FOLDER_DRAFTS, "Drafts", SPECIAL_USE_DRAFTS),
  (FOLDER_JUNK, "Junk", SPECIAL_USE_JUNK),
  (FOLDER_TRASH, "Trash", SPECIAL_USE_TRASH),
  (FOLDER_ARCHIVE, "Archive", SPECIAL_USE_ARCHIVE),
];

/// Static schema constant for `mail_folder` (id 47).
pub const MAIL_FOLDER_SCHEMA: TableSchema = MailFolderRecord::SCHEMA;
