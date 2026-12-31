//! Static `rel` table definitions for per-account `mod_seq` watermarks and deleted/moved tombstones (`ML28`).

use anydb_spi_rel::{StaticTable, TableSchema};
use rel_derive::RelTable;

/// Initial baseline `last_mod_seq` on account creation so the first mutation allocates `mod_seq = 2`.
pub const INITIAL_MOD_SEQ_FLOOR: u64 = 1;

/// Per-account monotonic sync watermark (`mail_sync_state`, id 48).
#[derive(Debug, Clone, PartialEq, Eq, Default, RelTable)]
#[rel_table(
  id = 48,
  name = "mail_sync_state",
  shard_by = "tenant_id",
  pk = "account_id",
  cdc = "none",
  write_policy = "control_plane_only"
)]
pub struct MailSyncStateRecord {
  /// Owning account identifier.
  pub account_id: u64,
  /// Owning tenant identifier.
  pub tenant_id: u64,
  /// Strictly monotonic account-level modification sequence (`>= 1`; message mutations start at `2`).
  pub last_mod_seq: u64,
  /// Highest pruned `mod_seq` watermark for vanished tombstones (`0` when unpruned).
  pub highest_deleted_mod_seq: u64,
  /// JMAP `Email/changes` watermark (`last_mod_seq` at last email mutation).
  pub email_state_mod_seq: u64,
  /// JMAP `Mailbox/changes` watermark (`last_mod_seq` at last folder mutation).
  pub mailbox_state_mod_seq: u64,
  /// JMAP `Thread/changes` watermark (`last_mod_seq` at last thread mutation).
  pub thread_state_mod_seq: u64,
  /// Next custom folder identifier (`>= FIRST_CUSTOM_FOLDER_ID`).
  pub next_folder_id: u32,
  /// Last update timestamp in milliseconds.
  pub updated_ms: u64,
}

/// Tombstone row recording expunged or moved messages for IMAP `VANISHED` / JMAP `destroyed` (`mail_vanished`, id 49).
#[derive(Debug, Clone, PartialEq, Eq, Default, RelTable)]
#[rel_table(
  id = 49,
  name = "mail_vanished",
  shard_by = "tenant_id",
  pk = ["account_id", "mod_seq", "message_id"],
  cdc = "none",
  write_policy = "control_plane_only"
)]
#[rel_index(
  id = 1,
  name = "idx_mail_vanished_folder",
  cols = ["tenant_id", "account_id", "folder_id", "mod_seq", "mailbox_uid"],
  unique = false
)]
pub struct MailVanishedRecord {
  /// Owning account identifier.
  pub account_id: u64,
  /// Modification sequence at deletion or move-out.
  pub mod_seq: u64,
  /// Expunged or moved `message_id`.
  pub message_id: u64,
  /// Owning tenant identifier.
  pub tenant_id: u64,
  /// Folder identifier from which `(uid_validity, mailbox_uid)` disappeared.
  pub folder_id: u32,
  /// Folder `UIDVALIDITY` snapshot when vanished.
  pub uid_validity: u32,
  /// UID within `folder_id` that disappeared (`IMAP VANISHED`).
  pub mailbox_uid: u64,
  /// Removal timestamp in milliseconds.
  pub vanished_ms: u64,
}

/// Static schema constant for `mail_sync_state` (id 48).
pub const MAIL_SYNC_STATE_SCHEMA: TableSchema = MailSyncStateRecord::SCHEMA;
/// Static schema constant for `mail_vanished` (id 49).
pub const MAIL_VANISHED_SCHEMA: TableSchema = MailVanishedRecord::SCHEMA;
