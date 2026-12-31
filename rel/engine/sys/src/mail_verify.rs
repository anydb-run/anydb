//! Shared mail domain verification record and queue bucket contract.
//!
//! The mail control plane owns `mail_domain_check` and `mail_verify_queue`,
//! while the DNS verification frontend reads and updates them through the
//! generic relational row interface. Both sides reference these definitions so
//! the domain-check row layout and queue bucket mapping have a single source.

use anydb_spi_rel::{
  Handle, RelErr, RelKey, RelResult, RelRow, RelStaticTable, RelTxn, RowBuilder, ShardKey,
  StaticTable, TableSchema, static_row_aad_key,
};
use anydb_spi_type::{KeyspaceId, RowKeyAad, TableId};
use rel_derive::RelTable;

/// Number of hash-sharded verification queue buckets (`0..16`).
pub const VERIFY_QUEUE_BUCKET_CNT: u8 = 16;

/// Maps `domain_id` onto one of the 16 verification queue buckets (`hash(domain_id) % 16`).
#[inline]
#[must_use]
pub const fn verify_queue_bucket(domain_id: u64) -> u8 {
  (anydb_base::splitmix64(domain_id) % (VERIFY_QUEUE_BUCKET_CNT as u64)) as u8
}

/// High-frequency domain verification state (`mail_domain_check`, id 33).
#[derive(Debug, Clone, PartialEq, Eq, Default, RelTable)]
#[rel_table(
  id = 33,
  name = "mail_domain_check",
  shard_by = "tenant_id",
  pk = "domain_id",
  cdc = "none",
  write_policy = "control_plane_only"
)]
#[rel_index(
  id = 1,
  name = "idx_mail_domain_check_next",
  cols = ["tenant_id", "next_check_ms"],
  unique = false
)]
pub struct DomainCheckRecord {
  /// Domain identifier.
  pub domain_id: u64,
  /// Owning tenant identifier.
  pub tenant_id: u64,
  /// Inbound receive gate verification state (`VERIFY_PENDING`..`VERIFY_SUSPENDED`).
  pub recv_verify_state: u8,
  /// Whether inbound receiving is allowed.
  pub recv_gate_ok: bool,
  /// Consecutive inbound MX/ownership failure count.
  pub recv_fail_cnt: u16,
  /// Inbound receive grace deadline before suspension.
  pub recv_grace_until_ms: u64,
  /// Outbound send gate verification state (`VERIFY_PENDING`..`VERIFY_SUSPENDED`).
  pub send_verify_state: u8,
  /// Whether outbound sending is allowed.
  pub send_gate_ok: bool,
  /// Consecutive outbound DKIM/RP/SPF/DMARC/ownership failure count.
  pub send_fail_cnt: u16,
  /// Outbound send grace deadline before suspension.
  pub send_grace_until_ms: u64,
  /// Whether ownership proof passed.
  pub ownership_ok: bool,
  /// DKIM slot 1 presence/check state.
  pub dkim_s1_ok: bool,
  /// DKIM slot 2 presence/check state.
  pub dkim_s2_ok: bool,
  /// Reverse PTR state.
  pub rp_ok: bool,
  /// SPF state.
  pub spf_ok: bool,
  /// DMARC state.
  pub dmarc_ok: bool,
  /// MX state.
  pub mx_ok: bool,
  /// SPF lookup count.
  pub spf_lookup_cnt: u8,
  /// Next scheduled check timestamp.
  pub next_check_ms: u64,
  /// Last check result code.
  pub last_check_code: u16,
  /// Last check timestamp.
  pub last_check_ms: u64,
  /// Start of the current 1-hour manual refresh rate-limit window.
  pub manual_window_start_ms: u64,
  /// Manual refresh count consumed inside `manual_window_start_ms`.
  pub manual_refresh_cnt: u16,
  /// Timestamp of the latest manual refresh probe.
  pub last_manual_refresh_ms: u64,
  /// Remaining automatic follow-up checks (`3 -> 2 -> 1 -> 0`) after an incomplete manual refresh.
  pub followup_remaining: u8,
  /// First timestamp when this domain entered `VERIFY_PENDING`.
  pub pending_since_ms: u64,
  /// Trigger source discriminant (`TRIGGER_KIND_*`).
  pub last_trigger_kind: u8,
  /// Diagnostic expected-vs-actual summary recorded for failing DNS checks.
  pub last_err_detail: String,
  /// Lease owner node identifier while a patrol instance is verifying this domain (`0` = none).
  pub lease_owner: u64,
  /// Lease expiration timestamp in milliseconds (`0` = none).
  pub lease_until_ms: u64,
}

/// Static schema descriptor for `mail_domain_check` (id 33).
pub const MAIL_DOMAIN_CHECK_SCHEMA: TableSchema = DomainCheckRecord::SCHEMA;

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

/// Static table identifier for `mail_verify_queue` (id 57).
pub const MAIL_VERIFY_QUEUE_TABLE_ID: TableId = MailVerifyQueueRecord::SCHEMA.table_id;

/// Normalizes a domain verification due timestamp (`0` and `u64::MAX` both mean unscheduled).
#[inline]
#[must_use]
pub const fn normalize_verify_due_ms(due_ms: u64) -> u64 {
  if due_ms == u64::MAX { 0 } else { due_ms }
}

/// Normalized delete/upsert transition plan for `mail_verify_queue` (id 57).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VerifyQueueSyncPlan {
  /// Old queue key to remove when the previous due timestamp was scheduled.
  pub remove_key: Option<MailVerifyQueueRecordKey>,
  /// New queue row to upsert when the next due timestamp is scheduled.
  pub put_row: Option<MailVerifyQueueRecord>,
}

impl VerifyQueueSyncPlan {
  /// Builds the delete/upsert transition plan for `(tenant_id, domain_id)` from `old_due_ms`
  /// to `new_due_ms`, returning `None` when the normalized schedule is unchanged.
  #[must_use]
  pub fn build(tenant_id: u64, domain_id: u64, old_due_ms: u64, new_due_ms: u64) -> Option<Self> {
    let prev_due = normalize_verify_due_ms(old_due_ms);
    let next_due = normalize_verify_due_ms(new_due_ms);
    if prev_due == next_due {
      return None;
    }
    let bucket_id = verify_queue_bucket(domain_id);
    Some(Self {
      remove_key: (prev_due > 0).then_some(MailVerifyQueueRecordKey {
        bucket_id,
        due_ms: prev_due,
        tenant_id,
        domain_id,
      }),
      put_row: (next_due > 0).then_some(MailVerifyQueueRecord {
        bucket_id,
        due_ms: next_due,
        tenant_id,
        domain_id,
      }),
    })
  }
}

impl MailVerifyQueueRecord {
  /// Encodes this queue entry as `(shard, handle, payload)` bound to its physical location AAD.
  pub fn encode_row(&self) -> RelResult<(ShardKey, Handle, Vec<u8>)> {
    let key = self.key();
    let shard = key.shard_key();
    let handle = key.to_handle();
    let aad_key = static_row_aad_key(
      MAIL_VERIFY_QUEUE_TABLE_ID,
      shard.as_slice(),
      handle.as_slice(),
    )?;
    let mut val = Vec::new();
    let mut builder =
      RowBuilder::new_with_aad(&mut val, RowKeyAad::new(KeyspaceId::default(), &aad_key));
    self.encode(&mut builder)?;
    Ok((shard, handle, val))
  }
}

/// Removes one entry from `mail_verify_queue` (id 57), treating missing rows as idempotent no-ops.
pub async fn remove_verify_queue_key<T: RelTxn>(
  txn: &mut T,
  key: &MailVerifyQueueRecordKey,
) -> RelResult<()> {
  match MailVerifyQueueRecord::remove(txn, key).await {
    Ok(()) | Err(RelErr::NotFound(_)) => Ok(()),
    Err(err) => Err(err),
  }
}

/// Atomically moves a domain's scheduled due timestamp inside `mail_verify_queue` (id 57).
///
/// Timestamps of `0` or `u64::MAX` mean unscheduled and are never inserted so cold or
/// expired domains consume zero queue scan work.
pub async fn sync_verify_queue_in_txn<T: RelTxn>(
  txn: &mut T,
  tenant_id: u64,
  domain_id: u64,
  old_due_ms: u64,
  new_due_ms: u64,
) -> RelResult<()> {
  let Some(plan) = VerifyQueueSyncPlan::build(tenant_id, domain_id, old_due_ms, new_due_ms) else {
    return Ok(());
  };
  if let Some(old_key) = &plan.remove_key {
    remove_verify_queue_key(txn, old_key).await?;
  }
  if let Some(row) = &plan.put_row {
    MailVerifyQueueRecord::put(txn, row).await?;
  }
  Ok(())
}
