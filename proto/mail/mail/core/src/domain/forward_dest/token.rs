//! Global forward token verification, prefetch-safe lookup, and atomic consumption
//! backed by `mail_forward_token_idx` (58).

use anydb_base::crypto::{ct_eq, sha256};
use anydb_spi_kv::{KvStore, WriteCond};
use anydb_spi_obj::ObjStore;
use anydb_spi_rel::{
  RelRow, RelScan, RelStaticTable, RelTxn, RowBatch, RowRange, ShardKey, colocated_tenant_tag_key,
  decode_static_row_at,
  ordkey::{encode_bytes_prefix, prefix_end},
};
use anydb_spi_type::{RowScratch, TenantId};
use anydb_store::KvRelTxn;
use smtp_codec::split_mailbox_norm;

use super::super::{finish_read, finish_write};
use crate::{
  error::{Error, Result},
  model::{MailDailyQuotaRecord, MailDailyQuotaRecordKey},
  model_forward::{
    FWD_DEST_EXPIRED, FWD_DEST_PENDING, FWD_DEST_REVOKED, FWD_DEST_VERIFIED,
    FWD_MAX_RESEND_PER_WINDOW, FWD_MAX_TENANT_ADDS_PER_DAY, FWD_OPTOUT_COOLDOWN_MS,
    FWD_OPTOUT_TOKEN_TTL_MS, FWD_RESEND_COOLDOWN_MS, FWD_RESEND_WINDOW_MS, FWD_REVOKE_NONE,
    FWD_REVOKE_OPTOUT, FWD_TOKEN_CONFIRM, FWD_TOKEN_OPTOUT, FWD_TOKEN_TTL_MS,
    MailForwardDestRecord, MailForwardDestRecordKey, MailForwardTokenIdxRecord,
    MailForwardTokenIdxRecordKey,
  },
  platform::MailPlane,
  quota::utc_day_bucket,
  reclaim::FORWARD_RATE_KEY_PREFIX,
};

/// Internal `mail_daily_quota.scope_kind` for the per-tenant 24-hour forwarding add cap.
const QUOTA_SCOPE_FORWARD_ADD: u8 = 6;

/// Normalizes an external forwarding destination address (`local@domain`, preserving `+tag`)
/// and validates strict mailbox syntax.
pub fn normalize_forward_dest(raw: &str) -> Result<String> {
  let Some((local_norm, domain_norm)) = split_mailbox_norm(raw) else {
    return Err(Error::InvalidArgument("forward destination syntax"));
  };
  if local_norm.is_empty()
    || local_norm.len() > 64
    || local_norm
      .bytes()
      .any(|b| b.is_ascii_whitespace() || b.is_ascii_control())
  {
    return Err(Error::InvalidArgument("forward destination local part"));
  }
  if !domain_norm.contains('.')
    || domain_norm.starts_with('.')
    || domain_norm.ends_with('.')
    || domain_norm.contains("..")
    || domain_norm
      .bytes()
      .any(|b| b.is_ascii_whitespace() || b.is_ascii_control())
  {
    return Err(Error::InvalidArgument("forward destination domain"));
  }
  Ok(format!("{local_norm}@{domain_norm}"))
}

/// Normalizes a forwarding destination into its anti-harassment base address by stripping `+tag`.
pub fn normalize_forward_rate_key(raw: &str) -> Result<String> {
  let dest_norm = normalize_forward_dest(raw)?;
  let Some((local_norm, domain_norm)) = split_mailbox_norm(&dest_norm) else {
    return Err(Error::InvalidArgument("forward destination syntax"));
  };
  let base_local = local_norm.split('+').next().unwrap_or("");
  if base_local.is_empty() {
    return Err(Error::InvalidArgument("forward destination local part"));
  }
  Ok(format!("{base_local}@{domain_norm}"))
}

/// Formalized rolling 24-hour forwarding-add rate-limit state (`updated_ms` = window start, `sent_byte` = 0).
fn forward_add_window(row: &MailDailyQuotaRecord) -> (u64, u32) {
  let win_start = if row.sent_byte > 0 {
    row.sent_byte
  } else {
    row.updated_ms
  };
  (win_start, row.sent_cnt)
}

pub(super) async fn check_and_bump_tenant_add_quota<S: KvStore>(
  txn: &mut KvRelTxn<S>,
  tenant_id: TenantId,
  now_ms: u64,
) -> Result<()> {
  let key = MailDailyQuotaRecordKey {
    tenant_id: tenant_id.get(),
    scope_kind: QUOTA_SCOPE_FORWARD_ADD,
    scope_id: 0,
  };
  let existing = MailDailyQuotaRecord::get(txn, &key).await?;
  let (window_start_ms, count) = match existing.as_ref().map(forward_add_window) {
    Some((win_start, cnt))
      if cnt > 0 && now_ms < win_start.saturating_add(FWD_RESEND_WINDOW_MS) =>
    {
      if cnt >= FWD_MAX_TENANT_ADDS_PER_DAY {
        return Err(Error::QuotaExceeded);
      }
      (win_start, cnt.saturating_add(1))
    }
    _ => (now_ms, 1),
  };
  let updated = MailDailyQuotaRecord {
    tenant_id: tenant_id.get(),
    scope_kind: QUOTA_SCOPE_FORWARD_ADD,
    scope_id: 0,
    day_bucket: utc_day_bucket(window_start_ms),
    sent_cnt: count,
    sent_byte: 0,
    recv_cnt: 0,
    recv_byte: 0,
    forward_cnt: 0,
    updated_ms: window_start_ms,
  };
  MailDailyQuotaRecord::put(txn, &updated).await?;
  Ok(())
}

pub(super) fn rule_matches_dest(action_target: &str, dest_norm: &str) -> bool {
  normalize_forward_dest(action_target)
    .map(|norm| norm == dest_norm)
    .unwrap_or_else(|_| action_target.trim().eq_ignore_ascii_case(dest_norm))
}

pub(super) type ForwardTokenPair = (Vec<u8>, Vec<u8>, Vec<u8>, Vec<u8>);

pub(super) fn random_token_pair() -> Result<ForwardTokenPair> {
  let mut confirm_raw = [0u8; 32];
  let mut optout_raw = [0u8; 32];
  getrandom::fill(&mut confirm_raw)?;
  getrandom::fill(&mut optout_raw)?;
  let confirm_hash = sha256(&confirm_raw).to_vec();
  let optout_hash = sha256(&optout_raw).to_vec();
  Ok((
    confirm_raw.to_vec(),
    confirm_hash,
    optout_raw.to_vec(),
    optout_hash,
  ))
}

pub(super) async fn invalidate_token_hash_in_txn<S: KvStore>(
  txn: &mut KvRelTxn<S>,
  token_hash: &[u8],
  now_ms: u64,
) -> Result<()> {
  if token_hash.is_empty() {
    return Ok(());
  }
  let idx_key = MailForwardTokenIdxRecordKey {
    token_hash: token_hash.to_vec(),
  };
  if let Some(mut idx) = MailForwardTokenIdxRecord::get(txn, &idx_key).await?
    && idx.used_ms == 0
  {
    idx.used_ms = now_ms.max(1);
    MailForwardTokenIdxRecord::put(txn, &idx).await?;
  }
  Ok(())
}

const FORWARD_SCAN_BATCH: usize = 128;

pub(super) async fn scan_shard_until<S, R, F>(
  txn: &KvRelTxn<S>,
  shard: &ShardKey,
  mut visit: F,
) -> Result<bool>
where
  S: KvStore,
  R: RelStaticTable<Key: Sized>,
  F: FnMut(R) -> Result<bool>,
{
  let mut scan = txn
    .scan(R::TABLE, &RowRange::all_in_shard(shard.clone(), usize::MAX))
    .await?;
  let mut batch = RowBatch::new();
  let mut scratch = RowScratch::new();
  loop {
    if scan.next_batch(&mut batch, FORWARD_SCAN_BATCH).await? == 0 {
      return Ok(false);
    }
    for raw in batch.iter() {
      scratch.clear();
      let row = decode_static_row_at::<R>(R::TABLE, raw.shard, raw.handle, raw.val, &mut scratch)?;
      if visit(row)? {
        return Ok(true);
      }
    }
  }
}

pub(super) fn active_optout_key(tenant_id: TenantId, dest_norm: &str) -> Vec<u8> {
  let mut out = colocated_tenant_tag_key(tenant_id.get(), MailForwardDestRecord::TABLE, b'o');
  out.extend_from_slice(dest_norm.as_bytes());
  out
}

/// Builds the colocated auxiliary key mapping `(tenant_id, outbox_id)` to a normalized forwarding destination.
pub fn forward_outbox_dest_key(tenant_id: TenantId, outbox_id: u64) -> Vec<u8> {
  let mut out = colocated_tenant_tag_key(tenant_id.get(), MailForwardDestRecord::TABLE, b'x');
  out.extend_from_slice(&outbox_id.to_be_bytes());
  out
}

pub(super) fn outbox_dest_key(tenant_id: TenantId, outbox_id: u64) -> Vec<u8> {
  forward_outbox_dest_key(tenant_id, outbox_id)
}

pub(super) async fn bind_outbox_dest_in_txn<S: KvStore>(
  txn: &mut KvRelTxn<S>,
  tenant_id: TenantId,
  prev_outbox_id: u64,
  new_outbox_id: u64,
  dest_norm: &str,
) -> Result<()> {
  if prev_outbox_id > 0 && prev_outbox_id != new_outbox_id {
    txn.put_raw_cond(
      outbox_dest_key(tenant_id, prev_outbox_id),
      Vec::new(),
      WriteCond::None,
    )?;
  }
  if new_outbox_id > 0 {
    txn.put_raw_cond(
      outbox_dest_key(tenant_id, new_outbox_id),
      dest_norm.as_bytes().to_vec(),
      WriteCond::None,
    )?;
  }
  Ok(())
}

pub(super) async fn invalidate_active_optout_in_txn<S: KvStore>(
  txn: &mut KvRelTxn<S>,
  tenant_id: TenantId,
  dest_norm: &str,
  now_ms: u64,
) -> Result<()> {
  let ptr_key = active_optout_key(tenant_id, dest_norm);
  if let Some(old_hash) = txn.get_raw(&ptr_key).await?
    && !old_hash.is_empty()
  {
    invalidate_token_hash_in_txn(txn, &old_hash, now_ms).await?;
    txn.put_raw_cond(ptr_key, Vec::new(), WriteCond::None)?;
  }
  Ok(())
}

pub(super) async fn invalidate_dest_tokens_in_txn<S: KvStore>(
  txn: &mut KvRelTxn<S>,
  tenant_id: TenantId,
  dest_norm: &str,
  confirm_hash: &[u8],
  now_ms: u64,
) -> Result<()> {
  invalidate_token_hash_in_txn(txn, confirm_hash, now_ms).await?;
  invalidate_active_optout_in_txn(txn, tenant_id, dest_norm, now_ms).await
}

pub(super) async fn find_dest_by_outbox_in_txn<S: KvStore>(
  txn: &KvRelTxn<S>,
  tenant_id: TenantId,
  outbox_id: u64,
) -> Result<Option<MailForwardDestRecord>> {
  if let Some(raw_dest) = txn.get_raw(&outbox_dest_key(tenant_id, outbox_id)).await?
    && let Ok(dest_norm) = String::from_utf8(raw_dest)
    && !dest_norm.is_empty()
  {
    let key = MailForwardDestRecordKey {
      tenant_id: tenant_id.get(),
      dest_norm,
    };
    if let Some(row) = MailForwardDestRecord::get(txn, &key).await?
      && row.verify_outbox_id == outbox_id
    {
      return Ok(Some(row));
    }
  }
  let shard = ShardKey::from_u64(tenant_id.get());
  let mut found = None;
  scan_shard_until::<_, MailForwardDestRecord, _>(txn, &shard, |row| {
    if row.verify_outbox_id == outbox_id {
      found = Some(row);
      return Ok(true);
    }
    Ok(false)
  })
  .await?;
  Ok(found)
}

pub(super) async fn check_forward_rate_scan_in_txn<S: KvStore>(
  txn: &KvRelTxn<S>,
  tenant_id: TenantId,
  base_key: &str,
  now_ms: u64,
) -> Result<()> {
  let prefix = forward_rate_prefix(tenant_id, base_key);
  let mut start = Vec::new();
  encode_bytes_prefix(&prefix, &mut start);
  let Some(end) = prefix_end(&start) else {
    return Ok(());
  };
  let range = RowRange::forward(ShardKey::empty(), start, end, usize::MAX);
  let mut scan = txn.scan(MailForwardTokenIdxRecord::TABLE, &range).await?;
  let mut batch = RowBatch::new();
  let mut scratch = RowScratch::new();
  let mut base_cnt = 0_u32;
  let mut latest_sent = 0_u64;
  while scan.next_batch(&mut batch, FORWARD_SCAN_BATCH).await? > 0 {
    for raw in batch.iter() {
      scratch.clear();
      let row = decode_static_row_at::<MailForwardTokenIdxRecord>(
        MailForwardTokenIdxRecord::TABLE,
        raw.shard,
        raw.handle,
        raw.val,
        &mut scratch,
      )?;
      if row.tenant_id != tenant_id.get() || !row.token_hash.starts_with(&prefix) {
        continue;
      }
      let Some((_, cooldown_raw)) = row.dest_norm.rsplit_once('\t') else {
        return Err(Error::InvalidRow("corrupt forward rate index entry"));
      };
      let cooldown_until_ms = cooldown_raw
        .parse::<u64>()
        .map_err(|_| Error::InvalidRow("corrupt forward rate index entry"))?;
      if cooldown_until_ms > now_ms {
        return Err(Error::PermissionDenied);
      }
      latest_sent = latest_sent.max(row.used_ms);
      let resend_cnt = u32::from(row.token_kind);
      if resend_cnt > 0 && now_ms < row.expires_ms.saturating_add(FWD_RESEND_WINDOW_MS) {
        base_cnt = base_cnt.saturating_add(resend_cnt);
      }
    }
  }
  if latest_sent > 0 && now_ms < latest_sent.saturating_add(FWD_RESEND_COOLDOWN_MS) {
    return Err(Error::QuotaExceeded);
  }
  if base_cnt >= FWD_MAX_RESEND_PER_WINDOW {
    return Err(Error::QuotaExceeded);
  }
  Ok(())
}

fn forward_rate_prefix(tenant_id: TenantId, base_key: &str) -> Vec<u8> {
  let mut out = Vec::with_capacity(FORWARD_RATE_KEY_PREFIX.len() + 9 + base_key.len());
  out.extend_from_slice(FORWARD_RATE_KEY_PREFIX);
  out.extend_from_slice(&tenant_id.get().to_be_bytes());
  out.extend_from_slice(base_key.as_bytes());
  out.push(0);
  out
}

pub(super) async fn put_forward_rate_in_txn<S: KvStore>(
  txn: &mut KvRelTxn<S>,
  tenant_id: TenantId,
  row: &MailForwardDestRecord,
) -> Result<()> {
  let base_key = normalize_forward_rate_key(&row.dest_norm)?;
  let mut token_hash = forward_rate_prefix(tenant_id, &base_key);
  token_hash.extend_from_slice(row.dest_norm.as_bytes());
  let payload = format!("{}\t{}", row.dest_norm, row.optout_cooldown_until_ms);
  let token_kind = u8::try_from(row.resend_cnt).unwrap_or(u8::MAX);
  let record = MailForwardTokenIdxRecord {
    token_hash,
    tenant_id: tenant_id.get(),
    dest_norm: payload,
    token_kind,
    expires_ms: row.resend_window_start_ms,
    used_ms: row.last_sent_ms,
  };
  MailForwardTokenIdxRecord::put(txn, &record).await?;
  Ok(())
}

pub(super) async fn put_dest_row_in_txn<S: KvStore>(
  txn: &mut KvRelTxn<S>,
  tenant_id: TenantId,
  row: &MailForwardDestRecord,
) -> Result<()> {
  MailForwardDestRecord::put(txn, row).await?;
  put_forward_rate_in_txn(txn, tenant_id, row).await
}

pub(super) async fn issue_forward_tokens_in_txn<S: KvStore>(
  txn: &mut KvRelTxn<S>,
  tenant_id: TenantId,
  dest_norm: &str,
  confirm_hash: Vec<u8>,
  optout_hash: Vec<u8>,
  now_ms: u64,
) -> Result<u64> {
  let token_expires_ms = now_ms.saturating_add(FWD_TOKEN_TTL_MS);
  let optout_expires_ms = now_ms.saturating_add(FWD_OPTOUT_TOKEN_TTL_MS);
  put_token_idx_in_txn(
    txn,
    confirm_hash,
    tenant_id,
    dest_norm,
    FWD_TOKEN_CONFIRM,
    token_expires_ms,
  )
  .await?;
  let ptr_key = active_optout_key(tenant_id, dest_norm);
  if let Some(old_hash) = txn.get_raw(&ptr_key).await?
    && !old_hash.is_empty()
    && old_hash.as_slice() != optout_hash.as_slice()
  {
    invalidate_token_hash_in_txn(txn, &old_hash, now_ms).await?;
  }
  txn.put_raw_cond(ptr_key, optout_hash.clone(), WriteCond::None)?;
  put_token_idx_in_txn(
    txn,
    optout_hash,
    tenant_id,
    dest_norm,
    FWD_TOKEN_OPTOUT,
    optout_expires_ms,
  )
  .await?;
  Ok(token_expires_ms)
}

async fn put_token_idx_in_txn<S: KvStore>(
  txn: &mut KvRelTxn<S>,
  token_hash: Vec<u8>,
  tenant_id: TenantId,
  dest_norm: &str,
  token_kind: u8,
  expires_ms: u64,
) -> Result<()> {
  let row = MailForwardTokenIdxRecord {
    token_hash,
    tenant_id: tenant_id.get(),
    dest_norm: dest_norm.to_owned(),
    token_kind,
    expires_ms,
    used_ms: 0,
  };
  MailForwardTokenIdxRecord::put(txn, &row).await?;
  Ok(())
}

impl<S: KvStore + Clone, O: ObjStore> MailPlane<S, O> {
  /// Looks up a global forward token without consuming or mutating any state.
  ///
  /// Used by `GET /mail/forward/confirm` so security-scanner prefetches never activate a target.
  pub async fn lookup_forward_token(
    &self,
    raw_token: &[u8],
    now_ms: u64,
  ) -> Result<Option<MailForwardTokenIdxRecord>> {
    if raw_token.is_empty() {
      return Ok(None);
    }
    let idx_key = MailForwardTokenIdxRecordKey {
      token_hash: sha256(raw_token).to_vec(),
    };
    let txn = self
      .begin_for(TenantId::ROOT, MailForwardTokenIdxRecord::TABLE)
      .await?;
    let res = MailForwardTokenIdxRecord::get(&txn, &idx_key)
      .await
      .map_err(Error::from);
    let Some(idx) = finish_read(txn, res).await? else {
      return Ok(None);
    };
    if idx.used_ms > 0 || (idx.expires_ms > 0 && now_ms >= idx.expires_ms) {
      return Ok(None);
    }
    Ok(Some(idx))
  }

  /// Atomically consumes a global confirmation or one-click opt-out token via
  /// `mail_forward_token_idx` (58) without requiring caller `tenant_id`.
  pub async fn consume_forward_token(
    &self,
    raw_token: &[u8],
    expected_kind: u8,
    verified_ip: &str,
    now_ms: u64,
  ) -> Result<MailForwardDestRecord> {
    if !matches!(expected_kind, FWD_TOKEN_CONFIRM | FWD_TOKEN_OPTOUT) {
      return Err(Error::InvalidArgument("forward token kind"));
    }
    if raw_token.is_empty() {
      return Err(Error::PermissionDenied);
    }
    let token_hash = sha256(raw_token).to_vec();
    let idx_key = MailForwardTokenIdxRecordKey {
      token_hash: token_hash.clone(),
    };
    let read_txn = self
      .begin_for(TenantId::ROOT, MailForwardTokenIdxRecord::TABLE)
      .await?;
    let idx_res = MailForwardTokenIdxRecord::get(&read_txn, &idx_key)
      .await
      .map_err(Error::from);
    let Some(idx_preview) = finish_read(read_txn, idx_res).await? else {
      return Err(Error::PermissionDenied);
    };
    let Some(tenant_id) = TenantId::new(idx_preview.tenant_id) else {
      return Err(Error::InvalidRow("zero forward token tenant_id"));
    };

    let mut txn = self
      .begin_for(tenant_id, MailForwardDestRecord::TABLE)
      .await?;
    let mut expired_to_persist: Option<(MailForwardDestRecord, MailForwardTokenIdxRecord)> = None;
    let res: Result<MailForwardDestRecord> = async {
      let Some(mut idx) = MailForwardTokenIdxRecord::get(&txn, &idx_key).await? else {
        return Err(Error::PermissionDenied);
      };
      if idx.token_kind != expected_kind || idx.used_ms > 0 {
        return Err(Error::PermissionDenied);
      }
      let dest_key = MailForwardDestRecordKey {
        tenant_id: tenant_id.get(),
        dest_norm: idx.dest_norm.clone(),
      };
      let Some(mut row) = MailForwardDestRecord::get(&txn, &dest_key).await? else {
        return Err(Error::NotFound);
      };
      if idx.expires_ms > 0 && now_ms >= idx.expires_ms {
        idx.used_ms = now_ms.max(1);
        if expected_kind == FWD_TOKEN_CONFIRM && row.verify_state == FWD_DEST_PENDING {
          row.verify_token_hash.clear();
          row.verify_state = FWD_DEST_EXPIRED;
          row.updated_ms = now_ms;
        }
        expired_to_persist = Some((row, idx));
        return Err(Error::PermissionDenied);
      }

      if expected_kind == FWD_TOKEN_CONFIRM {
        if row.verify_state != FWD_DEST_PENDING || !ct_eq(&row.verify_token_hash, &token_hash) {
          return Err(Error::PermissionDenied);
        }
        idx.used_ms = now_ms.max(1);
        MailForwardTokenIdxRecord::put(&mut txn, &idx).await?;
        row.verify_token_hash.clear();
        row.verify_state = FWD_DEST_VERIFIED;
        row.verified_ms = now_ms;
        row.verified_ip = verified_ip.trim().to_owned();
        row.revoked_reason = FWD_REVOKE_NONE;
        row.updated_ms = now_ms;
        put_dest_row_in_txn(&mut txn, tenant_id, &row).await?;
        return Ok(row);
      }

      // One-click recipient opt-out: reject superseded opt-out tokens, revoke target,
      // freeze tenant for 30 days, and disable all matching enabled `ACTION_FORWARD` rules.
      let optout_ptr = active_optout_key(tenant_id, &row.dest_norm);
      if let Some(active_hash) = txn.get_raw(&optout_ptr).await?
        && !active_hash.is_empty()
        && !ct_eq(&active_hash, &token_hash)
      {
        return Err(Error::PermissionDenied);
      }
      txn.put_raw_cond(optout_ptr, Vec::new(), WriteCond::None)?;
      idx.used_ms = now_ms.max(1);
      MailForwardTokenIdxRecord::put(&mut txn, &idx).await?;
      invalidate_token_hash_in_txn(&mut txn, &row.verify_token_hash, now_ms).await?;
      row.verify_token_hash.clear();
      row.verify_state = FWD_DEST_REVOKED;
      row.revoked_reason = FWD_REVOKE_OPTOUT;
      row.optout_cooldown_until_ms = now_ms.saturating_add(FWD_OPTOUT_COOLDOWN_MS);
      row.admin_bypass = false;
      row.updated_ms = now_ms;
      put_dest_row_in_txn(&mut txn, tenant_id, &row).await?;
      self
        .disable_forward_rules_in_txn(&mut txn, tenant_id, &row.dest_norm)
        .await?;
      Ok(row)
    }
    .await;

    if let Some((expired_row, expired_idx)) = expired_to_persist {
      MailForwardDestRecord::put(&mut txn, &expired_row).await?;
      MailForwardTokenIdxRecord::put(&mut txn, &expired_idx).await?;
      txn.commit().await?;
      return Err(Error::PermissionDenied);
    }
    finish_write(txn, res).await
  }

  /// Verifies a pending forwarding destination using the one-time token issued by
  /// [`Self::add_forward_dest`] while recording `verified_ip`.
  pub async fn verify_forward_dest_with_ip(
    &self,
    tenant_id: TenantId,
    raw_dest: &str,
    raw_token: &[u8],
    verified_ip: &str,
    now_ms: u64,
  ) -> Result<MailForwardDestRecord> {
    let dest_norm = normalize_forward_dest(raw_dest)?;
    let presented_hash = sha256(raw_token);
    let mut txn = self
      .begin_for(tenant_id, MailForwardDestRecord::TABLE)
      .await?;
    let key = MailForwardDestRecordKey {
      tenant_id: tenant_id.get(),
      dest_norm,
    };
    let mut expired_row: Option<MailForwardDestRecord> = None;
    let res: Result<MailForwardDestRecord> = async {
      let Some(mut row) = MailForwardDestRecord::get(&txn, &key).await? else {
        return Err(Error::NotFound);
      };
      if row.verify_state != FWD_DEST_PENDING {
        return Err(Error::PermissionDenied);
      }
      if row.token_expires_ms > 0 && now_ms >= row.token_expires_ms {
        invalidate_token_hash_in_txn(&mut txn, &row.verify_token_hash, now_ms).await?;
        row.verify_token_hash.clear();
        row.verify_state = FWD_DEST_EXPIRED;
        row.updated_ms = now_ms;
        expired_row = Some(row);
        return Err(Error::PermissionDenied);
      }
      if !ct_eq(&row.verify_token_hash, &presented_hash) {
        return Err(Error::PermissionDenied);
      }
      invalidate_token_hash_in_txn(&mut txn, &presented_hash, now_ms).await?;
      row.verify_token_hash.clear();
      row.verify_state = FWD_DEST_VERIFIED;
      row.verified_ms = now_ms;
      row.verified_ip = verified_ip.trim().to_owned();
      row.revoked_reason = FWD_REVOKE_NONE;
      row.updated_ms = now_ms;
      put_dest_row_in_txn(&mut txn, tenant_id, &row).await?;
      Ok(row)
    }
    .await;

    if let Some(expired) = expired_row {
      MailForwardDestRecord::put(&mut txn, &expired).await?;
      txn.commit().await?;
      return Err(Error::PermissionDenied);
    }
    finish_write(txn, res).await
  }
}
