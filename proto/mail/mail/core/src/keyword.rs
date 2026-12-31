//! Per-account custom keyword dictionary (`mail_keyword_dict`) mapped to 64-bit `keyword_mask` slots (`ML28`).

use anydb_spi_kv::KvStore;
use anydb_spi_obj::ObjStore;
use anydb_spi_rel::{
  RelIndex, RelKey, RelRow, RelScan, RelStaticTable, RelTxn, RowBatch, RowRange, ShardKey,
  decode_static_row_at,
};
use anydb_spi_type::{Datum, IndexId, RowScratch, TenantId};

use crate::{
  error::{Error, Result},
  folder::ensure_target_folder_in_txn,
  model::{MessageRecord, MessageRecordKey},
  model_folder::MailFolderRecord,
  model_meta::{MAX_CUSTOM_KEYWORDS, MailKeywordDictRecord, MailKeywordDictRecordKey},
  model_sync::MailSyncStateRecord,
  platform::MailPlane,
  sync::{bump_email_mod_seq, load_or_init_sync_state_in_txn},
};

const KEYWORD_IDX_NAME: IndexId = IndexId::new(1);

fn account_keyword_bounds(tenant_id: TenantId, account_id: u64) -> (Vec<u8>, Vec<u8>) {
  let start = MailKeywordDictRecordKey {
    tenant_id: tenant_id.get(),
    account_id,
    slot: 0,
  }
  .to_handle()
  .into_vec();
  let end = if let Some(next_acct) = account_id.checked_add(1) {
    MailKeywordDictRecordKey {
      tenant_id: tenant_id.get(),
      account_id: next_acct,
      slot: 0,
    }
    .to_handle()
    .into_vec()
  } else {
    Vec::new()
  };
  (start, end)
}

/// Request parameters for toggling one custom keyword on a stored message (`ML28`).
#[derive(Debug, Clone)]
pub struct SetMessageKeywordReq<'a> {
  /// Owning tenant identifier.
  pub tenant_id: TenantId,
  /// Owning account identifier.
  pub account_id: u64,
  /// Target message identifier.
  pub message_id: u64,
  /// Keyword name (for example `$Important` or `work`).
  pub keyword: &'a str,
  /// `true` to set the keyword bit, `false` to clear it.
  pub enabled: bool,
  /// Timestamp in milliseconds.
  pub now_ms: u64,
}

fn normalize_keyword(raw: &str) -> Result<(String, String)> {
  let clean = raw.trim();
  if clean.is_empty()
    || clean.len() > 64
    || clean
      .bytes()
      .any(|b| b.is_ascii_whitespace() || b.is_ascii_control())
  {
    return Err(Error::InvalidArgument("keyword syntax"));
  }
  Ok((clean.to_owned(), clean.to_ascii_lowercase()))
}

impl<S: KvStore + Clone, O: ObjStore> MailPlane<S, O> {
  /// Allocates or fetches the 0..64 bit slot assigned to `keyword` inside `account_id`.
  pub async fn get_or_create_keyword_slot(
    &self,
    tenant_id: TenantId,
    account_id: u64,
    keyword: &str,
    now_ms: u64,
  ) -> Result<MailKeywordDictRecord> {
    let (display, norm) = normalize_keyword(keyword)?;
    let mut txn = self
      .begin_for(tenant_id, MailKeywordDictRecord::TABLE)
      .await?;

    let shard = ShardKey::from_u64(tenant_id.get());
    let key_li = [
      Datum::Uint8(tenant_id.get()),
      Datum::Uint8(account_id),
      Datum::Text(norm.as_str()),
    ];
    let handle_li = txn
      .lookup(
        MailKeywordDictRecord::TABLE,
        &shard,
        KEYWORD_IDX_NAME,
        &key_li,
      )
      .await?;
    for handle in handle_li {
      let mut decoded = MailKeywordDictRecordKey::decode(handle.as_slice())?;
      decoded.tenant_id = tenant_id.get();
      if let Some(row) = MailKeywordDictRecord::get(&txn, &decoded).await?
        && row.account_id == account_id
        && row.keyword_norm == norm
      {
        let _ = txn.rollback().await;
        return Ok(row);
      }
    }

    let shard = ShardKey::from_u64(tenant_id.get());
    let (start, end) = account_keyword_bounds(tenant_id, account_id);
    let range = RowRange::forward(shard, start, end, MAX_CUSTOM_KEYWORDS + 1);
    let mut scan = txn.scan(MailKeywordDictRecord::TABLE, &range).await?;
    let mut batch = RowBatch::new();
    let mut scratch = RowScratch::new();
    let mut used_mask: u64 = 0;
    while scan.next_batch(&mut batch, 64).await? > 0 {
      for raw in batch.iter() {
        scratch.clear();
        let row = decode_static_row_at::<MailKeywordDictRecord>(
          MailKeywordDictRecord::TABLE,
          raw.shard,
          raw.handle,
          raw.val,
          &mut scratch,
        )?;
        if row.account_id != account_id {
          continue;
        }
        if usize::from(row.slot) < MAX_CUSTOM_KEYWORDS {
          used_mask |= 1_u64 << row.slot;
        }
      }
    }
    drop(scan);

    let Some(slot_idx) = (0..MAX_CUSTOM_KEYWORDS).find(|&idx| (used_mask & (1_u64 << idx)) == 0)
    else {
      let _ = txn.rollback().await;
      return Err(Error::QuotaExceeded);
    };
    let slot = u8::try_from(slot_idx).map_err(|_| Error::QuotaExceeded)?;
    let record = MailKeywordDictRecord {
      account_id,
      slot,
      tenant_id: tenant_id.get(),
      keyword: display,
      keyword_norm: norm,
      created_ms: now_ms,
    };
    MailKeywordDictRecord::put(&mut txn, &record).await?;
    txn.commit().await?;
    Ok(record)
  }

  /// Looks up an existing custom keyword slot by normalized name.
  pub async fn get_keyword_by_name(
    &self,
    tenant_id: TenantId,
    account_id: u64,
    keyword: &str,
  ) -> Result<Option<MailKeywordDictRecord>> {
    let (_, norm) = normalize_keyword(keyword)?;
    let txn = self
      .begin_for(tenant_id, MailKeywordDictRecord::TABLE)
      .await?;
    let shard = ShardKey::from_u64(tenant_id.get());
    let key_li = [
      Datum::Uint8(tenant_id.get()),
      Datum::Uint8(account_id),
      Datum::Text(norm.as_str()),
    ];
    let handle_li = txn
      .lookup(
        MailKeywordDictRecord::TABLE,
        &shard,
        KEYWORD_IDX_NAME,
        &key_li,
      )
      .await?;
    for handle in handle_li {
      let mut decoded = MailKeywordDictRecordKey::decode(handle.as_slice())?;
      decoded.tenant_id = tenant_id.get();
      if let Some(row) = MailKeywordDictRecord::get(&txn, &decoded).await?
        && row.account_id == account_id
        && row.keyword_norm == norm
      {
        return Ok(Some(row));
      }
    }
    Ok(None)
  }

  /// Lists all custom keywords registered on `account_id` ordered by bit `slot`.
  pub async fn list_keywords(
    &self,
    tenant_id: TenantId,
    account_id: u64,
  ) -> Result<Vec<MailKeywordDictRecord>> {
    let txn = self
      .begin_for(tenant_id, MailKeywordDictRecord::TABLE)
      .await?;
    let shard = ShardKey::from_u64(tenant_id.get());
    let (start, end) = account_keyword_bounds(tenant_id, account_id);
    let range = RowRange::forward(shard, start, end, MAX_CUSTOM_KEYWORDS + 1);
    let mut scan = txn.scan(MailKeywordDictRecord::TABLE, &range).await?;
    let mut batch = RowBatch::new();
    let mut scratch = RowScratch::new();
    let mut rows = Vec::new();
    while scan.next_batch(&mut batch, 64).await? > 0 {
      for raw in batch.iter() {
        scratch.clear();
        let row = decode_static_row_at::<MailKeywordDictRecord>(
          MailKeywordDictRecord::TABLE,
          raw.shard,
          raw.handle,
          raw.val,
          &mut scratch,
        )?;
        if row.account_id == account_id {
          rows.push(row);
        }
      }
    }
    rows.sort_by_key(|row| row.slot);
    Ok(rows)
  }

  /// Sets or clears a custom keyword on one stored message and bumps `mod_seq` atomically.
  pub async fn set_message_keyword(&self, req: &SetMessageKeywordReq<'_>) -> Result<MessageRecord> {
    let dict = self
      .get_or_create_keyword_slot(req.tenant_id, req.account_id, req.keyword, req.now_ms)
      .await?;
    let bit = 1_u64 << dict.slot;

    let mut txn = self.begin_for(req.tenant_id, MessageRecord::TABLE).await?;
    let msg_key = MessageRecordKey {
      tenant_id: req.tenant_id.get(),
      account_id: req.account_id,
      message_id: req.message_id,
    };
    let Some(mut msg) = MessageRecord::get(&txn, &msg_key).await? else {
      let _ = txn.rollback().await;
      return Err(Error::NotFound);
    };
    let mut folder = ensure_target_folder_in_txn(
      &mut txn,
      req.tenant_id,
      req.account_id,
      msg.folder_id,
      req.now_ms,
    )
    .await?;
    let mut sync =
      load_or_init_sync_state_in_txn(&mut txn, req.tenant_id, req.account_id, req.now_ms).await?;
    let mod_seq = bump_email_mod_seq(&mut sync, req.now_ms);
    if req.enabled {
      msg.keyword_mask |= bit;
    } else {
      msg.keyword_mask &= !bit;
    }
    msg.mod_seq = mod_seq;
    folder.highest_mod_seq = mod_seq;
    folder.updated_ms = req.now_ms;

    MailSyncStateRecord::put(&mut txn, &sync).await?;
    MailFolderRecord::put(&mut txn, &folder).await?;
    MessageRecord::put(&mut txn, &msg).await?;
    txn.commit().await?;
    Ok(msg)
  }
}
