//! Monotonic `mod_seq` tracking, `VANISHED` tombstones, flag updates, and folder moves (`ML28`).

use anydb_spi_kv::KvStore;
use anydb_spi_obj::ObjStore;
use anydb_spi_rel::{
  IndexRange, RelIndex, RelKey, RelRow, RelScan, RelStaticTable, RelTxn, RowBatch, RowRange,
  ShardKey, decode_static_row_at, try_encode_spi_key_col,
};
use anydb_spi_type::{Datum, IndexId, RowScratch, TenantId};
use anydb_store::KvRelTxn;

use crate::{
  error::{Error, Result},
  folder::ensure_target_folder_in_txn,
  model::{MESSAGE_BOUNCED, MessageRecord, MessageRecordKey},
  model_folder::{FIRST_CUSTOM_FOLDER_ID, MSG_FLAG_SEEN, MailFolderRecord},
  model_meta::{MailMessageMetaRecord, MailMessageMetaRecordKey},
  model_sync::{
    INITIAL_MOD_SEQ_FLOOR, MailSyncStateRecord, MailSyncStateRecordKey, MailVanishedRecord,
    MailVanishedRecordKey,
  },
  platform::MailPlane,
};

const VANISHED_IDX_FOLDER: IndexId = IndexId::new(1);
const PRUNE_VANISHED_BATCH: usize = 256;

/// Request arguments for updating IMAP system flags and custom keyword masks on one message (`ML28`).
#[derive(Debug, Clone, Copy)]
pub struct SetMessageFlagsReq {
  /// Owning tenant identifier.
  pub tenant_id: TenantId,
  /// Owning account identifier.
  pub account_id: u64,
  /// Target message identifier.
  pub message_id: u64,
  /// Updated IMAP system flag bitmask (`MSG_FLAG_*`).
  pub flag_mask: u32,
  /// Updated custom keyword bitmask (`mail_keyword_dict`).
  pub keyword_mask: u64,
  /// Update timestamp in milliseconds.
  pub now_ms: u64,
}

/// Request arguments for atomically moving a message between folders (`ML28`).
#[derive(Debug, Clone, Copy)]
pub struct MoveMessageReq {
  /// Owning tenant identifier.
  pub tenant_id: TenantId,
  /// Owning account identifier.
  pub account_id: u64,
  /// Target message identifier.
  pub message_id: u64,
  /// Destination folder identifier.
  pub target_folder_id: u32,
  /// Move timestamp in milliseconds.
  pub now_ms: u64,
}

/// Result of querying deleted/moved tombstones since `since_mod_seq`.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct VanishedChanges {
  /// Vanished tombstones with `mod_seq > since_mod_seq`.
  pub item_li: Vec<MailVanishedRecord>,
  /// `true` when `since_mod_seq < highest_deleted_mod_seq` (caller must resync snapshot).
  pub history_truncated: bool,
  /// Current account `last_mod_seq` watermark.
  pub highest_mod_seq: u64,
  /// Current pruned tombstone watermark (`highest_deleted_mod_seq`).
  pub highest_deleted_mod_seq: u64,
}

pub(crate) async fn load_or_init_sync_state_in_txn<S: KvStore>(
  txn: &mut KvRelTxn<S>,
  tenant_id: TenantId,
  account_id: u64,
  now_ms: u64,
) -> Result<MailSyncStateRecord> {
  let key = MailSyncStateRecordKey {
    tenant_id: tenant_id.get(),
    account_id,
  };
  if let Some(state) = MailSyncStateRecord::get(txn, &key).await? {
    return Ok(state);
  }
  let init = MailSyncStateRecord {
    account_id,
    tenant_id: tenant_id.get(),
    last_mod_seq: INITIAL_MOD_SEQ_FLOOR,
    highest_deleted_mod_seq: 0,
    email_state_mod_seq: INITIAL_MOD_SEQ_FLOOR,
    mailbox_state_mod_seq: INITIAL_MOD_SEQ_FLOOR,
    thread_state_mod_seq: INITIAL_MOD_SEQ_FLOOR,
    next_folder_id: FIRST_CUSTOM_FOLDER_ID,
    updated_ms: now_ms,
  };
  MailSyncStateRecord::put(txn, &init).await?;
  Ok(init)
}

#[inline]
pub(crate) fn bump_email_mod_seq(state: &mut MailSyncStateRecord, now_ms: u64) -> u64 {
  let next = state
    .last_mod_seq
    .max(INITIAL_MOD_SEQ_FLOOR)
    .saturating_add(1);
  state.last_mod_seq = next;
  state.email_state_mod_seq = next;
  state.updated_ms = now_ms;
  next
}

#[inline]
pub(crate) fn bump_mailbox_mod_seq(state: &mut MailSyncStateRecord, now_ms: u64) -> u64 {
  let next = state
    .last_mod_seq
    .max(INITIAL_MOD_SEQ_FLOOR)
    .saturating_add(1);
  state.last_mod_seq = next;
  state.mailbox_state_mod_seq = next;
  state.updated_ms = now_ms;
  next
}

pub(crate) async fn record_vanished_in_txn<S: KvStore>(
  txn: &mut KvRelTxn<S>,
  msg: &MessageRecord,
  mod_seq: u64,
  now_ms: u64,
) -> Result<()> {
  let row = MailVanishedRecord {
    account_id: msg.account_id,
    mod_seq,
    message_id: msg.message_id,
    tenant_id: msg.tenant_id,
    folder_id: msg.folder_id,
    uid_validity: msg.uid_validity,
    mailbox_uid: msg.mailbox_uid,
    vanished_ms: now_ms,
  };
  MailVanishedRecord::put(txn, &row).await?;
  Ok(())
}

impl<S: KvStore + Clone, O: ObjStore> MailPlane<S, O> {
  /// Loads the account-level synchronization watermark (`mail_sync_state`).
  pub async fn get_sync_state(
    &self,
    tenant_id: TenantId,
    account_id: u64,
  ) -> Result<Option<MailSyncStateRecord>> {
    let txn = self
      .begin_for(tenant_id, MailSyncStateRecord::TABLE)
      .await?;
    let key = MailSyncStateRecordKey {
      tenant_id: tenant_id.get(),
      account_id,
    };
    Ok(MailSyncStateRecord::get(&txn, &key).await?)
  }

  /// Queries `mail_vanished` tombstones strictly newer than `since_mod_seq` (`RV58_04`).
  pub async fn query_vanished_since(
    &self,
    tenant_id: TenantId,
    account_id: u64,
    folder_id: Option<u32>,
    since_mod_seq: u64,
  ) -> Result<VanishedChanges> {
    self
      .query_vanished_since_limited(tenant_id, account_id, folder_id, since_mod_seq, usize::MAX)
      .await
  }

  /// Queries up to `limit` `mail_vanished` tombstones strictly newer than `since_mod_seq`,
  /// using `idx_mail_vanished_folder` whenever `folder_id` is specified (`RV58_04`).
  pub async fn query_vanished_since_limited(
    &self,
    tenant_id: TenantId,
    account_id: u64,
    folder_id: Option<u32>,
    since_mod_seq: u64,
    limit: usize,
  ) -> Result<VanishedChanges> {
    let txn = self.begin_for(tenant_id, MailVanishedRecord::TABLE).await?;
    let sync_key = MailSyncStateRecordKey {
      tenant_id: tenant_id.get(),
      account_id,
    };
    let sync = MailSyncStateRecord::get(&txn, &sync_key).await?;
    let highest_mod_seq = sync
      .as_ref()
      .map_or(INITIAL_MOD_SEQ_FLOOR, |s| s.last_mod_seq);
    let highest_deleted_mod_seq = sync.as_ref().map_or(0, |s| s.highest_deleted_mod_seq);
    let history_truncated = since_mod_seq < highest_deleted_mod_seq;
    if limit == 0 {
      return Ok(VanishedChanges {
        item_li: Vec::new(),
        history_truncated,
        highest_mod_seq,
        highest_deleted_mod_seq,
      });
    }

    let shard = ShardKey::from_u64(tenant_id.get());
    let mut item_li = Vec::new();
    if let Some(fid) = folder_id {
      let mut start = Vec::with_capacity(48);
      try_encode_spi_key_col(
        &[
          Datum::Uint8(tenant_id.get()),
          Datum::Uint8(account_id),
          Datum::Uint4(fid),
          Datum::Uint8(since_mod_seq.saturating_add(1)),
          Datum::Uint8(0),
        ],
        &mut start,
      )?;
      let mut end = Vec::with_capacity(32);
      if let Some(next_fid) = fid.checked_add(1) {
        try_encode_spi_key_col(
          &[
            Datum::Uint8(tenant_id.get()),
            Datum::Uint8(account_id),
            Datum::Uint4(next_fid),
          ],
          &mut end,
        )?;
      } else {
        let mut prefix = Vec::with_capacity(28);
        try_encode_spi_key_col(
          &[
            Datum::Uint8(tenant_id.get()),
            Datum::Uint8(account_id),
            Datum::Uint4(fid),
          ],
          &mut prefix,
        )?;
        if let Some(upper) = ordkey::prefix_end(&prefix) {
          end = upper;
        }
      }
      let range = IndexRange::forward(shard, start, end, limit);
      let handle_li = txn
        .range(MailVanishedRecord::TABLE, VANISHED_IDX_FOLDER, &range)
        .await?;
      for handle in handle_li {
        let mut decoded = MailVanishedRecordKey::decode(handle.as_slice())?;
        decoded.tenant_id = tenant_id.get();
        if let Some(row) = MailVanishedRecord::get(&txn, &decoded).await?
          && row.account_id == account_id
          && row.folder_id == fid
          && row.mod_seq > since_mod_seq
        {
          item_li.push(row);
        }
      }
    } else {
      let start = MailVanishedRecordKey {
        tenant_id: tenant_id.get(),
        account_id,
        mod_seq: since_mod_seq.saturating_add(1),
        message_id: 0,
      }
      .to_handle()
      .into_vec();
      let end = if let Some(next_acct) = account_id.checked_add(1) {
        MailVanishedRecordKey {
          tenant_id: tenant_id.get(),
          account_id: next_acct,
          mod_seq: 0,
          message_id: 0,
        }
        .to_handle()
        .into_vec()
      } else {
        Vec::new()
      };

      let range = RowRange::forward(shard, start, end, limit);
      let mut scan = txn.scan(MailVanishedRecord::TABLE, &range).await?;
      let mut batch = RowBatch::new();
      let mut scratch = RowScratch::new();
      while item_li.len() < limit && scan.next_batch(&mut batch, 256).await? > 0 {
        for raw in batch.iter() {
          scratch.clear();
          let row = decode_static_row_at::<MailVanishedRecord>(
            MailVanishedRecord::TABLE,
            raw.shard,
            raw.handle,
            raw.val,
            &mut scratch,
          )?;
          if row.account_id == account_id && row.mod_seq > since_mod_seq {
            item_li.push(row);
            if item_li.len() >= limit {
              break;
            }
          }
        }
      }
    }
    item_li.sort_by_key(|row| (row.mod_seq, row.mailbox_uid, row.message_id));
    Ok(VanishedChanges {
      item_li,
      history_truncated,
      highest_mod_seq,
      highest_deleted_mod_seq,
    })
  }

  /// Compacts `mail_vanished` tombstones up to `up_to_mod_seq` across bounded batch transactions
  /// and advances `highest_deleted_mod_seq` (`RV58_04`).
  pub async fn prune_vanished_before(
    &self,
    tenant_id: TenantId,
    account_id: u64,
    up_to_mod_seq: u64,
    now_ms: u64,
  ) -> Result<u64> {
    let shard = ShardKey::from_u64(tenant_id.get());
    let mut removed_total = 0u64;
    let mut cursor_seq = 0u64;
    let mut cursor_msg = 0u64;

    loop {
      let mut txn = self.begin_for(tenant_id, MailVanishedRecord::TABLE).await?;
      let mut sync =
        load_or_init_sync_state_in_txn(&mut txn, tenant_id, account_id, now_ms).await?;
      let cap = up_to_mod_seq.min(sync.last_mod_seq);
      let start = MailVanishedRecordKey {
        tenant_id: tenant_id.get(),
        account_id,
        mod_seq: cursor_seq,
        message_id: cursor_msg,
      }
      .to_handle()
      .into_vec();
      let end = if let Some(next_seq) = cap.checked_add(1) {
        MailVanishedRecordKey {
          tenant_id: tenant_id.get(),
          account_id,
          mod_seq: next_seq,
          message_id: 0,
        }
        .to_handle()
        .into_vec()
      } else {
        Vec::new()
      };
      let range = RowRange::forward(shard.clone(), start, end, PRUNE_VANISHED_BATCH);
      let mut scan = txn.scan(MailVanishedRecord::TABLE, &range).await?;
      let mut batch = RowBatch::new();
      let mut scratch = RowScratch::new();
      let mut keys = Vec::new();
      while keys.len() < PRUNE_VANISHED_BATCH && scan.next_batch(&mut batch, 64).await? > 0 {
        for raw in batch.iter() {
          scratch.clear();
          let row = decode_static_row_at::<MailVanishedRecord>(
            MailVanishedRecord::TABLE,
            raw.shard,
            raw.handle,
            raw.val,
            &mut scratch,
          )?;
          if row.account_id == account_id && row.mod_seq <= cap {
            keys.push(MailVanishedRecordKey {
              tenant_id: tenant_id.get(),
              account_id,
              mod_seq: row.mod_seq,
              message_id: row.message_id,
            });
            if keys.len() >= PRUNE_VANISHED_BATCH {
              break;
            }
          }
        }
      }
      drop(scan);

      let batch_len = keys.len();
      let last_seq = keys.last().map_or(cap, |k| k.mod_seq);
      let last_msg = keys.last().map_or(0, |k| k.message_id);
      for key in keys {
        MailVanishedRecord::remove(&mut txn, &key).await?;
      }
      removed_total = removed_total.saturating_add(batch_len as u64);

      let drained = batch_len < PRUNE_VANISHED_BATCH;
      let target_deleted = if drained {
        cap
      } else {
        last_seq.saturating_sub(1)
      };
      if target_deleted > sync.highest_deleted_mod_seq {
        sync.highest_deleted_mod_seq = target_deleted;
        sync.updated_ms = now_ms;
        MailSyncStateRecord::put(&mut txn, &sync).await?;
      }
      txn.commit().await?;

      if drained {
        break;
      }
      if let Some(next_msg) = last_msg.checked_add(1) {
        cursor_seq = last_seq;
        cursor_msg = next_msg;
      } else {
        cursor_seq = last_seq.saturating_add(1);
        cursor_msg = 0;
      }
    }
    Ok(removed_total)
  }

  /// Atomically marks `message_id` as [`MESSAGE_BOUNCED`] and bumps `MessageRecord.mod_seq`,
  /// `mail_folder.highest_mod_seq`, and `mail_sync_state.email_state_mod_seq` (`RV58_02`).
  pub async fn mark_message_bounced(
    &self,
    tenant_id: TenantId,
    account_id: u64,
    message_id: u64,
    now_ms: u64,
  ) -> Result<Option<MessageRecord>> {
    let mut txn = self.begin_for(tenant_id, MessageRecord::TABLE).await?;
    let msg_key = MessageRecordKey {
      tenant_id: tenant_id.get(),
      account_id,
      message_id,
    };
    let Some(mut msg) = MessageRecord::get(&txn, &msg_key).await? else {
      let _ = txn.rollback().await;
      return Ok(None);
    };
    if msg.state == MESSAGE_BOUNCED {
      let _ = txn.rollback().await;
      return Ok(Some(msg));
    }
    let mut folder =
      ensure_target_folder_in_txn(&mut txn, tenant_id, account_id, msg.folder_id, now_ms).await?;
    let mut sync = load_or_init_sync_state_in_txn(&mut txn, tenant_id, account_id, now_ms).await?;
    let mod_seq = bump_email_mod_seq(&mut sync, now_ms);

    msg.state = MESSAGE_BOUNCED;
    msg.mod_seq = mod_seq;
    folder.highest_mod_seq = mod_seq;
    folder.updated_ms = now_ms;

    MailSyncStateRecord::put(&mut txn, &sync).await?;
    MailFolderRecord::put(&mut txn, &folder).await?;
    MessageRecord::put(&mut txn, &msg).await?;
    txn.commit().await?;
    Ok(Some(msg))
  }

  /// Atomically updates message flags/keywords, folder unread count, and monotonic `mod_seq`.
  pub async fn set_message_flags(&self, req: &SetMessageFlagsReq) -> Result<MessageRecord> {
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

    let was_seen = (msg.flag_mask & MSG_FLAG_SEEN) != 0;
    let now_seen = (req.flag_mask & MSG_FLAG_SEEN) != 0;
    if was_seen && !now_seen {
      folder.unread_cnt = folder.unread_cnt.saturating_add(1);
    } else if !was_seen && now_seen {
      folder.unread_cnt = folder.unread_cnt.saturating_sub(1);
    }
    folder.highest_mod_seq = mod_seq;
    folder.updated_ms = req.now_ms;

    msg.flag_mask = req.flag_mask;
    msg.keyword_mask = req.keyword_mask;
    msg.mod_seq = mod_seq;

    MailSyncStateRecord::put(&mut txn, &sync).await?;
    MailFolderRecord::put(&mut txn, &folder).await?;
    MessageRecord::put(&mut txn, &msg).await?;
    txn.commit().await?;
    Ok(msg)
  }

  /// Atomically moves one message to `target_folder_id`, allocating a new UID, updating both
  /// folders' counters, recording a `MailVanishedRecord` on the source folder, and bumping `mod_seq`.
  pub async fn move_message(&self, req: &MoveMessageReq) -> Result<MessageRecord> {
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
    if msg.folder_id == req.target_folder_id {
      let _ = txn.rollback().await;
      return Ok(msg);
    }

    let mut src_folder = ensure_target_folder_in_txn(
      &mut txn,
      req.tenant_id,
      req.account_id,
      msg.folder_id,
      req.now_ms,
    )
    .await?;
    let mut dst_folder = ensure_target_folder_in_txn(
      &mut txn,
      req.tenant_id,
      req.account_id,
      req.target_folder_id,
      req.now_ms,
    )
    .await?;
    let mut sync =
      load_or_init_sync_state_in_txn(&mut txn, req.tenant_id, req.account_id, req.now_ms).await?;
    let mod_seq = bump_email_mod_seq(&mut sync, req.now_ms);

    record_vanished_in_txn(&mut txn, &msg, mod_seq, req.now_ms).await?;

    let is_unread = (msg.flag_mask & MSG_FLAG_SEEN) == 0;
    src_folder.total_cnt = src_folder.total_cnt.saturating_sub(1);
    if is_unread {
      src_folder.unread_cnt = src_folder.unread_cnt.saturating_sub(1);
    }
    src_folder.size_byte = src_folder.size_byte.saturating_sub(msg.storage_size_byte);
    src_folder.highest_mod_seq = mod_seq;
    src_folder.updated_ms = req.now_ms;

    let new_uid = dst_folder.next_uid.max(1);
    dst_folder.next_uid = new_uid.saturating_add(1);
    dst_folder.total_cnt = dst_folder.total_cnt.saturating_add(1);
    if is_unread {
      dst_folder.unread_cnt = dst_folder.unread_cnt.saturating_add(1);
    }
    dst_folder.size_byte = dst_folder.size_byte.saturating_add(msg.storage_size_byte);
    dst_folder.highest_mod_seq = mod_seq;
    dst_folder.updated_ms = req.now_ms;

    msg.folder_id = dst_folder.folder_id;
    msg.uid_validity = dst_folder.uid_validity;
    msg.mailbox_uid = new_uid;
    msg.mod_seq = mod_seq;

    let meta_key = MailMessageMetaRecordKey {
      tenant_id: req.tenant_id.get(),
      account_id: req.account_id,
      message_id: msg.message_id,
    };
    if let Some(mut meta) = MailMessageMetaRecord::get(&txn, &meta_key).await? {
      meta.save_date_ms = req.now_ms;
      meta.updated_ms = req.now_ms;
      MailMessageMetaRecord::put(&mut txn, &meta).await?;
    }

    MailSyncStateRecord::put(&mut txn, &sync).await?;
    MailFolderRecord::put(&mut txn, &src_folder).await?;
    MailFolderRecord::put(&mut txn, &dst_folder).await?;
    MessageRecord::put(&mut txn, &msg).await?;
    txn.commit().await?;
    Ok(msg)
  }
}
