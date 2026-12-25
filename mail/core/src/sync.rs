//! Monotonic `mod_seq` tracking, `VANISHED` tombstones, flag updates, and folder moves (`ML28`).

use anydb_spi_kv::KvStore;
use anydb_spi_obj::ObjStore;
use anydb_spi_rel::{
  RelKey, RelRow, RelScan, RelStaticTable, RelTxn, RowBatch, RowRange, ShardKey,
  decode_static_row_with,
};
use anydb_spi_type::{RowScratch, TenantId};
use anydb_store::KvRelTxn;

use crate::{
  error::{Error, Result},
  folder::ensure_target_folder_in_txn,
  model::{MessageRecord, MessageRecordKey},
  model_folder::{FIRST_CUSTOM_FOLDER_ID, MSG_FLAG_SEEN, MailFolderRecord},
  model_meta::{MailMessageMetaRecord, MailMessageMetaRecordKey},
  model_sync::{
    INITIAL_MOD_SEQ_FLOOR, MailSyncStateRecord, MailSyncStateRecordKey, MailVanishedRecord,
    MailVanishedRecordKey,
  },
  platform::MailPlane,
};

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
    let txn = self.begin_for(tenant_id, MailSyncStateRecord::TABLE).await?;
    let key = MailSyncStateRecordKey {
      tenant_id: tenant_id.get(),
      account_id,
    };
    Ok(MailSyncStateRecord::get(&txn, &key).await?)
  }

  /// Queries all `mail_vanished` tombstones strictly newer than `since_mod_seq`.
  pub async fn query_vanished_since(
    &self,
    tenant_id: TenantId,
    account_id: u64,
    folder_id: Option<u32>,
    since_mod_seq: u64,
  ) -> Result<VanishedChanges> {
    let txn = self.begin_for(tenant_id, MailVanishedRecord::TABLE).await?;
    let sync_key = MailSyncStateRecordKey {
      tenant_id: tenant_id.get(),
      account_id,
    };
    let sync = MailSyncStateRecord::get(&txn, &sync_key).await?;
    let highest_mod_seq = sync.as_ref().map_or(INITIAL_MOD_SEQ_FLOOR, |s| s.last_mod_seq);
    let highest_deleted_mod_seq = sync
      .as_ref()
      .map_or(0, |s| s.highest_deleted_mod_seq);
    let history_truncated = since_mod_seq < highest_deleted_mod_seq;

    let shard = ShardKey::from_u64(tenant_id.get());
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

    let range = RowRange::forward(shard, start, end, usize::MAX);
    let mut scan = txn.scan(MailVanishedRecord::TABLE, &range).await?;
    let mut batch = RowBatch::new();
    let mut scratch = RowScratch::new();
    let mut item_li = Vec::new();
    while scan.next_batch(&mut batch, 256).await? > 0 {
      for raw in batch.iter() {
        scratch.clear();
        let row = decode_static_row_with::<MailVanishedRecord>(raw.val, &mut scratch)?;
        if row.account_id == account_id
          && row.mod_seq > since_mod_seq
          && folder_id.is_none_or(|fid| row.folder_id == fid)
        {
          item_li.push(row);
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

  /// Compacts `mail_vanished` tombstones up to `up_to_mod_seq` and advances `highest_deleted_mod_seq`.
  pub async fn prune_vanished_before(
    &self,
    tenant_id: TenantId,
    account_id: u64,
    up_to_mod_seq: u64,
    now_ms: u64,
  ) -> Result<u64> {
    let mut txn = self.begin_for(tenant_id, MailVanishedRecord::TABLE).await?;
    let mut sync = load_or_init_sync_state_in_txn(&mut txn, tenant_id, account_id, now_ms).await?;
    let cap = up_to_mod_seq.min(sync.last_mod_seq);
    let shard = ShardKey::from_u64(tenant_id.get());
    let start = MailVanishedRecordKey {
      tenant_id: tenant_id.get(),
      account_id,
      mod_seq: 0,
      message_id: 0,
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
    let range = RowRange::forward(shard, start, end, usize::MAX);
    let mut scan = txn.scan(MailVanishedRecord::TABLE, &range).await?;
    let mut batch = RowBatch::new();
    let mut scratch = RowScratch::new();
    let mut keys = Vec::new();
    while scan.next_batch(&mut batch, 256).await? > 0 {
      for raw in batch.iter() {
        scratch.clear();
        let row = decode_static_row_with::<MailVanishedRecord>(raw.val, &mut scratch)?;
        if row.account_id == account_id && row.mod_seq <= cap {
          keys.push(MailVanishedRecordKey {
            tenant_id: tenant_id.get(),
            account_id,
            mod_seq: row.mod_seq,
            message_id: row.message_id,
          });
        }
      }
    }
    drop(scan);

    let removed = keys.len() as u64;
    for key in keys {
      MailVanishedRecord::remove(&mut txn, &key).await?;
    }
    if cap > sync.highest_deleted_mod_seq {
      sync.highest_deleted_mod_seq = cap;
      sync.updated_ms = now_ms;
      MailSyncStateRecord::put(&mut txn, &sync).await?;
    }
    txn.commit().await?;
    Ok(removed)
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
