//! Per-account mail folder CRUD, default system folder provisioning, and subscription state (`ML28`).

use anydb_spi_kv::KvStore;
use anydb_spi_obj::ObjStore;
use anydb_spi_rel::{
  RelIndex, RelKey, RelRow, RelScan, RelStaticTable, RelTxn, RowBatch, RowRange, ShardKey,
  decode_static_row_with,
};
use anydb_spi_type::{Datum, IndexId, RowScratch, TenantId};
use anydb_store::KvRelTxn;
use ihash::{HashSet as IHashSet, HashSetExt as _};

use crate::{
  error::{Error, Result},
  model::{AccountRecord, AccountRecordKey},
  model_folder::{
    DEFAULT_SYSTEM_FOLDERS, FIRST_CUSTOM_FOLDER_ID, FOLDER_ARCHIVE, FOLDER_DRAFTS, FOLDER_INBOX,
    FOLDER_JUNK, FOLDER_SENT, FOLDER_TRASH, MailFolderRecord, MailFolderRecordKey,
  },
  model_sync::{INITIAL_MOD_SEQ_FLOOR, MailSyncStateRecord},
  platform::MailPlane,
  sync::{bump_mailbox_mod_seq, load_or_init_sync_state_in_txn},
};

const FOLDER_IDX_NAME: IndexId = IndexId::new(1);
const MAX_FOLDER_DEPTH: usize = 1024;

fn account_folder_bounds(tenant_id: TenantId, account_id: u64) -> (Vec<u8>, Vec<u8>) {
  let start = MailFolderRecordKey {
    tenant_id: tenant_id.get(),
    account_id,
    folder_id: 0,
  }
  .to_handle()
  .into_vec();
  let end = if let Some(next_acct) = account_id.checked_add(1) {
    MailFolderRecordKey {
      tenant_id: tenant_id.get(),
      account_id: next_acct,
      folder_id: 0,
    }
    .to_handle()
    .into_vec()
  } else {
    Vec::new()
  };
  (start, end)
}

/// Request parameters for creating a custom mailbox folder (`ML28`).
#[derive(Debug, Clone)]
pub struct CreateFolderReq<'a> {
  /// Owning tenant identifier.
  pub tenant_id: TenantId,
  /// Owning mail account identifier.
  pub account_id: u64,
  /// Parent folder identifier (`0` denotes top-level folder).
  pub parent_id: u32,
  /// Display folder name.
  pub name: &'a str,
  /// RFC 6154 / JMAP role flags (`SPECIAL_USE_*`).
  pub special_use_mask: u16,
  /// Initial IMAP/JMAP subscription visibility.
  pub subscribed: bool,
  /// Creation timestamp in milliseconds.
  pub now_ms: u64,
}

/// Request parameters for renaming or reparenting a custom mailbox folder (`ML28`).
#[derive(Debug, Clone)]
pub struct RenameFolderReq<'a> {
  /// Owning tenant identifier.
  pub tenant_id: TenantId,
  /// Owning mail account identifier.
  pub account_id: u64,
  /// Target custom folder identifier.
  pub folder_id: u32,
  /// New parent folder identifier (`0` for root level).
  pub new_parent_id: u32,
  /// New display folder name.
  pub new_name: &'a str,
  /// Update timestamp in milliseconds.
  pub now_ms: u64,
}

struct FolderConflictQuery<'a> {
  tenant_id: TenantId,
  account_id: u64,
  parent_id: u32,
  name_norm: &'a str,
  exclude_folder_id: Option<u32>,
}

fn normalize_folder_name(raw: &str) -> Result<(String, String)> {
  let display = raw.trim();
  if display.is_empty()
    || display.len() > 128
    || display.bytes().any(|b| matches!(b, b'\r' | b'\n' | b'\0'))
  {
    return Err(Error::InvalidArgument("folder name syntax"));
  }
  Ok((display.to_owned(), display.to_ascii_lowercase()))
}

const fn is_system_folder_id(folder_id: u32) -> bool {
  matches!(
    folder_id,
    FOLDER_INBOX | FOLDER_SENT | FOLDER_DRAFTS | FOLDER_JUNK | FOLDER_TRASH | FOLDER_ARCHIVE
  )
}

/// Provisions missing built-in system folders (`Inbox`..=`Archive`) inside `txn`.
pub(crate) async fn init_system_folders_in_txn<S: KvStore>(
  txn: &mut KvRelTxn<S>,
  tenant_id: TenantId,
  account_id: u64,
  now_ms: u64,
) -> Result<()> {
  for &(folder_id, name, special_use_mask) in DEFAULT_SYSTEM_FOLDERS {
    let key = MailFolderRecordKey {
      tenant_id: tenant_id.get(),
      account_id,
      folder_id,
    };
    if MailFolderRecord::get(txn, &key).await?.is_some() {
      continue;
    }
    let row = MailFolderRecord {
      account_id,
      folder_id,
      tenant_id: tenant_id.get(),
      parent_id: 0,
      name: name.to_owned(),
      name_norm: name.to_ascii_lowercase(),
      special_use_mask,
      subscribed: true,
      uid_validity: folder_id,
      next_uid: 1,
      highest_mod_seq: INITIAL_MOD_SEQ_FLOOR,
      total_cnt: 0,
      unread_cnt: 0,
      size_byte: 0,
      is_system: true,
      created_ms: now_ms,
      updated_ms: now_ms,
    };
    MailFolderRecord::put(txn, &row).await?;
  }
  Ok(())
}

/// Loads `folder_id`, lazily provisioning built-in system folders if missing (`1..=6`).
pub(crate) async fn ensure_target_folder_in_txn<S: KvStore>(
  txn: &mut KvRelTxn<S>,
  tenant_id: TenantId,
  account_id: u64,
  folder_id: u32,
  now_ms: u64,
) -> Result<MailFolderRecord> {
  let key = MailFolderRecordKey {
    tenant_id: tenant_id.get(),
    account_id,
    folder_id,
  };
  if let Some(folder) = MailFolderRecord::get(txn, &key).await? {
    return Ok(folder);
  }
  if is_system_folder_id(folder_id) {
    init_system_folders_in_txn(txn, tenant_id, account_id, now_ms).await?;
    if let Some(folder) = MailFolderRecord::get(txn, &key).await? {
      return Ok(folder);
    }
  }
  Err(Error::NotFound)
}

impl<S: KvStore + Clone, O: ObjStore> MailPlane<S, O> {
  async fn find_folder_conflict_in_txn(
    &self,
    txn: &KvRelTxn<S>,
    query: &FolderConflictQuery<'_>,
  ) -> Result<bool> {
    let key_li = [
      Datum::Uint8(query.tenant_id.get()),
      Datum::Uint8(query.account_id),
      Datum::Uint4(query.parent_id),
      Datum::Text(query.name_norm),
    ];
    let shard = ShardKey::from_u64(query.tenant_id.get());
    let handle_li = self
      .rel
      .lookup(
        txn,
        MailFolderRecord::TABLE,
        &shard,
        FOLDER_IDX_NAME,
        &key_li,
      )
      .await?;
    for handle in handle_li {
      let mut decoded = MailFolderRecordKey::decode(handle.as_slice())?;
      decoded.tenant_id = query.tenant_id.get();
      if Some(decoded.folder_id) == query.exclude_folder_id {
        continue;
      }
      if let Some(row) = MailFolderRecord::get(txn, &decoded).await?
        && row.account_id == query.account_id
        && row.parent_id == query.parent_id
        && row.name_norm == query.name_norm
      {
        return Ok(true);
      }
    }
    Ok(false)
  }

  /// Creates a custom mailbox folder with an independent `UIDVALIDITY` and `UIDNEXT = 1`.
  pub async fn create_folder(&self, req: &CreateFolderReq<'_>) -> Result<MailFolderRecord> {
    let (display, name_norm) = normalize_folder_name(req.name)?;
    let mut txn = self
      .begin_for(req.tenant_id, MailFolderRecord::TABLE)
      .await?;
    let acct_key = AccountRecordKey {
      tenant_id: req.tenant_id.get(),
      account_id: req.account_id,
    };
    if AccountRecord::get(&txn, &acct_key).await?.is_none() {
      let _ = txn.rollback().await;
      return Err(Error::NotFound);
    }
    init_system_folders_in_txn(&mut txn, req.tenant_id, req.account_id, req.now_ms).await?;

    if req.parent_id != 0 {
      let parent_key = MailFolderRecordKey {
        tenant_id: req.tenant_id.get(),
        account_id: req.account_id,
        folder_id: req.parent_id,
      };
      if MailFolderRecord::get(&txn, &parent_key).await?.is_none() {
        let _ = txn.rollback().await;
        return Err(Error::NotFound);
      }
    }
    if self
      .find_folder_conflict_in_txn(
        &txn,
        &FolderConflictQuery {
          tenant_id: req.tenant_id,
          account_id: req.account_id,
          parent_id: req.parent_id,
          name_norm: &name_norm,
          exclude_folder_id: None,
        },
      )
      .await?
    {
      let _ = txn.rollback().await;
      return Err(Error::Conflict);
    }

    let mut sync =
      load_or_init_sync_state_in_txn(&mut txn, req.tenant_id, req.account_id, req.now_ms).await?;
    let folder_id = sync.next_folder_id.max(FIRST_CUSTOM_FOLDER_ID);
    sync.next_folder_id = folder_id.saturating_add(1);
    let mod_seq = bump_mailbox_mod_seq(&mut sync, req.now_ms);
    let record = MailFolderRecord {
      account_id: req.account_id,
      folder_id,
      tenant_id: req.tenant_id.get(),
      parent_id: req.parent_id,
      name: display,
      name_norm,
      special_use_mask: req.special_use_mask,
      subscribed: req.subscribed,
      uid_validity: folder_id,
      next_uid: 1,
      highest_mod_seq: mod_seq,
      total_cnt: 0,
      unread_cnt: 0,
      size_byte: 0,
      is_system: false,
      created_ms: req.now_ms,
      updated_ms: req.now_ms,
    };
    MailSyncStateRecord::put(&mut txn, &sync).await?;
    MailFolderRecord::put(&mut txn, &record).await?;
    txn.commit().await?;
    Ok(record)
  }

  /// Renames or reparents a custom mailbox folder (`folder.is_system` folders are protected).
  pub async fn rename_folder(&self, req: &RenameFolderReq<'_>) -> Result<MailFolderRecord> {
    if req.new_parent_id == req.folder_id {
      return Err(Error::InvalidArgument("folder cannot parent itself"));
    }
    let (display, name_norm) = normalize_folder_name(req.new_name)?;
    let mut txn = self
      .begin_for(req.tenant_id, MailFolderRecord::TABLE)
      .await?;
    let key = MailFolderRecordKey {
      tenant_id: req.tenant_id.get(),
      account_id: req.account_id,
      folder_id: req.folder_id,
    };
    let Some(mut folder) = MailFolderRecord::get(&txn, &key).await? else {
      let _ = txn.rollback().await;
      return Err(Error::NotFound);
    };
    if folder.is_system {
      let _ = txn.rollback().await;
      return Err(Error::InvalidArgument("cannot rename system folder"));
    }
    if req.new_parent_id != 0 {
      let mut visited: IHashSet<u32> = IHashSet::new();
      let mut cur = req.new_parent_id;
      while cur != 0 {
        if cur == req.folder_id {
          let _ = txn.rollback().await;
          return Err(Error::InvalidArgument("folder parent cycle"));
        }
        if !visited.insert(cur) || visited.len() > MAX_FOLDER_DEPTH {
          let _ = txn.rollback().await;
          return Err(Error::InvalidRow("corrupt folder parent cycle"));
        }
        let p_key = MailFolderRecordKey {
          tenant_id: req.tenant_id.get(),
          account_id: req.account_id,
          folder_id: cur,
        };
        let Some(parent_row) = MailFolderRecord::get(&txn, &p_key).await? else {
          let _ = txn.rollback().await;
          return Err(Error::NotFound);
        };
        cur = parent_row.parent_id;
      }
    }
    if self
      .find_folder_conflict_in_txn(
        &txn,
        &FolderConflictQuery {
          tenant_id: req.tenant_id,
          account_id: req.account_id,
          parent_id: req.new_parent_id,
          name_norm: &name_norm,
          exclude_folder_id: Some(req.folder_id),
        },
      )
      .await?
    {
      let _ = txn.rollback().await;
      return Err(Error::Conflict);
    }

    let mut sync =
      load_or_init_sync_state_in_txn(&mut txn, req.tenant_id, req.account_id, req.now_ms).await?;
    let mod_seq = bump_mailbox_mod_seq(&mut sync, req.now_ms);
    folder.parent_id = req.new_parent_id;
    folder.name = display;
    folder.name_norm = name_norm;
    folder.highest_mod_seq = mod_seq;
    folder.updated_ms = req.now_ms;
    MailSyncStateRecord::put(&mut txn, &sync).await?;
    MailFolderRecord::put(&mut txn, &folder).await?;
    txn.commit().await?;
    Ok(folder)
  }

  /// Deletes an empty custom folder without children; rejects deleting system or non-empty folders.
  pub async fn delete_folder(
    &self,
    tenant_id: TenantId,
    account_id: u64,
    folder_id: u32,
    now_ms: u64,
  ) -> Result<bool> {
    let mut txn = self.begin_for(tenant_id, MailFolderRecord::TABLE).await?;
    let key = MailFolderRecordKey {
      tenant_id: tenant_id.get(),
      account_id,
      folder_id,
    };
    let Some(folder) = MailFolderRecord::get(&txn, &key).await? else {
      let _ = txn.rollback().await;
      return Ok(false);
    };
    if folder.is_system {
      let _ = txn.rollback().await;
      return Err(Error::InvalidArgument("cannot delete system folder"));
    }
    if folder.total_cnt > 0 {
      let _ = txn.rollback().await;
      return Err(Error::Conflict);
    }
    let shard = ShardKey::from_u64(tenant_id.get());
    let (start, end) = account_folder_bounds(tenant_id, account_id);
    let range = RowRange::forward(shard, start, end, usize::MAX);
    let mut scan = txn.scan(MailFolderRecord::TABLE, &range).await?;
    let mut batch = RowBatch::new();
    let mut scratch = RowScratch::new();
    let mut has_child = false;
    while !has_child && scan.next_batch(&mut batch, 256).await? > 0 {
      for raw in batch.iter() {
        scratch.clear();
        let row = decode_static_row_with::<MailFolderRecord>(raw.val, &mut scratch)?;
        if row.account_id == account_id && row.parent_id == folder_id {
          has_child = true;
          break;
        }
      }
    }
    drop(scan);
    if has_child {
      let _ = txn.rollback().await;
      return Err(Error::Conflict);
    }

    let mut sync = load_or_init_sync_state_in_txn(&mut txn, tenant_id, account_id, now_ms).await?;
    let _ = bump_mailbox_mod_seq(&mut sync, now_ms);
    MailSyncStateRecord::put(&mut txn, &sync).await?;
    MailFolderRecord::remove(&mut txn, &key).await?;
    txn.commit().await?;
    Ok(true)
  }

  /// Toggles IMAP/JMAP subscription visibility for `folder_id`.
  pub async fn set_folder_subscribed(
    &self,
    tenant_id: TenantId,
    account_id: u64,
    folder_id: u32,
    subscribed: bool,
    now_ms: u64,
  ) -> Result<MailFolderRecord> {
    let mut txn = self.begin_for(tenant_id, MailFolderRecord::TABLE).await?;
    let mut folder =
      ensure_target_folder_in_txn(&mut txn, tenant_id, account_id, folder_id, now_ms).await?;
    let mut sync = load_or_init_sync_state_in_txn(&mut txn, tenant_id, account_id, now_ms).await?;
    let mod_seq = bump_mailbox_mod_seq(&mut sync, now_ms);
    folder.subscribed = subscribed;
    folder.highest_mod_seq = mod_seq;
    folder.updated_ms = now_ms;
    MailSyncStateRecord::put(&mut txn, &sync).await?;
    MailFolderRecord::put(&mut txn, &folder).await?;
    txn.commit().await?;
    Ok(folder)
  }

  /// Loads one folder by identifier.
  pub async fn get_folder(
    &self,
    tenant_id: TenantId,
    account_id: u64,
    folder_id: u32,
  ) -> Result<Option<MailFolderRecord>> {
    let txn = self.begin_for(tenant_id, MailFolderRecord::TABLE).await?;
    let key = MailFolderRecordKey {
      tenant_id: tenant_id.get(),
      account_id,
      folder_id,
    };
    Ok(MailFolderRecord::get(&txn, &key).await?)
  }

  /// Resolves one folder by `(parent_id, name)` case-insensitively.
  pub async fn folder_by_name(
    &self,
    tenant_id: TenantId,
    account_id: u64,
    parent_id: u32,
    name: &str,
  ) -> Result<Option<MailFolderRecord>> {
    let (_, name_norm) = normalize_folder_name(name)?;
    let txn = self.begin_for(tenant_id, MailFolderRecord::TABLE).await?;
    let key_li = [
      Datum::Uint8(tenant_id.get()),
      Datum::Uint8(account_id),
      Datum::Uint4(parent_id),
      Datum::Text(name_norm.as_str()),
    ];
    let shard = ShardKey::from_u64(tenant_id.get());
    let handle_li = self
      .rel
      .lookup(
        &txn,
        MailFolderRecord::TABLE,
        &shard,
        FOLDER_IDX_NAME,
        &key_li,
      )
      .await?;
    for handle in handle_li {
      let mut decoded = MailFolderRecordKey::decode(handle.as_slice())?;
      decoded.tenant_id = tenant_id.get();
      if let Some(row) = MailFolderRecord::get(&txn, &decoded).await?
        && row.account_id == account_id
        && row.parent_id == parent_id
        && row.name_norm == name_norm
      {
        return Ok(Some(row));
      }
    }
    Ok(None)
  }

  /// Lists all folders owned by `account_id` ordered by `folder_id`.
  pub async fn list_folders(
    &self,
    tenant_id: TenantId,
    account_id: u64,
  ) -> Result<Vec<MailFolderRecord>> {
    let txn = self.begin_for(tenant_id, MailFolderRecord::TABLE).await?;
    let shard = ShardKey::from_u64(tenant_id.get());
    let (start, end) = account_folder_bounds(tenant_id, account_id);
    let range = RowRange::forward(shard, start, end, usize::MAX);
    let mut scan = txn.scan(MailFolderRecord::TABLE, &range).await?;
    let mut batch = RowBatch::new();
    let mut scratch = RowScratch::new();
    let mut rows = Vec::new();
    while scan.next_batch(&mut batch, 256).await? > 0 {
      for raw in batch.iter() {
        scratch.clear();
        let row = decode_static_row_with::<MailFolderRecord>(raw.val, &mut scratch)?;
        if row.account_id == account_id {
          rows.push(row);
        }
      }
    }
    rows.sort_by_key(|row| row.folder_id);
    Ok(rows)
  }

  /// Lists subscribed folders owned by `account_id` for IMAP `LSUB` / JMAP.
  pub async fn list_subscribed_folders(
    &self,
    tenant_id: TenantId,
    account_id: u64,
  ) -> Result<Vec<MailFolderRecord>> {
    Ok(
      self
        .list_folders(tenant_id, account_id)
        .await?
        .into_iter()
        .filter(|row| row.subscribed)
        .collect(),
    )
  }
}
