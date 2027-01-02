//! Cross-instance mutual exclusion between active mail publication and object reclamation.

use anydb_spi_kv::{
  KeyVersion, KvErr, KvStore, KvTxn, LockMode, LockWaitPolicy, WriteCond, WriteItem, WriteOp,
};
use anydb_spi_obj::{DeleteCond, ObjKey, ObjStore};
use anydb_spi_type::TenantId;
use anydb_store::KvRelTxn;

use crate::{
  error::{Error, Result},
  key::{attachment_object_key, raw_object_key},
  platform::{MailPlane, current_ms},
  reclaim::{
    MailObjReclaimEntry, PUBLISH_LEASE_MS, RECLAIM_BODY_MAILBOX, RECLAIM_KIND_PENDING_DELETE,
    RECLAIM_KIND_PENDING_PUBLISH, RECLAIM_KIND_PUBLISHED, publish_lock_key, reclaim_key,
  },
};

pub(crate) struct PendingPublishGuard<S: KvStore> {
  pub(crate) kv_key: Vec<u8>,
  pub(crate) tenant_id: TenantId,
  pub(crate) account_id: u64,
  pub(crate) message_id: u64,
  pub(crate) written_raw: bool,
  pub(crate) written_att_cnt: u16,
  pub(crate) entry: MailObjReclaimEntry,
  pub(crate) publish_version: KeyVersion,
  pub(crate) lock_txn: Option<S::Txn>,
  pub(crate) skip_abort_on_err: bool,
  pub(crate) revoked_by_cleaner: bool,
}

impl<S: KvStore + Clone, O: ObjStore> MailPlane<S, O> {
  pub(crate) async fn begin_pending_publish(
    &self,
    tenant_id: TenantId,
    account_id: u64,
    message_id: u64,
    attachment_cnt: u16,
    created_ms: u64,
  ) -> Result<PendingPublishGuard<S>> {
    let kv_key = reclaim_key(tenant_id, account_id, message_id);
    let lock_key = publish_lock_key(tenant_id, account_id, message_id);

    let mut token_bytes = [0u8; 8];
    getrandom::fill(&mut token_bytes)?;
    let publish_token = u64::from_le_bytes(token_bytes).max(1);
    let lease_until_ms = current_ms().saturating_add(PUBLISH_LEASE_MS);

    let entry = MailObjReclaimEntry {
      kind: RECLAIM_KIND_PENDING_PUBLISH,
      body_kind: RECLAIM_BODY_MAILBOX,
      tenant_id: tenant_id.get(),
      account_id,
      message_id,
      attachment_cnt,
      part_idx_li: Vec::new(),
      raw_pending: true,
      created_ms,
      publish_token,
      lease_until_ms,
    };

    let mut lock_txn = self.store().begin(None).await?;
    if let Err(err) = lock_txn
      .lock_keys(
        &[lock_key.as_slice()],
        LockMode::Exclusive,
        LockWaitPolicy::NoWait,
        None,
      )
      .await
    {
      let _ = lock_txn.rollback().await;
      return Err(err.into());
    }

    let encoded = entry.encode()?;
    let fence = self.store().shard_fence(&kv_key)?;
    let commit_ts = match self
      .store()
      .write_batch(
        &[fence],
        &[WriteItem {
          key: kv_key.clone(),
          op: WriteOp::Put(encoded),
          cond: WriteCond::IfAbsent,
        }],
        None,
      )
      .await
    {
      Ok(ts) => ts,
      Err(err) => {
        let _ = lock_txn.rollback().await;
        return Err(err.into());
      }
    };

    Ok(PendingPublishGuard {
      kv_key,
      tenant_id,
      account_id,
      message_id,
      written_raw: false,
      written_att_cnt: 0,
      entry,
      publish_version: KeyVersion::from_hlc(commit_ts),
      lock_txn: Some(lock_txn),
      skip_abort_on_err: false,
      revoked_by_cleaner: false,
    })
  }

  pub(crate) async fn verify_and_consume_publish_in_txn(
    txn: &mut KvRelTxn<S>,
    publish: &mut PendingPublishGuard<S>,
  ) -> Result<()> {
    let Some(raw_guard) = txn.get_raw(&publish.kv_key).await? else {
      publish.skip_abort_on_err = true;
      publish.revoked_by_cleaner = true;
      return Err(Error::Conflict);
    };
    let cur_entry = MailObjReclaimEntry::decode(&raw_guard)?;
    if cur_entry.kind != RECLAIM_KIND_PENDING_PUBLISH
      || cur_entry.publish_token != publish.entry.publish_token
    {
      publish.skip_abort_on_err = true;
      publish.revoked_by_cleaner = true;
      return Err(Error::Conflict);
    }
    let mut published = cur_entry;
    published.kind = RECLAIM_KIND_PUBLISHED;
    published.part_idx_li.clear();
    published.attachment_cnt = 0;
    published.raw_pending = false;
    published.lease_until_ms = 0;
    txn.put_raw_cond(
      publish.kv_key.clone(),
      published.encode()?,
      WriteCond::IfVersion(publish.publish_version),
    )?;
    Ok(())
  }

  pub(crate) async fn release_publish_lock(&self, publish: &mut PendingPublishGuard<S>) {
    if let Some(lock_txn) = publish.lock_txn.take() {
      let _ = lock_txn.rollback().await;
    }
  }

  pub(crate) async fn finish_pending_publish(
    &self,
    mut publish: PendingPublishGuard<S>,
    commit_ver: KeyVersion,
  ) {
    self.release_publish_lock(&mut publish).await;
    let _ = self
      .delete_reclaim_entry_if_version(&publish.kv_key, commit_ver)
      .await;
  }

  pub(crate) async fn abort_pending_publish(&self, publish: &mut PendingPublishGuard<S>) {
    if publish.skip_abort_on_err {
      if publish.revoked_by_cleaner {
        self.cleanup_revoked_objects(publish).await;
      }
      self.release_publish_lock(publish).await;
      return;
    }

    let mut aborted = publish.entry.clone();
    aborted.kind = RECLAIM_KIND_PENDING_DELETE;
    aborted.publish_token = 0;
    aborted.lease_until_ms = 0;

    let mut revoked_by_cleaner = false;
    if let Ok(encoded) = aborted.encode()
      && let Ok(fence) = self.store().shard_fence(&publish.kv_key)
    {
      match self
        .store()
        .write_batch(
          &[fence],
          &[WriteItem {
            key: publish.kv_key.clone(),
            op: WriteOp::Put(encoded),
            cond: WriteCond::IfVersion(publish.publish_version),
          }],
          None,
        )
        .await
      {
        Ok(_) => {}
        Err(KvErr::VersionMismatch | KvErr::KeyNotFound) => {
          revoked_by_cleaner = true;
        }
        Err(_) => {}
      }
    }
    if revoked_by_cleaner {
      self.cleanup_revoked_objects(publish).await;
    }
    self.release_publish_lock(publish).await;
  }

  async fn cleanup_revoked_objects(&self, publish: &PendingPublishGuard<S>) {
    // Only discard staged blobs when catalog row creation is confirmed absent.
    let Ok(None) = self
      .get_message(publish.tenant_id, publish.account_id, publish.message_id)
      .await
    else {
      return;
    };
    for part_idx in 0..publish.written_att_cnt {
      let key_text = attachment_object_key(
        publish.tenant_id.get(),
        publish.account_id,
        publish.message_id,
        part_idx,
      );
      if let Ok(obj_key) = ObjKey::parse(&key_text) {
        let _ = self.obj.delete(&obj_key, DeleteCond::any()).await;
      }
    }
    if publish.written_raw {
      let raw_text = raw_object_key(
        publish.tenant_id.get(),
        publish.account_id,
        publish.message_id,
      );
      if let Ok(obj_key) = ObjKey::parse(&raw_text) {
        let _ = self.obj.delete(&obj_key, DeleteCond::any()).await;
      }
    }
  }

  pub(crate) async fn is_publish_locked(
    &self,
    tenant_id: TenantId,
    account_id: u64,
    message_id: u64,
  ) -> Result<bool> {
    let lock_key = publish_lock_key(tenant_id, account_id, message_id);
    let mut txn = self.store().begin(None).await?;
    match txn
      .lock_keys(
        &[lock_key.as_slice()],
        LockMode::Exclusive,
        LockWaitPolicy::NoWait,
        None,
      )
      .await
    {
      Ok(()) => {
        let _ = txn.rollback().await;
        Ok(false)
      }
      Err(KvErr::KeyLocked) => {
        let _ = txn.rollback().await;
        Ok(true)
      }
      Err(err) => {
        let _ = txn.rollback().await;
        Err(err.into())
      }
    }
  }

  pub(crate) async fn revoke_pending_publish_if_version(
    &self,
    kv_key: &[u8],
    entry: &MailObjReclaimEntry,
    expected_ver: KeyVersion,
  ) -> Result<Option<(MailObjReclaimEntry, KeyVersion)>> {
    let mut revoked = entry.clone();
    revoked.kind = RECLAIM_KIND_PENDING_DELETE;
    revoked.publish_token = 0;
    revoked.lease_until_ms = 0;
    let encoded = revoked.encode()?;
    let fence = self.store().shard_fence(kv_key)?;
    match self
      .store()
      .write_batch(
        &[fence],
        &[WriteItem {
          key: kv_key.to_vec(),
          op: WriteOp::Put(encoded),
          cond: WriteCond::IfVersion(expected_ver),
        }],
        None,
      )
      .await
    {
      Ok(ts) => Ok(Some((revoked, KeyVersion::from_hlc(ts)))),
      Err(KvErr::VersionMismatch | KvErr::KeyNotFound) => Ok(None),
      Err(err) => Err(err.into()),
    }
  }

  pub(crate) async fn delete_reclaim_entry_if_version(
    &self,
    kv_key: &[u8],
    expected_ver: KeyVersion,
  ) -> Result<bool> {
    let fence = self.store().shard_fence(kv_key)?;
    match self
      .store()
      .write_batch(
        &[fence],
        &[WriteItem {
          key: kv_key.to_vec(),
          op: WriteOp::Delete,
          cond: WriteCond::IfVersion(expected_ver),
        }],
        None,
      )
      .await
    {
      Ok(_) => Ok(true),
      Err(KvErr::VersionMismatch | KvErr::KeyNotFound) => Ok(false),
      Err(err) => Err(err.into()),
    }
  }

  pub(crate) async fn put_reclaim_entry_if_version(
    &self,
    kv_key: &[u8],
    entry: &MailObjReclaimEntry,
    expected_ver: KeyVersion,
  ) -> Result<Option<KeyVersion>> {
    let encoded = entry.encode()?;
    let fence = self.store().shard_fence(kv_key)?;
    match self
      .store()
      .write_batch(
        &[fence],
        &[WriteItem {
          key: kv_key.to_vec(),
          op: WriteOp::Put(encoded),
          cond: WriteCond::IfVersion(expected_ver),
        }],
        None,
      )
      .await
    {
      Ok(ts) => Ok(Some(KeyVersion::from_hlc(ts))),
      Err(KvErr::VersionMismatch | KvErr::KeyNotFound) => Ok(None),
      Err(err) => Err(err.into()),
    }
  }
}
