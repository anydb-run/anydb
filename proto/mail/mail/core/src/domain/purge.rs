//! Bounded batched tenant cascade purge across mail tables.

use anydb_rel_sys::{GlobalNameRow, mail_verify::sync_verify_queue_in_txn};
use anydb_spi_kv::{KvStore, WriteCond};
use anydb_spi_obj::ObjStore;
use anydb_spi_rel::{
  RelScan, RelStaticTable, RelTxn, RowBatch, RowRange, ShardKey, decode_static_row_at,
};
use anydb_spi_type::{RowScratch, TenantId};
use anydb_store::KvRelTxn;

use super::{finish_write, global_domain_key};
use crate::{
  error::Result,
  model::{
    AccountRecord, AccountRecordKey, AttachmentRecord, AttachmentRecordKey, CnameBaseRecord,
    CnameBaseRecordKey, DkimKeyRecord, DkimKeyRecordKey, DomainCheckRecord, DomainCheckRecordKey,
    MailDailyQuotaRecord, MailDailyQuotaRecordKey, MailDomainRecord, MailDomainRecordKey,
    MailSuppressionRecord, MailSuppressionRecordKey, MessageRecord, MessageRecordKey, OutboxRecord,
    OutboxRecordKey, RouteRuleRecord, RouteRuleRecordKey,
  },
  model_forward::{MailForwardDestRecord, MailForwardDestRecordKey},
  model_infra::{
    HostHealthRecord, HostHealthRecordKey, HostIpRecord, HostIpRecordKey, IpPoolMemberRecord,
    IpPoolMemberRecordKey, IpPoolRecord, IpPoolRecordKey, V6LeaseRecord, V6LeaseRecordKey,
  },
  model_quota::{
    MailQuotaGroupMemberRecord, MailQuotaGroupMemberRecordKey, MailQuotaGroupRecord,
    MailQuotaGroupRecordKey,
  },
  platform::MailPlane,
  reclaim::{MailObjReclaimEntry, RECLAIM_BODY_MAILBOX, RECLAIM_KIND_PENDING_DELETE, reclaim_key},
};

const PURGE_BATCH_SIZE: usize = 256;

impl<S: KvStore + Clone, O: ObjStore> MailPlane<S, O> {
  async fn scan_purge_batch<T: RelStaticTable<Key: Sized>>(
    &self,
    tenant_id: TenantId,
    shard: &ShardKey,
  ) -> Result<Option<(KvRelTxn<S>, Vec<T>)>> {
    let txn = self.begin_for(tenant_id, T::TABLE).await?;
    let mut scratch = RowScratch::new();
    let mut batch = RowBatch::new();
    let scan_res: Result<Vec<T>> = async {
      let mut scan = txn
        .scan(
          T::TABLE,
          &RowRange::all_in_shard(shard.clone(), PURGE_BATCH_SIZE),
        )
        .await?;
      let mut out = Vec::new();
      while scan.next_batch(&mut batch, PURGE_BATCH_SIZE).await? > 0 {
        for raw in batch.iter() {
          scratch.clear();
          out.push(decode_static_row_at::<T>(
            T::TABLE,
            raw.shard,
            raw.handle,
            raw.val,
            &mut scratch,
          )?);
        }
      }
      Ok(out)
    }
    .await;
    match scan_res {
      Ok(rows) if rows.is_empty() => {
        let _ = txn.rollback().await;
        Ok(None)
      }
      Ok(rows) => Ok(Some((txn, rows))),
      Err(err) => {
        let _ = txn.rollback().await;
        Err(err)
      }
    }
  }

  /// Removes all mail rows of a retired tenant in bounded per-table batches.
  pub async fn cascade_purge_tenant(&self, tenant_id: TenantId) -> Result<usize> {
    let tid = tenant_id.get();
    let shard = ShardKey::from_u64(tid);
    macro_rules! purge {
      ($row:ty, $key:ident $(, $f:ident)+) => {{
        let mut table_removed = 0usize;
        while let Some((mut txn, rows)) = self.scan_purge_batch::<$row>(tenant_id, &shard).await? {
          let count = rows.len();
          let step: Result<usize> = async {
            for r in rows {
              let k = $key { tenant_id: tid, $($f: r.$f),+ };
              <$row>::remove(&mut txn, &k).await?;
            }
            Ok(count)
          }
          .await;
          table_removed += finish_write(txn, step).await?;
          if count < PURGE_BATCH_SIZE {
            break;
          }
        }
        table_removed
      }};
    }

    let mut removed = 0usize;
    while let Some((mut txn, domain_li)) = self
      .scan_purge_batch::<MailDomainRecord>(tenant_id, &shard)
      .await?
    {
      let batch_len = domain_li.len();
      let step: Result<usize> = async {
        let mut count = 0usize;
        for domain in domain_li {
          let gkey = global_domain_key(domain.domain_norm);
          if let Some(existing) = GlobalNameRow::get(&txn, &gkey).await?
            && existing.tenant_id == tid
            && existing.subject_id == domain.domain_id
          {
            GlobalNameRow::remove(&mut txn, &gkey).await?;
            count += 1;
          }
          let dkey = MailDomainRecordKey {
            tenant_id: tid,
            domain_id: domain.domain_id,
          };
          MailDomainRecord::remove(&mut txn, &dkey).await?;
          count += 1;
        }
        Ok(count)
      }
      .await;
      removed += finish_write(txn, step).await?;
      if batch_len < PURGE_BATCH_SIZE {
        break;
      }
    }

    removed += purge!(CnameBaseRecord, CnameBaseRecordKey, base_id);
    while let Some((mut txn, check_li)) = self
      .scan_purge_batch::<DomainCheckRecord>(tenant_id, &shard)
      .await?
    {
      let count = check_li.len();
      let step: Result<usize> = async {
        for r in check_li {
          let k = DomainCheckRecordKey {
            tenant_id: tid,
            domain_id: r.domain_id,
          };
          sync_verify_queue_in_txn(&mut txn, tid, r.domain_id, r.next_check_ms, 0).await?;
          DomainCheckRecord::remove(&mut txn, &k).await?;
        }
        Ok(count)
      }
      .await;
      removed += finish_write(txn, step).await?;
      if count < PURGE_BATCH_SIZE {
        break;
      }
    }
    removed += purge!(DkimKeyRecord, DkimKeyRecordKey, domain_id, slot);
    removed += purge!(AccountRecord, AccountRecordKey, account_id);
    removed += purge!(
      RouteRuleRecord,
      RouteRuleRecordKey,
      domain_id,
      priority,
      rule_id
    );
    while let Some((mut txn, msg_li)) = self
      .scan_purge_batch::<MessageRecord>(tenant_id, &shard)
      .await?
    {
      let count = msg_li.len();
      let step: Result<usize> = async {
        for row in msg_li {
          txn.put_raw_cond(
            reclaim_key(tenant_id, row.account_id, row.message_id),
            icode::encode(&MailObjReclaimEntry {
              kind: RECLAIM_KIND_PENDING_DELETE,
              body_kind: RECLAIM_BODY_MAILBOX,
              tenant_id: tid,
              account_id: row.account_id,
              message_id: row.message_id,
              attachment_cnt: row.attachment_cnt,
              part_idx_li: (0..row.attachment_cnt).collect(),
              raw_pending: true,
              created_ms: row.created_ms,
              publish_token: 0,
              lease_until_ms: 0,
            }),
            WriteCond::None,
          )?;
          let mkey = MessageRecordKey {
            tenant_id: tid,
            account_id: row.account_id,
            message_id: row.message_id,
          };
          MessageRecord::remove(&mut txn, &mkey).await?;
        }
        Ok(count)
      }
      .await;
      removed += finish_write(txn, step).await?;
      if count < PURGE_BATCH_SIZE {
        break;
      }
    }
    removed += purge!(
      AttachmentRecord,
      AttachmentRecordKey,
      account_id,
      message_id,
      part_idx
    );
    removed += purge!(OutboxRecord, OutboxRecordKey, outbox_id);
    removed += purge!(HostIpRecord, HostIpRecordKey, host_id);
    removed += purge!(HostHealthRecord, HostHealthRecordKey, host_id);
    removed += purge!(IpPoolRecord, IpPoolRecordKey, pool_id);
    removed += purge!(
      IpPoolMemberRecord,
      IpPoolMemberRecordKey,
      pool_id,
      host_id,
      family_u8,
      addr_key
    );
    removed += purge!(V6LeaseRecord, V6LeaseRecordKey, domain_id, host_id);
    removed += purge!(
      MailDailyQuotaRecord,
      MailDailyQuotaRecordKey,
      scope_kind,
      scope_id
    );
    removed += purge!(
      MailSuppressionRecord,
      MailSuppressionRecordKey,
      account_id,
      rcpt_norm
    );
    removed += purge!(MailForwardDestRecord, MailForwardDestRecordKey, dest_norm);
    removed += purge!(MailQuotaGroupRecord, MailQuotaGroupRecordKey, group_id);
    removed += purge!(
      MailQuotaGroupMemberRecord,
      MailQuotaGroupMemberRecordKey,
      member_kind,
      member_id
    );
    Ok(removed)
  }
}
