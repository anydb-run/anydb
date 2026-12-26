//! Mail domain ownership, verification CAS, DKIM rotation and tenant cascade cleanup.

use anydb_rel_sys::{GlobalNameRow, GlobalNameRowKey};
use anydb_spi_kv::{KvStore, WriteCond};
use anydb_spi_obj::ObjStore;
use anydb_spi_rel::{
  PutMode, RelErr, RelIndex, RelKey, RelRow, RelScan, RelStaticTable, RelTxn, RowBatch, RowBytes,
  RowRange, ShardKey, decode_static_row_with,
};
use anydb_spi_tenant::AncestorPath;
use anydb_spi_type::{Datum, EngineId, IndexId, RowScratch, TenantId};
use anydb_store::KvRelTxn;

use crate::{
  dkim::{RSA_PQ_SECRET_LEN, decrypt_rsa_secret, dkim_aad, generate_rsa_secret},
  error::{Error, Result},
  model::{
    AccountRecord, AccountRecordKey, AttachmentRecord, AttachmentRecordKey, CnameBaseRecord,
    CnameBaseRecordKey, DKIM_ACTIVE, DKIM_ALG_RSA2048, DKIM_EMPTY, DKIM_RETIRING, DKIM_REVOKED,
    DKIM_WARMUP, DkimKeyRecord, DkimKeyRecordKey, DomainCheckRecord, DomainCheckRecordKey,
    MailDailyQuotaRecord, MailDailyQuotaRecordKey, MailDomainRecord, MailDomainRecordKey,
    MailSuppressionRecord, MailSuppressionRecordKey, MessageRecord, MessageRecordKey, OutboxRecord,
    OutboxRecordKey, RouteRuleRecord, RouteRuleRecordKey, VERIFY_PENDING, VERIFY_VERIFIED,
  },
  model_infra::{
    HostHealthRecord, HostHealthRecordKey, HostIpRecord, HostIpRecordKey, IpPoolMemberRecord,
    IpPoolMemberRecordKey, IpPoolRecord, IpPoolRecordKey, MailAllocCategory, V6LeaseRecord,
    V6LeaseRecordKey,
  },
  platform::MailPlane,
  reclaim::{MailObjReclaimEntry, RECLAIM_BODY_MAILBOX, RECLAIM_KIND_PENDING_DELETE, reclaim_key},
};

const GLOBAL_NAME_KIND_DOMAIN: u8 = 1;
const DOMAIN_IDX_NAME: IndexId = IndexId::new(1);
const PURGE_BATCH_SIZE: usize = 256;

async fn finish_read<S: KvStore, T>(txn: KvRelTxn<S>, res: Result<T>) -> Result<T> {
  let _ = txn.rollback().await;
  res
}

fn global_domain_key(name: String) -> GlobalNameRowKey {
  GlobalNameRowKey {
    kind: GLOBAL_NAME_KIND_DOMAIN,
    engine_id: EngineId::MAIL.get(),
    name,
  }
}

async fn finish_write<S: KvStore, T>(txn: KvRelTxn<S>, res: Result<T>) -> Result<T> {
  match res {
    Ok(val) => {
      txn.commit().await?;
      Ok(val)
    }
    Err(err) => {
      let _ = txn.rollback().await;
      Err(err)
    }
  }
}

/// Returns the deterministic stateless CNAME selector slug of a domain id.
pub fn cname_slug(domain_id: u64) -> String {
  format!("c{domain_id:x}")
}

/// DKIM retiring grace period of 48 hours.
pub const DKIM_RETIRE_MS: u64 = 48 * 3600 * 1000;

/// Normalizes one domain name and rejects empty or malformed values.
pub fn normalize_domain(raw: &str) -> Result<String> {
  let trimmed = raw.trim_end_matches('.');
  if trimmed.is_empty() || trimmed.len() > 253 {
    return Err(Error::InvalidArgument("domain name length"));
  }
  let norm = trimmed.to_ascii_lowercase();
  if norm.split('.').any(|label| {
    label.is_empty()
      || label.len() > 63
      || label.starts_with('-')
      || label.ends_with('-')
      || !label
        .bytes()
        .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'-')
  }) {
    return Err(Error::InvalidArgument("domain name syntax"));
  }
  Ok(norm)
}

impl<S: KvStore + Clone, O: ObjStore> MailPlane<S, O> {
  /// Creates one pending domain and its initial check row.
  pub async fn create_domain(
    &self,
    tenant_id: TenantId,
    raw_domain: &str,
    cname_base_id: u64,
    ipv4_pool_id: u64,
    now_ms: u64,
  ) -> Result<(MailDomainRecord, DomainCheckRecord)> {
    let domain_norm = normalize_domain(raw_domain)?;
    if self
      .domain_by_name(tenant_id, &domain_norm)
      .await?
      .is_some()
    {
      return Err(Error::Conflict);
    }
    let domain_id = self.alloc_id(MailAllocCategory::Domain).await?;
    let mut verify_token = [0u8; 16];
    getrandom::fill(&mut verify_token)?;
    let domain = MailDomainRecord {
      domain_id,
      tenant_id: tenant_id.get(),
      domain_norm,
      cname_base_id,
      verify_token: verify_token.to_vec(),
      ipv4_pool_id,
      preferred_host_id: None,
      user_send_enabled: true,
      user_recv_enabled: true,
      daily_send_quota: 1000,
      created_ms: now_ms,
      updated_ms: now_ms,
    };
    let check = DomainCheckRecord {
      domain_id,
      tenant_id: tenant_id.get(),
      verify_state: VERIFY_PENDING,
      send_gate_ok: false,
      ownership_ok: false,
      dkim_s1_ok: false,
      dkim_s2_ok: false,
      rp_ok: false,
      spf_ok: false,
      dmarc_ok: false,
      mx_ok: false,
      spf_lookup_cnt: 0,
      consecutive_fail_cnt: 0,
      grace_until_ms: 0,
      next_check_ms: now_ms,
      last_check_code: 0,
      last_check_ms: 0,
    };
    let mut txn = self.begin_for(tenant_id, MailDomainRecord::TABLE).await?;
    let res: Result<()> = async {
      MailDomainRecord::put(&mut txn, &domain).await?;
      DomainCheckRecord::put(&mut txn, &check).await?;
      Ok(())
    }
    .await;
    finish_write(txn, res).await?;
    Ok((domain, check))
  }

  /// Loads one domain row.
  pub async fn get_domain(
    &self,
    tenant_id: TenantId,
    domain_id: u64,
  ) -> Result<Option<MailDomainRecord>> {
    let txn = self.begin_for(tenant_id, MailDomainRecord::TABLE).await?;
    let key = MailDomainRecordKey {
      tenant_id: tenant_id.get(),
      domain_id,
    };
    let res = MailDomainRecord::get(&txn, &key).await.map_err(Error::from);
    finish_read(txn, res).await
  }

  /// Looks up one domain row by normalized name within `tenant_id`.
  pub async fn domain_by_name(
    &self,
    tenant_id: TenantId,
    raw_domain: &str,
  ) -> Result<Option<MailDomainRecord>> {
    let domain_norm = normalize_domain(raw_domain)?;
    let txn = self.begin_for(tenant_id, MailDomainRecord::TABLE).await?;
    let res: Result<Option<MailDomainRecord>> = async {
      let key_li = [
        Datum::Uint8(tenant_id.get()),
        Datum::Text(domain_norm.as_str()),
      ];
      let shard = ShardKey::from_u64(tenant_id.get());
      let handle_li = self
        .rel
        .lookup(
          &txn,
          MailDomainRecord::TABLE,
          &shard,
          DOMAIN_IDX_NAME,
          &key_li,
        )
        .await?;
      for handle in handle_li {
        let decoded = MailDomainRecordKey::decode(handle.as_slice())?;
        let key = MailDomainRecordKey {
          tenant_id: tenant_id.get(),
          domain_id: decoded.domain_id,
        };
        if let Some(domain) = MailDomainRecord::get(&txn, &key).await?
          && domain.domain_norm == domain_norm
        {
          return Ok(Some(domain));
        }
      }
      Ok(None)
    }
    .await;
    finish_read(txn, res).await
  }

  /// Looks up global ownership `(tenant_id, domain_id)` for a verified domain via `global_name` (252).
  pub async fn find_domain_global(&self, raw_domain: &str) -> Result<Option<(TenantId, u64)>> {
    let domain_norm = normalize_domain(raw_domain)?;
    let txn = self.begin_for(TenantId::ROOT, GlobalNameRow::TABLE).await?;
    let key = global_domain_key(domain_norm);
    let res = GlobalNameRow::get(&txn, &key).await.map_err(Error::from);
    let Some(row) = finish_read(txn, res).await? else {
      return Ok(None);
    };
    let Some(tenant_id) = TenantId::new(row.tenant_id) else {
      return Err(Error::InvalidRow("zero mail domain tenant_id"));
    };
    Ok(Some((tenant_id, row.subject_id)))
  }

  /// Loads one domain check row.
  pub async fn get_domain_check(
    &self,
    tenant_id: TenantId,
    domain_id: u64,
  ) -> Result<Option<DomainCheckRecord>> {
    let txn = self.begin_for(tenant_id, DomainCheckRecord::TABLE).await?;
    let key = DomainCheckRecordKey {
      tenant_id: tenant_id.get(),
      domain_id,
    };
    let res = DomainCheckRecord::get(&txn, &key)
      .await
      .map_err(Error::from);
    finish_read(txn, res).await
  }

  /// Upserts one domain check row.
  pub async fn put_check(&self, tenant_id: TenantId, check: &DomainCheckRecord) -> Result<()> {
    let mut row = check.clone();
    row.tenant_id = tenant_id.get();
    let mut txn = self.begin_for(tenant_id, DomainCheckRecord::TABLE).await?;
    let res = DomainCheckRecord::put(&mut txn, &row)
      .await
      .map_err(Error::from);
    finish_write(txn, res).await
  }

  /// Atomically claims global domain ownership via `global_name` (252) CAS and marks the domain verified.
  pub async fn verify_domain(
    &self,
    tenant_id: TenantId,
    domain_id: u64,
    now_ms: u64,
  ) -> Result<DomainCheckRecord> {
    let Some(domain) = self.get_domain(tenant_id, domain_id).await? else {
      return Err(Error::NotFound);
    };
    let mut txn = self.begin_for(tenant_id, GlobalNameRow::TABLE).await?;
    let res: Result<DomainCheckRecord> = async {
      let gkey = global_domain_key(domain.domain_norm.clone());
      if let Some(existing) = GlobalNameRow::get(&txn, &gkey).await? {
        if existing.tenant_id != tenant_id.get() || existing.subject_id != domain_id {
          return Err(Error::Conflict);
        }
      } else {
        let row = GlobalNameRow {
          kind: GLOBAL_NAME_KIND_DOMAIN,
          engine_id: EngineId::MAIL.get(),
          name: domain.domain_norm,
          tenant_id: tenant_id.get(),
          subject_id: domain_id,
        };
        let (handle, val) = Self::encode_row_bytes(&row)?;
        match txn
          .put(
            GlobalNameRow::TABLE,
            &ShardKey::empty(),
            RowBytes::new(&handle, &val),
            PutMode::Insert,
          )
          .await
        {
          Ok(()) => {}
          Err(RelErr::AlreadyExists(_)) => return Err(Error::Conflict),
          Err(err) => return Err(err.into()),
        }
      }

      let mut check = DomainCheckRecord::get(
        &txn,
        &DomainCheckRecordKey {
          tenant_id: tenant_id.get(),
          domain_id,
        },
      )
      .await?
      .unwrap_or(DomainCheckRecord {
        domain_id,
        tenant_id: tenant_id.get(),
        ..DomainCheckRecord::default()
      });
      check.verify_state = VERIFY_VERIFIED;
      check.send_gate_ok = true;
      check.ownership_ok = true;
      check.consecutive_fail_cnt = 0;
      check.grace_until_ms = 0;
      check.last_check_code = 0;
      check.last_check_ms = now_ms;
      check.next_check_ms = now_ms.saturating_add(6 * 3600 * 1000);
      DomainCheckRecord::put(&mut txn, &check).await?;
      Ok(check)
    }
    .await;
    finish_write(txn, res).await
  }

  /// Releases the global domain key only if owned by `(tenant_id, domain_id)`.
  pub async fn release_domain_global(
    &self,
    tenant_id: TenantId,
    domain: &MailDomainRecord,
  ) -> Result<bool> {
    let mut txn = self.begin_for(tenant_id, GlobalNameRow::TABLE).await?;
    let gkey = global_domain_key(domain.domain_norm.clone());
    let release_res: Result<bool> = async {
      let Some(existing) = GlobalNameRow::get(&txn, &gkey).await? else {
        return Ok(false);
      };
      if existing.tenant_id != tenant_id.get() || existing.subject_id != domain.domain_id {
        return Ok(false);
      }
      GlobalNameRow::remove(&mut txn, &gkey).await?;
      Ok(true)
    }
    .await;
    match release_res {
      Ok(true) => finish_write(txn, Ok(true)).await,
      other => finish_read(txn, other).await,
    }
  }

  /// Deletes one domain, its checks and both DKIM slots, releasing the global index.
  pub async fn delete_domain(&self, tenant_id: TenantId, domain_id: u64) -> Result<bool> {
    let Some(domain) = self.get_domain(tenant_id, domain_id).await? else {
      return Ok(false);
    };
    self.release_domain_global(tenant_id, &domain).await?;
    let mut txn = self.begin_for(tenant_id, MailDomainRecord::TABLE).await?;
    let del_res: Result<bool> = async {
      let check_key = DomainCheckRecordKey {
        tenant_id: tenant_id.get(),
        domain_id,
      };
      if DomainCheckRecord::get(&txn, &check_key).await?.is_some() {
        DomainCheckRecord::remove(&mut txn, &check_key).await?;
      }
      for slot in 0..2u8 {
        let dkim_key = DkimKeyRecordKey {
          tenant_id: tenant_id.get(),
          domain_id,
          slot,
        };
        if DkimKeyRecord::get(&txn, &dkim_key).await?.is_some() {
          DkimKeyRecord::remove(&mut txn, &dkim_key).await?;
        }
      }
      let dkey = MailDomainRecordKey {
        tenant_id: tenant_id.get(),
        domain_id,
      };
      MailDomainRecord::remove(&mut txn, &dkey).await?;
      Ok(true)
    }
    .await;
    finish_write(txn, del_res).await
  }

  /// Deletes a domain when `caller` lies on the target tenant ancestor path.
  pub async fn delete_domain_managed(
    &self,
    caller: TenantId,
    target_ancestor_li: &[TenantId],
    target_tenant: TenantId,
    domain_id: u64,
  ) -> Result<bool> {
    let path = AncestorPath::from_slice(target_ancestor_li)?;
    if !path.contains(caller) {
      return Err(Error::PermissionDenied);
    }
    self.delete_domain(target_tenant, domain_id).await
  }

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
          out.push(decode_static_row_with::<T>(raw.val, &mut scratch)?);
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
    removed += purge!(DomainCheckRecord, DomainCheckRecordKey, domain_id);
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
    Ok(removed)
  }

  /// Loads one DKIM key slot row.
  pub async fn get_dkim_key(
    &self,
    tenant_id: TenantId,
    domain_id: u64,
    slot: u8,
  ) -> Result<Option<DkimKeyRecord>> {
    let txn = self.begin_for(tenant_id, DkimKeyRecord::TABLE).await?;
    let key = DkimKeyRecordKey {
      tenant_id: tenant_id.get(),
      domain_id,
      slot,
    };
    let res = DkimKeyRecord::get(&txn, &key).await.map_err(Error::from);
    finish_read(txn, res).await
  }

  async fn put_dkim_key(&self, tenant_id: TenantId, record: &DkimKeyRecord) -> Result<()> {
    let mut row = record.clone();
    row.tenant_id = tenant_id.get();
    let mut txn = self.begin_for(tenant_id, DkimKeyRecord::TABLE).await?;
    let res = DkimKeyRecord::put(&mut txn, &row)
      .await
      .map_err(Error::from);
    finish_write(txn, res).await
  }

  /// Starts a warmup rotation on the inactive slot and stores a compact RSA secret.
  pub async fn dkim_begin_rotation(
    &self,
    tenant_id: TenantId,
    domain_id: u64,
    _now_ms: u64,
  ) -> Result<DkimKeyRecord> {
    let slot0 = self.get_dkim_key(tenant_id, domain_id, 0).await?;
    let slot1 = self.get_dkim_key(tenant_id, domain_id, 1).await?;
    let active_slot = [slot0.as_ref(), slot1.as_ref()]
      .into_iter()
      .flatten()
      .find(|key| key.state == DKIM_ACTIVE)
      .map(|key| key.slot);
    let new_slot = if active_slot == Some(0) { 1 } else { 0 };
    let next_generation = [slot0.as_ref(), slot1.as_ref()]
      .into_iter()
      .flatten()
      .map(|key| key.generation)
      .max()
      .unwrap_or(0)
      + 1;
    let enc_key_ver = self.dkim_keyring.active_ver().ok_or(Error::Crypto)?;
    let enc_key_ver_u8 = u8::try_from(enc_key_ver).map_err(|_| Error::Crypto)?;
    let aad = dkim_aad(
      tenant_id.get(),
      domain_id,
      new_slot,
      u64::from(next_generation),
      enc_key_ver,
    );
    let (_plain, encrypted) = generate_rsa_secret(&self.dkim_keyring, enc_key_ver, &aad)?;
    let record = DkimKeyRecord {
      domain_id,
      slot: new_slot,
      tenant_id: tenant_id.get(),
      alg: DKIM_ALG_RSA2048,
      generation: next_generation,
      state: DKIM_WARMUP,
      enc_key_ver: enc_key_ver_u8,
      enc_secret: encrypted,
      promoted_ms: 0,
      retire_until_ms: 0,
    };
    self.put_dkim_key(tenant_id, &record).await?;
    Ok(record)
  }

  /// Opens one transaction scoped to `DkimKeyRecord` for atomic rotation checks.
  pub async fn begin_dkim_txn(&self, tenant_id: TenantId) -> Result<KvRelTxn<S>> {
    self.begin_for(tenant_id, DkimKeyRecord::TABLE).await
  }

  /// Stages an atomic slot promotion (`other_slot -> DKIM_RETIRING`, `new_slot -> DKIM_ACTIVE`)
  /// inside caller-owned `txn`.
  pub async fn apply_dkim_promote_in_txn(
    &self,
    txn: &mut KvRelTxn<S>,
    tenant_id: TenantId,
    domain_id: u64,
    new_slot: u8,
    now_ms: u64,
  ) -> Result<DkimKeyRecord> {
    if new_slot >= 2 {
      return Err(Error::InvalidRow("dkim slot must be 0 or 1"));
    }
    let tid = tenant_id.get();
    let new_key = DkimKeyRecordKey {
      tenant_id: tid,
      domain_id,
      slot: new_slot,
    };
    let mut record = DkimKeyRecord::get(txn, &new_key)
      .await?
      .ok_or(Error::NotFound)?;
    if record.state != DKIM_WARMUP {
      return Err(Error::InvalidRow("dkim slot must be warmup"));
    }
    let other_key = DkimKeyRecordKey {
      tenant_id: tid,
      domain_id,
      slot: 1 - new_slot,
    };
    if let Some(mut other) = DkimKeyRecord::get(txn, &other_key).await?
      && matches!(other.state, DKIM_ACTIVE | DKIM_WARMUP)
    {
      other.state = DKIM_RETIRING;
      other.retire_until_ms = now_ms.saturating_add(DKIM_RETIRE_MS);
      DkimKeyRecord::put(txn, &other).await?;
    }
    record.state = DKIM_ACTIVE;
    record.promoted_ms = now_ms;
    record.retire_until_ms = 0;
    DkimKeyRecord::put(txn, &record).await?;
    Ok(record)
  }

  /// Atomically promotes one warmup slot and retires the previous active slot in a single txn.
  pub async fn dkim_promote(
    &self,
    tenant_id: TenantId,
    domain_id: u64,
    new_slot: u8,
    now_ms: u64,
  ) -> Result<DkimKeyRecord> {
    let mut txn = self.begin_dkim_txn(tenant_id).await?;
    let res = self
      .apply_dkim_promote_in_txn(&mut txn, tenant_id, domain_id, new_slot, now_ms)
      .await;
    finish_write(txn, res).await
  }

  /// Purges all retiring slots whose 48-hour grace period has elapsed.
  pub async fn dkim_purge(
    &self,
    tenant_id: TenantId,
    domain_id: u64,
    now_ms: u64,
  ) -> Result<usize> {
    let mut purged = 0usize;
    for slot in 0..2u8 {
      let Some(mut record) = self.get_dkim_key(tenant_id, domain_id, slot).await? else {
        continue;
      };
      if record.state == DKIM_RETIRING && record.retire_until_ms <= now_ms {
        record.state = DKIM_EMPTY;
        record.enc_secret.clear();
        record.promoted_ms = 0;
        record.retire_until_ms = 0;
        self.put_dkim_key(tenant_id, &record).await?;
        purged += 1;
      }
    }
    Ok(purged)
  }

  /// Immediately rotates to a fresh active key on the inactive slot and revokes any previous slot.
  pub async fn dkim_rotate_immediate(
    &self,
    tenant_id: TenantId,
    domain_id: u64,
    now_ms: u64,
  ) -> Result<DkimKeyRecord> {
    let warmup = self
      .dkim_begin_rotation(tenant_id, domain_id, now_ms)
      .await?;
    let promoted = self
      .dkim_promote(tenant_id, domain_id, warmup.slot, now_ms)
      .await?;
    let other_slot = 1 - promoted.slot;
    if let Some(mut other) = self.get_dkim_key(tenant_id, domain_id, other_slot).await?
      && other.state == DKIM_RETIRING
    {
      other.state = DKIM_REVOKED;
      other.enc_secret.clear();
      other.retire_until_ms = now_ms;
      self.put_dkim_key(tenant_id, &other).await?;
    }
    Ok(promoted)
  }

  /// Decrypts and returns the RSA-2048 `(p, q)` prime secret of a slot.
  pub async fn dkim_export_rsa_secret(
    &self,
    tenant_id: TenantId,
    domain_id: u64,
    slot: u8,
  ) -> Result<[u8; RSA_PQ_SECRET_LEN]> {
    let Some(record) = self.get_dkim_key(tenant_id, domain_id, slot).await? else {
      return Err(Error::NotFound);
    };
    if !record.has_secret() {
      return Err(Error::InvalidRow("dkim slot has no secret"));
    }
    let enc_key_ver = u32::from(record.enc_key_ver);
    let aad = dkim_aad(
      tenant_id.get(),
      domain_id,
      slot,
      u64::from(record.generation),
      enc_key_ver,
    );
    let plain = decrypt_rsa_secret(&self.dkim_keyring, enc_key_ver, &aad, &record.enc_secret)?;
    plain.as_slice().try_into().map_err(|_| Error::Crypto)
  }
}
