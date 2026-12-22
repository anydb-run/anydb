//! Mail domain ownership, verification CAS, DKIM rotation and tenant cascade cleanup.

use anydb_spi_kv::{WriteCond, WriteItem, WriteOp};
use anydb_spi_obj::ObjStore;
use anydb_spi_type::TenantId;
use anydb_spi_tenant::{AncestorPath, SysScanReq, sys_table_id};

use crate::{
  dkim::{RSA_PQ_SECRET_LEN, decrypt_rsa_secret, dkim_aad, dkim_key_seed, generate_rsa_secret},
  error::{Error, Result},
  key::{
    dkim_pk, domain_check_next_index, domain_check_pk, domain_global_key, domain_global_value,
    domain_name_index, domain_pk, v6_lease_pk,
  },
  model::{
    DKIM_ACTIVE, DKIM_ALG_RSA2048, DKIM_EMPTY, DKIM_RETIRING, DKIM_REVOKED, DKIM_WARMUP,
    DkimKeyRecord, DomainCheckRecord, MailDomainRecord, VERIFY_PENDING, VERIFY_VERIFIED,
  },
  platform::{MailPlane, now_ms},
};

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

impl<S: anydb_spi_kv::KvStore + Clone, O: ObjStore> MailPlane<S, O> {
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
    let domain_id = self.alloc_id(b"mail_domain_id").await?;
    let mut verify_token = [0u8; 16];
    getrandom::fill(&mut verify_token)?;
    let domain = MailDomainRecord {
      domain_id,
      tenant_id: tenant_id.get(),
      domain_norm: domain_norm.clone(),
      cname_base_id,
      verify_token,
      ipv4_pool_id,
      preferred_host_id: None,
      user_send_enabled: true,
      user_recv_enabled: true,
      daily_send_quota: 1000,
      created_ms: now_ms,
      updated_ms: now_ms,
    };
    let payload = icode::encode(&domain);
    self
      .domain
      .put(
        &self.store,
        anydb_sys_table::PutReq {
          tenant_id,
          primary_key: domain_pk(domain_id),
          payload,
          index_li: vec![anydb_sys_table::IndexEntry {
            id: 1,
            key: domain_name_index(&domain_norm),
          }],
          policy: anydb_sys_table::WritePolicy::CreateOnly,
        },
      )
      .await?;
    let check = DomainCheckRecord {
      domain_id,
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
    self.put_check(tenant_id, &check).await?;
    Ok((domain, check))
  }

  /// Loads one domain row.
  pub async fn get_domain(
    &self,
    tenant_id: TenantId,
    domain_id: u64,
  ) -> Result<Option<MailDomainRecord>> {
    let Some(raw) = self
      .domain
      .get(&self.store, tenant_id, &domain_pk(domain_id))
      .await?
    else {
      return Ok(None);
    };
    Ok(Some(
      icode::decode(&raw).map_err(|_| Error::InvalidRow("domain decode"))?,
    ))
  }

  /// Loads one domain check row.
  pub async fn get_domain_check(
    &self,
    tenant_id: TenantId,
    domain_id: u64,
  ) -> Result<Option<DomainCheckRecord>> {
    let Some(raw) = self
      .domain_check
      .get(&self.store, tenant_id, &domain_check_pk(domain_id))
      .await?
    else {
      return Ok(None);
    };
    Ok(Some(
      icode::decode(&raw).map_err(|_| Error::InvalidRow("domain check decode"))?,
    ))
  }

  /// Writes one domain check row and refreshes its schedule index.
  pub async fn put_check(&self, tenant_id: TenantId, check: &DomainCheckRecord) -> Result<()> {
    let payload = icode::encode(check);
    self
      .domain_check
      .put(
        &self.store,
        anydb_sys_table::PutReq {
          tenant_id,
          primary_key: domain_check_pk(check.domain_id),
          payload,
          index_li: vec![anydb_sys_table::IndexEntry {
            id: 1,
            key: domain_check_next_index(check.next_check_ms),
          }],
          policy: anydb_sys_table::WritePolicy::Upsert,
        },
      )
      .await?;
    Ok(())
  }

  /// Verifies a domain with a global CAS claim; pending rows coexist across tenants.
  pub async fn verify_domain(
    &self,
    tenant_id: TenantId,
    domain_id: u64,
    now_ms: u64,
  ) -> Result<DomainCheckRecord> {
    let Some(domain) = self.get_domain(tenant_id, domain_id).await? else {
      return Err(Error::NotFound);
    };
    let Some(mut check) = self.get_domain_check(tenant_id, domain_id).await? else {
      return Err(Error::NotFound);
    };
    if check.verify_state == VERIFY_VERIFIED {
      return Ok(check);
    }
    let key = domain_global_key(&domain.domain_norm);
    let value = domain_global_value(tenant_id.get(), domain_id);
    self
      .store
      .write_batch(
        &[WriteItem {
          key,
          op: WriteOp::Put(value),
          cond: WriteCond::IfAbsent,
        }],
        None,
      )
      .await?;
    check.verify_state = VERIFY_VERIFIED;
    check.ownership_ok = true;
    check.send_gate_ok = true;
    check.last_check_ms = now_ms;
    check.last_check_code = 0;
    check.next_check_ms = now_ms.saturating_add(3600 * 1000);
    self.put_check(tenant_id, &check).await?;
    Ok(check)
  }

  /// Releases a global verified-domain key when it is owned by this tenant row.
  pub async fn release_domain_global(
    &self,
    tenant_id: TenantId,
    domain: &MailDomainRecord,
  ) -> Result<bool> {
    let key = domain_global_key(&domain.domain_norm);
    let expected = domain_global_value(tenant_id.get(), domain.domain_id);
    let Some(current) = self.store.get(&key, None, None).await? else {
      return Ok(false);
    };
    if current != expected {
      return Ok(false);
    }
    self
      .store
      .write_batch(
        &[WriteItem {
          key,
          op: WriteOp::Delete,
          cond: WriteCond::IfPresent,
        }],
        None,
      )
      .await?;
    Ok(true)
  }

  /// Deletes one domain, its checks and both DKIM slots, releasing the global index.
  pub async fn delete_domain(&self, tenant_id: TenantId, domain_id: u64) -> Result<bool> {
    let Some(domain) = self.get_domain(tenant_id, domain_id).await? else {
      return Ok(false);
    };
    self.release_domain_global(tenant_id, &domain).await?;
    let _ = self.delete_check(tenant_id, domain_id).await?;
    for slot in 0..2u8 {
      let _ = self
        .dkim
        .delete(&self.store, tenant_id, &dkim_pk(domain_id, slot))
        .await?;
    }
    Ok(
      self
        .domain
        .delete(&self.store, tenant_id, &domain_pk(domain_id))
        .await?,
    )
  }

  async fn delete_check(&self, tenant_id: TenantId, domain_id: u64) -> Result<bool> {
    Ok(
      self
        .domain_check
        .delete(&self.store, tenant_id, &domain_check_pk(domain_id))
        .await?,
    )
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

  /// Removes all mail rows of a retired tenant and releases its global domain keys.
  pub async fn cascade_purge_tenant(&self, tenant_id: TenantId) -> Result<usize> {
    let mut removed = 0usize;
    let domain_li = self.scan_domains(tenant_id).await?;
    for domain in &domain_li {
      if self.release_domain_global(tenant_id, domain).await? {
        removed += 1;
      }
    }
    for table_id in [
      sys_table_id::MAIL_DOMAIN,
      sys_table_id::MAIL_DOMAIN_CHECK,
      sys_table_id::MAIL_DKIM_KEY,
      sys_table_id::MAIL_ACCOUNT,
      sys_table_id::MAIL_ROUTE_RULE,
      sys_table_id::MAIL_MESSAGE,
      sys_table_id::MAIL_ATTACHMENT,
      sys_table_id::MAIL_OUTBOX,
      sys_table_id::MAIL_HOST_IP,
      sys_table_id::MAIL_HOST_HEALTH,
      sys_table_id::MAIL_IP_POOL,
      sys_table_id::MAIL_IP_POOL_MEMBER,
      sys_table_id::MAIL_V6_LEASE,
    ] {
      let Some(table) = self.table_of(table_id) else {
        continue;
      };
      let mut req = SysScanReq::new(table_id, tenant_id);
      req.limit = 100_000;
      let mut cursor = table.scan(self.store.clone(), req).await?;
      let mut pk_li = Vec::new();
      while let Some(row) = cursor.next_row().await? {
        let prefix_len = anydb_sys_table::tenant_main_prefix(tenant_id, table_id).len();
        if let Some(pk) = row.key.get(prefix_len..) {
          pk_li.push(pk.to_vec());
        }
      }
      for pk in pk_li {
        if table.delete(&self.store, tenant_id, &pk).await? {
          removed += 1;
        }
      }
    }
    let _ = v6_lease_pk;
    Ok(removed)
  }

  async fn scan_domains(&self, tenant_id: TenantId) -> Result<Vec<MailDomainRecord>> {
    let mut req = SysScanReq::new(sys_table_id::MAIL_DOMAIN, tenant_id);
    req.limit = 100_000;
    let mut cursor = self.domain.scan(self.store.clone(), req).await?;
    let mut out = Vec::new();
    while let Some(row) = cursor.next_row().await? {
      let stored = anydb_sys_table::decode_stored(&row.value)
        .map_err(|_| Error::InvalidRow("domain value decode"))?;
      out
        .push(icode::decode(&stored.payload).map_err(|_| Error::InvalidRow("domain scan decode"))?);
    }
    Ok(out)
  }

  /// Loads one DKIM key slot row.
  pub async fn get_dkim_key(
    &self,
    tenant_id: TenantId,
    domain_id: u64,
    slot: u8,
  ) -> Result<Option<DkimKeyRecord>> {
    if slot > 1 {
      return Err(Error::InvalidArgument("dkim slot outside 0..2"));
    }
    let Some(raw) = self
      .dkim
      .get(&self.store, tenant_id, &dkim_pk(domain_id, slot))
      .await?
    else {
      return Ok(None);
    };
    Ok(Some(
      icode::decode(&raw).map_err(|_| Error::InvalidRow("dkim key decode"))?,
    ))
  }

  async fn put_dkim_key(&self, tenant_id: TenantId, record: &DkimKeyRecord) -> Result<()> {
    let payload = icode::encode(record);
    self
      .dkim
      .put(
        &self.store,
        anydb_sys_table::PutReq {
          tenant_id,
          primary_key: dkim_pk(record.domain_id, record.slot),
          payload,
          index_li: Vec::new(),
          policy: anydb_sys_table::WritePolicy::Upsert,
        },
      )
      .await?;
    Ok(())
  }

  /// Starts a warmup rotation on the inactive slot and stores a compact RSA secret.
  pub async fn dkim_begin_rotation(
    &self,
    tenant_id: TenantId,
    domain_id: u64,
    now_ms: u64,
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
    let enc_key_ver = 1u8;
    let aad = dkim_aad(
      tenant_id.get(),
      domain_id,
      new_slot,
      next_generation,
      enc_key_ver,
    );
    let seed = dkim_key_seed(&aad);
    let (_plain, encrypted) = generate_rsa_secret(&seed, &aad)?;
    let record = DkimKeyRecord {
      domain_id,
      slot: new_slot,
      alg: DKIM_ALG_RSA2048,
      generation: next_generation,
      state: DKIM_WARMUP,
      enc_key_ver,
      enc_secret: encrypted,
      promoted_ms: 0,
      retire_until_ms: 0,
    };
    let _ = now_ms;
    self.put_dkim_key(tenant_id, &record).await?;
    Ok(record)
  }

  /// Promotes one warmup slot and moves the previous active slot to retiring.
  pub async fn dkim_promote(
    &self,
    tenant_id: TenantId,
    domain_id: u64,
    new_slot: u8,
    now_ms: u64,
  ) -> Result<DkimKeyRecord> {
    let Some(mut record) = self.get_dkim_key(tenant_id, domain_id, new_slot).await? else {
      return Err(Error::NotFound);
    };
    if record.state != DKIM_WARMUP {
      return Err(Error::InvalidRow("dkim slot must be warmup"));
    }
    let other_slot = 1 - new_slot;
    if let Some(mut other) = self.get_dkim_key(tenant_id, domain_id, other_slot).await?
      && matches!(other.state, DKIM_ACTIVE | DKIM_WARMUP)
    {
      other.state = DKIM_RETIRING;
      other.retire_until_ms = now_ms.saturating_add(DKIM_RETIRE_MS);
      self.put_dkim_key(tenant_id, &other).await?;
    }
    record.state = DKIM_ACTIVE;
    record.promoted_ms = now_ms;
    record.retire_until_ms = 0;
    self.put_dkim_key(tenant_id, &record).await?;
    Ok(record)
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

  /// Revokes the current active slot immediately and promotes a fresh active key.
  pub async fn dkim_rotate_immediate(
    &self,
    tenant_id: TenantId,
    domain_id: u64,
    now_ms: u64,
  ) -> Result<DkimKeyRecord> {
    let slot0 = self.get_dkim_key(tenant_id, domain_id, 0).await?;
    let slot1 = self.get_dkim_key(tenant_id, domain_id, 1).await?;
    let active_slot = [slot0.as_ref(), slot1.as_ref()]
      .into_iter()
      .flatten()
      .find(|key| key.state == DKIM_ACTIVE)
      .map(|key| key.slot);
    let new_key = self
      .dkim_begin_rotation(tenant_id, domain_id, now_ms)
      .await?;
    let promoted = self
      .dkim_promote(tenant_id, domain_id, new_key.slot, now_ms)
      .await?;
    if let Some(old_slot) = active_slot
      && old_slot != new_key.slot
      && let Some(mut old) = self.get_dkim_key(tenant_id, domain_id, old_slot).await?
    {
      old.state = DKIM_REVOKED;
      old.enc_secret.clear();
      old.retire_until_ms = 0;
      self.put_dkim_key(tenant_id, &old).await?;
    }
    Ok(promoted)
  }

  /// Decrypts one RSA slot for signing or verification tests.
  pub async fn dkim_export_rsa_secret(
    &self,
    tenant_id: TenantId,
    domain_id: u64,
    slot: u8,
  ) -> Result<Vec<u8>> {
    let Some(record) = self.get_dkim_key(tenant_id, domain_id, slot).await? else {
      return Err(Error::NotFound);
    };
    if !record.has_secret() {
      return Err(Error::Crypto);
    }
    let aad = dkim_aad(
      tenant_id.get(),
      domain_id,
      record.slot,
      record.generation,
      record.enc_key_ver,
    );
    let seed = dkim_key_seed(&aad);
    let plain = decrypt_rsa_secret(&seed, &aad, &record.enc_secret)?;
    if plain.len() != RSA_PQ_SECRET_LEN {
      return Err(Error::Crypto);
    }
    Ok(plain)
  }
}

/// Current timestamp helper exposed for callers that do not carry a clock.
pub fn current_ms() -> u64 {
  now_ms()
}
