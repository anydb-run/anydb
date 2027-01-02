//! Mail domain ownership, verification CAS, DKIM rotation and tenant cascade cleanup.

mod dkim;
mod forward_dest;
mod purge;

use anydb_rel_sys::{GlobalNameRow, GlobalNameRowKey, mail_verify::sync_verify_queue_in_txn};
use anydb_spi_kv::KvStore;
use anydb_spi_obj::ObjStore;
use anydb_spi_rel::{
  PutMode, RelErr, RelIndex, RelKey, RelRow, RelStaticTable, RelTxn, RowBytes, ShardKey,
};
use anydb_spi_tenant::AncestorPath;
use anydb_spi_type::{Datum, EngineId, IndexId, TenantId};
use anydb_store::KvRelTxn;
pub use forward_dest::{forward_outbox_dest_key, normalize_forward_dest};

use crate::{
  error::{Error, Result},
  model::{
    BIND_MODE_BOTH, BIND_MODE_RECV_ONLY, BIND_MODE_SEND_ONLY, DNS_MANAGE_MANUAL, DkimKeyRecord,
    DkimKeyRecordKey, DomainCheckRecord, DomainCheckRecordKey, MailDomainRecord,
    MailDomainRecordKey, VERIFY_PENDING, VERIFY_VERIFIED,
  },
  model_infra::MailAllocCategory,
  model_meta::TRIGGER_KIND_BINDING,
  platform::MailPlane,
};

const GLOBAL_NAME_KIND_DOMAIN: u8 = 1;
const DOMAIN_IDX_NAME: IndexId = IndexId::new(1);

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

/// DKIM retiring grace period of 48 hours.
pub const DKIM_RETIRE_MS: u64 = 48 * 3600 * 1000;

/// Normalizes one domain name and rejects empty or malformed values.
pub fn normalize_domain(raw: &str) -> Result<String> {
  smtp_codec::normalize_domain(raw).ok_or(Error::InvalidArgument("domain name syntax"))
}

/// Request arguments for circuit-breaking a bounced forwarding destination.
#[derive(Debug, Clone, Copy)]
pub struct ForwardDestBounceReq<'a> {
  /// Owning tenant.
  pub tenant_id: TenantId,
  /// Raw destination mailbox address.
  pub raw_dest: &'a str,
  /// `true` when triggered by an ARF complaint rather than a hard bounce.
  pub is_complaint: bool,
  /// Whether to record a tenant-global recipient suppression entry.
  pub suppress_recipient: bool,
  /// Diagnostic detail stored with the suppression row.
  pub detail: &'a str,
  /// Event timestamp in milliseconds.
  pub now_ms: u64,
}

/// Request arguments for creating one mail domain with explicit binding mode.
#[derive(Debug, Clone, Copy)]
pub struct CreateDomainReq<'a> {
  /// Owning tenant.
  pub tenant_id: TenantId,
  /// Raw domain name before normalization.
  pub raw_domain: &'a str,
  /// Linked CNAME base identifier, or `0`.
  pub cname_base_id: u64,
  /// Bound IPv4 pool identifier, or `0`.
  pub ipv4_pool_id: u64,
  /// Mail binding mode constant (`BIND_MODE_RECV_ONLY` / `BIND_MODE_SEND_ONLY` / `BIND_MODE_BOTH`).
  pub bind_mode: u8,
  /// Default platform forwarding CNAME base for recv-only fallback, or `0`.
  pub default_forward_base_id: u64,
  /// Creation timestamp.
  pub now_ms: u64,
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
    self
      .create_domain_with_mode(&CreateDomainReq {
        tenant_id,
        raw_domain,
        cname_base_id,
        ipv4_pool_id,
        bind_mode: BIND_MODE_BOTH,
        default_forward_base_id: 0,
        now_ms,
      })
      .await
  }

  /// Creates one pending domain with explicit `bind_mode` and `default_forward_base_id`.
  pub async fn create_domain_with_mode(
    &self,
    req: &CreateDomainReq<'_>,
  ) -> Result<(MailDomainRecord, DomainCheckRecord)> {
    if !matches!(
      req.bind_mode,
      BIND_MODE_RECV_ONLY | BIND_MODE_SEND_ONLY | BIND_MODE_BOTH
    ) {
      return Err(Error::InvalidArgument("domain bind_mode"));
    }
    let domain_norm = normalize_domain(req.raw_domain)?;
    if self
      .domain_by_name(req.tenant_id, &domain_norm)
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
      tenant_id: req.tenant_id.get(),
      domain_norm,
      cname_base_id: req.cname_base_id,
      verify_token: verify_token.to_vec(),
      ipv4_pool_id: req.ipv4_pool_id,
      preferred_host_id: None,
      user_send_enabled: matches!(req.bind_mode, BIND_MODE_SEND_ONLY | BIND_MODE_BOTH),
      user_recv_enabled: matches!(req.bind_mode, BIND_MODE_RECV_ONLY | BIND_MODE_BOTH),
      bind_mode: req.bind_mode,
      dns_manage_mode: DNS_MANAGE_MANUAL,
      default_forward_base_id: req.default_forward_base_id,
      quota_group_id: 0,
      daily_send_quota: 1000,
      created_ms: req.now_ms,
      updated_ms: req.now_ms,
    };
    let check = DomainCheckRecord {
      domain_id,
      tenant_id: req.tenant_id.get(),
      recv_verify_state: VERIFY_PENDING,
      recv_gate_ok: false,
      recv_fail_cnt: 0,
      recv_grace_until_ms: 0,
      send_verify_state: VERIFY_PENDING,
      send_gate_ok: false,
      send_fail_cnt: 0,
      send_grace_until_ms: 0,
      ownership_ok: false,
      dkim_s1_ok: false,
      dkim_s2_ok: false,
      rp_ok: false,
      spf_ok: false,
      dmarc_ok: false,
      mx_ok: false,
      spf_lookup_cnt: 0,
      next_check_ms: req.now_ms,
      last_check_code: 0,
      last_check_ms: 0,
      manual_window_start_ms: 0,
      manual_refresh_cnt: 0,
      last_manual_refresh_ms: 0,
      followup_remaining: 0,
      pending_since_ms: req.now_ms,
      last_trigger_kind: TRIGGER_KIND_BINDING,
      last_err_detail: String::new(),
      lease_owner: 0,
      lease_until_ms: 0,
    };
    let mut txn = self
      .begin_for(req.tenant_id, MailDomainRecord::TABLE)
      .await?;
    let res: Result<()> = async {
      MailDomainRecord::put(&mut txn, &domain).await?;
      DomainCheckRecord::put(&mut txn, &check).await?;
      sync_verify_queue_in_txn(
        &mut txn,
        req.tenant_id.get(),
        domain_id,
        0,
        check.next_check_ms,
      )
      .await?;
      Ok(())
    }
    .await;
    finish_write(txn, res).await?;
    Ok((domain, check))
  }

  /// Creates one pending domain, inheriting its `cname_base_id` from the closest verified
  /// inheritable `mail_cname_base` along `ancestor_li`.
  pub async fn create_domain_inherited(
    &self,
    ancestor_li: &[TenantId],
    raw_domain: &str,
    ipv4_pool_id: u64,
    now_ms: u64,
  ) -> Result<(MailDomainRecord, DomainCheckRecord)> {
    let path = AncestorPath::from_slice(ancestor_li)?;
    let base = self
      .resolve_inherited_cname_base(path.as_slice())
      .await?
      .ok_or(Error::NotFound)?;
    self
      .create_domain(
        path.tenant_id(),
        raw_domain,
        base.base_id,
        ipv4_pool_id,
        now_ms,
      )
      .await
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
      let handle_li = txn
        .lookup(MailDomainRecord::TABLE, &shard, DOMAIN_IDX_NAME, &key_li)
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

  /// Upserts one domain check row and keeps `mail_verify_queue` (57) in sync.
  pub async fn put_check(&self, tenant_id: TenantId, check: &DomainCheckRecord) -> Result<()> {
    let mut row = check.clone();
    row.tenant_id = tenant_id.get();
    let mut txn = self.begin_for(tenant_id, DomainCheckRecord::TABLE).await?;
    let res: Result<()> = async {
      let prev_due_ms = DomainCheckRecord::get(
        &txn,
        &DomainCheckRecordKey {
          tenant_id: tenant_id.get(),
          domain_id: row.domain_id,
        },
      )
      .await?
      .map_or(0, |prev| prev.next_check_ms);
      DomainCheckRecord::put(&mut txn, &row).await?;
      sync_verify_queue_in_txn(
        &mut txn,
        tenant_id.get(),
        row.domain_id,
        prev_due_ms,
        row.next_check_ms,
      )
      .await?;
      Ok(())
    }
    .await;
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
      check.ownership_ok = true;
      if matches!(domain.bind_mode, BIND_MODE_RECV_ONLY | BIND_MODE_BOTH) {
        check.recv_verify_state = VERIFY_VERIFIED;
        check.recv_gate_ok = true;
        check.recv_fail_cnt = 0;
        check.recv_grace_until_ms = 0;
        check.mx_ok = true;
      }
      if matches!(domain.bind_mode, BIND_MODE_SEND_ONLY | BIND_MODE_BOTH) {
        check.send_verify_state = VERIFY_VERIFIED;
        check.send_gate_ok = true;
        check.send_fail_cnt = 0;
        check.send_grace_until_ms = 0;
      }
      let old_due_ms = check.next_check_ms;
      check.last_check_code = 0;
      check.last_check_ms = now_ms;
      check.next_check_ms = now_ms.saturating_add(6 * 3600 * 1000);
      DomainCheckRecord::put(&mut txn, &check).await?;
      sync_verify_queue_in_txn(
        &mut txn,
        tenant_id.get(),
        domain_id,
        old_due_ms,
        check.next_check_ms,
      )
      .await?;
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
      if let Some(prev) = DomainCheckRecord::get(&txn, &check_key).await? {
        sync_verify_queue_in_txn(&mut txn, tenant_id.get(), domain_id, prev.next_check_ms, 0)
          .await?;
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
}
