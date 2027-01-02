//! Mail CNAME delegation base CRUD (`mail_cname_base`, table 18).
//!
//! `mail_cname_base` belongs solely to `anydb_mail_core`; DNS services read it
//! read-only through `RelCatalog::static_schema` + generic `RelTxn`.

use anydb_spi_kv::KvStore;
use anydb_spi_obj::ObjStore;
use anydb_spi_rel::{
  RelIndex, RelKey, RelRow, RelScan, RelStaticTable, RelTxn, RowBatch, RowRange, ShardKey,
  decode_static_row_at,
};
use anydb_spi_tenant::AncestorPath;
use anydb_spi_type::{Datum, IndexId, RowScratch, TenantId};

use crate::{
  domain::normalize_domain,
  error::{Error, Result},
  model::{CnameBaseRecord, CnameBaseRecordKey, SCOPE_PLATFORM_DEFAULT},
  model_infra::MailAllocCategory,
  platform::MailPlane,
};

/// Closed inheritance scope of a `mail_cname_base` row.
#[repr(u8)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CnameBaseScope {
  /// Platform default CNAME base scope (`0`).
  PlatformDefault = 0,
  /// Tenant-wide global CNAME base scope (`1`).
  TenantGlobal = 1,
  /// Per-domain CNAME base scope (`2`).
  PerDomain = 2,
}

impl CnameBaseScope {
  /// Returns the canonical `u8` discriminant for storage encoding.
  #[must_use]
  #[inline]
  pub const fn get(self) -> u8 {
    self as u8
  }
}

impl TryFrom<u8> for CnameBaseScope {
  type Error = Error;

  #[inline]
  fn try_from(value: u8) -> Result<Self> {
    match value {
      0 => Ok(Self::PlatformDefault),
      1 => Ok(Self::TenantGlobal),
      2 => Ok(Self::PerDomain),
      _ => Err(Error::InvalidArgument("cname base scope")),
    }
  }
}

const CNAME_BASE_IDX_NAME: IndexId = IndexId::new(1);
const CNAME_BASE_SCAN_BATCH: usize = 64;

impl<S: KvStore + Clone, O: ObjStore> MailPlane<S, O> {
  /// Creates one mail CNAME delegation base row owned by `tenant_id`.
  pub async fn create_cname_base(
    &self,
    tenant_id: TenantId,
    raw_base_domain: &str,
    scope: u8,
    is_root_ptr_base: bool,
    now_ms: u64,
  ) -> Result<CnameBaseRecord> {
    let scope = CnameBaseScope::try_from(scope)?;
    if is_root_ptr_base && !tenant_id.is_root() {
      return Err(Error::PermissionDenied);
    }
    if scope == CnameBaseScope::PlatformDefault && !tenant_id.is_root() {
      return Err(Error::PermissionDenied);
    }
    let base_domain_norm = normalize_domain(raw_base_domain)?;
    if self
      .cname_base_by_name(tenant_id, &base_domain_norm)
      .await?
      .is_some()
    {
      return Err(Error::Conflict);
    }
    let base_id = self.alloc_id(MailAllocCategory::CnameBase).await?;
    let record = CnameBaseRecord {
      base_id,
      tenant_id: tenant_id.get(),
      base_domain_norm,
      scope: scope.get(),
      is_root_ptr_base,
      ns_verified: false,
      created_ms: now_ms,
      updated_ms: now_ms,
    };
    let mut txn = self.begin_for(tenant_id, CnameBaseRecord::TABLE).await?;
    if let Err(err) = CnameBaseRecord::put(&mut txn, &record).await {
      let _ = txn.rollback().await;
      return Err(err.into());
    }
    txn.commit().await?;
    Ok(record)
  }

  /// Loads one `mail_cname_base` row by primary key.
  pub async fn get_cname_base(
    &self,
    tenant_id: TenantId,
    base_id: u64,
  ) -> Result<Option<CnameBaseRecord>> {
    let txn = self.begin_for(tenant_id, CnameBaseRecord::TABLE).await?;
    let key = CnameBaseRecordKey {
      tenant_id: tenant_id.get(),
      base_id,
    };
    let row_res = CnameBaseRecord::get(&txn, &key).await;
    let _ = txn.rollback().await;
    Ok(row_res?)
  }

  /// Looks up a `mail_cname_base` row by normalized domain name inside `tenant_id`.
  pub async fn cname_base_by_name(
    &self,
    tenant_id: TenantId,
    raw_base_domain: &str,
  ) -> Result<Option<CnameBaseRecord>> {
    let base_domain_norm = normalize_domain(raw_base_domain)?;
    let txn = self.begin_for(tenant_id, CnameBaseRecord::TABLE).await?;
    let res: Result<Option<CnameBaseRecord>> = async {
      let key_li = [
        Datum::Uint8(tenant_id.get()),
        Datum::Text(base_domain_norm.as_str()),
      ];
      let shard = ShardKey::from_u64(tenant_id.get());
      let handle_li = txn
        .lookup(CnameBaseRecord::TABLE, &shard, CNAME_BASE_IDX_NAME, &key_li)
        .await?;
      for handle in handle_li {
        let decoded = CnameBaseRecordKey::decode(handle.as_slice())?;
        let key = CnameBaseRecordKey {
          tenant_id: tenant_id.get(),
          base_id: decoded.base_id,
        };
        if let Some(row) = CnameBaseRecord::get(&txn, &key).await?
          && row.base_domain_norm == base_domain_norm
        {
          return Ok(Some(row));
        }
      }
      Ok(None)
    }
    .await;
    let _ = txn.rollback().await;
    res
  }

  /// Resolves the nearest verified inheritable `mail_cname_base` along `ancestor_li` (from
  /// owning tenant up to `TenantId::ROOT`), ignoring unverified and per-domain bases.
  pub async fn resolve_inherited_cname_base(
    &self,
    ancestor_li: &[TenantId],
  ) -> Result<Option<CnameBaseRecord>> {
    let path = AncestorPath::from_slice(ancestor_li)?;
    let mut scratch = RowScratch::new();
    let mut batch = RowBatch::new();
    for &tid in path.as_slice().iter().rev() {
      let txn = self.begin_for(tid, CnameBaseRecord::TABLE).await?;
      let shard = ShardKey::from_u64(tid.get());
      let scan_res: Result<Option<CnameBaseRecord>> = async {
        let mut scan = txn
          .scan(
            CnameBaseRecord::TABLE,
            &RowRange::all_in_shard(shard, CNAME_BASE_SCAN_BATCH),
          )
          .await?;
        let mut best: Option<CnameBaseRecord> = None;
        while scan.next_batch(&mut batch, CNAME_BASE_SCAN_BATCH).await? > 0 {
          for raw in batch.iter() {
            scratch.clear();
            let row = decode_static_row_at::<CnameBaseRecord>(
              CnameBaseRecord::TABLE,
              raw.shard,
              raw.handle,
              raw.val,
              &mut scratch,
            )?;
            let Ok(row_scope) = CnameBaseScope::try_from(row.scope) else {
              continue;
            };
            let inheritable_scope = row_scope == CnameBaseScope::TenantGlobal
              || (tid.is_root() && row_scope == CnameBaseScope::PlatformDefault);
            if row.ns_verified
              && inheritable_scope
              && best.as_ref().is_none_or(|cur| {
                (row_scope == CnameBaseScope::TenantGlobal
                  && cur.scope != CnameBaseScope::TenantGlobal.get())
                  || (row.scope == cur.scope && row.base_id < cur.base_id)
              })
            {
              best = Some(row);
            }
          }
        }
        Ok(best)
      }
      .await;
      let _ = txn.rollback().await;
      if let Some(found) = scan_res? {
        return Ok(Some(found));
      }
    }
    Ok(None)
  }

  /// Resolves `base_domain_norm` for an explicit `default_forward_base_id` (`mail_cname_base`).
  ///
  /// Checks `tenant_id` first and falls back to `TenantId::ROOT` when `tenant_id` is not root,
  /// requiring the base's NS delegation to be verified.
  pub async fn resolve_forward_base_domain(
    &self,
    tenant_id: TenantId,
    base_id: u64,
  ) -> Result<Option<String>> {
    if base_id == 0 {
      return Ok(None);
    }
    if let Some(base) = self.get_cname_base(tenant_id, base_id).await?
      && base.ns_verified
    {
      return Ok(Some(base.base_domain_norm));
    }
    if !tenant_id.is_root()
      && let Some(base) = self.get_cname_base(TenantId::ROOT, base_id).await?
      && base.ns_verified
      && base.scope == SCOPE_PLATFORM_DEFAULT
    {
      return Ok(Some(base.base_domain_norm));
    }
    Ok(None)
  }

  /// Updates the NS delegation verification bit on a `mail_cname_base` row.
  pub async fn set_cname_base_verified(
    &self,
    tenant_id: TenantId,
    base_id: u64,
    ns_verified: bool,
    now_ms: u64,
  ) -> Result<CnameBaseRecord> {
    let mut txn = self.begin_for(tenant_id, CnameBaseRecord::TABLE).await?;
    let key = CnameBaseRecordKey {
      tenant_id: tenant_id.get(),
      base_id,
    };
    let row_res: Result<CnameBaseRecord> = async {
      let Some(mut row) = CnameBaseRecord::get(&txn, &key).await? else {
        return Err(Error::NotFound);
      };
      row.ns_verified = ns_verified;
      row.updated_ms = now_ms;
      CnameBaseRecord::put(&mut txn, &row).await?;
      Ok(row)
    }
    .await;
    let row = match row_res {
      Ok(row) => row,
      Err(err) => {
        let _ = txn.rollback().await;
        return Err(err);
      }
    };
    txn.commit().await?;
    Ok(row)
  }

  /// Deletes one `mail_cname_base` row.
  pub async fn delete_cname_base(&self, tenant_id: TenantId, base_id: u64) -> Result<bool> {
    let mut txn = self.begin_for(tenant_id, CnameBaseRecord::TABLE).await?;
    let key = CnameBaseRecordKey {
      tenant_id: tenant_id.get(),
      base_id,
    };
    let delete_res: Result<bool> = async {
      let exists = CnameBaseRecord::get(&txn, &key).await?.is_some();
      if !exists {
        return Ok(false);
      }
      CnameBaseRecord::remove(&mut txn, &key).await?;
      Ok(true)
    }
    .await;
    match delete_res {
      Ok(true) => {
        txn.commit().await?;
        Ok(true)
      }
      Ok(false) => {
        let _ = txn.rollback().await;
        Ok(false)
      }
      Err(err) => {
        let _ = txn.rollback().await;
        Err(err)
      }
    }
  }
}
