//! Mail CNAME delegation base CRUD (`mail_cname_base`, table 18).
//!
//! `mail_cname_base` belongs solely to `anydb_mail_core`; DNS services read it
//! read-only through `RelCatalog::static_schema` + generic `RelTxn`.

use anydb_spi_kv::KvStore;
use anydb_spi_obj::ObjStore;
use anydb_spi_rel::{RelIndex, RelKey, RelRow, RelStaticTable, RelTxn, ShardKey};
use anydb_spi_type::{Datum, IndexId, TenantId};

use crate::{
  domain::normalize_domain,
  error::{Error, Result},
  model::{CnameBaseRecord, CnameBaseRecordKey, SCOPE_PLATFORM_DEFAULT, SCOPE_TENANT_GLOBAL},
  model_infra::MailAllocCategory,
  platform::MailPlane,
};

const CNAME_BASE_IDX_NAME: IndexId = IndexId::new(1);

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
    if is_root_ptr_base && !tenant_id.is_root() {
      return Err(Error::PermissionDenied);
    }
    if scope == SCOPE_PLATFORM_DEFAULT && !tenant_id.is_root() {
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
      scope: if scope <= SCOPE_TENANT_GLOBAL || scope == 2 {
        scope
      } else {
        SCOPE_TENANT_GLOBAL
      },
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
      let handle_li = self
        .rel
        .lookup(
          &txn,
          CnameBaseRecord::TABLE,
          &shard,
          CNAME_BASE_IDX_NAME,
          &key_li,
        )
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
