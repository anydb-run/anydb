//! Host IP reports, health, IPv4 pools and stateless IPv6 leases.

use anydb_spi_kv::KvStore;
use anydb_spi_obj::ObjStore;
use anydb_spi_rel::{RelIndex, RelKey, RelRow, RelStaticTable, RelTxn, ShardKey};
use anydb_spi_type::{Datum, IndexId, TenantId};

use crate::{
  error::{Error, Result},
  model_infra::{
    HostHealthRecord, HostHealthRecordKey, HostIpRecord, HostIpRecordKey, IpPoolMemberRecord,
    IpPoolMemberRecordKey, IpPoolRecord, IpPoolRecordKey, MailAllocCategory, V6_ACTIVE,
    V6LeaseRecord, V6LeaseRecordKey,
  },
  platform::MailPlane,
};

const HOST_IP_IDX_NAME: IndexId = IndexId::new(1);
const IP_POOL_IDX_NAME: IndexId = IndexId::new(1);

impl<S: KvStore + Clone, O: ObjStore> MailPlane<S, O> {
  /// Inserts or replaces one host IP report and maintains its name index.
  pub async fn report_host_ip(&self, tenant_id: TenantId, record: &HostIpRecord) -> Result<()> {
    let mut row = record.clone();
    row.tenant_id = tenant_id.get();
    let mut txn = self.begin_for(tenant_id, HostIpRecord::TABLE).await?;
    if let Err(err) = HostIpRecord::put(&mut txn, &row).await {
      let _ = txn.rollback().await;
      return Err(err.into());
    }
    txn.commit().await?;
    Ok(())
  }

  /// Loads one host IP report by host id.
  pub async fn get_host_ip(
    &self,
    tenant_id: TenantId,
    host_id: u64,
  ) -> Result<Option<HostIpRecord>> {
    let txn = self.begin_for(tenant_id, HostIpRecord::TABLE).await?;
    let key = HostIpRecordKey {
      tenant_id: tenant_id.get(),
      host_id,
    };
    let row_res = HostIpRecord::get(&txn, &key).await;
    let _ = txn.rollback().await;
    Ok(row_res?)
  }

  /// Lists all host IP reports in `tenant_id`.
  pub async fn list_host_ips(&self, tenant_id: TenantId) -> Result<Vec<HostIpRecord>> {
    let txn = self.begin_for(tenant_id, HostIpRecord::TABLE).await?;
    let shard = ShardKey::from_u64(tenant_id.get());
    let res = self.scan_shard_rows::<HostIpRecord>(&txn, &shard).await;
    let _ = txn.rollback().await;
    res
  }

  /// Looks up a host report by unique host name.
  pub async fn host_ip_by_name(
    &self,
    tenant_id: TenantId,
    host_name: &str,
  ) -> Result<Option<HostIpRecord>> {
    let txn = self.begin_for(tenant_id, HostIpRecord::TABLE).await?;
    let res: Result<Option<HostIpRecord>> = async {
      let key_li = [Datum::Uint8(tenant_id.get()), Datum::Text(host_name)];
      let shard = ShardKey::from_u64(tenant_id.get());
      let handle_li = self
        .rel
        .lookup(&txn, HostIpRecord::TABLE, &shard, HOST_IP_IDX_NAME, &key_li)
        .await?;
      for handle in handle_li {
        let decoded = HostIpRecordKey::decode(handle.as_slice())?;
        let key = HostIpRecordKey {
          tenant_id: tenant_id.get(),
          host_id: decoded.host_id,
        };
        if let Some(row) = HostIpRecord::get(&txn, &key).await?
          && row.host_name == host_name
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

  /// Inserts or replaces one host health row.
  pub async fn put_host_health(
    &self,
    tenant_id: TenantId,
    record: &HostHealthRecord,
  ) -> Result<()> {
    let mut row = record.clone();
    row.tenant_id = tenant_id.get();
    let mut txn = self.begin_for(tenant_id, HostHealthRecord::TABLE).await?;
    if let Err(err) = HostHealthRecord::put(&mut txn, &row).await {
      let _ = txn.rollback().await;
      return Err(err.into());
    }
    txn.commit().await?;
    Ok(())
  }

  /// Loads one host health row.
  pub async fn get_host_health(
    &self,
    tenant_id: TenantId,
    host_id: u64,
  ) -> Result<Option<HostHealthRecord>> {
    let txn = self.begin_for(tenant_id, HostHealthRecord::TABLE).await?;
    let key = HostHealthRecordKey {
      tenant_id: tenant_id.get(),
      host_id,
    };
    let row_res = HostHealthRecord::get(&txn, &key).await;
    let _ = txn.rollback().await;
    Ok(row_res?)
  }

  /// Lists all host health rows in `tenant_id`.
  pub async fn list_host_health(&self, tenant_id: TenantId) -> Result<Vec<HostHealthRecord>> {
    let txn = self.begin_for(tenant_id, HostHealthRecord::TABLE).await?;
    let shard = ShardKey::from_u64(tenant_id.get());
    let res = self.scan_shard_rows::<HostHealthRecord>(&txn, &shard).await;
    let _ = txn.rollback().await;
    res
  }

  /// Creates one logical sending IP pool with a unique name.
  pub async fn create_ip_pool(
    &self,
    tenant_id: TenantId,
    pool_name: &str,
    prefer_v6: bool,
    enabled: bool,
    now_ms: u64,
  ) -> Result<IpPoolRecord> {
    if pool_name.is_empty() {
      return Err(Error::InvalidArgument("empty pool name"));
    }
    if self.ip_pool_by_name(tenant_id, pool_name).await?.is_some() {
      return Err(Error::Conflict);
    }
    let pool_id = self.alloc_id(MailAllocCategory::IpPool).await?;
    let record = IpPoolRecord {
      pool_id,
      tenant_id: tenant_id.get(),
      pool_name: pool_name.to_owned(),
      prefer_v6,
      enabled,
      updated_ms: now_ms,
    };
    let mut txn = self.begin_for(tenant_id, IpPoolRecord::TABLE).await?;
    if let Err(err) = IpPoolRecord::put(&mut txn, &record).await {
      let _ = txn.rollback().await;
      return Err(err.into());
    }
    txn.commit().await?;
    Ok(record)
  }

  /// Looks up one IP pool by its unique name.
  pub async fn ip_pool_by_name(
    &self,
    tenant_id: TenantId,
    pool_name: &str,
  ) -> Result<Option<IpPoolRecord>> {
    let txn = self.begin_for(tenant_id, IpPoolRecord::TABLE).await?;
    let res: Result<Option<IpPoolRecord>> = async {
      let key_li = [Datum::Uint8(tenant_id.get()), Datum::Text(pool_name)];
      let shard = ShardKey::from_u64(tenant_id.get());
      let handle_li = self
        .rel
        .lookup(&txn, IpPoolRecord::TABLE, &shard, IP_POOL_IDX_NAME, &key_li)
        .await?;
      for handle in handle_li {
        let decoded = IpPoolRecordKey::decode(handle.as_slice())?;
        let key = IpPoolRecordKey {
          tenant_id: tenant_id.get(),
          pool_id: decoded.pool_id,
        };
        if let Some(row) = IpPoolRecord::get(&txn, &key).await?
          && row.pool_name == pool_name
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

  /// Loads one IP pool row.
  pub async fn get_ip_pool(
    &self,
    tenant_id: TenantId,
    pool_id: u64,
  ) -> Result<Option<IpPoolRecord>> {
    let txn = self.begin_for(tenant_id, IpPoolRecord::TABLE).await?;
    let key = IpPoolRecordKey {
      tenant_id: tenant_id.get(),
      pool_id,
    };
    let row_res = IpPoolRecord::get(&txn, &key).await;
    let _ = txn.rollback().await;
    Ok(row_res?)
  }

  /// Adds one host/address membership row to a pool.
  pub async fn add_pool_member(
    &self,
    tenant_id: TenantId,
    record: &IpPoolMemberRecord,
  ) -> Result<()> {
    let mut row = record.clone();
    row.tenant_id = tenant_id.get();
    let mut txn = self.begin_for(tenant_id, IpPoolMemberRecord::TABLE).await?;
    if let Err(err) = IpPoolMemberRecord::put(&mut txn, &row).await {
      let _ = txn.rollback().await;
      return Err(err.into());
    }
    txn.commit().await?;
    Ok(())
  }

  /// Loads one pool membership row.
  pub async fn get_pool_member(
    &self,
    tenant_id: TenantId,
    pool_id: u64,
    host_id: u64,
    family_u8: u8,
    addr_key: &[u8],
  ) -> Result<Option<IpPoolMemberRecord>> {
    let txn = self.begin_for(tenant_id, IpPoolMemberRecord::TABLE).await?;
    let key = IpPoolMemberRecordKey {
      tenant_id: tenant_id.get(),
      pool_id,
      host_id,
      family_u8,
      addr_key: addr_key.to_vec(),
    };
    let row_res = IpPoolMemberRecord::get(&txn, &key).await;
    let _ = txn.rollback().await;
    Ok(row_res?)
  }

  /// Lists pool membership rows belonging to `pool_id` (or all if `None`).
  pub async fn list_pool_members(
    &self,
    tenant_id: TenantId,
    pool_id: Option<u64>,
  ) -> Result<Vec<IpPoolMemberRecord>> {
    let txn = self.begin_for(tenant_id, IpPoolMemberRecord::TABLE).await?;
    let shard = ShardKey::from_u64(tenant_id.get());
    let rows_res = self
      .scan_shard_rows::<IpPoolMemberRecord>(&txn, &shard)
      .await;
    let _ = txn.rollback().await;
    let rows = rows_res?;
    Ok(match pool_id {
      Some(pid) => rows.into_iter().filter(|row| row.pool_id == pid).collect(),
      None => rows,
    })
  }

  /// Allocates a deterministic per-domain per-host IPv6 lease from one `/64` prefix.
  pub async fn allocate_v6_lease(
    &self,
    tenant_id: TenantId,
    domain_id: u64,
    host_id: u64,
    prefix: v6pool::Prefix64,
    now_ms: u64,
  ) -> Result<V6LeaseRecord> {
    let mut txn = self.begin_for(tenant_id, V6LeaseRecord::TABLE).await?;
    for salt in 0_u64..1024 {
      let iid = v6pool::derive_iid(domain_id, host_id.wrapping_add(salt));
      let ipv6_addr = prefix.compose(iid).octets();
      let record = V6LeaseRecord {
        domain_id,
        host_id,
        tenant_id: tenant_id.get(),
        ipv6_addr: ipv6_addr.to_vec(),
        iid,
        state: V6_ACTIVE,
        cooldown_until_ms: 0,
        soft_bounce_cnt: 0,
        hard_bounce_cnt: 0,
        updated_ms: now_ms,
      };
      match V6LeaseRecord::put(&mut txn, &record).await {
        Ok(()) => {
          txn.commit().await?;
          return Ok(record);
        }
        Err(err) => {
          if matches!(
            err,
            anydb_spi_rel::RelErr::AlreadyExists(_) | anydb_spi_rel::RelErr::UniqueViolation { .. }
          ) {
            continue;
          }
          let _ = txn.rollback().await;
          return Err(err.into());
        }
      }
    }
    let _ = txn.rollback().await;
    Err(Error::Conflict)
  }

  /// Inserts or replaces one IPv6 lease row and refreshes its unique address index.
  pub async fn put_v6_lease(&self, tenant_id: TenantId, record: &V6LeaseRecord) -> Result<()> {
    let mut row = record.clone();
    row.tenant_id = tenant_id.get();
    let mut txn = self.begin_for(tenant_id, V6LeaseRecord::TABLE).await?;
    if let Err(err) = V6LeaseRecord::put(&mut txn, &row).await {
      let _ = txn.rollback().await;
      return Err(err.into());
    }
    txn.commit().await?;
    Ok(())
  }

  /// Loads one IPv6 lease row.
  pub async fn get_v6_lease(
    &self,
    tenant_id: TenantId,
    domain_id: u64,
    host_id: u64,
  ) -> Result<Option<V6LeaseRecord>> {
    let txn = self.begin_for(tenant_id, V6LeaseRecord::TABLE).await?;
    let key = V6LeaseRecordKey {
      tenant_id: tenant_id.get(),
      domain_id,
      host_id,
    };
    let row_res = V6LeaseRecord::get(&txn, &key).await;
    let _ = txn.rollback().await;
    Ok(row_res?)
  }
}
