//! Host IP reports, health, IPv4 pools and stateless IPv6 leases.

use anydb_obj_api::ObjStore;
use anydb_tenant_spi::TenantId;

use crate::{
  error::{Error, Result},
  key::{
    host_health_pk, host_ip_pk, host_name_index, ip_pool_pk, pool_member_pk, pool_name_index,
    v6_addr_index, v6_lease_pk,
  },
  model::{
    HostHealthRecord, HostIpRecord, IpPoolMemberRecord, IpPoolRecord, V6_ACTIVE, V6LeaseRecord,
  },
  platform::MailPlane,
};

impl<S: anydb_kv_spi::KvStore + Clone, O: ObjStore> MailPlane<S, O> {
  /// Inserts or replaces one host IP report and maintains its name index.
  pub async fn report_host_ip(&self, tenant_id: TenantId, record: &HostIpRecord) -> Result<()> {
    let payload = icode::encode(record);
    self
      .host_ip
      .put(
        &self.store,
        anydb_sys_table::PutReq {
          tenant_id,
          primary_key: host_ip_pk(record.host_id),
          payload,
          index_li: vec![anydb_sys_table::IndexEntry {
            id: 1,
            key: host_name_index(&record.host_name),
          }],
          policy: anydb_sys_table::WritePolicy::Upsert,
        },
      )
      .await?;
    Ok(())
  }

  /// Loads one host IP report by host id.
  pub async fn get_host_ip(
    &self,
    tenant_id: TenantId,
    host_id: u64,
  ) -> Result<Option<HostIpRecord>> {
    let Some(raw) = self
      .host_ip
      .get(&self.store, tenant_id, &host_ip_pk(host_id))
      .await?
    else {
      return Ok(None);
    };
    Ok(Some(
      icode::decode(&raw).map_err(|_| Error::InvalidRow("host ip decode"))?,
    ))
  }

  /// Looks up a host report by unique host name.
  pub async fn host_ip_by_name(
    &self,
    tenant_id: TenantId,
    host_name: &str,
  ) -> Result<Option<HostIpRecord>> {
    let value = host_name_index(host_name);
    let Some((_, payload)) = self
      .host_ip
      .get_by_index(&self.store, tenant_id, 1, &value)
      .await?
    else {
      return Ok(None);
    };
    Ok(Some(
      icode::decode(&payload).map_err(|_| Error::InvalidRow("host ip decode"))?,
    ))
  }

  /// Inserts or replaces one host health row.
  pub async fn put_host_health(
    &self,
    tenant_id: TenantId,
    record: &HostHealthRecord,
  ) -> Result<()> {
    let payload = icode::encode(record);
    self
      .host_health
      .put(
        &self.store,
        anydb_sys_table::PutReq {
          tenant_id,
          primary_key: host_health_pk(record.host_id),
          payload,
          index_li: Vec::new(),
          policy: anydb_sys_table::WritePolicy::Upsert,
        },
      )
      .await?;
    Ok(())
  }

  /// Loads one host health row.
  pub async fn get_host_health(
    &self,
    tenant_id: TenantId,
    host_id: u64,
  ) -> Result<Option<HostHealthRecord>> {
    let Some(raw) = self
      .host_health
      .get(&self.store, tenant_id, &host_health_pk(host_id))
      .await?
    else {
      return Ok(None);
    };
    Ok(Some(
      icode::decode(&raw).map_err(|_| Error::InvalidRow("host health decode"))?,
    ))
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
    let pool_id = self.alloc_id(b"mail_ip_pool_id").await?;
    let record = IpPoolRecord {
      pool_id,
      pool_name: pool_name.to_owned(),
      prefer_v6,
      enabled,
      updated_ms: now_ms,
    };
    let payload = icode::encode(&record);
    self
      .ip_pool
      .put(
        &self.store,
        anydb_sys_table::PutReq {
          tenant_id,
          primary_key: ip_pool_pk(pool_id),
          payload,
          index_li: vec![anydb_sys_table::IndexEntry {
            id: 1,
            key: pool_name_index(pool_name),
          }],
          policy: anydb_sys_table::WritePolicy::CreateOnly,
        },
      )
      .await?;
    Ok(record)
  }

  /// Looks up one IP pool by its unique name.
  pub async fn ip_pool_by_name(
    &self,
    tenant_id: TenantId,
    pool_name: &str,
  ) -> Result<Option<IpPoolRecord>> {
    let value = pool_name_index(pool_name);
    let Some((_, payload)) = self
      .ip_pool
      .get_by_index(&self.store, tenant_id, 1, &value)
      .await?
    else {
      return Ok(None);
    };
    Ok(Some(
      icode::decode(&payload).map_err(|_| Error::InvalidRow("ip pool decode"))?,
    ))
  }

  /// Loads one IP pool row.
  pub async fn get_ip_pool(
    &self,
    tenant_id: TenantId,
    pool_id: u64,
  ) -> Result<Option<IpPoolRecord>> {
    let Some(raw) = self
      .ip_pool
      .get(&self.store, tenant_id, &ip_pool_pk(pool_id))
      .await?
    else {
      return Ok(None);
    };
    Ok(Some(
      icode::decode(&raw).map_err(|_| Error::InvalidRow("ip pool decode"))?,
    ))
  }

  /// Adds one host/address membership row to a pool.
  pub async fn add_pool_member(
    &self,
    tenant_id: TenantId,
    record: &IpPoolMemberRecord,
  ) -> Result<()> {
    let payload = icode::encode(record);
    self
      .pool_member
      .put(
        &self.store,
        anydb_sys_table::PutReq {
          tenant_id,
          primary_key: pool_member_pk(
            record.pool_id,
            record.host_id,
            record.family_u8,
            &record.addr_key,
          ),
          payload,
          index_li: Vec::new(),
          policy: anydb_sys_table::WritePolicy::Upsert,
        },
      )
      .await?;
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
    let Some(raw) = self
      .pool_member
      .get(
        &self.store,
        tenant_id,
        &pool_member_pk(pool_id, host_id, family_u8, addr_key),
      )
      .await?
    else {
      return Ok(None);
    };
    Ok(Some(
      icode::decode(&raw).map_err(|_| Error::InvalidRow("pool member decode"))?,
    ))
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
    for salt in 0_u64..1024 {
      let iid = v6pool::derive_iid(domain_id, host_id.wrapping_add(salt));
      let ipv6_addr = prefix.compose(iid).octets();
      let record = V6LeaseRecord {
        domain_id,
        host_id,
        ipv6_addr,
        iid,
        state: V6_ACTIVE,
        cooldown_until_ms: 0,
        soft_bounce_cnt: 0,
        hard_bounce_cnt: 0,
        updated_ms: now_ms,
      };
      let payload = icode::encode(&record);
      match self
        .v6_lease
        .put(
          &self.store,
          anydb_sys_table::PutReq {
            tenant_id,
            primary_key: v6_lease_pk(domain_id, host_id),
            payload,
            index_li: vec![anydb_sys_table::IndexEntry {
              id: 1,
              key: v6_addr_index(&ipv6_addr),
            }],
            policy: anydb_sys_table::WritePolicy::Upsert,
          },
        )
        .await
      {
        Ok(_) => return Ok(record),
        Err(anydb_sys_table::Error::Conflict) => continue,
        Err(err) => return Err(err.into()),
      }
    }
    Err(Error::Conflict)
  }

  /// Inserts or replaces one IPv6 lease row and refreshes its unique address index.
  pub async fn put_v6_lease(&self, tenant_id: TenantId, record: &V6LeaseRecord) -> Result<()> {
    let payload = icode::encode(record);
    self
      .v6_lease
      .put(
        &self.store,
        anydb_sys_table::PutReq {
          tenant_id,
          primary_key: v6_lease_pk(record.domain_id, record.host_id),
          payload,
          index_li: vec![anydb_sys_table::IndexEntry {
            id: 1,
            key: v6_addr_index(&record.ipv6_addr),
          }],
          policy: anydb_sys_table::WritePolicy::Upsert,
        },
      )
      .await?;
    Ok(())
  }

  /// Loads one IPv6 lease row.
  pub async fn get_v6_lease(
    &self,
    tenant_id: TenantId,
    domain_id: u64,
    host_id: u64,
  ) -> Result<Option<V6LeaseRecord>> {
    let Some(raw) = self
      .v6_lease
      .get(&self.store, tenant_id, &v6_lease_pk(domain_id, host_id))
      .await?
    else {
      return Ok(None);
    };
    Ok(Some(
      icode::decode(&raw).map_err(|_| Error::InvalidRow("v6 lease decode"))?,
    ))
  }
}
