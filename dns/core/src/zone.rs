//! DNS zones, explicit records, inherited CNAME bases and cascade cleanup.

use anydb_spi_kv::{WriteCond, WriteItem, WriteOp};
use anydb_spi_type::TenantId;
use anydb_spi_tenant::{AncestorPath, SysScanReq, sys_table_id};

use crate::{
  error::{Error, Result},
  key::{
    cname_base_global_key, cname_base_name_index, cname_base_pk, global_owner_value,
    record_owner_index, record_pk, zone_global_key, zone_name_index, zone_pk,
  },
  model::{
    BASE_SCOPE_PRIVATE, BASE_SCOPE_SUBTREE, CnameBaseRecord, RecordRecord, ZONE_SYSTEM,
    ZONE_TENANT, ZoneRecord,
  },
  platform::DnsPlane,
};

/// Allowed authoritative record type codes.
const ALLOWED_RTYPE_LI: &[u16] = &[1, 2, 5, 6, 12, 13, 15, 16, 28, 33, 52, 257];

/// Request arguments for inserting one explicit DNS record.
pub struct RecordReq<'a> {
  /// Owning tenant.
  pub tenant_id: TenantId,
  /// Owning zone identifier.
  pub zone_id: u64,
  /// Raw owner name.
  pub owner_name: &'a str,
  /// Numeric record type.
  pub rtype: u16,
  /// Time to live in seconds.
  pub ttl: u32,
  /// Wire-format RDATA bytes.
  pub rdata_wire: &'a [u8],
  /// Creation timestamp.
  pub now_ms: u64,
}

impl<S: anydb_spi_kv::KvStore + Clone> DnsPlane<S> {
  /// Creates one authoritative zone with a global unique name claim.
  pub async fn create_zone(
    &self,
    tenant_id: TenantId,
    raw_zone: &str,
    is_system: bool,
    now_ms: u64,
  ) -> Result<ZoneRecord> {
    if is_system && !tenant_id.is_root() {
      return Err(Error::PermissionDenied);
    }
    let zone_norm = dns_wire::normalize_name(raw_zone)?;
    if zone_norm.is_empty() {
      return Err(Error::InvalidArgument("empty zone name"));
    }
    let zone_id = self.alloc_id(b"dns_zone_id").await?;
    let key = zone_global_key(&zone_norm);
    self
      .store
      .write_batch(
        &[WriteItem {
          key,
          op: WriteOp::Put(global_owner_value(tenant_id.get(), zone_id)),
          cond: WriteCond::IfAbsent,
        }],
        None,
      )
      .await?;
    let record = ZoneRecord {
      zone_id,
      tenant_id: tenant_id.get(),
      zone_norm: zone_norm.clone(),
      zone_kind: if is_system { ZONE_SYSTEM } else { ZONE_TENANT },
      created_ms: now_ms,
      updated_ms: now_ms,
    };
    let payload = icode::encode(&record);
    self
      .zone
      .put(
        &self.store,
        anydb_sys_table::PutReq {
          tenant_id,
          primary_key: zone_pk(zone_id),
          payload,
          index_li: vec![anydb_sys_table::IndexEntry {
            id: 1,
            key: zone_name_index(&zone_norm),
          }],
          policy: anydb_sys_table::WritePolicy::CreateOnly,
        },
      )
      .await?;
    Ok(record)
  }

  /// Loads one zone row.
  pub async fn get_zone(&self, tenant_id: TenantId, zone_id: u64) -> Result<Option<ZoneRecord>> {
    let Some(raw) = self
      .zone
      .get(&self.store, tenant_id, &zone_pk(zone_id))
      .await?
    else {
      return Ok(None);
    };
    Ok(Some(
      icode::decode(&raw).map_err(|_| Error::InvalidRow("zone decode"))?,
    ))
  }

  /// Looks up one zone by normalized name within a tenant shard.
  pub async fn zone_by_name(
    &self,
    tenant_id: TenantId,
    raw_zone: &str,
  ) -> Result<Option<ZoneRecord>> {
    let zone_norm = dns_wire::normalize_name(raw_zone)?;
    let value = zone_name_index(&zone_norm);
    let Some((_, payload)) = self
      .zone
      .get_by_index(&self.store, tenant_id, 1, &value)
      .await?
    else {
      return Ok(None);
    };
    Ok(Some(
      icode::decode(&payload).map_err(|_| Error::InvalidRow("zone decode"))?,
    ))
  }

  /// Deletes one zone and all its explicit records, releasing the global zone key.
  pub async fn delete_zone(&self, tenant_id: TenantId, zone_id: u64) -> Result<bool> {
    let Some(zone) = self.get_zone(tenant_id, zone_id).await? else {
      return Ok(false);
    };
    if zone.zone_kind == ZONE_SYSTEM && !tenant_id.is_root() {
      return Err(Error::PermissionDenied);
    }
    release_global_owned(
      &self.store,
      &zone_global_key(&zone.zone_norm),
      &global_owner_value(tenant_id.get(), zone_id),
    )
    .await?;
    let record_pk_li = self.record_pk_of_zone(tenant_id, zone_id).await?;
    for pk in record_pk_li {
      let _ = self.record.delete(&self.store, tenant_id, &pk).await?;
    }
    Ok(
      self
        .zone
        .delete(&self.store, tenant_id, &zone_pk(zone_id))
        .await?,
    )
  }

  /// Deletes a zone when `caller` lies on the target tenant ancestor path.
  pub async fn delete_zone_managed(
    &self,
    caller: TenantId,
    target_ancestor_li: &[TenantId],
    target_tenant: TenantId,
    zone_id: u64,
  ) -> Result<bool> {
    let path = AncestorPath::from_slice(target_ancestor_li)?;
    if !path.contains(caller) {
      return Err(Error::PermissionDenied);
    }
    if let Some(zone) = self.get_zone(target_tenant, zone_id).await?
      && zone.zone_kind == ZONE_SYSTEM
      && !caller.is_root()
    {
      return Err(Error::PermissionDenied);
    }
    self.delete_zone(target_tenant, zone_id).await
  }

  async fn record_pk_of_zone(&self, tenant_id: TenantId, zone_id: u64) -> Result<Vec<Vec<u8>>> {
    let mut req = SysScanReq::new(sys_table_id::DNS_RECORD, tenant_id);
    req.limit = 100_000;
    let mut cursor = self.record.scan(self.store.clone(), req).await?;
    let prefix_len = anydb_sys_table::tenant_main_prefix(tenant_id, sys_table_id::DNS_RECORD).len();
    let mut out = Vec::new();
    while let Some(row) = cursor.next_row().await? {
      let stored = anydb_sys_table::decode_stored(&row.value)
        .map_err(|_| Error::InvalidRow("record value decode"))?;
      let record: RecordRecord =
        icode::decode(&stored.payload).map_err(|_| Error::InvalidRow("record decode"))?;
      if record.zone_id == zone_id
        && let Some(pk) = row.key.get(prefix_len..)
      {
        out.push(pk.to_vec());
      }
    }
    Ok(out)
  }

  /// Inserts one explicit record after checking zone ownership and wire payload.
  pub async fn put_record(&self, req: &RecordReq<'_>) -> Result<RecordRecord> {
    let Some(zone) = self.get_zone(req.tenant_id, req.zone_id).await? else {
      return Err(Error::NotFound);
    };
    if zone.zone_kind == ZONE_SYSTEM && !req.tenant_id.is_root() {
      return Err(Error::PermissionDenied);
    }
    if !ALLOWED_RTYPE_LI.contains(&req.rtype) {
      return Err(Error::InvalidArgument("unsupported record type"));
    }
    if req.rdata_wire.is_empty() {
      return Err(Error::InvalidArgument("empty record rdata"));
    }
    let owner_norm = dns_wire::normalize_name(req.owner_name)?;
    if owner_norm.is_empty() {
      return Err(Error::InvalidArgument("empty owner name"));
    }
    let record_id = self.alloc_id(b"dns_record_id").await?;
    let owner_rev = dns_wire::reverse_owner_key(&owner_norm)?;
    let record = RecordRecord {
      record_id,
      zone_id: req.zone_id,
      owner_norm: owner_norm.clone(),
      rtype: req.rtype,
      ttl: req.ttl,
      rdata_wire: req.rdata_wire.to_vec(),
      created_ms: req.now_ms,
      updated_ms: req.now_ms,
    };
    let payload = icode::encode(&record);
    self
      .record
      .put(
        &self.store,
        anydb_sys_table::PutReq {
          tenant_id: req.tenant_id,
          primary_key: record_pk(req.zone_id, &owner_rev, req.rtype, record_id),
          payload,
          index_li: vec![anydb_sys_table::IndexEntry {
            id: 1,
            key: record_owner_index(&owner_rev, req.rtype),
          }],
          policy: anydb_sys_table::WritePolicy::CreateOnly,
        },
      )
      .await?;
    Ok(record)
  }

  /// Returns explicit records matching one owner and optional record type.
  pub async fn lookup_explicit(
    &self,
    tenant_id: TenantId,
    zone_id: u64,
    raw_owner: &str,
    rtype: Option<u16>,
  ) -> Result<Vec<RecordRecord>> {
    let owner_norm = dns_wire::normalize_name(raw_owner)?;
    let mut req = SysScanReq::new(sys_table_id::DNS_RECORD, tenant_id);
    req.limit = 100_000;
    let mut cursor = self.record.scan(self.store.clone(), req).await?;
    let mut out = Vec::new();
    while let Some(row) = cursor.next_row().await? {
      let stored = anydb_sys_table::decode_stored(&row.value)
        .map_err(|_| Error::InvalidRow("record value decode"))?;
      let record: RecordRecord =
        icode::decode(&stored.payload).map_err(|_| Error::InvalidRow("record decode"))?;
      if record.zone_id == zone_id
        && record.owner_norm == owner_norm
        && rtype.is_none_or(|kind| kind == record.rtype)
      {
        out.push(record);
      }
    }
    out.sort_by_key(|record| record.record_id);
    Ok(out)
  }

  /// Creates one CNAME base domain with a global unique name claim.
  pub async fn create_cname_base(
    &self,
    tenant_id: TenantId,
    raw_domain: &str,
    scope: u8,
    is_root_ptr_base: bool,
    now_ms: u64,
  ) -> Result<CnameBaseRecord> {
    if scope > BASE_SCOPE_SUBTREE {
      return Err(Error::InvalidArgument("cname base scope"));
    }
    if is_root_ptr_base && !tenant_id.is_root() {
      return Err(Error::PermissionDenied);
    }
    let base_domain_norm = dns_wire::normalize_name(raw_domain)?;
    if base_domain_norm.is_empty() {
      return Err(Error::InvalidArgument("empty base domain"));
    }
    let base_id = self.alloc_id(b"mail_cname_base_id").await?;
    self
      .claim_base_global(tenant_id, base_id, &base_domain_norm)
      .await?;
    let record = CnameBaseRecord {
      base_id,
      tenant_id: tenant_id.get(),
      base_domain_norm,
      scope,
      is_root_ptr_base,
      ns_verified: false,
      created_ms: now_ms,
      updated_ms: now_ms,
    };
    self.store_cname_base(tenant_id, &record).await?;
    Ok(record)
  }

  /// Idempotently creates root `base_id = 1` CNAME base.
  pub async fn init_root_cname_base(
    &self,
    raw_domain: &str,
    now_ms: u64,
  ) -> Result<CnameBaseRecord> {
    if let Some(existing) = self.get_cname_base(TenantId::ROOT, 1).await? {
      return Ok(existing);
    }
    let base_domain_norm = dns_wire::normalize_name(raw_domain)?;
    if base_domain_norm.is_empty() {
      return Err(Error::InvalidArgument("empty root base domain"));
    }
    self
      .claim_base_global(TenantId::ROOT, 1, &base_domain_norm)
      .await?;
    let record = CnameBaseRecord {
      base_id: 1,
      tenant_id: TenantId::ROOT.get(),
      base_domain_norm,
      scope: BASE_SCOPE_SUBTREE,
      is_root_ptr_base: true,
      ns_verified: true,
      created_ms: now_ms,
      updated_ms: now_ms,
    };
    self.store_cname_base(TenantId::ROOT, &record).await?;
    Ok(record)
  }

  async fn claim_base_global(
    &self,
    tenant_id: TenantId,
    base_id: u64,
    base_domain_norm: &str,
  ) -> Result<()> {
    self
      .store
      .write_batch(
        &[WriteItem {
          key: cname_base_global_key(base_domain_norm),
          op: WriteOp::Put(global_owner_value(tenant_id.get(), base_id)),
          cond: WriteCond::IfAbsent,
        }],
        None,
      )
      .await?;
    Ok(())
  }

  async fn store_cname_base(&self, tenant_id: TenantId, record: &CnameBaseRecord) -> Result<()> {
    let payload = icode::encode(record);
    self
      .cname_base
      .put(
        &self.store,
        anydb_sys_table::PutReq {
          tenant_id,
          primary_key: cname_base_pk(record.base_id),
          payload,
          index_li: vec![anydb_sys_table::IndexEntry {
            id: 1,
            key: cname_base_name_index(&record.base_domain_norm),
          }],
          policy: anydb_sys_table::WritePolicy::CreateOnly,
        },
      )
      .await?;
    Ok(())
  }

  /// Loads one CNAME base row.
  pub async fn get_cname_base(
    &self,
    tenant_id: TenantId,
    base_id: u64,
  ) -> Result<Option<CnameBaseRecord>> {
    let Some(raw) = self
      .cname_base
      .get(&self.store, tenant_id, &cname_base_pk(base_id))
      .await?
    else {
      return Ok(None);
    };
    Ok(Some(
      icode::decode(&raw).map_err(|_| Error::InvalidRow("cname base decode"))?,
    ))
  }

  /// Marks one base domain NS delegation as verified.
  pub async fn verify_cname_base(
    &self,
    tenant_id: TenantId,
    base_id: u64,
    now_ms: u64,
  ) -> Result<CnameBaseRecord> {
    let Some(mut record) = self.get_cname_base(tenant_id, base_id).await? else {
      return Err(Error::NotFound);
    };
    record.ns_verified = true;
    record.updated_ms = now_ms;
    let payload = icode::encode(&record);
    self
      .cname_base
      .put(
        &self.store,
        anydb_sys_table::PutReq {
          tenant_id,
          primary_key: cname_base_pk(base_id),
          payload,
          index_li: vec![anydb_sys_table::IndexEntry {
            id: 1,
            key: cname_base_name_index(&record.base_domain_norm),
          }],
          policy: anydb_sys_table::WritePolicy::Upsert,
        },
      )
      .await?;
    Ok(record)
  }

  /// Lists all CNAME base rows in one tenant shard.
  pub async fn cname_bases_of(&self, tenant_id: TenantId) -> Result<Vec<CnameBaseRecord>> {
    let mut req = SysScanReq::new(sys_table_id::MAIL_CNAME_BASE, tenant_id);
    req.limit = 10_000;
    let mut cursor = self.cname_base.scan(self.store.clone(), req).await?;
    let mut out: Vec<CnameBaseRecord> = Vec::new();
    while let Some(row) = cursor.next_row().await? {
      let stored = anydb_sys_table::decode_stored(&row.value)
        .map_err(|_| Error::InvalidRow("cname base value decode"))?;
      out.push(icode::decode(&stored.payload).map_err(|_| Error::InvalidRow("cname base decode"))?);
    }
    out.sort_by_key(|base| base.base_id);
    Ok(out)
  }

  /// Resolves the nearest verified inheritable base along an immutable ancestor path.
  pub async fn resolve_cname_base(
    &self,
    tenant_id: TenantId,
    ancestor_li: &[TenantId],
    explicit_base_id: Option<u64>,
  ) -> Result<Option<CnameBaseRecord>> {
    let path = AncestorPath::from_slice(ancestor_li)?;
    if !path.contains(tenant_id) {
      return Err(Error::InvalidArgument(
        "ancestor path does not contain tenant",
      ));
    }
    if let Some(base_id) = explicit_base_id {
      for owner in ancestor_li.iter().rev() {
        if let Some(base) = self.get_cname_base(*owner, base_id).await?
          && base.inheritable()
        {
          return Ok(Some(base));
        }
      }
    }
    for owner in ancestor_li.iter().rev() {
      let base_li = self.cname_bases_of(*owner).await?;
      let found = base_li.into_iter().find(|base| {
        base.ns_verified
          && if *owner == tenant_id {
            true
          } else {
            base.inheritable()
          }
      });
      if let Some(base) = found {
        return Ok(Some(base));
      }
    }
    Ok(None)
  }

  /// Deletes one CNAME base row and releases its global index.
  pub async fn delete_cname_base(&self, tenant_id: TenantId, base_id: u64) -> Result<bool> {
    let Some(base) = self.get_cname_base(tenant_id, base_id).await? else {
      return Ok(false);
    };
    release_global_owned(
      &self.store,
      &cname_base_global_key(&base.base_domain_norm),
      &global_owner_value(tenant_id.get(), base_id),
    )
    .await?;
    Ok(
      self
        .cname_base
        .delete(&self.store, tenant_id, &cname_base_pk(base_id))
        .await?,
    )
  }

  /// Releases all global DNS keys of one retired tenant and removes its three table rows.
  pub async fn cascade_purge_tenant(&self, tenant_id: TenantId) -> Result<usize> {
    let mut removed = 0usize;
    let zone_li = self.zones_of(tenant_id).await?;
    for zone in &zone_li {
      if release_global_owned(
        &self.store,
        &zone_global_key(&zone.zone_norm),
        &global_owner_value(tenant_id.get(), zone.zone_id),
      )
      .await?
      {
        removed += 1;
      }
    }
    let base_li = self.cname_bases_of(tenant_id).await?;
    for base in &base_li {
      if release_global_owned(
        &self.store,
        &cname_base_global_key(&base.base_domain_norm),
        &global_owner_value(tenant_id.get(), base.base_id),
      )
      .await?
      {
        removed += 1;
      }
    }
    for table_id in [
      sys_table_id::DNS_ZONE,
      sys_table_id::DNS_RECORD,
      sys_table_id::MAIL_CNAME_BASE,
    ] {
      let Some(table) = self.table_of(table_id) else {
        continue;
      };
      let mut req = SysScanReq::new(table_id, tenant_id);
      req.limit = 100_000;
      let mut cursor = table.scan(self.store.clone(), req).await?;
      let prefix_len = anydb_sys_table::tenant_main_prefix(tenant_id, table_id).len();
      let mut pk_li = Vec::new();
      while let Some(row) = cursor.next_row().await? {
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
    Ok(removed)
  }

  async fn zones_of(&self, tenant_id: TenantId) -> Result<Vec<ZoneRecord>> {
    let mut req = SysScanReq::new(sys_table_id::DNS_ZONE, tenant_id);
    req.limit = 100_000;
    let mut cursor = self.zone.scan(self.store.clone(), req).await?;
    let mut out = Vec::new();
    while let Some(row) = cursor.next_row().await? {
      let stored = anydb_sys_table::decode_stored(&row.value)
        .map_err(|_| Error::InvalidRow("zone value decode"))?;
      out.push(icode::decode(&stored.payload).map_err(|_| Error::InvalidRow("zone decode"))?);
    }
    Ok(out)
  }
}

async fn release_global_owned<S: anydb_spi_kv::KvStore>(
  store: &S,
  key: &[u8],
  expected: &[u8],
) -> Result<bool> {
  let Some(current) = store.get(key, None, None).await? else {
    return Ok(false);
  };
  if current != expected {
    return Ok(false);
  }
  store
    .write_batch(
      &[WriteItem {
        key: key.to_vec(),
        op: WriteOp::Delete,
        cond: WriteCond::IfPresent,
      }],
      None,
    )
    .await?;
  Ok(true)
}

/// Exposes default base scope constant for callers.
pub fn default_base_scope() -> u8 {
  BASE_SCOPE_PRIVATE
}

/// Exposes subtree base scope constant for callers.
pub fn subtree_base_scope() -> u8 {
  BASE_SCOPE_SUBTREE
}
