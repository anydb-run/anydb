//! Read queries and administrative principal operations on `TenantPlane`.

use core::cell::RefCell;
use std::{
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_base::now_instant;
use anydb_rel_sys::{
  GlobalNameRow, GlobalNameRowKey, GrantRow, PrincipalRow, PrincipalRowKey, ResourceRow,
  ResourceRowKey, TenantRow, TenantRowKey,
};
use anydb_spi_kv::{KeyVersion, KvErr, KvStore};
use anydb_spi_rel::{
  RelErr, RelIndex, RelKey, RelRow, RelScan, RelStaticTable, RelTable, RelTxn, RowBatch, RowRange,
  ShardKey,
};
use anydb_spi_tenant::AuthSession;
use anydb_spi_type::{Datum, DeadlineMs, IndexId, RowScratch, TenantId};
use size_lru::{ENTRY_OVERHEAD, Lhd};

use crate::{
  error::{Error, Result},
  key::{decode_row_buf, decode_row_bytes, resource_cred_global_name},
  model::{CAP_TENANT_ADMIN, PrincipalRecord, ResourceRecord, ResourceState, is_grant_active},
  plane::{SCAN_PAGE_LIMIT, TenantPlane, now_ms},
  resource::GLOBAL_NAME_KIND_RES_CRED,
};

const IDX_PRINCIPAL_NAME: IndexId = IndexId::new(1);
const IDX_RESOURCE_NAME: IndexId = IndexId::new(1);

const QUERY_CACHE_TTL: Duration = Duration::from_secs(5);
const PLANE_CACHE_MAX_PLANES: usize = 64;
const QUERY_ENTRY_CAP: usize = 1024;

type PrincipalCacheKey = (u64, u64);
type ResourceCacheKey = (u64, u64);
type ResourceNameCacheKey = Box<[u8]>;

#[derive(Clone)]
struct CachedPrincipalRow {
  row_key: Vec<u8>,
  version: KeyVersion,
  tenant_epoch: Option<u64>,
  cached_at: Instant,
  row: PrincipalRow,
}

#[derive(Clone)]
struct CachedResource {
  row_key: Vec<u8>,
  version: KeyVersion,
  tenant_epoch: Option<u64>,
  cached_at: Instant,
  record: ResourceRecord,
}

#[derive(Clone)]
struct CachedResourceName {
  resource_id: u64,
  tenant_epoch: Option<u64>,
  cached_at: Instant,
}

struct QueryAuthCaches {
  principals: Lhd<PrincipalCacheKey, CachedPrincipalRow>,
  resources: Lhd<ResourceCacheKey, CachedResource>,
  resource_names: Lhd<ResourceNameCacheKey, CachedResourceName>,
}

impl QueryAuthCaches {
  fn new() -> Self {
    let budget = QUERY_ENTRY_CAP.saturating_mul(ENTRY_OVERHEAD as usize);
    Self {
      principals: Lhd::new(budget),
      resources: Lhd::new(budget),
      resource_names: Lhd::new(budget),
    }
  }
}

thread_local! {
  static QUERY_AUTH_CACHES: RefCell<Lhd<u64, Rc<RefCell<QueryAuthCaches>>>> =
    RefCell::new(Lhd::new(PLANE_CACHE_MAX_PLANES.saturating_mul(ENTRY_OVERHEAD as usize)));
}

fn with_query_caches<R>(plane_id: u64, f: impl FnOnce(&mut QueryAuthCaches) -> R) -> R {
  let entry = QUERY_AUTH_CACHES.with(|cell| {
    let mut planes = cell.borrow_mut();
    if let Some(existing) = planes.get(&plane_id) {
      return Rc::clone(existing);
    }
    let created = Rc::new(RefCell::new(QueryAuthCaches::new()));
    planes.set(plane_id, Rc::clone(&created), 0);
    created
  });
  let mut guard = entry.borrow_mut();
  f(&mut guard)
}

fn with_resource_name_key<R>(
  tenant_id: TenantId,
  namespace: &str,
  engine_id: u16,
  name: &str,
  f: impl FnOnce(&[u8]) -> R,
) -> Option<R> {
  const STACK_CAP: usize = 256;
  let ns_bytes = namespace.as_bytes();
  let name_bytes = name.as_bytes();
  let Ok(ns_len) = u64::try_from(ns_bytes.len()) else {
    return None;
  };
  let total = 18_usize
    .saturating_add(ns_bytes.len())
    .saturating_add(name_bytes.len());
  if total <= STACK_CAP {
    let mut buf = [0_u8; STACK_CAP];
    buf[..8].copy_from_slice(&tenant_id.get().to_be_bytes());
    buf[8..10].copy_from_slice(&engine_id.to_be_bytes());
    buf[10..18].copy_from_slice(&ns_len.to_be_bytes());
    let ns_end = 18 + ns_bytes.len();
    buf[18..ns_end].copy_from_slice(ns_bytes);
    buf[ns_end..total].copy_from_slice(name_bytes);
    return Some(f(&buf[..total]));
  }
  let mut buf = Vec::with_capacity(total);
  buf.extend_from_slice(&tenant_id.get().to_be_bytes());
  buf.extend_from_slice(&engine_id.to_be_bytes());
  buf.extend_from_slice(&ns_len.to_be_bytes());
  buf.extend_from_slice(ns_bytes);
  buf.extend_from_slice(name_bytes);
  Some(f(&buf))
}

#[inline]
fn resource_name_key(
  tenant_id: TenantId,
  namespace: &str,
  engine_id: u16,
  name: &str,
) -> Option<ResourceNameCacheKey> {
  with_resource_name_key(tenant_id, namespace, engine_id, name, |key| Box::from(key))
}

impl<S: KvStore> TenantPlane<S> {
  /// Evicts all cached principal, credential, grant, and resource entries owned by this plane.
  pub fn evict_auth_caches(&self) {
    let plane_id = self.instance_id();
    QUERY_AUTH_CACHES.with(|cell| cell.borrow_mut().rm(&plane_id));
    self.evict_principal_auth_caches();
  }
}

impl<S: KvStore + Clone> TenantPlane<S> {
  #[inline]
  fn query_tenant_epoch(&self, tenant_id: TenantId) -> Option<u64> {
    self
      .meta_cache
      .borrow()
      .peek(tenant_id.get())
      .map(|m| m.epoch)
  }

  fn principal_row_key(&self, tenant_id: TenantId, principal_id: u64) -> Result<Vec<u8>> {
    let table = self.rel.table_handle(PrincipalRow::TABLE)?;
    let pk = PrincipalRowKey {
      tenant_id: tenant_id.get(),
      principal_id,
    };
    Ok(table.row_key(&pk.shard_key(), &pk.to_handle())?.into_vec())
  }

  fn resource_row_key(&self, tenant_id: TenantId, resource_id: u64) -> Result<Vec<u8>> {
    let table = self.rel.table_handle(ResourceRow::TABLE)?;
    let pk = ResourceRowKey {
      tenant_id: tenant_id.get(),
      resource_id,
    };
    Ok(table.row_key(&pk.shard_key(), &pk.to_handle())?.into_vec())
  }

  fn probe_cached_principal(
    &self,
    tenant_id: TenantId,
    principal_id: u64,
  ) -> Option<CachedPrincipalRow> {
    let key = (tenant_id.get(), principal_id);
    if self.is_retired_gate(tenant_id) {
      with_query_caches(self.instance_id(), |c| c.principals.rm(&key));
      return None;
    }
    let tenant_epoch = self.query_tenant_epoch(tenant_id);
    let now = now_instant();
    with_query_caches(self.instance_id(), |c| {
      let hit = c.principals.get(&key).and_then(|entry| {
        let fresh = now.saturating_duration_since(entry.cached_at) < QUERY_CACHE_TTL
          && (entry.tenant_epoch.is_none() || entry.tenant_epoch == tenant_epoch);
        fresh.then(|| entry.clone())
      });
      if hit.is_none() {
        c.principals.rm(&key);
      }
      hit
    })
  }

  fn store_cached_principal(
    &self,
    tenant_id: TenantId,
    principal_id: u64,
    row_key: Vec<u8>,
    version: KeyVersion,
    row: PrincipalRow,
  ) {
    if self.is_retired_gate(tenant_id) {
      return;
    }
    let key = (tenant_id.get(), principal_id);
    let entry = CachedPrincipalRow {
      row_key,
      version,
      tenant_epoch: self.query_tenant_epoch(tenant_id),
      cached_at: now_instant(),
      row,
    };
    with_query_caches(self.instance_id(), |c| c.principals.set(key, entry, 0));
  }

  fn probe_cached_resource(&self, tenant_id: TenantId, resource_id: u64) -> Option<CachedResource> {
    let key = (tenant_id.get(), resource_id);
    if self.is_retired_gate(tenant_id) {
      with_query_caches(self.instance_id(), |c| c.resources.rm(&key));
      return None;
    }
    let tenant_epoch = self.query_tenant_epoch(tenant_id);
    let now = now_instant();
    with_query_caches(self.instance_id(), |c| {
      let hit = c.resources.get(&key).and_then(|entry| {
        let fresh = now.saturating_duration_since(entry.cached_at) < QUERY_CACHE_TTL
          && (entry.tenant_epoch.is_none() || entry.tenant_epoch == tenant_epoch);
        fresh.then(|| entry.clone())
      });
      if hit.is_none() {
        c.resources.rm(&key);
      }
      hit
    })
  }

  fn store_cached_resource(
    &self,
    tenant_id: TenantId,
    resource_id: u64,
    row_key: Vec<u8>,
    version: KeyVersion,
    record: ResourceRecord,
  ) {
    if self.is_retired_gate(tenant_id) {
      return;
    }
    let key = (tenant_id.get(), resource_id);
    let entry = CachedResource {
      row_key,
      version,
      tenant_epoch: self.query_tenant_epoch(tenant_id),
      cached_at: now_instant(),
      record,
    };
    with_query_caches(self.instance_id(), |c| c.resources.set(key, entry, 0));
  }

  fn probe_cached_resource_name(
    &self,
    tenant_id: TenantId,
    namespace: &str,
    engine_id: u16,
    name: &str,
  ) -> Option<u64> {
    with_resource_name_key(tenant_id, namespace, engine_id, name, |key| {
      if self.is_retired_gate(tenant_id) {
        with_query_caches(self.instance_id(), |c| c.resource_names.rm(key));
        return None;
      }
      let tenant_epoch = self.query_tenant_epoch(tenant_id);
      let now = now_instant();
      with_query_caches(self.instance_id(), |c| {
        let hit = c.resource_names.get(key).and_then(|entry| {
          let fresh = now.saturating_duration_since(entry.cached_at) < QUERY_CACHE_TTL
            && (entry.tenant_epoch.is_none() || entry.tenant_epoch == tenant_epoch);
          fresh.then_some(entry.resource_id)
        });
        if hit.is_none() {
          c.resource_names.rm(key);
        }
        hit
      })
    })?
  }

  fn store_cached_resource_name(
    &self,
    tenant_id: TenantId,
    namespace: &str,
    engine_id: u16,
    name: &str,
    resource_id: u64,
  ) {
    if self.is_retired_gate(tenant_id) {
      return;
    }
    let Some(key) = resource_name_key(tenant_id, namespace, engine_id, name) else {
      return;
    };
    let entry = CachedResourceName {
      resource_id,
      tenant_epoch: self.query_tenant_epoch(tenant_id),
      cached_at: now_instant(),
    };
    with_query_caches(self.instance_id(), |c| c.resource_names.set(key, entry, 0));
  }

  async fn resource_cred_id_direct(
    &self,
    tenant_id: TenantId,
    resource_id: u64,
    deadline: Option<DeadlineMs>,
  ) -> Result<Option<u64>> {
    let table = self.rel.table_handle(GlobalNameRow::TABLE)?;
    let key = GlobalNameRowKey {
      kind: GLOBAL_NAME_KIND_RES_CRED,
      engine_id: 0,
      name: resource_cred_global_name(tenant_id, resource_id),
    };
    let row_key = table.row_key(&key.shard_key(), &key.to_handle())?;
    let Some(raw) = self.store().get(row_key.as_slice(), None, deadline).await? else {
      return Ok(None);
    };
    let mut scratch = RowScratch::new();
    let row: GlobalNameRow = decode_row_bytes(row_key.as_slice(), &raw, &mut scratch)?;
    Ok(Some(row.subject_id))
  }

  /// Loads one principal record along with its tenant-wide capability grant.
  pub async fn get_principal(
    &self,
    tenant_id: TenantId,
    principal_id: u64,
  ) -> Result<Option<PrincipalRecord>> {
    let row = if let Some(cached) = self.probe_cached_principal(tenant_id, principal_id) {
      match self
        .store()
        .get_versioned(&cached.row_key, None, None)
        .await?
      {
        Some(vv) if vv.version == cached.version => cached.row,
        Some(vv) => {
          let mut scratch = RowScratch::new();
          let fresh: PrincipalRow = decode_row_bytes(&cached.row_key, &vv.val, &mut scratch)?;
          self.store_cached_principal(
            tenant_id,
            principal_id,
            cached.row_key,
            vv.version,
            fresh.clone(),
          );
          fresh
        }
        None => {
          with_query_caches(self.instance_id(), |c| {
            c.principals.rm(&(tenant_id.get(), principal_id));
          });
          return Ok(None);
        }
      }
    } else {
      let row_key = self.principal_row_key(tenant_id, principal_id)?;
      let Some(vv) = self.store().get_versioned(&row_key, None, None).await? else {
        return Ok(None);
      };
      let mut scratch = RowScratch::new();
      let fresh: PrincipalRow = decode_row_bytes(&row_key, &vv.val, &mut scratch)?;
      self.store_cached_principal(tenant_id, principal_id, row_key, vv.version, fresh.clone());
      fresh
    };

    let cap_mask = self
      .get_grant(tenant_id, None, principal_id)
      .await?
      .filter(|grant| is_grant_active(grant.expires_ms, now_ms()))
      .map_or(0, |grant| grant.cap_mask);
    Ok(Some(PrincipalRecord::from_row(row, cap_mask)))
  }

  /// Loads one published logical resource record from `resource` (table 4).
  pub async fn get_resource(
    &self,
    tenant_id: TenantId,
    resource_id: u64,
  ) -> Result<Option<ResourceRecord>> {
    self
      .get_resource_with_deadline(tenant_id, resource_id, None)
      .await
  }

  /// Loads one published logical resource record from `resource` (table 4)
  /// with an optional KV deadline.
  pub async fn get_resource_with_deadline(
    &self,
    tenant_id: TenantId,
    resource_id: u64,
    deadline: Option<DeadlineMs>,
  ) -> Result<Option<ResourceRecord>> {
    if let Some(cached) = self.probe_cached_resource(tenant_id, resource_id) {
      match self
        .store()
        .get_versioned(&cached.row_key, None, deadline)
        .await?
      {
        Some(vv) if vv.version == cached.version => return Ok(Some(cached.record)),
        Some(vv) => {
          let mut scratch = RowScratch::new();
          let row: ResourceRow = decode_row_bytes(&cached.row_key, &vv.val, &mut scratch)?;
          if ResourceState::from_u8(row.state) != Some(ResourceState::Active) {
            with_query_caches(self.instance_id(), |c| {
              c.resources.rm(&(tenant_id.get(), resource_id));
            });
            return Ok(None);
          }
          let cred_id = self
            .resource_cred_id_direct(tenant_id, resource_id, deadline)
            .await?;
          let rec = ResourceRecord::from_row(row, cred_id);
          self.store_cached_resource(
            tenant_id,
            resource_id,
            cached.row_key,
            vv.version,
            rec.clone(),
          );
          return Ok(Some(rec));
        }
        None => {
          with_query_caches(self.instance_id(), |c| {
            c.resources.rm(&(tenant_id.get(), resource_id));
          });
          return Ok(None);
        }
      }
    }

    let row_key = self.resource_row_key(tenant_id, resource_id)?;
    let Some(vv) = self.store().get_versioned(&row_key, None, deadline).await? else {
      return Ok(None);
    };
    let mut scratch = RowScratch::new();
    let row: ResourceRow = decode_row_bytes(&row_key, &vv.val, &mut scratch)?;
    if ResourceState::from_u8(row.state) != Some(ResourceState::Active) {
      return Ok(None);
    }
    let cred_id = self
      .resource_cred_id_direct(tenant_id, resource_id, deadline)
      .await?;
    let rec = ResourceRecord::from_row(row, cred_id);
    self.store_cached_resource(tenant_id, resource_id, row_key, vv.version, rec.clone());
    Ok(Some(rec))
  }

  /// Lists published logical resources belonging to `tenant_id`.
  pub async fn resources_of(&self, tenant_id: TenantId) -> Result<Vec<ResourceRecord>> {
    self.resources_of_with_deadline(tenant_id, None).await
  }

  /// Lists published logical resources belonging to `tenant_id` with an optional KV deadline.
  pub async fn resources_of_with_deadline(
    &self,
    tenant_id: TenantId,
    deadline: Option<DeadlineMs>,
  ) -> Result<Vec<ResourceRecord>> {
    let mut start = Vec::new();
    let mut row_li = Vec::new();
    loop {
      let (rows, next_start) = self
        .scan_resource_page_with_deadline(tenant_id, &start, deadline)
        .await?;
      for row in rows {
        if ResourceState::from_u8(row.state) == Some(ResourceState::Active) {
          row_li.push(row);
        }
      }
      let Some(next) = next_start else {
        break;
      };
      start = next;
    }
    if row_li.is_empty() {
      return Ok(Vec::new());
    }
    // Resolve credential bindings inside one global_name read transaction instead of N+1 txns.
    let gtxn = self
      .begin_rel_with_deadline(TenantId::ROOT, GlobalNameRow::TABLE, deadline)
      .await?;
    let mut out = Vec::with_capacity(row_li.len());
    for row in row_li {
      let cred_id = GlobalNameRow::get(
        &gtxn,
        &GlobalNameRowKey {
          kind: GLOBAL_NAME_KIND_RES_CRED,
          engine_id: 0,
          name: resource_cred_global_name(tenant_id, row.resource_id),
        },
      )
      .await?
      .map(|name_row| name_row.subject_id);
      out.push(ResourceRecord::from_row(row, cred_id));
    }
    gtxn.rollback().await?;
    Ok(out)
  }

  /// Looks up a resource by `(tenant_id, namespace, engine_id, name)` via unique index.
  pub async fn resource_by_name(
    &self,
    tenant_id: TenantId,
    namespace: &str,
    engine_id: u16,
    name: &str,
  ) -> Result<Option<ResourceRecord>> {
    if let Some(cached_id) = self.probe_cached_resource_name(tenant_id, namespace, engine_id, name)
    {
      if let Some(rec) = self.get_resource(tenant_id, cached_id).await?
        && rec.namespace == namespace
        && rec.engine_id == engine_id
        && rec.name == name
      {
        return Ok(Some(rec));
      }
      with_resource_name_key(tenant_id, namespace, engine_id, name, |key| {
        with_query_caches(self.instance_id(), |c| c.resource_names.rm(key));
      });
    }

    let txn = self.begin_rel(tenant_id, ResourceRow::TABLE).await?;
    let shard = ShardKey::from_u64(tenant_id.get());
    let handle_li = RelIndex::lookup(
      &txn,
      ResourceRow::TABLE,
      &shard,
      IDX_RESOURCE_NAME,
      &[
        Datum::Uint8(tenant_id.get()),
        Datum::Text(namespace),
        Datum::Uint2(engine_id),
        Datum::Text(name),
      ],
    )
    .await?;
    txn.rollback().await?;
    for handle in handle_li {
      let mut pk = ResourceRowKey::decode(handle.as_slice())?;
      pk.tenant_id = tenant_id.get();
      if let Some(rec) = self.get_resource(tenant_id, pk.resource_id).await?
        && rec.namespace == namespace
        && rec.engine_id == engine_id
        && rec.name == name
      {
        self.store_cached_resource_name(tenant_id, namespace, engine_id, name, rec.resource_id);
        return Ok(Some(rec));
      }
    }
    Ok(None)
  }

  /// Looks up a principal by `(tenant_id, name)` via unique index.
  pub async fn principal_by_name(
    &self,
    tenant_id: TenantId,
    name: &str,
  ) -> Result<Option<PrincipalRecord>> {
    let table = self.rel.table_handle(PrincipalRow::TABLE)?;
    let shard = ShardKey::from_u64(tenant_id.get());
    let ukey = table.index_key(
      &shard,
      IDX_PRINCIPAL_NAME,
      &[Datum::Uint8(tenant_id.get()), Datum::Text(name)],
    )?;
    let Some(handle) = self.rel.kv().get(ukey.as_slice(), None, None).await? else {
      return Ok(None);
    };
    let mut pk = PrincipalRowKey::decode(&handle)?;
    pk.tenant_id = tenant_id.get();
    self.get_principal(tenant_id, pk.principal_id).await
  }

  /// Disables one principal while refusing to disable the last active tenant admin.
  pub async fn disable_principal(
    &self,
    caller: &AuthSession,
    principal_id: u64,
  ) -> Result<PrincipalRecord> {
    if caller.cap_mask.raw() & CAP_TENANT_ADMIN == 0 {
      return Err(Error::PermissionDenied);
    }
    let mut txn = self
      .begin_rel(caller.tenant_id, PrincipalRow::TABLE)
      .await?;
    let Some(mut row) = PrincipalRow::get(
      &txn,
      &PrincipalRowKey {
        tenant_id: caller.tenant_id.get(),
        principal_id,
      },
    )
    .await?
    else {
      txn.rollback().await?;
      return Err(Error::NotFound);
    };
    let cap_mask = GrantRow::lookup(&txn, caller.tenant_id.get(), None, principal_id)
      .await?
      .filter(|grant| is_grant_active(grant.expires_ms, now_ms()))
      .map_or(0, |grant| grant.cap_mask);
    if cap_mask & CAP_TENANT_ADMIN == CAP_TENANT_ADMIN && !row.disabled && !row.frozen {
      let shard = ShardKey::from_u64(caller.tenant_id.get());
      let mut start = Vec::new();
      let mut batch = RowBatch::new();
      let mut scratch = RowScratch::new();
      let mut has_other_admin = false;
      loop {
        let range = RowRange::forward(shard.clone(), start.clone(), Vec::new(), SCAN_PAGE_LIMIT);
        let mut scan = txn.scan(PrincipalRow::TABLE, &range).await?;
        let mut page_cnt = 0usize;
        let mut last_principal_id = 0u64;
        while page_cnt < SCAN_PAGE_LIMIT
          && scan
            .next_batch(&mut batch, SCAN_PAGE_LIMIT - page_cnt)
            .await?
            > 0
        {
          for raw in batch.iter() {
            page_cnt = page_cnt.saturating_add(1);
            let other: PrincipalRow = decode_row_buf(raw, &mut scratch)?;
            last_principal_id = other.principal_id;
            if other.principal_id != principal_id && other.kind == 0 && !other.disabled {
              let other_cap =
                GrantRow::lookup(&txn, caller.tenant_id.get(), None, other.principal_id)
                  .await?
                  .filter(|grant| is_grant_active(grant.expires_ms, now_ms()))
                  .map_or(0, |grant| grant.cap_mask);
              if other_cap & CAP_TENANT_ADMIN == CAP_TENANT_ADMIN {
                has_other_admin = true;
                break;
              }
            }
          }
          if has_other_admin {
            break;
          }
        }
        drop(scan);
        if has_other_admin || page_cnt < SCAN_PAGE_LIMIT {
          break;
        }
        let Some(next_id) = last_principal_id.checked_add(1) else {
          break;
        };
        start = PrincipalRowKey {
          tenant_id: caller.tenant_id.get(),
          principal_id: next_id,
        }
        .to_handle()
        .into_vec();
      }
      if !has_other_admin {
        txn.rollback().await?;
        return Err(Error::PermissionDenied);
      }
      // Serialize concurrent admin disables on the colocated tenant row under Snapshot Isolation.
      if let Some(mut tenant_row) = TenantRow::get(
        &txn,
        &TenantRowKey {
          tenant_id: caller.tenant_id.get(),
        },
      )
      .await?
      {
        tenant_row.epoch = tenant_row.epoch.saturating_add(1);
        tenant_row.updated_ms = now_ms();
        TenantRow::put(&mut txn, &tenant_row).await?;
      }
    }
    row.disabled = true;
    row.frozen = false;
    row.updated_ms = now_ms();
    PrincipalRow::put(&mut txn, &row).await?;
    match txn.commit().await {
      Ok(_) => {
        with_query_caches(self.instance_id(), |c| {
          c.principals.rm(&(caller.tenant_id.get(), principal_id));
        });
        self.reset_credential_cache();
        Ok(PrincipalRecord::from_row(row, cap_mask))
      }
      Err(RelErr::Kv(kv)) if matches!(*kv, KvErr::Conflict | KvErr::AlreadyExists) => {
        Err(Error::Conflict)
      }
      Err(err) => Err(Error::from(err)),
    }
  }
}
