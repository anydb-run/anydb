//! Tenant-local principals, engine credentials, and resource capability grants.

use core::{cell::RefCell, hash::Hash};
use std::{
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_base::now_instant;
use anydb_rel_sys::{
  CredentialRow, CredentialRowKey, GrantRow, GrantRowKey, PrincipalPgRow, PrincipalRow,
  PrincipalRowKey, ResourceRow, ResourceRowKey, TenantRow, TenantRowKey,
};
use anydb_spi_kv::{KeyVersion, KvStore, VersionedVal};
use anydb_spi_rel::{
  IndexRange, RelIndex, RelKey, RelResult, RelRow, RelStaticTable, RelTable, RelTxn, ShardKey,
  try_encode_spi_key_col,
};
use anydb_spi_tenant::{AuthSession, CapMask};
use anydb_spi_type::{Datum, EngineId, IndexId, PrincipalId, RowScratch, TenantId};
use anydb_store::KvRelTxn;
use ihash::hash128;
use size_lru::{ENTRY_OVERHEAD, Lhd};

use crate::{
  error::{Error, Result},
  key::{AllocCategory, decode_row_bytes, insert_only},
  model::{
    CAP_TENANT_ADMIN, CredentialRecord, GrantRecord, PrincipalRecord, RESOURCE_ACTIVE,
    is_grant_active,
  },
  plane::{TenantPlane, now_ms},
};

const IDX_CRED_PRINCIPAL_ENGINE: IndexId = IndexId::new(1);
const IDX_CRED_ENGINE_KEY: IndexId = IndexId::new(2);
const IDX_GRANT_SCOPE: IndexId = IndexId::new(2);

const AUTH_CACHE_TTL: Duration = Duration::from_secs(5);
const PLANE_CACHE_MAX_PLANES: usize = 64;
const AUTH_ENTRY_CAP: usize = 1024;

type CredCacheKey = (u64, u16, u128);
type GrantCacheKey = (u64, Option<u64>, u64);

#[derive(Clone)]
struct CachedRow<T> {
  row_key: Vec<u8>,
  version: KeyVersion,
  tenant_epoch: Option<u64>,
  cached_at: Instant,
  val: T,
}

struct PrincipalAuthCaches {
  creds: Lhd<CredCacheKey, CachedRow<(Box<str>, CredentialRecord)>>,
  grants: Lhd<GrantCacheKey, CachedRow<GrantRecord>>,
}

impl PrincipalAuthCaches {
  fn new() -> Self {
    let budget = AUTH_ENTRY_CAP.saturating_mul(ENTRY_OVERHEAD as usize);
    Self {
      creds: Lhd::new(budget),
      grants: Lhd::new(budget),
    }
  }
}

thread_local! {
  static PRINCIPAL_AUTH_CACHES: RefCell<Lhd<u64, Rc<RefCell<PrincipalAuthCaches>>>> =
    RefCell::new(Lhd::new(PLANE_CACHE_MAX_PLANES.saturating_mul(ENTRY_OVERHEAD as usize)));
}

fn with_caches<R>(plane_id: u64, f: impl FnOnce(&mut PrincipalAuthCaches) -> R) -> R {
  let entry = PRINCIPAL_AUTH_CACHES.with(|cell| {
    let mut planes = cell.borrow_mut();
    if let Some(existing) = planes.get(&plane_id) {
      return Rc::clone(existing);
    }
    let created = Rc::new(RefCell::new(PrincipalAuthCaches::new()));
    planes.set(plane_id, Rc::clone(&created), 0);
    created
  });
  let mut guard = entry.borrow_mut();
  f(&mut guard)
}

#[inline]
fn cred_cache_key(tenant_id: TenantId, engine_id: EngineId, cred_key: &str) -> CredCacheKey {
  (
    tenant_id.get(),
    engine_id.get(),
    hash128(cred_key.as_bytes()),
  )
}

fn evict_cred_cache(plane_id: u64, tenant_id: TenantId, engine_id: EngineId, cred_key: &str) {
  let key = cred_cache_key(tenant_id, engine_id, cred_key);
  with_caches(plane_id, |c| c.creds.rm(&key));
}

fn evict_grant_cache(
  plane_id: u64,
  tenant_id: TenantId,
  resource_id: Option<u64>,
  principal_id: u64,
) {
  let key = (tenant_id.get(), resource_id, principal_id);
  with_caches(plane_id, |c| c.grants.rm(&key));
}

fn probe_lhd<K: Hash + Eq, T: Clone>(
  cache: &mut Lhd<K, CachedRow<T>>,
  key: &K,
  tenant_epoch: Option<u64>,
  check: impl FnOnce(&T) -> bool,
) -> Option<CachedRow<T>> {
  let now = now_instant();
  let hit = cache.get(key).and_then(|e| {
    let ok = check(&e.val)
      && now.saturating_duration_since(e.cached_at) < AUTH_CACHE_TTL
      && (e.tenant_epoch.is_none() || e.tenant_epoch == tenant_epoch);
    ok.then(|| e.clone())
  });
  if hit.is_none() {
    cache.rm(key);
  }
  hit
}

impl<S: KvStore> TenantPlane<S> {
  /// Evicts all credential and grant cache entries owned by this `TenantPlane`.
  pub(crate) fn evict_principal_auth_caches(&self) {
    let plane_id = self.instance_id();
    PRINCIPAL_AUTH_CACHES.with(|cell| cell.borrow_mut().rm(&plane_id));
  }

  /// Drops cached credentials on this plane after a principal is disabled.
  pub(crate) fn reset_credential_cache(&self) {
    with_caches(self.instance_id(), |c| {
      c.creds = Lhd::new(AUTH_ENTRY_CAP.saturating_mul(ENTRY_OVERHEAD as usize));
    });
  }
}

impl<S: KvStore + Clone> TenantPlane<S> {
  #[inline]
  fn auth_tenant_epoch(&self, tenant_id: TenantId) -> Option<u64> {
    self
      .meta_cache
      .borrow()
      .peek(tenant_id.get())
      .map(|m| m.epoch)
  }

  fn row_key_for<R: RelRow>(&self, pk: &R::Key) -> Result<Vec<u8>> {
    let table = self.rel.table_handle(R::TABLE)?;
    Ok(table.row_key(&pk.shard_key(), &pk.to_handle())?.into_vec())
  }

  fn store_lhd<K: Hash + Eq, T>(
    &self,
    tenant_id: TenantId,
    key: K,
    entry: CachedRow<T>,
    select: impl FnOnce(&mut PrincipalAuthCaches) -> &mut Lhd<K, CachedRow<T>>,
  ) {
    if self.is_retired_gate(tenant_id) {
      return;
    }
    let _ = entry.tenant_epoch;
    with_caches(self.instance_id(), |c| select(c).set(key, entry, 0));
  }

  fn decode_and_cache_grant(
    &self,
    tenant_id: TenantId,
    resource_id: Option<u64>,
    principal_id: u64,
    row_key: Vec<u8>,
    vv: VersionedVal,
  ) -> Result<Option<GrantRecord>> {
    let mut scratch = RowScratch::new();
    let row: GrantRow = decode_row_bytes(&row_key, &vv.val, &mut scratch)?;
    if row.tenant_id != tenant_id.get()
      || row.resource_id != resource_id
      || row.principal_id != principal_id
    {
      return Ok(None);
    }
    let rec = GrantRecord::from_row(row);
    let entry = CachedRow {
      row_key,
      version: vv.version,
      tenant_epoch: self.auth_tenant_epoch(tenant_id),
      cached_at: now_instant(),
      val: rec.clone(),
    };
    self.store_lhd(
      tenant_id,
      (tenant_id.get(), resource_id, principal_id),
      entry,
      |c| &mut c.grants,
    );
    Ok(Some(rec))
  }

  fn decode_and_cache_cred(
    &self,
    tenant_id: TenantId,
    engine_id: EngineId,
    cred_key: &str,
    row_key: Vec<u8>,
    vv: VersionedVal,
  ) -> Result<Option<CredentialRecord>> {
    let mut scratch = RowScratch::new();
    let row: CredentialRow = decode_row_bytes(&row_key, &vv.val, &mut scratch)?;
    if row.tenant_id != tenant_id.get()
      || row.engine_id != engine_id.get()
      || row.cred_key != cred_key
    {
      return Ok(None);
    }
    let rec = CredentialRecord::from_row(row);
    let entry = CachedRow {
      row_key,
      version: vv.version,
      tenant_epoch: self.auth_tenant_epoch(tenant_id),
      cached_at: now_instant(),
      val: (Box::from(cred_key), rec.clone()),
    };
    self.store_lhd(
      tenant_id,
      cred_cache_key(tenant_id, engine_id, cred_key),
      entry,
      |c| &mut c.creds,
    );
    Ok(Some(rec))
  }
}

impl<S: KvStore + Clone> TenantPlane<S> {
  /// Inserts a new grant without overwriting an existing ID or scope.
  pub async fn insert_grant(txn: &mut KvRelTxn<S>, row: &GrantRow) -> Result<()> {
    Ok(anydb_rel_sys::insert_grant(txn, row).await?)
  }

  /// Returns the local issuer, if the caller has a database identity in this tenant.
  pub async fn grantor_id(
    txn: &KvRelTxn<S>,
    tenant_id: u64,
    issuer: Option<PrincipalId>,
  ) -> RelResult<Option<u64>> {
    let Some(issuer) = issuer else {
      return Ok(None);
    };
    Ok(
      PrincipalRow::get(
        txn,
        &PrincipalRowKey {
          tenant_id,
          principal_id: issuer.get(),
        },
      )
      .await?
      .map(|row| row.principal_id),
    )
  }

  /// Creates one tenant-local principal identity.
  pub async fn create_principal(
    &self,
    caller: &AuthSession,
    name: &str,
    cap_mask: CapMask,
  ) -> Result<PrincipalRecord> {
    if name.trim().is_empty() {
      return Err(Error::InvalidRow("principal name cannot be empty"));
    }
    if caller.cap_mask.raw() & CAP_TENANT_ADMIN == 0 {
      return Err(Error::PermissionDenied);
    }
    let mut txn = self
      .begin_rel(caller.tenant_id, PrincipalRow::TABLE)
      .await?;
    TenantRow::get(
      &txn,
      &TenantRowKey {
        tenant_id: caller.tenant_id.get(),
      },
    )
    .await?
    .ok_or(Error::NotFound)?;
    let grantor_id = Self::grantor_id(
      &txn,
      caller.tenant_id.get(),
      (!caller.is_system).then_some(caller.principal_id),
    )
    .await?;
    let principal_id = self.next_global_id(AllocCategory::Principal).await?;
    let grant_id = self.next_global_id(AllocCategory::Grant).await?;
    let pg_oid = self.next_principal_pg_oid(caller.tenant_id).await?;
    let ts = now_ms();
    let row = PrincipalRow {
      principal_id,
      tenant_id: caller.tenant_id.get(),
      name: name.to_owned(),
      kind: 0,
      disabled: false,
      frozen: false,
      created_ms: ts,
      updated_ms: ts,
    };
    insert_only(&mut txn, &row).await?;
    Self::insert_grant(
      &mut txn,
      &GrantRow {
        grant_id,
        tenant_id: caller.tenant_id.get(),
        resource_id: None,
        principal_id,
        cap_mask: cap_mask.raw(),
        grantor_id,
        created_ms: ts,
        expires_ms: None,
      },
    )
    .await?;
    insert_only(
      &mut txn,
      &PrincipalPgRow {
        principal_id,
        tenant_id: caller.tenant_id.get(),
        pg_oid,
        can_login: true,
        inherit: true,
        superuser: cap_mask.raw() == u64::MAX,
        can_create_db: cap_mask.raw() & CAP_TENANT_ADMIN != 0,
        can_create_role: cap_mask.raw() & CAP_TENANT_ADMIN != 0,
        bypass_rls: cap_mask.raw() == u64::MAX,
        can_replicate: false,
        conn_limit: -1,
        valid_until_us: None,
      },
    )
    .await?;
    txn.commit().await?;
    evict_grant_cache(self.instance_id(), caller.tenant_id, None, principal_id);
    Ok(PrincipalRecord::from_row(row, cap_mask.raw()))
  }

  /// Binds one engine-specific credential to an existing principal.
  pub async fn bind_credential(
    &self,
    caller: &AuthSession,
    principal_id: u64,
    engine_id: EngineId,
    kind: u8,
    secret: &[u8],
  ) -> Result<CredentialRecord> {
    if caller.cap_mask.raw() & CAP_TENANT_ADMIN == 0 {
      return Err(Error::PermissionDenied);
    }
    let mut txn = self
      .begin_rel(caller.tenant_id, CredentialRow::TABLE)
      .await?;
    let cred_key = PrincipalRow::get(
      &txn,
      &PrincipalRowKey {
        tenant_id: caller.tenant_id.get(),
        principal_id,
      },
    )
    .await?
    .ok_or(Error::NotFound)?
    .name;
    let credential_id = self.next_global_id(AllocCategory::Credential).await?;
    let row = CredentialRow {
      credential_id,
      tenant_id: caller.tenant_id.get(),
      principal_id,
      engine_id: engine_id.get(),
      kind,
      cred_key,
      verifier: secret.to_vec(),
      created_ms: now_ms(),
      expires_ms: None,
      last_used_ms: None,
      disabled: false,
    };
    insert_only(&mut txn, &row).await?;
    txn.commit().await?;
    evict_cred_cache(
      self.instance_id(),
      caller.tenant_id,
      engine_id,
      &row.cred_key,
    );
    Ok(CredentialRecord::from_row(row))
  }

  /// Grants capabilities on one resource to one principal inside the same tenant.
  pub async fn create_grant(
    &self,
    caller: &AuthSession,
    resource_id: u64,
    principal_id: u64,
    cap_mask: CapMask,
  ) -> Result<GrantRecord> {
    if caller.cap_mask.raw() & CAP_TENANT_ADMIN == 0 {
      return Err(Error::PermissionDenied);
    }
    if resource_id == 0 {
      return Err(Error::InvalidRow("zero grant resource id"));
    }
    let mut txn = self.begin_rel(caller.tenant_id, GrantRow::TABLE).await?;
    let tenant_id = caller.tenant_id.get();
    ResourceRow::get(
      &txn,
      &ResourceRowKey {
        tenant_id,
        resource_id,
      },
    )
    .await?
    .filter(|row| row.state == RESOURCE_ACTIVE)
    .ok_or(Error::NotFound)?;
    PrincipalRow::get(
      &txn,
      &PrincipalRowKey {
        tenant_id,
        principal_id,
      },
    )
    .await?
    .ok_or(Error::NotFound)?;
    let resource_id = Some(resource_id);
    let existing = GrantRow::lookup(&txn, tenant_id, resource_id, principal_id).await?;
    let grantor_id = Self::grantor_id(
      &txn,
      tenant_id,
      (!caller.is_system).then_some(caller.principal_id),
    )
    .await?;
    let row = if let Some(mut row) = existing {
      row.cap_mask = cap_mask.raw();
      row.grantor_id = grantor_id;
      GrantRow::put(&mut txn, &row).await?;
      row
    } else {
      let row = GrantRow {
        grant_id: self.next_global_id(AllocCategory::Grant).await?,
        tenant_id,
        resource_id,
        principal_id,
        cap_mask: cap_mask.raw(),
        grantor_id,
        created_ms: now_ms(),
        expires_ms: None,
      };
      Self::insert_grant(&mut txn, &row).await?;
      row
    };
    txn.commit().await?;
    evict_grant_cache(
      self.instance_id(),
      caller.tenant_id,
      resource_id,
      principal_id,
    );
    Ok(GrantRecord::from_row(row))
  }

  /// Reads one grant. Pass `None` for tenant-wide capabilities.
  pub async fn get_grant(
    &self,
    tenant_id: TenantId,
    resource_id: Option<u64>,
    principal_id: u64,
  ) -> Result<Option<GrantRecord>> {
    if resource_id == Some(0) {
      return Err(Error::InvalidRow("zero grant resource id"));
    }
    let gkey = (tenant_id.get(), resource_id, principal_id);
    let cached_grant = if self.is_retired_gate(tenant_id) {
      evict_grant_cache(self.instance_id(), tenant_id, resource_id, principal_id);
      None
    } else {
      let ep = self.auth_tenant_epoch(tenant_id);
      with_caches(self.instance_id(), |c| {
        probe_lhd(&mut c.grants, &gkey, ep, |_| true)
      })
    };
    if let Some(cached) = cached_grant {
      match self
        .store()
        .get_versioned(&cached.row_key, None, None)
        .await?
      {
        Some(vv) if vv.version == cached.version => return Ok(Some(cached.val)),
        Some(vv) => {
          if let Some(rec) =
            self.decode_and_cache_grant(tenant_id, resource_id, principal_id, cached.row_key, vv)?
          {
            return Ok(Some(rec));
          }
          evict_grant_cache(self.instance_id(), tenant_id, resource_id, principal_id);
        }
        None => evict_grant_cache(self.instance_id(), tenant_id, resource_id, principal_id),
      }
    }

    // Fast non-transactional unique index lookup on `idx_grant_scope`.
    let table = self.rel.table_handle(GrantRow::TABLE)?;
    let shard = ShardKey::from_u64(tenant_id.get());
    let ukey = table.index_key(
      &shard,
      IDX_GRANT_SCOPE,
      &[
        Datum::Uint8(tenant_id.get()),
        resource_id.map_or(Datum::Null, Datum::Uint8),
        Datum::Uint8(principal_id),
      ],
    )?;
    let Some(handle) = self.store().get(ukey.as_slice(), None, None).await? else {
      return Ok(None);
    };
    let mut pk = GrantRowKey::decode(&handle)?;
    pk.tenant_id = tenant_id.get();
    let row_key = self.row_key_for::<GrantRow>(&GrantRowKey {
      tenant_id: tenant_id.get(),
      grant_id: pk.grant_id,
    })?;
    if let Some(vv) = self.store().get_versioned(&row_key, None, None).await?
      && let Some(rec) =
        self.decode_and_cache_grant(tenant_id, resource_id, principal_id, row_key, vv)?
    {
      return Ok(Some(rec));
    }

    let txn = self.begin_rel(tenant_id, GrantRow::TABLE).await?;
    let row = GrantRow::lookup(&txn, tenant_id.get(), resource_id, principal_id).await?;
    txn.rollback().await?;
    let Some(row) = row else {
      return Ok(None);
    };
    let grant_id = row.grant_id;
    let rec = GrantRecord::from_row(row);
    let rk = self.row_key_for::<GrantRow>(&GrantRowKey {
      tenant_id: tenant_id.get(),
      grant_id,
    })?;
    if let Some(vv) = self.store().get_versioned(&rk, None, None).await?
      && let Some(fresh) =
        self.decode_and_cache_grant(tenant_id, resource_id, principal_id, rk, vv)?
    {
      return Ok(Some(fresh));
    }
    Ok(Some(rec))
  }

  /// Lists credentials owned by `(tenant_id, principal_id, engine_id)` via secondary index.
  pub async fn credentials_of(
    &self,
    tenant_id: TenantId,
    principal_id: u64,
    engine_id: EngineId,
  ) -> Result<Vec<CredentialRecord>> {
    let txn = self.begin_rel(tenant_id, CredentialRow::TABLE).await?;
    let shard = ShardKey::from_u64(tenant_id.get());
    let mut start = Vec::new();
    try_encode_spi_key_col(
      &[
        Datum::Uint8(tenant_id.get()),
        Datum::Uint8(principal_id),
        Datum::Uint2(engine_id.get()),
      ],
      &mut start,
    )?;
    let end =
      ordkey::prefix_end(&start).ok_or(Error::InvalidRow("unbounded credential index range"))?;
    let handle_li = RelIndex::range(
      &txn,
      CredentialRow::TABLE,
      IDX_CRED_PRINCIPAL_ENGINE,
      &IndexRange {
        shard,
        start,
        end,
        reverse: false,
        limit: 1024,
      },
    )
    .await?;
    let mut out = Vec::with_capacity(handle_li.len());
    for handle in handle_li {
      let mut pk = CredentialRowKey::decode(handle.as_slice())?;
      pk.tenant_id = tenant_id.get();
      if let Some(row) = CredentialRow::get(&txn, &pk).await? {
        out.push(CredentialRecord::from_row(row));
      }
    }
    txn.rollback().await?;
    Ok(out)
  }

  async fn lookup_credential_in_txn(
    txn: &KvRelTxn<S>,
    tenant_id: TenantId,
    engine_id: EngineId,
    cred_key: &str,
  ) -> Result<Option<CredentialRow>> {
    let shard = ShardKey::from_u64(tenant_id.get());
    let mut start = Vec::new();
    try_encode_spi_key_col(
      &[
        Datum::Uint8(tenant_id.get()),
        Datum::Uint2(engine_id.get()),
        Datum::Text(cred_key),
      ],
      &mut start,
    )?;
    let Some(end) = ordkey::prefix_end(&start) else {
      return Err(Error::InvalidRow("unbounded credential index range"));
    };
    let handle_li = RelIndex::range(
      txn,
      CredentialRow::TABLE,
      IDX_CRED_ENGINE_KEY,
      &IndexRange {
        shard,
        start,
        end,
        reverse: false,
        limit: 16,
      },
    )
    .await?;
    for handle in handle_li {
      let mut pk = CredentialRowKey::decode(handle.as_slice())?;
      pk.tenant_id = tenant_id.get();
      if let Some(row) = CredentialRow::get(txn, &pk).await?
        && row.engine_id == engine_id.get()
        && row.cred_key == cred_key
      {
        return Ok(Some(row));
      }
    }
    Ok(None)
  }

  /// Persists one protocol credential row under its owning tenant.
  pub async fn save_credential(&self, record: &CredentialRecord, cred_key: &str) -> Result<()> {
    let tenant_id =
      TenantId::new(record.tenant_id).ok_or(Error::InvalidRow("zero tenant id in credential"))?;
    if record.credential_id == 0 {
      return Err(Error::InvalidRow("zero credential id"));
    }
    let mut txn = self.begin_rel(tenant_id, CredentialRow::TABLE).await?;
    CredentialRow::put(&mut txn, &record.to_row(cred_key.to_owned())).await?;
    txn.commit().await?;
    evict_cred_cache(
      self.instance_id(),
      tenant_id,
      EngineId::new(record.engine_id),
      cred_key,
    );
    Ok(())
  }

  /// Looks up one credential by `(tenant_id, engine_id, cred_key)`.
  pub async fn credential_by_key(
    &self,
    tenant_id: TenantId,
    engine_id: EngineId,
    cred_key: &str,
  ) -> Result<Option<CredentialRecord>> {
    let ckey = cred_cache_key(tenant_id, engine_id, cred_key);
    let cached_cred = if self.is_retired_gate(tenant_id) {
      evict_cred_cache(self.instance_id(), tenant_id, engine_id, cred_key);
      None
    } else {
      let ep = self.auth_tenant_epoch(tenant_id);
      with_caches(self.instance_id(), |c| {
        probe_lhd(&mut c.creds, &ckey, ep, |(k, _)| k.as_ref() == cred_key)
      })
    };
    if let Some(cached) = cached_cred {
      match self
        .store()
        .get_versioned(&cached.row_key, None, None)
        .await?
      {
        Some(vv) if vv.version == cached.version => return Ok(Some(cached.val.1)),
        Some(vv) => {
          if let Some(rec) =
            self.decode_and_cache_cred(tenant_id, engine_id, cred_key, cached.row_key, vv)?
          {
            return Ok(Some(rec));
          }
          evict_cred_cache(self.instance_id(), tenant_id, engine_id, cred_key);
        }
        None => evict_cred_cache(self.instance_id(), tenant_id, engine_id, cred_key),
      }
    }

    let txn = self.begin_rel(tenant_id, CredentialRow::TABLE).await?;
    let row = Self::lookup_credential_in_txn(&txn, tenant_id, engine_id, cred_key).await?;
    txn.rollback().await?;
    let Some(row) = row else {
      return Ok(None);
    };
    let cred_id = row.credential_id;
    let rec = CredentialRecord::from_row(row);
    let row_key = self.row_key_for::<CredentialRow>(&CredentialRowKey {
      tenant_id: tenant_id.get(),
      credential_id: cred_id,
    })?;
    if let Some(vv) = self.store().get_versioned(&row_key, None, None).await?
      && let Some(fresh) =
        self.decode_and_cache_cred(tenant_id, engine_id, cred_key, row_key, vv)?
    {
      return Ok(Some(fresh));
    }
    Ok(Some(rec))
  }

  /// Reads one credential scoped to `(tenant_id, credential_id)`.
  ///
  /// Cross-tenant references, disabled rows, and expired rows are rejected as absent.
  pub async fn credential_by_id(
    &self,
    tenant_id: TenantId,
    credential_id: u64,
  ) -> Result<Option<CredentialRecord>> {
    if credential_id == 0 {
      return Err(Error::InvalidRow("zero credential id"));
    }
    let txn = self.begin_rel(tenant_id, CredentialRow::TABLE).await?;
    let row = CredentialRow::get(
      &txn,
      &CredentialRowKey {
        tenant_id: tenant_id.get(),
        credential_id,
      },
    )
    .await?;
    txn.rollback().await?;
    let Some(row) = row else {
      return Ok(None);
    };
    if row.tenant_id != tenant_id.get()
      || row.disabled
      || !is_grant_active(row.expires_ms, now_ms())
    {
      return Ok(None);
    }
    Ok(Some(CredentialRecord::from_row(row)))
  }

  /// Disables the credential matching `(tenant_id, engine_id, cred_key)`.
  pub async fn revoke_credential(
    &self,
    tenant_id: TenantId,
    engine_id: EngineId,
    cred_key: &str,
  ) -> Result<bool> {
    let mut txn = self.begin_rel(tenant_id, CredentialRow::TABLE).await?;
    let Some(mut row) =
      Self::lookup_credential_in_txn(&txn, tenant_id, engine_id, cred_key).await?
    else {
      txn.rollback().await?;
      return Ok(false);
    };
    row.disabled = true;
    CredentialRow::put(&mut txn, &row).await?;
    txn.commit().await?;
    evict_cred_cache(self.instance_id(), tenant_id, engine_id, cred_key);
    Ok(true)
  }
}
