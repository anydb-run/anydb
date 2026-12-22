//! Tenant tree storage, gate cache and per-core allocator.

use core::cell::{Cell, RefCell};
use std::{
  rc::Rc,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_spi_kv::{CdcEvent, KvStore, KvTxn, LockMode, LockWaitPolicy};
use anydb_sys_table::{
  CdcInvalidation, IndexDef, PutReq, SysRecordTable, WritePolicy, project_cdc_batch,
  tenant_main_prefix,
};
use anydb_spi_type::{EngineMask, TenantId};
use anydb_spi_tenant::{AuthSession, SysScanReq, SysTableId, TenantGate};
use ihash::{HashMap, HashMapExt};

use crate::{
  error::{Error, Result},
  event::emit_tenant_created,
  gate::GateSlot,
  key::{
    OUTBOX_TABLE, alloc_key, child_entry_pk, child_entry_prefix, decode_child_entry_pk,
    decode_retire_pk, principal_name_value, principal_pk, resource_name_value, resource_pk,
    retire_task_pk, retire_task_prefix, route_slug_key, tenant_pk, trigger_error_pk,
  },
  model::{
    CAP_TENANT_ADMIN, PrincipalRecord, ResourceRecord, RetireTask, TenantMeta, TriggerErrorRecord,
    TriggerRuleRecord, is_valid_route_slug,
  },
};

/// Current wall clock in milliseconds.
pub(crate) fn now_ms() -> u64 {
  SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map(|dur| dur.as_millis() as u64)
    .unwrap_or(0)
}

/// Per-core tenant control plane backed by one KV store.
pub struct TenantPlane<S: KvStore + Clone> {
  pub(crate) store: S,
  pub(crate) tenants: SysRecordTable,
  pub(crate) principals: SysRecordTable,
  pub(crate) credentials: SysRecordTable,
  pub(crate) resources: SysRecordTable,
  pub(crate) grants: SysRecordTable,
  pub(crate) rules: SysRecordTable,
  pub(crate) errors: SysRecordTable,
  pub(crate) usage: SysRecordTable,
  pub(crate) outbox: SysRecordTable,
  pub(crate) gate_cache: RefCell<HashMap<u64, Rc<GateSlot>>>,
  pub(crate) meta_cache: RefCell<HashMap<u64, TenantMeta>>,
  pub(crate) rule_cache: RefCell<HashMap<u64, Vec<TriggerRuleRecord>>>,
  pub(crate) lease_seq: Cell<u64>,
}

impl<S: KvStore + Clone> TenantPlane<S> {
  /// Creates a tenant plane over a shared KV store.
  pub fn new(store: S) -> Result<Self> {
    Ok(Self {
      store,
      tenants: SysRecordTable::new(SysTableId::TENANT, Vec::new())?,
      principals: SysRecordTable::new(
        SysTableId::PRINCIPAL,
        vec![IndexDef {
          id: 1,
          unique: true,
        }],
      )?,
      credentials: SysRecordTable::new(
        SysTableId::CREDENTIAL,
        vec![IndexDef {
          id: 1,
          unique: false,
        }],
      )?,
      resources: SysRecordTable::new(
        SysTableId::RESOURCE,
        vec![IndexDef {
          id: 1,
          unique: true,
        }],
      )?,
      grants: SysRecordTable::new(SysTableId::GRANT, Vec::new())?,
      rules: SysRecordTable::new(SysTableId::TRIGGER_RULE, Vec::new())?,
      errors: SysRecordTable::new(SysTableId::TRIGGER_ERROR, Vec::new())?,
      usage: SysRecordTable::new(SysTableId::USAGE, Vec::new())?,
      outbox: SysRecordTable::new(OUTBOX_TABLE, Vec::new())?,
      gate_cache: RefCell::new(HashMap::new()),
      meta_cache: RefCell::new(HashMap::new()),
      rule_cache: RefCell::new(HashMap::new()),
      lease_seq: Cell::new(1),
    })
  }

  /// Borrows the shared KV store.
  pub fn store(&self) -> &S {
    &self.store
  }

  /// Bootstraps the root tenant and allocator exactly once.
  pub async fn bootstrap_root(&self, engine_mask: EngineMask) -> Result<TenantMeta> {
    if let Some(meta) = self.load_tenant(TenantId::ROOT).await? {
      self.ensure_gate_slot(TenantId::ROOT).await?;
      return Ok(meta);
    }
    let now = now_ms();
    let meta = TenantMeta {
      tenant_id: TenantId::ROOT.get(),
      parent_id: 0,
      ancestor_li: vec![TenantId::ROOT.get()],
      name: "root".to_owned(),
      route_slug: None,
      suspended: false,
      require_tls: false,
      quota_exceeded: false,
      engine_mask: engine_mask.raw(),
      timeout_ceiling: u64::MAX,
      child_limit: 0,
      resource_limit: 0,
      epoch: 1,
      has_local_rule_mask: 0,
      has_subtree_sys_rule: false,
      created_ms: now,
      updated_ms: now,
    };
    self.put_tenant_meta(&meta, WritePolicy::CreateOnly).await?;
    self.set_alloc(b"tenant_id", TenantId::ROOT.get()).await?;
    self.ensure_gate_slot(TenantId::ROOT).await?;
    Ok(meta)
  }

  /// Loads one tenant metadata row.
  pub async fn load_tenant(&self, tenant_id: TenantId) -> Result<Option<TenantMeta>> {
    let key = tenant_pk(tenant_id);
    let Some(raw) = self.tenants.get(&self.store, tenant_id, &key).await? else {
      return Ok(None);
    };
    let meta: TenantMeta =
      icode::decode(&raw).map_err(|_| Error::InvalidRow("tenant meta decode"))?;
    if meta.tenant_id != tenant_id.get() {
      return Err(Error::InvalidRow("tenant id mismatch"));
    }
    self
      .meta_cache
      .borrow_mut()
      .insert(tenant_id.get(), meta.clone());
    Ok(Some(meta))
  }

  /// Creates a recursive child tenant under `parent_id`.
  pub async fn create_tenant(
    &self,
    caller: TenantId,
    parent_id: TenantId,
    name: &str,
    route_slug: Option<&str>,
  ) -> Result<TenantMeta> {
    if name.is_empty() {
      return Err(Error::InvalidRow("empty tenant name"));
    }
    let parent = self.load_tenant(parent_id).await?.ok_or(Error::NotFound)?;
    if !parent.managed_by(caller) {
      return Err(Error::PermissionDenied);
    }
    if let Some(slug) = route_slug
      && !is_valid_route_slug(slug)
    {
      return Err(Error::Spi(anydb_spi_tenant::Error::InvalidArgument(
        "route_slug must be a lowercase DNS label",
      )));
    }
    if parent.child_limit > 0
      && self.children_of(parent_id).await?.len() >= parent.child_limit as usize
    {
      return Err(Error::Spi(anydb_spi_tenant::Error::QuotaExceeded));
    }
    let new_id = TenantId::new(self.alloc_global(b"tenant_id").await?)
      .ok_or(Error::InvalidRow("allocated tenant id overflow"))?;
    let parent_path = parent.ancestor_path()?;
    let child_path = parent_path.push(new_id)?;
    let now = now_ms();
    let meta = TenantMeta {
      tenant_id: new_id.get(),
      parent_id: parent_id.get(),
      ancestor_li: child_path.as_slice().iter().map(|id| id.get()).collect(),
      name: name.to_owned(),
      route_slug: route_slug.map(str::to_owned),
      suspended: false,
      require_tls: false,
      quota_exceeded: false,
      engine_mask: EngineMask::ALL.raw(),
      timeout_ceiling: u64::MAX,
      child_limit: 0,
      resource_limit: 0,
      epoch: 1,
      has_local_rule_mask: 0,
      has_subtree_sys_rule: false,
      created_ms: now,
      updated_ms: now,
    };
    if let Some(slug) = route_slug
      && self
        .store
        .get(&route_slug_key(slug), None, None)
        .await?
        .is_some()
    {
      return Err(Error::Conflict);
    }
    let child_payload = icode::encode(&new_id.get());
    let child_req = PutReq {
      tenant_id: parent_id,
      primary_key: child_entry_pk(name),
      payload: child_payload,
      index_li: Vec::new(),
      policy: WritePolicy::CreateOnly,
    };
    self.tenants.put(&self.store, child_req).await?;
    if let Err(err) = self.put_tenant_meta(&meta, WritePolicy::CreateOnly).await {
      let _ = self
        .tenants
        .delete(&self.store, parent_id, &child_entry_pk(name))
        .await;
      return Err(err);
    }
    if let Some(slug) = route_slug
      && let Err(err) = self
        .put_global_if_absent(&route_slug_key(slug), new_id.get().to_be_bytes().to_vec())
        .await
    {
      let _ = self.delete_tenant_meta(new_id).await;
      let _ = self
        .tenants
        .delete(&self.store, parent_id, &child_entry_pk(name))
        .await;
      return Err(err);
    }
    self.ensure_gate_slot(new_id).await?;
    emit_tenant_created(self, new_id, parent_id, now).await?;
    Ok(meta)
  }

  /// Updates a tenant freeze flag with a single metadata row Put.
  pub async fn set_suspended(
    &self,
    caller: TenantId,
    target: TenantId,
    suspended: bool,
  ) -> Result<TenantMeta> {
    if suspended && target.is_root() {
      return Err(Error::PermissionDenied);
    }
    self
      .mutate_tenant(caller, target, |meta| meta.suspended = suspended)
      .await
  }

  /// Rejects cross-parent tenant moves; ancestor paths are immutable.
  pub async fn move_tenant(
    &self,
    caller: TenantId,
    target: TenantId,
    new_parent: TenantId,
  ) -> Result<()> {
    let meta = self.load_tenant(target).await?.ok_or(Error::NotFound)?;
    if !meta.managed_by(caller) {
      return Err(Error::PermissionDenied);
    }
    let _ = new_parent;
    Err(Error::Unsupported("tenant subtree move is not supported"))
  }

  /// Updates a tenant policy field through a closure with one row Put.
  pub async fn mutate_tenant<F>(
    &self,
    caller: TenantId,
    target: TenantId,
    mutate: F,
  ) -> Result<TenantMeta>
  where
    F: FnOnce(&mut TenantMeta),
  {
    let mut meta = self.load_tenant(target).await?.ok_or(Error::NotFound)?;
    if !meta.managed_by(caller) {
      return Err(Error::PermissionDenied);
    }
    mutate(&mut meta);
    meta.epoch = meta.epoch.saturating_add(1);
    meta.updated_ms = now_ms();
    self.put_tenant_meta(&meta, WritePolicy::Upsert).await?;
    self.ensure_gate_slot(target).await?;
    Ok(meta)
  }

  /// Returns direct children of `parent_id` by scanning its child directory rows.
  pub async fn children_of(&self, parent_id: TenantId) -> Result<Vec<TenantId>> {
    let prefix = child_entry_prefix();
    let start = anydb_sys_table::tenant_row_key(parent_id, SysTableId::TENANT, &prefix);
    let end =
      anydb_sys_table::prefix_upper(&start).ok_or(Error::InvalidRow("unbounded child prefix"))?;
    let mut req = SysScanReq::new(SysTableId::TENANT, parent_id);
    req.start = Some(start);
    req.end = Some(end);
    req.limit = 100_000;
    let mut cursor = self.tenants.scan(self.store.clone(), req).await?;
    let mut out = Vec::new();
    while let Some(row) = cursor.next_row().await? {
      let meta_prefix_len = tenant_main_prefix(parent_id, SysTableId::TENANT).len();
      let pk = row
        .key
        .get(meta_prefix_len..)
        .ok_or(Error::InvalidRow("child key prefix"))?;
      if decode_child_entry_pk(pk).is_none() {
        continue;
      }
      let stored = anydb_sys_table::decode_stored(&row.value)
        .map_err(|_| Error::InvalidRow("child value decode"))?;
      let raw: u64 =
        icode::decode(&stored.payload).map_err(|_| Error::InvalidRow("child id decode"))?;
      if let Some(child) = TenantId::new(raw) {
        out.push(child);
      }
    }
    Ok(out)
  }

  /// Deletes a tenant subtree entry immediately after it is empty.
  pub async fn delete_tenant(
    &self,
    caller: TenantId,
    target: TenantId,
    cascade: bool,
  ) -> Result<bool> {
    if target.is_root() {
      return Err(Error::PermissionDenied);
    }
    let meta = self.load_tenant(target).await?.ok_or(Error::NotFound)?;
    if !meta.managed_by(caller) {
      return Err(Error::PermissionDenied);
    }
    let child_li = self.children_of(target).await?;
    if !child_li.is_empty() && !cascade {
      return Err(Error::Conflict);
    }
    let resource_li = self.resources_of(target).await?;
    if !resource_li.is_empty() && !cascade {
      return Err(Error::Conflict);
    }
    if cascade {
      self.set_suspended(caller, target, true).await?;
      let task = RetireTask {
        tenant_id: target.get(),
        parent_id: meta.parent_id,
        frozen: true,
        created_ms: now_ms(),
      };
      let payload = icode::encode(&task);
      self
        .tenants
        .put(
          &self.store,
          PutReq {
            tenant_id: TenantId::ROOT,
            primary_key: retire_task_pk(target),
            payload,
            index_li: Vec::new(),
            policy: WritePolicy::Upsert,
          },
        )
        .await?;
      return Ok(false);
    }
    self.finalize_tenant(target).await?;
    Ok(true)
  }

  /// Advances the background cascade retirement state machine by one step.
  pub async fn retire_step(&self) -> Result<bool> {
    let prefix = retire_task_prefix();
    let start = anydb_sys_table::tenant_row_key(TenantId::ROOT, SysTableId::TENANT, &prefix);
    let end =
      anydb_sys_table::prefix_upper(&start).ok_or(Error::InvalidRow("unbounded retire prefix"))?;
    let mut req = SysScanReq::new(SysTableId::TENANT, TenantId::ROOT);
    req.start = Some(start);
    req.end = Some(end);
    req.limit = 100_000;
    let mut cursor = self.tenants.scan(self.store.clone(), req).await?;
    let mut task_li = Vec::new();
    while let Some(row) = cursor.next_row().await? {
      let prefix_len = tenant_main_prefix(TenantId::ROOT, SysTableId::TENANT).len();
      let pk = row
        .key
        .get(prefix_len..)
        .ok_or(Error::InvalidRow("retire key prefix"))?;
      if let Some(target) = decode_retire_pk(pk) {
        task_li.push(target);
      }
    }
    if task_li.is_empty() {
      return Ok(false);
    }
    let mut frozen_parent_li = Vec::new();
    for target in &task_li {
      let Some(meta) = self.load_tenant(*target).await? else {
        self
          .tenants
          .delete(&self.store, TenantId::ROOT, &retire_task_pk(*target))
          .await?;
        return Ok(true);
      };
      let child_li = self.children_of(*target).await?;
      if child_li.is_empty() {
        self.finalize_tenant(*target).await?;
        self
          .tenants
          .delete(&self.store, TenantId::ROOT, &retire_task_pk(*target))
          .await?;
        return Ok(true);
      }
      frozen_parent_li.push((*target, child_li));
      let _ = meta;
    }
    if !frozen_parent_li.is_empty() {
      for (target, child_li) in frozen_parent_li {
        for child in child_li {
          let Some(child_meta) = self.load_tenant(child).await? else {
            continue;
          };
          if !child_meta.suspended {
            let mut updated = child_meta;
            updated.suspended = true;
            updated.epoch = updated.epoch.saturating_add(1);
            updated.updated_ms = now_ms();
            self.put_tenant_meta(&updated, WritePolicy::Upsert).await?;
            self.ensure_gate_slot(child).await?;
          }
          let task = RetireTask {
            tenant_id: child.get(),
            parent_id: target.get(),
            frozen: true,
            created_ms: now_ms(),
          };
          let payload = icode::encode(&task);
          self
            .tenants
            .put(
              &self.store,
              PutReq {
                tenant_id: TenantId::ROOT,
                primary_key: retire_task_pk(child),
                payload,
                index_li: Vec::new(),
                policy: WritePolicy::Upsert,
              },
            )
            .await?;
        }
      }
      return Ok(true);
    }
    Ok(false)
  }

  /// Drains the cascade retirement queue completely.
  pub async fn drain_retire(&self) -> Result<usize> {
    let mut steps = 0usize;
    while self.retire_step().await? {
      steps += 1;
      if steps > 1_000_000 {
        return Err(Error::Unsupported("retire queue did not terminate"));
      }
    }
    Ok(steps)
  }

  /// Returns the effective cached gate for one tenant.
  pub fn cached_gate(&self, tenant_id: TenantId) -> TenantGate {
    self
      .gate_cache
      .borrow()
      .get(&tenant_id.get())
      .map(|slot| slot.effective())
      .unwrap_or_default()
  }

  /// Allocates the next global counter value in one serialized transaction.
  pub async fn alloc_global(&self, category: &[u8]) -> Result<u64> {
    let key = alloc_key(category);
    let mut txn = self.store.begin(None).await?;
    txn
      .lock_keys(
        &[key.as_slice()],
        LockMode::Exclusive,
        LockWaitPolicy::Block,
        None,
      )
      .await?;
    let old = txn.get(&key, None).await?;
    let next = match old {
      Some(raw) => parse_be_u64(&raw)?.saturating_add(1),
      None => 1,
    };
    txn.put(key, next.to_be_bytes().to_vec())?;
    txn.commit(None).await?;
    Ok(next)
  }

  /// Reads one principal row.
  pub async fn get_principal(
    &self,
    tenant_id: TenantId,
    principal_id: u64,
  ) -> Result<Option<PrincipalRecord>> {
    let Some(raw) = self
      .principals
      .get(&self.store, tenant_id, &principal_pk(principal_id))
      .await?
    else {
      return Ok(None);
    };
    Ok(Some(
      icode::decode(&raw).map_err(|_| Error::InvalidRow("principal decode"))?,
    ))
  }

  /// Reads one resource row.
  pub async fn get_resource(
    &self,
    tenant_id: TenantId,
    resource_id: u64,
  ) -> Result<Option<ResourceRecord>> {
    let Some(raw) = self
      .resources
      .get(&self.store, tenant_id, &resource_pk(resource_id))
      .await?
    else {
      return Ok(None);
    };
    Ok(Some(
      icode::decode(&raw).map_err(|_| Error::InvalidRow("resource decode"))?,
    ))
  }

  /// Returns all resource ids owned by one tenant.
  pub async fn resources_of(&self, tenant_id: TenantId) -> Result<Vec<ResourceRecord>> {
    let mut req = SysScanReq::new(SysTableId::RESOURCE, tenant_id);
    req.limit = 100_000;
    let mut cursor = self.resources.scan(self.store.clone(), req).await?;
    let mut out = Vec::new();
    while let Some(row) = cursor.next_row().await? {
      let stored = anydb_sys_table::decode_stored(&row.value)
        .map_err(|_| Error::InvalidRow("resource value decode"))?;
      let record: ResourceRecord =
        icode::decode(&stored.payload).map_err(|_| Error::InvalidRow("resource scan decode"))?;
      out.push(record);
    }
    Ok(out)
  }

  /// Returns one trigger error row by id.
  pub async fn get_trigger_error(
    &self,
    tenant_id: TenantId,
    error_id: u64,
  ) -> Result<Option<TriggerErrorRecord>> {
    let Some(raw) = self
      .errors
      .get(&self.store, tenant_id, &trigger_error_pk(error_id))
      .await?
    else {
      return Ok(None);
    };
    Ok(Some(
      icode::decode(&raw).map_err(|_| Error::InvalidRow("trigger error decode"))?,
    ))
  }

  /// Reads one resource row by its unique name index.
  pub async fn resource_by_name(
    &self,
    tenant_id: TenantId,
    namespace: &str,
    engine_id: u16,
    name: &str,
  ) -> Result<Option<ResourceRecord>> {
    let value = resource_name_value(namespace, engine_id, name);
    let Some((_, payload)) = self
      .resources
      .get_by_index(&self.store, tenant_id, 1, &value)
      .await?
    else {
      return Ok(None);
    };
    Ok(Some(
      icode::decode(&payload).map_err(|_| Error::InvalidRow("resource decode"))?,
    ))
  }

  /// Returns one principal row by its unique name index.
  pub async fn principal_by_name(
    &self,
    tenant_id: TenantId,
    name: &str,
  ) -> Result<Option<PrincipalRecord>> {
    let value = principal_name_value(name);
    let Some((_, payload)) = self
      .principals
      .get_by_index(&self.store, tenant_id, 1, &value)
      .await?
    else {
      return Ok(None);
    };
    Ok(Some(
      icode::decode(&payload).map_err(|_| Error::InvalidRow("principal decode"))?,
    ))
  }

  /// Disables one principal while protecting the last enabled root administrator.
  pub async fn disable_principal(
    &self,
    caller: &AuthSession,
    principal_id: u64,
  ) -> Result<PrincipalRecord> {
    let tenant_id = caller.tenant_id;
    let Some(mut record) = self.get_principal(tenant_id, principal_id).await? else {
      return Err(Error::NotFound);
    };
    if record.tenant_id == TenantId::ROOT.get()
      && record.enabled
      && record.cap_mask & CAP_TENANT_ADMIN != 0
    {
      let mut req = SysScanReq::new(SysTableId::PRINCIPAL, TenantId::ROOT);
      req.limit = 100_000;
      let mut cursor = self.principals.scan(self.store.clone(), req).await?;
      let mut remaining_admin = 0usize;
      while let Some(row) = cursor.next_row().await? {
        let stored = anydb_sys_table::decode_stored(&row.value)
          .map_err(|_| Error::InvalidRow("principal value decode"))?;
        let other: PrincipalRecord =
          icode::decode(&stored.payload).map_err(|_| Error::InvalidRow("principal scan decode"))?;
        if other.enabled
          && other.principal_id != principal_id
          && other.cap_mask & CAP_TENANT_ADMIN != 0
        {
          remaining_admin += 1;
        }
      }
      if remaining_admin == 0 {
        return Err(Error::PermissionDenied);
      }
    }
    record.enabled = false;
    record.updated_ms = now_ms();
    let payload = icode::encode(&record);
    self
      .principals
      .put(
        &self.store,
        PutReq {
          tenant_id,
          primary_key: principal_pk(principal_id),
          payload,
          index_li: vec![anydb_sys_table::IndexEntry {
            id: 1,
            key: principal_name_value(&record.name),
          }],
          policy: WritePolicy::Upsert,
        },
      )
      .await?;
    Ok(record)
  }

  /// Returns the cached effective gate, populating the slot when absent.
  pub async fn load_gate(&self, tenant_id: TenantId) -> Result<TenantGate> {
    self.ensure_gate_slot(tenant_id).await?;
    Ok(self.cached_gate(tenant_id))
  }

  /// Applies a CDC page to local gate slots with at most one `Cell::set` per tenant.
  pub async fn apply_cdc(&self, event_li: &[CdcEvent]) -> Result<usize> {
    let invalidation_li = project_cdc_batch(event_li, SysTableId::TENANT)?;
    let mut applied = 0usize;
    for invalidation in invalidation_li {
      let CdcInvalidation::GateChanged(tenant_id) = invalidation else {
        continue;
      };
      let existing = self.gate_cache.borrow().get(&tenant_id.get()).cloned();
      if let Some(slot) = existing
        && let Some(meta) = self.load_tenant(tenant_id).await?
      {
        slot.set_local(meta.gate());
        applied += 1;
      }
    }
    Ok(applied)
  }

  pub(crate) async fn put_tenant_meta(
    &self,
    meta: &TenantMeta,
    policy: WritePolicy,
  ) -> Result<u64> {
    let Some(tenant_id) = TenantId::new(meta.tenant_id) else {
      return Err(Error::InvalidRow("zero tenant id"));
    };
    let payload = icode::encode(meta);
    self
      .tenants
      .put(
        &self.store,
        PutReq {
          tenant_id,
          primary_key: tenant_pk(tenant_id),
          payload,
          index_li: Vec::new(),
          policy,
        },
      )
      .await
      .map_err(Into::into)
  }

  pub(crate) async fn delete_tenant_meta(&self, tenant_id: TenantId) -> Result<bool> {
    Ok(
      self
        .tenants
        .delete(&self.store, tenant_id, &tenant_pk(tenant_id))
        .await?,
    )
  }

  pub(crate) async fn finalize_tenant(&self, target: TenantId) -> Result<()> {
    let meta = self.load_tenant(target).await?.ok_or(Error::NotFound)?;
    if let Some(parent) = TenantId::new(meta.parent_id) {
      let _ = self
        .tenants
        .delete(&self.store, parent, &child_entry_pk(&meta.name))
        .await;
    }
    if let Some(slug) = &meta.route_slug {
      let key = route_slug_key(slug);
      let _ = self
        .store
        .write_batch(
          &[anydb_spi_kv::WriteItem {
            key,
            op: anydb_spi_kv::WriteOp::Delete,
            cond: anydb_spi_kv::WriteCond::None,
          }],
          None,
        )
        .await;
    }
    self.cleanup_tenant_rows(target).await?;
    self.delete_tenant_meta(target).await?;
    self.meta_cache.borrow_mut().remove(&target.get());
    self.gate_cache.borrow_mut().remove(&target.get());
    Ok(())
  }

  async fn cleanup_tenant_rows(&self, tenant_id: TenantId) -> Result<()> {
    for (table, kind) in [
      (&self.resources, 0u8),
      (&self.principals, 1),
      (&self.credentials, 2),
      (&self.grants, 3),
      (&self.rules, 4),
      (&self.errors, 5),
      (&self.outbox, 6),
    ] {
      let table_id = match kind {
        0 => SysTableId::RESOURCE,
        1 => SysTableId::PRINCIPAL,
        2 => SysTableId::CREDENTIAL,
        3 => SysTableId::GRANT,
        4 => SysTableId::TRIGGER_RULE,
        5 => SysTableId::TRIGGER_ERROR,
        _ => OUTBOX_TABLE,
      };
      let mut req = SysScanReq::new(table_id, tenant_id);
      req.limit = 100_000;
      let mut cursor = table.scan(self.store.clone(), req).await?;
      let mut pk_li = Vec::new();
      while let Some(row) = cursor.next_row().await? {
        let prefix_len = tenant_main_prefix(tenant_id, table_id).len();
        if let Some(pk) = row.key.get(prefix_len..) {
          pk_li.push(pk.to_vec());
        }
      }
      for pk in pk_li {
        let _ = table.delete(&self.store, tenant_id, &pk).await;
      }
    }
    Ok(())
  }

  async fn set_alloc(&self, category: &[u8], value: u64) -> Result<()> {
    let key = alloc_key(category);
    let mut txn = self.store.begin(None).await?;
    txn
      .lock_keys(
        &[key.as_slice()],
        LockMode::Exclusive,
        LockWaitPolicy::Block,
        None,
      )
      .await?;
    txn.put(key, value.to_be_bytes().to_vec())?;
    txn.commit(None).await?;
    Ok(())
  }

  async fn put_global_if_absent(&self, key: &[u8], value: Vec<u8>) -> Result<()> {
    self
      .store
      .write_batch(
        &[anydb_spi_kv::WriteItem {
          key: key.to_vec(),
          op: anydb_spi_kv::WriteOp::Put(value),
          cond: anydb_spi_kv::WriteCond::IfAbsent,
        }],
        None,
      )
      .await
      .map_err(Error::from)?;
    Ok(())
  }

  pub(crate) async fn ensure_gate_slot(&self, tenant_id: TenantId) -> Result<Rc<GateSlot>> {
    let existing = self.gate_cache.borrow().get(&tenant_id.get()).cloned();
    if let Some(slot) = existing {
      if let Some(meta) = self.load_tenant(tenant_id).await? {
        slot.set_local(meta.gate());
      }
      return Ok(slot);
    }
    let mut chain = Vec::new();
    let mut current = Some(tenant_id);
    let mut parent_slot = None;
    while let Some(id) = current {
      let cached = self.gate_cache.borrow().get(&id.get()).cloned();
      if let Some(slot) = cached {
        if let Some(meta) = self.load_tenant(id).await? {
          slot.set_local(meta.gate());
        }
        parent_slot = Some(slot);
        break;
      }
      let meta = self.load_tenant(id).await?.ok_or(Error::NotFound)?;
      current = TenantId::new(meta.parent_id);
      chain.push((id, meta));
    }
    let mut result = None;
    for (id, meta) in chain.into_iter().rev() {
      let slot = Rc::new(GateSlot::new(meta.gate(), parent_slot));
      self.gate_cache.borrow_mut().insert(id.get(), slot.clone());
      result = Some(slot.clone());
      parent_slot = Some(slot);
    }
    result.ok_or(Error::NotFound)
  }

  /// Loads one tenant metadata into cache synchronously for event/table paths.
  pub fn cached_tenant(&self, tenant_id: TenantId) -> Option<TenantMeta> {
    self.meta_cache.borrow().get(&tenant_id.get()).cloned()
  }

  pub(crate) fn tenant_ancestor_li(&self, tenant_id: TenantId) -> Vec<TenantId> {
    if let Some(meta) = self.cached_tenant(tenant_id) {
      return meta
        .ancestor_li
        .iter()
        .filter_map(|raw| TenantId::new(*raw))
        .collect();
    }
    vec![tenant_id]
  }
}

fn parse_be_u64(raw: &[u8]) -> Result<u64> {
  let bytes: [u8; 8] = raw
    .try_into()
    .map_err(|_| Error::InvalidRow("allocator value length"))?;
  Ok(u64::from_be_bytes(bytes))
}
