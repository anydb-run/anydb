//! Tenant deletion, cascade retirement queue and per-tenant row cleanup.

use anydb_spi_kv::{KvStore, WriteCond, WriteItem, WriteOp};
use anydb_spi_tenant::{SysScanReq, sys_table_id};
use anydb_spi_type::TenantId;
use anydb_sys_table::{PutReq, WritePolicy, prefix_upper, tenant_main_prefix, tenant_row_key};

use crate::{
  error::{Error, Result},
  key::{
    OUTBOX_TABLE, child_entry_pk, decode_retire_pk, outbox_prefix, retire_task_pk,
    retire_task_prefix, route_slug_key,
  },
  model::RetireTask,
  plane::{TenantPlane, now_ms},
};

impl<S: KvStore + Clone> TenantPlane<S> {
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
    let start = tenant_row_key(TenantId::ROOT, sys_table_id::TENANT, &prefix);
    let end = prefix_upper(&start).ok_or(Error::InvalidRow("unbounded retire prefix"))?;
    let mut req = SysScanReq::new(sys_table_id::TENANT, TenantId::ROOT);
    req.start = Some(start);
    req.end = Some(end);
    req.limit = 100_000;
    let mut cursor = self.tenants.scan(self.store.clone(), req).await?;
    let mut task_li = Vec::new();
    while let Some(row) = cursor.next_row().await? {
      let prefix_len = tenant_main_prefix(TenantId::ROOT, sys_table_id::TENANT).len();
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
      if self.load_tenant(*target).await?.is_none() {
        self
          .tenants
          .delete(&self.store, TenantId::ROOT, &retire_task_pk(*target))
          .await?;
        return Ok(true);
      }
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
          &[WriteItem {
            key,
            op: WriteOp::Delete,
            cond: WriteCond::None,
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
        0 => sys_table_id::RESOURCE,
        1 => sys_table_id::PRINCIPAL,
        2 => sys_table_id::CREDENTIAL,
        3 => sys_table_id::GRANT,
        4 => sys_table_id::TRIGGER_RULE,
        5 => sys_table_id::TRIGGER_ERROR,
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
    let start = outbox_prefix(tenant_id);
    let end = prefix_upper(&start).ok_or(Error::InvalidRow("unbounded outbox prefix"))?;
    let _ = self.store.delete_range(&start, &end, None).await?;
    Ok(())
  }
}
