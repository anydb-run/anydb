//! Tenant deletion and incremental ACL row writes.
//!
//! Deletion collects every child row of one tenant and removes them in one
//! transaction, so a concurrent reader never observes a half-deleted tenant.
//! ACL writes touch only the row they own, and the commit timestamp they return
//! is what the CDC stream publishes to invalidate cached snapshots.

use anydb_base::{EngineKind, RoleId, TenantId, TimeoutBudget, Tso};
use anydb_kv::{KvClient, MutationEntry};

use super::TiKvTenantStore;
use crate::{
  error::Result,
  key::{
    acl_doc_key, acl_doc_prefix, acl_doc_tenant_prefix, acl_key, acl_prefix,
    conn_lease_tenant_prefix, engine_alloc_prefix, platform_binding_prefix, tenant_key,
    tenant_name_key, tenant_role_prefix,
  },
  model::{AclDoc, AclDocKind, AclRecord, TenantMetaRow},
};

impl<B: KvClient + Clone + 'static> TiKvTenantStore<B> {
  /// Deletes every row of one tenant in a single transaction.
  pub async fn delete_tenant(&self, tenant_id: TenantId, budget: TimeoutBudget) -> Result<()> {
    let read_ts = self.backend.tso().await?;
    let Some(main_raw) = self
      .get_one(&tenant_key(tenant_id), read_ts, budget)
      .await?
    else {
      return Ok(());
    };
    let meta_row = TenantMetaRow::decode(&main_raw)?;
    let mut key_li = vec![
      tenant_key(tenant_id),
      tenant_name_key(meta_row.meta.name.as_str()),
    ];
    for begin in [
      engine_alloc_prefix(tenant_id),
      tenant_role_prefix(tenant_id),
      acl_prefix(tenant_id),
      platform_binding_prefix(tenant_id),
      acl_doc_tenant_prefix(tenant_id),
      conn_lease_tenant_prefix(tenant_id),
    ] {
      let pair_li = self.scan_all(begin, read_ts, budget).await?;
      key_li.extend(pair_li.into_iter().map(|(key, _)| key));
    }
    let primary = key_li[0].clone();
    let mutation_li = key_li
      .iter()
      .map(|key| MutationEntry::delete(key))
      .collect();
    self.mutate(read_ts, mutation_li, &primary, budget).await?;
    Ok(())
  }

  /// Upserts one ACL record into `<prefix>_sys` and returns its commit timestamp.
  ///
  /// The commit timestamp is what the CDC stream publishes, so every peer drops
  /// the stale tenant snapshot and reloads the new ACL without an explicit
  /// invalidation RPC.
  pub async fn upsert_acl(&self, record: &AclRecord, budget: TimeoutBudget) -> Result<Tso> {
    let key = acl_key(
      record.tenant_id,
      record.engine,
      record.role_id,
      record.pattern.as_str(),
    );
    let start_ts = self.backend.tso().await?;
    let mutation_li = vec![MutationEntry::put(&key, &record.encode()?)];
    Ok(Tso::new(
      self.mutate(start_ts, mutation_li, &key, budget).await?,
    ))
  }

  /// Deletes one ACL record and returns its commit timestamp.
  pub async fn delete_acl(
    &self,
    tenant_id: TenantId,
    engine: EngineKind,
    role_id: RoleId,
    pattern: &str,
    budget: TimeoutBudget,
  ) -> Result<Tso> {
    let key = acl_key(tenant_id, engine, role_id, pattern);
    let start_ts = self.backend.tso().await?;
    let mutation_li = vec![MutationEntry::delete(&key)];
    Ok(Tso::new(
      self.mutate(start_ts, mutation_li, &key, budget).await?,
    ))
  }

  /// Upserts one generic ACL document and returns its commit timestamp.
  pub async fn upsert_acl_doc(&self, doc: &AclDoc, budget: TimeoutBudget) -> Result<Tso> {
    let key = acl_doc_key(
      doc.tenant_id,
      doc.engine,
      doc.kind.as_u8(),
      doc.name.as_str(),
    );
    let start_ts = self.backend.tso().await?;
    let mutation_li = vec![MutationEntry::put(&key, &doc.encode()?)];
    Ok(Tso::new(
      self.mutate(start_ts, mutation_li, &key, budget).await?,
    ))
  }

  /// Deletes one generic ACL document and returns its commit timestamp.
  pub async fn delete_acl_doc(
    &self,
    tenant_id: TenantId,
    engine: EngineKind,
    kind: AclDocKind,
    name: &str,
    budget: TimeoutBudget,
  ) -> Result<Tso> {
    let key = acl_doc_key(tenant_id, engine, kind.as_u8(), name);
    let start_ts = self.backend.tso().await?;
    let mutation_li = vec![MutationEntry::delete(&key)];
    Ok(Tso::new(
      self.mutate(start_ts, mutation_li, &key, budget).await?,
    ))
  }

  /// Lists every generic ACL document of one engine inside a tenant.
  pub async fn acl_doc_li(
    &self,
    tenant_id: TenantId,
    engine: EngineKind,
    budget: TimeoutBudget,
  ) -> Result<Vec<AclDoc>> {
    let read_ts = self.backend.tso().await?;
    let pair_li = self
      .scan_all(acl_doc_prefix(tenant_id, engine), read_ts, budget)
      .await?;
    let mut doc_li = Vec::with_capacity(pair_li.len());
    for (_, raw) in pair_li {
      doc_li.push(AclDoc::decode(&raw)?);
    }
    Ok(doc_li)
  }
}
