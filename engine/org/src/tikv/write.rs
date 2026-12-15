//! Org deletion and incremental ACL row writes.
//!
//! Deletion collects every child row of one org and removes them in one
//! transaction, so a concurrent reader never observes a half-deleted org.
//! ACL writes touch only the row they own, and the commit timestamp they return
//! is what the CDC stream publishes to invalidate cached snapshots.

use anydb_base::{EngineKind, OrgId, RoleId, TimeoutBudget, Tso};
use anydb_kv::{KvClient, MutationEntry};

use super::TiKvOrgStore;
use crate::{
  error::Result,
  key::{
    acl_doc_key, acl_doc_org_prefix, acl_doc_prefix, acl_key, acl_prefix, conn_lease_org_prefix,
    engine_alloc_prefix, org_key, org_name_key, org_role_prefix, platform_binding_prefix,
  },
  model::{AclDoc, AclDocKind, AclRecord, OrgMetaRow},
};

impl<B: KvClient + Clone + 'static> TiKvOrgStore<B> {
  /// Deletes every row of one org in a single transaction.
  pub async fn delete_org(&self, org_id: OrgId, budget: TimeoutBudget) -> Result<()> {
    let read_ts = self.backend.tso().await?;
    let Some(main_raw) = self.get_one(&org_key(org_id), read_ts, budget).await? else {
      return Ok(());
    };
    let meta_row = OrgMetaRow::decode(&main_raw)?;
    let mut key_li = vec![org_key(org_id), org_name_key(meta_row.meta.name.as_str())];
    for begin in [
      engine_alloc_prefix(org_id),
      org_role_prefix(org_id),
      acl_prefix(org_id),
      platform_binding_prefix(org_id),
      acl_doc_org_prefix(org_id),
      conn_lease_org_prefix(org_id),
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
  /// the stale org snapshot and reloads the new ACL without an explicit
  /// invalidation RPC.
  pub async fn upsert_acl(&self, record: &AclRecord, budget: TimeoutBudget) -> Result<Tso> {
    let key = acl_key(
      record.org_id,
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
    org_id: OrgId,
    engine: EngineKind,
    role_id: RoleId,
    pattern: &str,
    budget: TimeoutBudget,
  ) -> Result<Tso> {
    let key = acl_key(org_id, engine, role_id, pattern);
    let start_ts = self.backend.tso().await?;
    let mutation_li = vec![MutationEntry::delete(&key)];
    Ok(Tso::new(
      self.mutate(start_ts, mutation_li, &key, budget).await?,
    ))
  }

  /// Upserts one generic ACL document and returns its commit timestamp.
  pub async fn upsert_acl_doc(&self, doc: &AclDoc, budget: TimeoutBudget) -> Result<Tso> {
    let key = acl_doc_key(doc.org_id, doc.engine, doc.kind.as_u8(), doc.name.as_str());
    let start_ts = self.backend.tso().await?;
    let mutation_li = vec![MutationEntry::put(&key, &doc.encode()?)];
    Ok(Tso::new(
      self.mutate(start_ts, mutation_li, &key, budget).await?,
    ))
  }

  /// Deletes one generic ACL document and returns its commit timestamp.
  pub async fn delete_acl_doc(
    &self,
    org_id: OrgId,
    engine: EngineKind,
    kind: AclDocKind,
    name: &str,
    budget: TimeoutBudget,
  ) -> Result<Tso> {
    let key = acl_doc_key(org_id, engine, kind.as_u8(), name);
    let start_ts = self.backend.tso().await?;
    let mutation_li = vec![MutationEntry::delete(&key)];
    Ok(Tso::new(
      self.mutate(start_ts, mutation_li, &key, budget).await?,
    ))
  }

  /// Lists every generic ACL document of one engine inside an org.
  pub async fn acl_doc_li(
    &self,
    org_id: OrgId,
    engine: EngineKind,
    budget: TimeoutBudget,
  ) -> Result<Vec<AclDoc>> {
    let read_ts = self.backend.tso().await?;
    let pair_li = self
      .scan_all(acl_doc_prefix(org_id, engine), read_ts, budget)
      .await?;
    let mut doc_li = Vec::with_capacity(pair_li.len());
    for (_, raw) in pair_li {
      doc_li.push(AclDoc::decode(&raw)?);
    }
    Ok(doc_li)
  }
}
