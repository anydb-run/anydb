//! ACL record and document persistence on KV storage.

use super::*;

impl<B: KvStore, R: OrgMetaRecorder> OrgStore<B, R> {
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
    let raw = record.encode()?;
    self
      .mutate_active_org_row(record.org_id, key, Some(&raw), budget)
      .await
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
    self.mutate_active_org_row(org_id, key, None, budget).await
  }

  /// Upserts one generic ACL document and returns its commit timestamp.
  pub async fn upsert_acl_doc(&self, doc: &AclDoc, budget: TimeoutBudget) -> Result<Tso> {
    let key = acl_doc_key(doc.org_id, doc.engine, doc.kind.as_u8(), doc.name.as_str());
    let raw = doc.encode()?;
    self
      .mutate_active_org_row(doc.org_id, key, Some(&raw), budget)
      .await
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
    self.mutate_active_org_row(org_id, key, None, budget).await
  }

  /// Lists every generic ACL document of one engine inside an org.
  pub async fn acl_doc_li(
    &self,
    org_id: OrgId,
    engine: EngineKind,
    budget: TimeoutBudget,
  ) -> Result<Vec<AclDoc>> {
    let txn = self.begin_txn(budget).await?;
    let pair_li = self
      .scan_all_txn(&txn, acl_doc_prefix(org_id, engine), budget)
      .await;
    let _ = txn.rollback().await;
    let pair_li = pair_li?;
    let mut doc_li = Vec::with_capacity(pair_li.len());
    for (_, raw) in pair_li {
      doc_li.push(AclDoc::decode(&raw)?);
    }
    Ok(doc_li)
  }
}
