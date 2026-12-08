//! Atomic whole-snapshot replacement and tenant deletion.
//!
//! A snapshot rewrite must remove the rows that the new snapshot no longer
//! contains, including a renamed tenant name index and a renamed or deleted
//! role name index. Everything is read at one `start_ts` and committed in one
//! transaction, so a concurrent reader never observes a half-replaced tenant.
//! Every newly added unique name index row carries `Assertion::NotExist`, which
//! turns a concurrent claim on the same routing or role name into a conflict.

use anydb_base::{EngineKind, RoleId, TenantId, TimeoutBudget, Tso};
use anydb_kv::{KvClient, MutationEntry};
use anydb_kv_proto::kvrpcpb::Assertion;
use ihash::HashSet;

use super::{TiKvTenantStore, prefix_range};
use crate::{
  error::{Error, Result},
  key::{
    TenantRowKind, acl_doc_key, acl_doc_prefix, acl_doc_tenant_prefix, acl_key, acl_prefix,
    conn_lease_tenant_prefix, engine_alloc_prefix, platform_binding_prefix, row_kind, tenant_key,
    tenant_name_key, tenant_role_prefix,
  },
  model::{AclDoc, AclDocKind, AclRecord, TenantMetaRow, TenantSnapshot},
};

impl<B: KvClient + Clone + 'static> TiKvTenantStore<B> {
  /// Replaces every row of one snapshot in a single transaction.
  ///
  /// The old rows of the same tenant are read at the commit's `start_ts`; rows
  /// that the new snapshot no longer owns are deleted in the same mutation
  /// list, so a rename never leaves a stale name index behind.
  pub async fn put_snapshot(
    &self,
    snapshot: &TenantSnapshot,
    budget: TimeoutBudget,
  ) -> Result<Tso> {
    let tenant_id = snapshot.meta.tenant_id;
    let row_li = snapshot.encode_row_li()?;
    let Some(primary) = row_li.first().map(|(key, _)| key.clone()) else {
      return Err(Error::CorruptKey);
    };
    let start_ts = self.backend.tso().await?;
    let old_key_li = self.old_key_li(tenant_id, start_ts, budget).await?;
    let old_key_set: HashSet<&[u8]> = old_key_li.iter().map(Vec::as_slice).collect();
    let new_key_set: HashSet<&[u8]> = row_li.iter().map(|(key, _)| key.as_slice()).collect();
    let mut mutation_li = Vec::with_capacity(row_li.len() + old_key_li.len());
    for key in &old_key_li {
      if !new_key_set.contains(key.as_slice()) {
        mutation_li.push(MutationEntry::delete(key));
      }
    }
    for (key, value) in &row_li {
      let mut entry = MutationEntry::put(key, value);
      if !old_key_set.contains(key.as_slice()) && is_unique_name_key(key) {
        entry = entry.with_assertion(Assertion::NotExist);
      }
      mutation_li.push(entry);
    }
    let commit_ts = self.mutate(start_ts, mutation_li, &primary, budget).await?;
    Ok(Tso::new(commit_ts))
  }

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
    for (begin, end) in [
      prefix_range(engine_alloc_prefix(tenant_id)),
      prefix_range(tenant_role_prefix(tenant_id)),
      prefix_range(acl_prefix(tenant_id)),
      prefix_range(platform_binding_prefix(tenant_id)),
      prefix_range(acl_doc_tenant_prefix(tenant_id)),
      prefix_range(conn_lease_tenant_prefix(tenant_id)),
    ] {
      let pair_li = self.scan_all(begin, end, read_ts, budget).await?;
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
    let (begin, end) = prefix_range(acl_doc_prefix(tenant_id, engine));
    let pair_li = self.scan_all(begin, end, read_ts, budget).await?;
    let mut doc_li = Vec::with_capacity(pair_li.len());
    for (_, raw) in pair_li {
      doc_li.push(AclDoc::decode(&raw)?);
    }
    Ok(doc_li)
  }

  /// Collects every persisted key that belongs to `tenant_id` at `read_ts`.
  ///
  /// The primary tenant row and its routing-name index are read directly; the
  /// four child tables are scanned, so role-name index rows are included.
  async fn old_key_li(
    &self,
    tenant_id: TenantId,
    read_ts: u64,
    budget: TimeoutBudget,
  ) -> Result<Vec<Vec<u8>>> {
    let mut key_li = Vec::new();
    let main_key = tenant_key(tenant_id);
    if let Some(main_raw) = self.get_one(&main_key, read_ts, budget).await? {
      let meta_row = TenantMetaRow::decode(&main_raw)?;
      key_li.push(main_key);
      key_li.push(tenant_name_key(meta_row.meta.name.as_str()));
    }
    for (begin, end) in [
      prefix_range(engine_alloc_prefix(tenant_id)),
      prefix_range(tenant_role_prefix(tenant_id)),
      prefix_range(acl_prefix(tenant_id)),
      prefix_range(platform_binding_prefix(tenant_id)),
    ] {
      let pair_li = self.scan_all(begin, end, read_ts, budget).await?;
      // Membership edges are child state owned by grant/revoke. A legacy
      // whole-snapshot write must never delete them.
      key_li.extend(
        pair_li
          .into_iter()
          .filter(|(key, _)| !matches!(row_kind(key), Some(TenantRowKind::RoleMember)))
          .map(|(key, _)| key),
      );
    }
    Ok(key_li)
  }
}

/// Whether `key` is a globally or tenant-unique name index row.
fn is_unique_name_key(key: &[u8]) -> bool {
  matches!(
    row_kind(key),
    Some(TenantRowKind::TenantName | TenantRowKind::RoleName)
  )
}
