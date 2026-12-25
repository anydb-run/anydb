//! Atomic 5-item root tenant bootstrap and emergency root credential reset.

use anydb_rel_sys::{
  CredentialRow, GlobalAllocRow, GlobalAllocRowKey, GlobalRouteRow, GrantRow, PrincipalPgRow,
  PrincipalRow, PrincipalRowKey, TenantRow,
};
use anydb_spi_kv::KvStore;
use anydb_spi_rel::{RelRow, RelStaticTable, RelTxn};
use anydb_spi_type::{EngineId, EngineMask, TenantId};

use crate::{
  error::{Error, Result},
  key::{
    ALLOC_BOOTSTRAP_COMPLETED, ALLOC_CREDENTIAL, ALLOC_ERROR, ALLOC_EVENT, ALLOC_PRINCIPAL,
    ALLOC_RESOURCE, ALLOC_RETIRE_TASK, ALLOC_RULE, ALLOC_TENANT, ROUTE_KIND_TENANT_SLUG,
    insert_only,
  },
  model::TenantMeta,
  plane::{RuleCacheEntry, TenantPlane, now_ms, slug_route_key},
};

impl<S: KvStore + Clone> TenantPlane<S> {
  /// Checks whether the atomic 5-item root bootstrap transaction completed.
  pub async fn is_bootstrap_completed(&self) -> Result<bool> {
    let txn = self
      .begin_rel(TenantId::ROOT, GlobalAllocRow::TABLE)
      .await?;
    let marker = GlobalAllocRow::get(
      &txn,
      &GlobalAllocRowKey {
        category: ALLOC_BOOTSTRAP_COMPLETED,
      },
    )
    .await?;
    txn.rollback().await?;
    Ok(marker.is_some_and(|row| row.next_id > 0))
  }

  /// Executes the atomic 5-item `CreateOnly` bootstrap transaction:
  /// 1. `global_alloc` seeds
  /// 2. Root `tenant` row (id 1) + route slug
  /// 3. Root admin `principal` (id 1) + `principal_pg` + tenant-admin `grant`
  /// 4. Root admin `credential` (id 1)
  /// 5. `bootstrap_completed` marker (`global_alloc` category 255)
  ///
  /// Fails with [`Error::Conflict`] if any item already exists.
  pub async fn bootstrap_root_atomic(
    &self,
    admin_name: &str,
    cred_kind: u8,
    verifier: &[u8],
    engine_mask: EngineMask,
  ) -> Result<TenantMeta> {
    let ts = now_ms();
    let mut txn = self.begin_rel(TenantId::ROOT, TenantRow::TABLE).await?;

    let seeds = [
      (ALLOC_TENANT, 2),
      (ALLOC_PRINCIPAL, 2),
      (ALLOC_CREDENTIAL, 2),
      (ALLOC_RESOURCE, 1),
      (ALLOC_RULE, 1),
      (ALLOC_ERROR, 1),
      (ALLOC_EVENT, 1),
      (ALLOC_RETIRE_TASK, 1),
    ];
    for (category, next_id) in seeds {
      insert_only(&mut txn, &GlobalAllocRow { category, next_id }).await?;
    }

    let root_meta = TenantMeta {
      tenant_id: TenantId::ROOT.get(),
      parent_id: TenantId::ROOT.get(),
      ancestor_li: vec![TenantId::ROOT.get()],
      name: String::from("root"),
      route_slug: Some(String::from("root")),
      suspended: false,
      require_tls: false,
      quota_exceeded: false,
      engine_mask: engine_mask.raw(),
      timeout_ceiling: 60_000,
      child_limit: 0,
      resource_limit: 0,
      epoch: 1,
      has_local_rule_mask: 0,
      has_subtree_sys_rule: false,
      created_ms: ts,
      updated_ms: ts,
    };
    insert_only(&mut txn, &root_meta.to_row()).await?;
    insert_only(
      &mut txn,
      &GlobalRouteRow {
        route_key: slug_route_key("root"),
        tenant_id: TenantId::ROOT.get(),
        engine_id: 0,
        resource_id: 0,
        kind: ROUTE_KIND_TENANT_SLUG,
      },
    )
    .await?;

    let admin_principal = PrincipalRow {
      principal_id: 1,
      tenant_id: TenantId::ROOT.get(),
      name: admin_name.to_owned(),
      kind: 1,
      disabled: false,
      frozen: false,
      created_ms: ts,
      updated_ms: ts,
    };
    insert_only(&mut txn, &admin_principal).await?;
    insert_only(
      &mut txn,
      &PrincipalPgRow {
        principal_id: 1,
        tenant_id: TenantId::ROOT.get(),
        pg_oid: 10,
        can_login: true,
        superuser: true,
        can_create_db: true,
        can_create_role: true,
        bypass_rls: true,
        can_replicate: true,
        conn_limit: -1,
        valid_until_us: None,
      },
    )
    .await?;
    insert_only(
      &mut txn,
      &GrantRow {
        tenant_id: TenantId::ROOT.get(),
        resource_id: 0,
        principal_id: 1,
        cap_mask: u64::MAX,
        grantor_id: 1,
        created_ms: ts,
        expires_ms: None,
      },
    )
    .await?;

    insert_only(
      &mut txn,
      &CredentialRow {
        credential_id: 1,
        tenant_id: TenantId::ROOT.get(),
        principal_id: 1,
        engine_id: EngineId::PG.get(),
        kind: cred_kind,
        cred_key: admin_name.to_owned(),
        verifier: verifier.to_vec(),
        created_ms: ts,
        expires_ms: None,
        last_used_ms: None,
        disabled: false,
      },
    )
    .await?;

    insert_only(
      &mut txn,
      &GlobalAllocRow {
        category: ALLOC_BOOTSTRAP_COMPLETED,
        next_id: 1,
      },
    )
    .await?;

    txn.commit().await?;
    let _ = self
      .meta_cache
      .borrow_mut()
      .insert(TenantId::ROOT.get(), root_meta.clone());
    if !self.rule_cache.borrow().contains_key(TenantId::ROOT.get()) {
      let _ = self.rule_cache.borrow_mut().insert(
        TenantId::ROOT.get(),
        RuleCacheEntry {
          epoch: Some(root_meta.epoch),
          rules: Vec::new(),
        },
      );
    }
    self.ensure_gate_slot(TenantId::ROOT).await?;
    Ok(root_meta)
  }

  /// Idempotently bootstraps root tenant `1` and global allocators.
  pub async fn bootstrap_root(&self, engine_mask: EngineMask) -> Result<TenantMeta> {
    if self.is_bootstrap_completed().await? {
      let existing = self
        .load_tenant(TenantId::ROOT)
        .await?
        .ok_or(Error::NotFound)?;
      self.prepare_tenant(TenantId::ROOT).await?;
      return Ok(existing);
    }
    match self
      .bootstrap_root_atomic("root", 1, b"", engine_mask)
      .await
    {
      Ok(meta) => Ok(meta),
      Err(Error::Conflict) if self.is_bootstrap_completed().await? => {
        let existing = self
          .load_tenant(TenantId::ROOT)
          .await?
          .ok_or(Error::NotFound)?;
        self.prepare_tenant(TenantId::ROOT).await?;
        Ok(existing)
      }
      Err(err) => Err(err),
    }
  }

  /// Resets or installs the root admin credential and lifts any disabled/frozen flags.
  pub async fn reset_root_credential(
    &self,
    engine_id: EngineId,
    cred_kind: u8,
    verifier: &[u8],
  ) -> Result<()> {
    if !self.is_bootstrap_completed().await? {
      return Err(Error::NotFound);
    }
    let ts = now_ms();
    let mut txn = self.begin_rel(TenantId::ROOT, PrincipalRow::TABLE).await?;
    let mut admin = PrincipalRow::get(
      &txn,
      &PrincipalRowKey {
        tenant_id: TenantId::ROOT.get(),
        principal_id: 1,
      },
    )
    .await?
    .ok_or(Error::NotFound)?;
    admin.disabled = false;
    admin.frozen = false;
    admin.updated_ms = ts;
    PrincipalRow::put(&mut txn, &admin).await?;

    let cred = CredentialRow {
      credential_id: 1,
      tenant_id: TenantId::ROOT.get(),
      principal_id: 1,
      engine_id: engine_id.get(),
      kind: cred_kind,
      cred_key: admin.name,
      verifier: verifier.to_vec(),
      created_ms: ts,
      expires_ms: None,
      last_used_ms: None,
      disabled: false,
    };
    CredentialRow::put(&mut txn, &cred).await?;
    txn.commit().await?;
    Ok(())
  }
}
