//! Index-targeted single-role and name-lookup helpers for `_sys` authentication.

use anydb_base::{OrgId, RoleId, TimeoutBudget, TimeoutCeiling, Tso};
use anydb_rel_sys::{
  CredentialRow, CredentialRowKey, PrincipalMemberRow, PrincipalMemberRowKey, PrincipalPgRow,
  PrincipalPgRowKey, PrincipalRow, PrincipalRowKey, TenantRow, TenantRowKey,
};
use anydb_spi_kv::KvStore;
use anydb_spi_rel::{RelIndex, RelKey, RelRow, RelStaticTable, RelTxn, ShardKey};
use anydb_spi_tenant::TenantPlaneSpi;
use anydb_spi_type::{
  DatabaseId as AnydbSpiTypeDatabaseId, Datum, EngineId, IndexId, SchemaId, TenantId,
};
use ihash::{HashMap, HashSet};

use super::{
  cache::{scan_tenant_table, tenant_meta_from_row},
  snapshot::{OrgSnapshot, PgRoleMember, PgRoleRecord, RoleGrantSet},
};
use crate::{
  Error as RuntimeError, Result as RuntimeResult,
  engine::{EngineCtx, org_role::role_grant_li},
};

impl<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static> EngineCtx<B, P> {
  /// Resolves one principal identifier by login name without scanning unrelated roles.
  pub(crate) async fn resolve_role_id_by_name(
    &self,
    org_id: OrgId,
    name: &str,
    _budget: TimeoutBudget,
  ) -> RuntimeResult<Option<RoleId>> {
    {
      let cache = self.inval.org_cache.borrow();
      if let Some(role_id) = cache.get_role_id_by_name(org_id, name) {
        return Ok(Some(role_id));
      }
      if let Some(snap) = cache.peek_sys(org_id)
        && let Some(role) = snap
          .role_li
          .iter()
          .find(|r| r.org_id == org_id && r.name.eq_ignore_ascii_case(name))
      {
        return Ok(Some(role.role_id));
      }
    }
    let Some(tenant_id) = TenantId::new(org_id.get()) else {
      return Ok(None);
    };
    let _interest = self.begin_org_load(org_id).await?;
    let observed = self.inval.org_cache.borrow().observe_sys(org_id);
    let rel = self.rel_catalog();
    let txn = rel
      .begin(
        tenant_id,
        AnydbSpiTypeDatabaseId::new(0),
        SchemaId::new(0),
        PrincipalRow::TABLE,
      )
      .await
      .map_err(|err| RuntimeError::Config(Box::new(err.to_string())))?;
    let shard = ShardKey::from_u64(tenant_id.get());
    let handle_li = match txn
      .lookup(
        PrincipalRow::TABLE,
        &shard,
        IndexId::new(1),
        &[Datum::Uint8(tenant_id.get()), Datum::Text(name)],
      )
      .await
    {
      Ok(li) => li,
      Err(err) => {
        let _ = txn.rollback().await;
        return Err(RuntimeError::Config(Box::new(err.to_string())));
      }
    };
    if let Some(handle) = handle_li.into_iter().next() {
      let _ = txn.rollback().await;
      let pk = PrincipalRowKey::decode(handle.as_slice())
        .map_err(|err| RuntimeError::Config(Box::new(err.to_string())))?;
      let role_id = RoleId::new(pk.principal_id);
      self
        .inval
        .org_cache
        .borrow_mut()
        .insert_role_id_if_fresh(org_id, name, role_id, observed);
      return Ok(Some(role_id));
    }
    // Fallback for case-folded lookup when stored casing differs from login input.
    let principal_li = scan_tenant_table::<PrincipalRow, _>(&txn, tenant_id).await?;
    let _ = txn.rollback().await;
    let role_id_opt = principal_li
      .into_iter()
      .find(|p| p.name.eq_ignore_ascii_case(name))
      .map(|p| RoleId::new(p.principal_id));
    if let Some(role_id) = role_id_opt {
      self
        .inval
        .org_cache
        .borrow_mut()
        .insert_role_id_if_fresh(org_id, name, role_id, observed);
    }
    Ok(role_id_opt)
  }

  /// Loads only the rows needed to authorize one PG role and its transitive closure.
  pub(super) async fn load_pg_role_snapshot_once(
    &self,
    org_id: OrgId,
    role_id: RoleId,
    _budget: TimeoutBudget,
  ) -> RuntimeResult<Option<OrgSnapshot>> {
    let Some(tenant_id) = TenantId::new(org_id.get()) else {
      return Ok(None);
    };
    let observed_frozen_gen = self.inval.org_cache.borrow().frozen_gen();
    let plane = self.tenant_plane();
    let rel = self.rel_catalog();
    let txn = rel
      .begin(
        tenant_id,
        AnydbSpiTypeDatabaseId::new(0),
        SchemaId::new(0),
        PrincipalRow::TABLE,
      )
      .await
      .map_err(|err| RuntimeError::Config(Box::new(err.to_string())))?;
    let read_tso = anydb_cdc::hlc_to_tso(txn.start_ts().get()).unwrap_or(Tso::ZERO);
    let dirty = self.inval.org_cache.borrow().is_tenant_meta_dirty(org_id);
    let org_meta = if !dirty && let Some(cached) = plane.cached_tenant(tenant_id) {
      Some(cached)
    } else {
      let loaded = TenantRow::get(
        &txn,
        &TenantRowKey {
          tenant_id: tenant_id.get(),
        },
      )
      .await
      .map_err(|err| RuntimeError::Config(Box::new(err.to_string())))?
      .map(tenant_meta_from_row);
      self
        .inval
        .org_cache
        .borrow_mut()
        .mark_tenant_meta_clean(org_id);
      loaded
    };
    let Some(login_principal) = PrincipalRow::get(
      &txn,
      &PrincipalRowKey {
        tenant_id: tenant_id.get(),
        principal_id: role_id.get(),
      },
    )
    .await
    .map_err(|err| RuntimeError::Config(Box::new(err.to_string())))?
    else {
      let _ = txn.rollback().await;
      return Ok(None);
    };
    {
      let cache = self.inval.org_cache.borrow();
      let cur_gen = cache.frozen_gen();
      let _ = cache.insert_frozen_if_fresh(
        org_id,
        &login_principal.name,
        login_principal.frozen || login_principal.disabled,
        observed_frozen_gen,
        cur_gen,
      );
    }
    let Some(login_pg) = PrincipalPgRow::get(
      &txn,
      &PrincipalPgRowKey {
        tenant_id: tenant_id.get(),
        principal_id: role_id.get(),
      },
    )
    .await
    .map_err(|err| RuntimeError::Config(Box::new(err.to_string())))?
    else {
      let _ = txn.rollback().await;
      return Ok(None);
    };

    let shard = ShardKey::from_u64(tenant_id.get());

    // Load credentials for `role_id` via `idx_credential_db_user_engine` (index 1).
    let cred_handles = txn
      .lookup(
        CredentialRow::TABLE,
        &shard,
        IndexId::new(1),
        &[
          Datum::Uint8(tenant_id.get()),
          Datum::Uint8(role_id.get()),
          Datum::Uint2(EngineId::PG.get()),
        ],
      )
      .await
      .map_err(|err| RuntimeError::Config(Box::new(err.to_string())))?;
    let mut scram_verifier = None;
    for handle in cred_handles {
      let mut ckey = CredentialRowKey::decode(handle.as_slice())
        .map_err(|err| RuntimeError::Config(Box::new(err.to_string())))?;
      ckey.tenant_id = tenant_id.get();
      if let Some(cred) = CredentialRow::get(&txn, &ckey)
        .await
        .map_err(|err| RuntimeError::Config(Box::new(err.to_string())))?
        && cred.engine_id == EngineId::PG.get()
        && !cred.disabled
        && !cred.verifier.is_empty()
      {
        scram_verifier = Some(cred.verifier);
        break;
      }
    }

    // BFS transitive reverse membership closure via `idx_db_user_member_by_member` (index 1).
    let mut visited = HashSet::default();
    let mut queue = vec![role_id];
    visited.insert(role_id);
    let mut role_member_li = Vec::new();
    while let Some(member_id) = queue.pop() {
      let member_handles = txn
        .lookup(
          PrincipalMemberRow::TABLE,
          &shard,
          IndexId::new(1),
          &[Datum::Uint8(tenant_id.get()), Datum::Uint8(member_id.get())],
        )
        .await
        .map_err(|err| RuntimeError::Config(Box::new(err.to_string())))?;
      for handle in member_handles {
        let mut mkey = PrincipalMemberRowKey::decode(handle.as_slice())
          .map_err(|err| RuntimeError::Config(Box::new(err.to_string())))?;
        mkey.tenant_id = tenant_id.get();
        let granted_id = RoleId::new(mkey.role_id);
        let Some(edge) = PrincipalMemberRow::get(&txn, &mkey)
          .await
          .map_err(|err| RuntimeError::Config(Box::new(err.to_string())))?
        else {
          continue;
        };
        role_member_li.push(PgRoleMember::from(edge));
        if visited.insert(granted_id) {
          queue.push(granted_id);
        }
      }
    }

    let mut ordered_id_li: Vec<RoleId> = visited.iter().copied().collect();
    ordered_id_li.sort_unstable();
    let mut principal_map = HashMap::default();
    principal_map.insert(role_id, (login_principal, login_pg));
    for extra_id in ordered_id_li.iter().copied() {
      if extra_id == role_id {
        continue;
      }
      if let Some(p) = PrincipalRow::get(
        &txn,
        &PrincipalRowKey {
          tenant_id: tenant_id.get(),
          principal_id: extra_id.get(),
        },
      )
      .await
      .map_err(|err| RuntimeError::Config(Box::new(err.to_string())))?
        && let Some(pg) = PrincipalPgRow::get(
          &txn,
          &PrincipalPgRowKey {
            tenant_id: tenant_id.get(),
            principal_id: extra_id.get(),
          },
        )
        .await
        .map_err(|err| RuntimeError::Config(Box::new(err.to_string())))?
      {
        principal_map.insert(extra_id, (p, pg));
      }
    }

    // The user prefix of idx_grant_user_scope covers all grants in this role closure.
    let mut grants = RoleGrantSet::default();
    for pid in &ordered_id_li {
      for grant in role_grant_li(&txn, tenant_id.get(), pid.get()).await? {
        grants.push(grant);
      }
    }
    let _ = txn.rollback().await;

    let tenant_timeout = org_meta
      .as_ref()
      .map(|meta| {
        let mut ceiling = TimeoutCeiling::default();
        if meta.timeout_ceiling != 0 {
          ceiling.statement_ms = meta.timeout_ceiling;
        }
        ceiling
      })
      .unwrap_or_default();

    let mut role_li = Vec::with_capacity(principal_map.len());
    for pid in ordered_id_li {
      let Some((principal, pg)) = principal_map.remove(&pid) else {
        continue;
      };
      let (cap_mask, allowed_db_id) = grants.role(principal.principal_id, pg.superuser);
      role_li.push(PgRoleRecord {
        role_id: RoleId::new(principal.principal_id),
        org_id,
        pg_oid: pg.pg_oid,
        name: principal.name,
        superuser: pg.superuser,
        inherit: pg.inherit,
        cap_mask,
        allowed_db_id,
        can_login: pg.can_login,
        can_create_db: pg.can_create_db,
        can_create_role: pg.can_create_role,
        bypass_rls: pg.bypass_rls,
        can_replicate: pg.can_replicate,
        conn_limit: pg.conn_limit,
        valid_until_us: pg.valid_until_us,
        timeout_ceiling: tenant_timeout,
        disabled: principal.disabled,
        frozen: principal.frozen,
        scram_verifier: if pid == role_id {
          scram_verifier.take()
        } else {
          None
        },
        created_ms: principal.created_ms,
        updated_ms: principal.updated_ms,
      });
    }

    Ok(Some(OrgSnapshot::from_sys(
      org_meta,
      read_tso,
      role_li,
      role_member_li,
      grants.db_li,
    )))
  }
}
