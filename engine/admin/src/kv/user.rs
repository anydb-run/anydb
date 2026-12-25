//! R03 principal, credential, role-membership, and database admission grant operations.

use anydb_base::{DatabaseId, MetaUsageDelta, OrgId, TimeoutBudget, UserId, now_ms};
use anydb_rel_sys::{
  CREDENTIAL_SCHEMA, CredentialRow, CredentialRowKey, GLOBAL_NAME_SCHEMA, GRANT_SCHEMA,
  GlobalNameRow, GrantRow, GrantRowKey, PRINCIPAL_MEMBER_SCHEMA, PRINCIPAL_PG_SCHEMA,
  PRINCIPAL_SCHEMA, PrincipalMemberRow, PrincipalPgRow, PrincipalPgRowKey, PrincipalRow,
  PrincipalRowKey, RESOURCE_SCHEMA, ResourceRowKey,
};
use anydb_spi_kv::{KeyRange as KvKeyRange, KvStore};
use anydb_spi_rel::{RelKey, RelRow, RelStaticTable, RelTable, RelTxn, ShardKey};
use anydb_spi_type::{Datum, IndexId};
use anydb_store::KvRelTable;
use hlc_clock::HlcTs;
use ihash::HashMap;
use ordkey::next_key;

use super::KvAdminPlane;
use crate::{
  error::{Error, Result},
  key::{
    ALLOC_CREDENTIAL, ALLOC_PRINCIPAL, GLOBAL_NAME_PRINCIPAL_ORG, PRINCIPAL_USER, decode_rel_row,
    rel_row_key, schema_to_table_meta,
  },
  model::{AdminIdentity, DbEngine, DbGrantView, MutationCommit, Page, UserView},
  spi::{UserAdminSpi, UserBindReq, UserRotateReq},
};

const IDX_CRED_PRINCIPAL_ENGINE: IndexId = IndexId::new(1);

impl<B: KvStore + Clone + 'static> KvAdminPlane<B> {
  pub(crate) async fn load_user_views(
    &self,
    org_id: OrgId,
    uid_li: &[u64],
    ts: HlcTs,
    budget: TimeoutBudget,
  ) -> Result<Vec<UserView>> {
    if uid_li.is_empty() {
      return Ok(Vec::new());
    }
    let tenant = self.lookup_tenant_row(org_id.get(), budget).await?;
    let ptbl = KvRelTable::new(schema_to_table_meta(&PRINCIPAL_SCHEMA));
    let pgl = KvRelTable::new(schema_to_table_meta(&PRINCIPAL_PG_SCHEMA));
    let shard = ShardKey::from_u64(org_id.get());

    let mut p_keys = Vec::with_capacity(uid_li.len());
    for &uid in uid_li {
      p_keys.push(
        ptbl
          .row_key(
            &shard,
            &PrincipalRowKey {
              tenant_id: org_id.get(),
              principal_id: uid,
            }
            .to_handle(),
          )
          .map_err(|_| Error::Corrupt)?
          .into_vec(),
      );
    }
    let mut pg_keys = Vec::with_capacity(uid_li.len());
    for &uid in uid_li {
      pg_keys.push(
        pgl
          .row_key(
            &shard,
            &PrincipalPgRowKey {
              tenant_id: org_id.get(),
              principal_id: uid,
            }
            .to_handle(),
          )
          .map_err(|_| Error::Corrupt)?
          .into_vec(),
      );
    }
    let p_vals = self.batch_get_at(p_keys, ts, budget).await?;
    let pg_vals = self.batch_get_at(pg_keys, ts, budget).await?;

    let now_us = i64::try_from(now_ms().saturating_mul(1000)).unwrap_or(i64::MAX);
    let mut out = Vec::with_capacity(uid_li.len());
    for ((uid, p_raw), pg_raw) in uid_li.iter().copied().zip(p_vals).zip(pg_vals) {
      let Some(raw) = p_raw else {
        continue;
      };
      let mut principal: PrincipalRow = decode_rel_row(&raw)?;
      principal.principal_id = uid;
      principal.tenant_id = org_id.get();
      let pg = pg_raw
        .as_deref()
        .map(decode_rel_row::<PrincipalPgRow>)
        .transpose()?;
      out.push(UserView::from_rows(
        &principal,
        pg.as_ref(),
        tenant.as_ref(),
        now_us,
      ));
    }
    Ok(out)
  }
}

impl<B: KvStore + Clone + 'static> UserAdminSpi for KvAdminPlane<B> {
  async fn user_create(
    &self,
    identity: &AdminIdentity,
    org_id: Option<OrgId>,
    name: &str,
    _dedicated_db: Option<DatabaseId>,
    budget: TimeoutBudget,
  ) -> Result<(UserId, MutationCommit)> {
    identity.require_org_admin()?;
    if name.is_empty() {
      return Err(Error::InvalidInput("user name must be non-empty"));
    }
    let target = identity.resolve_org(org_id)?;
    let mut txn = self
      .begin_rel(target.get(), PrincipalRow::TABLE, budget)
      .await?;
    let uid = Self::alloc_id(&mut txn, ALLOC_PRINCIPAL, budget).await?;
    let now = now_ms();

    let principal_row = PrincipalRow {
      principal_id: uid,
      tenant_id: target.get(),
      name: name.to_owned(),
      kind: PRINCIPAL_USER,
      disabled: false,
      frozen: false,
      created_ms: now,
      updated_ms: now,
    };
    let pg_row = PrincipalPgRow {
      principal_id: uid,
      tenant_id: target.get(),
      pg_oid: u32::try_from(uid).unwrap_or(u32::MAX),
      can_login: true,
      superuser: false,
      can_create_db: false,
      can_create_role: false,
      bypass_rls: false,
      can_replicate: false,
      conn_limit: -1,
      valid_until_us: None,
    };
    let g_pri_org = GlobalNameRow {
      kind: GLOBAL_NAME_PRINCIPAL_ORG,
      engine_id: 0,
      name: format!("{uid:020}"),
      tenant_id: target.get(),
      subject_id: uid,
    };
    PrincipalRow::put(&mut txn, &principal_row)
      .await
      .map_err(|err| Self::map_rel_err(err, budget))?;
    PrincipalPgRow::put(&mut txn, &pg_row)
      .await
      .map_err(|err| Self::map_rel_err(err, budget))?;
    GlobalNameRow::put(&mut txn, &g_pri_org)
      .await
      .map_err(|err| Self::map_rel_err(err, budget))?;
    let res = txn
      .commit()
      .await
      .map_err(|err| Self::map_rel_err(err, budget))?;
    self.meter_meta(target, DatabaseId::new(0), MetaUsageDelta::new(64, 0, 0, 1));
    let _ = GLOBAL_NAME_SCHEMA.table_id;
    Ok((
      UserId::new(uid),
      MutationCommit {
        org_id: target,
        commit_ts: Self::commit_tso(&res),
      },
    ))
  }

  async fn user_bind(&self, req: UserBindReq<'_>) -> Result<MutationCommit> {
    let UserBindReq {
      identity,
      org_id,
      user_id,
      engine: _,
      role_id,
      budget,
    } = req;
    identity.require_org_admin()?;
    if user_id.get() == 0 || role_id.get() == 0 {
      return Err(Error::InvalidInput("user_id and role_id must be positive"));
    }
    let target = identity.resolve_org(org_id)?;
    let mut txn = self
      .begin_rel(target.get(), PrincipalMemberRow::TABLE, budget)
      .await?;
    let member = PrincipalMemberRow {
      tenant_id: target.get(),
      role_id: role_id.get(),
      member_id: user_id.get(),
      grantor_id: identity.principal_id().get(),
      created_ms: now_ms(),
    };
    PrincipalMemberRow::put(&mut txn, &member)
      .await
      .map_err(|err| Self::map_rel_err(err, budget))?;
    let res = txn
      .commit()
      .await
      .map_err(|err| Self::map_rel_err(err, budget))?;
    self.meter_meta(target, DatabaseId::new(0), MetaUsageDelta::new(32, 0, 0, 1));
    let _ = PRINCIPAL_MEMBER_SCHEMA.table_id;
    Ok(MutationCommit {
      org_id: target,
      commit_ts: Self::commit_tso(&res),
    })
  }

  async fn user_rotate<E: DbEngine>(&self, req: UserRotateReq<'_, E>) -> Result<MutationCommit> {
    let UserRotateReq {
      identity,
      org_id,
      engine,
      role_id,
      verifier,
      budget,
    } = req;
    identity.require_org_admin()?;
    if role_id.get() == 0 {
      return Err(Error::InvalidInput("role_id must be positive"));
    }
    let target = identity.resolve_org(org_id)?;
    let (cred_kind, verifier_bytes) = engine.credential(verifier)?;
    let engine_id = engine.engine_id();
    let mut txn = self
      .begin_rel(target.get(), CredentialRow::TABLE, budget)
      .await?;

    let ctbl = KvRelTable::new(schema_to_table_meta(&CREDENTIAL_SCHEMA));
    let shard = ShardKey::from_u64(target.get());
    let mut idx_prefix = ctbl
      .index_key(
        &shard,
        IDX_CRED_PRINCIPAL_ENGINE,
        &[
          Datum::Uint8(target.get()),
          Datum::Uint8(role_id.get()),
          Datum::Uint2(engine_id.get()),
        ],
      )
      .map_err(|_| Error::Corrupt)?
      .into_vec();
    let mut end = idx_prefix.clone();
    end.push(0xff);
    let pair_li = self
      .control
      .scan(
        &KvKeyRange::forward(idx_prefix.split_off(0), end, 16),
        None,
        budget.effective_deadline_checked()?,
      )
      .await
      .map_err(|err| Self::map_kv_err(err, budget))?;

    let now = now_ms();
    let mut updated_existing = false;
    let mut byte_delta: i64 = 0;
    for pair in pair_li {
      let Ok(pk) = CredentialRowKey::decode(&pair.val) else {
        continue;
      };
      let Some(buf) = txn
        .get(CredentialRow::TABLE, &shard, &pk.to_handle(), &[])
        .await
        .map_err(|err| Self::map_rel_err(err, budget))?
      else {
        continue;
      };
      let mut cred: CredentialRow = decode_rel_row(buf.val())?;
      cred.tenant_id = target.get();
      let old_len = cred.verifier.len() as i64;
      cred.kind = cred_kind;
      cred.verifier = verifier_bytes.clone();
      byte_delta = byte_delta.saturating_add((cred.verifier.len() as i64).saturating_sub(old_len));
      CredentialRow::put(&mut txn, &cred)
        .await
        .map_err(|err| Self::map_rel_err(err, budget))?;
      updated_existing = true;
    }
    if !updated_existing {
      let cid = Self::alloc_id(&mut txn, ALLOC_CREDENTIAL, budget).await?;
      let cred = CredentialRow {
        credential_id: cid,
        tenant_id: target.get(),
        principal_id: role_id.get(),
        engine_id: engine_id.get(),
        kind: cred_kind,
        cred_key: format!("p_{}", role_id.get()),
        verifier: verifier_bytes,
        created_ms: now,
        expires_ms: None,
        last_used_ms: None,
        disabled: false,
      };
      byte_delta = (cred.verifier.len() as i64).saturating_add(32);
      CredentialRow::put(&mut txn, &cred)
        .await
        .map_err(|err| Self::map_rel_err(err, budget))?;
    }
    let res = txn
      .commit()
      .await
      .map_err(|err| Self::map_rel_err(err, budget))?;
    if byte_delta != 0 {
      self.meter_meta(
        target,
        DatabaseId::new(0),
        MetaUsageDelta::new(byte_delta, 0, 0, 0),
      );
    }
    Ok(MutationCommit {
      org_id: target,
      commit_ts: Self::commit_tso(&res),
    })
  }

  async fn user_set_disabled(
    &self,
    identity: &AdminIdentity,
    org_id: Option<OrgId>,
    user_id: UserId,
    disabled: bool,
    budget: TimeoutBudget,
  ) -> Result<MutationCommit> {
    identity.require_org_admin()?;
    let target = identity.resolve_org(org_id)?;
    let mut txn = self
      .begin_rel(target.get(), PrincipalRow::TABLE, budget)
      .await?;
    let shard = ShardKey::from_u64(target.get());
    let Some(buf) = txn
      .get(
        PrincipalRow::TABLE,
        &shard,
        &PrincipalRowKey {
          tenant_id: target.get(),
          principal_id: user_id.get(),
        }
        .to_handle(),
        &[],
      )
      .await
      .map_err(|err| Self::map_rel_err(err, budget))?
    else {
      txn
        .rollback()
        .await
        .map_err(|err| Self::map_rel_err(err, budget))?;
      return Err(Error::InvalidInput("unknown principal"));
    };
    let mut row: PrincipalRow = decode_rel_row(buf.val())?;
    row.tenant_id = target.get();
    if row.disabled == disabled {
      txn
        .rollback()
        .await
        .map_err(|err| Self::map_rel_err(err, budget))?;
      return Ok(MutationCommit {
        org_id: target,
        commit_ts: None,
      });
    }
    row.disabled = disabled;
    row.updated_ms = now_ms();
    PrincipalRow::put(&mut txn, &row)
      .await
      .map_err(|err| Self::map_rel_err(err, budget))?;
    let res = txn
      .commit()
      .await
      .map_err(|err| Self::map_rel_err(err, budget))?;
    Ok(MutationCommit {
      org_id: target,
      commit_ts: Self::commit_tso(&res),
    })
  }

  async fn user_view(
    &self,
    identity: &AdminIdentity,
    user_id: UserId,
    budget: TimeoutBudget,
  ) -> Result<Option<UserView>> {
    identity.require_viewer()?;
    let Some(owner) = self.resolve_principal_owner(user_id.get(), budget).await? else {
      return Ok(None);
    };
    let target = identity.resolve_org(Some(OrgId::new(owner)))?;
    let ts = self.snapshot_ts(budget).await?;
    Ok(
      self
        .load_user_views(target, &[user_id.get()], ts, budget)
        .await?
        .into_iter()
        .next(),
    )
  }

  async fn user_list_page(
    &self,
    identity: &AdminIdentity,
    org_id: Option<OrgId>,
    after: Option<u64>,
    limit: usize,
    budget: TimeoutBudget,
  ) -> Result<Page<UserView>> {
    identity.require_viewer()?;
    let target = identity.resolve_org(org_id)?;
    let limit = Self::page_limit(limit);
    let ptbl = KvRelTable::new(schema_to_table_meta(&PRINCIPAL_SCHEMA));
    let shard = ShardKey::from_u64(target.get());
    let full = ptbl.row_range(&shard).map_err(|_| Error::Corrupt)?;
    let begin = match after {
      Some(last) => next_key(
        ptbl
          .row_key(
            &shard,
            &PrincipalRowKey {
              tenant_id: target.get(),
              principal_id: last,
            }
            .to_handle(),
          )
          .map_err(|_| Error::Corrupt)?
          .as_slice(),
      )
      .max(full.start),
      None => full.start,
    };
    let deadline = budget.effective_deadline_checked()?;
    let ts = self.snapshot_ts(budget).await?;
    let pair_li = self
      .control
      .scan(
        &KvKeyRange::forward(begin, full.end, limit + 1),
        Some(ts),
        deadline,
      )
      .await
      .map_err(|err| Self::map_kv_err(err, budget))?;
    let has_more = pair_li.len() > limit;
    let mut principal_li = Vec::with_capacity(limit);
    let mut pg_keys = Vec::with_capacity(limit);
    let pgl = KvRelTable::new(schema_to_table_meta(&PRINCIPAL_PG_SCHEMA));
    for pair in pair_li.into_iter().take(limit) {
      let mut row: PrincipalRow = decode_rel_row(&pair.val)?;
      row.tenant_id = target.get();
      pg_keys.push(
        pgl
          .row_key(
            &shard,
            &PrincipalPgRowKey {
              tenant_id: target.get(),
              principal_id: row.principal_id,
            }
            .to_handle(),
          )
          .map_err(|_| Error::Corrupt)?
          .into_vec(),
      );
      principal_li.push(row);
    }
    let tenant = self.lookup_tenant_row(target.get(), budget).await?;
    let pg_vals = self.batch_get_at(pg_keys, ts, budget).await?;
    let now_us = i64::try_from(now_ms().saturating_mul(1000)).unwrap_or(i64::MAX);
    let mut pg_map: HashMap<u64, PrincipalPgRow> = HashMap::default();
    for (p, pg_raw) in principal_li.iter().zip(pg_vals) {
      if let Some(raw) = pg_raw
        && let Ok(pg) = decode_rel_row::<PrincipalPgRow>(&raw)
      {
        pg_map.insert(p.principal_id, pg);
      }
    }
    let item_li: Vec<UserView> = principal_li
      .iter()
      .map(|p| UserView::from_rows(p, pg_map.get(&p.principal_id), tenant.as_ref(), now_us))
      .collect();
    let next = if has_more {
      item_li.last().map(|u| u.user_id.to_be_bytes().to_vec())
    } else {
      None
    };
    Ok(Page { item_li, next })
  }

  async fn db_grant(
    &self,
    identity: &AdminIdentity,
    org_id: Option<OrgId>,
    db_id: DatabaseId,
    user_id: UserId,
    budget: TimeoutBudget,
  ) -> Result<MutationCommit> {
    identity.require_org_admin()?;
    if db_id.get() == 0 || user_id.get() == 0 {
      return Err(Error::InvalidInput("db_id and user_id must be positive"));
    }
    let target = identity.resolve_org(org_id)?;
    let rkey = KvRelTable::new(schema_to_table_meta(&RESOURCE_SCHEMA))
      .row_key(
        &ShardKey::from_u64(target.get()),
        &ResourceRowKey {
          tenant_id: target.get(),
          resource_id: db_id.get(),
        }
        .to_handle(),
      )
      .map_err(|_| Error::Corrupt)?;
    if self.get_one(rkey.into_vec(), budget).await?.is_none() {
      return Err(Error::InvalidInput("unknown database resource"));
    }
    let mut txn = self
      .begin_rel(target.get(), GrantRow::TABLE, budget)
      .await?;
    let gkey = GrantRowKey {
      tenant_id: target.get(),
      resource_id: db_id.get(),
      principal_id: user_id.get(),
    };
    if GrantRow::get(&txn, &gkey)
      .await
      .map_err(|err| Self::map_rel_err(err, budget))?
      .is_some()
    {
      txn
        .rollback()
        .await
        .map_err(|err| Self::map_rel_err(err, budget))?;
      return Ok(MutationCommit {
        org_id: target,
        commit_ts: None,
      });
    }
    let row = GrantRow {
      tenant_id: target.get(),
      resource_id: db_id.get(),
      principal_id: user_id.get(),
      cap_mask: u64::MAX,
      grantor_id: identity.principal_id().get(),
      created_ms: now_ms(),
      expires_ms: None,
    };
    GrantRow::put(&mut txn, &row)
      .await
      .map_err(|err| Self::map_rel_err(err, budget))?;
    let res = txn
      .commit()
      .await
      .map_err(|err| Self::map_rel_err(err, budget))?;
    self.meter_meta(target, db_id, MetaUsageDelta::new(32, 0, 0, 1));
    let _ = GRANT_SCHEMA.table_id;
    let _ = rel_row_key(&GRANT_SCHEMA, &gkey);
    Ok(MutationCommit {
      org_id: target,
      commit_ts: Self::commit_tso(&res),
    })
  }

  async fn db_revoke(
    &self,
    identity: &AdminIdentity,
    org_id: Option<OrgId>,
    db_id: DatabaseId,
    user_id: UserId,
    budget: TimeoutBudget,
  ) -> Result<MutationCommit> {
    identity.require_org_admin()?;
    let target = identity.resolve_org(org_id)?;
    let mut txn = self
      .begin_rel(target.get(), GrantRow::TABLE, budget)
      .await?;
    let gkey = GrantRowKey {
      tenant_id: target.get(),
      resource_id: db_id.get(),
      principal_id: user_id.get(),
    };
    if GrantRow::get(&txn, &gkey)
      .await
      .map_err(|err| Self::map_rel_err(err, budget))?
      .is_none()
    {
      txn
        .rollback()
        .await
        .map_err(|err| Self::map_rel_err(err, budget))?;
      return Ok(MutationCommit {
        org_id: target,
        commit_ts: None,
      });
    }
    GrantRow::remove(&mut txn, &gkey)
      .await
      .map_err(|err| Self::map_rel_err(err, budget))?;
    let res = txn
      .commit()
      .await
      .map_err(|err| Self::map_rel_err(err, budget))?;
    self.meter_meta(target, db_id, MetaUsageDelta::new(-32, 0, 0, -1));
    Ok(MutationCommit {
      org_id: target,
      commit_ts: Self::commit_tso(&res),
    })
  }

  async fn db_grant_list(
    &self,
    identity: &AdminIdentity,
    org_id: Option<OrgId>,
    budget: TimeoutBudget,
  ) -> Result<Vec<DbGrantView>> {
    identity.require_viewer()?;
    let target = identity.resolve_org(org_id)?;
    let tbl = KvRelTable::new(schema_to_table_meta(&GRANT_SCHEMA));
    let full = tbl
      .row_range(&ShardKey::from_u64(target.get()))
      .map_err(|_| Error::Corrupt)?;
    let deadline = budget.effective_deadline_checked()?;
    let pair_li = self
      .control
      .scan(
        &KvKeyRange::forward(full.start, full.end, 4096),
        None,
        deadline,
      )
      .await
      .map_err(|err| Self::map_kv_err(err, budget))?;
    let mut out = Vec::with_capacity(pair_li.len());
    for pair in pair_li {
      let row: GrantRow = decode_rel_row(&pair.val)?;
      out.push(DbGrantView {
        org_id: target.get(),
        db_id: row.resource_id,
        user_id: row.principal_id,
      });
    }
    Ok(out)
  }
}
