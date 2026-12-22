//! Org role membership edges, cycle checks and role conflict mapping.

use anydb_base::{EngineKind, OrgId, PrefixRange, RoleId, TimeoutBudget, Tso};
use anydb_catalog::CatalogMutation;
use anydb_kv_spi::{KeyRange, KvStore, KvTxn, WriteCond};
use ihash::{HashSet, HashSetExt};
use ordkey::next_key;

use super::{
  super::{OrgMetaRecorder, OrgStore, hlc_to_tso_u64, is_conflict, retry_cas},
  *,
};
use crate::{
  error::{Error, Result, budget_deadline, map_kv_err},
  key::{
    org_key, org_rbac_fence_key, org_role_key, org_role_member_key, org_role_member_prefix,
    org_role_member_rev_key, parse_role_member_key,
  },
  model::{OrgRole, RoleMember},
};

/// Rows read by one membership scan round trip.
const MEMBER_SCAN_LIMIT: u32 = 512;

impl<B: KvStore, R: OrgMetaRecorder> OrgStore<B, R> {
  /// Grants `member.role_id` to `member.member_id` with both edges atomically.
  ///
  /// The org RBAC fence row is written in the same transaction, so concurrent
  /// inheritance writers conflict and retry instead of forming a write-skew
  /// cycle from disjoint edge locks.
  pub async fn grant_role_member(&self, member: &RoleMember, budget: TimeoutBudget) -> Result<Tso> {
    let mut attempt = 1;
    loop {
      let txn = self.begin_txn(budget).await?;
      let start_ts = hlc_to_tso_u64(txn.start_ts())?;
      let check = async {
        self.active_org_txn(&txn, member.org_id, budget).await?;
        let role_key = org_role_key(member.org_id, member.engine, member.role_id);
        let member_key = org_role_key(member.org_id, member.engine, member.member_id);
        if self.get_one_txn(&txn, &role_key, budget).await?.is_none() {
          return Err(Error::RoleNotFound {
            org_id: member.org_id,
            role_id: member.role_id,
          });
        }
        if self.get_one_txn(&txn, &member_key, budget).await?.is_none() {
          return Err(Error::RoleNotFound {
            org_id: member.org_id,
            role_id: member.member_id,
          });
        }
        if self.creates_cycle_txn(&txn, member, budget).await? {
          return Err(Error::InvalidRole {
            reason: "role membership cycle",
          });
        }
        Ok((role_key, member_key))
      }
      .await;
      let (role_key, member_key) = match check {
        Ok(keys) => keys,
        Err(err) => {
          let _ = txn.rollback().await;
          return Err(err);
        }
      };
      let forward = org_role_member_key(
        member.org_id,
        member.engine,
        member.role_id,
        member.member_id,
      );
      let reverse = org_role_member_rev_key(
        member.org_id,
        member.engine,
        member.member_id,
        member.role_id,
      );
      let mutation_li = vec![
        CatalogMutation::lock(&org_key(member.org_id)).with_cond(WriteCond::IfPresent),
        CatalogMutation::put(&org_rbac_fence_key(member.org_id), &start_ts.to_be_bytes()),
        CatalogMutation::lock(&role_key),
        CatalogMutation::lock(&member_key),
        CatalogMutation::put(&forward, &member.encode_flag()),
        CatalogMutation::put(&reverse, &member.encode_flag()),
      ];
      match self.mutate_meta_txn(txn, mutation_li, budget).await {
        Ok(commit_ts) => return Ok(Tso::new(commit_ts)),
        Err(err) => retry_cas(&mut attempt, err, budget).await?,
      }
    }
  }

  /// Revokes one membership edge and both of its index directions.
  pub async fn revoke_role_member(
    &self,
    org_id: OrgId,
    engine: EngineKind,
    role_id: RoleId,
    member_id: RoleId,
    budget: TimeoutBudget,
  ) -> Result<Tso> {
    let mut attempt = 1;
    loop {
      let txn = self.begin_txn(budget).await?;
      let start_ts = hlc_to_tso_u64(txn.start_ts())?;
      if let Err(err) = self.active_org_txn(&txn, org_id, budget).await {
        let _ = txn.rollback().await;
        return Err(err);
      }
      let forward = org_role_member_key(org_id, engine, role_id, member_id);
      let reverse = org_role_member_rev_key(org_id, engine, member_id, role_id);
      let mutation_li = vec![
        CatalogMutation::lock(&org_key(org_id)).with_cond(WriteCond::IfPresent),
        CatalogMutation::put(&org_rbac_fence_key(org_id), &start_ts.to_be_bytes()),
        CatalogMutation::delete(&forward),
        CatalogMutation::delete(&reverse),
      ];
      match self.mutate_meta_txn(txn, mutation_li, budget).await {
        Ok(commit_ts) => return Ok(Tso::new(commit_ts)),
        Err(err) => retry_cas(&mut attempt, err, budget).await?,
      }
    }
  }

  /// Lists every membership edge of one org.
  pub async fn list_role_member_li(
    &self,
    org_id: OrgId,
    budget: TimeoutBudget,
  ) -> Result<Vec<RoleMember>> {
    let txn = self.begin_txn(budget).await?;
    let pair_li = self
      .scan_all_txn(&txn, org_role_member_org_prefix(org_id), budget)
      .await;
    let _ = txn.rollback().await;
    let pair_li = pair_li?;
    let mut member_li = Vec::with_capacity(pair_li.len());
    for (key, raw) in pair_li {
      let Some((key_org, engine, role_id, member_id, rev)) = parse_role_member_key(&key) else {
        return Err(Error::CorruptKey);
      };
      if key_org != org_id || rev {
        return Err(Error::CorruptKey);
      }
      member_li.push(RoleMember::decode_flag(
        key_org, engine, role_id, member_id, &raw,
      )?);
    }
    Ok(member_li)
  }

  /// Walks the forward edges of `member_id` to reject a cycle.
  async fn creates_cycle_txn(
    &self,
    txn: &B::Txn,
    member: &RoleMember,
    budget: TimeoutBudget,
  ) -> Result<bool> {
    if member.role_id == member.member_id {
      return Ok(true);
    }
    let mut visited = HashSet::with_capacity(16);
    let mut pending = vec![member.member_id];
    while let Some(current) = pending.pop() {
      if !visited.insert(current) {
        continue;
      }
      let prefix = org_role_member_prefix(member.org_id, member.engine, current);
      let mut begin = prefix.clone();
      let end = PrefixRange::new(&prefix)
        .end()
        .map(<[u8]>::to_vec)
        .unwrap_or_default();
      loop {
        let deadline = budget_deadline(budget)?;
        let range = KeyRange::forward(begin.clone(), end.clone(), MEMBER_SCAN_LIMIT as usize);
        let pair_li = txn
          .scan(&range, deadline)
          .await
          .map_err(|err| map_kv_err(err, budget))?;
        let cnt = pair_li.len();
        for pair in &pair_li {
          let Some((_, _, _, granted, rev)) = parse_role_member_key(&pair.key) else {
            return Err(Error::CorruptKey);
          };
          if rev {
            continue;
          }
          if granted == member.role_id {
            return Ok(true);
          }
          pending.push(granted);
        }
        let Some(last) = pair_li.last() else {
          break;
        };
        begin = next_key(&last.key);
        if cnt < MEMBER_SCAN_LIMIT as usize {
          break;
        }
      }
    }
    Ok(false)
  }

  /// Maps a create-role conflict to the exact role diagnostic.
  pub(super) async fn map_create_role_conflict(
    &self,
    error: Error,
    role: &OrgRole,
    budget: TimeoutBudget,
  ) -> Result<Tso> {
    if !is_conflict(&error) {
      return Err(error);
    }
    if self
      .get_role_by_name(role.org_id, role.engine, role.name.as_str(), budget)
      .await?
      .is_some()
      || self
        .get_role(role.org_id, role.engine, role.role_id, budget)
        .await?
        .is_some()
    {
      return Err(Error::RoleExists {
        org_id: role.org_id,
        name: role.name.to_string(),
      });
    }
    Err(error)
  }

  /// Maps an alter-role conflict to the exact role diagnostic.
  pub(super) async fn map_alter_role_conflict(
    &self,
    error: Error,
    role: &OrgRole,
    budget: TimeoutBudget,
  ) -> Result<Tso> {
    if !is_conflict(&error) {
      return Err(error);
    }
    if self
      .get_role(role.org_id, role.engine, role.role_id, budget)
      .await?
      .is_none()
    {
      return Err(Error::RoleNotFound {
        org_id: role.org_id,
        role_id: role.role_id,
      });
    }
    match self
      .get_role_by_name(role.org_id, role.engine, role.name.as_str(), budget)
      .await?
    {
      Some(other) if other.role_id != role.role_id => Err(Error::RoleExists {
        org_id: role.org_id,
        name: role.name.to_string(),
      }),
      _ => Err(error),
    }
  }
}
