//! Org role membership edges, cycle checks and role conflict mapping.

use std::time::Instant;

use anydb_base::{EngineKind, OrgId, PrefixRange, RoleId, TimeoutBudget, Tso, next_key};
use anydb_kv::{MutationEntry, ReadMode, ScanReq};
use anydb_kv_proto::kvrpcpb::Assertion;
use ihash::{HashSet, HashSetExt};

use super::{
  super::{OrgMetaRecorder, REQUEST_SOURCE, TiKvOrgStore, is_conflict, retry_cas},
  *,
};
use crate::{
  error::{Error, Result},
  key::{
    org_key, org_rbac_fence_key, org_role_key, org_role_member_key, org_role_member_prefix,
    org_role_member_rev_key, parse_role_member_key,
  },
  model::{OrgRole, RoleMember},
};

/// Rows read by one membership scan round trip.
const MEMBER_SCAN_LIMIT: u32 = 512;

impl<B: anydb_kv::KvClient + Clone + 'static, R: OrgMetaRecorder> TiKvOrgStore<B, R> {
  /// Grants `member.role_id` to `member.member_id` with both edges atomically.
  ///
  /// The org RBAC fence row is written in the same transaction, so concurrent
  /// inheritance writers conflict and retry instead of forming a write-skew
  /// cycle from disjoint edge locks.
  pub async fn grant_role_member(&self, member: &RoleMember, budget: TimeoutBudget) -> Result<Tso> {
    let mut attempt = 1;
    loop {
      let start_ts = self.backend.tso().await?;
      self.active_org_at(member.org_id, start_ts, budget).await?;
      let role_key = org_role_key(member.org_id, member.engine, member.role_id);
      let member_key = org_role_key(member.org_id, member.engine, member.member_id);
      if self.get_one(&role_key, start_ts, budget).await?.is_none() {
        return Err(Error::RoleNotFound {
          org_id: member.org_id,
          role_id: member.role_id,
        });
      }
      if self.get_one(&member_key, start_ts, budget).await?.is_none() {
        return Err(Error::RoleNotFound {
          org_id: member.org_id,
          role_id: member.member_id,
        });
      }
      if self.creates_cycle(member, start_ts, budget).await? {
        return Err(Error::InvalidRole {
          reason: "role membership cycle",
        });
      }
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
        MutationEntry::lock(&org_key(member.org_id)).with_assertion(Assertion::Exist),
        MutationEntry::put(&org_rbac_fence_key(member.org_id), &start_ts.to_be_bytes()),
        MutationEntry::lock(&role_key),
        MutationEntry::lock(&member_key),
        MutationEntry::put(&forward, &member.encode_flag()),
        MutationEntry::put(&reverse, &member.encode_flag()),
      ];
      match self
        .mutate_meta(start_ts, mutation_li, &forward, budget)
        .await
      {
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
      let start_ts = self.backend.tso().await?;
      self.active_org_at(org_id, start_ts, budget).await?;
      let forward = org_role_member_key(org_id, engine, role_id, member_id);
      let reverse = org_role_member_rev_key(org_id, engine, member_id, role_id);
      let mutation_li = vec![
        MutationEntry::lock(&org_key(org_id)).with_assertion(Assertion::Exist),
        MutationEntry::put(&org_rbac_fence_key(org_id), &start_ts.to_be_bytes()),
        MutationEntry::delete(&forward),
        MutationEntry::delete(&reverse),
      ];
      match self
        .mutate_meta(start_ts, mutation_li, &forward, budget)
        .await
      {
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
    let read_ts = self.backend.tso().await?;
    let pair_li = self
      .scan_all(org_role_member_org_prefix(org_id), read_ts, budget)
      .await?;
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
  async fn creates_cycle(
    &self,
    member: &RoleMember,
    read_ts: u64,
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
        let pair_li = self
          .backend
          .scan(ScanReq {
            begin: begin.clone(),
            end: end.clone(),
            limit: MEMBER_SCAN_LIMIT,
            ts: read_ts,
            mode: ReadMode::Leader,
            busy_threshold_ms: 0,
            not_fill_cache: true,
            request_source: REQUEST_SOURCE.into(),
            budget,
            now: Instant::now(),
          })
          .await?;
        let cnt = pair_li.len();
        for (key, _) in &pair_li {
          let Some((_, _, _, granted, rev)) = parse_role_member_key(key) else {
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
        let Some((last, _)) = pair_li.last() else {
          break;
        };
        begin = next_key(last);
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
