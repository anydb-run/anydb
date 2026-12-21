//! Org control-plane metadata mutation and usage accounting.

use std::time::Instant;

use anydb_base::{DatabaseId, MetaUsageDelta, OrgId, TimeoutBudget, record_meta_usage_delta};
use anydb_catalog::table_id_of;
use anydb_kv::{GetReq, MutOp, MutationEntry, ReadMode};

use super::{REQUEST_SOURCE, TiKvOrgStore};
use crate::{
  error::Result,
  key::{
    SYS_ORG, SYS_ORG_ACL, SYS_ORG_ACL_DOC, SYS_ORG_ALLOC, SYS_ORG_BINDING, SYS_ORG_DB,
    SYS_ORG_ROLE, org_id_of,
  },
};

/// Whether an org key belongs to a billed control-plane metadata table.
fn org_meta_table(key: &[u8]) -> bool {
  let Some(table_id) = table_id_of(key) else {
    return false;
  };
  matches!(
    table_id,
    SYS_ORG
      | SYS_ORG_ALLOC
      | SYS_ORG_ROLE
      | SYS_ORG_ACL
      | SYS_ORG_BINDING
      | SYS_ORG_ACL_DOC
      | SYS_ORG_DB
  )
}

/// Converts one byte count to a non-negative `i64` with saturation.
fn clamp_org_meta_byte(byte: usize) -> i64 {
  i64::try_from(byte).unwrap_or(i64::MAX)
}

/// Builds one org control-plane delta from tracked mutations and old values.
fn org_meta_delta(
  mutation_li: &[MutationEntry],
  tracked_li: &[(usize, &[u8])],
  old_li: &[Option<Vec<u8>>],
) -> Option<(OrgId, MetaUsageDelta)> {
  let org_id = tracked_li
    .iter()
    .find_map(|(_, key)| org_id_of(key))
    .or_else(|| mutation_li.iter().find_map(|entry| org_id_of(&entry.key)))?;
  let mut total = MetaUsageDelta::default();
  for ((index, _key), old) in tracked_li.iter().zip(old_li) {
    let Some(entry) = mutation_li.get(*index) else {
      continue;
    };
    let old_len = old.as_ref().map_or(0, Vec::len);
    let old_byte = if old.is_some() {
      entry.key.len().saturating_add(old_len)
    } else {
      0
    };
    let (byte_delta, exist_delta) = match entry.op {
      MutOp::Put => {
        let new_len = entry.key.len().saturating_add(entry.value.len());
        (
          clamp_org_meta_byte(new_len).saturating_sub(clamp_org_meta_byte(old_byte)),
          i64::from(old.is_none()),
        )
      }
      MutOp::Delete if old.is_some() => (clamp_org_meta_byte(old_byte).saturating_neg(), -1),
      _ => continue,
    };
    if byte_delta == 0 && exist_delta == 0 {
      continue;
    }
    total.meta_byte_delta = total.meta_byte_delta.saturating_add(byte_delta);
    total.obj_cnt_delta = total.obj_cnt_delta.saturating_add(exist_delta);
  }
  (!total.is_zero()).then_some((org_id, total))
}

impl<B: anydb_kv::KvClient + Clone + 'static> TiKvOrgStore<B> {
  /// Commits one mutation list and reports its committed metadata delta.
  pub(crate) async fn mutate_meta(
    &self,
    start_ts: u64,
    mutation_li: Vec<MutationEntry>,
    primary: &[u8],
    budget: TimeoutBudget,
  ) -> Result<u64> {
    let tracked_li: Vec<(usize, &[u8])> = mutation_li
      .iter()
      .enumerate()
      .filter(|(_, entry)| {
        matches!(entry.op, MutOp::Put | MutOp::Delete) && org_meta_table(entry.key.as_slice())
      })
      .map(|(index, entry)| (index, entry.key.as_slice()))
      .collect();
    let old_li = if tracked_li.is_empty() {
      Vec::new()
    } else {
      let key_li = tracked_li.iter().map(|(_, key)| (*key).to_vec()).collect();
      self
        .backend
        .get(GetReq {
          key_li,
          ts: start_ts,
          mode: ReadMode::Leader,
          budget,
          now: Instant::now(),
          request_source: Some(REQUEST_SOURCE.into()),
        })
        .await?
    };
    let delta = org_meta_delta(&mutation_li, &tracked_li, &old_li);
    let commit_ts = self.mutate(start_ts, mutation_li, primary, budget).await?;
    if let Some((org_id, delta)) = delta {
      record_meta_usage_delta(org_id, DatabaseId::new(0), delta);
    }
    Ok(commit_ts)
  }
}
