//! Org control-plane metadata mutation and usage accounting.

use anydb_base::{MetaUsageDelta, OrgId, TimeoutBudget};
use anydb_catalog::{CatalogMutation, CatalogOp, table_id_of};
use anydb_kv_spi::KvStore;

use super::{OrgMetaRecorder, OrgStore};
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
  mutation_li: &[CatalogMutation],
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
    let (byte_delta, exist_delta) = match &entry.op {
      CatalogOp::Put(value) => {
        let new_len = entry.key.len().saturating_add(value.len());
        (
          clamp_org_meta_byte(new_len).saturating_sub(clamp_org_meta_byte(old_byte)),
          i64::from(old.is_none()),
        )
      }
      CatalogOp::Delete if old.is_some() => (clamp_org_meta_byte(old_byte).saturating_neg(), -1),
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

impl<B: KvStore, R: OrgMetaRecorder> OrgStore<B, R> {
  /// Commits one fresh mutation list and reports its committed metadata delta.
  pub(crate) async fn mutate_meta(
    &self,
    mutation_li: Vec<CatalogMutation>,
    budget: TimeoutBudget,
  ) -> Result<u64> {
    let txn = self.begin_txn(budget).await?;
    self.mutate_meta_txn(txn, mutation_li, budget).await
  }

  /// Commits one open-transaction mutation list and reports its metadata delta.
  pub(crate) async fn mutate_meta_txn(
    &self,
    txn: B::Txn,
    mutation_li: Vec<CatalogMutation>,
    budget: TimeoutBudget,
  ) -> Result<u64> {
    let delta = if self.meta_usage.is_enabled() {
      let tracked_li: Vec<(usize, &[u8])> = mutation_li
        .iter()
        .enumerate()
        .filter(|(_, entry)| {
          matches!(entry.op, CatalogOp::Put(_) | CatalogOp::Delete) && org_meta_table(&entry.key)
        })
        .map(|(index, entry)| (index, entry.key.as_slice()))
        .collect();
      if tracked_li.is_empty() {
        None
      } else {
        let key_li: Vec<&[u8]> = tracked_li.iter().map(|(_, key)| *key).collect();
        let old_li = self.get_many_txn(&txn, &key_li, budget).await?;
        org_meta_delta(&mutation_li, &tracked_li, &old_li)
      }
    } else {
      None
    };
    let commit_ts = self.mutate_txn(txn, mutation_li, budget).await?;
    if let Some((org_id, delta)) = delta {
      self.meta_usage.record_org_meta(org_id, delta);
    }
    Ok(commit_ts)
  }
}
