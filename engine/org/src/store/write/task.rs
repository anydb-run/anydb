//! Durable org-destroy task layout and resumable cleanup helpers.

use anydb_base::{EngineKind, OrgId};
use anydb_catalog::{CatalogMutation, table_prefix_with};
use anydb_spi_kv::WriteCond;
use anydb_tuple::ID_LEN;

use super::super::crud::ORG_RBAC_INDEX_TABLE;
use crate::{
  Error,
  error::Result,
  key::{
    acl_doc_org_prefix, acl_prefix, conn_lease_org_prefix, db_install_org_prefix,
    db_name_org_prefix, db_org_index_key, db_request_org_prefix, db_resource_prefix,
    db_retire_prefix, grant_org_prefix, grant_rev_org_prefix, org_binding_key,
    org_binding_org_prefix, org_destroy_all_prefix, org_destroy_key, org_role_prefix,
    parse_db_resource_key, parse_org_binding_org_key, parse_org_destroy_key, parse_user_key,
    platform_binding_prefix, user_name_org_prefix, user_org_index_key, user_org_prefix,
  },
  model::{OrgDestroyStep, OrgDestroyTask},
};

/// Maximum source rows removed by one org-directory cleanup round.
pub(super) const DESTROY_BATCH_ROWS: u32 = 64;
/// Number of cleanup stages before the final directory transaction.
pub(super) const DESTROY_STAGE_CNT: u32 = 16;
/// Cleanup stage that removes reversed org source bindings.
pub(super) const DESTROY_STAGE_BINDING: u32 = 13;
/// Cleanup stage that turns database tickets into tombstones.
pub(super) const DESTROY_STAGE_REQUEST: u32 = 14;
/// Cleanup stage that removes org RBAC secondary index rows.
pub(super) const DESTROY_STAGE_RBAC_INDEX: u32 = 15;
/// Trailing tag of the resumable org-destroy cleanup progress row.
pub(super) const DESTROY_PROGRESS_TAG: u8 = b'p';
/// Format byte of the org-destroy cleanup progress payload.
pub(super) const DESTROY_PROGRESS_FORMAT: u8 = 1;

/// One bounded page of durable org-destroy tasks.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OrgDestroyPage {
  /// Decoded tasks on this page, excluding cleanup progress rows.
  pub task_li: Vec<OrgDestroyTask>,
  /// Key cursor for the next page, or `None` when the prefix is exhausted.
  pub next_cursor: Option<Vec<u8>>,
}

/// Key of the cleanup progress row of one org-destroy task.
///
/// The row lives in the same task table as its durable task and is ignored by
/// the task listing parser, so progress commits atomically with each batch.
pub(super) fn org_destroy_progress_key(org_id: OrgId) -> Vec<u8> {
  let mut key = org_destroy_key(org_id);
  key.push(DESTROY_PROGRESS_TAG);
  key
}

/// Parses one org-destroy progress key into its org id.
pub(super) fn parse_org_destroy_progress_key(key: &[u8]) -> Option<OrgId> {
  let prefix = org_destroy_all_prefix();
  if key.len() != prefix.len() + ID_LEN + 1 || !key.starts_with(&prefix) {
    return None;
  }
  if *key.last()? != DESTROY_PROGRESS_TAG {
    return None;
  }
  let raw: [u8; ID_LEN] = key
    .get(prefix.len()..prefix.len() + ID_LEN)?
    .try_into()
    .ok()?;
  Some(OrgId::new(u64::from_be_bytes(raw)))
}

/// Encodes one org-destroy cleanup progress payload.
pub(super) fn encode_destroy_progress(stage: u32, cursor: &[u8]) -> Vec<u8> {
  let mut out = Vec::with_capacity(1 + 4 + cursor.len());
  out.push(DESTROY_PROGRESS_FORMAT);
  out.extend_from_slice(&stage.to_be_bytes());
  out.extend_from_slice(cursor);
  out
}

/// Decodes one org-destroy cleanup progress payload.
pub(super) fn decode_destroy_progress(raw: &[u8]) -> Result<(u32, Vec<u8>)> {
  if raw.len() < 5 || raw[0] != DESTROY_PROGRESS_FORMAT {
    return Err(Error::CorruptValue);
  }
  let stage_raw: [u8; 4] = raw[1..5].try_into().map_err(|_| Error::CorruptValue)?;
  let stage = u32::from_be_bytes(stage_raw);
  if stage > DESTROY_STAGE_CNT {
    return Err(Error::CorruptValue);
  }
  Ok((stage, raw[5..].to_vec()))
}

/// Prefix scanned by one cleanup stage of an org deletion.
pub(super) fn destroy_stage_prefix(stage: u32, org_id: OrgId) -> Result<Vec<u8>> {
  let prefix = match stage {
    0 => org_role_prefix(org_id),
    1 => acl_prefix(org_id),
    2 => platform_binding_prefix(org_id),
    3 => acl_doc_org_prefix(org_id),
    4 => conn_lease_org_prefix(org_id),
    5 => db_install_org_prefix(org_id),
    6 => db_name_org_prefix(org_id),
    7 => user_org_prefix(org_id),
    8 => user_name_org_prefix(org_id),
    9 => grant_org_prefix(org_id),
    10 => grant_rev_org_prefix(org_id),
    11 => db_resource_prefix(org_id),
    12 => db_retire_prefix(org_id),
    DESTROY_STAGE_BINDING => org_binding_org_prefix(org_id),
    DESTROY_STAGE_REQUEST => db_request_org_prefix(org_id),
    DESTROY_STAGE_RBAC_INDEX => {
      let mut out = table_prefix_with(ORG_RBAC_INDEX_TABLE, ID_LEN);
      out.extend_from_slice(&org_id.get().to_be_bytes());
      out
    }
    _ => return Err(Error::CorruptValue),
  };
  Ok(prefix)
}

/// Builds the bounded mutations of one scanned row in a cleanup stage.
pub(super) fn push_destroy_stage_mutation(
  stage: u32,
  org_id: OrgId,
  key: &[u8],
  raw: &[u8],
  mutation_li: &mut Vec<CatalogMutation>,
) -> Result<()> {
  if stage == DESTROY_STAGE_REQUEST {
    // Keep one tombstone per ticket row so an old ticket can never match a
    // later resource with the same org identifier.
    if raw != [0] {
      mutation_li.push(CatalogMutation::put(key, &[0]).with_cond(WriteCond::IfPresent));
    }
    return Ok(());
  }
  if stage == DESTROY_STAGE_BINDING {
    let Some((owner, source, binding)) = parse_org_binding_org_key(key) else {
      return Err(Error::CorruptKey);
    };
    if owner != org_id {
      return Err(Error::CorruptKey);
    }
    mutation_li.push(CatalogMutation::delete(key));
    mutation_li.push(CatalogMutation::delete(&org_binding_key(source, binding)));
    return Ok(());
  }
  // Derived reverse indexes go with their owning directory row, so one
  // bounded mutation list never leaves an index pointing at a removed row.
  if let Some((owner, db_id)) = parse_db_resource_key(key)
    && owner == org_id
  {
    mutation_li.push(CatalogMutation::delete(&db_org_index_key(db_id)));
  } else if let Some((owner, user_id)) = parse_user_key(key)
    && owner == org_id
  {
    mutation_li.push(CatalogMutation::delete(&user_org_index_key(user_id)));
  }
  mutation_li.push(CatalogMutation::delete(key));
  Ok(())
}

/// Rejects duplicate engine steps in one durable org-destroy task.
pub(super) fn validate_destroy_step_li(step_li: &[OrgDestroyStep]) -> Result<()> {
  let mut seen = [false; EngineKind::ALL.len()];
  for step in step_li {
    let idx = step.engine as usize;
    if idx >= seen.len() || seen[idx] {
      return Err(Error::CorruptValue);
    }
    seen[idx] = true;
  }
  Ok(())
}

/// Decodes one org-destroy task row, skipping resumable progress rows.
pub(super) fn decode_org_destroy_task(key: &[u8], raw: &[u8]) -> Result<Option<OrgDestroyTask>> {
  if parse_org_destroy_progress_key(key).is_some() {
    return Ok(None);
  }
  let Some(org_id) = parse_org_destroy_key(key) else {
    return Err(Error::CorruptKey);
  };
  let task = OrgDestroyTask::decode(raw)?;
  if task.org_id != org_id {
    return Err(Error::CorruptKey);
  }
  Ok(Some(task))
}
