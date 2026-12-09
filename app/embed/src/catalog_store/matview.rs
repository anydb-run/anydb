//! Materialized-view refresh fence and epoch persistence over `SYS_META_VIEW`.

use std::time::Instant;

use anydb_base::{DatabaseId, SchemaId, TenantId, TimeoutBudget};
use anydb_catalog::{
  Catalog, MetaKind, MetaObject, commit_mutation_li_at, gc_task_key, is_cas_conflict,
  meta_object_key,
};
use anydb_ddl::GcTask;
use anydb_kv::{GetReq, KvBackend, KvClient, MutationEntry, ReadMode};
use anydb_kv_proto::kvrpcpb::Assertion;

use super::{
  MetaKey,
  codec::{decode_view_entry, encode_view_payload},
  meta_obj,
};
use crate::{engine::ViewEntry, error::Result};

/// Target view and fencing parameters for one CAS refresh state transition.
#[derive(Clone, Copy)]
pub(crate) struct ViewRefreshFence {
  pub tenant_id: TenantId,
  pub db_id: DatabaseId,
  pub schema_id: SchemaId,
  pub view_id: u32,
  pub expected_epoch: u64,
  pub fence_token: u64,
}

impl ViewRefreshFence {
  fn object_key(self) -> Vec<u8> {
    meta_object_key(
      MetaKind::View.table_id(),
      self.tenant_id.get(),
      self.db_id.get(),
      self.schema_id.get(),
      u64::from(self.view_id),
    )
  }

  fn meta_obj(self, entry: &ViewEntry) -> MetaObject {
    meta_obj(
      MetaKey {
        tenant_id: self.tenant_id,
        db_id: self.db_id,
        schema_id: self.schema_id,
        object_id: u64::from(self.view_id),
      },
      entry.meta.name.as_str(),
      self.view_id,
      encode_view_payload(entry),
    )
  }
}

/// Reads the live persisted `SYS_META_VIEW` entry at `ts`.
async fn read_live_view(
  backend: &KvBackend,
  key: &[u8],
  ts: u64,
  budget: TimeoutBudget,
) -> Result<Option<(MetaObject, ViewEntry)>> {
  let raw_li = backend
    .get(GetReq {
      key_li: vec![key.to_vec()],
      ts,
      mode: ReadMode::Leader,
      budget,
      now: Instant::now(),
      request_source: Some("internal_ddl".into()),
    })
    .await?;
  let Some(raw) = raw_li.into_iter().next().flatten() else {
    return Ok(None);
  };
  let obj = MetaObject::decode(&raw)?;
  let entry = decode_view_entry(&obj)?;
  Ok(Some((obj, entry)))
}

/// Atomically claims the exclusive per-view refresh fence at `expected_epoch`.
pub(crate) async fn claim_view_refresh(
  catalog: &Catalog<KvBackend>,
  fence: ViewRefreshFence,
  budget: TimeoutBudget,
) -> Result<Option<ViewEntry>> {
  let backend = catalog.backend();
  let start_ts = backend.tso().await?;
  let view_key = fence.object_key();
  let Some((_, mut live)) = read_live_view(backend, &view_key, start_ts, budget).await? else {
    return Ok(None);
  };
  if live.refresh_epoch != fence.expected_epoch || live.refresh_fence.is_some() {
    return Ok(None);
  }
  live.refresh_fence = Some(fence.fence_token);
  let next_obj = fence.meta_obj(&live);
  let mutation_li =
    vec![MutationEntry::put(&view_key, &next_obj.encode()?).with_assertion(Assertion::Exist)];
  match commit_mutation_li_at(
    backend,
    start_ts,
    mutation_li,
    &view_key,
    budget,
    "internal_ddl",
  )
  .await
  {
    Ok(_) => Ok(Some(live)),
    Err(err) if is_cas_conflict(&err) => Ok(None),
    Err(err) => Err(err.into()),
  }
}

/// Checks whether the live catalog still holds `(expected_epoch, fence_token)`.
pub(crate) async fn verify_view_refresh_fence(
  catalog: &Catalog<KvBackend>,
  fence: ViewRefreshFence,
  budget: TimeoutBudget,
) -> Result<bool> {
  let backend = catalog.backend();
  let start_ts = backend.tso().await?;
  let view_key = fence.object_key();
  let Some((_, live)) = read_live_view(backend, &view_key, start_ts, budget).await? else {
    return Ok(false);
  };
  Ok(live.refresh_epoch == fence.expected_epoch && live.refresh_fence == Some(fence.fence_token))
}

/// Atomically verifies the refresh fence, advances `refresh_epoch`, clears the
/// fence, marks `populated = true`, and records open `GcTask`s.
pub(crate) async fn finish_view_refresh(
  catalog: &Catalog<KvBackend>,
  fence: ViewRefreshFence,
  mut task_li: Vec<GcTask>,
  budget: TimeoutBudget,
) -> Result<Option<(ViewEntry, Vec<GcTask>)>> {
  let backend = catalog.backend();
  let start_ts = backend.tso().await?;
  let view_key = fence.object_key();
  let Some((_, mut live)) = read_live_view(backend, &view_key, start_ts, budget).await? else {
    return Ok(None);
  };
  if live.refresh_epoch != fence.expected_epoch || live.refresh_fence != Some(fence.fence_token) {
    return Ok(None);
  }
  live.refresh_epoch = live.refresh_epoch.saturating_add(1);
  live.refresh_fence = None;
  live.populated = true;
  let next_obj = fence.meta_obj(&live);
  let mut mutation_li = Vec::with_capacity(1 + task_li.len());
  mutation_li
    .push(MutationEntry::put(&view_key, &next_obj.encode()?).with_assertion(Assertion::Exist));
  for task in &mut task_li {
    task.drop_start_ts = start_ts;
    let gc_key = gc_task_key(task.tenant_id, task.task_id);
    mutation_li
      .push(MutationEntry::put(&gc_key, &task.encode()?).with_assertion(Assertion::NotExist));
  }
  match commit_mutation_li_at(
    backend,
    start_ts,
    mutation_li,
    &view_key,
    budget,
    "internal_ddl",
  )
  .await
  {
    Ok(commit_ts) => {
      for task in &mut task_li {
        task.drop_ts = commit_ts;
      }
      Ok(Some((live, task_li)))
    }
    Err(err) if is_cas_conflict(&err) => Ok(None),
    Err(err) => Err(err.into()),
  }
}

/// Releases a failed concurrent refresh fence, marking `populated = false` if
/// any diff chunk had already been published.
pub(crate) async fn abort_view_refresh(
  catalog: &Catalog<KvBackend>,
  fence: ViewRefreshFence,
  published_chunk: bool,
  budget: TimeoutBudget,
) -> Result<Option<ViewEntry>> {
  let backend = catalog.backend();
  let start_ts = backend.tso().await?;
  let view_key = fence.object_key();
  let Some((_, mut live)) = read_live_view(backend, &view_key, start_ts, budget).await? else {
    return Ok(None);
  };
  if live.refresh_epoch != fence.expected_epoch || live.refresh_fence != Some(fence.fence_token) {
    return Ok(None);
  }
  live.refresh_fence = None;
  if published_chunk {
    live.populated = false;
  }
  let next_obj = fence.meta_obj(&live);
  let mutation_li =
    vec![MutationEntry::put(&view_key, &next_obj.encode()?).with_assertion(Assertion::Exist)];
  match commit_mutation_li_at(
    backend,
    start_ts,
    mutation_li,
    &view_key,
    budget,
    "internal_ddl",
  )
  .await
  {
    Ok(_) => Ok(Some(live)),
    Err(err) if is_cas_conflict(&err) => Ok(None),
    Err(err) => Err(err.into()),
  }
}
