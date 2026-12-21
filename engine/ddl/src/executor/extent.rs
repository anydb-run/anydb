//! Database physical extent allocation and extent GC task queuing.

use anydb_base::{DatabaseId, OrgId, PhysExtent, TimeoutBudget};
use anydb_catalog::{Catalog, gc_task_open_key};
use anydb_kv::{KvClient, MutationEntry};
use anydb_kv_proto::kvrpcpb::Assertion;
use log::warn;

use super::DdlExecutor;
use crate::{
  error::{Error, Result},
  gc::{GcTask, extent_range},
};

impl<B: KvClient> DdlExecutor<B> {
  /// Allocates the next physical table id from the owning database extents.
  pub(super) async fn alloc_database_phys_table_id(
    &self,
    org_id: OrgId,
    db_id: DatabaseId,
    now_ms: u64,
    budget: TimeoutBudget,
  ) -> Result<i64> {
    let catalog = Catalog::new(self.sys_backend.clone())?;
    let mut meta = catalog
      .get_database(org_id, db_id, budget)
      .await?
      .ok_or(Error::InvalidTable("parent database is not published"))?;
    let id = loop {
      if let Some(id) = meta.take_phys_table_id() {
        break id;
      }
      let extent = self.alloc.next_phys_extent(now_ms, budget).await?;
      if !meta.append_phys_extent(extent) {
        return Err(Error::InvalidTable(
          "database physical extent allocation overflow",
        ));
      }
    };
    catalog.update_database(org_id, &meta, None, budget).await?;
    Ok(id)
  }

  /// Durably queues one `SYS_GC_TASK` for every non-empty physical extent.
  pub async fn enqueue_phys_extent_li(
    &self,
    org_id: OrgId,
    extent_li: &[PhysExtent],
    budget: TimeoutBudget,
  ) -> Result<Vec<u64>> {
    let mut task_id_li = Vec::with_capacity(extent_li.len());
    for extent in extent_li {
      if extent.is_empty() {
        continue;
      }
      let start_ts = self.backend.tso().await?;
      let task_id = self.next_task_id(start_ts, budget).await?;
      let mut task = GcTask::new(
        task_id,
        org_id.get(),
        start_ts,
        extent.start_phys_id,
        None,
        vec![extent_range(extent.start_phys_id, extent.end_phys_id)],
      );
      task.stamp_keyspace(self.backend().keyspace(), self.keyspace_slot);
      let gc_key = gc_task_open_key(task.keyspace_id, task.org_id, task.task_id);
      let mutation_li =
        vec![MutationEntry::put(&gc_key, &task.encode()?).with_assertion(Assertion::NotExist)];
      let commit_ts = self.commit_schema_li(start_ts, mutation_li, budget).await?;
      if let Err(err) = self.finalise_task(&task, commit_ts, budget).await {
        warn!(
          "GC task {} stayed open after extent enqueue committed: {err}",
          task.task_id
        );
      }
      task_id_li.push(task_id);
    }
    Ok(task_id_li)
  }
}
