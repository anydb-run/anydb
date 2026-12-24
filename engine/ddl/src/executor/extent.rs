//! Physical extent GC task queuing.

use anydb_base::{OrgId, PhysExtent, TimeoutBudget};
use anydb_catalog::{CatalogMutation, gc_task_open_key};
use anydb_spi_kv::{KvStore, KvTxn, WriteCond};
use log::warn;

use super::DdlExecutor;
use crate::{
  error::{Result, budget_deadline, hlc_to_tso_u64},
  gc::GcTask,
};

impl<B: KvStore + Clone, W: super::LocalWatermarkSource> DdlExecutor<B, W> {
  /// Durably queues one `SYS_GC_TASK` for every non-empty physical extent.
  pub async fn enqueue_phys_extent_li(
    &self,
    org_id: OrgId,
    extent_li: &[PhysExtent],
    budget: TimeoutBudget,
  ) -> Result<Vec<u64>> {
    let deadline = budget_deadline(budget)?;
    let mut task_id_li = Vec::with_capacity(extent_li.len());
    for extent in extent_li {
      if extent.is_empty() {
        continue;
      }
      let txn = self.backend.begin(deadline).await?;
      let start_ts = match hlc_to_tso_u64(txn.start_ts()) {
        Ok(ts) => ts,
        Err(err) => {
          let _ = txn.rollback().await;
          return Err(err);
        }
      };
      let task_id = match self.next_task_id(start_ts, budget).await {
        Ok(id) => id,
        Err(err) => {
          let _ = txn.rollback().await;
          return Err(err);
        }
      };
      let mut task = GcTask::extent(
        task_id,
        org_id.get(),
        start_ts,
        extent.start_phys_id,
        extent.end_phys_id,
      );
      task.stamp_keyspace(self.keyspace(), self.keyspace_slot);
      let gc_key = gc_task_open_key(task.keyspace_id, task.org_id, task.task_id);
      let encoded = match task.encode() {
        Ok(raw) => raw,
        Err(err) => {
          let _ = txn.rollback().await;
          return Err(err);
        }
      };
      let mutation_li =
        vec![CatalogMutation::put(&gc_key, &encoded).with_cond(WriteCond::IfAbsent)];
      let commit_ts = self.commit_schema_txn(txn, mutation_li, budget).await?;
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
