//! Physical extent GC task queuing.

use anydb_base::{OrgId, PhysExtent, TimeoutBudget};
use anydb_catalog::gc_task_open_key;
use anydb_kv::{KvClient, MutationEntry};
use anydb_kv_proto::kvrpcpb::Assertion;
use log::warn;

use super::DdlExecutor;
use crate::{error::Result, gc::GcTask};

impl<B: KvClient> DdlExecutor<B> {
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
      let mut task = GcTask::extent(
        task_id,
        org_id.get(),
        start_ts,
        extent.start_phys_id,
        extent.end_phys_id,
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
