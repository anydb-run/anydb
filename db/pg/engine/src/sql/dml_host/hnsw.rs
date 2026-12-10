//! HNSW graph mutations staged until the owning transaction commits.

use core::{cell::RefCell, mem::take};
use std::rc::Rc;

use anydb_base::{ColId, OwnedDatum, TimeoutBudget};
use anydb_index::Error as HnswError;
use anydb_kv::KvClient;
use anydb_pg_err::SQLSTATE_INTERNAL_ERROR;
use anydb_pg_proto::{PgResult, pg_error};
use ihash::hash64;

use super::{host::EmbedDmlHost, *};
use crate::engine::EngineCtx;

/// One HNSW graph mutation staged until the whole transaction succeeded.
pub(crate) enum HnswAction {
  Tombstone,
  Put(Vec<f32>),
}

/// `(table_id, index_id)` key of one registered HNSW index.
type HnswKey = (u64, u64);

/// One staged HNSW mutation of a `(table, index)` pair.
pub(crate) struct HnswPending {
  key: HnswKey,
  node: u64,
  action: HnswAction,
}

/// Transaction-local HNSW mutations.
///
/// The graph is written outside `SqlTxn`, so a mutation must not reach the KV
/// store before the top-level commit succeeds. The buffer mirrors
/// [`crate::tier2::GinPending`]: savepoints truncate it and rollback clears it.
#[derive(Default)]
pub(crate) struct HnswBuffer {
  /// Mutations in statement order.
  op_li: Vec<HnswPending>,
  /// Savepoint name and operation length at creation.
  savepoint_li: Vec<(String, usize)>,
}

impl HnswBuffer {
  /// Stages one mutation.
  #[inline]
  pub(crate) fn push(&mut self, pending: HnswPending) {
    self.op_li.push(pending);
  }

  /// Records a savepoint at the current mutation length.
  pub(crate) fn savepoint(&mut self, name: &str) {
    self
      .savepoint_li
      .push((String::from(name), self.op_li.len()));
  }

  /// Releases a savepoint and every nested savepoint, keeping their mutations.
  pub(crate) fn release(&mut self, name: &str) {
    if let Some(idx) = self
      .savepoint_li
      .iter()
      .rposition(|(existing, _)| existing == name)
    {
      self.savepoint_li.truncate(idx);
    }
  }

  /// Discards mutations staged after the named savepoint.
  pub(crate) fn rollback_to(&mut self, name: &str) {
    if let Some(idx) = self
      .savepoint_li
      .iter()
      .rposition(|(existing, _)| existing == name)
    {
      let (_, mark) = self.savepoint_li[idx];
      self.op_li.truncate(mark);
      self.savepoint_li.truncate(idx + 1);
    }
  }

  /// Whether no mutation is staged.
  #[inline]
  pub(crate) fn is_empty(&self) -> bool {
    self.op_li.is_empty()
  }

  /// Drops every pending mutation without applying it.
  pub(crate) fn clear(&mut self) {
    self.op_li.clear();
    self.savepoint_li.clear();
  }

  /// Takes every pending mutation, leaving the buffer empty.
  pub(crate) fn take(&mut self) -> Vec<HnswPending> {
    self.savepoint_li.clear();
    take(&mut self.op_li)
  }
}

impl<B: KvClient> EmbedDmlHost<'_, B> {
  /// Stages one row against every HNSW index of the table.
  ///
  /// A graph node is keyed by the stored handle, matching the backfill used by
  /// index build. Nothing reaches the graph here: the staged mutations are
  /// applied only after the owning transaction commits.
  pub(super) fn maintain_hnsw(
    &mut self,
    event: DmlEvent,
    handle: &Handle,
    old_handle: Option<&Handle>,
    img: &RowImage,
    col_pos_li: &[(ColId, usize)],
  ) {
    let node_of = |handle: &Handle| match handle {
      Handle::Int(value) => *value as u64,
      other => hash64(&other.encode_handle()),
    };
    let tier2 = &self.bridge.engine.tier2;
    let table_id = self.table.table_id.get();
    let vector_li: Vec<(ColId, Vec<f32>)> = col_pos_li
      .iter()
      .filter_map(|(col_id, ord)| match img.val_li.get(*ord) {
        Some(OwnedDatum::Vector(vector)) => Some((*col_id, vector.clone())),
        _ => None,
      })
      .collect();
    let entry_li: Vec<(HnswKey, ColId)> = tier2
      .hnsw_map
      .borrow()
      .iter()
      .filter(|((tid, _), _)| *tid == table_id)
      .map(|(key, entry)| (*key, entry.col_id))
      .collect();
    let node = node_of(handle);
    let buffer = Rc::clone(&self.bridge.hnsw_pending);
    for (key, col_id) in entry_li {
      // A primary-key change writes a new node; the old node must be removed
      // or a later delete would only tombstone the new one.
      if let Some(old_handle) = old_handle
        && old_handle != handle
      {
        buffer.borrow_mut().push(HnswPending {
          key,
          node: node_of(old_handle),
          action: HnswAction::Tombstone,
        });
      }
      let action = match event {
        DmlEvent::Delete => Some(HnswAction::Tombstone),
        DmlEvent::Insert => vector_li
          .iter()
          .find(|(col, _)| *col == col_id)
          .map(|(_, vector)| HnswAction::Put(vector.clone())),
        // Clearing the vector removes the row from the graph without deleting
        // the row itself.
        DmlEvent::Update => Some(
          vector_li
            .iter()
            .find(|(col, _)| *col == col_id)
            .map_or(HnswAction::Tombstone, |(_, vector)| {
              HnswAction::Put(vector.clone())
            }),
        ),
      };
      if let Some(action) = action {
        buffer.borrow_mut().push(HnswPending { key, node, action });
      }
    }
  }
}

/// Applies every staged HNSW mutation after the owning transaction committed.
///
/// A failed graph write cannot roll back a durable base-table commit, so the
/// failure is reported instead of silently leaving a divergence.
pub(crate) async fn flush_hnsw<B: KvClient>(
  engine: &EngineCtx<B>,
  pending: &Rc<RefCell<HnswBuffer>>,
  budget: TimeoutBudget,
) -> PgResult<()> {
  let pending_li = pending.borrow_mut().take();
  if pending_li.is_empty() {
    return Ok(());
  }
  let tier2 = &engine.tier2;
  for pending in pending_li {
    let Some(mut entry) = tier2.hnsw_map.borrow_mut().remove(&pending.key) else {
      continue;
    };
    let outcome = async {
      match pending.action {
        HnswAction::Tombstone => entry.index.mark_tombstone(pending.node, budget).await?,
        HnswAction::Put(vector) => {
          entry
            .index
            .put_node(pending.node, &vector, &[], budget)
            .await?;
          entry.index.enqueue(pending.node, budget).await?;
          while entry.index.flush_delta(usize::MAX, budget).await? > 0 {}
        }
      }
      Ok::<(), HnswError>(())
    }
    .await;
    tier2.hnsw_map.borrow_mut().insert(pending.key, entry);
    outcome.map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
  }
  Ok(())
}
