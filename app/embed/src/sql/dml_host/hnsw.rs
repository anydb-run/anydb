//! Deferred HNSW graph maintenance of one DML statement.
//!
//! `KvHnswIndex` writes graph nodes outside the statement transaction, so a
//! per-row write would leave nodes behind when a later row fails a unique,
//! foreign-key or `CHECK` validation. Every row stages its mutation instead;
//! the graph is touched only after the executor accepted the whole statement.

use core::mem::take;

use super::{host::EmbedDmlHost, *};

/// One HNSW graph mutation staged until the whole statement succeeded.
enum HnswAction {
  Tombstone,
  Put(Vec<f32>),
}

/// `(table_id, index_id)` key of one registered HNSW index.
type HnswKey = (u64, u64);

/// One staged HNSW mutation of a `(table, index)` pair.
pub(super) struct HnswPending {
  key: HnswKey,
  node: u64,
  action: HnswAction,
}

impl EmbedDmlHost<'_> {
  /// Stages one row against every HNSW index of the table.
  ///
  /// A graph node is keyed by the stored handle, matching the backfill used by
  /// index build. Nothing reaches the graph here: [`Self::flush_hnsw`] applies
  /// the staged mutations only after every row of the statement was accepted.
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
    for (key, col_id) in entry_li {
      // A primary-key change writes a new node; the old node must be removed
      // or a later delete would only tombstone the new one.
      if let Some(old_handle) = old_handle
        && old_handle != handle
      {
        self.hnsw_pending_li.push(HnswPending {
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
        self.hnsw_pending_li.push(HnswPending { key, node, action });
      }
    }
  }

  /// Applies the staged HNSW mutations after the statement's rows succeeded.
  pub(super) async fn flush_hnsw(&mut self) -> PgResult<()> {
    if self.hnsw_pending_li.is_empty() {
      return Ok(());
    }
    let pending_li = take(&mut self.hnsw_pending_li);
    let tier2 = &self.bridge.engine.tier2;
    for pending in pending_li {
      let Some(mut entry) = tier2.hnsw_map.borrow_mut().remove(&pending.key) else {
        continue;
      };
      let outcome = async {
        match pending.action {
          HnswAction::Tombstone => {
            entry
              .index
              .mark_tombstone(pending.node, self.bridge.budget)
              .await?
          }
          HnswAction::Put(vector) => {
            entry
              .index
              .put_node(pending.node, &vector, &[], self.bridge.budget)
              .await?;
            entry
              .index
              .enqueue(pending.node, self.bridge.budget)
              .await?;
            while entry
              .index
              .flush_delta(usize::MAX, self.bridge.budget)
              .await?
              > 0
            {}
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
}
