//! HNSW graph mutations staged until the owning transaction commits.

use core::{cell::RefCell, mem::take};
use std::{rc::Rc, time::Instant};

use anydb_base::{ColId, DatabaseId, OwnedDatum, TenantId, TimeoutBudget, strinc};
use anydb_catalog::{hnsw_intent_db_prefix, hnsw_intent_key};
use anydb_index::{Error as HnswError, KvHnswIndex, hnsw_node_id};
use anydb_kv::KvClient;
use anydb_pg_err::SQLSTATE_INTERNAL_ERROR;
use anydb_pg_proto::{PgResult, pg_error};
use anydb_store::SqlTxn;
use hio::yield_now;

use super::{host::EmbedDmlHost, *};
use crate::engine::EngineCtx;

/// One HNSW graph mutation staged until the whole transaction succeeded.
pub(crate) enum HnswAction {
  Tombstone,
  Put(Vec<f32>),
}

/// Node address of one staged mutation.
///
/// The node identifier is not derived on the synchronous staging path: a
/// bound target allocates its node through the persisted handle mapping only
/// when the mutation is applied, and a legacy target replays the bare node id
/// an intent row recorded before the mapping rows existed.
pub(crate) enum HnswTarget {
  /// The node is bound through the mapping of this handle at apply time.
  Bind(Handle),
  /// The bare node id of a pre-mapping intent row.
  Legacy(u64),
}

/// `(table_id, index_id)` key of one registered HNSW index.
type HnswKey = (u64, u64);

/// One staged HNSW mutation of a `(table, index)` pair.
pub(crate) struct HnswPending {
  key: HnswKey,
  target: HnswTarget,
  action: HnswAction,
}

/// Every staged mutation of one `(table, index)` pair, in statement order.
struct HnswGroup {
  key: HnswKey,
  pending_li: Vec<HnswPending>,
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

  /// Writes a replayable intent row of every staged mutation into `txn`.
  ///
  /// The graph itself cannot join the SQL transaction, so the intent rows
  /// commit together with the base table and let recovery replay a mutation
  /// whose post-commit graph write was lost.
  pub(crate) fn stage_intent_li<B: KvClient>(
    &self,
    txn: &mut SqlTxn<B>,
    tenant_id: TenantId,
    db_id: DatabaseId,
    start_ts: u64,
  ) -> Result<Vec<Vec<u8>>, anydb_store::Error> {
    let mut key_li = Vec::with_capacity(self.op_li.len());
    for (seq, pending) in self.op_li.iter().enumerate() {
      let key = hnsw_intent_key(
        tenant_id.get(),
        db_id.get(),
        start_ts,
        u64::try_from(seq).unwrap_or(u64::MAX),
      );
      txn.put(&key, &encode_intent(pending))?;
      key_li.push(key);
    }
    Ok(key_li)
  }
}

/// Intent tag of one HNSW tombstone.
const INTENT_TOMBSTONE: u8 = 0;
/// Intent tag of one HNSW vector insertion.
const INTENT_PUT: u8 = 1;
/// Intent layout that addresses its node through the bind handle.
const INTENT_BIND_LAYOUT: u8 = 2;
/// Handle-space byte of an integer primary-key handle.
const INTENT_SPACE_INT: u8 = 0;
/// Handle-space byte of a clustered common handle.
const INTENT_SPACE_COMMON: u8 = 1;
/// Handle-space byte of the bare node id of a pre-mapping intent.
const INTENT_SPACE_LEGACY: u8 = 2;

/// Encodes one staged mutation as a replayable intent row.
///
/// Layout `2 | tag | table | index | f32_n | vector | space | tail`, where the
/// tail names the node address: the handle bytes under the integer and common
/// space bytes, or the bare `u64` of a pre-mapping intent under the legacy
/// space byte. The leading layout byte keeps the pre-mapping rows (which start
/// with the tag) decodable forever.
fn encode_intent(pending: &HnswPending) -> Vec<u8> {
  let (tag, vector): (u8, &[f32]) = match &pending.action {
    HnswAction::Tombstone => (INTENT_TOMBSTONE, &[]),
    HnswAction::Put(vector) => (INTENT_PUT, vector.as_slice()),
  };
  let mut out = Vec::with_capacity(1 + 8 * 2 + 4 + vector.len() * 4 + 1 + 8);
  out.push(INTENT_BIND_LAYOUT);
  out.push(tag);
  out.extend_from_slice(&pending.key.0.to_be_bytes());
  out.extend_from_slice(&pending.key.1.to_be_bytes());
  out.extend_from_slice(
    &u32::try_from(vector.len())
      .unwrap_or(u32::MAX)
      .to_be_bytes(),
  );
  for value in vector {
    out.extend_from_slice(&value.to_le_bytes());
  }
  match &pending.target {
    HnswTarget::Bind(handle) => match handle {
      Handle::Int(value) => {
        out.push(INTENT_SPACE_INT);
        out.extend_from_slice(&value.to_be_bytes());
      }
      Handle::Common(raw) => {
        out.push(INTENT_SPACE_COMMON);
        out.extend_from_slice(raw);
      }
    },
    HnswTarget::Legacy(node) => {
      out.push(INTENT_SPACE_LEGACY);
      out.extend_from_slice(&node.to_be_bytes());
    }
  }
  out
}

/// Decodes one intent row, rejecting a truncated or oversized payload.
fn decode_intent(raw: &[u8]) -> Option<HnswPending> {
  let (&layout, body) = raw.split_first()?;
  match layout {
    INTENT_BIND_LAYOUT => decode_bound_intent(body),
    INTENT_TOMBSTONE | INTENT_PUT => decode_legacy_intent(layout, body),
    _ => None,
  }
}

/// Decodes one bound-layout intent body.
fn decode_bound_intent(body: &[u8]) -> Option<HnswPending> {
  let (&tag, body) = body.split_first()?;
  let (id_bytes, body) = body.split_at_checked(8 * 2)?;
  let table_id = u64::from_be_bytes(id_bytes.get(..8)?.try_into().ok()?);
  let index_id = u64::from_be_bytes(id_bytes.get(8..16)?.try_into().ok()?);
  let (float_raw, body) = body.split_at_checked(4)?;
  let float_n = usize::try_from(u32::from_be_bytes(float_raw.try_into().ok()?)).ok()?;
  let (vector_raw, body) = body.split_at_checked(float_n * 4)?;
  let (&space, tail) = body.split_first()?;
  let target = match space {
    INTENT_SPACE_INT => {
      let value = i64::from_be_bytes(tail.get(..8)?.try_into().ok()?);
      HnswTarget::Bind(Handle::Int(value))
    }
    INTENT_SPACE_COMMON if !tail.is_empty() => HnswTarget::Bind(Handle::Common(tail.to_vec())),
    INTENT_SPACE_LEGACY => HnswTarget::Legacy(u64::from_be_bytes(tail.get(..8)?.try_into().ok()?)),
    _ => return None,
  };
  Some(HnswPending {
    key: (table_id, index_id),
    target,
    action: intent_action(tag, vector_raw)?,
  })
}

/// Decodes one pre-mapping intent body, which stores a bare node id.
fn decode_legacy_intent(tag: u8, body: &[u8]) -> Option<HnswPending> {
  let (id_bytes, vector_raw) = body.split_at_checked(8 * 3)?;
  let table_id = u64::from_be_bytes(id_bytes.get(..8)?.try_into().ok()?);
  let index_id = u64::from_be_bytes(id_bytes.get(8..16)?.try_into().ok()?);
  let node = u64::from_be_bytes(id_bytes.get(16..24)?.try_into().ok()?);
  Some(HnswPending {
    key: (table_id, index_id),
    target: HnswTarget::Legacy(node),
    action: intent_action(tag, vector_raw)?,
  })
}

/// Builds the action of one intent payload.
fn intent_action(tag: u8, vector_raw: &[u8]) -> Option<HnswAction> {
  match tag {
    INTENT_TOMBSTONE => Some(HnswAction::Tombstone),
    INTENT_PUT if vector_raw.len().is_multiple_of(4) => {
      let vector = vector_raw
        .as_chunks::<4>()
        .0
        .iter()
        .map(|chunk| f32::from_le_bytes(*chunk))
        .collect();
      Some(HnswAction::Put(vector))
    }
    _ => None,
  }
}

impl<B: KvClient> EmbedDmlHost<'_, B> {
  /// Stages one row against every HNSW index of the table.
  ///
  /// A graph node is keyed by the stored handle, matching the backfill used by
  /// index build. Nothing reaches the graph here and no node is allocated: the
  /// staged mutations allocate their nodes through the persisted mapping only
  /// when they are applied after the owning transaction commits.
  pub(super) fn maintain_hnsw(
    &mut self,
    event: DmlEvent,
    handle: &Handle,
    old_handle: Option<&Handle>,
    img: &RowImage,
    col_pos_li: &[(ColId, usize)],
  ) {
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
    let buffer = Rc::clone(&self.bridge.hnsw_pending);
    for (key, col_id) in entry_li {
      // A primary-key change writes a new node; the old node must be removed
      // or a later delete would only tombstone the new one.
      if let Some(old_handle) = old_handle
        && old_handle != handle
      {
        buffer.borrow_mut().push(HnswPending {
          key,
          target: HnswTarget::Bind(old_handle.clone()),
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
        buffer.borrow_mut().push(HnswPending {
          key,
          target: HnswTarget::Bind(handle.clone()),
          action,
        });
      }
    }
  }
}

/// Applies every staged HNSW mutation after the owning transaction committed.
///
/// A failed graph write cannot roll back a durable base-table commit, so the
/// failure is reported instead of silently leaving a divergence. A mutation
/// whose index registry entry is held out of the map by a concurrent task (a
/// sibling flush or the startup mapping backfill) is awaited until the holder
/// returns, because the holder always re-inserts what it removed. Giving up
/// is reserved for an index the resident directory no longer owns: its graph
/// write is meaningless, so the mutations drop with a warning and the flush
/// stays a success. Every other give-up — the wait budget of the statement
/// expiring first — reports an error, which keeps the intent rows alive for
/// the recovery replay instead of deleting the only record of the mutation.
pub(crate) async fn flush_hnsw<B: KvClient>(
  engine: &EngineCtx<B>,
  pending: &Rc<RefCell<HnswBuffer>>,
  budget: TimeoutBudget,
) -> PgResult<()> {
  let staged_li = pending.borrow_mut().take();
  if staged_li.is_empty() {
    return Ok(());
  }
  let tier2 = &engine.tier2;
  let mut group_li = group_pending_li(staged_li);
  while !group_li.is_empty() {
    let mut retry_li = Vec::with_capacity(group_li.len());
    for group in group_li {
      let Some(mut entry) = tier2.hnsw_map.borrow_mut().remove(&group.key) else {
        retry_li.push(group);
        continue;
      };
      let outcome = apply_hnsw_group(&mut entry.index, &group, budget).await;
      // A registration that landed during the await window owns a newer
      // runtime entry, so it stays and this warmer entry is dropped; the
      // persisted delta rows make either entry equivalent for the next flush.
      tier2
        .hnsw_map
        .borrow_mut()
        .entry(group.key)
        .or_insert(entry);
      outcome.map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
    }
    if retry_li.is_empty() {
      return Ok(());
    }
    // The absent entries split by the resident directory: a dropped index
    // discards its mutations, a live index means a holder owns the entry and
    // the flush yields to let it return.
    let mut held_li = Vec::with_capacity(retry_li.len());
    for group in retry_li {
      if index_registered(engine, group.key) {
        held_li.push(group);
      } else {
        log::warn!(
          "hnsw flush dropped staged mutations of table {} index {}: the index is dropped",
          group.key.0,
          group.key.1
        );
      }
    }
    if held_li.is_empty() {
      return Ok(());
    }
    // Reporting the expiry instead of succeeding is what keeps the intent
    // rows: both commit callers clear them only behind a flush success.
    if let Some(kind) = budget.expired_kind(Instant::now()) {
      return Err(pg_error(
        SQLSTATE_INTERNAL_ERROR,
        format!("hnsw flush wait budget expired ({kind:?}); intents stay for replay"),
      ));
    }
    yield_now().await;
    group_li = held_li;
  }
  Ok(())
}

/// Whether the resident directory still owns one `(table, index)` pair.
///
/// The registry entry of a live index can only be out of the registry map
/// across another task's await window, so absence with the pair resident
/// means wait, while absence with the pair gone means a committed drop.
fn index_registered<B: KvClient>(engine: &EngineCtx<B>, key: HnswKey) -> bool {
  engine
    .catalog
    .dir
    .borrow()
    .table_by_id_any(TableId::new(key.0))
    .is_some_and(|table| table.meta.index(IndexId::new(key.1)).is_some())
}

/// Groups staged mutations by their index, keeping statement order inside one
/// group.
///
/// Group order decides nothing: two groups drive disjoint index prefixes, so
/// only the order inside a group (a tombstone and its replacement of the same
/// index) must survive.
fn group_pending_li(pending_li: Vec<HnswPending>) -> Vec<HnswGroup> {
  let mut group_li: Vec<HnswGroup> = Vec::new();
  for pending in pending_li {
    match group_li.iter_mut().find(|group| group.key == pending.key) {
      Some(group) => group.pending_li.push(pending),
      None => group_li.push(HnswGroup {
        key: pending.key,
        pending_li: vec![pending],
      }),
    }
  }
  group_li
}

/// Applies every staged mutation of one group and merges the touched nodes.
///
/// The merge runs only behind a vector write, exactly like the per-mutation
/// flush it replaces: a tombstone-only group leaves its queue row to the next
/// vector-driven merge of the same index.
async fn apply_hnsw_group<B: KvClient>(
  index: &mut KvHnswIndex<B>,
  group: &HnswGroup,
  budget: TimeoutBudget,
) -> Result<(), HnswError> {
  let mut put_n = 0_usize;
  for pending in &group.pending_li {
    match (&pending.target, &pending.action) {
      // A pre-mapping intent replays onto its bare node: the tombstone is
      // exact, and the vector write leaves the node unmapped exactly like the
      // pre-mapping era did, so the startup backfill adopts it.
      (HnswTarget::Legacy(node), HnswAction::Tombstone) => {
        index.mark_tombstone(*node, budget).await?;
      }
      (HnswTarget::Legacy(node), HnswAction::Put(vector)) => {
        index.put_node(*node, vector, &[], budget).await?;
        index.enqueue(*node, budget).await?;
        put_n += 1;
      }
      (HnswTarget::Bind(handle), HnswAction::Tombstone) => {
        tombstone_handle(index, handle, budget).await?;
      }
      (HnswTarget::Bind(handle), HnswAction::Put(vector)) => {
        let node = index.bind_node(handle, budget).await?;
        index.put_node(node, vector, &[], budget).await?;
        index.enqueue(node, budget).await?;
        put_n += 1;
      }
    }
  }
  if put_n == 0 {
    return Ok(());
  }
  while index.flush_delta(usize::MAX, budget).await? > 0 {}
  Ok(())
}

/// Tombstones the graph node of one handle without binding a new address.
///
/// A bound handle tombstones exactly its mapped node. An unbound handle can
/// still own a graph row written before the mapping rows existed; that legacy
/// shadow lives at the zero-salt hint and is cleaned only while it carries no
/// forward mapping row, because a mapped node belongs to whichever handle owns
/// the mapping and a bare hash hint must never tombstone it.
async fn tombstone_handle<B: KvClient>(
  index: &mut KvHnswIndex<B>,
  handle: &Handle,
  budget: TimeoutBudget,
) -> Result<(), HnswError> {
  if let Some(node) = index.node_of_handle(handle, budget).await? {
    return index.mark_tombstone(node, budget).await;
  }
  let hint = hnsw_node_id(handle);
  let probe = index.probe_mapping(hint, handle, budget).await?;
  if probe.graph_row && probe.handle.is_none() {
    index.mark_tombstone(hint, budget).await?;
  }
  Ok(())
}

/// Removes the intent rows of one batch whose graph writes already landed.
///
/// A failed delete is not fatal: the intents are idempotent and a later replay
/// rewrites the same nodes without changing the graph.
pub(crate) async fn clear_hnsw_intent_li<B: KvClient>(
  engine: &EngineCtx<B>,
  key_li: &[Vec<u8>],
  budget: TimeoutBudget,
) -> PgResult<()> {
  if key_li.is_empty() {
    return Ok(());
  }
  let mut txn = engine
    .begin_aux_txn(budget)
    .await
    .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
  for key in key_li {
    txn
      .delete(key)
      .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
  }
  txn
    .commit()
    .await
    .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
  Ok(())
}

/// Replays every pending HNSW intent of one database.
///
/// Called after the database directory and its indexes are resident. Intents
/// whose index no longer exists are dropped, and a decoded batch is applied in
/// key order so a tombstone and its replacement keep their statement order.
pub(crate) async fn replay_hnsw_intent_li<B: KvClient>(
  engine: &EngineCtx<B>,
  tenant_id: TenantId,
  db_id: DatabaseId,
  budget: TimeoutBudget,
) -> PgResult<()> {
  let begin = hnsw_intent_db_prefix(tenant_id.get(), db_id.get());
  let Some(end) = strinc(&begin) else {
    return Ok(());
  };
  let mut txn = engine
    .begin_aux_txn(budget)
    .await
    .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
  let pair_li = txn
    .scan(&begin, &end, u32::MAX)
    .await
    .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
  if pair_li.is_empty() {
    txn
      .rollback()
      .await
      .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
    return Ok(());
  }
  let mut buffer = HnswBuffer::default();
  let mut key_li = Vec::with_capacity(pair_li.len());
  for (key, raw) in pair_li {
    match decode_intent(&raw) {
      Some(pending) => buffer.push(pending),
      None => log::warn!("dropping malformed hnsw intent row"),
    }
    key_li.push(key);
  }
  let buffer = Rc::new(RefCell::new(buffer));
  flush_hnsw(engine, &buffer, budget).await?;
  for key in &key_li {
    txn
      .delete(key)
      .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
  }
  txn
    .commit()
    .await
    .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
  Ok(())
}
