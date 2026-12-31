//! Transaction-local GIN mutation and registration staging buffer.

use super::*;

/// One staged GIN mutation applied after its SQL transaction commits.
pub(crate) enum GinOp {
  /// Index or replace the raw text of one indexed document.
  Upsert {
    /// Parent logical table identifier.
    table_id: u64,
    /// Row handle.
    handle: Handle,
    /// Indexed column values captured at statement time.
    text_li: Vec<(ColId, String)>,
  },
  /// Remove one document from every GIN index of a table.
  Delete {
    /// Parent logical table identifier.
    table_id: u64,
    /// Row handle.
    handle: Handle,
  },
}

/// Document-number context of one GIN write.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct GinWriteCtx {
  /// Org owning the document sequence.
  pub org_id: OrgId,
  /// Database owning the document sequence.
  pub db_id: DatabaseId,
  /// Physical millisecond part (`tso_physical_ms`) of the statement TSO.
  ///
  /// Both GIN delta generations and adaptive allocator refill cooldowns read
  /// from this TSO rather than a local wall clock.
  pub tso_ms: u64,
  /// Statement budget bounding the sequence refill and index writes.
  pub budget: TimeoutBudget,
}

/// Adapts the core auto-increment cache to the GIN document sequence.
pub(crate) struct GinDocAllocator<'a, B: KvStore + Clone + 'static>(&'a AutoIdCache<B>);

impl<'a, B: KvStore + Clone + 'static> GinDocAllocator<'a, B> {
  /// Binds the adapter to one per-core cache.
  #[inline]
  pub(crate) fn new(cache: &'a AutoIdCache<B>) -> Self {
    Self(cache)
  }
}

impl<B: KvStore + Clone + 'static> GinDocAlloc for GinDocAllocator<'_, B> {
  async fn next_doc_id(
    &self,
    key: GinDocKey,
    now_ms: u64,
    budget: TimeoutBudget,
  ) -> GinResult<u64> {
    let cache = &self.0.0;
    GinDocAlloc::next_doc_id(cache, key, now_ms, budget).await
  }
}

/// Descriptor for registering a named Sharded GIN index.
pub(crate) struct GinSpec {
  /// Parent logical table identifier.
  pub table_id: u64,
  /// Index identifier.
  pub index_id: u64,
  /// Physical table identifier.
  pub phys_table_id: i64,
  /// Indexed column identifier.
  pub col_id: ColId,
  /// Tokenizer configuration.
  pub tokenizer: TsConfig,
  /// Whether the column value is raw text tokenized by `tokenizer`.
  pub expression: bool,
  /// Index name for `DROP INDEX`.
  pub index_name: String,
}

/// Builds a GIN upsert op when the row touches at least one indexed column.
pub(super) fn build_gin_upsert_op(
  col_li: &[ColId],
  table_id: u64,
  handle: &Handle,
  row: &[OwnedDatum],
  col_pos_li: &[(ColId, usize)],
) -> Option<GinOp> {
  if col_li.is_empty() {
    return None;
  }
  let mut text_li = Vec::with_capacity(col_li.len());
  for (col_id, ord) in col_pos_li {
    if !col_li.contains(col_id) {
      continue;
    }
    match row.get(*ord) {
      Some(OwnedDatum::Text(text)) => text_li.push((*col_id, text.to_string())),
      Some(OwnedDatum::TsVector(vector)) => {
        if let Ok(decoded) = TsVector::decode(vector.as_bytes()) {
          text_li.push((*col_id, decoded.to_string()));
        }
      }
      _ => {}
    }
  }
  (!text_li.is_empty()).then(|| GinOp::Upsert {
    table_id,
    handle: handle.clone(),
    text_li,
  })
}

/// One uncommitted GIN index registration staged in the owning transaction.
pub(crate) type StagedGinEntry = (GinKey, GinEntry);

/// Transaction commit payload drained from [`GinPending`].
pub(crate) type GinCommitBatch = (Vec<GinOp>, Vec<StagedGinEntry>);

/// Secondary `table_id -> (index_id, staged position)` index map.
type StagedRowOffsets = HashMap<u64, Vec<(u64, usize)>>;

/// Transaction-local GIN mutations discarded on rollback and applied on commit.
#[derive(Default)]
pub(crate) struct GinPending {
  /// Mutations in statement order.
  op_li: Vec<GinOp>,
  /// Uncommitted GIN index registrations kept private until `COMMIT`.
  staged_gin: Vec<StagedGinEntry>,
  /// Secondary `table_id -> (index_id, staged position)` index.
  ///
  /// Keeps `has_staged_gin`, partition alias staging and rollback cleanup
  /// O(entries of one table) instead of O(entries of the transaction).
  staged_by_table: StagedRowOffsets,
  /// Savepoint name, `op_li` length, and `staged_gin` length at creation.
  savepoint_li: Vec<(String, usize, usize)>,
}

impl GinPending {
  /// Appends one staged registration and records its table index row.
  fn push_staged(&mut self, entry: StagedGinEntry) {
    let (table_id, index_id) = entry.0;
    let pos = self.staged_gin.len();
    self.staged_gin.push(entry);
    self
      .staged_by_table
      .entry(table_id)
      .or_default()
      .push((index_id, pos));
  }

  /// Drops staged registrations beyond `new_len` together with their index rows.
  fn truncate_staged(&mut self, new_len: usize) {
    if new_len >= self.staged_gin.len() {
      return;
    }
    self.staged_gin.truncate(new_len);
    self.staged_by_table.retain(|_, li| {
      li.retain(|(_, pos)| *pos < new_len);
      !li.is_empty()
    });
  }

  /// Staged `(index_id, entry)` pairs of one logical table.
  fn staged_of_table(&self, table_id: u64) -> impl Iterator<Item = (u64, &GinEntry)> + '_ {
    self
      .staged_by_table
      .get(&table_id)
      .into_iter()
      .flat_map(|li| li.iter())
      .filter_map(|&(index_id, pos)| self.staged_gin.get(pos).map(|(_, entry)| (index_id, entry)))
  }

  /// Stages one uncommitted GIN index registration inside this transaction.
  pub(crate) fn stage_gin(&mut self, entry: StagedGinEntry) {
    self.push_staged(entry);
  }

  /// Whether `table_id` has any uncommitted GIN index staged in this transaction.
  pub(crate) fn has_staged_gin(&self, table_id: u64) -> bool {
    self.staged_by_table.contains_key(&table_id)
  }

  /// Uncommitted GIN entries staged in this transaction.
  pub(crate) fn staged_entries(&self) -> &[StagedGinEntry] {
    &self.staged_gin
  }

  /// Stages child-keyed aliases for any uncommitted parent GIN index on `root`.
  pub(crate) fn stage_partition_aliases(&mut self, child: &TableMeta, root: &TableMeta) {
    let parent_id = root.table_id.get();
    let child_id = child.table_id.get();
    let child_index_li: Vec<u64> = self
      .staged_by_table
      .get(&child_id)
      .into_iter()
      .flatten()
      .map(|&(index_id, _)| index_id)
      .collect();
    let specs: Vec<GinSpec> = self
      .staged_of_table(parent_id)
      .filter(|(index_id, _)| !child_index_li.contains(index_id))
      .filter_map(|(index_id, entry)| {
        let parent_col = root.column(entry.col_id)?;
        let child_col = child
          .column_li
          .iter()
          .find(|column| !column.dropped && column.name.as_str() == parent_col.name.as_str())?;
        Some(GinSpec {
          table_id: child_id,
          index_id,
          phys_table_id: entry.phys_table_id,
          col_id: child_col.col_id,
          tokenizer: entry.tokenizer,
          expression: entry.expression,
          index_name: entry.index_name.clone(),
        })
      })
      .collect();
    for spec in specs {
      if let Ok(pair) = super::search::build_gin_entry(spec) {
        self.push_staged(pair);
      }
    }
  }

  /// Captures the indexed text of one row without touching the shared index.
  pub(crate) fn stage_upsert<B: KvStore + Clone + 'static>(
    &mut self,
    tier2: &Tier2State<B>,
    table_id: u64,
    handle: &Handle,
    row: &[OwnedDatum],
    col_pos_li: &[(ColId, usize)],
  ) {
    let mut col_li = tier2.gin_col_id_li(table_id);
    for (_, entry) in self.staged_of_table(table_id) {
      if !col_li.contains(&entry.col_id) {
        col_li.push(entry.col_id);
      }
    }
    if let Some(op) = build_gin_upsert_op(&col_li, table_id, handle, row, col_pos_li) {
      self.op_li.push(op);
    }
  }

  /// Stages removal of one document handle from every GIN index of a table.
  pub(crate) fn stage_delete<B: KvStore + Clone + 'static>(
    &mut self,
    tier2: &Tier2State<B>,
    table_id: u64,
    handle: &Handle,
  ) {
    if tier2.has_gin(table_id) || self.has_staged_gin(table_id) {
      self.op_li.push(GinOp::Delete {
        table_id,
        handle: handle.clone(),
      });
    }
  }

  /// Records a savepoint at the current mutation and staged-index lengths.
  pub(crate) fn savepoint(&mut self, name: &str) {
    self
      .savepoint_li
      .push((String::from(name), self.op_li.len(), self.staged_gin.len()));
  }

  /// Releases a savepoint and every nested savepoint, keeping their mutations.
  pub(crate) fn release(&mut self, name: &str) {
    if let Some(idx) = self
      .savepoint_li
      .iter()
      .rposition(|(existing, ..)| existing == name)
    {
      self.savepoint_li.truncate(idx);
    }
  }

  /// Discards mutations and staged GIN registrations after the named savepoint.
  pub(crate) fn rollback_to(&mut self, name: &str) {
    if let Some(idx) = self
      .savepoint_li
      .iter()
      .rposition(|(existing, ..)| existing == name)
    {
      let (_, op_len, spec_len) = self.savepoint_li[idx];
      self.op_li.truncate(op_len);
      self.truncate_staged(spec_len);
      self.savepoint_li.truncate(idx + 1);
    }
  }

  /// Whether no mutation or staged GIN registration is buffered.
  #[inline]
  pub(crate) fn is_empty(&self) -> bool {
    self.op_li.is_empty() && self.staged_gin.is_empty()
  }

  /// Drops every pending mutation and staged GIN registration without publishing.
  pub(crate) fn clear(&mut self) {
    self.op_li.clear();
    self.staged_gin.clear();
    self.staged_by_table.clear();
    self.savepoint_li.clear();
  }

  /// Takes every pending mutation while keeping staged GIN registrations until commit.
  pub(crate) fn take(&mut self) -> Vec<GinOp> {
    for (_, op_len, _) in &mut self.savepoint_li {
      *op_len = 0;
    }
    take(&mut self.op_li)
  }

  /// Takes every pending mutation and staged GIN registration, leaving the buffer empty.
  pub(crate) fn take_all(&mut self) -> GinCommitBatch {
    self.savepoint_li.clear();
    self.staged_by_table.clear();
    (take(&mut self.op_li), take(&mut self.staged_gin))
  }
}
