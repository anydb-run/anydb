//! Transaction-scoped cache of verified and `KEY SHARE`-locked FK parent keys.

use core::cmp::Ordering;
use std::rc::Rc;

use anydb_base::{ColId, OwnedDatum, TableId};
use anydb_catalog::TableMeta;
use anydb_exec::cmp_datum;
use anydb_index::{IndexKeyBuf, encode_key_col_into};
use ihash::HashMap;

use super::{coerce_for_lookup, col_value};
use crate::sql::plane::SavepointStack;

/// Key identifying one verified parent key in [`FkRefCache`].
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) struct FkCacheKey {
  pub(crate) parent_table_id: TableId,
  pub(crate) ref_col_li: Vec<ColId>,
  pub(crate) encoded_val: Vec<u8>,
}

/// Encodes `val_li` against `parent_meta`'s `ref_col_li` into canonical
/// memcomparable key bytes for cache lookup and invalidation.
pub(crate) fn encode_fk_cache_val(
  parent_meta: &TableMeta,
  ref_col_li: &[ColId],
  val_li: &[OwnedDatum],
) -> Option<Vec<u8>> {
  if ref_col_li.len() != val_li.len() {
    return None;
  }
  let mut key_buf = IndexKeyBuf::new();
  for (col_id, val) in ref_col_li.iter().zip(val_li) {
    let col = parent_meta.column(*col_id)?;
    let coerced = coerce_for_lookup(col, val.clone()).ok()?;
    encode_key_col_into(coerced.as_datum(), &mut key_buf).ok()?;
  }
  Some(key_buf.into_vec())
}

/// Maximum cached parent keys in one transaction (`GV8_11`).
const MAX_FK_CACHE_ENTRIES: usize = 8192;
/// Maximum total heap byte footprint of cached keys in one transaction (`GV8_11`).
const MAX_FK_CACHE_BYTES: usize = 4 * 1024 * 1024;

fn key_heap_bytes(key: &FkCacheKey) -> usize {
  size_of::<FkCacheKey>() + key.ref_col_li.len() * size_of::<ColId>() + key.encoded_val.len()
}

/// Transaction-scoped cache of verified & `KEY SHARE`-locked FK parent keys.
///
/// Entries are invalidated on parent row mutation/delete within the same
/// transaction, rolled back via savepoint undo watermarks, and cleared on
/// transaction commit, abort, rollback, or DDL.
#[derive(Default)]
pub(crate) struct FkRefCache {
  entries: HashMap<Rc<FkCacheKey>, i64>,
  entry_bytes: usize,
  parent_col_sets: HashMap<TableId, Vec<Vec<ColId>>>,
  /// One logical parent per leaf, or None if the leaf is also referenced directly.
  phys_parent: HashMap<i64, Option<TableId>>,
  undo_li: Vec<Rc<FkCacheKey>>,
  undo_bytes: usize,
  savepoint_li: SavepointStack<usize>,
}

impl FkRefCache {
  /// Returns `true` when `key` is already verified and `KEY SHARE`-locked in
  /// the active transaction.
  #[inline]
  pub(crate) fn contains(&self, key: &FkCacheKey) -> bool {
    self.entries.contains_key(key)
  }

  /// Records a verified and `KEY SHARE`-locked parent key living in `phys_table_id`.
  pub(crate) fn insert(&mut self, key: FkCacheKey, phys_table_id: i64) {
    if self.entries.contains_key(&key) {
      return;
    }
    let bytes = key_heap_bytes(&key);
    let undo_active = !self.savepoint_li.is_empty();
    if self.entries.len() >= MAX_FK_CACHE_ENTRIES
      || self.entry_bytes.saturating_add(bytes) > MAX_FK_CACHE_BYTES
      || (undo_active
        && (self.undo_li.len() >= MAX_FK_CACHE_ENTRIES
          || self
            .undo_bytes
            .saturating_add(self.entry_bytes)
            .saturating_add(bytes)
            > MAX_FK_CACHE_BYTES))
    {
      // Skip caching above budget; FK checks fall back safely to authoritative KEY SHARE probes.
      return;
    }
    let col_sets = self.parent_col_sets.entry(key.parent_table_id).or_default();
    if !col_sets.iter().any(|existing| existing == &key.ref_col_li) {
      col_sets.push(key.ref_col_li.clone());
    }
    let parent = Some(key.parent_table_id);
    let source = self.phys_parent.entry(phys_table_id).or_insert(parent);
    if *source != parent {
      *source = None;
    }
    let shared_key = Rc::new(key);
    if undo_active {
      self.undo_bytes = self.undo_bytes.saturating_add(bytes);
      self.undo_li.push(Rc::clone(&shared_key));
    }
    self.entry_bytes = self.entry_bytes.saturating_add(bytes);
    self.entries.insert(shared_key, phys_table_id);
  }

  /// Invalidates cached parent keys affected by a `DELETE` or `UPDATE` on `table`.
  pub(crate) fn invalidate_parent_row(
    &mut self,
    table: &TableMeta,
    store_meta: &TableMeta,
    old_row: &[(ColId, OwnedDatum)],
    new_row: Option<&[(ColId, OwnedDatum)]>,
  ) {
    if self.entries.is_empty() {
      return;
    }
    // A partition and a direct reference to its leaf can name the same row
    // with different table and column ids. Invalidate that leaf as a unit.
    let phys = store_meta.phys_table_id;
    if self
      .phys_parent
      .get(&phys)
      .is_some_and(|owner| *owner != Some(table.table_id))
    {
      let mut bytes = &mut self.entry_bytes;
      self.entries.retain(|key, entry_phys| {
        if *entry_phys == phys {
          *bytes = bytes.saturating_sub(key_heap_bytes(key));
          false
        } else {
          true
        }
      });
      self.phys_parent.remove(&phys);
      return;
    }
    if let Some(col_set_li) = self.parent_col_sets.get(&table.table_id) {
      for ref_col_li in col_set_li {
        let old_val_li: Vec<OwnedDatum> = ref_col_li
          .iter()
          .map(|cid| col_value(old_row, *cid))
          .collect();
        if old_val_li.iter().any(OwnedDatum::is_null) {
          continue;
        }
        if let Some(new_r) = new_row {
          let unchanged = ref_col_li
            .iter()
            .zip(&old_val_li)
            .all(|(cid, old)| cmp_datum(&col_value(new_r, *cid), old) == Ordering::Equal);
          if unchanged {
            continue;
          }
        }
        if let Some(encoded_val) = encode_fk_cache_val(table, ref_col_li, &old_val_li) {
          let probe = FkCacheKey {
            parent_table_id: table.table_id,
            ref_col_li: ref_col_li.clone(),
            encoded_val,
          };
          if let Some((removed, _)) = self.entries.remove_entry(&probe) {
            self.entry_bytes = self.entry_bytes.saturating_sub(key_heap_bytes(&removed));
          }
        }
      }
    }
  }

  /// Records a savepoint mark at the current undo log position.
  pub(crate) fn savepoint(&mut self, name: &str) {
    self.savepoint_li.push(name, self.undo_li.len());
  }

  /// Releases `name` and any savepoints nested inside it.
  pub(crate) fn release(&mut self, name: &str) {
    self.savepoint_li.release(name);
    if self.savepoint_li.is_empty() {
      self.undo_li.clear();
      self.undo_bytes = 0;
    }
  }

  /// Rolls back cache insertions recorded after `name` was established.
  pub(crate) fn rollback_to(&mut self, name: &str) {
    let Some(mark) = self.savepoint_li.rollback_to(name) else {
      // The storage rollback succeeded, but DDL may have cleared the cache's
      // watermark. Every entry since that clear is now untrusted.
      self.clear();
      return;
    };
    for key in self.undo_li.drain(mark..) {
      self.undo_bytes = self.undo_bytes.saturating_sub(key_heap_bytes(&key));
      if let Some((removed, _)) = self.entries.remove_entry(&key) {
        self.entry_bytes = self.entry_bytes.saturating_sub(key_heap_bytes(&removed));
      }
    }
    if self.entries.is_empty() {
      self.parent_col_sets.clear();
      self.phys_parent.clear();
    }
  }

  /// Clears all cached entries and savepoint state at transaction end or DDL.
  pub(crate) fn clear(&mut self) {
    self.entries.clear();
    self.entry_bytes = 0;
    self.parent_col_sets.clear();
    self.phys_parent.clear();
    self.undo_li.clear();
    self.undo_bytes = 0;
    self.savepoint_li.clear();
  }
}
