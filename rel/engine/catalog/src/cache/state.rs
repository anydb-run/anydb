//! Secondary O(k) invalidation indexes and tenant-isolated scope fences for [`CatalogCache`].

use std::hash::{Hash, Hasher};

use anydb_base::TableId;
use hipstr::LocalHipStr;
use ihash::{HashMap, HashSet};

use crate::{model::TableKey, scope_index::ScopeIndex};

/// Per-database scope key `(org_id, db_id)`.
type DbScope = (u64, u64);
/// Per-schema scope key `(org_id, db_id, schema_id)`.
pub(super) type NameScope = (u64, u64, u64);
/// Per-table-in-db scope key `(org_id, db_id, table_id)`.
type TableScope = (u64, u64, u64);
/// Per-table-in-schema scope key `(org_id, db_id, schema_id, table_id)`.
type TableSchemaScope = (u64, u64, u64, u64);

/// Generic scope-bucket set removing empty buckets automatically on deletion.
struct ScopeMap<K, V>(HashMap<K, HashSet<V>>);

impl<K, V> Default for ScopeMap<K, V> {
  fn default() -> Self {
    Self(HashMap::default())
  }
}

impl<K: Eq + Hash, V: Eq + Hash> ScopeMap<K, V> {
  #[inline]
  fn insert(&mut self, scope: K, val: V) {
    self.0.entry(scope).or_default().insert(val);
  }

  #[inline]
  fn remove(&mut self, scope: &K, val: &V) {
    if let Some(set) = self.0.get_mut(scope) {
      set.remove(val);
      if set.is_empty() {
        self.0.remove(scope);
      }
    }
  }

  #[inline]
  fn take(&mut self, scope: &K) -> Option<HashSet<V>> {
    self.0.remove(scope)
  }

  #[inline]
  fn clear(&mut self) {
    self.0.clear();
  }
}

/// Key inside the bounded table-name hint LRU.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct NameKey {
  pub(super) org_id: u64,
  pub(super) db_id: u64,
  pub(super) schema_id: u64,
  pub(super) name: LocalHipStr<'static>,
}

impl NameKey {
  #[inline]
  pub(super) fn new(org_id: u64, db_id: u64, schema_id: u64, name: &str) -> Self {
    Self {
      org_id,
      db_id,
      schema_id,
      name: LocalHipStr::from(name),
    }
  }
}

impl Hash for NameKey {
  #[inline]
  fn hash<H: Hasher>(&self, state: &mut H) {
    (self.org_id, self.db_id, self.schema_id, self.name.as_str()).hash(state);
  }
}

/// Secondary indexes mapping org/db/schema/table scopes to resident `TableKey`s.
#[derive(Default)]
pub(super) struct EntryIndex {
  scopes: ScopeIndex,
  table: ScopeMap<TableScope, TableKey>,
}

impl EntryIndex {
  pub(super) fn track(&mut self, key: TableKey) {
    self.scopes.track(key);
    self
      .table
      .insert((key.org_id, key.db_id, key.table_id), key);
  }

  pub(super) fn untrack(&mut self, key: TableKey) {
    self.scopes.untrack(key);
    self
      .table
      .remove(&(key.org_id, key.db_id, key.table_id), &key);
  }

  pub(super) fn take_schema(
    &mut self,
    org_id: u64,
    db_id: u64,
    schema_id: u64,
    mut on_key: impl FnMut(TableKey),
  ) {
    let table = &mut self.table;
    self.scopes.take_schema(org_id, db_id, schema_id, |key| {
      table.remove(&(key.org_id, key.db_id, key.table_id), &key);
      on_key(key);
    });
  }

  pub(super) fn take_db(&mut self, org_id: u64, db_id: u64, mut on_key: impl FnMut(TableKey)) {
    let table = &mut self.table;
    self.scopes.take_db(org_id, db_id, |key| {
      table.remove(&(key.org_id, key.db_id, key.table_id), &key);
      on_key(key);
    });
  }

  pub(super) fn take_org(&mut self, org_id: u64, mut on_key: impl FnMut(TableKey)) {
    let table = &mut self.table;
    self.scopes.take_org(org_id, |key| {
      table.remove(&(key.org_id, key.db_id, key.table_id), &key);
      on_key(key);
    });
  }

  pub(super) fn take_table(
    &mut self,
    org_id: u64,
    db_id: u64,
    table_id: u64,
    mut on_key: impl FnMut(TableKey),
  ) {
    let Some(keys) = self.table.take(&(org_id, db_id, table_id)) else {
      return;
    };
    for key in keys {
      self.scopes.untrack(key);
      on_key(key);
    }
  }

  pub(super) fn clear(&mut self) {
    self.scopes.clear();
    self.table.clear();
  }
}

/// Slot payload pairing one tracked `NameKey` with its active kind state.
struct NameSlot {
  key: NameKey,
  kind: Option<Option<TableId>>,
}

#[inline]
const fn slot_table_key(key: &NameKey, slot_id: u64) -> TableKey {
  TableKey {
    org_id: key.org_id,
    db_id: key.db_id,
    schema_id: key.schema_id,
    table_id: slot_id,
  }
}

/// Hint-specific buckets and slot ownership shared between eviction and invalidation.
#[derive(Default)]
struct NameEntries {
  slots: Vec<Option<NameSlot>>,
  free: Vec<usize>,
  by_key: HashMap<NameKey, u64>,
  table_schema: ScopeMap<TableSchemaScope, u64>,
  table_db: ScopeMap<TableScope, u64>,
  absent_schema: ScopeMap<NameScope, u64>,
  absent_db: ScopeMap<DbScope, u64>,
}

impl NameEntries {
  fn alloc_slot(&mut self, key: &NameKey, hint: Option<TableId>) -> u64 {
    let slot = NameSlot {
      key: key.clone(),
      kind: Some(hint),
    };
    let idx = if let Some(idx) = self.free.pop() {
      if let Some(entry) = self.slots.get_mut(idx) {
        *entry = Some(slot);
      }
      idx
    } else {
      let idx = self.slots.len();
      self.slots.push(Some(slot));
      idx
    };
    let slot_id = idx as u64;
    self.by_key.insert(key.clone(), slot_id);
    slot_id
  }

  fn slot_mut(&mut self, slot_id: u64) -> Option<&mut NameSlot> {
    let idx = usize::try_from(slot_id).ok()?;
    self.slots.get_mut(idx)?.as_mut()
  }

  fn track_kind_slot(&mut self, slot_id: u64, key: &NameKey, hint: Option<TableId>) {
    match hint {
      Some(id) => {
        self
          .table_schema
          .insert((key.org_id, key.db_id, key.schema_id, id.get()), slot_id);
        self
          .table_db
          .insert((key.org_id, key.db_id, id.get()), slot_id);
      }
      None => {
        self
          .absent_schema
          .insert((key.org_id, key.db_id, key.schema_id), slot_id);
        self.absent_db.insert((key.org_id, key.db_id), slot_id);
      }
    }
  }

  fn untrack_kind_slot(&mut self, slot_id: u64, key: &NameKey, hint: Option<TableId>) {
    match hint {
      Some(id) => {
        self
          .table_schema
          .remove(&(key.org_id, key.db_id, key.schema_id, id.get()), &slot_id);
        self
          .table_db
          .remove(&(key.org_id, key.db_id, id.get()), &slot_id);
      }
      None => {
        self
          .absent_schema
          .remove(&(key.org_id, key.db_id, key.schema_id), &slot_id);
        self.absent_db.remove(&(key.org_id, key.db_id), &slot_id);
      }
    }
  }

  fn set_kind_slot(&mut self, slot_id: u64, key: &NameKey, hint: Option<TableId>) {
    let Some(slot) = self.slot_mut(slot_id) else {
      return;
    };
    let prev = slot.kind;
    if prev == Some(hint) {
      return;
    }
    slot.kind = Some(hint);
    if let Some(old_hint) = prev {
      self.untrack_kind_slot(slot_id, key, old_hint);
    }
    self.track_kind_slot(slot_id, key, hint);
  }

  fn clear_kind_slot(&mut self, slot_id: u64, key: &NameKey, hint: Option<TableId>) {
    let Some(slot) = self.slot_mut(slot_id) else {
      return;
    };
    let tracked = slot.kind.take().unwrap_or(hint);
    self.untrack_kind_slot(slot_id, key, tracked);
  }

  fn take_slot_inner(&mut self, slot_id: u64) -> Option<NameKey> {
    let idx = usize::try_from(slot_id).ok()?;
    let slot = self.slots.get_mut(idx)?.take()?;
    self.free.push(idx);
    self.by_key.remove(&slot.key);
    if let Some(hint) = slot.kind {
      self.untrack_kind_slot(slot_id, &slot.key, hint);
    }
    Some(slot.key)
  }

  fn drain_slots(
    &mut self,
    scopes: &mut ScopeIndex,
    ids: Option<HashSet<u64>>,
    out: &mut Vec<NameKey>,
  ) {
    let Some(ids) = ids else {
      return;
    };
    for slot_id in ids {
      if let Some(key) = self.take_slot_inner(slot_id) {
        scopes.untrack(slot_table_key(&key, slot_id));
        out.push(key);
      }
    }
  }

  fn clear(&mut self) {
    self.slots.clear();
    self.free.clear();
    self.by_key.clear();
    self.table_schema.clear();
    self.table_db.clear();
    self.absent_schema.clear();
    self.absent_db.clear();
  }
}

/// Secondary indexes mapping org/db/schema/table scopes to resident `NameKey`s.
#[derive(Default)]
pub(super) struct NameIndex {
  scopes: ScopeIndex,
  entries: NameEntries,
}

impl NameIndex {
  pub(super) fn track(&mut self, key: &NameKey, hint: Option<TableId>) {
    if let Some(&slot_id) = self.entries.by_key.get(key) {
      self.entries.set_kind_slot(slot_id, key, hint);
      return;
    }
    let slot_id = self.entries.alloc_slot(key, hint);
    self.scopes.track(slot_table_key(key, slot_id));
    self.entries.track_kind_slot(slot_id, key, hint);
  }

  pub(super) fn track_kind(&mut self, key: &NameKey, hint: Option<TableId>) {
    let Some(&slot_id) = self.entries.by_key.get(key) else {
      return;
    };
    self.entries.set_kind_slot(slot_id, key, hint);
  }

  pub(super) fn untrack(&mut self, key: &NameKey, _hint: Option<TableId>) {
    let Some(&slot_id) = self.entries.by_key.get(key) else {
      return;
    };
    if let Some(removed) = self.entries.take_slot_inner(slot_id) {
      self.scopes.untrack(slot_table_key(&removed, slot_id));
    }
  }

  pub(super) fn untrack_kind(&mut self, key: &NameKey, hint: Option<TableId>) {
    let Some(&slot_id) = self.entries.by_key.get(key) else {
      return;
    };
    self.entries.clear_kind_slot(slot_id, key, hint);
  }

  pub(super) fn take_schema(&mut self, org_id: u64, db_id: u64, schema_id: u64) -> Vec<NameKey> {
    let mut out = Vec::new();
    let entries = &mut self.entries;
    self.scopes.take_schema(org_id, db_id, schema_id, |tk| {
      if let Some(key) = entries.take_slot_inner(tk.table_id) {
        out.push(key);
      }
    });
    out
  }

  pub(super) fn take_db(&mut self, org_id: u64, db_id: u64) -> Vec<NameKey> {
    let mut out = Vec::new();
    let entries = &mut self.entries;
    self.scopes.take_db(org_id, db_id, |tk| {
      if let Some(key) = entries.take_slot_inner(tk.table_id) {
        out.push(key);
      }
    });
    out
  }

  pub(super) fn take_org(&mut self, org_id: u64) -> Vec<NameKey> {
    let mut out = Vec::new();
    let entries = &mut self.entries;
    self.scopes.take_org(org_id, |tk| {
      if let Some(key) = entries.take_slot_inner(tk.table_id) {
        out.push(key);
      }
    });
    out
  }

  pub(super) fn take_table_in_schema(
    &mut self,
    org_id: u64,
    db_id: u64,
    schema_id: u64,
    table_id: u64,
  ) -> Vec<NameKey> {
    let mut out = Vec::new();
    let table_ids = self
      .entries
      .table_schema
      .take(&(org_id, db_id, schema_id, table_id));
    self
      .entries
      .drain_slots(&mut self.scopes, table_ids, &mut out);
    let absent_ids = self.entries.absent_schema.take(&(org_id, db_id, schema_id));
    self
      .entries
      .drain_slots(&mut self.scopes, absent_ids, &mut out);
    out
  }

  pub(super) fn take_table_in_db(
    &mut self,
    org_id: u64,
    db_id: u64,
    table_id: u64,
  ) -> Vec<NameKey> {
    let mut out = Vec::new();
    let table_ids = self.entries.table_db.take(&(org_id, db_id, table_id));
    self
      .entries
      .drain_slots(&mut self.scopes, table_ids, &mut out);
    let absent_ids = self.entries.absent_db.take(&(org_id, db_id));
    self
      .entries
      .drain_slots(&mut self.scopes, absent_ids, &mut out);
    out
  }

  pub(super) fn untrack_with_hint(&mut self, key: &NameKey, hint: Option<TableId>) {
    self.untrack(key, hint);
  }

  pub(super) fn clear(&mut self) {
    self.scopes.clear();
    self.entries.clear();
  }
}
