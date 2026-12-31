//! Shared `(org)`, `(org, db)`, and `(org, db, schema)` reverse indexes for `TableKey`.

use core::hash::Hash;

use ihash::{HashMap, HashSet};

use crate::model::TableKey;

type DbScope = (u64, u64);
type SchemaScope = (u64, u64, u64);

pub(crate) fn remove_bucket_key<K: Eq + Hash>(
  map: &mut HashMap<K, HashSet<TableKey>>,
  scope: &K,
  key: &TableKey,
) {
  if let Some(set) = map.get_mut(scope) {
    set.remove(key);
    if set.is_empty() {
      map.remove(scope);
    }
  }
}

/// Secondary `(org)`, `(org, db)`, and `(org, db, schema)` reverse indexes
/// keeping scoped invalidation `O(K)` in the affected keys.
#[derive(Default)]
pub(crate) struct ScopeIndex {
  org: HashMap<u64, HashSet<TableKey>>,
  db: HashMap<DbScope, HashSet<TableKey>>,
  schema: HashMap<SchemaScope, HashSet<TableKey>>,
}

impl ScopeIndex {
  pub(crate) fn track(&mut self, key: TableKey) {
    self.org.entry(key.org_id).or_default().insert(key);
    self
      .db
      .entry((key.org_id, key.db_id))
      .or_default()
      .insert(key);
    self
      .schema
      .entry((key.org_id, key.db_id, key.schema_id))
      .or_default()
      .insert(key);
  }

  pub(crate) fn untrack(&mut self, key: TableKey) {
    remove_bucket_key(&mut self.org, &key.org_id, &key);
    remove_bucket_key(&mut self.db, &(key.org_id, key.db_id), &key);
    remove_bucket_key(
      &mut self.schema,
      &(key.org_id, key.db_id, key.schema_id),
      &key,
    );
  }

  pub(crate) fn take_schema(
    &mut self,
    org_id: u64,
    db_id: u64,
    schema_id: u64,
    mut on_key: impl FnMut(TableKey),
  ) {
    let Some(keys) = self.schema.remove(&(org_id, db_id, schema_id)) else {
      return;
    };
    for key in keys {
      remove_bucket_key(&mut self.org, &key.org_id, &key);
      remove_bucket_key(&mut self.db, &(key.org_id, key.db_id), &key);
      on_key(key);
    }
  }

  pub(crate) fn take_db(&mut self, org_id: u64, db_id: u64, mut on_key: impl FnMut(TableKey)) {
    let Some(keys) = self.db.remove(&(org_id, db_id)) else {
      return;
    };
    for key in keys {
      remove_bucket_key(&mut self.org, &key.org_id, &key);
      remove_bucket_key(
        &mut self.schema,
        &(key.org_id, key.db_id, key.schema_id),
        &key,
      );
      on_key(key);
    }
  }

  pub(crate) fn take_org(&mut self, org_id: u64, mut on_key: impl FnMut(TableKey)) {
    let Some(keys) = self.org.remove(&org_id) else {
      return;
    };
    for key in keys {
      remove_bucket_key(&mut self.db, &(key.org_id, key.db_id), &key);
      remove_bucket_key(
        &mut self.schema,
        &(key.org_id, key.db_id, key.schema_id),
        &key,
      );
      on_key(key);
    }
  }

  pub(crate) fn clear(&mut self) {
    self.org.clear();
    self.db.clear();
    self.schema.clear();
  }

  /// Returns `(org_buckets, db_buckets, schema_buckets)` in the secondary index.
  #[inline]
  #[must_use]
  pub(crate) fn bucket_counts(&self) -> (usize, usize, usize) {
    (self.org.len(), self.db.len(), self.schema.len())
  }

  /// Returns `(org_entries, db_entries, schema_entries)` across all secondary buckets.
  #[inline]
  #[must_use]
  pub(crate) fn entry_counts(&self) -> (usize, usize, usize) {
    (
      self.org.values().map(HashSet::len).sum(),
      self.db.values().map(HashSet::len).sum(),
      self.schema.values().map(HashSet::len).sum(),
    )
  }
}
