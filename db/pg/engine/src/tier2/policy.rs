//! Row-security policy registry.

use anydb_spi_kv::KvStore;

use super::*;

/// Table-indexed persisted policy id registry avoiding full-catalog scans.
#[derive(Default)]
pub(crate) struct IndexedObjectIdMap {
  entries: ObjectIdMap,
  by_table: HashMap<u64, Vec<String>>,
}

impl IndexedObjectIdMap {
  pub(crate) fn get(&self, key: &(u64, String)) -> Option<&u64> {
    self.entries.get(key)
  }

  pub(crate) fn insert(&mut self, key: (u64, String), val: u64) -> Option<u64> {
    let (table_id, name) = key.clone();
    let prev = self.entries.insert(key, val);
    if prev.is_none() {
      self.by_table.entry(table_id).or_default().push(name);
    }
    prev
  }

  pub(crate) fn remove(&mut self, key: &(u64, String)) -> Option<u64> {
    let removed = self.entries.remove(key)?;
    super::state::remove_vec_entry(&mut self.by_table, key.0, &key.1);
    Some(removed)
  }

  pub(crate) fn ids_for_table(&self, table_id: u64) -> Vec<u64> {
    let Some(names) = self.by_table.get(&table_id) else {
      return Vec::new();
    };
    names
      .iter()
      .filter_map(|name| self.entries.get(&(table_id, name.clone())).copied())
      .collect()
  }

  pub(crate) fn take_table(&mut self, table_id: u64) -> Vec<u64> {
    let Some(names) = self.by_table.remove(&table_id) else {
      return Vec::new();
    };
    names
      .into_iter()
      .filter_map(|name| self.entries.remove(&(table_id, name)))
      .collect()
  }

  pub(crate) fn retain<F: FnMut(&(u64, String), &mut u64) -> bool>(&mut self, mut keep: F) {
    let by_table = &mut self.by_table;
    self.entries.retain(|k, v| {
      let ok = keep(k, v);
      if !ok {
        super::state::remove_vec_entry(by_table, k.0, &k.1);
      }
      ok
    });
  }
}

impl<B: KvStore + Clone + 'static> Tier2State<B> {
  /// Stores one row-security policy, replacing any previous entry with the same `id`.
  pub fn store_policy(&self, table_id: u64, policy: RlsPolicy) {
    let mut map = self.policy_map.borrow_mut();
    let entry = map.entry(table_id).or_default();
    entry.retain(|existing| existing.id != policy.id);
    entry.push(policy);
  }

  /// Looks up the persisted policy id for `(table_id, name)`.
  pub(crate) fn policy_id_of(&self, table_id: u64, name: &str) -> Option<u64> {
    self
      .policy_id_map
      .borrow()
      .get(&(table_id, name.to_owned()))
      .copied()
  }

  /// Records the persisted policy id for `(table_id, name)`.
  pub(crate) fn record_policy_id(&self, table_id: u64, name: &str, policy_id: u64) {
    self
      .policy_id_map
      .borrow_mut()
      .insert((table_id, name.to_owned()), policy_id);
  }

  /// Removes and returns the persisted policy id for `(table_id, name)`.
  pub(crate) fn take_policy_id(&self, table_id: u64, name: &str) -> Option<u64> {
    self
      .policy_id_map
      .borrow_mut()
      .remove(&(table_id, name.to_owned()))
  }

  /// Lists every persisted policy id owned by `table_id` without mutating state.
  pub(crate) fn policy_id_li_for_table(&self, table_id: u64) -> Vec<u64> {
    self.policy_id_map.borrow().ids_for_table(table_id)
  }

  /// Removes and returns every persisted policy id owned by `table_id`.
  pub(crate) fn take_table_policy_id_li(&self, table_id: u64) -> Vec<u64> {
    self.policy_id_map.borrow_mut().take_table(table_id)
  }

  /// Returns every `(policy_id, RlsPolicy)` currently stored for `table_id`.
  pub(crate) fn policy_li_for_table(&self, table_id: u64) -> Vec<RlsPolicy> {
    self
      .policy_map
      .borrow()
      .get(&table_id)
      .cloned()
      .unwrap_or_default()
  }

  /// Removes all RLS policies on `table_id` (or one matching policy identifier).
  pub fn drop_policy(&self, table_id: u64, id: Option<u64>) {
    let mut map = self.policy_map.borrow_mut();
    match id {
      None => {
        map.remove(&table_id);
      }
      Some(policy_id) => {
        if let Some(entry) = map.get_mut(&table_id) {
          entry.retain(|p| p.id != policy_id);
        }
      }
    }
  }
}
