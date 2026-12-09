//! Declarative partition scheme registry and routing.

use super::*;

impl Tier2State {
  /// Registers a declarative `RANGE`, `LIST`, or `HASH` partition scheme for `table`.
  pub fn create_partition_scheme(
    &self,
    root: PartitionRoot<'_>,
    key_col_li: Vec<ColId>,
    key_kind_li: Vec<ValueKind>,
    strategy: PartitionStrategy,
  ) -> Result<(), String> {
    let PartitionRoot {
      tenant_id,
      db_id,
      table,
      root_table_id,
      root_phys_table_id,
    } = root;
    let cfg = SchemeCfg::new(
      table,
      root_table_id,
      root_phys_table_id,
      key_col_li.clone(),
      strategy,
    )
    .with_owner(tenant_id.get(), db_id.get())
    .with_key_kind_li(key_kind_li.clone());
    let scheme = PartitionScheme::new(cfg, Vec::new()).map_err(|err| err.to_string())?;
    self.part_map.borrow_mut().insert(
      part_key(tenant_id, db_id, table),
      PartitionEntry {
        dir: PartitionDirectory::new(scheme),
        tenant_id: tenant_id.get(),
        db_id: db_id.get(),
        root_table_id,
        root_phys_table_id,
        key_col_li,
        key_kind_li,
        strategy,
        child_li: Vec::new(),
      },
    );
    Ok(())
  }

  /// Attaches one child partition (`CREATE TABLE child PARTITION OF parent ...`).
  pub fn attach_partition(
    &self,
    root: PartitionRoot<'_>,
    child: PartitionChild,
  ) -> Result<(), String> {
    let PartitionRoot {
      tenant_id,
      db_id,
      table: parent,
      ..
    } = root;
    let PartitionChild {
      name: child_name,
      table_id: child_table_id,
      phys_table_id: child_phys_table_id,
      bound,
    } = child;
    let mut map = self.part_map.borrow_mut();
    let entry = map
      .get_mut(&part_key(tenant_id, db_id, parent))
      .ok_or_else(|| format!("table \"{parent}\" is not partitioned"))?;
    let meta = PartitionMeta::new(child_name.clone(), child_table_id, child_phys_table_id)
      .with_tier_policy(TierPolicy::HOT_ONLY);
    entry
      .child_li
      .retain(|(n, ..)| !n.eq_ignore_ascii_case(&child_name));
    entry.child_li.push((child_name, meta, bound));
    rebuild_partition_dir(parent, entry)
  }

  /// Detaches a dropped child partition from any parent scheme referencing it.
  pub fn detach_partition_child(&self, tenant_id: TenantId, db_id: DatabaseId, child_name: &str) {
    let _ = self.detach_partition_child_parent(tenant_id, db_id, child_name);
  }

  /// Detaches a dropped child partition and returns the parent's `root_table_id`
  /// when a parent scheme changed.
  pub(crate) fn detach_partition_child_parent(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    child_name: &str,
  ) -> Option<u64> {
    let mut map = self.part_map.borrow_mut();
    let lower = child_name.to_ascii_lowercase();
    let mut touched = Vec::new();
    let mut parent_id = None;
    for ((tid, db, parent), entry) in map.iter_mut() {
      if *tid != tenant_id || *db != db_id {
        continue;
      }
      let before = entry.child_li.len();
      entry
        .child_li
        .retain(|(name, ..)| !name.eq_ignore_ascii_case(child_name));
      if entry.child_li.len() != before {
        parent_id = Some(entry.root_table_id);
        touched.push(parent.clone());
      }
    }
    for parent in touched {
      if let Some(entry) = map.get_mut(&(tenant_id, db_id, parent.clone()))
        && let Err(err) = rebuild_partition_dir(&parent, entry)
      {
        log::warn!("failed to rebuild partition directory for {parent}: {err}");
      }
    }
    let _ = map.remove(&(tenant_id, db_id, lower));
    parent_id
  }

  /// Updates partition scheme names after `ALTER TABLE ... RENAME TO`.
  pub(crate) fn rename_partition_table(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    old_name: &str,
    new_name: &str,
  ) {
    let mut map = self.part_map.borrow_mut();
    let old_key = part_key(tenant_id, db_id, old_name);
    let new_key = part_key(tenant_id, db_id, new_name);
    if let Some(entry) = map.remove(&old_key) {
      map.insert(new_key, entry);
    }
    let mut touched = Vec::new();
    for ((tid, db, parent), entry) in map.iter_mut() {
      if *tid != tenant_id || *db != db_id {
        continue;
      }
      let mut changed = false;
      for (cname, meta, _) in &mut entry.child_li {
        if cname.eq_ignore_ascii_case(old_name) {
          *cname = new_name.to_owned();
          meta.name = LocalHipStr::from(new_name);
          changed = true;
        }
      }
      if changed {
        touched.push(parent.clone());
      }
    }
    for parent in touched {
      if let Some(entry) = map.get_mut(&(tenant_id, db_id, parent.clone()))
        && let Err(err) = rebuild_partition_dir(&parent, entry)
      {
        log::warn!("failed to rebuild partition directory for {parent}: {err}");
      }
    }
  }

  /// Restores a persisted partition snapshot losslessly, preserving `schema_epoch`,
  /// `PartitionState`, `TierPolicy`, and `key_kind_li`.
  pub(crate) fn restore_partition_snapshot(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    part: &PartEntrySnapshot,
  ) -> Result<(), String> {
    let part_li: Vec<Partition> = part
      .child_li
      .iter()
      .map(|(_, meta, bound)| Partition::new(meta.clone(), bound.clone()))
      .collect();
    let cfg = SchemeCfg::new(
      part.parent.as_str(),
      part.root_table_id,
      part.root_phys_table_id,
      part.key_col_li.clone(),
      part.strategy,
    )
    .with_owner(tenant_id.get(), db_id.get())
    .with_key_kind_li(part.key_kind_li.clone());
    let mut scheme = PartitionScheme::new(cfg, part_li).map_err(|err| err.to_string())?;
    scheme.schema_epoch = part.schema_epoch;
    self.part_map.borrow_mut().insert(
      part_key(tenant_id, db_id, &part.parent),
      PartitionEntry {
        dir: PartitionDirectory::new(scheme),
        tenant_id: tenant_id.get(),
        db_id: db_id.get(),
        root_table_id: part.root_table_id,
        root_phys_table_id: part.root_phys_table_id,
        key_col_li: part.key_col_li.clone(),
        key_kind_li: part.key_kind_li.clone(),
        strategy: part.strategy,
        child_li: part.child_li.clone(),
      },
    );
    Ok(())
  }

  /// Clones the full multi-level partition directory rooted at `parent`.
  pub(crate) fn partition_tree(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    parent: &str,
  ) -> Option<PartitionDirectory> {
    let map = self.part_map.borrow();
    build_scheme_tree(&map, tenant_id, db_id, parent, 0).map(PartitionDirectory::new)
  }

  /// Clones the routing directory of one registered partition scheme.
  pub(crate) fn partition_directory(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    parent: &str,
  ) -> Option<PartitionDirectory> {
    self
      .part_map
      .borrow()
      .get(&part_key(tenant_id, db_id, parent))
      .map(|entry| entry.dir.clone())
  }

  /// Stores one routing transition and mirrors its children into the snapshot.
  pub(crate) fn store_partition_directory(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    parent: &str,
    dir: PartitionDirectory,
  ) {
    let mut map = self.part_map.borrow_mut();
    if let Some(entry) = map.get_mut(&part_key(tenant_id, db_id, parent)) {
      entry.child_li = dir
        .root()
        .part_li()
        .iter()
        .map(|part| {
          (
            part.meta.name.to_string(),
            part.meta.clone(),
            part.bound.clone(),
          )
        })
        .collect();
      entry.dir = dir;
    }
  }

  /// Exports the partition scheme snapshot owned by `root_table_id`, if any.
  pub(crate) fn part_snapshot_for_table(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    root_table_id: u64,
  ) -> Option<PartEntrySnapshot> {
    self
      .part_map
      .borrow()
      .iter()
      .find(|((tid, db, _), entry)| {
        *tid == tenant_id && *db == db_id && entry.root_table_id == root_table_id
      })
      .map(|((_, _, parent), entry)| PartEntrySnapshot {
        parent: parent.clone(),
        root_table_id: entry.root_table_id,
        root_phys_table_id: entry.root_phys_table_id,
        key_col_li: entry.key_col_li.clone(),
        key_kind_li: entry.key_kind_li.clone(),
        strategy: entry.strategy,
        schema_epoch: entry.dir.root().schema_epoch,
        child_li: entry.child_li.clone(),
      })
  }

  /// Builds a hash partition directory for `table`.
  ///
  /// # Errors
  ///
  /// Returns the scheme-construction failure.
  pub fn create_hash_partition(
    &self,
    root: PartitionRoot<'_>,
    part_cnt: u32,
  ) -> Result<(), String> {
    let modulus = part_cnt.max(1);
    let PartitionRoot {
      root_table_id,
      root_phys_table_id,
      table,
      ..
    } = root;
    self.create_partition_scheme(
      root,
      vec![ColId::new(1)],
      vec![ValueKind::Int],
      PartitionStrategy::Hash { modulus },
    )?;
    for remainder in 0..modulus {
      self.attach_partition(
        root,
        PartitionChild {
          name: format!("{table}_p{remainder}"),
          table_id: root_table_id + u64::from(remainder) + 1,
          phys_table_id: root_phys_table_id + i64::from(remainder) + 1,
          bound: PartBound::Hash { modulus, remainder },
        },
      )?;
    }
    Ok(())
  }

  /// Routes a partition key tuple to its child partition route, if `table` is partitioned.
  pub fn route_partition_row(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    table: &str,
    key_li: &[Vec<PartValue>],
  ) -> Option<Result<PartitionRoute, String>> {
    let map = self.part_map.borrow();
    let entry = map.get(&part_key(tenant_id, db_id, table))?;
    let routed = entry.dir.route(key_li).map_err(|err| err.to_string());
    Some(routed.map(|part| PartitionRoute {
      child_name: String::from(part.name.as_str()),
      table_id: part.table_id,
      phys_table_id: part.phys_table_id,
    }))
  }

  /// Routes one integer key to its physical partition.
  ///
  /// # Errors
  ///
  /// Returns the routing failure, or `None` when the table is not partitioned.
  pub fn partition_for(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    table: &str,
    key: i64,
  ) -> Option<Result<i64, String>> {
    self
      .route_partition_row(tenant_id, db_id, table, &[vec![PartValue::Int(key)]])
      .map(|res| res.map(|route| route.phys_table_id))
  }

  /// Whether `table` has a registered declarative partition scheme.
  pub fn is_partitioned(&self, tenant_id: TenantId, db_id: DatabaseId, table: &str) -> bool {
    self
      .part_map
      .borrow()
      .contains_key(&part_key(tenant_id, db_id, table))
  }

  /// Partition key columns for a partitioned parent table.
  pub fn partition_key_col_li(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    table: &str,
  ) -> Option<Vec<ColId>> {
    self
      .part_map
      .borrow()
      .get(&part_key(tenant_id, db_id, table))
      .map(|e| e.key_col_li.clone())
  }

  /// Lists every attached child partition of `parent`.
  pub fn partition_child_li(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    parent: &str,
  ) -> Vec<PartitionRoute> {
    let map = self.part_map.borrow();
    let Some(entry) = map.get(&part_key(tenant_id, db_id, parent)) else {
      return Vec::new();
    };
    entry
      .child_li
      .iter()
      .map(|(name, meta, _)| PartitionRoute {
        child_name: name.clone(),
        table_id: meta.table_id,
        phys_table_id: meta.phys_table_id,
      })
      .collect()
  }

  /// Removes a partitioned scheme and all nested child partition schemes, returning dropped child names.
  pub fn drop_partition_scheme(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    parent: &str,
  ) -> Vec<String> {
    let mut map = self.part_map.borrow_mut();
    let mut dropped = Vec::new();
    let mut queue = vec![part_key(tenant_id, db_id, parent)];
    while let Some(key) = queue.pop() {
      if let Some(entry) = map.remove(&key) {
        for (child_name, ..) in entry.child_li {
          let lower = child_name.to_ascii_lowercase();
          dropped.push(child_name);
          queue.push((tenant_id, db_id, lower));
        }
      }
    }
    dropped
  }

  /// Resolves the partitioned parent name for an attached child partition table.
  pub fn parent_of_child(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    child: &str,
  ) -> Option<String> {
    let map = self.part_map.borrow();
    for ((tid, db, parent), entry) in map.iter() {
      if *tid != tenant_id || *db != db_id {
        continue;
      }
      if entry
        .child_li
        .iter()
        .any(|(name, ..)| name.eq_ignore_ascii_case(child))
      {
        return Some(parent.clone());
      }
    }
    None
  }
}

/// Builds the scoped partition-map key for one database object.
pub(crate) fn part_key(
  tenant_id: TenantId,
  db_id: DatabaseId,
  table: &str,
) -> (TenantId, DatabaseId, String) {
  (tenant_id, db_id, table.to_ascii_lowercase())
}

fn build_scheme_tree(
  map: &HashMap<(TenantId, DatabaseId, String), PartitionEntry>,
  tenant_id: TenantId,
  db_id: DatabaseId,
  parent: &str,
  depth: usize,
) -> Option<PartitionScheme> {
  const MAX_PART_DEPTH: usize = 16;
  if depth >= MAX_PART_DEPTH {
    return None;
  }
  let entry = map.get(&part_key(tenant_id, db_id, parent))?;
  let mut part_li = Vec::with_capacity(entry.child_li.len());
  for (child_name, meta, bound) in &entry.child_li {
    let mut part = Partition::new(meta.clone(), bound.clone());
    if let Some(sub) = build_scheme_tree(map, tenant_id, db_id, child_name, depth + 1) {
      part = part.with_sub(sub);
    }
    part_li.push(part);
  }
  let cfg = SchemeCfg::new(
    parent,
    entry.root_table_id,
    entry.root_phys_table_id,
    entry.key_col_li.clone(),
    entry.strategy,
  )
  .with_owner(entry.tenant_id, entry.db_id)
  .with_key_kind_li(entry.key_kind_li.clone());
  let mut scheme = PartitionScheme::new(cfg, part_li).ok()?;
  scheme.schema_epoch = entry.dir.root().schema_epoch;
  Some(scheme)
}

fn rebuild_partition_dir(parent: &str, entry: &mut PartitionEntry) -> Result<(), String> {
  let epoch = entry.dir.root().schema_epoch;
  let part_li: Vec<Partition> = entry
    .child_li
    .iter()
    .map(|(_, m, b)| Partition::new(m.clone(), b.clone()))
    .collect();
  let cfg = SchemeCfg::new(
    parent,
    entry.root_table_id,
    entry.root_phys_table_id,
    entry.key_col_li.clone(),
    entry.strategy,
  )
  .with_owner(entry.tenant_id, entry.db_id)
  .with_key_kind_li(entry.key_kind_li.clone());
  let mut scheme = PartitionScheme::new(cfg, part_li).map_err(|err| err.to_string())?;
  scheme.schema_epoch = epoch;
  entry.dir = PartitionDirectory::new(scheme);
  Ok(())
}

/// Declared value family of every partition key column.
///
/// The family must match what [`datum_to_part_value`] produces at routing
/// time; an unsupported key type is rejected instead of silently falling back
/// to bound inference.
pub fn key_kind_li_for(meta: &TableMeta, key_col_li: &[ColId]) -> Result<Vec<ValueKind>, String> {
  key_col_li
    .iter()
    .map(|col_id| {
      let col = meta
        .column(*col_id)
        .ok_or_else(|| format!("partition key column {col_id:?} does not exist"))?;
      let kind = match col.pg_type {
        SqlType::Bool => ValueKind::Bool,
        SqlType::Int1 | SqlType::Int2 | SqlType::Int4 | SqlType::Int8 => ValueKind::Int,
        SqlType::Uint1 | SqlType::Uint2 | SqlType::Uint4 | SqlType::Uint8 => ValueKind::Uint,
        SqlType::Float4 | SqlType::Float8 => ValueKind::Float,
        SqlType::Numeric | SqlType::Money => ValueKind::Decimal,
        SqlType::Text | SqlType::Varchar | SqlType::Bpchar | SqlType::Char | SqlType::Name => {
          ValueKind::Text
        }
        SqlType::Bytea => ValueKind::Bytes,
        other => {
          return Err(format!(
            "partition key column \"{}\" has unsupported type {}",
            col.name.as_str(),
            other.name()
          ));
        }
      };
      Ok(kind)
    })
    .collect()
}
