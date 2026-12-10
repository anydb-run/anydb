//! Deterministic, collision-free OID synthesis for derived catalog rows.
//!
//! Sequences, constraints, attributes, policies and triggers may lack a stored
//! PostgreSQL OID, so the virtual catalogs derive one from the full entity
//! identity `(tenant, database, table, slot)`. Independent per-database OID
//! spaces therefore never overwrite each other, and every stored catalog OID
//! is reserved first, so a derived value never shadows a real object.
//!
//! Composite row types and view rules are a bijective function of the relation
//! OID into the high half of the OID space. Stored catalog OIDs are allocated
//! from `FIRST_USER_OID` upward, and the snapshot also reserves every derived
//! value, so neither a stored object nor another derived row reuses one.

use anydb_base::{DatabaseId, SchemaId, TenantId};
use anydb_catalog::ConstraintKind;
use ihash::{HashMap, HashSet, HashSetExt};

use crate::{
  scan::SysContext,
  source::{MetaSource, schema_pg_oid},
};

/// First identifier handed to a derived catalog object.
pub const OID_START: u32 = 16_384;

/// `(tenant, database, table OID, slot or column id)`.
type EntityKey = (u64, u64, u32, u32);
/// `(tenant, database, table OID)`.
type TableKey = (u64, u64, u32);
/// `(tenant, database, schema, enumeration index)`.
type SequenceKey = (u64, u64, u64, u32);

/// Derived OIDs keyed by their full entity identity.
#[derive(Debug, Clone, Default)]
pub struct DerivedOidMap {
  attr: HashMap<EntityKey, u32>,
  constraint: HashMap<EntityKey, u32>,
  policy: HashMap<EntityKey, u32>,
  trigger: HashMap<EntityKey, u32>,
  pk_index: HashMap<TableKey, u32>,
  sequence: HashMap<SequenceKey, u32>,
  /// Composite `pg_type` row of one table or view, keyed by relation OID.
  rel_type: HashMap<u32, u32>,
  /// Synthetic `_RETURN` rule of one view, keyed by view OID.
  rule: HashMap<u32, u32>,
}

impl DerivedOidMap {
  /// OID of a column default (`pg_attrdef`).
  pub fn attr(&self, tenant: TenantId, db: DatabaseId, table_oid: u32, col_id: u32) -> Option<u32> {
    self
      .attr
      .get(&(tenant.get(), db.get(), table_oid, col_id))
      .copied()
  }

  /// OID of a table constraint (`pg_constraint`).
  pub fn constraint(
    &self,
    tenant: TenantId,
    db: DatabaseId,
    table_oid: u32,
    slot: u32,
  ) -> Option<u32> {
    self
      .constraint
      .get(&(tenant.get(), db.get(), table_oid, slot))
      .copied()
  }

  /// OID of a row-security policy (`pg_policy`).
  pub fn policy(&self, tenant: TenantId, db: DatabaseId, table_oid: u32, slot: u32) -> Option<u32> {
    self
      .policy
      .get(&(tenant.get(), db.get(), table_oid, slot))
      .copied()
  }

  /// OID of an internal trigger (`pg_trigger`).
  pub fn trigger(
    &self,
    tenant: TenantId,
    db: DatabaseId,
    table_oid: u32,
    slot: u32,
  ) -> Option<u32> {
    self
      .trigger
      .get(&(tenant.get(), db.get(), table_oid, slot))
      .copied()
  }

  /// OID of a synthesized primary-key index when absent from `index_li`.
  pub fn pk_index(&self, tenant: TenantId, db: DatabaseId, table_oid: u32) -> Option<u32> {
    self
      .pk_index
      .get(&(tenant.get(), db.get(), table_oid))
      .copied()
  }

  /// OID of a sequence, addressed by its database, schema and enumeration index.
  pub fn sequence(
    &self,
    tenant: TenantId,
    db: DatabaseId,
    schema_id: SchemaId,
    index: u32,
  ) -> Option<u32> {
    self
      .sequence
      .get(&(tenant.get(), db.get(), schema_id.get(), index))
      .copied()
  }

  /// Composite `pg_type.oid` of a table or view (`pg_class.reltype`).
  pub fn rel_type(&self, relation_oid: u32) -> Option<u32> {
    self.rel_type.get(&relation_oid).copied()
  }

  /// OID of the synthetic `_RETURN` rule attached to a view.
  pub fn rule(&self, view_id: u32) -> Option<u32> {
    self.rule.get(&view_id).copied()
  }
}

/// Builds the derived-OID table of every entity the session can see.
pub fn snapshot_oid_map<S: MetaSource>(source: &S, ctx: &SysContext) -> DerivedOidMap {
  let scope_li = ctx.scope_li(source);
  let mut used = reserve_stored_oid_li(source, ctx, &scope_li);
  let mut out = DerivedOidMap::default();
  for (tenant, db) in &scope_li {
    let db = *db;
    let tenant = *tenant;
    let mut table_index = 0;
    while let Some(table) = source.table_at(tenant, db, table_index) {
      let table_oid = table.meta.pg_oid;
      let rel_type = derived_rel_type(table_oid);
      used.insert(rel_type);
      out.rel_type.insert(table_oid, rel_type);
      for column in &table.meta.column_li {
        if column.dropped || column.default_val.is_none() {
          continue;
        }
        let oid = alloc(&mut used, seed(0x61, table_oid, column.col_id.get()));
        out.attr.insert(
          (tenant.get(), db.get(), table_oid, column.col_id.get()),
          oid,
        );
      }
      for (slot, constraint) in table.meta.constraint_li.iter().enumerate() {
        let slot = slot as u32;
        let oid = if constraint.pg_oid > 0 {
          constraint.pg_oid
        } else {
          alloc(&mut used, seed(0x63, table_oid, slot))
        };
        out
          .constraint
          .insert((tenant.get(), db.get(), table_oid, slot), oid);
      }
      for (slot, _) in table.policy_li.iter().enumerate() {
        let slot = slot as u32;
        let oid = alloc(&mut used, seed(0x70, table_oid, slot));
        out
          .policy
          .insert((tenant.get(), db.get(), table_oid, slot), oid);
      }
      for (slot, _) in table.fk_li.iter().enumerate() {
        let slot = slot as u32;
        let oid = alloc(&mut used, seed(0x74, table_oid, slot));
        out
          .trigger
          .insert((tenant.get(), db.get(), table_oid, slot), oid);
      }
      if let Some(pk) = table
        .meta
        .constraint_li
        .iter()
        .find(|constraint| constraint.kind == ConstraintKind::PrimaryKey)
        && !table.meta.index_li.iter().any(|idx| {
          idx.name.as_str() == pk.name.as_str()
            || (idx.unique && !pk.col_li.is_empty() && idx.key_col_li == pk.col_li)
        })
      {
        let oid = alloc(&mut used, seed(0x69, table_oid, 0));
        out
          .pk_index
          .insert((tenant.get(), db.get(), table_oid), oid);
      }
      table_index += 1;
    }
    let mut sequence_index = 0;
    while let Some(sequence) = source.sequence_at(tenant, db, sequence_index) {
      let index = sequence_index as u32;
      let oid = if sequence.pg_oid > 0 {
        sequence.pg_oid
      } else {
        alloc(
          &mut used,
          seed(
            0x73 ^ (db.get() as u32),
            sequence.schema_id.get() as u32,
            index,
          ),
        )
      };
      out.sequence.insert(
        (tenant.get(), db.get(), sequence.schema_id.get(), index),
        oid,
      );
      sequence_index += 1;
    }
    // Views own a composite row type and one `_RETURN` rule each. Both are a
    // pure function of the view OID, and their values join the reserved set so
    // no other derived row reuses them.
    let mut view_index = 0;
    while let Some(view) = source.view_at(tenant, db, view_index) {
      let view_id = view.view_id;
      let rel_type = derived_rel_type(view_id);
      used.insert(rel_type);
      out.rel_type.insert(view_id, rel_type);
      let rule = derived_rule_oid(view_id);
      used.insert(rule);
      out.rule.insert(view_id, rule);
      view_index += 1;
    }
  }
  out
}

/// Composite type OID of a table or view row (`pg_class.reltype`).
///
/// The value is a bijective map of the relation OID into the high half of the
/// OID space, so two relations never share a composite type and a stored user
/// OID (allocated from `FIRST_USER_OID` upward) stays in the low half.
pub fn derived_rel_type(relation_oid: u32) -> u32 {
  relation_oid ^ 0x8000_0000
}

/// OID of the synthetic `_RETURN` rule attached to a view.
///
/// `pg_rewrite` stores no rules beside the synthesized view rules, and the XOR
/// keeps the value in a namespace disjoint from composite type OIDs.
pub fn derived_rule_oid(view_id: u32) -> u32 {
  view_id ^ 0xC000_0000
}

/// Collects every stored catalog OID that a derived value must not reuse.
fn reserve_stored_oid_li<S: MetaSource>(
  source: &S,
  ctx: &SysContext,
  scope_li: &[(TenantId, DatabaseId)],
) -> HashSet<u32> {
  let mut used: HashSet<u32> = HashSet::new();
  for (tenant, db) in scope_li {
    let tenant = *tenant;
    let db = *db;
    let mut db_index = 0;
    while let Some(database) = source.database_at(tenant, db_index) {
      used.insert(database.pg_oid);
      db_index += 1;
    }
    let mut schema_index = 0;
    while let Some(schema) = source.schema_at(tenant, db, schema_index) {
      used.insert(schema_pg_oid(schema.schema_id));
      schema_index += 1;
    }
    let mut table_index = 0;
    while let Some(table) = source.table_at(tenant, db, table_index) {
      used.insert(table.meta.pg_oid);
      for index in &table.meta.index_li {
        used.insert(index.pg_oid);
      }
      for constraint in &table.meta.constraint_li {
        if constraint.pg_oid > 0 {
          used.insert(constraint.pg_oid);
        }
      }
      table_index += 1;
    }
    let mut sequence_index = 0;
    while let Some(sequence) = source.sequence_at(tenant, db, sequence_index) {
      if sequence.pg_oid > 0 {
        used.insert(sequence.pg_oid);
      }
      sequence_index += 1;
    }
    let mut view_index = 0;
    while let Some(view) = source.view_at(tenant, db, view_index) {
      used.insert(view.view_id);
      view_index += 1;
    }
    let mut enum_index = 0;
    while let Some(item) = source.enum_at(tenant, db, enum_index) {
      used.insert(item.pg_oid);
      used.insert(item.array_oid);
      for label in &item.label_li {
        used.insert(label.pg_oid);
      }
      enum_index += 1;
    }
    let mut role_index = 0;
    while let Some(role) = source.role_at(tenant, role_index) {
      used.insert(role.pg_oid);
      role_index += 1;
    }
    for trigger in source.trigger_li(tenant, db) {
      used.insert(trigger.oid);
    }
    for publication in source.publication_li(tenant, db) {
      used.insert(publication.oid);
    }
    for subscription in source.subscription_li(tenant, db) {
      used.insert(subscription.oid);
    }
    for routine in source.routine_li(tenant, db) {
      used.insert(routine.oid);
    }
    for extension in source.extension_li(tenant, db) {
      used.insert(extension.oid);
    }
  }
  let _ = ctx;
  used
}

fn seed(tag: u32, left: u32, right: u32) -> u32 {
  let mut raw = [0_u8; 12];
  raw[..4].copy_from_slice(&tag.to_le_bytes());
  raw[4..8].copy_from_slice(&left.to_le_bytes());
  raw[8..].copy_from_slice(&right.to_le_bytes());
  fnv1a(&raw)
}

fn fnv1a(raw: &[u8]) -> u32 {
  let mut hash: u32 = 0x811c_9dc5;
  for byte in raw {
    hash ^= u32::from(*byte);
    hash = hash.wrapping_mul(0x0100_0193);
  }
  hash
}

fn alloc(used: &mut HashSet<u32>, mut oid: u32) -> u32 {
  oid = oid.max(OID_START);
  while !used.insert(oid) {
    oid = oid.checked_add(1).unwrap_or(OID_START);
  }
  oid
}
