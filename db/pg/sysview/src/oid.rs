//! Deterministic, collision-free OID synthesis for derived catalog rows.
//!
//! Attributes, policies and triggers lack a stored PostgreSQL OID, so the
//! virtual catalogs derive one from the full entity identity
//! `(org, database, table, slot)`. Independent per-database OID spaces
//! therefore never overwrite each other, and every stored catalog OID is
//! reserved first, so a derived value never shadows a real object. Sequences
//! and constraints carry a real OID and are read from the descriptor directly.
//!
//! Composite row types and view rules are a bijective function of the relation
//! OID into the high half of the OID space. Stored catalog OIDs are allocated
//! from `FIRST_USER_OID` upward, and the snapshot also reserves every derived
//! value, so neither a stored object nor another derived row reuses one.

use std::rc::Rc;

use anydb_base::{DatabaseId, OrgId};
use anydb_catalog::{ConstraintKind, ConstraintMeta};
use anydb_plan::TableSnapshot;
use ihash::{HashMap, HashMapExt, HashSet, HashSetExt};

use crate::{
  scan::SysContext,
  source::{MetaSource, schema_pg_oid},
};

/// First identifier handed to a derived catalog object.
pub const OID_START: u32 = 16_384;
/// Highest identifier in the low half of the OID space.
const OID_LOW_MAX: u32 = 0x7FFF_FFFF;

/// `(org, database, table OID, slot or column id)`.
type EntityKey = (u64, u64, u32, u32);
/// `(org, database, table OID)`.
type TableKey = (u64, u64, u32);
/// `(org, database, owner_id, schema_id, obj_kind)` for `pg_default_acl`.
type DefaultAclKey = (u64, u64, u64, u64, u8);

/// Per-database derived OID cache keyed by `(org_id, db_id)` and storing `(catalog_epoch, map)`.
pub(crate) type DbOidCache = HashMap<(u64, u64), (u64, Rc<DerivedOidMap>)>;

/// Per-database `table_id -> table pg_oid` cache keyed by `(org_id, db_id)` and storing `(catalog_epoch, map)`.
pub(crate) type DbTableIdCache = HashMap<(u64, u64), (u64, Rc<HashMap<u64, u32>>)>;

/// Derived OIDs keyed by their full entity identity.
#[derive(Debug, Clone, Default)]
pub struct DerivedOidMap {
  attr: HashMap<EntityKey, u32>,
  policy: HashMap<EntityKey, u32>,
  trigger: HashMap<EntityKey, u32>,
  pk_index: HashMap<TableKey, u32>,
  pub_rel: HashMap<EntityKey, u32>,
  default_acl: HashMap<DefaultAclKey, u32>,
  attr_by_oid: HashMap<u32, EntityKey>,
  policy_by_oid: HashMap<u32, EntityKey>,
  trigger_by_oid: HashMap<u32, EntityKey>,
}

impl DerivedOidMap {
  /// OID of a column default (`pg_attrdef`).
  pub(crate) fn attr(
    &self,
    org: OrgId,
    db: DatabaseId,
    table_oid: u32,
    col_id: u32,
  ) -> Option<u32> {
    self
      .attr
      .get(&(org.get(), db.get(), table_oid, col_id))
      .copied()
  }

  /// OID of a row-security policy (`pg_policy`).
  pub fn policy(&self, org: OrgId, db: DatabaseId, table_oid: u32, slot: u32) -> Option<u32> {
    self
      .policy
      .get(&(org.get(), db.get(), table_oid, slot))
      .copied()
  }

  /// OID of an internal trigger (`pg_trigger`).
  pub fn trigger(&self, org: OrgId, db: DatabaseId, table_oid: u32, slot: u32) -> Option<u32> {
    self
      .trigger
      .get(&(org.get(), db.get(), table_oid, slot))
      .copied()
  }

  /// OID of a synthesized primary-key index when absent from `index_li`.
  pub fn pk_index(&self, org: OrgId, db: DatabaseId, table_oid: u32) -> Option<u32> {
    self
      .pk_index
      .get(&(org.get(), db.get(), table_oid))
      .copied()
  }

  /// OID of a `pg_publication_rel` association `(pub_oid, rel_oid)`.
  pub fn pub_rel(&self, org: OrgId, db: DatabaseId, pub_oid: u32, rel_oid: u32) -> Option<u32> {
    self
      .pub_rel
      .get(&(org.get(), db.get(), pub_oid, rel_oid))
      .copied()
  }

  /// OID of a `pg_default_acl` entry `(owner_id, schema_id, obj_kind)`.
  pub fn default_acl(
    &self,
    org: OrgId,
    db: DatabaseId,
    owner_id: u64,
    schema_id: u64,
    obj_kind: u8,
  ) -> Option<u32> {
    self
      .default_acl
      .get(&(org.get(), db.get(), owner_id, schema_id, obj_kind))
      .copied()
  }

  /// Resolves `(org, db, table_oid, col_id)` from a derived `pg_attrdef` OID.
  pub(crate) fn find_attr(&self, oid: u32) -> Option<EntityKey> {
    self.attr_by_oid.get(&oid).copied()
  }

  /// Resolves `(org, db, table_oid, slot)` from a derived `pg_policy` OID.
  pub(crate) fn find_policy(&self, oid: u32) -> Option<EntityKey> {
    self.policy_by_oid.get(&oid).copied()
  }

  /// Resolves `(org, db, table_oid, slot)` from a derived `pg_trigger` OID.
  pub(crate) fn find_trigger(&self, oid: u32) -> Option<EntityKey> {
    self.trigger_by_oid.get(&oid).copied()
  }

  fn merge_from(&mut self, other: Self) {
    self.attr.extend(other.attr);
    self.policy.extend(other.policy);
    self.trigger.extend(other.trigger);
    self.pk_index.extend(other.pk_index);
    self.pub_rel.extend(other.pub_rel);
    self.default_acl.extend(other.default_acl);
    self.attr_by_oid.extend(other.attr_by_oid);
    self.policy_by_oid.extend(other.policy_by_oid);
    self.trigger_by_oid.extend(other.trigger_by_oid);
  }
}

/// Primary-key constraint that lacks a materialized entry in `table.meta.index_li`.
pub(crate) fn missing_pk_constraint(table: &TableSnapshot) -> Option<&ConstraintMeta> {
  let pk = table
    .meta
    .constraint_li
    .iter()
    .find(|constraint| constraint.kind == ConstraintKind::PrimaryKey)?;
  // The primary-key index shares the constraint name. A separate unique index
  // over the same columns is a distinct relation in PostgreSQL and must not
  // suppress the synthesized primary-key index.
  let has_index = table
    .meta
    .index_li
    .iter()
    .any(|idx| idx.name.as_str() == pk.name.as_str());
  (!has_index).then_some(pk)
}

enum PendingOid {
  Attr {
    table_oid: u32,
    col_id: u32,
  },
  Policy {
    table_oid: u32,
    slot: u32,
  },
  Trigger {
    table_oid: u32,
    slot: u32,
  },
  PkIndex {
    table_oid: u32,
  },
  PubRel {
    pub_oid: u32,
    rel_oid: u32,
  },
  DefaultAcl {
    owner_id: u64,
    schema_id: u64,
    obj_kind: u8,
  },
}

/// Builds the derived-OID map of one database in a single catalog pass.
pub(crate) fn build_db_oid_map<S: MetaSource>(
  source: &S,
  org: OrgId,
  db: DatabaseId,
) -> DerivedOidMap {
  let table_cnt = usize::try_from(source.table_count(org, db)).unwrap_or(0);
  let mut used: HashSet<u32> = HashSet::with_capacity(table_cnt.saturating_mul(3));
  let mut pending = Vec::new();
  let (mut attr_cnt, mut policy_cnt, mut trigger_cnt, mut pk_cnt, mut pub_rel_cnt, mut dacl_cnt) =
    (0_usize, 0_usize, 0_usize, 0_usize, 0_usize, 0_usize);
  let pub_li = source.publication_li(org, db);
  let collect_pub_rel = pub_li.iter().any(|item| !item.table_li.is_empty());
  let mut table_by_name: HashMap<(String, String), u32> = HashMap::default();
  let mut schema_name_cache: HashMap<u64, String> = HashMap::default();
  let mut table_index = 0;
  while let Some(table) = source.table_at(org, db, table_index) {
    let table_oid = table.meta.pg_oid;
    used.insert(table_oid);
    if collect_pub_rel {
      let sid = table.meta.schema_id;
      let schema = schema_name_cache
        .entry(sid.get())
        .or_insert_with(|| {
          source
            .schema_by_id(org, db, sid)
            .map_or_else(|| String::from("public"), |item| item.name.to_string())
        })
        .clone();
      table_by_name.insert((schema, table.meta.name.to_string()), table_oid);
    }
    for index in &table.meta.index_li {
      used.insert(index.pg_oid);
    }
    for constraint in &table.meta.constraint_li {
      used.insert(constraint.pg_oid.get());
    }
    for column in &table.meta.column_li {
      if !column.dropped && column.state.is_public() && column.default_val.is_some() {
        attr_cnt += 1;
        pending.push(PendingOid::Attr {
          table_oid,
          col_id: column.col_id.get(),
        });
      }
    }
    for (slot, _) in table.policy_li.iter().enumerate() {
      policy_cnt += 1;
      pending.push(PendingOid::Policy {
        table_oid,
        slot: slot as u32,
      });
    }
    for (slot, _) in table.fk_li.iter().enumerate() {
      trigger_cnt += 1;
      pending.push(PendingOid::Trigger {
        table_oid,
        slot: slot as u32,
      });
    }
    if missing_pk_constraint(&table).is_some() {
      pk_cnt += 1;
      pending.push(PendingOid::PkIndex { table_oid });
    }
    table_index += 1;
  }
  if collect_pub_rel {
    for publication in &pub_li {
      for table in &publication.table_li {
        let mut rel_oid = 0;
        if let Some(&oid) = table_by_name.get(&(table.schema.clone(), table.name.clone())) {
          rel_oid = oid;
        }
        pub_rel_cnt += 1;
        pending.push(PendingOid::PubRel {
          pub_oid: publication.oid,
          rel_oid,
        });
      }
    }
  }
  let mut dacl_seen: HashSet<(u64, u64, u8)> = HashSet::default();
  for entry in source.default_acl_li(org, db) {
    if entry.bits == 0 {
      continue;
    }
    let key = (entry.owner_id.get(), entry.schema_id.get(), entry.obj_kind);
    if dacl_seen.insert(key) {
      dacl_cnt += 1;
      pending.push(PendingOid::DefaultAcl {
        owner_id: key.0,
        schema_id: key.1,
        obj_kind: key.2,
      });
    }
  }
  if pending.is_empty() {
    return DerivedOidMap::default();
  }
  reserve_db_non_table_oids(source, org, db, &mut used);
  let org_raw = org.get();
  let db_raw = db.get();
  let mut out = DerivedOidMap {
    attr: HashMap::with_capacity(attr_cnt),
    policy: HashMap::with_capacity(policy_cnt),
    trigger: HashMap::with_capacity(trigger_cnt),
    pk_index: HashMap::with_capacity(pk_cnt),
    pub_rel: HashMap::with_capacity(pub_rel_cnt),
    default_acl: HashMap::with_capacity(dacl_cnt),
    attr_by_oid: HashMap::with_capacity(attr_cnt),
    policy_by_oid: HashMap::with_capacity(policy_cnt),
    trigger_by_oid: HashMap::with_capacity(trigger_cnt),
  };
  for item in pending {
    match item {
      PendingOid::Attr { table_oid, col_id } => {
        let oid = alloc(&mut used, seed(0x61, table_oid, col_id));
        let key = (org_raw, db_raw, table_oid, col_id);
        out.attr.insert(key, oid);
        out.attr_by_oid.insert(oid, key);
      }
      PendingOid::Policy { table_oid, slot } => {
        let oid = alloc(&mut used, seed(0x70, table_oid, slot));
        let key = (org_raw, db_raw, table_oid, slot);
        out.policy.insert(key, oid);
        out.policy_by_oid.insert(oid, key);
      }
      PendingOid::Trigger { table_oid, slot } => {
        let oid = alloc(&mut used, seed(0x74, table_oid, slot));
        let key = (org_raw, db_raw, table_oid, slot);
        out.trigger.insert(key, oid);
        out.trigger_by_oid.insert(oid, key);
      }
      PendingOid::PkIndex { table_oid } => {
        let oid = alloc(&mut used, seed(0x69, table_oid, 0));
        out.pk_index.insert((org_raw, db_raw, table_oid), oid);
      }
      PendingOid::PubRel { pub_oid, rel_oid } => {
        let oid = alloc(&mut used, seed(0x72, pub_oid, rel_oid));
        out.pub_rel.insert((org_raw, db_raw, pub_oid, rel_oid), oid);
      }
      PendingOid::DefaultAcl {
        owner_id,
        schema_id,
        obj_kind,
      } => {
        let oid = alloc(&mut used, seed_dacl(owner_id, schema_id, obj_kind));
        out
          .default_acl
          .insert((org_raw, db_raw, owner_id, schema_id, obj_kind), oid);
      }
    }
  }
  out
}

/// Builds the derived-OID table of every entity the session can see.
pub fn snapshot_oid_map<S: MetaSource>(source: &S, ctx: &SysContext) -> DerivedOidMap {
  let mut out = DerivedOidMap::default();
  for (org, db) in ctx.scope_li(source) {
    out.merge_from(build_db_oid_map(source, org, db));
  }
  out
}

/// Returns the derived-OID map of `(org, db)` for its current catalog epoch.
///
/// Each database keeps an independent epoch slot and OID space, so catalog
/// mutations in one database neither invalidate nor shift another database.
pub(crate) fn cached_db_oid_map<S: MetaSource>(
  ctx: &SysContext,
  source: &S,
  org: OrgId,
  db: DatabaseId,
) -> Rc<DerivedOidMap> {
  let epoch = source.catalog_epoch(org, db);
  let cache_key = (org.get(), db.get());
  if let Some((cached_epoch, map)) = ctx.oid_cache.borrow().get(&cache_key)
    && *cached_epoch == epoch
  {
    return Rc::clone(map);
  }
  let map = Rc::new(build_db_oid_map(source, org, db));
  ctx
    .oid_cache
    .borrow_mut()
    .insert(cache_key, (epoch, Rc::clone(&map)));
  map
}

/// Returns the `table_id -> table pg_oid` map of `(org, db)` for its current catalog epoch.
pub(crate) fn cached_db_table_oid_map<S: MetaSource>(
  ctx: &SysContext,
  source: &S,
  org: OrgId,
  db: DatabaseId,
) -> Rc<HashMap<u64, u32>> {
  let epoch = source.catalog_epoch(org, db);
  let cache_key = (org.get(), db.get());
  if let Some((cached_epoch, map)) = ctx.table_id_cache.borrow().get(&cache_key)
    && *cached_epoch == epoch
  {
    return Rc::clone(map);
  }
  let table_cnt = usize::try_from(source.table_count(org, db)).unwrap_or(0);
  let mut by_id = HashMap::with_capacity(table_cnt);
  let mut index = 0;
  while let Some(table) = source.table_at(org, db, index) {
    by_id.insert(table.meta.table_id.get(), table.meta.pg_oid);
    index += 1;
  }
  let map = Rc::new(by_id);
  ctx
    .table_id_cache
    .borrow_mut()
    .insert(cache_key, (epoch, Rc::clone(&map)));
  map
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

/// Reserves non-table stored catalog OIDs in one database so derived values
/// never shadow existing objects in that database.
fn reserve_db_non_table_oids<S: MetaSource>(
  source: &S,
  org: OrgId,
  db: DatabaseId,
  used: &mut HashSet<u32>,
) {
  let mut schema_index = 0;
  while let Some(schema) = source.schema_at(org, db, schema_index) {
    used.insert(schema_pg_oid(schema.schema_id));
    schema_index += 1;
  }
  let mut sequence_index = 0;
  while let Some(sequence) = source.sequence_at(org, db, sequence_index) {
    used.insert(sequence.pg_oid.get());
    sequence_index += 1;
  }
  let mut view_index = 0;
  while let Some(view) = source.view_at(org, db, view_index) {
    used.insert(view.view_id);
    used.insert(derived_rel_type(view.view_id));
    used.insert(derived_rule_oid(view.view_id));
    view_index += 1;
  }
  let mut enum_index = 0;
  while let Some(item) = source.enum_at(org, db, enum_index) {
    used.insert(item.pg_oid);
    used.insert(item.array_oid);
    for label in &item.label_li {
      used.insert(label.pg_oid);
    }
    enum_index += 1;
  }
  for trigger in source.trigger_li(org, db) {
    used.insert(trigger.oid);
  }
  for publication in source.publication_li(org, db) {
    used.insert(publication.oid);
  }
  for subscription in source.subscription_li(org, db) {
    used.insert(subscription.oid);
  }
  for routine in source.routine_li(org, db) {
    used.insert(routine.oid);
  }
  for extension in source.extension_li(org, db) {
    used.insert(extension.oid);
  }
  for role in source.role_li(org) {
    used.insert(role.pg_oid);
  }
}

/// Allocates collision-free `pg_auth_members.oid` values per organization (`GV6_96`).
pub(crate) fn build_auth_member_oid_map<S: MetaSource>(source: &S, org: OrgId) -> Vec<u32> {
  let edge_li = source.role_edge_li(org);
  let mut used: HashSet<u32> = HashSet::with_capacity(edge_li.len());
  for role in source.role_li(org) {
    used.insert(role.pg_oid);
  }
  let mut occurrence: HashMap<(u32, u32, u32), u32> = HashMap::with_capacity(edge_li.len());
  let mut out = Vec::with_capacity(edge_li.len());
  for edge in edge_li {
    let grantor = edge.grantor.unwrap_or(0);
    let occ = occurrence
      .entry((edge.role, edge.member, grantor))
      .or_insert(0);
    let tag = 0x6d_u32
      .wrapping_add(grantor.rotate_left(7))
      .wrapping_add((*occ).rotate_left(17));
    *occ = occ.saturating_add(1);
    out.push(alloc(&mut used, seed(tag, edge.role, edge.member)));
  }
  out
}

fn seed_dacl(owner_id: u64, schema_id: u64, obj_kind: u8) -> u32 {
  let mut raw = [0_u8; 18];
  raw[0] = 0x64;
  raw[1..9].copy_from_slice(&owner_id.to_le_bytes());
  raw[9..17].copy_from_slice(&schema_id.to_le_bytes());
  raw[17] = obj_kind;
  ihash::hash32(&raw)
}

fn seed(tag: u32, left: u32, right: u32) -> u32 {
  let mut raw = [0_u8; 12];
  raw[..4].copy_from_slice(&tag.to_le_bytes());
  raw[4..8].copy_from_slice(&left.to_le_bytes());
  raw[8..].copy_from_slice(&right.to_le_bytes());
  ihash::hash32(&raw)
}

fn alloc(used: &mut HashSet<u32>, seed_oid: u32) -> u32 {
  let mut oid = (seed_oid & OID_LOW_MAX).max(OID_START);
  while !used.insert(oid) {
    oid = if oid >= OID_LOW_MAX {
      OID_START
    } else {
      oid + 1
    };
  }
  oid
}
