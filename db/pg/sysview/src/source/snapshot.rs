use core::cell::RefCell;
use std::rc::Rc;

use super::*;

/// `(org, database, oid) -> table index`.
type OidIndex = HashMap<(u64, u64, u32), usize>;
/// `hash(relation name) -> (org, database, schema, name, table index)` list.
type NameIndex = HashMap<u64, Vec<(u64, u64, u64, String, usize)>>;
/// `(org, database) -> table indices` in declaration order.
type TableIndex = HashMap<(u64, u64), Vec<usize>>;
/// `(org, database) -> schema indices` in declaration order.
type ScopeIndex = HashMap<(u64, u64), Vec<usize>>;
/// `(org, role oid) -> role index`.
type RoleOidIndex = HashMap<(u64, u32), usize>;
/// `(org, role id) -> role index`.
type RoleIdIndex = HashMap<(u64, u64), usize>;
/// `(org, database, schema id) -> schema index`.
type SchemaIdIndex = HashMap<(u64, u64, u64), usize>;
/// `(org, database, view id) -> view index`.
type ViewOidIndex = HashMap<(u64, u64, u32), usize>;
/// `(org, database, enum oid) -> enum index`.
type EnumOidIndex = HashMap<(u64, u64, u32), usize>;
/// `(org, database, schema id, name hash) -> enum indices`.
type EnumNameIndex = HashMap<(u64, u64, u64, u64), Vec<usize>>;
/// `(org, database, trigger oid) -> trigger index`.
type TriggerOidIndex = HashMap<(u64, u64, u32), usize>;
/// One `(org, database)` pair.
type ScopeKey = (u64, u64);
/// `(org, database, table OID)`.
type TriggerTableKey = (u64, u64, u32);
/// `(child oid, parent oid, seqno, detach pending)` inheritance edge.
type InheritEdge = (u32, u32, i32, bool);
/// `(org, database) -> inheritance edges`.
type InheritMap = HashMap<ScopeKey, Vec<InheritEdge>>;
/// `(org, database, partitioned table OID) -> (strategy, column names)`.
type PartitionKeyMap = HashMap<(u64, u64, u32), (PartitionStrategy, Vec<String>)>;
/// `(org, database, table id) -> explicit ACL entries`.
type TableAclMap = HashMap<(u64, u64, u64), Vec<TableAclEntry>>;
/// `(org, database, table id) -> explicit ACL entries with grant_option and grantor`.
type TableAclGrantMap = HashMap<(u64, u64, u64), Vec<TableAclGrantEntry>>;
/// `(org, database, table id, column id) -> explicit column ACL entries`.
type ColAclGrantMap = HashMap<(u64, u64, u64, u32), Vec<TableAclGrantEntry>>;
/// `(org, database, table id, constraint pg_oid) -> (ref_index_oid, ref_is_pk)`.
type FkConindidMap = HashMap<(u64, u64, u64, u32), (u32, bool)>;
/// `(org, database, kind, object id) -> explicit non-table ACL entries`.
type ObjAclGrantMap = HashMap<(u64, u64, u8, u64), Vec<TableAclGrantEntry>>;
/// `(org, database, kind, object id)` explicit-ACL marker set.
type ObjAclExplicitSet = HashSet<(u64, u64, u8, u64)>;
/// `(org, database, kind, object id) -> owner role`.
type ObjOwnerMap = HashMap<(u64, u64, u8, u64), RoleId>;

/// Hash of a relation name used by the name index.
pub(super) fn name_hash(name: &str) -> u64 {
  ihash::hash64(name.as_bytes())
}

/// Pre-built immutable catalog slices shared zero-copy with [`SnapshotSource`] (`GV8_14`).
pub struct SharedSnapshotParts {
  pub db_li: Rc<[DatabaseMeta]>,
  pub schema_li: Rc<[SchemaMeta]>,
  pub table_li: Rc<Vec<TableSnapshot>>,
  pub view_li: Rc<[ViewMeta]>,
  pub sequence_li: Rc<[SequenceMeta]>,
  pub enum_li: Rc<[EnumTypeMeta]>,
}

/// In-memory [`MetaSource`] used by the executor's offline snapshot and tests.
#[derive(Debug, Clone, Default)]
pub struct SnapshotSource {
  pub(super) org_id: OrgId,
  pub(super) db_li: Rc<[DatabaseMeta]>,
  pub(super) schema_li: Rc<[SchemaMeta]>,
  pub(super) table_li: Rc<Vec<TableSnapshot>>,
  pub(super) view_li: Rc<[ViewMeta]>,
  pub(super) sequence_li: Rc<[SequenceMeta]>,
  pub(super) enum_li: Rc<[EnumTypeMeta]>,
  pub(super) oid_index: OidIndex,
  pub(super) name_index: NameIndex,
  pub(super) table_index: TableIndex,
  pub(super) schema_index: ScopeIndex,
  pub(super) view_index: ScopeIndex,
  pub(super) sequence_index: ScopeIndex,
  pub(super) enum_index: ScopeIndex,
  pub(super) schema_id_index: SchemaIdIndex,
  pub(super) view_oid_index: ViewOidIndex,
  pub(super) enum_oid_index: EnumOidIndex,
  pub(super) enum_name_index: EnumNameIndex,
  pub(super) trigger_oid_index: TriggerOidIndex,
  pub(super) db_index: HashMap<u64, usize>,
  pub(super) schema_key_set: HashSet<(u64, u64, u64)>,
  pub(super) schema_db_map: HashMap<u64, DatabaseId>,
  pub(super) role_li: Vec<PgRoleMeta>,
  pub(super) role_config: HashMap<RoleId, PgRoleConfig>,
  pub(super) role_edge_li: Vec<PgRoleEdge>,
  pub(super) db_grant_set: Rc<HashSet<(DatabaseId, RoleId)>>,
  pub(super) role_member_li: Vec<(String, String)>,
  pub(super) role_oid_index: RoleOidIndex,
  pub(super) role_id_index: RoleIdIndex,
  /// Optional `org id -> display name` map for cross-org billing rows.
  pub(super) org_name_map: HashMap<u64, String>,
  pub(super) view_def: HashMap<(u64, u32), String>,
  pub(super) routine_map: HashMap<ScopeKey, Vec<RoutineMeta>>,
  pub(super) extension_map: HashMap<ScopeKey, Vec<ExtensionMeta>>,
  pub(super) available_extension_map: HashMap<ScopeKey, Vec<AvailableExtensionMeta>>,
  pub(super) trigger_map: HashMap<ScopeKey, Vec<TriggerMeta>>,
  pub(super) inherit_map: InheritMap,
  pub(super) partition_key_map: PartitionKeyMap,
  pub(super) trigger_table_map: HashMap<TriggerTableKey, Vec<TriggerMeta>>,
  pub(super) publication_map: HashMap<ScopeKey, Vec<PublicationMeta>>,
  pub(super) subscription_map: HashMap<ScopeKey, Vec<SubscriptionMeta>>,
  pub(super) replication_slot_map: HashMap<ScopeKey, Vec<ReplicationSlotMeta>>,
  pub(super) table_acl: TableAclMap,
  pub(super) table_acl_grant: TableAclGrantMap,
  pub(super) col_acl_grant: ColAclGrantMap,
  pub(super) fk_conindid_map: FkConindidMap,
  pub(super) obj_acl_grant: ObjAclGrantMap,
  pub(super) obj_acl_explicit: ObjAclExplicitSet,
  pub(super) obj_owner_map: ObjOwnerMap,
  pub(super) default_acl_map: HashMap<ScopeKey, Vec<DefaultAclMeta>>,
  pub(super) catalog_epoch: u64,
  pub(super) activity_li: Vec<ActivityMeta>,
  pub(super) replication_li: Vec<ReplicationMeta>,
  pub(super) signal_li: Option<Rc<RefCell<Vec<BackendSignal>>>>,
}

impl SnapshotSource {
  /// Builds a source from one materialized snapshot.
  pub fn from_snapshot(snapshot: &SchemaSnapshot) -> Self {
    Self::from_shared(
      snapshot.org_id(),
      SharedSnapshotParts {
        db_li: Rc::from(snapshot.db_li()),
        schema_li: Rc::from(snapshot.schema_li()),
        table_li: Rc::new(snapshot.table_li().to_vec()),
        view_li: Rc::from(snapshot.view_li()),
        sequence_li: Rc::from(snapshot.sequence_li()),
        enum_li: Rc::from(snapshot.enum_li()),
      },
    )
  }

  /// Builds a source sharing pre-built immutable catalog slices (`GV8_14`).
  pub fn from_shared(org_id: OrgId, parts: SharedSnapshotParts) -> Self {
    let mut source = Self {
      org_id,
      db_li: parts.db_li,
      schema_li: parts.schema_li,
      table_li: parts.table_li,
      view_li: parts.view_li,
      sequence_li: parts.sequence_li,
      enum_li: parts.enum_li,
      oid_index: HashMap::new(),
      name_index: HashMap::new(),
      table_index: HashMap::new(),
      schema_index: HashMap::new(),
      view_index: HashMap::new(),
      sequence_index: HashMap::new(),
      enum_index: HashMap::new(),
      schema_id_index: HashMap::new(),
      view_oid_index: HashMap::new(),
      enum_oid_index: HashMap::new(),
      enum_name_index: HashMap::new(),
      trigger_oid_index: HashMap::new(),
      db_index: HashMap::new(),
      schema_key_set: HashSet::new(),
      schema_db_map: HashMap::new(),
      role_li: Vec::new(),
      role_config: HashMap::default(),
      role_edge_li: Vec::new(),
      db_grant_set: Rc::default(),
      role_member_li: Vec::new(),
      role_oid_index: HashMap::new(),
      role_id_index: HashMap::new(),
      org_name_map: HashMap::new(),
      view_def: HashMap::new(),
      routine_map: HashMap::new(),
      extension_map: HashMap::new(),
      available_extension_map: HashMap::new(),
      trigger_map: HashMap::new(),
      trigger_table_map: HashMap::new(),
      inherit_map: HashMap::new(),
      partition_key_map: HashMap::new(),
      publication_map: HashMap::new(),
      subscription_map: HashMap::new(),
      replication_slot_map: HashMap::new(),
      table_acl: HashMap::new(),
      table_acl_grant: HashMap::new(),
      col_acl_grant: HashMap::new(),
      fk_conindid_map: HashMap::new(),
      obj_acl_grant: HashMap::new(),
      obj_acl_explicit: HashSet::new(),
      obj_owner_map: HashMap::new(),
      default_acl_map: HashMap::new(),
      catalog_epoch: 0,
      activity_li: Vec::new(),
      replication_li: Vec::new(),
      signal_li: None,
    };
    source.rebuild_index();
    source
  }

  /// Builds a source directly from catalog rows.
  pub fn new(
    org_id: OrgId,
    db_li: Vec<DatabaseMeta>,
    schema_li: Vec<SchemaMeta>,
    table_li: Vec<TableSnapshot>,
    view_li: Vec<ViewMeta>,
    sequence_li: Vec<SequenceMeta>,
  ) -> Self {
    Self::from_shared(
      org_id,
      SharedSnapshotParts {
        db_li: Rc::from(db_li),
        schema_li: Rc::from(schema_li),
        table_li: Rc::new(table_li),
        view_li: Rc::from(view_li),
        sequence_li: Rc::from(sequence_li),
        enum_li: Rc::default(),
      },
    )
  }

  /// Connected database used by the unscoped builders.
  ///
  /// A session snapshot carries every sibling database in `db_li` so that
  /// `pg_database` lists them, but its schema, table, view and sequence rows
  /// only cover the connected database. Anchoring on those rows therefore
  /// identifies the session scope, whereas `db_li` order is arbitrary.
  pub(super) fn default_db(&self) -> DatabaseId {
    self
      .schema_li
      .first()
      .map(|schema| schema.db_id)
      .or_else(|| self.table_li.first().map(|table| table.meta.db_id))
      .or_else(|| {
        self
          .sequence_li
          .first()
          .and_then(|sequence| self.db_for_schema(sequence.schema_id))
      })
      .or_else(|| {
        self
          .view_li
          .first()
          .and_then(|view| self.db_for_schema(view.schema_id))
      })
      .unwrap_or_else(|| {
        self
          .db_li
          .first()
          .map_or(DatabaseId::new(0), |meta| meta.db_id)
      })
  }

  /// Rebuilds every index.
  pub fn rebuild_index(&mut self) {
    self.oid_index.clear();
    self.name_index.clear();
    self.table_index.clear();
    self.db_index.clear();
    for (index, database) in self.db_li.iter().enumerate() {
      self.db_index.insert(database.db_id.get(), index);
    }
    for index in 0..self.table_li.len() {
      self.index_table(index);
    }
    self.rebuild_scope_index();
  }

  pub(super) fn index_table(&mut self, index: usize) {
    let meta = &self.table_li[index].meta;
    let scope = (self.org_id.get(), meta.db_id.get());
    self
      .oid_index
      .insert((meta.org_id.get(), meta.db_id.get(), meta.pg_oid), index);
    self
      .name_index
      .entry(name_hash(meta.name.as_str()))
      .or_default()
      .push((
        meta.org_id.get(),
        meta.db_id.get(),
        meta.schema_id.get(),
        meta.name.to_string(),
        index,
      ));
    self.table_index.entry(scope).or_default().push(index);
  }

  pub(super) fn rebuild_scope_index(&mut self) {
    self.schema_index.clear();
    self.view_index.clear();
    self.sequence_index.clear();
    self.enum_index.clear();
    self.schema_id_index.clear();
    self.view_oid_index.clear();
    self.enum_oid_index.clear();
    self.enum_name_index.clear();
    self.schema_key_set.clear();
    self.schema_db_map.clear();
    for index in 0..self.schema_li.len() {
      self.index_scope_item(index, ScopeCollection::Schema);
    }
    for index in 0..self.view_li.len() {
      self.index_scope_item(index, ScopeCollection::View);
    }
    for index in 0..self.sequence_li.len() {
      self.index_scope_item(index, ScopeCollection::Sequence);
    }
    for index in 0..self.enum_li.len() {
      self.index_scope_item(index, ScopeCollection::Enum);
    }
  }

  fn index_scope_item(&mut self, index: usize, collection: ScopeCollection) {
    match collection {
      ScopeCollection::Schema => {
        let Some(schema) = self.schema_li.get(index) else {
          return;
        };
        let key = (self.org_id.get(), schema.db_id.get());
        self.schema_index.entry(key).or_default().push(index);
        self.schema_id_index.insert(
          (
            self.org_id.get(),
            schema.db_id.get(),
            schema.schema_id.get(),
          ),
          index,
        );
        self.schema_key_set.insert((
          self.org_id.get(),
          schema.db_id.get(),
          schema.schema_id.get(),
        ));
        self
          .schema_db_map
          .insert(schema.schema_id.get(), schema.db_id);
      }
      ScopeCollection::View => {
        if let Some(view) = self.view_li.get(index)
          && let Some(db_id) = self.db_for_schema(view.schema_id)
        {
          self
            .view_index
            .entry((self.org_id.get(), db_id.get()))
            .or_default()
            .push(index);
          self
            .view_oid_index
            .insert((self.org_id.get(), db_id.get(), view.view_id), index);
        }
      }
      ScopeCollection::Sequence => {
        if let Some(sequence) = self.sequence_li.get(index)
          && let Some(db_id) = self.db_for_schema(sequence.schema_id)
        {
          self
            .sequence_index
            .entry((self.org_id.get(), db_id.get()))
            .or_default()
            .push(index);
        }
      }
      ScopeCollection::Enum => {
        if let Some(item) = self.enum_li.get(index)
          && let Some(db_id) = self.db_for_schema(item.schema_id)
        {
          let scope = (self.org_id.get(), db_id.get());
          self.enum_index.entry(scope).or_default().push(index);
          self
            .enum_oid_index
            .insert((scope.0, scope.1, item.pg_oid), index);
          self
            .enum_oid_index
            .insert((scope.0, scope.1, item.array_oid), index);
          self
            .enum_name_index
            .entry((
              scope.0,
              scope.1,
              item.schema_id.get(),
              name_hash(item.name.as_str()),
            ))
            .or_default()
            .push(index);
        }
      }
    }
  }

  fn db_for_schema(&self, schema_id: SchemaId) -> Option<DatabaseId> {
    if let Some(db_id) = self.schema_db_map.get(&schema_id.get()).copied() {
      return Some(db_id);
    }
    if matches!(
      schema_id,
      crate::PG_CATALOG_SCHEMA_ID
        | crate::INFORMATION_SCHEMA_ID
        | crate::ANYDB_SCHEMA_ID
        | crate::CRON_SCHEMA_ID
    ) {
      return self
        .schema_li
        .first()
        .map(|schema| schema.db_id)
        .or_else(|| self.table_li.first().map(|table| table.meta.db_id))
        .or_else(|| self.db_li.first().map(|meta| meta.db_id));
    }
    None
  }

  /// Rebuilds the role OID and role id point indexes.
  pub fn rebuild_role_index(&mut self) {
    self.role_oid_index.clear();
    self.role_id_index.clear();
    for index in 0..self.role_li.len() {
      self.index_role(index);
    }
  }

  fn index_role(&mut self, index: usize) {
    let role = &self.role_li[index];
    let org = role.org_id.get();
    self.role_oid_index.insert((org, role.pg_oid), index);
    self.role_id_index.insert((org, role.role_id.get()), index);
  }

  /// Org this source models.
  pub const fn org_id(&self) -> OrgId {
    self.org_id
  }
}

#[derive(Clone, Copy)]
enum ScopeCollection {
  Schema,
  View,
  Sequence,
  Enum,
}
