use core::cell::RefCell;
use std::rc::Rc;

use super::*;

impl SnapshotSource {
  /// Shares the tenant's explicit database admissions with the login snapshot.
  #[must_use]
  pub fn with_db_grant_set(mut self, grants: Rc<HashSet<(DatabaseId, RoleId)>>) -> Self {
    self.db_grant_set = grants;
    self
  }

  /// Attaches the complete membership catalog independently of inherited privileges.
  #[must_use]
  pub fn with_role_edge_li(mut self, edges: Vec<PgRoleEdge>) -> Self {
    self.role_edge_li = edges;
    self
  }

  /// Records an explicit role setting without combining global and local scopes.
  pub fn push_role_setting(
    &mut self,
    role: RoleId,
    db: Option<DatabaseId>,
    setting_li: Vec<String>,
  ) {
    let config = self.role_config.entry(role).or_default();
    if let Some(db) = db {
      config.scope_li.push((db, setting_li));
    } else {
      config.global = setting_li;
    }
    self.catalog_epoch = self.catalog_epoch.saturating_add(1);
  }

  /// Attaches the org role membership pairs `(granted role, member role)`.
  #[must_use]
  pub fn with_role_member_li(mut self, role_member_li: Vec<(String, String)>) -> Self {
    self.role_member_li = role_member_li;
    self
  }

  /// Attaches the catalog mutation epoch this snapshot reflects.
  #[must_use]
  pub const fn with_catalog_epoch(mut self, catalog_epoch: u64) -> Self {
    self.catalog_epoch = catalog_epoch;
    self
  }

  /// Records one explicit grant on `table_id`.
  pub fn push_table_acl(
    &mut self,
    db_id: DatabaseId,
    table_id: TableId,
    role_id: RoleId,
    bits: u16,
  ) {
    self.push_table_acl_grant(db_id, table_id, (role_id, bits, 0, RoleId::new(0)));
  }

  /// Records one explicit grant `(role_id, bits, grant_option_bits, grantor)` on `table_id`.
  pub fn push_table_acl_grant(
    &mut self,
    db_id: DatabaseId,
    table_id: TableId,
    entry: TableAclGrantEntry,
  ) {
    let (role_id, bits, grant_option_bits, grantor) = entry;
    let key = (self.org_id.get(), db_id.get(), table_id.get());
    let entry_li = self.table_acl.entry(key).or_default();
    match entry_li.iter_mut().find(|(grantee, _)| *grantee == role_id) {
      Some((_, granted)) => *granted |= bits,
      None => entry_li.push((role_id, bits)),
    }
    let grant_li = self.table_acl_grant.entry(key).or_default();
    match grant_li
      .iter_mut()
      .find(|(grantee, _, _, cur_grantor)| *grantee == role_id && *cur_grantor == grantor)
    {
      Some((_, granted, grant_opt, _)) => {
        *granted |= bits;
        *grant_opt |= grant_option_bits & bits;
      }
      None => grant_li.push((role_id, bits, grant_option_bits & bits, grantor)),
    }
    self.catalog_epoch = self.catalog_epoch.saturating_add(1);
  }

  /// Records one explicit column-level grant `(role_id, bits, grant_option_bits, grantor)`.
  pub fn push_col_acl_grant(
    &mut self,
    db_id: DatabaseId,
    table_id: TableId,
    col_id: ColId,
    entry: TableAclGrantEntry,
  ) {
    let (role_id, bits, grant_option_bits, grantor) = entry;
    let key = (self.org_id.get(), db_id.get(), table_id.get(), col_id.get());
    let grant_li = self.col_acl_grant.entry(key).or_default();
    match grant_li
      .iter_mut()
      .find(|(grantee, _, _, cur_grantor)| *grantee == role_id && *cur_grantor == grantor)
    {
      Some((_, granted, grant_opt, _)) => {
        *granted |= bits;
        *grant_opt |= grant_option_bits & bits;
      }
      None => grant_li.push((role_id, bits, grant_option_bits & bits, grantor)),
    }
    self.catalog_epoch = self.catalog_epoch.saturating_add(1);
  }

  /// Records the bound `(ref_index_oid, ref_is_pk)` for one foreign-key constraint.
  pub fn push_fk_conindid(
    &mut self,
    db_id: DatabaseId,
    table_id: TableId,
    con_oid: u32,
    ref_index_oid: u32,
    ref_is_pk: bool,
  ) {
    self.fk_conindid_map.insert(
      (self.org_id.get(), db_id.get(), table_id.get(), con_oid),
      (ref_index_oid, ref_is_pk),
    );
    self.catalog_epoch = self.catalog_epoch.saturating_add(1);
  }

  /// Records one explicit non-table object grant `(kind, obj_id)` with `grantor`.
  pub fn push_obj_acl_grant(
    &mut self,
    db_id: DatabaseId,
    kind: u8,
    obj_id: u64,
    entry: TableAclGrantEntry,
  ) {
    let (role_id, bits, grant_option_bits, grantor) = entry;
    let key = (self.org_id.get(), db_id.get(), kind, obj_id);
    self.obj_acl_explicit.insert(key);
    let grant_li = self.obj_acl_grant.entry(key).or_default();
    match grant_li
      .iter_mut()
      .find(|(grantee, _, _, cur_grantor)| *grantee == role_id && *cur_grantor == grantor)
    {
      Some((_, granted, grant_opt, _)) => {
        *granted |= bits;
        *grant_opt |= grant_option_bits & bits;
      }
      None => grant_li.push((role_id, bits, grant_option_bits & bits, grantor)),
    }
    self.catalog_epoch = self.catalog_epoch.saturating_add(1);
  }

  /// Marks `(kind, obj_id)` as having an explicit (possibly empty) ACL record.
  pub fn mark_obj_acl_explicit(&mut self, db_id: DatabaseId, kind: u8, obj_id: u64) {
    self
      .obj_acl_explicit
      .insert((self.org_id.get(), db_id.get(), kind, obj_id));
    self.catalog_epoch = self.catalog_epoch.saturating_add(1);
  }

  /// Records the explicit owner role of one non-table object `(kind, obj_id)`.
  pub fn set_obj_owner(&mut self, db_id: DatabaseId, kind: u8, obj_id: u64, owner: RoleId) {
    self
      .obj_owner_map
      .insert((self.org_id.get(), db_id.get(), kind, obj_id), owner);
    self.catalog_epoch = self.catalog_epoch.saturating_add(1);
  }

  /// Appends one `ALTER DEFAULT PRIVILEGES` entry for `db_id`.
  pub fn push_default_acl(&mut self, db_id: DatabaseId, entry: DefaultAclMeta) {
    self
      .default_acl_map
      .entry((self.org_id.get(), db_id.get()))
      .or_default()
      .push(entry);
    self.catalog_epoch = self.catalog_epoch.saturating_add(1);
  }

  /// Registers declarative partition strategy and key columns for `table_oid`.
  pub fn push_partition_key(
    &mut self,
    db_id: DatabaseId,
    table_oid: u32,
    strategy: PartitionStrategy,
    key_col_li: Vec<String>,
  ) {
    self.partition_key_map.insert(
      (self.org_id.get(), db_id.get(), table_oid),
      (strategy, key_col_li),
    );
    self.catalog_epoch = self.catalog_epoch.saturating_add(1);
  }

  /// Attaches display names for orgs outside the modeled one.
  #[must_use]
  pub fn with_org_name_map(mut self, org_name_map: HashMap<u64, String>) -> Self {
    self.org_name_map = org_name_map;
    self
  }

  /// Attaches user-defined enum type rows.
  #[must_use]
  pub fn with_enum_li(mut self, enum_li: Vec<EnumTypeMeta>) -> Self {
    self.enum_li = Rc::from(enum_li);
    self.rebuild_scope_index();
    self
  }

  /// Attaches user-defined routine rows for `pg_proc` to the first database.
  #[must_use]
  pub fn with_routine_li(self, routine_li: Vec<RoutineMeta>) -> Self {
    let db_id = self.default_db();
    self.with_routine_li_for(db_id, routine_li)
  }

  /// Attaches user-defined routine rows to one database.
  #[must_use]
  pub fn with_routine_li_for(mut self, db_id: DatabaseId, routine_li: Vec<RoutineMeta>) -> Self {
    self
      .routine_map
      .insert((self.org_id.get(), db_id.get()), routine_li);
    self
  }

  /// Attaches installed extension rows for `pg_extension` to the first database.
  #[must_use]
  pub fn with_extension_li(self, extension_li: Vec<ExtensionMeta>) -> Self {
    let db_id = self.default_db();
    self.with_extension_li_for(db_id, extension_li)
  }

  /// Attaches installed extension rows to one database.
  #[must_use]
  pub fn with_extension_li_for(
    mut self,
    db_id: DatabaseId,
    extension_li: Vec<ExtensionMeta>,
  ) -> Self {
    self
      .extension_map
      .insert((self.org_id.get(), db_id.get()), extension_li);
    self
  }

  /// Attaches available extension rows to the first database.
  #[must_use]
  pub fn with_available_extension_li(self, available_li: Vec<AvailableExtensionMeta>) -> Self {
    let db_id = self.default_db();
    self.with_available_extension_li_for(db_id, available_li)
  }

  /// Attaches available extension rows to one database.
  #[must_use]
  pub fn with_available_extension_li_for(
    mut self,
    db_id: DatabaseId,
    available_li: Vec<AvailableExtensionMeta>,
  ) -> Self {
    self
      .available_extension_map
      .insert((self.org_id.get(), db_id.get()), available_li);
    self
  }

  /// Attaches user-defined trigger rows for `pg_trigger` to the first database.
  #[must_use]
  pub fn with_trigger_li(self, trigger_li: Vec<TriggerMeta>) -> Self {
    let db_id = self.default_db();
    self.with_trigger_li_for(db_id, trigger_li)
  }

  /// Attaches user-defined trigger rows to one database.
  #[must_use]
  pub fn with_trigger_li_for(mut self, db_id: DatabaseId, trigger_li: Vec<TriggerMeta>) -> Self {
    let scope = (self.org_id.get(), db_id.get());
    self
      .trigger_oid_index
      .retain(|(org, db, _), _| (*org, *db) != scope);
    for (index, trigger) in trigger_li.iter().enumerate() {
      self
        .trigger_table_map
        .entry((scope.0, scope.1, trigger.table_oid))
        .or_default()
        .push(trigger.clone());
      self
        .trigger_oid_index
        .insert((scope.0, scope.1, trigger.oid), index);
    }
    self.trigger_map.insert(scope, trigger_li);
    self
  }

  /// Attaches inheritance edges to one database.
  #[must_use]
  pub fn with_inherit_li_for(
    mut self,
    db_id: DatabaseId,
    inherit_li: Vec<(u32, u32, i32, bool)>,
  ) -> Self {
    self
      .inherit_map
      .insert((self.org_id.get(), db_id.get()), inherit_li);
    self
  }

  /// Attaches publication rows to the first database.
  #[must_use]
  pub fn with_publication_li(self, publication_li: Vec<PublicationMeta>) -> Self {
    let db_id = self.default_db();
    self.with_publication_li_for(db_id, publication_li)
  }

  /// Attaches publication rows to one database.
  #[must_use]
  pub fn with_publication_li_for(
    mut self,
    db_id: DatabaseId,
    publication_li: Vec<PublicationMeta>,
  ) -> Self {
    self
      .publication_map
      .insert((self.org_id.get(), db_id.get()), publication_li);
    self
  }

  /// Attaches subscription rows to the first database.
  #[must_use]
  pub fn with_subscription_li(self, subscription_li: Vec<SubscriptionMeta>) -> Self {
    let db_id = self.default_db();
    self.with_subscription_li_for(db_id, subscription_li)
  }

  /// Attaches subscription rows to one database.
  #[must_use]
  pub fn with_subscription_li_for(
    mut self,
    db_id: DatabaseId,
    subscription_li: Vec<SubscriptionMeta>,
  ) -> Self {
    self
      .subscription_map
      .insert((self.org_id.get(), db_id.get()), subscription_li);
    self
  }

  /// Attaches logical replication slot rows to the first database.
  #[must_use]
  pub fn with_replication_slot_li(self, slot_li: Vec<ReplicationSlotMeta>) -> Self {
    let db_id = self.default_db();
    self.with_replication_slot_li_for(db_id, slot_li)
  }

  /// Attaches logical replication slot rows to one database.
  #[must_use]
  pub fn with_replication_slot_li_for(
    mut self,
    db_id: DatabaseId,
    slot_li: Vec<ReplicationSlotMeta>,
  ) -> Self {
    self
      .replication_slot_map
      .insert((self.org_id.get(), db_id.get()), slot_li);
    self
  }

  /// Attaches cluster-wide backend activity rows.
  #[must_use]
  pub fn with_activity_li(mut self, activity_li: Vec<ActivityMeta>) -> Self {
    self.activity_li = activity_li;
    self
  }

  /// Attaches cluster-wide WAL sender rows.
  #[must_use]
  pub fn with_replication_li(mut self, replication_li: Vec<ReplicationMeta>) -> Self {
    self.replication_li = replication_li;
    self
  }

  /// Records every delegated backend signal into `signal_li`.
  #[must_use]
  pub fn with_signal_li(mut self, signal_li: Rc<RefCell<Vec<BackendSignal>>>) -> Self {
    self.signal_li = Some(signal_li);
    self
  }

  /// Registers the org role namespace and refreshes the role indexes.
  ///
  /// A source models exactly one org, so roles of other orgs are dropped
  /// rather than widening the isolation boundary the point indexes enforce.
  pub fn with_role_li(mut self, mut role_li: Vec<PgRoleMeta>) -> Self {
    role_li.retain(|role| role.org_id == self.org_id);
    self.role_li = role_li;
    self.rebuild_role_index();
    self
  }

  /// Registers one more table and refreshes the point indexes incrementally.
  pub fn push_table(&mut self, table: TableSnapshot) {
    let slot = self.table_li.len();
    Rc::make_mut(&mut self.table_li).push(table);
    self.index_table(slot);
    self.catalog_epoch = self.catalog_epoch.saturating_add(1);
  }

  /// Records the defining SQL of one view in the first database.
  pub fn with_view_definition(self, view_id: u32, definition: impl Into<String>) -> Self {
    let db_id = self.default_db();
    self.with_view_definition_for(db_id, view_id, definition)
  }

  /// Records the defining SQL of one view in one database.
  pub fn with_view_definition_for(
    mut self,
    db_id: DatabaseId,
    view_id: u32,
    definition: impl Into<String>,
  ) -> Self {
    self
      .view_def
      .insert((db_id.get(), view_id), definition.into());
    self
  }
}
