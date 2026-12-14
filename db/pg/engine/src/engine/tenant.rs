//! Tenant, role, database and usage administration.

use super::*;
use crate::repl::EmbedReplSlotView;

impl<B: KvClient> EngineCtx<B> {
  /// Records a compacted billing usage slice into the per-core committed map.
  pub fn record_usage_compaction(&self, slice: UsageSlice) {
    if slice.is_zero() {
      return;
    }
    let mut map = self.runtime.usage_committed.borrow_mut();
    map
      .entry((slice.tenant_id, slice.db_id))
      .and_modify(|prev| prev.merge(slice))
      .or_insert(slice);
  }

  /// Returns the committed billing slice observed for `(tenant_id, db_id)`.
  pub fn committed_usage(&self, tenant_id: TenantId, db_id: DatabaseId) -> UsageSlice {
    self
      .runtime
      .usage_committed
      .borrow()
      .get(&(tenant_id.get(), db_id.get()))
      .copied()
      .unwrap_or_default()
  }

  /// Opens a read-only view of the logical replication slots of one database.
  ///
  /// Slot inspection only reads catalog rows, so it never depends on this
  /// core's GC source; a polling stream uses [`Self::repl_backend_with`] and
  /// selects its feed body and GC source explicitly.
  #[must_use]
  pub fn repl_backend(&self, tenant_id: u64, db_id: u64) -> EmbedReplSlotView<B> {
    EmbedReplSlotView::new(self.backend.clone(), tenant_id, db_id)
  }

  /// Materializes a binder catalog snapshot for `(tenant_id, db_id)`.
  pub(crate) fn build_catalog_snapshot(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    db: DatabaseMeta,
    owner_role_id: RoleId,
    temp_owner: Option<u32>,
  ) -> EmbedCatalog {
    let dir = self.catalog.dir.borrow();
    // `pg_database` must name every database of the tenant, not only the
    // connected one, so the binder snapshot carries the sibling metadata.
    let mut db_li: Vec<DatabaseMeta> = dir
      .database_li(tenant_id)
      .map(|(name, id)| {
        if id == db_id {
          db.clone()
        } else if let Some(cached) = dir.database_meta(tenant_id, id) {
          cached.clone()
        } else {
          DatabaseMeta {
            pg_oid: seed_oid(name.as_str()),
            db_id: id,
            owner_role_id,
            name: name.clone(),
            datlocale: LocalHipStr::from("C"),
            datlocprovider: 'c',
            encoding: 6,
            collate: LocalHipStr::from("C"),
            ctype: LocalHipStr::from("C"),
            timeout_ceiling: TimeoutCeiling::default(),
            max_conn: 0,
            is_template: false,
            allow_connections: true,
          }
        }
      })
      .collect();
    if !db_li.iter().any(|item| item.db_id == db_id) {
      db_li.push(db.clone());
    }
    let mut schema_li: Vec<SchemaMeta> = dir.schema_li(tenant_id, db_id).cloned().collect();
    if schema_li.is_empty() {
      schema_li.push(SchemaMeta {
        schema_id: DEFAULT_SCHEMA_ID,
        db_id,
        name: LocalHipStr::from("public"),
        owner_role_id,
      });
    }
    let enum_li: Vec<EnumTypeMeta> = dir.enum_li(tenant_id, db_id).cloned().collect();
    let table_li: Vec<TableSnapshot> = dir
      .table_li(tenant_id, db_id)
      .filter(|(_, table)| {
        table
          .temp_owner
          .is_none_or(|owner| Some(owner) == temp_owner)
      })
      .map(|(_, table)| TableSnapshot {
        meta: table.meta.clone(),
        policy_li: table.policy_li.clone(),
        fk_li: table.fk_li.clone(),
        auto_id_col_li: table.identity_col.into_iter().collect(),
      })
      .collect();
    // A temporary namespace has no persisted schema row, so the snapshot
    // synthesizes exactly the caller's `pg_temp_<pid>` entry. Other sessions'
    // temporary schemas are never visible.
    if let Some(pid) = temp_owner
      && table_li
        .iter()
        .any(|table| table.meta.schema_id == temp_schema_id(pid))
      && !schema_li
        .iter()
        .any(|schema| schema.schema_id == temp_schema_id(pid))
    {
      schema_li.push(SchemaMeta {
        schema_id: temp_schema_id(pid),
        db_id,
        name: LocalHipStr::from(temp_schema_name(pid)),
        owner_role_id,
      });
    }
    let view_li = dir
      .view_li(tenant_id, db_id)
      .map(|entry| entry.meta.clone())
      .collect();
    let sequence_li = dir
      .sequence_li(tenant_id, db_id)
      .map(|entry| entry.meta.clone())
      .collect();
    let schema_for_id = |schema_id: SchemaId| -> String {
      schema_li
        .iter()
        .find(|schema| schema.schema_id == schema_id)
        .map_or_else(|| String::from("public"), |schema| schema.name.to_string())
    };
    let publication_li = dir
      .publication_li(tenant_id, db_id)
      .map(|entry| PublicationMeta {
        oid: if entry.pg_oid != 0 {
          entry.pg_oid
        } else {
          seed_oid(&format!("publication.{}", entry.name))
        },
        name: entry.name.clone(),
        owner_oid: owner_role_id.get() as u32,
        all_tables: entry.all_table,
        table_li: entry
          .table_name_li
          .iter()
          .map(|raw| {
            // A publication keeps the qualifier the caller wrote, so
            // `schema.table` must be split before catalog rows are emitted.
            let (schema, name) = match raw.rsplit_once('.') {
              Some((schema, name)) => (schema.to_owned(), name.to_owned()),
              None => {
                let schema = dir.table(tenant_id, db_id, raw).map_or_else(
                  || String::from("public"),
                  |table| schema_for_id(table.meta.schema_id),
                );
                (schema, raw.clone())
              }
            };
            PublicationTableMeta {
              schema,
              name,
              attnames: None,
              rowfilter: None,
            }
          })
          .collect(),
      })
      .collect();
    let subscription_li = dir
      .subscription_li(tenant_id, db_id)
      .map(|entry| SubscriptionMeta {
        oid: if entry.pg_oid != 0 {
          entry.pg_oid
        } else {
          seed_oid(&format!("subscription.{}", entry.name))
        },
        name: entry.name.clone(),
        owner_oid: owner_role_id.get() as u32,
        enabled: entry.enabled,
        slot_name: (!entry.slot_name.is_empty()).then(|| entry.slot_name.clone()),
        conninfo: entry.conninfo.clone(),
        pub_li: entry.pub_li.clone(),
        binary: entry.binary,
        active: entry.enabled && !entry.conninfo.trim().is_empty(),
        worker_pid: 0,
        received_lsn: 0,
        latest_end_lsn: 0,
      })
      .collect();
    let table_by_id: HashMap<u64, &TableSnapshot> = table_li
      .iter()
      .map(|table| (table.meta.table_id.get(), table))
      .collect();
    let trigger_li = self
      .tier2
      .trigger_snapshot_li()
      .into_iter()
      .filter_map(|(table_id, trigger)| {
        let table = table_by_id.get(&table_id)?;
        Some(TriggerMeta {
          oid: seed_oid(&format!(
            "trigger.{}.{}",
            table.meta.pg_oid,
            trigger.name.as_str()
          )),
          table_oid: table.meta.pg_oid,
          // Match the `pg_proc` OID the routine catalog derives so
          // `pg_trigger.tgfoid` joins to the trigger function. Trigger
          // functions take no arguments and default to the `public` schema.
          function_oid: {
            let lower = trigger.function.as_str().to_ascii_lowercase();
            let sig = if lower.contains('.') {
              lower
            } else {
              format!("public.{lower}")
            };
            seed_oid(&format!("routine.pl.{sig}()"))
          },
          name: trigger.name.to_string(),
          schema: schema_for_id(table.meta.schema_id),
          table: table.meta.name.to_string(),
          timing: match trigger.timing {
            Timing::Before => 'B',
            Timing::InsteadOf => 'I',
            Timing::After => 'A',
          },
          for_each_row: trigger.level == Level::Row,
          event_li: [
            (Event::Insert, 'I'),
            (Event::Update, 'U'),
            (Event::Delete, 'D'),
            (Event::Truncate, 'T'),
          ]
          .into_iter()
          .filter_map(|(event, code)| trigger.event_set.has(event).then_some(code))
          .collect(),
          when_expr: trigger.when_expr.as_ref().map(ToString::to_string),
          function: trigger.function.to_string(),
          arg_li: trigger.arg_li.iter().map(ToString::to_string).collect(),
          enabled: trigger.enable.as_char(),
        })
      })
      .collect();
    EmbedCatalog {
      db_li,
      schema_li,
      table_li,
      view_li,
      sequence_li,
      enum_li,
      role_li: Vec::new(),
      role_member_li: Vec::new(),
      trigger_li,
      publication_li,
      subscription_li,
      replication_slot_li: Vec::new(),
      plugin_reg: Some(Rc::clone(&self.plugin.reg)),
      sql_func_li: self.tier2.sql_function_li(tenant_id, db_id),
    }
  }

  /// Installs the worker usage sink bound to the Infra collector ring.
  pub fn set_usage_sink(&self, sink: UsageSink) {
    *self.runtime.usage_sink.borrow_mut() = Some(sink);
  }

  /// Builds the TiKV-backed usage store of this core.
  ///
  /// The embedded engine occupies one keyspace for both control-plane data and
  /// user data, so the same backend serves the engine bucket and the tenant
  /// total; the target discriminant keeps their idempotency sequences apart.
  /// # Errors
  ///
  /// Returns a configuration failure when no KV backend is reachable.
  pub fn usage_store(&self) -> Result<TiKvUsageStore<B>> {
    let backend = self.store.sys_backend.clone();
    Ok(TiKvUsageStore::new(backend.clone()).with_engine(EngineKind::Pg, backend))
  }

  /// Installs the invalidation producer forwarding local DDL updates to the Infra core.
  pub fn set_invalidation_tx(&self, tx: MAsyncTx<mpmc::Ring<CatalogInvalidation>>) {
    *self.inval.inv_tx.borrow_mut() = Some(tx);
  }

  /// Registers one per-core tenant plane for local snapshot invalidation.
  pub(crate) fn register_tenant_plane(&self, plane: &Rc<EmbedTenantPlane<B>>) {
    let mut plane_li = self.inval.tenant_plane_li.borrow_mut();
    plane_li.retain(|weak| weak.strong_count() > 0);
    plane_li.push(Rc::downgrade(plane));
  }

  /// Builds the TiKV-backed tenant control-plane store of this core.
  /// # Errors
  ///
  /// Returns a configuration failure when no KV backend is reachable.
  pub fn tenant_store(&self) -> Result<TiKvTenantStore<B>> {
    Ok(TiKvTenantStore::new(self.store.sys_backend.clone()))
  }

  /// Forwards one tenant control-plane change to every sibling worker core.
  ///
  /// The issuing core already refreshed its own snapshot; the Infra core fans
  /// the targeted invalidation out so a second SQL core never serves the old
  /// role, membership or database list.
  fn forward_tenant_invalidation(&self, tenant_id: TenantId) {
    self.forward_invalidation(CatalogInvalidation::tenant(tenant_id.get()));
  }

  /// Applies one invalidation to every live tenant plane of this core.
  pub(crate) fn invalidate_tenant_plane_li(&self, msg: TenantInvalidation) {
    let mut plane_li = self.inval.tenant_plane_li.borrow_mut();
    plane_li.retain(|weak| match weak.upgrade() {
      Some(plane) => {
        plane.apply_invalidation(msg);
        true
      }
      None => false,
    });
  }

  /// Replaces one tenant primary row and its name index.
  ///
  /// The write is incremental: child allocations, roles, ACLs and bindings are
  /// never rewritten, so a tenant policy change cannot erase dynamic ACL state.
  ///
  /// # Errors
  ///
  /// Returns the `<prefix>_sys` write failure.
  pub async fn update_tenant(&self, meta: &TenantMeta) -> Result<()> {
    let store = self.tenant_store()?;
    let commit_ts = store.upsert_tenant(meta, TimeoutBudget::empty()).await?;
    self.ensure_pg_allocation(meta.tenant_id).await?;
    self
      .catalog
      .dir
      .borrow_mut()
      .insert_tenant(meta.name.as_str(), meta.tenant_id);
    self.invalidate_tenant_cache(meta.tenant_id);
    self.invalidate_tenant_plane_li(TenantInvalidation::tenant(meta.tenant_id, commit_ts));
    self.forward_tenant_invalidation(meta.tenant_id);
    Ok(())
  }

  /// Creates one role row and its name index without touching tenant children.
  ///
  /// # Errors
  ///
  /// Returns the `<prefix>_sys` write failure.
  pub async fn register_role(&self, meta: &TenantRole) -> Result<()> {
    let store = self.tenant_store()?;
    let commit_ts = store.create_role(meta, TimeoutBudget::empty()).await?;
    self.invalidate_tenant_cache(meta.tenant_id);
    self.invalidate_tenant_plane_li(TenantInvalidation::tenant(meta.tenant_id, commit_ts));
    self.forward_tenant_invalidation(meta.tenant_id);
    Ok(())
  }

  /// Replaces one role row and moves its name index on rename.
  ///
  /// # Errors
  ///
  /// Returns the `<prefix>_sys` write failure.
  pub async fn alter_role(&self, meta: &TenantRole) -> Result<()> {
    self.alter_role_budget(meta, TimeoutBudget::empty()).await
  }

  /// Replaces one role under an explicit statement budget.
  pub async fn alter_role_budget(&self, meta: &TenantRole, budget: TimeoutBudget) -> Result<()> {
    let store = self.tenant_store()?;
    let commit_ts = store.alter_role(meta, budget).await?;
    self.invalidate_tenant_cache(meta.tenant_id);
    self.invalidate_tenant_plane_li(TenantInvalidation::tenant(meta.tenant_id, commit_ts));
    self.forward_tenant_invalidation(meta.tenant_id);
    Ok(())
  }

  /// Drops one role, its name index and every membership edge of its degree.
  ///
  /// # Errors
  ///
  /// Returns the `<prefix>_sys` write failure.
  pub async fn drop_role(&self, tenant_id: TenantId, role_id: RoleId) -> Result<()> {
    self
      .drop_role_budget(tenant_id, role_id, TimeoutBudget::empty())
      .await
  }

  /// Drops one role under an explicit statement budget.
  pub async fn drop_role_budget(
    &self,
    tenant_id: TenantId,
    role_id: RoleId,
    budget: TimeoutBudget,
  ) -> Result<()> {
    let store = self.tenant_store()?;
    let commit_ts = store
      .drop_role(tenant_id, EngineKind::Pg, role_id, budget)
      .await?;
    self.invalidate_tenant_cache(tenant_id);
    self.invalidate_tenant_plane_li(TenantInvalidation::tenant(tenant_id, commit_ts));
    self.forward_tenant_invalidation(tenant_id);
    Ok(())
  }

  /// Grants one role to a member and records both membership edges.
  ///
  /// # Errors
  ///
  /// Returns the `<prefix>_sys` write failure.
  pub async fn grant_role_member(&self, member: &RoleMember, budget: TimeoutBudget) -> Result<()> {
    let store = self.tenant_store()?;
    let commit_ts = store.grant_role_member(member, budget).await?;
    self.invalidate_tenant_cache(member.tenant_id);
    self.invalidate_tenant_plane_li(TenantInvalidation::tenant(member.tenant_id, commit_ts));
    self.forward_tenant_invalidation(member.tenant_id);
    Ok(())
  }

  /// Revokes one role membership edge.
  ///
  /// # Errors
  ///
  /// Returns the `<prefix>_sys` write failure.
  pub async fn revoke_role_member(
    &self,
    tenant_id: TenantId,
    role_id: RoleId,
    member_id: RoleId,
    budget: TimeoutBudget,
  ) -> Result<()> {
    let store = self.tenant_store()?;
    let commit_ts = store
      .revoke_role_member(tenant_id, EngineKind::Pg, role_id, member_id, budget)
      .await?;
    self.invalidate_tenant_cache(tenant_id);
    self.invalidate_tenant_plane_li(TenantInvalidation::tenant(tenant_id, commit_ts));
    self.forward_tenant_invalidation(tenant_id);
    Ok(())
  }

  /// Initializes the PostgreSQL allocation only when it is absent.
  ///
  /// Seeding and tenant updates must never overwrite an operator-assigned
  /// keyspace or quota, and must never touch the ACL and binding tables.
  async fn ensure_pg_allocation(&self, tenant_id: TenantId) -> Result<()> {
    let allocation =
      EngineAllocation::new(tenant_id, EngineKind::Pg, self.store.keyspace.id().get(), 0);
    let store = self.tenant_store()?;
    if let Some(commit_ts) = store
      .ensure_allocation(&allocation, TimeoutBudget::empty())
      .await?
    {
      self.invalidate_tenant_cache(tenant_id);
      self.invalidate_tenant_plane_li(TenantInvalidation::tenant(tenant_id, commit_ts));
      self.forward_tenant_invalidation(tenant_id);
    }
    Ok(())
  }

  /// Creates one tenant row and indexes its name.
  ///
  /// # Errors
  ///
  /// Returns the catalog write failure.
  pub async fn create_tenant(&self, name: &str, timeout: TimeoutCeiling) -> Result<TenantMeta> {
    self
      .create_tenant_budget(name, timeout, TimeoutBudget::empty())
      .await
  }

  /// Creates one tenant row under an explicit statement budget.
  pub async fn create_tenant_budget(
    &self,
    name: &str,
    timeout: TimeoutCeiling,
    budget: TimeoutBudget,
  ) -> Result<TenantMeta> {
    let tenant_id = TenantId::new(seed_id("tenant", name));
    let meta = TenantMeta {
      tenant_id,
      name: LocalHipStr::from(name),
      timeout_ceiling: timeout,
      max_conn: 0,
      require_tls: false,
      enabled_engine_set: EnabledEngineSet::ALL,
    };
    let store = self.tenant_store()?;
    let commit_ts = store.upsert_tenant(&meta, budget).await?;
    self.catalog.dir.borrow_mut().insert_tenant(name, tenant_id);
    self.invalidate_tenant_cache(tenant_id);
    self.invalidate_tenant_plane_li(TenantInvalidation::tenant(tenant_id, commit_ts));
    self.forward_tenant_invalidation(tenant_id);
    self.ensure_pg_allocation(tenant_id).await?;
    Ok(meta)
  }

  /// Ensures one database exists, creating it with `owner_role_id` when missing.
  ///
  /// # Errors
  ///
  /// Returns the catalog read or write failure.
  pub async fn ensure_database(
    &self,
    tenant_id: TenantId,
    name: &str,
    owner_role_id: RoleId,
  ) -> Result<DatabaseMeta> {
    let candidate_id = self
      .catalog
      .dir
      .borrow()
      .database(tenant_id, name)
      .unwrap_or_else(|| DatabaseId::new(seed_id(&format!("{}.db", tenant_id.get()), name)));
    let (meta_opt, read_ts) = self
      .catalog
      .kv
      .get_database_with_ts(tenant_id, candidate_id, TimeoutBudget::empty())
      .await?;
    if let Some(meta) = meta_opt {
      // The storage row proves the database exists again. Any resident scope of
      // a previous generation (whose `DatabaseDropped` CDC event is still in
      // flight) must be evicted before this metadata is restored. Recording the
      // existence TSO before the schema probe awaits keeps the fence ahead of
      // that delayed drop for the whole restore.
      self.evict_stale_db_gen(tenant_id, meta.db_id);
      self.record_db_created(tenant_id, meta.db_id, read_ts);
      let public_schema = SchemaMeta {
        schema_id: DEFAULT_SCHEMA_ID,
        db_id: meta.db_id,
        name: LocalHipStr::from("public"),
        owner_role_id: meta.owner_role_id,
      };
      if self
        .catalog
        .kv
        .get_schema(
          tenant_id,
          meta.db_id,
          DEFAULT_SCHEMA_ID,
          TimeoutBudget::empty(),
        )
        .await?
        .is_none()
      {
        catalog_store::persist_schema_row(
          &self.catalog.kv,
          tenant_id,
          &public_schema,
          TimeoutBudget::empty(),
        )
        .await?;
      }
      self
        .catalog
        .dir
        .borrow_mut()
        .insert_database_meta(tenant_id, meta.clone());
      self.invalidate_tenant_cache(tenant_id);
      return Ok(meta);
    }
    self.create_database(tenant_id, name, owner_role_id).await
  }

  /// Creates one database under an existing tenant.
  ///
  /// # Errors
  ///
  /// Returns the catalog write failure.
  pub async fn create_database(
    &self,
    tenant_id: TenantId,
    name: &str,
    owner_role_id: RoleId,
  ) -> Result<DatabaseMeta> {
    self
      .create_database_budget(tenant_id, name, owner_role_id, TimeoutBudget::empty())
      .await
  }

  /// Creates one database under an explicit statement budget.
  pub async fn create_database_budget(
    &self,
    tenant_id: TenantId,
    name: &str,
    owner_role_id: RoleId,
    budget: TimeoutBudget,
  ) -> Result<DatabaseMeta> {
    let db_id = DatabaseId::new(seed_id(&format!("{}.db", tenant_id.get()), name));
    let meta = DatabaseMeta {
      pg_oid: seed_oid(name),
      db_id,
      owner_role_id,
      name: LocalHipStr::from(name),
      datlocale: LocalHipStr::from("C"),
      datlocprovider: 'c',
      encoding: 6,
      collate: LocalHipStr::from("C"),
      ctype: LocalHipStr::from("C"),
      timeout_ceiling: TimeoutCeiling::default(),
      max_conn: 0,
      is_template: false,
      allow_connections: true,
    };
    let tenant = self
      .tenant_store()?
      .get_tenant(tenant_id, budget)
      .await?
      .map(|tenant| TenantPolicy::new(tenant.timeout_ceiling, tenant.max_conn));
    let create_ts = self
      .catalog
      .kv
      .register_database_ts(tenant_id, &meta, tenant, budget)
      .await?;
    // The deterministic id was reusable as soon as the previous row vanished,
    // so a remote drop not yet delivered by CDC can still be resident here.
    self.evict_stale_db_gen(tenant_id, db_id);
    // Record the existence TSO before the public-schema write awaits. A
    // `DatabaseDropped` delivered across that await must observe the new
    // generation as newer instead of briefly evicting the fresh database.
    self.record_db_created(tenant_id, db_id, create_ts);
    let public_schema = SchemaMeta {
      schema_id: DEFAULT_SCHEMA_ID,
      db_id,
      name: LocalHipStr::from("public"),
      owner_role_id,
    };
    catalog_store::persist_schema_row(&self.catalog.kv, tenant_id, &public_schema, budget).await?;
    {
      let mut dir = self.catalog.dir.borrow_mut();
      dir.insert_database_meta(tenant_id, meta.clone());
      dir.insert_schema(tenant_id, public_schema);
    }
    self.invalidate_tenant_cache(tenant_id);
    let _ = self.bump_catalog_epoch(tenant_id, db_id, None);
    Ok(meta)
  }

  /// Creates one login role.
  ///
  /// # Errors
  ///
  /// Returns the catalog write failure.
  pub async fn create_role(
    &self,
    tenant_id: TenantId,
    db_id: DatabaseId,
    name: &str,
    scope: RoleScope,
    scram_verifier: Option<Vec<u8>>,
  ) -> Result<TenantRole> {
    self
      .create_role_budget(
        CreateRoleSpec {
          tenant_id,
          allowed_db_id: Some(db_id),
          name,
          scope,
          can_login: true,
          can_create_db: matches!(scope, RoleScope::ClusterSuperuser),
          can_create_role: matches!(scope, RoleScope::ClusterSuperuser),
          bypass_rls: matches!(scope, RoleScope::ClusterSuperuser),
          can_replicate: true,
          scram_verifier,
        },
        TimeoutBudget::empty(),
      )
      .await
  }

  /// Creates one login role under an explicit statement budget.
  pub async fn create_role_budget(
    &self,
    spec: CreateRoleSpec<'_>,
    budget: TimeoutBudget,
  ) -> Result<TenantRole> {
    let CreateRoleSpec {
      tenant_id,
      allowed_db_id,
      name,
      scope,
      can_login,
      can_create_db,
      can_create_role,
      bypass_rls,
      can_replicate,
      scram_verifier,
    } = spec;
    let role_id = RoleId::new(seed_id(&format!("{}.role", tenant_id.get()), name));
    let meta = TenantRole {
      tenant_id,
      role_id,
      engine: EngineKind::Pg,
      pg_oid: seed_oid(name),
      name: LocalHipStr::from(name),
      credential: scram_verifier.map_or(AuthCredential::None, AuthCredential::ScramSha256),
      scope,
      allowed_db_id,
      can_login,
      can_create_db,
      can_create_role,
      bypass_rls,
      can_replicate,
      conn_limit: -1,
      valid_until_us: None,
      timeout_ceiling: TimeoutCeiling::default(),
    };
    let store = self.tenant_store()?;
    let commit_ts = store.create_role(&meta, budget).await?;
    self.invalidate_tenant_cache(tenant_id);
    self.invalidate_tenant_plane_li(TenantInvalidation::tenant(tenant_id, commit_ts));
    self.forward_tenant_invalidation(tenant_id);
    Ok(meta)
  }

  /// Seeds one tenant, database and superuser used by embedded sessions.
  ///
  /// # Errors
  ///
  /// Returns the first catalog write failure.
  pub async fn seed(
    &self,
    tenant_name: &str,
    db_name: &str,
    role_name: &str,
    timeout: TimeoutCeiling,
  ) -> Result<(TenantMeta, DatabaseMeta, TenantRole)> {
    let candidate_tid = TenantId::new(seed_id("tenant", tenant_name));
    let store = self.tenant_store()?;
    let existing_tenant = store
      .get_tenant(candidate_tid, TimeoutBudget::empty())
      .await?;
    let tenant = match existing_tenant {
      Some(existing) => {
        self
          .catalog
          .dir
          .borrow_mut()
          .insert_tenant(existing.name.as_str(), existing.tenant_id);
        existing
      }
      None => self.create_tenant(tenant_name, timeout).await?,
    };
    self.ensure_pg_allocation(tenant.tenant_id).await?;
    let role_id = RoleId::new(seed_id(
      &format!("{}.role", tenant.tenant_id.get()),
      role_name,
    ));
    let db = self
      .ensure_database(tenant.tenant_id, db_name, role_id)
      .await?;
    let existing_role = store
      .get_role(
        tenant.tenant_id,
        EngineKind::Pg,
        role_id,
        TimeoutBudget::empty(),
      )
      .await?;
    let role = match existing_role {
      Some(existing) => existing,
      None => {
        self
          .create_role(
            tenant.tenant_id,
            db.db_id,
            role_name,
            RoleScope::ClusterSuperuser,
            None,
          )
          .await?
      }
    };
    Ok((tenant, db, role))
  }
}
