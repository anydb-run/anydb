//! Per-core application of committed cross-core metadata invalidations.
//!
//! One compact [`InvalidationKey`] arrives from the ordered CDC watcher on every
//! worker core. The same payload drives the catalog cache, the tenant snapshot
//! planes, the auto-increment windows and the declarative partition directory,
//! so a committed object or control-plane change never leaves one of those
//! caches serving a stale descriptor.

use anydb_autoid::AutoIdKey;
use anydb_base::{DatabaseId, SchemaId, TableId, TenantId, Tso};
use anydb_catalog::CatalogInvalidation;
use anydb_cdc::{InvalidationKey, WatchEvent, WatchPayload};
use anydb_kv::KvClient;
use anydb_tenant::{TenantInvalidation, TenantInvalidationTarget};

use super::EngineCtx;

/// One committed change applied to every per-core metadata cache.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RuntimeInvalidation {
  /// Compact invalidation projected from the committed row.
  pub key: InvalidationKey,
  /// Safe watermark of the publishing batch.
  pub commit_ts: Tso,
  /// Catalog epoch carried by a full invalidation; a table key carries its own.
  pub new_epoch: u64,
}

impl RuntimeInvalidation {
  /// Builds one invalidation from a compact key and its safe watermark.
  #[inline]
  pub const fn from_key(key: InvalidationKey, commit_ts: Tso) -> Self {
    let new_epoch = match key {
      InvalidationKey::Table { new_epoch, .. } => new_epoch,
      _ => 0,
    };
    Self {
      key,
      commit_ts,
      new_epoch,
    }
  }

  /// Compact invalidation carried by this message.
  #[inline]
  pub const fn key(self) -> InvalidationKey {
    self.key
  }
}

impl From<CatalogInvalidation> for RuntimeInvalidation {
  fn from(msg: CatalogInvalidation) -> Self {
    match msg {
      CatalogInvalidation::All { new_epoch } => Self {
        key: InvalidationKey::All,
        commit_ts: Tso::ZERO,
        new_epoch,
      },
      CatalogInvalidation::Table {
        tenant_id,
        db_id,
        schema_id,
        table_id,
        new_epoch,
      } => Self {
        key: InvalidationKey::Table {
          tenant_id: TenantId::new(tenant_id),
          db_id: DatabaseId::new(db_id),
          schema_id: SchemaId::new(schema_id),
          table_id: TableId::new(table_id),
          new_epoch,
        },
        commit_ts: Tso::ZERO,
        new_epoch,
      },
      CatalogInvalidation::Schema {
        tenant_id,
        db_id,
        schema_id,
      } => Self {
        key: InvalidationKey::Schema {
          tenant_id: TenantId::new(tenant_id),
          db_id: DatabaseId::new(db_id),
          schema_id: SchemaId::new(schema_id),
        },
        commit_ts: Tso::ZERO,
        new_epoch: 0,
      },
      CatalogInvalidation::Database { tenant_id, db_id } => Self {
        key: InvalidationKey::Database {
          tenant_id: TenantId::new(tenant_id),
          db_id: DatabaseId::new(db_id),
        },
        commit_ts: Tso::ZERO,
        new_epoch: 0,
      },
      CatalogInvalidation::Tenant { tenant_id } => Self {
        key: InvalidationKey::Tenant {
          tenant_id: TenantId::new(tenant_id),
        },
        commit_ts: Tso::ZERO,
        new_epoch: 0,
      },
    }
  }
}

impl From<TenantInvalidation> for RuntimeInvalidation {
  fn from(msg: TenantInvalidation) -> Self {
    let key = match msg.target {
      TenantInvalidationTarget::Tenant(tenant_id) => InvalidationKey::Tenant { tenant_id },
      TenantInvalidationTarget::NameHash(name_hash) => InvalidationKey::TenantName { name_hash },
      TenantInvalidationTarget::All => InvalidationKey::All,
    };
    Self::from_key(key, msg.commit_ts)
  }
}

impl From<WatchEvent> for RuntimeInvalidation {
  fn from(event: WatchEvent) -> Self {
    match event.payload {
      WatchPayload::Invalidation(key) => Self::from_key(key, event.resolved_ts),
      // A key-scoped watcher cannot address one cache entry, so the only sound
      // response is a full invalidation.
      WatchPayload::Key(_) => Self::from_key(InvalidationKey::All, event.resolved_ts),
    }
  }
}

impl<B: KvClient> EngineCtx<B> {
  /// Applies one committed invalidation without echoing it back onto `inv_tx`.
  ///
  /// Returns the epoch of the targeted database, or zero for a full wipe.
  #[inline]
  pub fn apply_invalidation(&self, msg: impl Into<RuntimeInvalidation>) -> u64 {
    self.apply_runtime_invalidation(msg.into())
  }

  /// Applies one CDC invalidation carrying its committed auto-id watermark.
  ///
  /// For `SYS_AUTOID`, monotonic batch commits at or above the local window
  /// ceiling keep the core's disjoint cached range intact across self-echo.
  pub(crate) fn apply_cdc_invalidation(&self, key: InvalidationKey, commit_ts: Tso) {
    if let InvalidationKey::AutoId {
      tenant_id,
      db_id,
      kind,
      object_id,
      sub_id,
      watermark: Some(watermark),
    } = key
    {
      let auto_key = AutoIdKey::from_raw(tenant_id.get(), db_id.get(), kind, object_id, sub_id);
      self.invalidate_auto_id_seq_if_below(auto_key, watermark, commit_ts);
      return;
    }
    self.apply_runtime_invalidation(RuntimeInvalidation::from_key(key, commit_ts));
  }

  /// Applies every cache handler selected by one compact invalidation key.
  ///
  /// Every arm addresses exactly the scope it names; a database or table event
  /// never advances a peer database epoch and never touches a sibling tenant.
  pub fn apply_runtime_invalidation(&self, msg: RuntimeInvalidation) -> u64 {
    let ts = msg.commit_ts;
    match msg.key {
      InvalidationKey::All => {
        self.clear_metadata(msg.new_epoch, ts);
        0
      }
      InvalidationKey::Table {
        tenant_id,
        db_id,
        schema_id,
        table_id,
        new_epoch,
      } => {
        let inv = CatalogInvalidation::Table {
          tenant_id: tenant_id.get(),
          db_id: db_id.get(),
          schema_id: schema_id.get(),
          table_id: table_id.get(),
          new_epoch,
        };
        self.apply_catalog_invalidation(inv);
        // A dropped table (`new_epoch == 0`) must not keep minting identifiers.
        let drop_autoid = (new_epoch == 0).then_some(table_id);
        self.mark_db_stale(tenant_id, db_id, new_epoch, drop_autoid)
      }
      InvalidationKey::Database { tenant_id, db_id } => {
        self
          .apply_catalog_invalidation(CatalogInvalidation::database(tenant_id.get(), db_id.get()));
        self
          .catalog
          .dir
          .borrow_mut()
          .clear_tenant_dbs_loaded(tenant_id);
        self.mark_db_stale(tenant_id, db_id, 0, None)
      }
      InvalidationKey::DatabaseDropped { tenant_id, db_id } => {
        if self.is_stale_db_drop(tenant_id, db_id, ts) {
          return self.db_epoch(tenant_id, db_id);
        }
        self
          .apply_catalog_invalidation(CatalogInvalidation::database(tenant_id.get(), db_id.get()));
        self.evict_db_scope_at(tenant_id, db_id, ts);
        self
          .catalog
          .dir
          .borrow_mut()
          .clear_tenant_dbs_loaded(tenant_id);
        self.advance_db_epoch(tenant_id, db_id, 0)
      }
      InvalidationKey::Schema {
        tenant_id,
        db_id,
        schema_id,
      } => {
        self.apply_catalog_invalidation(CatalogInvalidation::schema(
          tenant_id.get(),
          db_id.get(),
          schema_id.get(),
        ));
        if db_id.get() == 0 && schema_id.get() == 0 {
          // Tenant-wide database ACLs and startup role defaults live under
          // `(tenant_id, 0, 0)` in `SYS_META_EXT`.
          self
            .catalog
            .acl
            .borrow_mut()
            .clear_tenant_role_default(tenant_id);
          self.invalidate_pg_tenant_cache(tenant_id);
        }
        // A schema change is a superset of its objects, so the whole database
        // is reloaded at the next entry point while every resident object stays
        // readable meanwhile.
        self.mark_db_stale(tenant_id, db_id, 0, None)
      }
      InvalidationKey::Tenant { tenant_id } => {
        // A tenant-plane change covers role, membership and database rows, so
        // only this tenant's identity caches are dropped. The L1 cache and the
        // schema proof are invalidated through the same path as the table,
        // schema and database keys. Resident database descriptors stay until a
        // reload or `apply_tenant_dbs` replaces them.
        self.apply_catalog_invalidation(CatalogInvalidation::tenant(tenant_id.get()));
        self.catalog.dir.borrow_mut().evict_tenant(tenant_id);
        self.invalidate_sys_tenant_cache(tenant_id);
        let db_li: Vec<DatabaseId> = self
          .inval
          .db_state
          .borrow()
          .keys()
          .filter_map(|(tenant, db)| (*tenant == tenant_id).then_some(*db))
          .collect();
        for db_id in db_li {
          self.mark_db_stale(tenant_id, db_id, 0, None);
        }
        self.invalidate_tenant_plane_li(TenantInvalidation::tenant(tenant_id, ts));
        self.cluster.lock_wake.signal();
        0
      }
      InvalidationKey::TenantName { name_hash } => {
        self.invalidate_tenant_plane_li(TenantInvalidation::name_hash(name_hash, ts));
        0
      }
      InvalidationKey::AutoId {
        tenant_id,
        db_id,
        kind,
        object_id,
        sub_id,
        watermark,
      } => {
        let auto_key = AutoIdKey::from_raw(tenant_id.get(), db_id.get(), kind, object_id, sub_id);
        match watermark {
          Some(wm) => {
            self.invalidate_auto_id_seq_if_below(auto_key, wm, ts);
          }
          None => self.invalidate_auto_id_seq(auto_key),
        }
        self.db_epoch(tenant_id, db_id)
      }
      InvalidationKey::Partition {
        tenant_id,
        db_id,
        table_id,
      } => {
        let evicted = self
          .catalog
          .kv
          .cache()
          .remove_table_id(tenant_id, db_id, table_id);
        log::trace!("anydb: partition invalidation evicted {evicted} cached table entries");
        self.mark_db_stale(tenant_id, db_id, 0, Some(table_id))
      }
      InvalidationKey::Advisory => {
        // A peer released an advisory lease. No descriptor is stale, so the
        // only action is to re-check local blocking waiters.
        self.cluster.lock_wake.signal();
        0
      }
    }
  }

  /// Applies one catalog invalidation to the L1 cache and the local proof.
  fn apply_catalog_invalidation(&self, msg: CatalogInvalidation) {
    self.catalog.kv.cache().apply_invalidation(msg);
    self.observe_schema_invalidation(msg);
    if let CatalogInvalidation::Database { tenant_id, db_id } = msg {
      // A database row change invalidates that database's `_pg` login entry and
      // the tenant's complete-list residency mark without dropping `_sys` roles.
      let tenant = TenantId::new(tenant_id);
      self.invalidate_pg_db_cache(tenant, DatabaseId::new(db_id));
      self.catalog.dir.borrow_mut().clear_tenant_dbs_loaded(tenant);
    }
    self.cluster.lock_wake.signal();
  }

  /// Advances the local schema proof with one committed invalidation.
  pub(crate) fn observe_schema_invalidation(&self, msg: CatalogInvalidation) {
    self.lease.schema_validator.apply_invalidation(msg);
  }

  /// Clears every metadata cache after a full invalidation.
  ///
  /// The resident views of every known database are only marked stale; their
  /// objects stay readable until the next entry point replaces them.
  fn clear_metadata(&self, new_epoch: u64, commit_ts: Tso) {
    let inv = CatalogInvalidation::All { new_epoch };
    self.catalog.kv.cache().apply_invalidation(inv);
    self.observe_schema_invalidation(inv);
    let db_li: Vec<(TenantId, DatabaseId)> = self.inval.db_state.borrow().keys().copied().collect();
    for (tenant_id, db_id) in db_li {
      self.mark_db_stale(tenant_id, db_id, new_epoch, None);
    }
    self.inval.tenant_cache.borrow_mut().clear_all();
    self.catalog.dir.borrow_mut().clear_all_tenant_dbs_loaded();
    self.invalidate_tenant_plane_li(TenantInvalidation::all(commit_ts));
    self.clear_auto_id();
    self.cluster.lock_wake.signal();
  }

  /// Drops one exact auto-increment window decoded from `SYS_AUTOID`.
  fn invalidate_auto_id_seq(&self, key: AutoIdKey) {
    let cache = &self.catalog.auto_id.0;
    cache.invalidate(key);
    let dropped = self.catalog.sys_id.invalidate(key);
    log::trace!("anydb: sys id window dropped={dropped}");
  }

  /// Drops one `SYS_AUTOID` window only if the committed watermark fell below it
  /// in a commit newer than the reservation that installed this window.
  fn invalidate_auto_id_seq_if_below(&self, key: AutoIdKey, watermark: i64, commit_ts: Tso) {
    let cache = &self.catalog.auto_id.0;
    cache.invalidate_if_watermark_below_at(key, watermark, commit_ts.get());
    let dropped =
      self
        .catalog
        .sys_id
        .invalidate_if_watermark_below_at(key, watermark, commit_ts.get());
    log::trace!("anydb: sys id watermark drop below={dropped}");
  }

  /// Drops every cached auto-increment window after a full invalidation.
  fn clear_auto_id(&self) {
    let cache = &self.catalog.auto_id.0;
    cache.clear();
    self.catalog.sys_id.clear();
  }
}
