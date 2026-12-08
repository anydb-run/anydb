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

impl EngineCtx {
  /// Applies one committed invalidation without echoing it back onto `inv_tx`.
  ///
  /// Returns the local catalog epoch after the invalidation was applied.
  #[inline]
  pub fn apply_invalidation(&self, msg: impl Into<RuntimeInvalidation>) -> u64 {
    self.apply_runtime_invalidation(msg.into());
    self.catalog_epoch.get()
  }

  /// Applies one CDC invalidation carrying optional committed `value` bytes.
  ///
  /// For `SYS_AUTOID`, monotonic batch commits at or above the local window
  /// ceiling keep the core's disjoint cached range intact across self-echo.
  pub(crate) fn apply_cdc_invalidation(
    &self,
    key: InvalidationKey,
    value: Option<&[u8]>,
    commit_ts: Tso,
  ) {
    if let InvalidationKey::AutoId {
      tenant_id,
      db_id,
      seq_id,
      watermark,
    } = key
      && let Some(wm) = watermark.or_else(|| {
        value
          .and_then(|raw| <[u8; 8]>::try_from(raw).ok())
          .map(i64::from_be_bytes)
      })
    {
      self.invalidate_auto_id_seq_if_below(tenant_id.get(), db_id.get(), seq_id, wm);
      return;
    }
    self.apply_runtime_invalidation(RuntimeInvalidation::from_key(key, commit_ts));
  }

  /// Applies every cache handler selected by one compact invalidation key.
  pub fn apply_runtime_invalidation(&self, msg: RuntimeInvalidation) {
    let ts = msg.commit_ts;
    match msg.key {
      InvalidationKey::All => self.clear_metadata(msg.new_epoch, ts),
      InvalidationKey::Table {
        tenant_id,
        db_id,
        schema_id,
        table_id,
        new_epoch,
      } => {
        self.apply_catalog(CatalogInvalidation::Table {
          tenant_id: tenant_id.get(),
          db_id: db_id.get(),
          schema_id: schema_id.get(),
          table_id: table_id.get(),
          new_epoch,
        });
        let _ = self.invalidate_table_auto_id(tenant_id.get(), db_id.get(), table_id.get());
        let _ = self
          .tier2
          .invalidate_partition_table(tenant_id, db_id, table_id.get());
      }
      InvalidationKey::Database { tenant_id, db_id } => {
        self.apply_catalog(CatalogInvalidation::database(tenant_id.get(), db_id.get()));
        let _ = self.invalidate_auto_id_db(tenant_id.get(), db_id.get());
        let _ = self.tier2.invalidate_partition_db(tenant_id, db_id);
      }
      InvalidationKey::Schema {
        tenant_id,
        db_id,
        schema_id,
      } => {
        self.apply_catalog(CatalogInvalidation::schema(
          tenant_id.get(),
          db_id.get(),
          schema_id.get(),
        ));
        let _ = self.tier2.invalidate_partition_db(tenant_id, db_id);
      }
      InvalidationKey::Tenant { tenant_id } => {
        // A tenant-plane change covers role, policy, and membership rows; keep
        // per-table/per-sequence `AutoIdCache` windows intact unless a database
        // or sequence itself is invalidated.
        self.schema_fence_lease.borrow_mut().clear();
        let _ = self.catalog.cache().remove_tenant(tenant_id.get());
        let _ = self.advance_catalog_epoch(0);
        self.invalidate_tenant_plane_li(TenantInvalidation::tenant(tenant_id, ts));
        let _ = self.tier2.invalidate_partition_tenant(tenant_id);
      }
      InvalidationKey::TenantName { name_hash } => {
        self.invalidate_tenant_plane_li(TenantInvalidation::name_hash(name_hash, ts));
      }
      InvalidationKey::AutoId {
        tenant_id,
        db_id,
        seq_id,
        watermark,
      } => match watermark {
        Some(wm) => self.invalidate_auto_id_seq_if_below(tenant_id.get(), db_id.get(), seq_id, wm),
        None => self.invalidate_auto_id_seq(tenant_id.get(), db_id.get(), seq_id),
      },
      InvalidationKey::Partition {
        tenant_id,
        db_id,
        table_id,
      } => {
        // A partition change carries no schema, so every schema entry of the
        // table is evicted instead of a synthetic `schema_id = 0` miss.
        let _ = self
          .catalog
          .cache()
          .remove_table_id(tenant_id, db_id, table_id);
        let _ = self.advance_catalog_epoch(0);
        let _ = self
          .tier2
          .invalidate_partition_table(tenant_id, db_id, table_id.get());
      }
    }
  }

  /// Applies one catalog invalidation and returns the advanced local epoch.
  fn apply_catalog(&self, msg: CatalogInvalidation) -> u64 {
    // A committed DDL or CDC invalidation makes every prior verification
    // stale immediately, before any statement can reuse its lease.
    self.schema_fence_lease.borrow_mut().clear();
    self.catalog.cache().apply_invalidation(msg);
    let new_epoch = match msg {
      CatalogInvalidation::All { new_epoch } | CatalogInvalidation::Table { new_epoch, .. } => {
        new_epoch
      }
      CatalogInvalidation::Schema { .. } | CatalogInvalidation::Database { .. } => 0,
    };
    self.advance_catalog_epoch(new_epoch)
  }

  /// Advances the local catalog epoch and marks the directory stale.
  fn advance_catalog_epoch(&self, new_epoch: u64) -> u64 {
    // The in-memory directory caches table, view, and sequence metadata, so
    // any remote DDL - not only a full-catalog event - requires a reload.
    self.dir_dirty.set(true);
    let next = self.catalog_epoch.get().saturating_add(1).max(new_epoch);
    self.catalog_epoch.set(next);
    next
  }

  /// Clears every metadata cache after a full invalidation.
  fn clear_metadata(&self, new_epoch: u64, commit_ts: Tso) {
    self.schema_fence_lease.borrow_mut().clear();
    let _ = self.apply_catalog(CatalogInvalidation::All { new_epoch });
    self.invalidate_tenant_plane_li(TenantInvalidation::all(commit_ts));
    self.clear_auto_id();
    let _ = self.tier2.clear_partition();
  }

  /// Drops every cached auto-increment window of one table.
  fn invalidate_table_auto_id(&self, tenant_id: u64, db_id: u64, table_id: u64) -> usize {
    let cache = &self.auto_id.0;
    let user = cache.invalidate_table(tenant_id, db_id, table_id);
    user.saturating_add(self.sys_id.invalidate_table(tenant_id, db_id, table_id))
  }

  /// Drops every cached auto-increment window of one database.
  fn invalidate_auto_id_db(&self, tenant_id: u64, db_id: u64) -> usize {
    let cache = &self.auto_id.0;
    let user = cache.invalidate_db(tenant_id, db_id);
    user.saturating_add(self.sys_id.invalidate_db(tenant_id, db_id))
  }

  /// Drops one exact auto-increment window decoded from `SYS_AUTOID`.
  fn invalidate_auto_id_seq(&self, tenant_id: u64, db_id: u64, seq_id: u64) {
    let key = AutoIdKey::from_raw(tenant_id, db_id, seq_id);
    let cache = &self.auto_id.0;
    cache.invalidate(key);
    let _ = self.sys_id.invalidate(key);
  }

  /// Drops one `SYS_AUTOID` window only if the committed watermark fell below it.
  fn invalidate_auto_id_seq_if_below(
    &self,
    tenant_id: u64,
    db_id: u64,
    seq_id: u64,
    watermark: i64,
  ) {
    let key = AutoIdKey::from_raw(tenant_id, db_id, seq_id);
    let cache = &self.auto_id.0;
    cache.invalidate_if_watermark_below(key, watermark);
    let _ = self.sys_id.invalidate_if_watermark_below(key, watermark);
  }

  /// Drops every cached auto-increment window after a full invalidation.
  fn clear_auto_id(&self) {
    let cache = &self.auto_id.0;
    cache.clear();
    self.sys_id.clear();
  }
}
