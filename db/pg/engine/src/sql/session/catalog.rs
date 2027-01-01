//! Per-session catalog snapshot construction.

use anydb_base::{DatabaseId, OrgId, tso_physical_ms};
use anydb_spi_tenant::TenantPlaneSpi;
use hio_exec::try_join;

use super::*;
use crate::{engine, engine::RoleId, sql::diag::internal};

/// Whether the active statement text mentions `pg_replication_slots`.
fn sql_reads_replication_slots(sql: &str) -> bool {
  const NEEDLE: &[u8] = b"pg_replication_slots";
  sql
    .as_bytes()
    .windows(NEEDLE.len())
    .any(|window| window.eq_ignore_ascii_case(NEEDLE))
}

impl<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static> EmbedSqlSession<B, P> {
  /// Whether the active statement reads `pg_replication_slots` and therefore
  /// needs a fresh slot scan instead of a slot-free cached catalog.
  fn active_statement_reads_replication_slots(&self) -> bool {
    let pid = u32::try_from(self.backend_pid()).unwrap_or(0);
    self
      .engine
      .cluster
      .activity_map
      .borrow()
      .get(&pid)
      .is_some_and(|activity| {
        activity
          .query
          .as_deref()
          .is_some_and(sql_reads_replication_slots)
      })
  }

  pub(crate) async fn catalog_snapshot(
    &mut self,
    budget: TimeoutBudget,
  ) -> PgResult<Rc<EmbedCatalog>> {
    let org_id = engine::OrgId::new(self.identity.auth.tenant_id.get());
    let db_id = DatabaseId::new(self.identity.auth.db_id.get());
    if self.engine.catalog.dir.borrow().org_dbs_loaded(org_id) {
      pinned(|| self.engine.ensure_db_loaded(org_id, db_id, budget))
        .await
        .map_err(engine_diag)?;
    } else {
      pinned(|| {
        try_join(
          self.engine.ensure_db_loaded(org_id, db_id, budget),
          self.engine.ensure_org_dbs_loaded(org_id, budget),
        )
      })
      .await
      .map_err(engine_diag)?;
    }
    let epoch = self.engine.db_epoch(org_id, db_id);
    let org_epoch = self.engine.sys_org_epoch();
    let (org_dbs_epoch, org_dbs_loaded) = {
      let dir = self.engine.catalog.dir.borrow();
      (dir.org_dbs_epoch(org_id), dir.org_dbs_loaded(org_id))
    };
    let reads_slots = self.active_statement_reads_replication_slots();
    let has_index_overlay = !self.txn.index_overlay.borrow().is_empty();
    if !reads_slots
      && !has_index_overlay
      && org_dbs_loaded
      && self.plan.cached_epoch == epoch
      && self.plan.cached_org_epoch == org_epoch
      && self.plan.cached_org_dbs_epoch == org_dbs_epoch
      && let Some(cached) = &self.plan.cached_catalog
    {
      return Ok(Rc::clone(cached));
    }
    let temp_owner = u32::try_from(self.backend_pid())
      .ok()
      .filter(|pid| *pid != 0);
    let has_temp = temp_owner.is_some_and(|owner| {
      self
        .engine
        .catalog
        .dir
        .borrow()
        .table_li(org_id, db_id)
        .any(|(_, table)| table.temp_owner == Some(owner))
    });
    if !reads_slots
      && !has_temp
      && !has_index_overlay
      && org_dbs_loaded
      && let Some(shared) =
        self
          .engine
          .catalog
          .catalog_snap_cache
          .get(org_id, db_id, epoch, org_dbs_epoch)
    {
      let layout_changed = self.plan.cached_catalog.as_ref().is_some_and(|prev| {
        super::super::plan_cache::table_layout_changed(
          prev.table_li.iter().map(|table| {
            (
              table.meta.table_id,
              table.meta.schema_id,
              table.meta.name.as_str(),
            )
          }),
          shared.table_li.iter().map(|table| {
            (
              table.meta.table_id,
              table.meta.schema_id,
              table.meta.name.as_str(),
            )
          }),
        )
      });
      self.plan.cached_epoch = epoch;
      self.plan.cached_org_epoch = org_epoch;
      self.plan.cached_org_dbs_epoch = org_dbs_epoch;
      self.plan.cached_catalog = Some(Rc::clone(&shared));
      if layout_changed {
        self.engine.invalidate_db_plan_cache(org_id, db_id);
      } else {
        self.engine.prune_plan_cache(org_id, db_id);
      }
      return Ok(shared);
    }
    pinned(|| {
      self.rebuild_catalog_snapshot(
        (org_id, db_id),
        temp_owner,
        (has_temp, has_index_overlay),
        budget,
      )
    })
    .await
  }

  #[cold]
  async fn rebuild_catalog_snapshot(
    &mut self,
    scope: (OrgId, DatabaseId),
    temp_owner: Option<u32>,
    flags: (bool, bool),
    budget: TimeoutBudget,
  ) -> PgResult<Rc<EmbedCatalog>> {
    let (org_id, db_id) = scope;
    let (has_temp, has_index_overlay) = flags;
    let database = self
      .engine
      .catalog
      .dir
      .borrow()
      .database_meta(org_id, db_id)
      .cloned()
      .ok_or_else(|| {
        pg_error(
          SQLSTATE_UNDEFINED_DATABASE,
          format!("database \"{}\" does not exist", self.identity.auth.db_name),
        )
      })?;
    let built_org_epoch = self.engine.sys_org_epoch();
    let built_org_dbs_epoch = self.engine.catalog.dir.borrow().org_dbs_epoch(org_id);
    let snapshot = self
      .engine
      .org_snapshot(org_id, budget)
      .await
      .map_err(engine_diag)?;
    let db_oid = database.pg_oid;
    let db_name = database.name.to_string();
    let reads_slots = self.active_statement_reads_replication_slots();
    // Slot rows live in a separate keyspace, so ordinary catalog rebuilds
    // must not pay a TSO plus scan for them. Only materialize them when the
    // active statement actually reads `pg_replication_slots`.
    let replication_slot_li = if reads_slots {
      let slot_li = self
        .engine
        .repl_backend(org_id.get(), db_id.get())
        .list_repl_slot_li()
        .await
        .map_err(store_diag)?;
      let now_ms = tso_physical_ms(self.engine.store.tso.tso().await.map_err(store_diag)?);
      slot_li
        .into_iter()
        .map(|slot| {
          let active = slot.is_live(now_ms);
          ReplicationSlotMeta {
            name: slot.name,
            plugin: slot.plugin,
            slot_type: String::from("logical"),
            datoid: db_oid,
            database: Some(db_name.clone()),
            temporary: slot.temporary,
            active,
            active_pid: None,
            restart_lsn: slot.restart_lsn,
            confirmed_flush_lsn: slot.confirmed_flush_lsn,
            two_phase: slot.two_phase,
            failover: slot.failover,
            inactive_since: None,
          }
        })
        .collect()
    } else {
      Vec::new()
    };
    let built_epoch = self.engine.db_epoch(org_id, db_id);
    let mut built = self.engine.build_catalog_snapshot(
      org_id,
      db_id,
      database,
      RoleId::new(self.identity.auth.principal_id.get()),
      temp_owner,
    );
    if has_index_overlay {
      self
        .txn
        .index_overlay
        .borrow()
        .apply_to(org_id, db_id, &mut built)?;
    }
    built.install_roles(&snapshot);
    built.replication_slot_li = replication_slot_li;
    // Do not republish an evicted role graph or stale database list after an
    // asynchronous catalog read.
    let dir_fresh = {
      let dir = self.engine.catalog.dir.borrow();
      dir.org_dbs_loaded(org_id) && dir.org_dbs_epoch(org_id) == built_org_dbs_epoch
    };
    built.is_shared = !has_temp
      && !has_index_overlay
      && !reads_slots
      && dir_fresh
      && self.engine.sys_org_epoch() == built_org_epoch;
    let layout_changed = self.plan.cached_catalog.as_ref().is_some_and(|prev| {
      super::super::plan_cache::table_layout_changed(
        prev.table_li.iter().map(|table| {
          (
            table.meta.table_id,
            table.meta.schema_id,
            table.meta.name.as_str(),
          )
        }),
        built.table_li.iter().map(|table| {
          (
            table.meta.table_id,
            table.meta.schema_id,
            table.meta.name.as_str(),
          )
        }),
      )
    });
    let built = Rc::new(built);
    if built.is_shared {
      self
        .engine
        .catalog
        .catalog_snap_cache
        .insert(
          engine::CatalogSnapKey {
            org_id,
            db_id,
            epoch: built_epoch,
            org_dbs_epoch: built_org_dbs_epoch,
          },
          Rc::clone(&built),
        )
        .map_err(|err| internal(&err.to_string()))?;
    }
    self.plan.cached_epoch = built_epoch;
    self.plan.cached_org_epoch = built_org_epoch;
    self.plan.cached_org_dbs_epoch = built_org_dbs_epoch;
    self.plan.cached_catalog = Some(Rc::clone(&built));
    if !has_index_overlay {
      if layout_changed {
        self.engine.invalidate_db_plan_cache(org_id, db_id);
      } else {
        self.engine.prune_plan_cache(org_id, db_id);
      }
    }
    Ok(built)
  }
}
