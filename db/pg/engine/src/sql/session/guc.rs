//! Session GUC assignments, role switching and `SET LOCAL` undo log.

use anydb_base::{DatabaseId, parse_duration_ms};
use anydb_pg_err::SQLSTATE_CANT_CHANGE_RUNTIME_PARAM;
use anydb_spi_plugin::PluginErr;
use anydb_spi_tenant::TenantPlaneSpi;
use anydb_spi_type::PrincipalId;
use anydb_sql_dialect::PgDialect;

use super::*;

impl<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static> EmbedSqlSession<B, P> {
  /// Applies one undo entry recorded by `SET LOCAL`.
  fn apply_local_undo(&mut self, item: LocalGucUndo) {
    match item {
      LocalGucUndo::Guc { key, old } => {
        match &old {
          Some(value) => {
            self.guc.map.insert(key.clone(), value.clone());
          }
          None => {
            self.guc.map.remove(&key);
          }
        }
        if let Err(err) = self.sync_plugin_guc_to_abi(&key, old.as_deref()) {
          log::warn!("SET LOCAL GUC undo failed to sync `{key}` to ABI: {err:?}");
        }
      }
      LocalGucUndo::Timeout(old) => self.env.session_timeout = old,
      LocalGucUndo::DeferAutoId(old) => self.guc.defer_autoid = old,
      LocalGucUndo::Role(auth, bypass_rls) => {
        self.identity.auth = *auth;
        self.identity.bypass_rls = bypass_rls;
        // `SHOW role` must agree with the restored effective role: the login
        // role clears the setting, any other role restores its name.
        if self.identity.auth.principal_id == self.identity.login_auth.principal_id {
          self.guc.map.remove("role");
        } else {
          self.guc.map.insert(
            String::from("role"),
            self.identity.auth.principal_name.to_string(),
          );
        }
      }
    }
  }

  /// Restores every `SET LOCAL` change at transaction end.
  pub(crate) fn restore_local_guc(&mut self) {
    while let Some(item) = self.guc.undo_li.pop() {
      self.apply_local_undo(item);
    }
    self.guc.savepoint_li.clear();
  }

  /// Rolls back `SET LOCAL` changes made inside the named savepoint.
  pub(crate) fn rollback_local_guc_to(&mut self, name: &str) {
    let Some(mark) = self.guc.savepoint_li.rollback_to(name) else {
      return;
    };
    while self.guc.undo_li.len() > mark {
      if let Some(item) = self.guc.undo_li.pop() {
        self.apply_local_undo(item);
      }
    }
  }

  /// Checks internal parameters and forced read-only session restrictions.
  pub(crate) fn check_guc_write(&self, key: &str, val: Option<&str>) -> PgResult<()> {
    if PgDialect::read_only_setting(key) {
      return Err(pg_error(
        SQLSTATE_CANT_CHANGE_RUNTIME_PARAM,
        format!("parameter \"{key}\" cannot be changed"),
      ));
    }
    if !self.txn.force_read_only {
      return Ok(());
    }
    if !key.eq_ignore_ascii_case("default_transaction_read_only")
      && !key.eq_ignore_ascii_case("transaction_read_only")
    {
      return Ok(());
    }
    match val {
      None => Err(pg_error(
        anydb_pg_err::SQLSTATE_READ_ONLY_SQL_TRANSACTION,
        format!("cannot reset \"{key}\" in a forced read-only session"),
      )),
      Some(raw) => {
        if !parse_bool_text(raw)? {
          return Err(pg_error(
            anydb_pg_err::SQLSTATE_READ_ONLY_SQL_TRANSACTION,
            format!("cannot disable \"{key}\" in a forced read-only session"),
          ));
        }
        Ok(())
      }
    }
  }

  /// Applies one GUC assignment, recording an undo entry for `SET LOCAL`.
  pub(crate) fn apply_guc(&mut self, key: &str, val: &str, is_local: bool) -> PgResult<()> {
    let key = key.to_ascii_lowercase();
    self.check_guc_write(&key, Some(val))?;
    self.check_plugin_guc(&key, val)?;
    if !is_local {
      // A session-level SET supersedes an earlier SET LOCAL on the same key,
      // so the transaction end must not revert it.
      self
        .guc
        .undo_li
        .retain(|item| !matches!(item, LocalGucUndo::Guc { key: saved, .. } if saved == &key));
    }
    if is_timeout_guc(&key) {
      if is_local {
        self
          .guc
          .undo_li
          .push(LocalGucUndo::Timeout(self.env.session_timeout));
      }
      let ms = parse_duration_ms(val).map_err(|_| {
        pg_error(
          SQLSTATE_INVALID_PARAMETER_VALUE,
          format!("invalid value for timeout configuration: \"{val}\""),
        )
      })?;
      self.set_timeout_guc(&key, ms)?;
    }
    if key == ON_CONFLICT_DEFER_AUTOID {
      if is_local {
        self
          .guc
          .undo_li
          .push(LocalGucUndo::DeferAutoId(self.guc.defer_autoid));
      }
      self.guc.defer_autoid = parse_bool_text(val)?;
    }
    if is_local {
      self.guc.undo_li.push(LocalGucUndo::Guc {
        key: key.clone(),
        old: self.guc.map.get(&key).cloned(),
      });
    }
    // Session GUCs live only in this session's map. The core-shared registry
    // is never mutated, so one org cannot observe another org's value.
    self.sync_plugin_guc_to_abi(&key, Some(val))?;
    let value = if key == "search_path" {
      let temp = temp_schema_name(u32::try_from(self.backend_pid()).unwrap_or(0));
      format!("{temp}, {val}")
    } else {
      val.to_owned()
    };
    self.guc.map.insert(key, value);
    Ok(())
  }

  /// Runs the plugin-declared range check of one extension GUC.
  fn check_plugin_guc(&self, key: &str, val: &str) -> PgResult<()> {
    let scope = self.plugin_scope();
    let check = {
      let reg = self.engine.plugin.reg.borrow();
      let def = reg.guc_def_in(scope, key);
      if def.is_none()
        && let Some((prefix, _)) = key.split_once('.')
        && reg.installed_in(scope, prefix).is_some()
      {
        return Err(pg_error(
          SQLSTATE_UNDEFINED_OBJECT,
          format!("unrecognized configuration parameter \"{key}\""),
        ));
      }
      def.and_then(|def| def.check)
    };
    let Some(check) = check else {
      return Ok(());
    };
    check(val).map_err(|err| match err {
      PluginErr::Diag(diag) => pg_error(diag.sqlstate, diag.msg.to_string()),
      other => pg_error(SQLSTATE_INVALID_PARAMETER_VALUE, other.to_string()),
    })
  }

  /// Mirrors one plugin GUC value into the native C-ABI variable of this session scope.
  ///
  /// A `None` value restores the declared default of the plugin GUC. Keys that
  /// are neither dotted nor present in the scoped plugin registry are ignored.
  fn sync_plugin_guc_to_abi(&self, key: &str, value: Option<&str>) -> PgResult<()> {
    if !self.engine.plugin.host.native_abi_enabled() {
      return Ok(());
    }
    let scope = self.plugin_scope();
    let default_value = {
      let reg = self.engine.plugin.reg.borrow();
      if !key.contains('.') && reg.get_guc_in(scope, key).is_none() {
        return Ok(());
      }
      match value {
        Some(_) => None,
        None => reg
          .guc_def_in(scope, key)
          .map(|def| def.default_val.to_string())
          .or_else(|| reg.get_guc_in(scope, key).map(str::to_owned)),
      }
    };
    let Some(effective) = value.or(default_value.as_deref()) else {
      return Ok(());
    };
    self
      .engine
      .plugin
      .host
      .sync_guc_to_abi_in(scope, key, effective)
  }

  /// Applies the `set_config` writes staged by one successful statement.
  ///
  /// Writes reach the session only after the statement (and, for an implicit
  /// transaction, its commit) succeeded, so a failed statement leaves no trace.
  pub(crate) async fn apply_guc_write_li(
    &mut self,
    write_li: Vec<GucWrite>,
    budget: TimeoutBudget,
  ) -> PgResult<()> {
    for write in write_li {
      if write.key == "role" {
        let name = write
          .value
          .as_deref()
          .filter(|value| !value.eq_ignore_ascii_case("none"));
        self.switch_role(name, write.is_local, budget).await?;
        continue;
      }
      match write.value {
        Some(value) => self.apply_guc(&write.key, &value, write.is_local)?,
        None => {
          self.check_guc_write(&write.key, None)?;
          self.reset_guc_write(&write.key, write.is_local);
        }
      }
    }
    Ok(())
  }

  /// Resets one setting while keeping the `SET LOCAL` undo log consistent.
  pub(crate) fn reset_guc_write(&mut self, key: &str, is_local: bool) {
    let key = key.to_ascii_lowercase();
    if is_local {
      self.guc.undo_li.push(LocalGucUndo::Guc {
        key: key.clone(),
        old: self.guc.map.get(&key).cloned(),
      });
    } else {
      self
        .guc
        .undo_li
        .retain(|item| !matches!(item, LocalGucUndo::Guc { key: saved, .. } if saved == &key));
    }
    self.reset_guc(&key);
  }

  /// Switches the effective role, or restores the login role when `name` is `None`.
  ///
  /// Membership is always resolved against the immutable login role, so nested
  /// `SET ROLE` never widens privilege beyond what the login was granted.
  pub(crate) async fn switch_role(
    &mut self,
    name: Option<&str>,
    is_local: bool,
    budget: TimeoutBudget,
  ) -> PgResult<()> {
    let previous_auth = self.identity.auth.clone();
    let previous_bypass = self.identity.bypass_rls;
    match name {
      None => {
        self.identity.auth = self.identity.login_auth.clone();
        self.identity.bypass_rls = self.identity.login_bypass_rls;
        self.guc.map.remove("role");
      }
      Some(name) => {
        let catalog = self.catalog_snapshot(budget).await?;
        let target = catalog
          .role_li
          .iter()
          .find(|role| role.name.as_str().eq_ignore_ascii_case(name))
          .cloned()
          .ok_or_else(|| {
            pg_error(
              SQLSTATE_UNDEFINED_OBJECT,
              format!("role \"{name}\" does not exist"),
            )
          })?;
        if !self.identity.login_auth.is_superuser {
          if !resolve_role_member(
            &catalog.role_set_li,
            self.identity.login_auth.principal_name.as_ref(),
            target.name.as_str(),
          ) {
            return Err(pg_error(
              SQLSTATE_INSUFFICIENT_PRIVILEGE,
              format!("permission denied to set role \"{name}\""),
            ));
          }
          if target.superuser {
            return Err(pg_error(
              SQLSTATE_INSUFFICIENT_PRIVILEGE,
              format!("permission denied to set role \"{name}\""),
            ));
          }
        }
        if let Some(allowed) = target.allowed_db_id
          && allowed != DatabaseId::new(self.identity.auth.db_id.get())
          && !target.superuser
        {
          return Err(pg_error(
            SQLSTATE_INVALID_PARAMETER_VALUE,
            format!("cannot set role \"{name}\" in this database"),
          ));
        }
        if let Some(pid) = PrincipalId::new(target.role_id.get()) {
          self.identity.auth.principal_id = pid;
        }
        self.identity.auth.principal_name = Box::from(target.name.as_str());
        self.identity.auth.is_superuser = target.superuser;
        self.identity.auth.can_replicate = target.can_replicate;
        if target.timeout_ceiling.statement_ms != 0
          && target.timeout_ceiling.statement_ms != u64::MAX
        {
          self.identity.auth.timeout_ceiling_ms = target.timeout_ceiling.statement_ms;
        }
        self.identity.bypass_rls = target.bypass_rls || self.identity.auth.is_superuser;
        self
          .guc
          .map
          .insert(String::from("role"), target.name.to_string());
      }
    }
    if is_local {
      self
        .guc
        .undo_li
        .push(LocalGucUndo::Role(Box::new(previous_auth), previous_bypass));
    } else {
      // A session-level `SET ROLE` supersedes every earlier `SET LOCAL ROLE`,
      // so the transaction end must not restore an older role.
      self
        .guc
        .undo_li
        .retain(|item| !matches!(item, LocalGucUndo::Role(..)));
    }
    Ok(())
  }

  fn set_timeout_guc(&mut self, key: &str, ms: u64) -> PgResult<()> {
    let kind = match key {
      GUC_STMT => TimeoutKind::Statement,
      GUC_TXN => TimeoutKind::Transaction,
      GUC_LOCK => TimeoutKind::Lock,
      GUC_IDLE_SESSION => TimeoutKind::IdleSession,
      GUC_IDLE_TXN => TimeoutKind::IdleInTransaction,
      _ => return Ok(()),
    };
    let parent = if self.identity.auth.timeout_ceiling_ms == u64::MAX {
      0
    } else {
      self.identity.auth.timeout_ceiling_ms
    };
    TimeoutCeiling::validate_explicit_set(kind, ms, parent)
      .map_err(|_| PgDiag::new(SQLSTATE_INSUFFICIENT_PRIVILEGE, "timeout exceeds org limit"))?;
    match kind {
      TimeoutKind::Statement => self.env.session_timeout.statement_ms = ms,
      TimeoutKind::Transaction => self.env.session_timeout.transaction_ms = ms,
      TimeoutKind::Lock => self.env.session_timeout.lock_ms = ms,
      TimeoutKind::IdleSession => self.env.session_timeout.idle_session_ms = ms,
      TimeoutKind::IdleInTransaction => self.env.session_timeout.idle_in_txn_ms = ms,
    }
    Ok(())
  }

  pub(crate) fn reset_guc(&mut self, key: &str) {
    match key {
      GUC_STMT => self.env.session_timeout.statement_ms = 0,
      GUC_TXN => self.env.session_timeout.transaction_ms = 0,
      GUC_LOCK => self.env.session_timeout.lock_ms = 0,
      GUC_IDLE_SESSION => self.env.session_timeout.idle_session_ms = 0,
      GUC_IDLE_TXN => self.env.session_timeout.idle_in_txn_ms = 0,
      _ => {}
    }
    self.guc.map.remove(key);
    if key == "search_path"
      && let Some(value) = self.guc.baseline.get(key)
    {
      self.guc.map.insert(key.to_owned(), value.clone());
    }
    if let Err(err) = self.sync_plugin_guc_to_abi(key, None) {
      log::warn!("GUC reset failed to sync `{key}` to ABI: {err:?}");
    }
  }
}
