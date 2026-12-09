//! Session construction, timeouts and catalog snapshots.

use super::{prelude::*, *};

impl EmbedSqlSession {
  /// Current invalidation epoch of the session's database.
  #[inline]
  pub(super) fn catalog_epoch(&self) -> u64 {
    self.engine.db_epoch(self.auth.tenant_id, self.auth.db_id)
  }

  /// Opens a session for one authenticated login.
  #[must_use]
  pub fn new(engine: Rc<EngineCtx>, auth: SessionIdentity) -> Self {
    let defer_autoid = engine.on_conflict_defer_autoid;
    let metric = Rc::clone(&engine.metric);
    let usage_sink = engine.usage_sink.borrow().clone();
    let tier2_id = engine.tier2.new_session();
    let notify_wake = engine.tier2.wake_handle(tier2_id);
    let plan_cache = None;
    let mut bypass_rls = auth.is_superuser;
    let login_auth = auth.clone();
    let session_pid = embedded_pid(engine.node_id, tier2_id);
    let activity = SessionActivity {
      tenant_id: auth.tenant_id,
      db_id: auth.db_id,
      datid: u32::try_from(auth.db_id.get()).unwrap_or(u32::MAX),
      datname: auth.db_name.to_string(),
      usename: auth.role_name.to_string(),
      usesysid: u32::try_from(auth.role_id.get()).unwrap_or(u32::MAX),
      application_name: String::new(),
      backend_start: now_us() / 1_000_000,
      query: String::new(),
      state: String::from("idle"),
    };
    let cancel = Some(SessionCancel::register(&engine, session_pid, activity));
    // `session_user` is rewritten to this setting so it survives `SET ROLE`.
    let mut guc = HashMap::new();
    guc.insert(
      String::from("session_authorization"),
      login_auth.role_name.to_string(),
    );
    let mut effective_auth = auth;
    if let Some((target_id, _)) = engine.acl.borrow().role_default_role(
      effective_auth.tenant_id,
      effective_auth.role_id,
      effective_auth.db_id,
    ) && let Some(snapshot) = engine.cached_tenant_snapshot(effective_auth.tenant_id)
      && let Some(target) = snapshot
        .role_li
        .iter()
        .find(|role| role.engine == EngineKind::Pg && role.role_id == target_id)
    {
      let mut name_by_id: HashMap<RoleId, LocalHipStr<'static>> = HashMap::default();
      for role in &snapshot.role_li {
        name_by_id.insert(role.role_id, role.name.clone());
      }
      let member_li: Vec<(LocalHipStr<'static>, LocalHipStr<'static>)> = snapshot
        .role_member_li
        .iter()
        .filter_map(|edge| {
          Some((
            name_by_id.get(&edge.role_id)?.clone(),
            name_by_id.get(&edge.member_id)?.clone(),
          ))
        })
        .collect();
      let member_ok = login_auth.is_superuser
        || (target.scope != RoleScope::ClusterSuperuser
          && resolve_role_member(
            &member_li,
            login_auth.role_name.as_str(),
            target.name.as_str(),
          ));
      let db_ok = target.allowed_db_id.is_none_or(|allowed| {
        allowed == effective_auth.db_id || target.scope == RoleScope::ClusterSuperuser
      });
      if member_ok && db_ok {
        effective_auth.role_id = target.role_id;
        effective_auth.role_name = target.name.clone();
        effective_auth.scope = target.scope;
        effective_auth.is_superuser = target.scope == RoleScope::ClusterSuperuser;
        effective_auth.can_replicate = target.can_replicate;
        effective_auth.role_ceiling = target.timeout_ceiling;
        bypass_rls = target.bypass_rls || effective_auth.is_superuser;
        guc.insert(String::from("role"), target.name.to_string());
      }
    }
    Self {
      engine,
      auth: effective_auth,
      login_auth,
      login_bypass_rls: bypass_rls,
      bypass_rls,
      session_timeout: TimeoutCfg::default(),
      txn: None,
      txn_start: None,
      stmt_now_micro: now_us(),
      txn_state: TransactionStatus::Idle,
      explicit_txn: false,
      defer_autocommit: false,
      stale_schema_hit: false,
      guc,
      prepared: HashMap::new(),
      portal: HashMap::new(),
      active_portal: RefCell::new(None),
      cursor: HashMap::new(),
      epoch: 1,
      cached_epoch: 0,
      cached_catalog: None,
      plan_cache_epoch: 0,
      plan_cache,
      col_name_li: Vec::new(),
      col_ty_li: Vec::new(),
      col_tymod_li: Vec::new(),
      col_fmt_li: Vec::new(),
      out_row_li: Vec::new(),
      out_flat_buf: Vec::new(),
      out_flat_span_li: Vec::new(),
      out_flat_row_cnt: 0,
      out_flat_col_cnt: 0,
      out_tag: String::new(),
      out_copy: None,
      out_copy_in: None,
      copy_out_stream: None,
      copy_in_state: None,
      out_suspended: false,
      multi_out: Vec::new(),
      usage_sink,
      usage: UsageAccumulator::new(),
      window_start_ms: util::unix_now_ms(),
      last_usage_flush: Instant::now(),
      usage_check_cnt: 0,
      auto_id_fetch_cnt: 0,
      defer_autoid,
      metric,
      tier2_id,
      notify_wake,
      backend_pid: 0,
      cancel,
      notify_buf: NotifyBuffer::new(),
      gin_pending: Rc::new(RefCell::new(GinPending::default())),
      hnsw_pending: Rc::new(RefCell::new(HnswBuffer::default())),
      sequence: Rc::new(RefCell::new(SequenceState::new())),
      local_guc_undo_li: Vec::new(),
      guc_savepoint_li: Vec::new(),
      plugin_txn: None,
      plugin_savepoint_li: Vec::new(),
      pending_routine_li: Vec::new(),
      routine_savepoint_li: Vec::new(),
      txn_read_only: false,
      default_isolation: None,
      simple_batch_budget: TimeoutBudget::empty(),
    }
  }

  /// Overrides the row-level security bypass privilege resolved at login.
  ///
  /// The direct constructor derives it from the superuser flag, which matches
  /// a seeded superuser; the wire server always passes the explicit catalog
  /// privilege so a non-superuser role with `BYPASSRLS` keeps its exemption.
  #[must_use]
  pub fn with_bypass_rls(mut self, bypass_rls: bool) -> Self {
    self.login_bypass_rls = bypass_rls;
    if self.auth.role_id == self.login_auth.role_id {
      self.bypass_rls = bypass_rls;
    }
    self
  }

  /// Applies one undo entry recorded by `SET LOCAL`.
  pub(super) fn apply_local_undo(&mut self, item: LocalGucUndo) {
    match item {
      LocalGucUndo::Guc { key, old } => match old {
        Some(value) => {
          self.guc.insert(key, value);
        }
        None => {
          self.guc.remove(&key);
        }
      },
      LocalGucUndo::Timeout(old) => self.session_timeout = old,
      LocalGucUndo::DeferAutoId(old) => self.defer_autoid = old,
      LocalGucUndo::Role(auth, bypass_rls) => {
        self.auth = *auth;
        self.bypass_rls = bypass_rls;
      }
    }
  }

  /// Restores every `SET LOCAL` change at transaction end.
  pub(super) fn restore_local_guc(&mut self) {
    while let Some(item) = self.local_guc_undo_li.pop() {
      self.apply_local_undo(item);
    }
    self.guc_savepoint_li.clear();
  }

  /// Rolls back `SET LOCAL` changes made inside the named savepoint.
  pub(super) fn rollback_local_guc_to(&mut self, name: &str) {
    let Some(pos) = self
      .guc_savepoint_li
      .iter()
      .rposition(|(saved, _)| saved == name)
    else {
      return;
    };
    let mark = self.guc_savepoint_li[pos].1;
    while self.local_guc_undo_li.len() > mark {
      if let Some(item) = self.local_guc_undo_li.pop() {
        self.apply_local_undo(item);
      }
    }
    // `ROLLBACK TO` discards the savepoints established after the target.
    self.guc_savepoint_li.truncate(pos + 1);
  }

  /// Applies one GUC assignment, recording an undo entry for `SET LOCAL`.
  pub(super) fn apply_guc(&mut self, key: &str, val: &str, is_local: bool) -> PgResult<()> {
    let key = key.to_ascii_lowercase();
    if !is_local {
      // A session-level SET supersedes an earlier SET LOCAL on the same key,
      // so the transaction end must not revert it.
      self
        .local_guc_undo_li
        .retain(|item| !matches!(item, LocalGucUndo::Guc { key: saved, .. } if saved == &key));
    }
    if is_timeout_guc(&key) {
      if is_local {
        self
          .local_guc_undo_li
          .push(LocalGucUndo::Timeout(self.session_timeout));
      }
      self.set_timeout_guc(&key, util::parse_duration_ms(val)?)?;
    }
    if key == ON_CONFLICT_DEFER_AUTOID {
      if is_local {
        self
          .local_guc_undo_li
          .push(LocalGucUndo::DeferAutoId(self.defer_autoid));
      }
      self.defer_autoid = parse_bool_text(val)?;
    }
    if is_local {
      self.local_guc_undo_li.push(LocalGucUndo::Guc {
        key: key.clone(),
        old: self.guc.get(&key).cloned(),
      });
    }
    // Session GUCs live only in this session's map. The core-shared registry
    // is never mutated, so one tenant cannot observe another tenant's value.
    if self.engine.plugin_host.native_abi_enabled()
      && (key.contains('.') || self.engine.plugin_reg.borrow().get_guc(&key).is_some())
    {
      self.engine.plugin_host.sync_guc_to_abi(&key, val);
    }
    self.guc.insert(key, val.to_owned());
    Ok(())
  }

  /// Applies the `set_config` writes staged by one successful statement.
  ///
  /// Writes reach the session only after the statement (and, for an implicit
  /// transaction, its commit) succeeded, so a failed statement leaves no trace.
  pub(super) async fn apply_guc_write_li(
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
        None => self.reset_guc_write(&write.key, write.is_local),
      }
    }
    Ok(())
  }

  /// Resets one setting while keeping the `SET LOCAL` undo log consistent.
  pub(super) fn reset_guc_write(&mut self, key: &str, is_local: bool) {
    let key = key.to_ascii_lowercase();
    if is_local {
      self.local_guc_undo_li.push(LocalGucUndo::Guc {
        key: key.clone(),
        old: self.guc.get(&key).cloned(),
      });
    } else {
      self
        .local_guc_undo_li
        .retain(|item| !matches!(item, LocalGucUndo::Guc { key: saved, .. } if saved == &key));
    }
    self.reset_guc(&key);
  }

  /// Switches the effective role, or restores the login role when `name` is `None`.
  ///
  /// Membership is always resolved against the immutable login role, so nested
  /// `SET ROLE` never widens privilege beyond what the login was granted.
  pub(super) async fn switch_role(
    &mut self,
    name: Option<&str>,
    is_local: bool,
    budget: TimeoutBudget,
  ) -> PgResult<()> {
    let previous_auth = self.auth.clone();
    let previous_bypass = self.bypass_rls;
    match name {
      None => {
        self.auth = self.login_auth.clone();
        self.bypass_rls = self.login_bypass_rls;
        self.guc.remove("role");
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
        if !self.login_auth.is_superuser {
          if !resolve_role_member(
            &catalog.role_member_li,
            self.login_auth.role_name.as_str(),
            target.name.as_str(),
          ) {
            return Err(pg_error(
              SQLSTATE_INSUFFICIENT_PRIVILEGE,
              format!("permission denied to set role \"{name}\""),
            ));
          }
          if target.scope == RoleScope::ClusterSuperuser {
            return Err(pg_error(
              SQLSTATE_INSUFFICIENT_PRIVILEGE,
              format!("permission denied to set role \"{name}\""),
            ));
          }
        }
        if let Some(allowed) = target.allowed_db_id
          && allowed != self.auth.db_id
          && target.scope != RoleScope::ClusterSuperuser
        {
          return Err(pg_error(
            SQLSTATE_INVALID_PARAMETER_VALUE,
            format!("cannot set role \"{name}\" in this database"),
          ));
        }
        self.auth.role_id = target.role_id;
        self.auth.role_name = target.name.clone();
        self.auth.scope = target.scope;
        self.auth.is_superuser = target.scope == RoleScope::ClusterSuperuser;
        self.auth.can_replicate = target.can_replicate;
        self.bypass_rls = target.bypass_rls || self.auth.is_superuser;
        self
          .guc
          .insert(String::from("role"), target.name.to_string());
      }
    }
    if is_local {
      self
        .local_guc_undo_li
        .push(LocalGucUndo::Role(Box::new(previous_auth), previous_bypass));
    } else {
      // A session-level `SET ROLE` supersedes every earlier `SET LOCAL ROLE`,
      // so the transaction end must not restore an older role.
      self
        .local_guc_undo_li
        .retain(|item| !matches!(item, LocalGucUndo::Role(..)));
    }
    Ok(())
  }

  /// Routes one key through the partition directory of `table`.
  pub fn partition_for(&self, table: &str, key: i64) -> Option<Result<i64, String>> {
    self
      .engine
      .tier2
      .partition_for(self.auth.tenant_id, self.auth.db_id, table, key)
  }

  /// Evaluates the row-security policies of `table` for the session role.
  pub fn rls_visible(
    &self,
    table: &str,
    cmd: RlsCmd,
    pred_li: &[(&str, bool)],
  ) -> Option<Result<bool, String>> {
    let table_id = self
      .engine
      .dir
      .borrow()
      .table(self.auth.tenant_id, self.auth.db_id, table)
      .map(|embed| embed.meta.table_id.get())?;
    Some(
      self
        .engine
        .tier2
        .rls_visible(table_id, self.auth.role_id, cmd, pred_li),
    )
  }

  /// Authentication facts of the session.
  #[inline]
  pub const fn auth(&self) -> &SessionIdentity {
    &self.auth
  }

  /// Durable auto-increment reservations issued by this session.
  #[inline]
  pub const fn auto_id_fetch_cnt(&self) -> u64 {
    self.auto_id_fetch_cnt
  }

  /// Drains the billing slice accumulated since the previous call and reports
  /// every non-zero delta through the worker sink.
  pub fn take_usage(&mut self, node_id: u64) -> UsageSlice {
    self.take_usage_window(node_id, true)
  }

  /// Drains one billing slice, optionally reusing the cached window start.
  ///
  /// The hot statement path defers the wall-clock read until the flush interval
  /// elapses; the billing window is bucketed by the hour, so a start value at
  /// most one interval stale lands in the same bucket and keeps every slice.
  fn take_usage_window(&mut self, node_id: u64, advance_window: bool) -> UsageSlice {
    let delta = self.usage.commit(self.auth.tenant_id, self.auth.db_id);
    let mut slice = UsageSlice::new(
      EngineKind::Pg,
      node_id,
      self.auth.tenant_id,
      self.auth.db_id,
      self.auth.role_id,
    );
    slice.sql_cpu_us = delta.sql_cpu_us;
    slice.tikv_cpu_us = delta.tikv_cpu_us;
    slice.read_op_cnt = delta.processed_key_cnt;
    slice.processed_byte_cnt = delta.processed_byte_cnt;
    slice.write_byte_cnt = delta.write_byte_cnt;
    slice.window_start_ms = self.window_start_ms;
    if !slice.is_zero()
      && let Some(sink) = &self.usage_sink
    {
      let _ = sink.record_slice(slice);
    }
    if advance_window {
      self.window_start_ms = util::unix_now_ms();
    }
    self.metric.record_usage_flush();
    slice
  }

  /// Effective deadlines after the tenant, database, role and session layers.
  #[must_use]
  pub fn effective_timeout(&self) -> EffectiveTimeout {
    EffectiveTimeout::resolve(
      self.session_timeout,
      self.auth.tenant_ceiling,
      self.auth.db_ceiling,
      self.auth.role_ceiling,
    )
  }

  /// Budget from the effective policy, anchoring `transaction_timeout` at `BEGIN`.
  ///
  /// `lock_timeout` only counts while a statement is waiting on a lock, so it
  /// stays `None` on the general statement budget and is armed around
  /// `SqlTxn::lock_key_li` via [`SqlTxnCfg::with_lock_wait_ms`].
  #[must_use]
  pub fn budget_at(&self, now: Instant) -> TimeoutBudget {
    let eff = self.effective_timeout();
    let txn_anchor = self.txn_start.unwrap_or(now);
    TimeoutBudget::new(
      deadline(eff.statement_ms, now),
      deadline(eff.transaction_ms, txn_anchor),
      None,
    )
  }

  /// Per-statement budget, skipping the clock read when no deadline applies.
  pub(super) fn statement_budget(&self, timeout: TimeoutBudget) -> TimeoutBudget {
    let eff = self.effective_timeout();
    if timeout.effective_deadline().is_none() && eff.statement_ms == 0 && eff.transaction_ms == 0 {
      return timeout;
    }
    stricter(timeout, self.budget_at(Instant::now()))
  }

  /// Isolation level applied to an implicit or explicit transaction.
  #[inline]
  pub(super) const fn default_isolation_level(&self) -> IsolationLevel {
    match self.default_isolation {
      Some(level) => level,
      None => IsolationLevel::ReadCommitted,
    }
  }

  pub(super) fn set_timeout_guc(&mut self, key: &str, ms: u64) -> PgResult<()> {
    let kind = match key {
      GUC_STMT => TimeoutKind::Statement,
      GUC_TXN => TimeoutKind::Transaction,
      GUC_LOCK => TimeoutKind::Lock,
      GUC_IDLE_SESSION => TimeoutKind::IdleSession,
      GUC_IDLE_TXN => TimeoutKind::IdleInTransaction,
      _ => return Ok(()),
    };
    let parent = self.auth.tenant_ceiling.limit(kind);
    TimeoutCeiling::validate_explicit_set(kind, ms, parent).map_err(|_| {
      PgDiag::new(
        SQLSTATE_INSUFFICIENT_PRIVILEGE,
        "timeout exceeds tenant limit",
      )
    })?;
    match kind {
      TimeoutKind::Statement => self.session_timeout.statement_ms = ms,
      TimeoutKind::Transaction => self.session_timeout.transaction_ms = ms,
      TimeoutKind::Lock => self.session_timeout.lock_ms = ms,
      TimeoutKind::IdleSession => self.session_timeout.idle_session_ms = ms,
      TimeoutKind::IdleInTransaction => self.session_timeout.idle_in_txn_ms = ms,
    }
    Ok(())
  }

  pub(super) fn reset_guc(&mut self, key: &str) {
    match key {
      GUC_STMT => self.session_timeout.statement_ms = 0,
      GUC_TXN => self.session_timeout.transaction_ms = 0,
      GUC_LOCK => self.session_timeout.lock_ms = 0,
      GUC_IDLE_SESSION => self.session_timeout.idle_session_ms = 0,
      GUC_IDLE_TXN => self.session_timeout.idle_in_txn_ms = 0,
      _ => {}
    }
    self.guc.remove(key);
  }

  pub(super) async fn catalog_snapshot(
    &mut self,
    budget: TimeoutBudget,
  ) -> PgResult<Rc<EmbedCatalog>> {
    let tenant_id = self.auth.tenant_id;
    let db_id = self.auth.db_id;
    self
      .engine
      .ensure_db_loaded(tenant_id, db_id, budget)
      .await
      .map_err(store_diag)?;
    let db_list_refreshed = self
      .engine
      .ensure_tenant_dbs_loaded(tenant_id, budget)
      .await
      .map_err(store_diag)?;
    let epoch = self.engine.db_epoch(tenant_id, db_id);
    if !db_list_refreshed
      && self.cached_epoch == epoch
      && let Some(cached) = &self.cached_catalog
    {
      return Ok(Rc::clone(cached));
    }
    let database = self
      .engine
      .catalog
      .get_database(tenant_id, db_id, budget)
      .await
      .map_err(store_diag)?
      .unwrap_or_else(|| DatabaseMeta {
        pg_oid: db_id.get() as u32,
        db_id,
        owner_role_id: self.auth.role_id,
        name: LocalHipStr::from(self.auth.db_name.as_str()),
        datlocale: LocalHipStr::from("C"),
        datlocprovider: 'c',
        encoding: 6,
        collate: LocalHipStr::from("C"),
        ctype: LocalHipStr::from("C"),
        timeout_ceiling: self.auth.db_ceiling,
        max_conn: 0,
        is_template: false,
        allow_connections: true,
      });
    let snapshot = self
      .engine
      .tenant_snapshot(tenant_id, budget)
      .await
      .map_err(store_diag)?;
    let role_li = snapshot.role_li.clone();
    let mut role_name_by_id: HashMap<RoleId, LocalHipStr<'static>> = HashMap::default();
    for role in &role_li {
      role_name_by_id.insert(role.role_id, role.name.clone());
    }
    let role_member_li = snapshot
      .role_member_li
      .iter()
      .filter_map(|member| {
        let grant_name = role_name_by_id.get(&member.role_id)?.clone();
        let member_name = role_name_by_id.get(&member.member_id)?.clone();
        Some((grant_name, member_name))
      })
      .collect();
    let db_oid = database.pg_oid;
    let db_name = database.name.to_string();
    let replication_slot_li = self
      .engine
      .repl_backend(tenant_id.get(), db_id.get())
      .list_repl_slot_li()
      .await
      .map_err(store_diag)?
      .into_iter()
      .map(|slot| ReplicationSlotMeta {
        name: slot.name,
        plugin: slot.plugin,
        slot_type: String::from("logical"),
        datoid: db_oid,
        database: Some(db_name.clone()),
        temporary: slot.temporary,
        active: slot.lease_owner != 0,
        active_pid: None,
        restart_lsn: slot.restart_lsn,
        confirmed_flush_lsn: slot.confirmed_flush_lsn,
        two_phase: slot.two_phase,
        failover: slot.failover,
        inactive_since: None,
      })
      .collect();
    // Re-ensure the database stays resident after the storage awaits above;
    // an asynchronous CDC invalidation arriving across those awaits can evict
    // `dir` for `(tenant_id, db_id)` and would otherwise produce an empty
    // catalog snapshot.
    self
      .engine
      .ensure_db_loaded(tenant_id, db_id, budget)
      .await
      .map_err(store_diag)?;
    let built_epoch = self.engine.db_epoch(tenant_id, db_id);
    let mut built =
      self
        .engine
        .build_catalog_snapshot(tenant_id, db_id, database, self.auth.role_id);
    built.role_member_li = role_member_li;
    built.role_li = role_li;
    built.replication_slot_li = replication_slot_li;
    let built = Rc::new(built);
    self.cached_epoch = built_epoch;
    self.cached_catalog = Some(Rc::clone(&built));
    Ok(built)
  }

  pub(super) fn flush_usage(&mut self) {
    if self.usage_sink.is_none() {
      return;
    }
    self.usage_check_cnt = self.usage_check_cnt.wrapping_add(1);
    // Hand the statement delta to the Infra ring on every statement so the
    // exported flush counter and billing never lag; only the wall-clock window
    // refresh is throttled. With a non-zero interval the clock is read once
    // per stride instead of once per statement.
    let advance_window = if USAGE_FLUSH_INTERVAL.is_zero() {
      true
    } else if !self.usage_check_cnt.is_multiple_of(USAGE_CHECK_STRIDE) {
      false
    } else {
      let now = Instant::now();
      let advance = now.duration_since(self.last_usage_flush) >= USAGE_FLUSH_INTERVAL;
      if advance {
        self.last_usage_flush = now;
      }
      advance
    };
    let _ = self.take_usage_window(u64::from(self.engine.node_id), advance_window);
  }
}
