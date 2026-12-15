//! Session construction, timeouts and catalog snapshots.

use anydb_kv::KvClient;

use super::{prelude::*, *};
use crate::{auth::role_member_pair_li, engine::temp_schema_name};

impl<B: KvClient> EmbedSqlSession<B> {
  pub(super) async fn cpu_meter(&mut self) -> PgResult<CpuMeter> {
    let login = &self.identity.login_auth;
    let limit = self
      .engine
      .cpu_policy()
      .resolve(login.tenant_id, login.role_id, login.user_id)
      .await;
    match limit {
      Ok(ms) => Ok(CpuMeter::new(ms)),
      Err(err) => {
        // The policy outage also blocks a client-issued ROLLBACK. Release locks now.
        if self.txn.state != TransactionStatus::Idle {
          pinned(|| self.abort_and_rollback()).await?;
        }
        Err(diag::cpu_diag(err))
      }
    }
  }

  /// Attribute failed statements too. Explicit transactions retain their savepoints.
  pub(super) fn finish_cpu<T>(
    &mut self,
    meter: &CpuMeter,
    before: u64,
    result: anydb_base::Result<PgResult<T>>,
  ) -> PgResult<T> {
    self.usage.accum.record_sql_cpu_ns(meter.used_ns() - before);
    let outcome = result.map_err(diag::cpu_diag).and_then(|inner| inner);
    self.flush_usage();
    if outcome.is_err()
      && meter.check().is_err()
      && self.txn.state == TransactionStatus::InTransaction
    {
      self.txn.state = TransactionStatus::FailedTransaction;
    }
    outcome
  }

  /// Current invalidation epoch of the session's database.
  #[inline]
  pub(super) fn catalog_epoch(&self) -> u64 {
    self
      .engine
      .db_epoch(self.identity.auth.tenant_id, self.identity.auth.db_id)
  }

  /// Opens a session for one authenticated login.
  #[must_use]
  pub fn new(engine: Rc<EngineCtx<B>>, auth: SessionIdentity) -> Self {
    let defer_autoid = engine.runtime.on_conflict_defer_autoid;
    let metric = Rc::clone(&engine.metric);
    let usage_sink = engine.runtime.usage_sink.borrow().clone();
    let tier2_id = engine.tier2.new_session();
    let notify_wake = engine.tier2.wake_handle(tier2_id);
    let plan_cache = None;
    // The login baseline is captured before any startup role widens
    // `bypass_rls`, so `RESET ROLE` and `SET ROLE NONE` restore the privilege
    // of the authenticated user rather than the startup role.
    let login_bypass_rls = auth.is_superuser;
    let mut bypass_rls = login_bypass_rls;
    let login_auth = auth.clone();
    let session_pid = embedded_pid(engine.node_id, engine.cluster.core_id.get(), tier2_id);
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
    // Temporary relations are searched before every explicit `search_path`
    // entry, matching PostgreSQL's implicit `pg_temp` position.
    guc.insert(
      String::from("search_path"),
      format!("{}, \"$user\", public", temp_schema_name(session_pid)),
    );
    let mut effective_auth = auth;
    // `validate_session_access` rejects a configured startup role that lost its
    // membership or database scope, so an opened session only re-applies a role
    // that survived that recheck. A direct constructor still verifies the same
    // invariants before it can widen the login identity.
    if let Some((target_id, _)) = engine.catalog.acl.borrow().role_default_role(
      effective_auth.tenant_id,
      effective_auth.role_id,
      effective_auth.db_id,
    ) && let Some(snapshot) = engine.cached_tenant_snapshot(effective_auth.tenant_id)
      && let Some(target) = snapshot.pg_role_of(target_id)
    {
      let member_ok = login_auth.is_superuser
        || (target.scope != RoleScope::ClusterSuperuser
          && resolve_role_member(
            role_member_pair_li(&snapshot),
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
      identity: IdentityPlane {
        auth: effective_auth,
        login_auth,
        login_bypass_rls,
        bypass_rls,
      },
      txn: TxnPlane {
        shared: None,
        start: None,
        state: TransactionStatus::Idle,
        explicit: false,
        defer_autocommit: false,
        stale_schema_hit: false,
        read_only: false,
        default_isolation: None,
        simple_batch_budget: TimeoutBudget::empty(),
        notify_buf: NotifyBuffer::new(),
        gin_pending: Rc::new(RefCell::new(GinPending::default())),
        hnsw_pending: Rc::new(RefCell::new(HnswBuffer::default())),
        plugin_txn: None,
        plugin_savepoint_li: Vec::new(),
        pending_routine_li: Vec::new(),
        routine_savepoint_li: Vec::new(),
      },
      env: EnvPlane {
        stmt_now_micro: now_us(),
        backend_pid: 0,
        tier2_id,
        notify_wake,
        metric,
        cancel,
        session_timeout: TimeoutCfg::default(),
      },
      guc: GucPlane {
        baseline: guc.clone(),
        map: guc,
        undo_li: Vec::new(),
        savepoint_li: Vec::new(),
        defer_autoid,
      },
      plan: PlanPlane {
        epoch: 1,
        cached_epoch: 0,
        cached_catalog: None,
        plan_cache_epoch: 0,
        plan_cache,
        prepared: HashMap::new(),
        portal: HashMap::new(),
        active_portal: RefCell::new(None),
        cursor: HashMap::new(),
      },
      output: OutputPlane {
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
      },
      usage: UsagePlane {
        sink: usage_sink,
        accum: UsageAccumulator::new(),
        window_start_ms: util::unix_now_ms(),
        last_flush: Instant::now(),
        check_cnt: 0,
        auto_id_fetch_cnt: 0,
      },
      sequence: Rc::new(RefCell::new(SequenceState::new())),
    }
  }

  /// Overrides the row-level security bypass privilege resolved at login.
  ///
  /// The direct constructor derives it from the superuser flag, which matches
  /// a seeded superuser; the wire server always passes the explicit catalog
  /// privilege so a non-superuser role with `BYPASSRLS` keeps its exemption.
  #[must_use]
  pub fn with_bypass_rls(mut self, bypass_rls: bool) -> Self {
    self.identity.login_bypass_rls = bypass_rls;
    if self.identity.auth.role_id == self.identity.login_auth.role_id {
      self.identity.bypass_rls = bypass_rls;
    }
    self
  }

  /// Applies one undo entry recorded by `SET LOCAL`.
  pub(super) fn apply_local_undo(&mut self, item: LocalGucUndo) {
    match item {
      LocalGucUndo::Guc { key, old } => match old {
        Some(value) => {
          self.guc.map.insert(key, value);
        }
        None => {
          self.guc.map.remove(&key);
        }
      },
      LocalGucUndo::Timeout(old) => self.env.session_timeout = old,
      LocalGucUndo::DeferAutoId(old) => self.guc.defer_autoid = old,
      LocalGucUndo::Role(auth, bypass_rls) => {
        self.identity.auth = *auth;
        self.identity.bypass_rls = bypass_rls;
        // `SHOW role` must agree with the restored effective role: the login
        // role clears the setting, any other role restores its name.
        if self.identity.auth.role_id == self.identity.login_auth.role_id {
          self.guc.map.remove("role");
        } else {
          self.guc.map.insert(
            String::from("role"),
            self.identity.auth.role_name.to_string(),
          );
        }
      }
    }
  }

  /// Restores every `SET LOCAL` change at transaction end.
  pub(super) fn restore_local_guc(&mut self) {
    while let Some(item) = self.guc.undo_li.pop() {
      self.apply_local_undo(item);
    }
    self.guc.savepoint_li.clear();
  }

  /// Rolls back `SET LOCAL` changes made inside the named savepoint.
  pub(super) fn rollback_local_guc_to(&mut self, name: &str) {
    let Some(pos) = self
      .guc
      .savepoint_li
      .iter()
      .rposition(|(saved, _)| saved == name)
    else {
      return;
    };
    let mark = self.guc.savepoint_li[pos].1;
    while self.guc.undo_li.len() > mark {
      if let Some(item) = self.guc.undo_li.pop() {
        self.apply_local_undo(item);
      }
    }
    // `ROLLBACK TO` discards the savepoints established after the target.
    self.guc.savepoint_li.truncate(pos + 1);
  }

  /// Applies one GUC assignment, recording an undo entry for `SET LOCAL`.
  pub(super) fn apply_guc(&mut self, key: &str, val: &str, is_local: bool) -> PgResult<()> {
    let key = key.to_ascii_lowercase();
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
      self.set_timeout_guc(&key, util::parse_duration_ms(val)?)?;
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
    // is never mutated, so one tenant cannot observe another tenant's value.
    if self.engine.plugin.host.native_abi_enabled()
      && (key.contains('.') || self.engine.plugin.reg.borrow().get_guc(&key).is_some())
    {
      self.engine.plugin.host.sync_guc_to_abi(&key, val)?;
    }
    let value = if key == "search_path" {
      let temp = temp_schema_name(u32::try_from(self.backend_pid()).unwrap_or(0));
      format!("{temp}, {val}")
    } else {
      val.to_owned()
    };
    self.guc.map.insert(key, value);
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
  pub(super) async fn switch_role(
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
          .find(|role| {
            role.engine == EngineKind::Pg && role.name.as_str().eq_ignore_ascii_case(name)
          })
          .cloned()
          .ok_or_else(|| {
            pg_error(
              SQLSTATE_UNDEFINED_OBJECT,
              format!("role \"{name}\" does not exist"),
            )
          })?;
        if !self.identity.login_auth.is_superuser {
          if !resolve_role_member(
            &catalog.role_member_li,
            self.identity.login_auth.role_name.as_str(),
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
          && allowed != self.identity.auth.db_id
          && target.scope != RoleScope::ClusterSuperuser
        {
          return Err(pg_error(
            SQLSTATE_INVALID_PARAMETER_VALUE,
            format!("cannot set role \"{name}\" in this database"),
          ));
        }
        self.identity.auth.role_id = target.role_id;
        self.identity.auth.role_name = target.name.clone();
        self.identity.auth.scope = target.scope;
        self.identity.auth.is_superuser = target.scope == RoleScope::ClusterSuperuser;
        self.identity.auth.can_replicate = target.can_replicate;
        self.identity.auth.role_ceiling = target.timeout_ceiling;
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

  /// Routes one key through the partition directory of `table`.
  pub fn partition_for(&self, table: &str, key: i64) -> Option<Result<i64, String>> {
    self.engine.tier2.partition_for(
      self.identity.auth.tenant_id,
      self.identity.auth.db_id,
      table,
      key,
    )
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
      .catalog
      .dir
      .borrow()
      .table(
        self.identity.auth.tenant_id,
        self.identity.auth.db_id,
        table,
      )
      .map(|embed| embed.meta.table_id.get())?;
    Some(
      self
        .engine
        .tier2
        .rls_visible(table_id, self.identity.auth.role_id, cmd, pred_li),
    )
  }

  /// Authentication facts of the session.
  #[inline]
  pub const fn auth(&self) -> &SessionIdentity {
    &self.identity.auth
  }

  /// Durable auto-increment reservations issued by this session.
  #[inline]
  pub const fn auto_id_fetch_cnt(&self) -> u64 {
    self.usage.auto_id_fetch_cnt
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
    let delta = self
      .usage
      .accum
      .commit(self.identity.auth.tenant_id, self.identity.auth.db_id);
    let mut slice = UsageSlice::new(
      EngineKind::Pg,
      node_id,
      self.identity.auth.tenant_id,
      self.identity.auth.db_id,
      self.identity.login_auth.role_id,
    );
    slice.sql_cpu_us = delta.sql_cpu_us;
    slice.tikv_cpu_us = delta.tikv_cpu_us;
    slice.read_op_cnt = delta.processed_key_cnt;
    slice.processed_byte_cnt = delta.processed_byte_cnt;
    slice.write_byte_cnt = delta.write_byte_cnt;
    slice.window_start_ms = self.usage.window_start_ms;
    if !slice.is_zero()
      && let Some(sink) = &self.usage.sink
    {
      let _ = sink.record_slice(slice);
    }
    if advance_window {
      self.usage.window_start_ms = util::unix_now_ms();
    }
    self.env.metric.record_usage_flush();
    slice
  }

  /// Effective deadlines after the tenant, database, role and session layers.
  #[must_use]
  pub fn effective_timeout(&self) -> EffectiveTimeout {
    EffectiveTimeout::resolve(
      self.env.session_timeout,
      self.identity.auth.tenant_ceiling,
      self.identity.auth.db_ceiling,
      self.identity.auth.role_ceiling,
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
    let txn_anchor = self.txn.start.unwrap_or(now);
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
    match self.txn.default_isolation {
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
    let parent = self.identity.auth.tenant_ceiling.limit(kind);
    TimeoutCeiling::validate_explicit_set(kind, ms, parent).map_err(|_| {
      PgDiag::new(
        SQLSTATE_INSUFFICIENT_PRIVILEGE,
        "timeout exceeds tenant limit",
      )
    })?;
    match kind {
      TimeoutKind::Statement => self.env.session_timeout.statement_ms = ms,
      TimeoutKind::Transaction => self.env.session_timeout.transaction_ms = ms,
      TimeoutKind::Lock => self.env.session_timeout.lock_ms = ms,
      TimeoutKind::IdleSession => self.env.session_timeout.idle_session_ms = ms,
      TimeoutKind::IdleInTransaction => self.env.session_timeout.idle_in_txn_ms = ms,
    }
    Ok(())
  }

  pub(super) fn reset_guc(&mut self, key: &str) {
    match key {
      GUC_STMT => self.env.session_timeout.statement_ms = 0,
      GUC_TXN => self.env.session_timeout.transaction_ms = 0,
      GUC_LOCK => self.env.session_timeout.lock_ms = 0,
      GUC_IDLE_SESSION => self.env.session_timeout.idle_session_ms = 0,
      GUC_IDLE_TXN => self.env.session_timeout.idle_in_txn_ms = 0,
      _ => {}
    }
    self.guc.map.remove(key);
    if key == "search_path" {
      let temp = temp_schema_name(u32::try_from(self.backend_pid()).unwrap_or(0));
      self.guc.map.insert(
        String::from("search_path"),
        format!("{temp}, \"$user\", public"),
      );
    }
  }

  pub(super) async fn catalog_snapshot(
    &mut self,
    budget: TimeoutBudget,
  ) -> PgResult<Rc<EmbedCatalog>> {
    let tenant_id = self.identity.auth.tenant_id;
    let db_id = self.identity.auth.db_id;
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
      && self.plan.cached_epoch == epoch
      && let Some(cached) = &self.plan.cached_catalog
    {
      return Ok(Rc::clone(cached));
    }
    let database = self
      .engine
      .catalog
      .dir
      .borrow()
      .database_meta(tenant_id, db_id)
      .cloned()
      .ok_or_else(|| {
        pg_error(
          SQLSTATE_UNDEFINED_DATABASE,
          format!("database \"{}\" does not exist", self.identity.auth.db_name),
        )
      })?;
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
    let built_epoch = self.engine.db_epoch(tenant_id, db_id);
    let mut built = self.engine.build_catalog_snapshot(
      tenant_id,
      db_id,
      database,
      self.identity.auth.role_id,
      u32::try_from(self.backend_pid())
        .ok()
        .filter(|pid| *pid != 0),
    );
    built.role_member_li = role_member_li;
    built.role_li = role_li;
    built.replication_slot_li = replication_slot_li;
    let built = Rc::new(built);
    self.plan.cached_epoch = built_epoch;
    self.plan.cached_catalog = Some(Rc::clone(&built));
    Ok(built)
  }

  pub(super) fn flush_usage(&mut self) {
    if self.usage.sink.is_none() {
      return;
    }
    self.usage.check_cnt = self.usage.check_cnt.wrapping_add(1);
    // Hand the statement delta to the Infra ring on every statement so the
    // exported flush counter and billing never lag; only the wall-clock window
    // refresh is throttled. With a non-zero interval the clock is read once
    // per stride instead of once per statement.
    let advance_window = if USAGE_FLUSH_INTERVAL.is_zero() {
      true
    } else if !self.usage.check_cnt.is_multiple_of(USAGE_CHECK_STRIDE) {
      false
    } else {
      let now = Instant::now();
      let advance = now.duration_since(self.usage.last_flush) >= USAGE_FLUSH_INTERVAL;
      if advance {
        self.usage.last_flush = now;
      }
      advance
    };
    let _ = self.take_usage_window(self.engine.node_id.get(), advance_window);
  }
}
