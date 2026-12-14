//! `SET` / `RESET` / `SHOW` and session GUC state.

use anydb_kv::KvClient;

use super::{prelude::*, *};

impl<B: KvClient> EmbedSqlSession<B> {
  pub(super) async fn exec_set(&mut self, sql: &str, budget: TimeoutBudget) -> PgResult<()> {
    let mut rest = sql[3..].trim();
    let lower = rest.to_ascii_lowercase();
    let (is_local, is_session) = if lower.starts_with("local ") {
      rest = rest[6..].trim_start();
      (true, false)
    } else if lower.starts_with("session ") {
      rest = rest[8..].trim_start();
      (false, true)
    } else {
      (false, false)
    };
    // `SET LOCAL` outside an explicit transaction is a no-op in PostgreSQL.
    if is_local && self.txn.state != TransactionStatus::InTransaction {
      self.output.out_tag = String::from("SET");
      return Ok(());
    }
    if rest
      .get(..4)
      .is_some_and(|head| head.eq_ignore_ascii_case("role"))
      && rest
        .as_bytes()
        .get(4)
        .is_some_and(|byte| byte.is_ascii_whitespace() || *byte == b'=')
    {
      let tail = rest[4..].trim_start();
      let tail = tail
        .strip_prefix('=')
        .map_or_else(
          || {
            tail
              .get(..2)
              .filter(|head| head.eq_ignore_ascii_case("to"))
              .map_or(tail, |_| tail[2..].trim_start())
          },
          str::trim_start,
        )
        .trim_end_matches(';')
        .trim();
      let name = util::unquote(tail);
      let name = (!name.is_empty() && !name.eq_ignore_ascii_case("none")).then_some(name);
      self.switch_role(name, is_local, budget).await?;
      self.output.out_tag = String::from("SET");
      return Ok(());
    }
    // `SET [LOCAL] SCHEMA 'name'` is PostgreSQL's shorthand for replacing the
    // whole `search_path` with one schema. An empty string clears the path.
    if rest
      .get(..6)
      .is_some_and(|head| head.eq_ignore_ascii_case("schema"))
      && rest
        .as_bytes()
        .get(6)
        .is_some_and(|byte| byte.is_ascii_whitespace() || *byte == b'=')
    {
      let mut tail = rest.get(6..).unwrap_or_default().trim_start();
      if let Some(inner) = tail.strip_prefix('=') {
        tail = inner.trim_start();
      }
      let tail = tail.trim_end_matches(';').trim();
      let quoted = tail.len() >= 2
        && matches!(tail.as_bytes().first(), Some(b'\'' | b'"'))
        && tail.as_bytes().last() == tail.as_bytes().first();
      let value = if tail.eq_ignore_ascii_case("default") {
        None
      } else if quoted {
        Some(util::unquote(tail))
      } else {
        return Err(pg_error(
          SQLSTATE_SYNTAX_ERROR,
          "SET SCHEMA requires a string argument",
        ));
      };
      if is_local {
        self.guc.undo_li.push(LocalGucUndo::Guc {
          key: String::from("search_path"),
          old: self.guc.map.get("search_path").cloned(),
        });
      } else {
        self
          .guc
          .undo_li
          .retain(|item| !matches!(item, LocalGucUndo::Guc { key, .. } if key == "search_path"));
      }
      match value {
        None => {
          self.guc.map.remove("search_path");
        }
        Some("") => {
          self
            .guc
            .map
            .insert(String::from("search_path"), String::new());
        }
        Some(name) => {
          self.guc.map.insert(
            String::from("search_path"),
            util::canonical_search_path(name),
          );
        }
      }
      self.output.out_tag = String::from("SET");
      return Ok(());
    }
    if rest
      .get(..11)
      .is_some_and(|head| head.eq_ignore_ascii_case("search_path"))
    {
      let mut tail = rest.get(11..).unwrap_or_default().trim_start();
      if let Some(inner) = tail.strip_prefix('=') {
        tail = inner.trim_start();
      } else if tail
        .get(..3)
        .is_some_and(|head| head.eq_ignore_ascii_case("to "))
      {
        tail = tail.get(3..).unwrap_or_default().trim_start();
      }
      let tail = tail.trim_end_matches(';').trim();
      if is_local {
        self.guc.undo_li.push(LocalGucUndo::Guc {
          key: String::from("search_path"),
          old: self.guc.map.get("search_path").cloned(),
        });
      } else {
        self
          .guc
          .undo_li
          .retain(|item| !matches!(item, LocalGucUndo::Guc { key, .. } if key == "search_path"));
      }
      if tail.eq_ignore_ascii_case("default") {
        self.guc.map.remove("search_path");
      } else {
        self.guc.map.insert(
          String::from("search_path"),
          util::canonical_search_path(tail),
        );
      }
      self.output.out_tag = String::from("SET");
      return Ok(());
    }
    // `SET SESSION CHARACTERISTICS AS TRANSACTION ...` changes the defaults
    // applied to every later transaction, never the one already running.
    if starts_with_ci(rest, "CHARACTERISTICS") && contains_ci(rest, "TRANSACTION") {
      if contains_ci(rest, "ISOLATION LEVEL") {
        self.txn.default_isolation = Some(isolation_of(rest)?);
      }
      self.output.out_tag = String::from("SET");
      return Ok(());
    }
    if eq_kw(rest, "TRANSACTION")
      || (starts_with_ci(rest, "TRANSACTION") && rest[11..].starts_with(char::is_whitespace))
    {
      // PostgreSQL treats `SET TRANSACTION` outside a block as a no-op, so the
      // read-only flag must only change for an open transaction.
      if self.txn.state == TransactionStatus::InTransaction {
        if contains_ci(rest, "READ ONLY") {
          self.txn.read_only = true;
        } else if contains_ci(rest, "READ WRITE") {
          self.txn.read_only = false;
        }
      }
      if contains_ci(rest, "ISOLATION LEVEL") {
        let isolation = isolation_of(rest)?;
        // `SET SESSION TRANSACTION ...` changes later transactions only.
        if is_session {
          self.txn.default_isolation = Some(isolation);
          self.output.out_tag = String::from("SET");
          return Ok(());
        }
        // Plain `SET TRANSACTION ISOLATION LEVEL` only affects the current
        // block; it must not become the default for every later transaction.
        if self.txn.state == TransactionStatus::InTransaction {
          let overlay_empty = match self.txn.shared.as_ref() {
            Some(rc) => rc
              .lock()
              .await
              .overlay()
              .is_none_or(|overlay| overlay.is_empty()),
            None => true,
          };
          if !overlay_empty {
            return Err(pg_error(
              "25001",
              "SET TRANSACTION ISOLATION LEVEL must be called before any query",
            ));
          }
          let active_pid = u32::try_from(self.advisory_session()).unwrap_or(0);
          if let Some(rc) = self.txn.shared.take() {
            rc.lock().await.rollback().await.map_err(store_diag)?;
            self.engine.release_active_txn(active_pid);
            self.gin_discard();
            self.clear_pending_routine();
          }
          let txn = self.begin_txn_with(budget, isolation).await?;
          self.engine.register_active_txn(active_pid, txn.start_ts());
          self.txn.shared = Some(Rc::new(Mutex::new(txn)));
        }
      }
      if contains_ci(rest, "SNAPSHOT") {
        if self.txn.state != TransactionStatus::InTransaction {
          return Err(pg_error(
            "25001",
            "SET TRANSACTION SNAPSHOT can only be used in a transaction block",
          ));
        }
        let snap_name = extract_snapshot_name(rest).ok_or_else(|| {
          PgDiag::new(
            SQLSTATE_SYNTAX_ERROR,
            "SET TRANSACTION SNAPSHOT requires a quoted snapshot identifier",
          )
        })?;
        let key = snapshot_key(
          self.identity.auth.tenant_id.get(),
          self.identity.auth.db_id.get(),
          &snap_name,
        );
        let raw = self
          .engine
          .catalog
          .kv
          .get_raw(&key, budget)
          .await
          .map_err(store_diag)?
          .ok_or_else(|| {
            PgDiag::new(
              SQLSTATE_INVALID_PARAMETER_VALUE,
              format!("invalid snapshot identifier \"{snap_name}\""),
            )
          })?;
        let record = SnapshotRecord::decode(&raw)
          .map_err(|err| pg_error(SQLSTATE_INVALID_PARAMETER_VALUE, err.to_string()))?;
        // `SnapshotRecord.ttl_ms` is stored in PD TSO physical milliseconds, so
        // the liveness check must read the same clock: the active TSO source is
        // the mock cluster in tests and PD in a real deployment.
        let now_ms = Tso::new(self.engine.store.tso.tso().await.map_err(store_diag)?).physical_ms();
        if record.db_id != self.identity.auth.db_id.get() || !record.is_live(now_ms) {
          return Err(pg_error(
            SQLSTATE_INVALID_PARAMETER_VALUE,
            format!("invalid snapshot identifier \"{snap_name}\""),
          ));
        }
        let isolation = if let Some(txn_rc) = self.txn.shared.take() {
          let mut guard = txn_rc.lock().await;
          if guard.overlay().is_some_and(|overlay| !overlay.is_empty()) {
            self.txn.shared = Some(Rc::clone(&txn_rc));
            return Err(pg_error(
              "25001",
              "SET TRANSACTION SNAPSHOT must be called before any query",
            ));
          }
          let iso = guard.isolation();
          if let Err(err) = guard.rollback().await {
            self.gin_discard();
            self.clear_pending_routine();
            return Err(store_diag(err));
          }
          self.gin_discard();
          self.clear_pending_routine();
          iso
        } else {
          IsolationLevel::ReadCommitted
        };
        let pinned = self
          .begin_txn_with_snapshot(budget, isolation, Some(record.snapshot_ts))
          .await?;
        self.engine.register_active_txn(
          u32::try_from(self.advisory_session()).unwrap_or(0),
          pinned.start_ts(),
        );
        self.txn.shared = Some(Rc::new(Mutex::new(pinned)));
      }
      self.output.out_tag = String::from("SET");
      return Ok(());
    }
    if rest
      .get(..9)
      .is_some_and(|head| head.eq_ignore_ascii_case("time zone"))
      && rest.as_bytes().get(9).is_some_and(u8::is_ascii_whitespace)
    {
      let tail = rest[9..].trim().trim_end_matches(';').trim();
      if tail.eq_ignore_ascii_case("local") || tail.eq_ignore_ascii_case("default") {
        if is_local {
          self.guc.undo_li.push(LocalGucUndo::Guc {
            key: String::from("timezone"),
            old: self.guc.map.get("timezone").cloned(),
          });
        }
        self.reset_guc("timezone");
      } else {
        self.apply_guc("timezone", util::unquote(tail), is_local)?;
      }
      self.output.out_tag = String::from("SET");
      return Ok(());
    }
    let (key, value) = split_assignment(rest)
      .or_else(|| split_to_assignment(rest))
      .ok_or_else(|| PgDiag::new(SQLSTATE_SYNTAX_ERROR, "SET requires name = value"))?;
    let value = util::unquote(value.trim());
    let key = key.trim();
    // A session-level `default_transaction_isolation` seeds every later
    // transaction, so it must also reach the transaction factory. `SET LOCAL`
    // must not change the session default.
    if !is_local && key.eq_ignore_ascii_case("default_transaction_isolation") {
      self.txn.default_isolation = Some(isolation_of(value)?);
    }
    self.apply_guc(key, value, is_local)?;
    self.output.out_tag = String::from("SET");
    Ok(())
  }

  /// Reapplies a GUC overlay captured before a session was dehydrated.
  ///
  /// Role and isolation need the session-level resolution path, not only the
  /// textual map, so a resumed backend keeps the privileges and transaction
  /// factory of the state it parked in.
  pub(super) async fn apply_restored_guc_delta(&mut self, delta: &GucDelta) -> PgResult<()> {
    for setting in &delta.setting_li {
      if setting.key.eq_ignore_ascii_case("role") {
        let name = Some(setting.val.as_str()).filter(|value| !value.eq_ignore_ascii_case("none"));
        self
          .switch_role(name, false, TimeoutBudget::empty())
          .await?;
        continue;
      }
      self
        .set_guc(setting.key.as_str(), setting.val.as_str())
        .await?;
      if setting
        .key
        .eq_ignore_ascii_case("default_transaction_isolation")
      {
        self.txn.default_isolation = Some(isolation_of(setting.val.as_str())?);
      }
    }
    Ok(())
  }

  pub(super) fn exec_reset(&mut self, sql: &str) -> PgResult<()> {
    let key = sql[5..].trim().to_ascii_lowercase();
    if key == "all" {
      self.env.session_timeout = TimeoutCfg::default();
      self.guc.defer_autoid = self.engine.runtime.on_conflict_defer_autoid;
      self.txn.default_isolation = None;
      // `session_authorization` is the login baseline that `session_user`
      // folds to, so `RESET ALL` must keep it instead of wiping it.
      let session_authorization = self.guc.map.get("session_authorization").cloned();
      self.guc.map.clear();
      if let Some(value) = session_authorization {
        self
          .guc
          .map
          .insert(String::from("session_authorization"), value);
      }
      // Session-wide reset discards every pending `SET LOCAL` undo entry and
      // returns the effective role to the login role.
      self.guc.undo_li.clear();
      self.guc.savepoint_li.clear();
      self.identity.auth = self.identity.login_auth.clone();
      self.identity.bypass_rls = self.identity.login_bypass_rls;
    } else if key == "role" {
      self.guc.map.remove("role");
      self.identity.auth = self.identity.login_auth.clone();
      self.identity.bypass_rls = self.identity.login_bypass_rls;
      self
        .guc
        .undo_li
        .retain(|item| !matches!(item, LocalGucUndo::Role(..)));
    } else {
      self.reset_guc_write(&key, false);
      if key == ON_CONFLICT_DEFER_AUTOID {
        self.guc.defer_autoid = self.engine.runtime.on_conflict_defer_autoid;
      }
      if key == "default_transaction_isolation" {
        self.txn.default_isolation = None;
      }
    }
    self.output.out_tag = String::from("RESET");
    Ok(())
  }

  pub(super) fn exec_show(&mut self, sql: &str) -> PgResult<()> {
    let raw_key = sql[4..].trim().to_ascii_lowercase();
    let key = if raw_key == "time zone" {
      String::from("timezone")
    } else {
      raw_key
    };
    let value = self
      .guc
      .map
      .get(&key)
      .cloned()
      .or_else(|| {
        self
          .engine
          .plugin
          .reg
          .borrow()
          .get_guc(&key)
          .map(str::to_owned)
      })
      .unwrap_or_else(|| self.default_guc(&key));
    self.set_single_text_column(&key, &value);
    self.output.out_tag = String::from("SHOW");
    Ok(())
  }

  pub(super) fn default_guc(&self, key: &str) -> String {
    if let Some(val) = self.engine.plugin.reg.borrow().get_guc(key) {
      return val.to_owned();
    }
    match key {
      GUC_STMT => u64_text(self.effective_timeout().statement_ms),
      GUC_TXN => u64_text(self.effective_timeout().transaction_ms),
      GUC_LOCK => u64_text(self.effective_timeout().lock_ms),
      GUC_IDLE_SESSION => u64_text(self.effective_timeout().idle_session_ms),
      GUC_IDLE_TXN => u64_text(self.effective_timeout().idle_in_txn_ms),
      ON_CONFLICT_DEFER_AUTOID => if self.guc.defer_autoid { "on" } else { "off" }.to_owned(),
      "server_version" => String::from(SERVER_VERSION),
      "server_version_num" => String::from(SERVER_VERSION_NUM),
      "server_encoding" => String::from(SERVER_ENCODING),
      "client_encoding" => String::from(CLIENT_ENCODING),
      "standard_conforming_strings" => String::from(STANDARD_CONFORMING_STRINGS),
      "integer_datetimes" => String::from(INTEGER_DATETIMES),
      "datestyle" => String::from(DATE_STYLE),
      "timezone" => String::from(TIME_ZONE),
      "search_path" => String::from("\"$user\", public"),
      "transaction_isolation" | "default_transaction_isolation" => String::from("read committed"),
      "transaction_read_only" | "default_transaction_read_only" => String::from("off"),
      "max_identifier_length" => String::from("63"),
      "session_replication_role" => String::from("origin"),
      "is_superuser" => if self.identity.auth.is_superuser {
        "on"
      } else {
        "off"
      }
      .into(),
      _ => String::new(),
    }
  }
}
