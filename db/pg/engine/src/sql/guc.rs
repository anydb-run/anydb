//! `SET` / `RESET` / `SHOW` and session GUC state.

use anydb_gen::quote_ident;
use anydb_pg_parser::{AstArena, Expr, Literal, Node, NodeList, UnaryOp, parse};
use anydb_spi_kv::KvStore;
use anydb_spi_tenant::TenantPlaneSpi;
use anydb_sql_dialect::PgDialect;
use anydb_trigger::ReplRole;

use super::{prelude::*, *};

impl<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static> EmbedSqlSession<B, P> {
  async fn check_snapshot_replacement(&self) -> PgResult<()> {
    if self.autocommit_txn_dirty() {
      return Err(pg_error(
        "25001",
        "cannot replace a transaction with pending changes",
      ));
    }
    if let Some(owner) = &self.txn.shared
      && !owner
        .lease()
        .map_err(store_error_diag)?
        .can_replace_snapshot()
    {
      return Err(pg_error(
        "25001",
        "SET TRANSACTION must precede the first query",
      ));
    }
    Ok(())
  }

  pub(super) async fn exec_set(&mut self, sql: &str, budget: TimeoutBudget) -> PgResult<()> {
    let parsed = parse(sql).map_err(|err| pg_error(SQLSTATE_SYNTAX_ERROR, err.to_string()))?;
    let Some(&stmt_id) = parsed.stmt_li.first() else {
      return Err(pg_error(SQLSTATE_SYNTAX_ERROR, "invalid SET statement"));
    };
    let Stmt::Set(set) = parsed.stmt(stmt_id) else {
      return Err(pg_error(SQLSTATE_SYNTAX_ERROR, "invalid SET statement"));
    };
    let is_local = set.local;
    let is_session = set.session;
    let name_li = mode_word_li(&parsed.arena, set.name);
    if name_li.len() == 1 && name_li[0].eq_ignore_ascii_case("authorization") {
      return Err(pg_error(
        SQLSTATE_FEATURE_NOT_SUPPORTED,
        "SET SESSION AUTHORIZATION is not supported",
      ));
    }
    // `SET LOCAL` outside an explicit transaction is a no-op in PostgreSQL.
    if is_local && self.txn.state != TransactionStatus::InTransaction {
      self.output.out_tag = String::from("SET");
      return Ok(());
    }
    if name_li.len() == 1 && name_li[0].eq_ignore_ascii_case("role") {
      let name = if set.is_default {
        None
      } else {
        set_value_li(&parsed.arena, set.value_li, sql)
          .into_iter()
          .next()
          .filter(|name| !name.is_empty() && !name.eq_ignore_ascii_case("none"))
      };
      self.switch_role(name.as_deref(), is_local, budget).await?;
      self.output.out_tag = String::from("SET");
      return Ok(());
    }
    // `SET [LOCAL] SCHEMA 'name'` is PostgreSQL's shorthand for replacing the
    // whole `search_path` with one schema. An empty string clears the path.
    if name_li.len() == 1 && name_li[0].eq_ignore_ascii_case("schema") {
      let value = if set.is_default {
        None
      } else {
        let Some(&first) = parsed.arena.list_slice(set.value_li).first() else {
          return Err(pg_error(
            SQLSTATE_SYNTAX_ERROR,
            "SET SCHEMA requires a string argument",
          ));
        };
        match parsed.arena.node(first) {
          Node::Expr(Expr::Literal {
            lit: Literal::String { value, .. },
            ..
          }) => Some(value.to_string()),
          Node::Ident(ident) if ident.quoted => Some(ident.as_str().to_owned()),
          _ => {
            return Err(pg_error(
              SQLSTATE_SYNTAX_ERROR,
              "SET SCHEMA requires a string argument",
            ));
          }
        }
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
      match value.as_deref() {
        None => {
          self.reset_guc("search_path");
        }
        Some("") => {
          self
            .guc
            .map
            .insert(String::from("search_path"), String::new());
        }
        Some(name) => {
          let rendered = if name == "$user" {
            String::from("\"$user\"")
          } else {
            quote_ident::<PgDialect>(name)
          };
          self.guc.map.insert(String::from("search_path"), rendered);
        }
      }
      self.output.out_tag = String::from("SET");
      return Ok(());
    }
    if name_li.len() == 1 && name_li[0].eq_ignore_ascii_case("search_path") {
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
      if set.is_default {
        self.reset_guc("search_path");
      } else {
        let joined = search_path_value_li(&parsed.arena, set.value_li, sql).join(", ");
        self.guc.map.insert(
          String::from("search_path"),
          util::canonical_search_path(&joined),
        );
      }
      self.output.out_tag = String::from("SET");
      return Ok(());
    }
    // `SET SESSION CHARACTERISTICS AS TRANSACTION ...` changes the defaults
    // applied to every later transaction, never the one already running.
    if name_li.len() == 2
      && name_li[0].eq_ignore_ascii_case("session")
      && name_li[1].eq_ignore_ascii_case("characteristics")
    {
      let word_li = mode_word_li(&parsed.arena, set.value_li);
      if self.txn.force_read_only
        && word_li
          .windows(2)
          .any(|win| win[0].eq_ignore_ascii_case("read") && win[1].eq_ignore_ascii_case("write"))
      {
        return Err(pg_error(
          anydb_pg_err::SQLSTATE_READ_ONLY_SQL_TRANSACTION,
          "cannot set transaction READ WRITE in a forced read-only session",
        ));
      }
      if word_li
        .windows(2)
        .any(|win| win[0].eq_ignore_ascii_case("isolation") && win[1].eq_ignore_ascii_case("level"))
      {
        self.txn.default_isolation = Some(isolation_of_nodes(&parsed.arena, set.value_li)?);
      }
      self.output.out_tag = String::from("SET");
      return Ok(());
    }
    if name_li.len() == 1 && name_li[0].eq_ignore_ascii_case("transaction") {
      let word_li = mode_word_li(&parsed.arena, set.value_li);
      if self.txn.force_read_only
        && word_li
          .windows(2)
          .any(|win| win[0].eq_ignore_ascii_case("read") && win[1].eq_ignore_ascii_case("write"))
      {
        return Err(pg_error(
          anydb_pg_err::SQLSTATE_READ_ONLY_SQL_TRANSACTION,
          "cannot set transaction READ WRITE in a forced read-only session",
        ));
      }
      // PostgreSQL treats `SET TRANSACTION` outside a block as a no-op, so the
      // read-only flag must only change for an open transaction.
      if self.txn.state == TransactionStatus::InTransaction {
        if word_li
          .windows(2)
          .any(|win| win[0].eq_ignore_ascii_case("read") && win[1].eq_ignore_ascii_case("only"))
        {
          self.txn.read_only = true;
        } else if word_li
          .windows(2)
          .any(|win| win[0].eq_ignore_ascii_case("read") && win[1].eq_ignore_ascii_case("write"))
        {
          self.txn.read_only = false;
        }
      }
      if word_li
        .windows(2)
        .any(|win| win[0].eq_ignore_ascii_case("isolation") && win[1].eq_ignore_ascii_case("level"))
      {
        let isolation = isolation_of_nodes(&parsed.arena, set.value_li)?;
        // `SET SESSION TRANSACTION ...` changes later transactions only.
        if is_session {
          self.txn.default_isolation = Some(isolation);
          self.output.out_tag = String::from("SET");
          return Ok(());
        }
        // Plain `SET TRANSACTION ISOLATION LEVEL` only affects the current
        // block; it must not become the default for every later transaction.
        if self.txn.state == TransactionStatus::InTransaction {
          self.check_snapshot_replacement().await?;
          let active_pid = u32::try_from(self.advisory_session()).unwrap_or(0);
          if let Some(owner) = self.txn.shared.take() {
            owner.rollback().await.map_err(store_diag)?;
            self.engine.release_active_txn(active_pid);
            self.gin_discard();
            self.clear_pending_routine();
            AfterTriggerState::clear_all(&self.txn.after_trigger).await;
          }
          let txn = self.begin_txn_with(budget, isolation).await?;
          self.engine.register_active_txn(active_pid, txn.start_ts());
          self.txn.shared = Some(SqlTxnOwner::new(txn));
        }
      }
      if let Some(snap_pos) = word_li
        .iter()
        .position(|word| word.eq_ignore_ascii_case("snapshot"))
      {
        if self.txn.state != TransactionStatus::InTransaction {
          return Err(pg_error(
            "25001",
            "SET TRANSACTION SNAPSHOT can only be used in a transaction block",
          ));
        }
        let snap_name = parsed
          .arena
          .list_slice(set.value_li)
          .get(snap_pos + 1)
          .and_then(|&id| match parsed.arena.node(id) {
            Node::Expr(Expr::Literal {
              lit: Literal::String { value, .. },
              ..
            }) => Some(value.to_string()),
            _ => None,
          })
          .ok_or_else(|| {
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
        // `SnapshotRecord.ttl_ms` is stored in TSO physical milliseconds, so
        // the liveness check must read the same clock from the active TSO source.
        let now_ms = Tso::new(self.engine.store.tso.tso().await.map_err(store_diag)?).physical_ms();
        if record.db_id != self.identity.auth.db_id.get() || !record.is_live(now_ms) {
          return Err(pg_error(
            SQLSTATE_INVALID_PARAMETER_VALUE,
            format!("invalid snapshot identifier \"{snap_name}\""),
          ));
        }
        self.check_snapshot_replacement().await?;
        let isolation = if let Some(txn_owner) = self.txn.shared.take() {
          let iso = match txn_owner.lease() {
            Ok(guard) => guard.isolation(),
            Err(err) => {
              self.gin_discard();
              self.clear_pending_routine();
              AfterTriggerState::clear_all(&self.txn.after_trigger).await;
              return Err(store_diag(err));
            }
          };
          if let Err(err) = txn_owner.rollback().await {
            self.gin_discard();
            self.clear_pending_routine();
            AfterTriggerState::clear_all(&self.txn.after_trigger).await;
            return Err(store_diag(err));
          }
          self.gin_discard();
          self.clear_pending_routine();
          AfterTriggerState::clear_all(&self.txn.after_trigger).await;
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
        self.txn.shared = Some(SqlTxnOwner::new(pinned));
      }
      self.output.out_tag = String::from("SET");
      return Ok(());
    }
    if name_li.len() == 2
      && name_li[0].eq_ignore_ascii_case("time")
      && name_li[1].eq_ignore_ascii_case("zone")
    {
      let val_li = set_value_li(&parsed.arena, set.value_li, sql);
      let is_local_tz = val_li.len() == 1 && val_li[0].eq_ignore_ascii_case("local");
      if set.is_default || is_local_tz {
        if is_local {
          self.guc.undo_li.push(LocalGucUndo::Guc {
            key: String::from("timezone"),
            old: self.guc.map.get("timezone").cloned(),
          });
        }
        self.reset_guc("timezone");
      } else {
        let value = val_li.join(", ");
        self.apply_guc("timezone", &value, is_local)?;
      }
      self.output.out_tag = String::from("SET");
      return Ok(());
    }
    let key = name_li.join(".");
    if key.is_empty() {
      return Err(pg_error(SQLSTATE_SYNTAX_ERROR, "SET requires name = value"));
    }
    if key.eq_ignore_ascii_case("session_replication_role") {
      if !self.identity.auth.is_superuser {
        return Err(pg_error(
          SQLSTATE_INSUFFICIENT_PRIVILEGE,
          "permission denied to set parameter \"session_replication_role\"",
        ));
      }
      if set.is_default {
        self.reset_guc_write("session_replication_role", is_local);
      } else {
        let raw = set_value_li(&parsed.arena, set.value_li, sql).join(",");
        let role = ReplRole::parse(raw.trim()).ok_or_else(|| {
          pg_error(
            SQLSTATE_INVALID_PARAMETER_VALUE,
            format!("invalid value for parameter \"session_replication_role\": \"{raw}\""),
          )
        })?;
        self.apply_guc("session_replication_role", role.name(), is_local)?;
      }
      self.output.out_tag = String::from("SET");
      return Ok(());
    }
    if set.is_default {
      self.check_guc_write(&key, None)?;
      self.reset_guc_write(&key, is_local);
      if !is_local && key.eq_ignore_ascii_case("default_transaction_isolation") {
        self.txn.default_isolation = None;
      }
      if key.eq_ignore_ascii_case(ON_CONFLICT_DEFER_AUTOID) {
        self.guc.defer_autoid = self.engine.runtime.on_conflict_defer_autoid;
      }
      self.output.out_tag = String::from("SET");
      return Ok(());
    }
    let value = set_value_li(&parsed.arena, set.value_li, sql).join(", ");
    // A session-level `default_transaction_isolation` seeds every later
    // transaction, so it must also reach the transaction factory. `SET LOCAL`
    // must not change the session default.
    if !is_local && key.eq_ignore_ascii_case("default_transaction_isolation") {
      self.txn.default_isolation = Some(isolation_of_text(&value)?);
    }
    self.apply_guc(&key, &value, is_local)?;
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
        self.txn.default_isolation = Some(isolation_of_text(setting.val.as_str())?);
      }
    }
    Ok(())
  }

  /// Restore connection defaults for both RESET ALL and DISCARD ALL.
  pub(super) fn reset_all_guc(&mut self) {
    self.env.session_timeout = TimeoutCfg::default();
    self.guc.defer_autoid = self.engine.runtime.on_conflict_defer_autoid;
    self.txn.default_isolation = None;
    self.guc.map.clone_from(&self.guc.baseline);
    self.guc.undo_li.clear();
    self.guc.savepoint_li.clear();
    // Revert even a startup SET ROLE to the authenticated login.
    self.guc.map.remove("role");
    self.identity.auth = self.identity.login_auth.clone();
    self.identity.bypass_rls = self.identity.login_bypass_rls;
    if self.txn.force_read_only {
      self.guc.map.insert(
        String::from("default_transaction_read_only"),
        String::from("on"),
      );
    }
  }

  pub(super) fn exec_reset(&mut self, sql: &str) -> PgResult<()> {
    let parsed = parse(sql).map_err(|err| pg_error(SQLSTATE_SYNTAX_ERROR, err.to_string()))?;
    let Some(&stmt_id) = parsed.stmt_li.first() else {
      return Err(pg_error(SQLSTATE_SYNTAX_ERROR, "invalid RESET statement"));
    };
    let Stmt::Reset(reset) = parsed.stmt(stmt_id) else {
      return Err(pg_error(SQLSTATE_SYNTAX_ERROR, "invalid RESET statement"));
    };
    let key = guc_name_key(&parsed.arena, reset.name);
    if key == "all" {
      self.reset_all_guc();
    } else if key == "role" {
      self.guc.map.remove("role");
      self.identity.auth = self.identity.login_auth.clone();
      self.identity.bypass_rls = self.identity.login_bypass_rls;
      self
        .guc
        .undo_li
        .retain(|item| !matches!(item, LocalGucUndo::Role(..)));
    } else {
      self.check_guc_write(&key, None)?;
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
    let parsed = parse(sql).map_err(|err| pg_error(SQLSTATE_SYNTAX_ERROR, err.to_string()))?;
    let Some(&stmt_id) = parsed.stmt_li.first() else {
      return Err(pg_error(SQLSTATE_SYNTAX_ERROR, "invalid SHOW statement"));
    };
    let Stmt::Show(show) = parsed.stmt(stmt_id) else {
      return Err(pg_error(SQLSTATE_SYNTAX_ERROR, "invalid SHOW statement"));
    };
    let key = guc_name_key(&parsed.arena, show.name);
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
    self.set_single_text_column(&key, &value)?;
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
      "transaction_read_only" | "default_transaction_read_only" => {
        if self.txn.force_read_only {
          String::from("on")
        } else {
          String::from("off")
        }
      }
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

/// Normalizes a `SHOW` or `RESET` parameter name node list to its GUC key.
fn guc_name_key(arena: &AstArena<'_>, list: NodeList) -> String {
  let word_li = mode_word_li(arena, list);
  if word_li.len() == 2
    && word_li[0].eq_ignore_ascii_case("time")
    && word_li[1].eq_ignore_ascii_case("zone")
  {
    return String::from("timezone");
  }
  word_li.join(".").to_ascii_lowercase()
}

/// ALTER ROLE uses the ordinary SET parser, including quoted schema identifiers.
pub(super) fn parse_search_path_setting(sql: &str) -> PgResult<Option<String>> {
  let parsed = parse(sql).map_err(|err| pg_error(SQLSTATE_SYNTAX_ERROR, err.to_string()))?;
  let Some(&id) = parsed.stmt_li.first() else {
    return Err(pg_error(
      SQLSTATE_SYNTAX_ERROR,
      "missing search_path setting",
    ));
  };
  let Stmt::Set(set) = parsed.stmt(id) else {
    return Err(pg_error(
      SQLSTATE_SYNTAX_ERROR,
      "invalid search_path setting",
    ));
  };
  Ok((!set.is_default).then(|| {
    let joined = search_path_value_li(&parsed.arena, set.value_li, sql).join(", ");
    util::canonical_search_path(&joined)
  }))
}

/// Renders `SET search_path` value AST nodes, keeping quotes on quoted identifiers.
fn search_path_value_li(arena: &AstArena<'_>, list: NodeList, src: &str) -> Vec<String> {
  arena
    .list_slice(list)
    .iter()
    .map(|&id| match arena.node(id) {
      Node::Ident(ident) => {
        if ident.quoted {
          quote_ident::<PgDialect>(ident.as_str())
        } else {
          ident.as_str().to_owned()
        }
      }
      Node::Expr(expr) => render_set_expr(arena, expr, src),
      node => node.span().slice(src).trim().to_owned(),
    })
    .collect()
}

/// Renders `SET` value AST nodes into decoded strings.
fn set_value_li(arena: &AstArena<'_>, list: NodeList, src: &str) -> Vec<String> {
  arena
    .list_slice(list)
    .iter()
    .map(|&id| match arena.node(id) {
      Node::Ident(ident) => ident.as_str().to_owned(),
      Node::Expr(expr) => render_set_expr(arena, expr, src),
      node => node.span().slice(src).trim().to_owned(),
    })
    .collect()
}

/// Renders a single `SET` value expression AST node.
fn render_set_expr(arena: &AstArena<'_>, expr: &Expr<'_>, src: &str) -> String {
  match expr {
    Expr::Literal {
      lit: Literal::String { value, .. },
      ..
    } => value.to_string(),
    Expr::Literal {
      lit: Literal::Number { text, .. },
      ..
    } => (*text).to_owned(),
    Expr::Literal {
      lit: Literal::Bool(val),
      ..
    } => String::from(if *val { "true" } else { "false" }),
    Expr::Literal {
      lit: Literal::Null, ..
    } => String::from("null"),
    Expr::Unary {
      op: UnaryOp::Plus,
      expr,
      ..
    } => render_set_expr(arena, arena.expr(*expr), src),
    Expr::Unary {
      op: UnaryOp::Minus,
      expr,
      ..
    } => format!("-{}", render_set_expr(arena, arena.expr(*expr), src)),
    other => other.span().slice(src).trim().to_owned(),
  }
}
