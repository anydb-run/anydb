//! RESP command dispatch over one authenticated or pending Valkey session.
//!
//! The connection and introspection commands (`SELECT`, `PING`, `ACL`,
//! `CLIENT`, `COMMAND`, `INFO`) are served here, while `HELLO` and `AUTH` live
//! in [`crate::command_auth`]. Every data command passes through the compiled
//! [`AclPolicy`] first, so a database, command, key or channel denial yields
//! `-NOPERM` before the storage wave sees it.
//!
//! This layer also owns the transaction gate: `MULTI` queues commands,
//! `EXEC` replays them, and a subscribed RESP2 session is restricted to the
//! pub/sub and connection commands the dialect allows.

use core::result::Result as CoreResult;
use std::time::Instant;

use anydb_base::{DatabaseId, Error as BaseError, GuardedError, TimeoutBudget, guarded, now_ms};
use anydb_kv::KvClient;
use anydb_valkey_proto::{
  CmdArg, CmdArgList, CoreCmd, Error as ProtoError, RespVersion, SelectDb, command_spec_sub,
  put_bulk, put_err_msg, put_noauth, put_ok, put_pong, put_push_len, put_reply_frame,
};
use anydb_valkey_store::Error as StoreError;
use hio::RemoteWake;
use hio_buf::LocalBufMut;
use hio_sync::AbortToken;
use hipstr::LocalHipStr;

use crate::{
  acl::{AclCatFlags, Deny, DenyReason, command_category_li, command_has_sub},
  command_acl::{Access, access, put_deny_reply, put_parse_error},
  command_list::is_blocking_cmd,
  command_store::{
    CMD_CONFLICT_RETRY, conflict_backoff, conflict_retryable, exec_data_cmd, is_read_only_cmd,
  },
  error::{Error, Result},
  pubsub_command::{is_allowed_in_subscribed_mode, is_pubsub_command, put_subscribed_error},
  reply::ReplySink,
  server::ValkeyServer,
  session::ValkeySession,
  store_ctx::StoreCtx,
};

/// Bounded retries of one write after a database rotation raced its fence.
pub(crate) const DB_EPOCH_RETRY: u32 = 4;
/// Server version reported by `HELLO` and `INFO`.
pub(crate) const SERVER_VERSION: &str = "9.2.1";

/// How the active session loop continues after one command.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SessionControl {
  /// Keep the connection open.
  Continue,
  /// Close the connection after the reply is written.
  Close,
  /// Hand the connection to the outbound replication stream loop.
  Replica,
}

/// One parsed command handed to the shared dispatch path.
pub(crate) struct Parsed<'a> {
  /// Command name.
  pub(crate) name: &'a [u8],
  /// Core command parse result.
  pub(crate) core: CoreResult<CoreCmd<'a>, ProtoError>,
  /// Argument list.
  pub(crate) list: &'a CmdArgList<'a>,
}

impl<B: KvClient + 'static, W: RemoteWake> ValkeyServer<B, W> {
  /// Evaluates the unified ACL check of one invocation.
  ///
  /// Returns `true` after writing the denial, so the caller stops before any
  /// handler or queue mutation. The check is skipped for an unauthenticated
  /// session and for the two login commands.
  fn check_invocation(
    &self,
    session: &ValkeySession,
    name: &[u8],
    list: &CmdArgList<'_>,
    out: &mut LocalBufMut,
  ) -> Result<bool> {
    if session.identity.is_none()
      || name.eq_ignore_ascii_case(b"AUTH")
      || name.eq_ignore_ascii_case(b"HELLO")
    {
      return Ok(false);
    }
    let sub = sub_of(name, list);
    // A command queued behind an earlier `SELECT` is evaluated against the
    // database the transaction has reached, not the one still selected on the
    // wire. `EXEC` replay clears `in_multi`, so it uses the replayed database.
    let db_id = if session.in_multi {
      session.transaction_db_id.unwrap_or(session.db_id)
    } else {
      session.db_id
    };
    let Some(deny) = session.policy.check(name, sub, list.arg_li(), db_id.get()) else {
      return Ok(false);
    };
    let object = deny_object(name, sub, deny, list.arg_li());
    self.acl_log_record(session, deny.reason, object);
    put_deny_reply(out, name, deny.reason)?;
    Ok(true)
  }

  /// Serves one decoded command argument list.
  ///
  /// # Errors
  ///
  /// Returns a fatal transport or reply-encoding failure; every command-level
  /// rejection is written as a RESP error and keeps the connection open.
  pub async fn execute(
    &self,
    session: &mut ValkeySession,
    arg_li: &[Vec<u8>],
    out: &mut LocalBufMut,
    abort: &AbortToken,
  ) -> Result<SessionControl> {
    let cmd_arg_li: Vec<CmdArg<'_>> = arg_li
      .iter()
      .map(|raw| CmdArg::Borrowed(raw.as_slice()))
      .collect();
    let list = CmdArgList::from_arg_li(cmd_arg_li);
    let tenant_id = session.tenant_id();
    session
      .pubsub
      .attach(&self.pubsub, session.client_id, tenant_id);
    session.subscribed = session.pubsub.has_any();
    session.txn.attach_store(&self.watch);
    self.pump_mesh();
    let version = session.version;
    session.pubsub.drain(version, out)?;
    let Some(name) = list.name() else {
      return Ok(SessionControl::Continue);
    };
    session.last_cmd_ms = now_ms();
    session.current_cmd = current_command(name, &list);
    if !session.in_multi {
      self.monitor_feed(session, list.arg_li());
    }
    if name.eq_ignore_ascii_case(b"QUIT") {
      put_ok(out)?;
      return Ok(SessionControl::Close);
    }
    let core = list.parse_core();
    if access(session, name, core.as_ref().ok()) == Access::NoAuth {
      put_noauth(out)?;
      return Ok(SessionControl::Continue);
    }
    if self.check_invocation(session, name, &list, out)? {
      if session.in_multi {
        session.txn.dirty = true;
      }
      return Ok(SessionControl::Continue);
    }
    if version == RespVersion::Resp2 && session.subscribed && !is_allowed_in_subscribed_mode(name) {
      put_subscribed_error(out, name)?;
      return Ok(SessionControl::Continue);
    }
    if session.in_multi {
      let parsed = Parsed {
        name,
        core,
        list: &list,
      };
      let control = self
        .execute_in_multi(session, parsed, arg_li, out, abort)
        .await?;
      // A queued `PUBLISH` replayed by `EXEC` can feed this very session when
      // it is subscribed in RESP3, so the push frames flush before the reply.
      let version = session.version;
      session.pubsub.drain(version, out)?;
      return Ok(control);
    }
    if name.eq_ignore_ascii_case(b"MULTI") {
      if list.len() != 1 {
        put_arity_error(out, name)?;
        return Ok(SessionControl::Continue);
      }
      session.in_multi = true;
      session.txn.dirty = false;
      session.transaction_start_db_id = Some(session.db_id);
      session.transaction_db_id = Some(session.db_id);
      put_ok(out)?;
      return Ok(SessionControl::Continue);
    }
    if name.eq_ignore_ascii_case(b"EXEC") {
      if list.len() != 1 {
        put_arity_error(out, name)?;
      } else {
        put_err_msg(out, b"EXEC without MULTI")?;
      }
      return Ok(SessionControl::Continue);
    }
    if name.eq_ignore_ascii_case(b"DISCARD") {
      if list.len() != 1 {
        put_arity_error(out, name)?;
      } else {
        put_err_msg(out, b"DISCARD without MULTI")?;
      }
      return Ok(SessionControl::Continue);
    }
    if name.eq_ignore_ascii_case(b"WATCH") {
      return self.cmd_watch(session, &list, out).await;
    }
    if name.eq_ignore_ascii_case(b"UNWATCH") {
      if list.len() != 1 {
        put_arity_error(out, name)?;
        return Ok(SessionControl::Continue);
      }
      session.txn.release_watch();
      put_ok(out)?;
      return Ok(SessionControl::Continue);
    }
    if name.eq_ignore_ascii_case(b"RESET") {
      if list.len() != 1 {
        put_arity_error(out, name)?;
        return Ok(SessionControl::Continue);
      }
      return self.cmd_reset(session, out);
    }
    let parsed = Parsed {
      name,
      core,
      list: &list,
    };
    let control = self
      .dispatch_command(session, parsed, arg_li, out, abort)
      .await?;
    let category_li = command_category_li(name, None);
    let read_op = u64::from(category_li.contains(AclCatFlags::READ));
    let write_op = u64::from(
      category_li.contains(AclCatFlags::WRITE) || category_li.contains(AclCatFlags::DANGEROUS),
    );
    // CPU time is measured once by the driver around the whole command.
    session.add_usage(0, read_op, write_op, 0);
    let version = session.version;
    session.pubsub.drain(version, out)?;
    if let Some(monitor) = &session.monitor {
      monitor.drain(out)?;
    }
    Ok(control)
  }

  /// Handles one command received while `MULTI` is open.
  async fn execute_in_multi(
    &self,
    session: &mut ValkeySession,
    parsed: Parsed<'_>,
    arg_li: &[Vec<u8>],
    out: &mut LocalBufMut,
    abort: &AbortToken,
  ) -> Result<SessionControl> {
    let name = parsed.name;
    if name.eq_ignore_ascii_case(b"QUIT") {
      // `QUIT` closes at once even when a transaction is open, so it never
      // reaches the queue and never replays as an unknown command.
      put_ok(out)?;
      return Ok(SessionControl::Close);
    }
    if name.eq_ignore_ascii_case(b"EXEC") {
      if parsed.list.len() != 1 {
        put_arity_error(out, name)?;
        return Ok(SessionControl::Continue);
      }
      return self.cmd_exec(session, out, abort).await;
    }
    if name.eq_ignore_ascii_case(b"DISCARD") {
      if parsed.list.len() != 1 {
        put_arity_error(out, name)?;
        return Ok(SessionControl::Continue);
      }
      return self.cmd_discard(session, out);
    }
    if name.eq_ignore_ascii_case(b"MULTI") {
      put_err_msg(out, b"MULTI calls can not be nested")?;
      return Ok(SessionControl::Continue);
    }
    if name.eq_ignore_ascii_case(b"WATCH") {
      put_err_msg(out, b"WATCH inside MULTI is not allowed")?;
      return Ok(SessionControl::Continue);
    }
    if name.eq_ignore_ascii_case(b"RESET") {
      if parsed.list.len() != 1 {
        session.txn.dirty = true;
        put_arity_error(out, name)?;
        return Ok(SessionControl::Continue);
      }
      return self.cmd_reset(session, out);
    }
    self.cmd_queue(session, parsed, arg_li, out)
  }

  /// Serves one command that passed the authentication, dialect and
  /// transaction gates.
  pub(crate) async fn dispatch_command(
    &self,
    session: &mut ValkeySession,
    parsed: Parsed<'_>,
    raw_li: &[Vec<u8>],
    out: &mut LocalBufMut,
    abort: &AbortToken,
  ) -> Result<SessionControl> {
    let Parsed { name, core, list } = parsed;
    if name.eq_ignore_ascii_case(b"SLOWLOG") {
      return self.cmd_slowlog(list.rest(), out);
    }
    if name.eq_ignore_ascii_case(b"MONITOR") {
      if list.len() != 1 {
        put_arity_error(out, name)?;
        return Ok(SessionControl::Continue);
      }
      return self.cmd_monitor(session, out);
    }
    if name.eq_ignore_ascii_case(b"REPLCONF")
      || name.eq_ignore_ascii_case(b"PSYNC")
      || name.eq_ignore_ascii_case(b"SYNC")
    {
      return self.cmd_repl_outbound(session, name, list, out).await;
    }
    // Record every key this invocation names before the store sees it, so
    // `OBJECT IDLETIME` observes the access clock of the current core.
    self.touch_command_keys(session, name, list);
    if is_pubsub_command(name) {
      return self.cmd_pubsub(session, name, list, out).await;
    }
    if name.eq_ignore_ascii_case(b"UNWATCH") {
      session.txn.release_watch();
      put_ok(out)?;
      return Ok(SessionControl::Continue);
    }
    if name.eq_ignore_ascii_case(b"REPLICAOF") || name.eq_ignore_ascii_case(b"SLAVEOF") {
      return self.cmd_replicaof(session, list, out).await;
    }
    if name.eq_ignore_ascii_case(b"ROLE") {
      if list.len() != 1 {
        put_arity_error(out, name)?;
        return Ok(SessionControl::Continue);
      }
      return self.cmd_role(session, out);
    }
    if name.eq_ignore_ascii_case(b"ECHO") {
      match list.rest() {
        [msg] => put_bulk(out, Some(msg.as_bytes()))?,
        _ => put_arity_error(out, name)?,
      }
      return Ok(SessionControl::Continue);
    }
    let control = match core {
      Ok(CoreCmd::Hello(arg)) => Box::pin(self.cmd_hello(session, arg, out, abort)).await?,
      Ok(CoreCmd::Ping(arg)) => {
        if session.subscribed && session.version == RespVersion::Resp2 {
          // The RESP2 subscribed dialect carries PING as a two-element array;
          // RESP3 keeps the regular reply and uses push frames only for
          // messages, so it must never turn PING into an out-of-band push.
          put_push_len(out, session.version, 2)?;
          put_bulk(out, Some(b"pong"))?;
          put_bulk(out, Some(arg.msg.unwrap_or(&[])))?;
        } else {
          match arg.msg {
            Some(msg) => put_bulk(out, Some(msg))?,
            None => put_pong(out)?,
          }
        }
        SessionControl::Continue
      }
      Ok(CoreCmd::Auth(arg)) => Box::pin(self.cmd_auth(session, arg, out, abort)).await?,
      Ok(CoreCmd::Select(arg)) => {
        // The wire parser keeps the whole sparse `u64` range so the largest
        // identifier is selectable, while a negative index is reported as an
        // out-of-range database instead of a syntax error.
        let SelectDb::Index(db) = arg.db else {
          put_err_msg(out, b"DB index is out of range")?;
          return Ok(SessionControl::Continue);
        };
        if !self.backend.db_in_range(db) {
          put_err_msg(out, b"DB index is out of range")?;
          return Ok(SessionControl::Continue);
        }
        // The unified ACL check above already evaluated the target database of
        // this `SELECT` through its `DbIdArgs::Position` row.
        // A `SELECT` inside `MULTI` is replayed by `EXEC`, so it must not clear
        // the queue or the `WATCH` set of the session. It only switches the
        // selected database and primes the physical map; the transaction
        // snapshot of a watched key keeps its `(tenant, db, key)` scope.
        // The reserved system tenant owns no data keyspace, so a pre-login
        // `SELECT` only records the wire state.
        if session.tenant_id().get() != 0 {
          self
            .backend
            .ensure_db(session.tenant_id(), DatabaseId::new(db), false)
            .await?;
        }
        session.select(db);
        put_ok(out)?;
        SessionControl::Continue
      }
      Ok(CoreCmd::Acl(arg)) => Box::pin(self.cmd_acl(session, arg, out)).await?,
      Ok(CoreCmd::Client(arg)) => Box::pin(self.cmd_client(session, arg, out)).await?,
      Ok(CoreCmd::Command(arg)) => self.cmd_command(session, arg, out)?,
      Ok(CoreCmd::Info(arg)) => self.cmd_info(session, arg, out).await?,
      Ok(CoreCmd::Other) => {
        let other = Parsed {
          name,
          core: Ok(CoreCmd::Other),
          list,
        };
        Box::pin(self.cmd_other(session, other, raw_li, out, abort)).await?
      }
      Err(err) => {
        if name.eq_ignore_ascii_case(b"SELECT") {
          put_select_parse_error(out, &err)?;
        } else {
          put_parse_error(out, name, &err)?;
        }
        SessionControl::Continue
      }
    };
    Ok(control)
  }

  /// Replays one queued command without re-entering the transaction gate.
  ///
  /// # Errors
  ///
  /// Returns a fatal transport or reply-encoding failure.
  pub(crate) async fn dispatch_owned(
    &self,
    session: &mut ValkeySession,
    owned: &[Vec<u8>],
    out: &mut LocalBufMut,
    abort: &AbortToken,
  ) -> Result<SessionControl> {
    let cmd_arg_li: Vec<CmdArg<'_>> = owned
      .iter()
      .map(|raw| CmdArg::Borrowed(raw.as_slice()))
      .collect();
    let list = CmdArgList::from_arg_li(cmd_arg_li);
    let Some(name) = list.name() else {
      return Ok(SessionControl::Continue);
    };
    session.last_cmd_ms = now_ms();
    session.current_cmd = current_command(name, &list);
    self.monitor_feed(session, list.arg_li());
    if name.eq_ignore_ascii_case(b"QUIT") {
      put_ok(out)?;
      return Ok(SessionControl::Close);
    }
    let core = list.parse_core();
    if access(session, name, core.as_ref().ok()) == Access::NoAuth {
      put_noauth(out)?;
      return Ok(SessionControl::Continue);
    }
    // A replayed command passed the unified check when it was queued, but the
    // transaction may have moved to another database and a peer may have
    // changed the ACL since, so replay re-evaluates every dimension.
    if self.check_invocation(session, name, &list, out)? {
      return Ok(SessionControl::Continue);
    }
    let parsed = Parsed {
      name,
      core,
      list: &list,
    };
    self
      .dispatch_command(session, parsed, owned, out, abort)
      .await
  }

  /// Serves every command outside the core connection and introspection set.
  async fn cmd_other(
    &self,
    session: &mut ValkeySession,
    parsed: Parsed<'_>,
    raw_li: &[Vec<u8>],
    out: &mut LocalBufMut,
    abort: &AbortToken,
  ) -> Result<SessionControl> {
    let Parsed { name, .. } = parsed;
    // The unified ACL check of `dispatch_command` already evaluated the database,
    // command, key and channel dimensions of this invocation.
    let backend = &self.backend;
    // Borrow the decoded request arguments instead of copying them.
    let arg_li = raw_li.get(1..).unwrap_or(&[]);
    // One write predicate covers every family, including `JSON.*` and `FT.*`
    // commands whose category table does not mark them as writes. A write
    // records the identity map row of a non-zero database so `FLUSHALL` can
    // discover it without scanning the user keyspace; a read leaves an empty
    // database at zero cost.
    let is_write = !is_read_only_cmd(name, arg_li);
    // The reserved system tenant owns no data keyspace; a pre-login command is
    // rejected by the store with `ZeroTenant` exactly like before.
    if session.tenant_id().get() != 0 {
      backend
        .ensure_db(session.tenant_id(), session.db_id, is_write)
        .await?;
    }
    if let Some(reply) = Box::pin(self.exec_lua_cmd(session, name, arg_li, abort)).await {
      put_reply_frame(out, &reply.as_frame(), session.version)?;
      return Ok(SessionControl::Continue);
    }
    let budget = session.statement_budget(Instant::now());
    // A blocking command owns its explicit timeout, so the statement budget
    // must not cancel it early; only the kill token can interrupt the wait.
    let run_budget = if is_blocking_cmd(name, arg_li) {
      TimeoutBudget::empty()
    } else {
      budget
    };
    let ctx = StoreCtx::new(
      backend,
      session.tenant_id(),
      session.db_id,
      &session.policy,
      &self.watch,
    );
    let mut epoch_attempt = 0_u32;
    let mut conflict_attempt = 0_u32;
    let handled = loop {
      let mut sink = ReplySink::wire(out, session.version);
      let mark = sink.mark();
      let result = guarded(
        exec_data_cmd(&ctx, name, arg_li, &mut sink, run_budget, abort),
        run_budget,
        abort,
      )
      .await;
      match result {
        Ok(handled) => {
          drop(sink);
          break handled;
        }
        Err(GuardedError::Inner(Error::Store(StoreError::DbEpochMismatch)))
          if epoch_attempt < DB_EPOCH_RETRY =>
        {
          // A rotation won the race after this command resolved its map row.
          // The rejected write is all-or-nothing, so the reply is rolled back
          // and the whole command re-runs against the refreshed binding.
          sink.rollback(mark);
          drop(sink);
          ctx.take_logical();
          // Refresh the source binding and any explicit destination database
          // so a cross-database command never retries against a stale target.
          ctx.refresh_epoch(is_write).await?;
          epoch_attempt = epoch_attempt.saturating_add(1);
        }
        Err(GuardedError::Inner(Error::Base(BaseError::Timeout(_)))) => {
          sink.rollback(mark);
          sink.error_body(b"ERR statement timeout")?;
          drop(sink);
          break true;
        }
        Err(GuardedError::Inner(err))
          if conflict_retryable(&err) && conflict_attempt < CMD_CONFLICT_RETRY =>
        {
          // Nothing was committed, so the reply already staged is discarded
          // and the whole command runs again with a fresh store snapshot.
          sink.rollback(mark);
          drop(sink);
          ctx.take_logical();
          conflict_attempt = conflict_attempt.saturating_add(1);
          conflict_backoff(conflict_attempt).await;
        }
        Err(GuardedError::Inner(err)) => return Err(err),
        Err(GuardedError::Aborted) => return Err(Error::Base(BaseError::Canceled)),
        Err(GuardedError::Expired(_)) => {
          sink.rollback(mark);
          sink.error_body(b"ERR statement timeout")?;
          drop(sink);
          break true;
        }
      }
    };
    session.add_logical_byte(ctx.take_logical());
    if !handled {
      put_err_msg(out, b"unknown command")?;
    }
    Ok(SessionControl::Continue)
  }
}

/// Lowercase command text shown by `CLIENT INFO`, including its subcommand.
fn current_command(name: &[u8], list: &CmdArgList<'_>) -> Option<LocalHipStr<'static>> {
  let mut text = String::from_utf8_lossy(name).to_ascii_lowercase();
  if command_has_sub(name)
    && let Some(sub) = list.rest().first()
  {
    text.push('|');
    text.push_str(&String::from_utf8_lossy(sub.as_bytes()).to_ascii_lowercase());
  }
  Some(LocalHipStr::from(text))
}

/// Whether `name` does not read or mutate a tenant logical database.
///
/// `FLUSHALL` is deliberately absent: it spans every database of a tenant, so
/// the caller has to require [`AclPolicy::allows_all_dbs`] explicitly.
pub(crate) fn is_db_independent_cmd(name: &[u8]) -> bool {
  name.eq_ignore_ascii_case(b"CONFIG")
    || name.eq_ignore_ascii_case(b"TIME")
    || name.eq_ignore_ascii_case(b"FUNCTION")
    || name.eq_ignore_ascii_case(b"SCRIPT")
    // `SWAPDB` names two databases, so the handler validates both ACLs itself
    // instead of the generic gate checking only the selected one.
    || name.eq_ignore_ascii_case(b"SWAPDB")
}

/// Object recorded in `ACL LOG` and rendered in the denial message.
///
/// A command denial names the full command (`CONFIG|GET`), while a database
/// denial without a concrete argument index also falls back to the full name,
/// matching the upstream log object.
fn deny_object<'a>(
  name: &'a [u8],
  sub: Option<&[u8]>,
  deny: Deny,
  arg_li: &'a [CmdArg<'a>],
) -> &'a [u8] {
  let full_name = || {
    sub
      .and_then(|sub| command_spec_sub(name, sub))
      .map_or(name, |spec| spec.name)
  };
  if deny.reason == DenyReason::Command || (deny.reason == DenyReason::Db && deny.arg_idx == 0) {
    return full_name();
  }
  arg_li
    .get(deny.arg_idx)
    .map_or_else(full_name, CmdArg::as_bytes)
}

/// Subcommand used by the ACL rule of one invocation.
///
/// The static catalogue decides whether `name` is a container, so every path
/// (main dispatch, `MULTI` queue, Lua and `ACL DRYRUN`) resolves a subcommand
/// with the same rule.
fn sub_of<'a>(name: &[u8], list: &'a CmdArgList<'a>) -> Option<&'a [u8]> {
  if command_has_sub(name) {
    list.rest().first().map(CmdArg::as_bytes)
  } else {
    None
  }
}

/// Writes the error of one malformed `SELECT` argument.
///
/// A value that is not an integer at all is reported as an integer error,
/// while a well-formed negative or out-of-range index is handled separately as
/// `DB index is out of range`.
pub(crate) fn put_select_parse_error(out: &mut LocalBufMut, err: &ProtoError) -> Result<()> {
  if matches!(err, ProtoError::Integer) {
    put_err_msg(out, b"value is not an integer or out of range")?;
  } else {
    put_parse_error(out, b"SELECT", err)?;
  }
  Ok(())
}

/// Writes the wrong-arity error of one command.
pub(crate) fn put_arity_error(out: &mut LocalBufMut, name: &[u8]) -> Result<()> {
  put_parse_error(out, name, &ProtoError::Arity)?;
  Ok(())
}
