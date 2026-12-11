//! RESP command dispatch over one authenticated or pending Valkey session.
//!
//! The connection and introspection commands (`HELLO`, `AUTH`, `SELECT`,
//! `PING`, `ACL`, `CLIENT`, `COMMAND`, `INFO`) are served here. Every other
//! command passes through the compiled [`AclPolicy`] first, so a key-pattern or
//! command-category denial yields `-NOPERM` before the storage wave sees it.
//!
//! This layer also owns the transaction gate: `MULTI` queues commands,
//! `EXEC` replays them, and a subscribed RESP2 session is restricted to the
//! pub/sub and connection commands the dialect allows.

use core::{result::Result as CoreResult, str::from_utf8};
use std::time::{Duration, Instant};

use anydb_base::{
  DatabaseId, EngineKind, Error as BaseError, GuardedError, TimeoutBudget, guarded,
};
use anydb_engine_spi::{EngineAuthSpi, EngineLoginReq};
use anydb_kv::KvClient;
use anydb_valkey_proto::{
  AuthArg, CmdArg, CmdArgList, CoreCmd, Error as ProtoError, HelloArg, RespVersion, SelectDb,
  put_array_len, put_bulk, put_err_msg, put_integer, put_map_len, put_noauth, put_ok, put_pong,
  put_push_len, put_reply_frame,
};
use anydb_valkey_store::Error as StoreError;
use hio::RemoteWake;
use hio_buf::LocalBufMut;
use hio_sync::AbortToken;
use hipstr::LocalHipStr;

use crate::{
  acl::{AclCatFlags, AclPolicy, DenyReason, command_category_li},
  command_acl::{
    Access, access, put_deny_reply, put_noperm_reply, put_parse_error, valid_login_text,
  },
  command_admin::set_client_name,
  command_list::is_blocking_cmd,
  command_store::{exec_data_cmd, is_read_only_cmd},
  error::{Error, Result},
  key_meta::keys_allowed,
  login_reply::{clamp_i64, put_str, put_wrongpass},
  meta_store::AuthRefreshCtx,
  pubsub_command::{is_allowed_in_subscribed_mode, is_pubsub_command, put_subscribed_error},
  reply::ReplySink,
  server::ValkeyServer,
  session::ValkeySession,
  store_ctx::StoreCtx,
};

/// Bound on one `AUTH` lookup.
const AUTH_TIMEOUT: Duration = Duration::from_secs(5);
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

/// One login attempt parsed from `AUTH` or `HELLO`.
struct LoginSpec<'a> {
  /// ACL user name, possibly carrying `<user>@<tenant>`.
  user: &'a str,
  /// Explicit tenant from `AUTH <tenant>:<password>`.
  tenant_hint: Option<&'a str>,
  /// Plain password credential.
  password: &'a [u8],
}

impl<B: KvClient + 'static, W: RemoteWake> ValkeyServer<B, W> {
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
    if name.eq_ignore_ascii_case(b"QUIT") {
      put_ok(out)?;
      return Ok(SessionControl::Close);
    }
    let core = list.parse_core();
    let sub = sub_of(name, core.as_ref().ok(), &list);
    match access(
      session,
      name,
      sub,
      list.rest().first().map(CmdArg::as_bytes),
      core.as_ref().ok(),
    ) {
      Access::Allow => {}
      Access::NoAuth => {
        put_noauth(out)?;
        return Ok(SessionControl::Continue);
      }
      Access::NoPerm => {
        if session.in_multi {
          session.txn.dirty = true;
        }
        self.acl_log_record(session, DenyReason::Command, name);
        put_noperm_reply(out, name)?;
        return Ok(SessionControl::Continue);
      }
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
    if is_pubsub_command(name) {
      return self.cmd_pubsub(session, name, list, out).await;
    }
    if name.eq_ignore_ascii_case(b"UNWATCH") {
      session.txn.release_watch();
      put_ok(out)?;
      return Ok(SessionControl::Continue);
    }
    if name.eq_ignore_ascii_case(b"REPLICAOF") || name.eq_ignore_ascii_case(b"SLAVEOF") {
      return self.cmd_replicaof(session, list, out);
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
        if !session.policy.allows_db(db) {
          put_noperm_reply(out, name)?;
          return Ok(SessionControl::Continue);
        }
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
    if name.eq_ignore_ascii_case(b"QUIT") {
      put_ok(out)?;
      return Ok(SessionControl::Close);
    }
    let core = list.parse_core();
    let sub = sub_of(name, core.as_ref().ok(), &list);
    match access(
      session,
      name,
      sub,
      list.rest().first().map(CmdArg::as_bytes),
      core.as_ref().ok(),
    ) {
      Access::Allow => {}
      Access::NoAuth => {
        put_noauth(out)?;
        return Ok(SessionControl::Continue);
      }
      Access::NoPerm => {
        self.acl_log_record(session, DenyReason::Command, name);
        put_noperm_reply(out, name)?;
        return Ok(SessionControl::Continue);
      }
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

  /// Serves `HELLO [2|3] [AUTH user pass] [SETNAME name]`.
  async fn cmd_hello(
    &self,
    session: &mut ValkeySession,
    arg: HelloArg<'_>,
    out: &mut LocalBufMut,
    abort: &AbortToken,
  ) -> Result<SessionControl> {
    if let Some(version) = arg.version {
      session.set_version(version);
    }
    if let Some(name) = arg.setname
      && !set_client_name(session, name)
    {
      put_err_msg(out, b"invalid client name")?;
      return Ok(SessionControl::Continue);
    }
    if let Some(auth) = arg.auth {
      let spec = LoginSpec {
        user: from_utf8(auth.user).unwrap_or(""),
        tenant_hint: None,
        password: auth.pass,
      };
      if !Box::pin(self.do_auth(session, spec, out, abort)).await? {
        return Ok(SessionControl::Continue);
      }
    }
    let version = session.version;
    put_map_len(out, version, Some(7))?;
    put_str(out, "server")?;
    put_str(out, "valkey")?;
    put_str(out, "version")?;
    put_str(out, SERVER_VERSION)?;
    put_str(out, "proto")?;
    put_integer(out, i64::from(version.hello_ver()))?;
    put_str(out, "id")?;
    put_integer(out, clamp_i64(session.client_id))?;
    put_str(out, "mode")?;
    put_str(out, "standalone")?;
    put_str(out, "role")?;
    let role = if self.repl.borrow().is_replica(session.tenant_id()) {
      "slave"
    } else {
      "master"
    };
    put_str(out, role)?;
    put_str(out, "modules")?;
    put_array_len(out, Some(0))?;
    Ok(SessionControl::Continue)
  }

  /// Serves `AUTH [user] password` and `AUTH <tenant>:<password>`.
  async fn cmd_auth(
    &self,
    session: &mut ValkeySession,
    arg: AuthArg<'_>,
    out: &mut LocalBufMut,
    abort: &AbortToken,
  ) -> Result<SessionControl> {
    let spec = match arg.user {
      Some(user) => LoginSpec {
        user: from_utf8(user).unwrap_or(""),
        tenant_hint: None,
        password: arg.pass,
      },
      None => match arg.pass.iter().position(|byte| *byte == b':') {
        Some(idx) => LoginSpec {
          user: "default",
          tenant_hint: Some(from_utf8(&arg.pass[..idx]).unwrap_or("")),
          password: &arg.pass[idx + 1..],
        },
        None => LoginSpec {
          user: "default",
          tenant_hint: None,
          password: arg.pass,
        },
      },
    };
    if Box::pin(self.do_auth(session, spec, out, abort)).await? {
      put_ok(out)?;
    }
    Ok(SessionControl::Continue)
  }

  /// Resolves, verifies and installs one login.
  async fn do_auth(
    &self,
    session: &mut ValkeySession,
    spec: LoginSpec<'_>,
    out: &mut LocalBufMut,
    abort: &AbortToken,
  ) -> Result<bool> {
    if !valid_login_text(spec.user.as_bytes())
      || spec
        .tenant_hint
        .is_some_and(|tenant| !valid_login_text(tenant.as_bytes()))
    {
      put_wrongpass(out)?;
      return Ok(false);
    }
    let peer_host = session
      .peer
      .map(|addr| addr.ip().to_canonical().to_string());
    let req = EngineLoginReq {
      engine: EngineKind::Valkey,
      role_name: spec.user,
      database_name: session.db_name.as_str(),
      tenant_hint: spec.tenant_hint,
      sni_host: session.sni.as_ref().map(LocalHipStr::as_str),
      is_tls: session.is_tls,
      default_tenant: self.default_tenant(),
    };
    let now = Instant::now();
    let mut budget = session.statement_budget(now);
    if budget.stmt_deadline.is_none() {
      budget = TimeoutBudget::new(Some(now + AUTH_TIMEOUT), None, None);
    }
    let mut lookup = match Box::pin(self.resolve_login_synced(
      &req,
      peer_host.as_deref(),
      budget,
      abort,
      &mut session.acl_sync_stamp,
    ))
    .await
    {
      Ok(lookup) => lookup,
      Err(Error::Auth) | Err(Error::Base(BaseError::Auth)) => {
        put_wrongpass(out)?;
        return Ok(false);
      }
      Err(err) => return Err(err),
    };
    if !lookup.verify_password(spec.password) {
      let tenant_id = lookup.tenant_id();
      let tenant_name = lookup.auth.identity.tenant_name.clone();
      if let Some(refreshed) = Box::pin(self.refresh_acl_after_auth_miss(
        AuthRefreshCtx {
          req: &req,
          peer_host: peer_host.as_deref(),
          budget,
          abort,
          tenant_id,
          tenant_name: tenant_name.as_str(),
        },
        &mut session.acl_sync_stamp,
      ))
      .await?
      {
        lookup = refreshed;
      }
      if !lookup.verify_password(spec.password) {
        put_wrongpass(out)?;
        return Ok(false);
      }
    }
    if let Some(old) = session.lease.take() {
      let _ = Box::pin(self.auth().release_conn_lease(old)).await;
    }
    if session.driver_id != 0 {
      Box::pin(self.release_guard(session.driver_id)).await;
    }
    let lease = match Box::pin(self.auth().acquire_conn_lease(
      &lookup,
      TimeoutBudget::empty(),
      abort,
    ))
    .await
    {
      Ok(lease) => lease,
      Err(_) => {
        // The previous slot is already gone, so fail closed instead of
        // leaving an authenticated session without a connection lease.
        session.identity = None;
        session.policy = AclPolicy::default();
        session.lease = None;
        session.auth_required = true;
        put_err_msg(out, b"max number of clients reached")?;
        return Ok(false);
      }
    };
    let old_tenant = session.tenant_id();
    let new_tenant = lookup.auth.identity.tenant_id;
    session.authenticate(lookup);
    if old_tenant != new_tenant {
      // A subscription belongs to the identity that created it, so a login that
      // lands in another tenant starts with an empty pub/sub state.
      session.pubsub.detach_all();
      session.subscribed = false;
    }
    session.lease = Some(lease);
    Ok(true)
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
    let Parsed { name, core, list } = parsed;
    let sub = sub_of(name, core.as_ref().ok(), list);
    if let Some(deny) = session
      .policy
      .check(name, sub, list.arg_li(), session.db_id.get())
    {
      let object = list
        .arg_li()
        .get(deny.arg_idx)
        .map_or(name, CmdArg::as_bytes);
      self.acl_log_record(session, deny.reason, object);
      put_deny_reply(out, name, deny.reason)?;
      return Ok(SessionControl::Continue);
    }
    if !keys_allowed(&session.policy, name, list.arg_li()) {
      self.acl_log_record(session, DenyReason::Key, name);
      put_deny_reply(out, name, DenyReason::Key)?;
      return Ok(SessionControl::Continue);
    }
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
    let mut attempt = 0_u32;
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
          if attempt < DB_EPOCH_RETRY =>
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
          attempt = attempt.saturating_add(1);
        }
        Err(GuardedError::Inner(Error::Base(BaseError::Timeout(_)))) => {
          sink.rollback(mark);
          sink.error_body(b"ERR statement timeout")?;
          drop(sink);
          break true;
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

/// Subcommand used by the ACL rule of one invocation.
fn sub_of<'a>(
  name: &[u8],
  core: Option<&CoreCmd<'a>>,
  list: &'a CmdArgList<'a>,
) -> Option<&'a [u8]> {
  match core {
    Some(CoreCmd::Acl(arg)) | Some(CoreCmd::Client(arg)) => Some(arg.sub),
    Some(CoreCmd::Command(arg)) => arg.sub,
    _ if name.eq_ignore_ascii_case(b"PUBSUB") => list.rest().first().map(CmdArg::as_bytes),
    _ => None,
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
