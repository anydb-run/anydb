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

use core::{
  future::{Future, pending},
  num::NonZeroU32,
  pin::pin,
  result::Result as CoreResult,
};

use anydb_base::{
  DatabaseId, Error as BaseError,
  cpu::{self, CpuMeter},
  now_ms,
};
use anydb_kv::{GcPd, KvClient};
use anydb_valkey_proto::{
  AclCatFlags, CmdArg, CmdArgLi, CoreCmd, Error as ProtoError, RespVersion, SelectDb,
  command_spec_sub, put_bulk, put_err_msg, put_noauth, put_ok, put_pong, put_push_len,
};
use hio::{Either, select, r#trait::RemoteWake};
use hio_buf::LocalBufMut;
use hio_sync::AbortToken;
use hipstr::LocalHipStr;

use crate::{
  acl::{Deny, DenyReason, command_has_sub},
  cmd_table::{CmdRoute, RouteFlag, RouteKind, TxnRoute, resolve, route_text},
  command_acl::{Access, access, put_deny_reply, put_parse_error},
  error::{Error, Result},
  pubsub_command::put_subscribed_error,
  server::ValkeyServer,
  session::ValkeySession,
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
  pub(crate) list: &'a CmdArgLi<'a>,
  /// Perfect-hash route of `name`, resolved once at the dispatch entry.
  pub(crate) route: Option<CmdRoute>,
}

impl<B: KvClient + 'static, W: RemoteWake, P: GcPd + Clone + 'static> ValkeyServer<B, W, P> {
  /// Evaluates the unified ACL check of one invocation.
  ///
  /// Returns `true` after writing the denial, so the caller stops before any
  /// handler or queue mutation. The check is skipped for an unauthenticated
  /// session and for the two login commands, both flagged by the route table.
  fn check_invocation(
    &self,
    session: &ValkeySession,
    name: &[u8],
    route: Option<CmdRoute>,
    list: &CmdArgLi<'_>,
    out: &mut LocalBufMut,
  ) -> Result<bool> {
    let is_login = route.is_some_and(|route| route.flag.contains(RouteFlag::LOG_IN));
    if session.identity.is_none() || is_login {
      return Ok(false);
    }
    let sub = sub_of(name, route, list);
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

  pub(crate) fn group_ms(&self, session: &ValkeySession) -> Option<NonZeroU32> {
    let login = session.identity.as_ref()?;
    self.cpu_policy.limit(login.tenant_id, login.role_id)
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
    self
      .execute_until(session, arg_li, out, abort, pending())
      .await
  }

  pub(crate) async fn execute_until(
    &self,
    session: &mut ValkeySession,
    arg_li: &[Vec<u8>],
    out: &mut LocalBufMut,
    abort: &AbortToken,
    stop: impl Future<Output = ()>,
  ) -> Result<SessionControl> {
    let mut stop = pin!(stop);
    let owner = session.cpu_owner();
    let limit = if let Some(login) = &session.identity {
      let resolve = self
        .cpu_policy
        .resolve(login.tenant_id, login.role_id, login.user_id);
      match select(stop.as_mut(), resolve).await {
        Either::Left(()) => return Err(Error::Base(BaseError::Canceled)),
        Either::Right(Ok(limit)) => limit,
        Either::Right(Err(_)) => {
          if session.in_multi {
            session.txn.dirty = true;
          }
          put_err_msg(out, b"CPU group policy unavailable")?;
          return Ok(SessionControl::Continue);
        }
      }
    } else {
      None
    };
    let mut meter = CpuMeter::new(limit);
    // Cancel inside the meter so a disconnected client still pays for completed polls.
    let result = meter
      .track(select(
        stop,
        self.execute_inner(session, arg_li, out, abort),
      ))
      .await;
    session.record_cpu(owner, meter.used_ns());
    match result? {
      Either::Left(()) => Err(Error::Base(BaseError::Canceled)),
      Either::Right(outcome) => outcome,
    }
  }

  async fn execute_inner(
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
    let list = CmdArgLi::from_arg_li(cmd_arg_li);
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
    // One perfect-hash probe resolves the plane, the ACL category and the
    // behaviour flags every gate below reads.
    let route = resolve(name);
    session.last_cmd_ms = now_ms();
    session.current_cmd = current_command(name, route, Some(&list));
    if matches!(
      &route,
      Some(CmdRoute {
        kind: RouteKind::Quit,
        ..
      })
    ) {
      put_ok(out)?;
      return Ok(SessionControl::Close);
    }
    let core = list.parse_core();
    if access(session, name, core.as_ref().ok()) == Access::NoAuth {
      put_noauth(out)?;
      return Ok(SessionControl::Continue);
    }
    if self.check_invocation(session, name, route, &list, out)? {
      if session.in_multi {
        session.txn.dirty = true;
      }
      return Ok(SessionControl::Continue);
    }
    // Only an authenticated command that passed the command ACL is observable,
    // so an unauthenticated peer can never feed a tenant's monitor stream.
    if !session.in_multi {
      self.monitor_feed(session, list.arg_li());
    }
    let sub_ok = route.is_some_and(|route| route.flag.contains(RouteFlag::SUB_OK));
    if version == RespVersion::Resp2 && session.subscribed && !sub_ok {
      put_subscribed_error(out, name)?;
      return Ok(SessionControl::Continue);
    }
    if let Err(err) = cpu::checkpoint() {
      put_err_msg(out, err.to_string().as_bytes())?;
      return Ok(SessionControl::Continue);
    }
    if session.in_multi {
      let parsed = Parsed {
        name,
        core,
        list: &list,
        route,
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
    match route.map(|route| route.kind) {
      Some(RouteKind::Txn(TxnRoute::Multi)) => {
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
      Some(RouteKind::Txn(TxnRoute::Exec)) => {
        if list.len() != 1 {
          put_arity_error(out, name)?;
        } else {
          put_err_msg(out, b"EXEC without MULTI")?;
        }
        return Ok(SessionControl::Continue);
      }
      Some(RouteKind::Txn(TxnRoute::Discard)) => {
        if list.len() != 1 {
          put_arity_error(out, name)?;
        } else {
          put_err_msg(out, b"DISCARD without MULTI")?;
        }
        return Ok(SessionControl::Continue);
      }
      Some(RouteKind::Txn(TxnRoute::Watch)) => {
        return self.cmd_watch(session, &list, out).await;
      }
      Some(RouteKind::Txn(TxnRoute::Unwatch)) => {
        if list.len() != 1 {
          put_arity_error(out, name)?;
          return Ok(SessionControl::Continue);
        }
        session.txn.release_watch();
        put_ok(out)?;
        return Ok(SessionControl::Continue);
      }
      Some(RouteKind::Reset) => {
        if list.len() != 1 {
          put_arity_error(out, name)?;
          return Ok(SessionControl::Continue);
        }
        return self.cmd_reset(session, out);
      }
      _ => {}
    }
    let parsed = Parsed {
      name,
      core,
      list: &list,
      route,
    };
    let control = self
      .dispatch_command(session, parsed, arg_li, out, abort)
      .await?;
    let cat = route.map_or(Default::default(), |route| route.cat);
    let read_op = u64::from(cat.contains(AclCatFlags::READ));
    let write_op =
      u64::from(cat.contains(AclCatFlags::WRITE) || cat.contains(AclCatFlags::DANGEROUS));
    // CPU time belongs to the outer command, including script subcalls.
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
    match parsed.route.map(|route| route.kind) {
      Some(RouteKind::Quit) => {
        // `QUIT` closes at once even when a transaction is open, so it never
        // reaches the queue and never replays as an unknown command.
        put_ok(out)?;
        return Ok(SessionControl::Close);
      }
      Some(RouteKind::Txn(TxnRoute::Exec)) => {
        if parsed.list.len() != 1 {
          put_arity_error(out, name)?;
          return Ok(SessionControl::Continue);
        }
        return self.cmd_exec(session, out, abort).await;
      }
      Some(RouteKind::Txn(TxnRoute::Discard)) => {
        if parsed.list.len() != 1 {
          put_arity_error(out, name)?;
          return Ok(SessionControl::Continue);
        }
        return self.cmd_discard(session, out);
      }
      Some(RouteKind::Txn(TxnRoute::Multi)) => {
        put_err_msg(out, b"MULTI calls can not be nested")?;
        return Ok(SessionControl::Continue);
      }
      Some(RouteKind::Txn(TxnRoute::Watch)) => {
        put_err_msg(out, b"WATCH inside MULTI is not allowed")?;
        return Ok(SessionControl::Continue);
      }
      Some(RouteKind::Reset) => {
        if parsed.list.len() != 1 {
          session.txn.dirty = true;
          put_arity_error(out, name)?;
          return Ok(SessionControl::Continue);
        }
        return self.cmd_reset(session, out);
      }
      _ => {}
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
    let Parsed {
      name,
      core,
      list,
      route,
    } = parsed;
    match route.map(|route| route.kind) {
      Some(RouteKind::Slowlog) => return self.cmd_slowlog(session, list.rest(), out),
      Some(RouteKind::Monitor) => {
        if list.len() != 1 {
          put_arity_error(out, name)?;
          return Ok(SessionControl::Continue);
        }
        return self.cmd_monitor(session, out);
      }
      Some(RouteKind::ReplOut) => {
        return self
          .cmd_repl_outbound(session, name, list, out, abort)
          .await;
      }
      _ => {}
    }
    // Record every key this invocation names before the store sees it, so
    // `OBJECT IDLETIME` observes the access clock of the current core.
    self.touch_command_keys(session, name, list);
    match route.map(|route| route.kind) {
      Some(RouteKind::PubSub(_)) => {
        return self.cmd_pubsub(session, name, list, out).await;
      }
      Some(RouteKind::Txn(TxnRoute::Unwatch)) => {
        // A queued `UNWATCH` replays through this dispatcher from `EXEC`, so
        // the branch is required even though a top-level `UNWATCH` is served
        // earlier.
        session.txn.release_watch();
        put_ok(out)?;
        return Ok(SessionControl::Continue);
      }
      Some(RouteKind::ReplCtl) => return self.cmd_replicaof(session, list, out).await,
      Some(RouteKind::Role) => {
        if list.len() != 1 {
          put_arity_error(out, name)?;
          return Ok(SessionControl::Continue);
        }
        return self.cmd_role(session, out);
      }
      Some(RouteKind::Echo) => {
        match list.rest() {
          [msg] => put_bulk(out, Some(msg.as_bytes()))?,
          _ => put_arity_error(out, name)?,
        }
        return Ok(SessionControl::Continue);
      }
      _ => {}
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
          route,
        };
        Box::pin(self.cmd_other(session, other, raw_li, out, abort)).await?
      }
      Err(err) => {
        // `SELECT` carries its own integer-error wording, and the cold parse
        // failure path keeps the single name compare instead of a routed flag.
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
    let list = CmdArgLi::from_arg_li(cmd_arg_li);
    let Some(name) = list.name() else {
      return Ok(SessionControl::Continue);
    };
    let route = resolve(name);
    session.last_cmd_ms = now_ms();
    session.current_cmd = current_command(name, route, Some(&list));
    if matches!(
      &route,
      Some(CmdRoute {
        kind: RouteKind::Quit,
        ..
      })
    ) {
      put_ok(out)?;
      return Ok(SessionControl::Close);
    }
    self.monitor_feed(session, list.arg_li());
    let core = list.parse_core();
    if access(session, name, core.as_ref().ok()) == Access::NoAuth {
      put_noauth(out)?;
      return Ok(SessionControl::Continue);
    }
    // A replayed command passed the unified check when it was queued, but the
    // transaction may have moved to another database and a peer may have
    // changed the ACL since, so replay re-evaluates every dimension.
    if self.check_invocation(session, name, route, &list, out)? {
      return Ok(SessionControl::Continue);
    }
    let parsed = Parsed {
      name,
      core,
      list: &list,
      route,
    };
    self
      .dispatch_command(session, parsed, owned, out, abort)
      .await
  }
}

/// Lowercase command text shown by `CLIENT INFO`, including its subcommand.
///
/// A routed plain command borrows its static lowercase form, so the hot path
/// allocates nothing. Only a container with a subcommand argument folds both
/// parts into a fresh string.
fn current_command(
  name: &[u8],
  route: Option<CmdRoute>,
  list: Option<&CmdArgLi<'_>>,
) -> Option<LocalHipStr<'static>> {
  let Some(text) = route_text(name) else {
    // An unrouted name (a Lua command or an unknown one) keeps the folded
    // runtime form; the display is best effort for those.
    return Some(LocalHipStr::from(
      String::from_utf8_lossy(name).to_ascii_lowercase(),
    ));
  };
  let sub_of_list = list.and_then(|list| {
    route
      .is_some_and(|route| route.flag.contains(RouteFlag::CONTAINER))
      .then(|| list.rest().first())
      .flatten()
  });
  match sub_of_list {
    Some(sub) => {
      let mut joined = String::from(text);
      joined.push('|');
      joined.push_str(&String::from_utf8_lossy(sub.as_bytes()).to_ascii_lowercase());
      Some(LocalHipStr::from(joined))
    }
    None => Some(LocalHipStr::from_static(text)),
  }
}

/// Whether `name` does not read or mutate a tenant logical database.
///
/// `FLUSHALL` is deliberately absent: it spans every database of a tenant, so
/// the caller has to require [`AclPolicy::allows_all_dbs`] explicitly. Routed
/// names resolve the flag from the perfect hash; the two unrouted Lua control
/// commands keep their explicit compares on this cold path.
pub(crate) fn is_db_independent_cmd(name: &[u8]) -> bool {
  resolve(name).is_some_and(|route| route.flag.contains(RouteFlag::DB_FREE))
    || name.eq_ignore_ascii_case(b"FUNCTION")
    || name.eq_ignore_ascii_case(b"SCRIPT")
}

/// Object recorded in `ACL LOG` and rendered in the denial message.
///
/// A command denial names the full command (`CONFIG|GET`), while a database
/// denial without a concrete argument index also falls back to the full name,
/// matching the upstream log object.
pub(crate) fn deny_object<'a>(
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
/// The route table decides whether `name` is a container, so every path (main
/// dispatch, `MULTI` queue, Lua and `ACL DRYRUN`) resolves a subcommand with
/// the same rule; an unrouted name falls back to the static catalogue.
fn sub_of<'a>(name: &[u8], route: Option<CmdRoute>, list: &'a CmdArgLi<'a>) -> Option<&'a [u8]> {
  let has_sub = route.is_some_and(|route| route.flag.contains(RouteFlag::CONTAINER))
    || (route.is_none() && command_has_sub(name));
  if has_sub {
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
