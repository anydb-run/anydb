//! Connection-layer command routing (`CLIENT`, Pub/Sub, `QUIT`/`RESET`/`ECHO`),
//! credential refresh lifecycle, and asynchronous push draining.

use core::time::Duration;
use std::time::Instant;

use anydb_spi_kv::KvStore;
use anydb_spi_tenant::TenantPlaneSpi;
use anydb_spi_type::ResourceId;
use anydb_valkey_lua::ScriptReply as Reply;
use anydb_valkey_proto::{self as proto, CmdArg, CmdArgLi, RespVersion, put_error, put_noauth};
use hio_buf::LocalBufMut;

use super::{
  ConnCtx, Login, Policy,
  wire_auth::{pin_generation, verify},
  wire_conn::{ConnAction, ConnCmdOutcome, ReplyGate, exec_conn_cmd},
  wire_usage::MeteredUsage,
};
use crate::{
  ReplySink, Session, blocking,
  cmd::{
    CmdId, ConnClass, ResolveErr, WireRoute,
    client::{ClientInfoCtx, ClientMeta, dispatch as client_dispatch},
    server::record_command,
  },
  pubsub::{self, PubSubCmd, PubSubReply, SubHandle},
  replica::ReaderPin,
  session_exec::{RefreshOutcome, WaitRefresh, session_head},
  tracking::{self, KeyScope, TrackingCmd, TrackingHandle},
};

const MAX_PUSH_DRAIN: usize = 64;
const ERR_SYNTAX: &[u8] = b"ERR syntax error";

pub(super) struct LoginAuth {
  pub(super) token: String,
  pub(super) checked: Instant,
  pub(super) source: Option<String>,
  pub(super) pin: Option<ReaderPin>,
}

enum RefreshAction {
  Keep { reset_tx: bool },
  Revoked,
  Close,
}

impl<P: TenantPlaneSpi, K: KvStore> WireRefresh<'_, P, K> {
  async fn refresh_step(&mut self, session: &mut Session, force_verify: bool) -> RefreshAction {
    let mut reset_tx = false;
    if force_verify || self.auth.checked.elapsed() >= self.ctx.refresh {
      let refreshed = match ResourceId::new(session.resource.get()) {
        Some(id) => {
          verify(
            self.ctx.plane.as_ref(),
            &self.ctx.kv,
            id,
            &self.auth.token,
            self.policy.secure,
          )
          .await
        }
        None => None,
      };
      let Some((mut next, source)) = refreshed else {
        return RefreshAction::Revoked;
      };
      let gen_changed = next.generation != session.generation;
      let replica_changed = next.access.replica != session.access.replica;
      reset_tx = gen_changed || replica_changed;
      next.version = session.version;
      next.scripts = session.scripts.clone();
      self.sub.update_access(&next.access);
      self.tracking.update_access(&next.access);
      *session = next;
      self
        .tracking
        .update_scope(KeyScope::from_head(session_head(session)));
      self.auth.source = source;
      if self.auth.source.is_none() {
        self.auth.pin = None;
      }
      self.auth.checked = Instant::now();
    }
    if self.auth.source.is_some() {
      let matched = self.auth.pin.as_ref().is_some_and(|pin| {
        pin.org() == session.org.get()
          && pin.resource() == session.resource.get()
          && pin.generation() == session.generation
      });
      if !matched {
        let prev_gen = session.generation;
        self.auth.pin = None;
        self.auth.pin = pin_generation(
          &self.ctx.board,
          &self.ctx.kv,
          session,
          self.auth.source.as_deref(),
        )
        .await;
        if self.auth.pin.is_none() {
          return RefreshAction::Revoked;
        }
        if session.generation != prev_gen {
          reset_tx = true;
        }
        self
          .tracking
          .update_scope(KeyScope::from_head(session_head(session)));
      }
    }
    if self.auth.source.is_some()
      && !self
        .auth
        .pin
        .as_ref()
        .is_some_and(|pin| self.ctx.board.pin_live(pin))
    {
      return RefreshAction::Close;
    }
    RefreshAction::Keep { reset_tx }
  }
}

pub(super) struct WireRefresh<'a, P, K> {
  pub(super) ctx: &'a ConnCtx<P, K>,
  pub(super) auth: &'a mut LoginAuth,
  pub(super) sub: &'a SubHandle,
  pub(super) tracking: &'a TrackingHandle,
  pub(super) policy: Policy,
  pub(super) revoked: bool,
  pub(super) closed: bool,
  pub(super) reset_tx: bool,
}

impl<P: TenantPlaneSpi, K: KvStore> WaitRefresh for WireRefresh<'_, P, K> {
  fn next_deadline(&self) -> Option<Instant> {
    let step = if self.ctx.refresh.is_zero() {
      Duration::from_millis(10)
    } else {
      self.ctx.refresh
    };
    Some(
      self
        .auth
        .checked
        .checked_add(step)
        .unwrap_or_else(Instant::now),
    )
  }

  async fn refresh(&mut self, session: &mut Session) -> RefreshOutcome {
    match self.refresh_step(session, true).await {
      RefreshAction::Keep { reset_tx } => {
        if reset_tx {
          self.reset_tx = true;
        }
        RefreshOutcome::Active
      }
      RefreshAction::Revoked => {
        self.revoked = true;
        RefreshOutcome::Revoked
      }
      RefreshAction::Close => {
        self.closed = true;
        RefreshOutcome::Close
      }
    }
  }
}

/// Refreshes an expired login token and pins/renews replica reader leases.
///
/// Returns `false` if a pinned replica lease is no longer live and the
/// connection must close immediately.
pub(super) async fn maintain_login<P: TenantPlaneSpi, K: KvStore>(
  ctx: &ConnCtx<P, K>,
  login: &mut Option<Login>,
  gate: &mut ReplyGate,
  usage: &mut MeteredUsage<'_>,
  policy: Policy,
) -> bool {
  let Some(current) = login.as_mut() else {
    return true;
  };
  let due = current.auth.checked.elapsed() >= ctx.refresh;
  if !due && current.auth.source.is_none() {
    return true;
  }
  if due {
    usage.settle();
  }
  let mut refresh = WireRefresh {
    ctx,
    auth: &mut current.auth,
    sub: &current.sub,
    tracking: &current.tracking,
    policy,
    revoked: false,
    closed: false,
    reset_tx: false,
  };
  match refresh.refresh_step(&mut current.session, false).await {
    RefreshAction::Keep { reset_tx } => {
      if reset_tx {
        current.tx.reset();
      }
      true
    }
    RefreshAction::Revoked => {
      *login = None;
      gate.reset();
      true
    }
    RefreshAction::Close => {
      usage.settle();
      false
    }
  }
}

/// Checks slow-subscriber eviction and drains pending Pub/Sub and tracking push
/// frames into `out`, bypassing [`ReplyGate`] suppression.
///
/// Returns `false` when the subscriber was evicted due to overflow or encoding failed.
pub(super) fn drain_pushes(
  login: Option<&Login>,
  out: &mut LocalBufMut,
  usage: &mut MeteredUsage<'_>,
) -> bool {
  let Some(active) = login else {
    return true;
  };
  if active.sub.is_overflowed() {
    return false;
  }
  let before = out.len();
  let version = active.session.version;
  if active.sub.queue_len() > 0
    && active
      .sub
      .drain_into(out, version, MAX_PUSH_DRAIN, crate::OUTPUT_WATERMARK)
      .is_err()
  {
    return false;
  }
  if (active.tracking.pending_len() > 0 || active.tracking.is_overflowed())
    && active.tracking.drain_into(out, version).is_err()
  {
    return false;
  }
  let emitted = out.len().saturating_sub(before);
  if emitted > 0 {
    usage.prepare(&active.session);
    usage.add_bytes(0, emitted as u64);
  }
  true
}

fn write_reply(
  out: &mut LocalBufMut,
  gate: &mut ReplyGate,
  max_output: usize,
  reply: &Reply,
  version: RespVersion,
) -> proto::Result<Result<usize, usize>> {
  let before = out.len();
  let mut sink = ReplySink {
    out,
    max_output: gate.sink_limit(max_output),
  };
  let frame = reply.as_frame(version);
  if sink.put_frame(&frame, version).is_err() {
    out.truncate(before);
    return Ok(Err(before));
  }
  Ok(Ok(gate.finish_output(out, before)))
}

fn resolve_err_msg(err: ResolveErr) -> &'static [u8] {
  match err {
    ResolveErr::Syntax => ERR_SYNTAX,
    ResolveErr::NotAllowed | ResolveErr::Unsupported => b"ERR unsupported command",
  }
}

fn write_err(out: &mut LocalBufMut, gate: &mut ReplyGate, msg: &[u8]) -> proto::Result<usize> {
  let before = out.len();
  if !gate.is_suppressed() {
    put_error(out, msg)?;
  }
  Ok(gate.finish_output(out, before))
}

/// Clears session state for `RESET` while preserving the connection's `client_id`.
pub(super) fn reset_login(
  login: &mut Option<Login>,
  client: &mut ClientMeta,
  usage: &mut MeteredUsage<'_>,
) {
  usage.settle();
  if let Some(mut cur) = login.take() {
    cur.tx.on_disconnect();
    drop(cur.sub);
    drop(cur.tracking);
    drop(cur.auth.pin);
  }
  client.reset_for_reauth();
}

/// Handles `CLIENT` subcommands other than `CLIENT REPLY`.
fn route_client<P, K>(
  ctx: &ConnCtx<P, K>,
  active: &Login,
  client: &mut ClientMeta,
  args: &[CmdArg<'_>],
  gate: &mut ReplyGate,
  out: &mut LocalBufMut,
) -> proto::Result<Result<usize, usize>> {
  let version = active.session.version;
  let Some(sub_arg) = args.first() else {
    return Ok(Ok(write_err(out, gate, ERR_SYNTAX)?));
  };
  let sub = sub_arg.as_bytes();
  let sub_args = &args[1..];
  let reply = if tracking::is_client_tracking_cmd(b"CLIENT", Some(sub)) {
    let tcmd = match TrackingCmd::resolve(b"CLIENT", Some(sub), args.len()) {
      Ok(cmd) => cmd,
      Err(err) => {
        return Ok(Ok(write_err(out, gate, resolve_err_msg(err))?));
      }
    };
    match tracking::run_cmd(&active.tracking, tcmd, sub_args) {
      Ok(reply) => reply,
      Err(err) => {
        return Ok(Ok(write_err(out, gate, &err.to_wire_bytes())?));
      }
    }
  } else if sub.eq_ignore_ascii_case(b"UNBLOCK") {
    match blocking::run_client_unblock(&ctx.waiters, session_head(&active.session), sub_args) {
      Ok(reply) => reply,
      Err(err) => {
        return Ok(Ok(write_err(out, gate, err.to_string().as_bytes())?));
      }
    }
  } else {
    let info_ctx = ClientInfoCtx {
      db: active.session.db,
      version,
      replica: active.session.access.replica,
    };
    match client_dispatch(client, args, info_ctx) {
      Ok(reply) => reply,
      Err(err) => {
        return Ok(Ok(write_err(out, gate, err.wire_bytes())?));
      }
    }
  };
  write_reply(out, gate, ctx.max_output, &reply, version)
}

/// Handles the nine Pub/Sub commands.
fn route_pubsub<P, K>(
  ctx: &ConnCtx<P, K>,
  active: &Login,
  cmd: &CmdArgLi<'_>,
  gate: &mut ReplyGate,
  out: &mut LocalBufMut,
) -> proto::Result<Result<usize, usize>> {
  let name = cmd.name().unwrap_or_default();
  let args = cmd.rest();
  let sub = args.first().map(CmdArg::as_bytes);
  let pcmd = match PubSubCmd::resolve(name, sub, args.len()) {
    Ok(pcmd) => pcmd,
    Err(ResolveErr::Syntax) => {
      return Ok(Ok(write_err(out, gate, ERR_SYNTAX)?));
    }
    Err(err) => {
      return Ok(Ok(write_err(out, gate, resolve_err_msg(err))?));
    }
  };
  let sub_args = if matches!(
    pcmd,
    PubSubCmd::PubsubChannels
      | PubSubCmd::PubsubHelp
      | PubSubCmd::PubsubNumpat
      | PubSubCmd::PubsubNumsub
  ) {
    args.get(1..).unwrap_or(&[])
  } else {
    args
  };
  match pubsub::run_cmd(
    &ctx.pubsub,
    &active.sub,
    &active.session.access,
    pcmd,
    sub_args,
  ) {
    Ok(PubSubReply::Single(reply)) => {
      write_reply(out, gate, ctx.max_output, &reply, active.session.version)
    }
    Ok(PubSubReply::PushLi(frames)) => {
      let before = out.len();
      let limit = gate.sink_limit(ctx.max_output);
      let version = active.session.version;
      for frame in &frames {
        if frame.encode_into(out, version).is_err() || out.len().saturating_sub(before) > limit {
          out.truncate(before);
          return Ok(Err(before));
        }
      }
      let emitted = gate.finish_output(out, before);
      Ok(Ok(emitted))
    }
    Err(err) => Ok(Ok(write_err(out, gate, err.wire_message().as_bytes())?)),
  }
}

pub(super) enum RouteOutcome {
  /// Handled; keep reading next frame.
  Handled(ConnAction),
  /// Not a connection-layer command; run through `Session::execute_into_with`.
  PassThrough,
  /// Reply exceeded `max_output`; caller must reject with oversize error at `keep`.
  Oversize(usize),
}

pub(super) struct ConnRoute<'a, 'm> {
  pub(super) login: &'a mut Option<Login>,
  pub(super) client: &'a mut ClientMeta,
  pub(super) gate: &'a mut ReplyGate,
  pub(super) out: &'a mut LocalBufMut,
  pub(super) usage: &'a mut MeteredUsage<'m>,
}

fn allowed_in_resp2_pubsub(routed: WireRoute, name: &[u8]) -> bool {
  match routed {
    WireRoute::Conn(ConnClass::Quit | ConnClass::Reset) => true,
    WireRoute::Conn(ConnClass::PubSub) => {
      pubsub::is_allowed_in_subscribed_mode(RespVersion::Resp2, name)
    }
    WireRoute::Conn(_) => false,
    WireRoute::Session(Ok(r)) => r.desc.id == CmdId::Ping,
    WireRoute::Session(Err(ResolveErr::Unsupported)) => {
      pubsub::is_allowed_in_subscribed_mode(RespVersion::Resp2, name)
    }
    WireRoute::Session(Err(_)) => false,
  }
}

/// Dispatches connection-level commands (`QUIT`/`RESET`/`ECHO`/`CLIENT`/`PUBSUB`)
/// using the pre-resolved [`WireRoute`] and enforces RESP2 subscribed-mode gating
/// before `Session::execute`.
pub(super) fn try_route_conn<P, K>(
  ctx: &ConnCtx<P, K>,
  cmd: &CmdArgLi<'_>,
  routed: WireRoute,
  read_len: u64,
  state: &mut ConnRoute<'_, '_>,
) -> proto::Result<RouteOutcome> {
  let name = cmd.name().unwrap_or_default();
  if let Some(active) = state.login.as_ref()
    && active.sub.is_subscribed()
    && active.session.version == RespVersion::Resp2
  {
    if let WireRoute::Session(Ok(r)) = routed
      && r.desc.id == CmdId::Ping
    {
      record_command();
      if cmd.rest().len() > 1 {
        let emitted = write_err(
          state.out,
          state.gate,
          b"ERR wrong number of arguments for 'ping' command",
        )?;
        state.usage.prepare(&active.session);
        state.usage.add_bytes(read_len, emitted as u64);
        return Ok(RouteOutcome::Handled(ConnAction::Continue));
      }
      state.usage.prepare(&active.session);
      state.usage.add_bytes(read_len, 0);
      let before = state.out.len();
      let limit = state.gate.sink_limit(ctx.max_output);
      if !state.gate.is_suppressed() {
        let payload = cmd.rest().first().map(CmdArg::as_bytes);
        if pubsub::encode_subscribed_ping(state.out, RespVersion::Resp2, payload).is_err()
          || state.out.len().saturating_sub(before) > limit
        {
          state.out.truncate(before);
          return Ok(RouteOutcome::Oversize(before));
        }
      }
      let emitted = state.gate.finish_output(state.out, before);
      state.usage.add_bytes(0, emitted as u64);
      return Ok(RouteOutcome::Handled(ConnAction::Continue));
    }
    if !allowed_in_resp2_pubsub(routed, name) {
      record_command();
      let msg = pubsub::subscribed_mode_err(name);
      let emitted = write_err(state.out, state.gate, &msg)?;
      state.usage.prepare(&active.session);
      state.usage.add_bytes(read_len, emitted as u64);
      return Ok(RouteOutcome::Handled(ConnAction::Continue));
    }
  }
  let class = match routed {
    WireRoute::Conn(class) => class,
    WireRoute::Session(_) => ConnClass::Session,
  };
  match class {
    ConnClass::Session | ConnClass::Auth | ConnClass::Hello => Ok(RouteOutcome::PassThrough),
    ConnClass::Quit | ConnClass::Reset | ConnClass::Echo => {
      let before = state.out.len();
      let Some(outcome) = exec_conn_cmd(
        cmd,
        class,
        state.login.is_some(),
        ctx.max_output,
        state.gate,
        state.out,
      )?
      else {
        return Ok(RouteOutcome::PassThrough);
      };
      record_command();
      let ConnCmdOutcome::Action(action) = outcome else {
        state.out.truncate(before);
        if let Some(active) = state.login.as_ref() {
          state.usage.prepare(&active.session);
          state.usage.add_bytes(read_len, 0);
        }
        return Ok(RouteOutcome::Oversize(before));
      };
      if let Some(active) = state.login.as_ref() {
        let emitted = state.out.len().saturating_sub(before);
        state.usage.prepare(&active.session);
        state.usage.add_bytes(read_len, emitted as u64);
      }
      if matches!(action, ConnAction::Reset) {
        reset_login(state.login, state.client, state.usage);
      }
      Ok(RouteOutcome::Handled(action))
    }
    ConnClass::Client => {
      let before = state.out.len();
      if let Some(outcome) = exec_conn_cmd(
        cmd,
        class,
        state.login.is_some(),
        ctx.max_output,
        state.gate,
        state.out,
      )? {
        record_command();
        let ConnCmdOutcome::Action(action) = outcome else {
          state.out.truncate(before);
          if let Some(active) = state.login.as_ref() {
            state.usage.prepare(&active.session);
            state.usage.add_bytes(read_len, 0);
          }
          return Ok(RouteOutcome::Oversize(before));
        };
        if let Some(active) = state.login.as_ref() {
          let emitted = state.out.len().saturating_sub(before);
          state.usage.prepare(&active.session);
          state.usage.add_bytes(read_len, emitted as u64);
        }
        return Ok(RouteOutcome::Handled(action));
      }
      let Some(active) = state.login.as_ref() else {
        record_command();
        if !state.gate.is_suppressed() {
          put_noauth(state.out)?;
        }
        state.gate.finish_cmd();
        return Ok(RouteOutcome::Handled(ConnAction::Continue));
      };
      state.usage.prepare(&active.session);
      state.usage.add_bytes(read_len, 0);
      match route_client(ctx, active, state.client, cmd.rest(), state.gate, state.out)? {
        Ok(emitted) => {
          record_command();
          state.usage.add_bytes(0, emitted as u64);
          Ok(RouteOutcome::Handled(ConnAction::Continue))
        }
        Err(keep) => Ok(RouteOutcome::Oversize(keep)),
      }
    }
    ConnClass::PubSub => {
      let Some(active) = state.login.as_ref() else {
        record_command();
        if !state.gate.is_suppressed() {
          put_noauth(state.out)?;
        }
        state.gate.finish_cmd();
        return Ok(RouteOutcome::Handled(ConnAction::Continue));
      };
      state.usage.prepare(&active.session);
      state.usage.add_bytes(read_len, 0);
      match route_pubsub(ctx, active, cmd, state.gate, state.out)? {
        Ok(emitted) => {
          record_command();
          state.usage.add_bytes(0, emitted as u64);
          Ok(RouteOutcome::Handled(ConnAction::Continue))
        }
        Err(keep) => Ok(RouteOutcome::Oversize(keep)),
      }
    }
  }
}
