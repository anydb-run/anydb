//! Connection-layer command routing (`CLIENT`, Pub/Sub, `QUIT`/`RESET`/`ECHO`),
//! credential refresh lifecycle, and asynchronous push draining.

use std::time::Instant;

use anydb_spi_kv::KvStore;
use anydb_spi_tenant::TenantPlaneSpi;
use anydb_spi_type::ResourceId;
use anydb_valkey_lua::ScriptReply as Reply;
use anydb_valkey_proto::{self as proto, CmdArg, CmdArgLi, RespVersion, put_error, put_noauth};
use hio_buf::LocalBufMut;

use super::{
  ConnCtx, Login, Policy,
  wire_auth::{pin_generation, session_head, verify},
  wire_conn::{ConnAction, ReplyGate, exec_conn_cmd},
  wire_usage::MeteredUsage,
};
use crate::{
  ReplySink, blocking,
  cmd::{
    CmdId, ConnClass, ResolveErr, WireRoute,
    client::{ClientInfoCtx, ClientMeta, dispatch as client_dispatch},
    server::record_command,
  },
  pubsub::{self, PubSubCmd, PubSubReply},
  tracking::{self, KeyScope, TrackingCmd},
};

const MAX_PUSH_DRAIN: usize = 64;
const ERR_SYNTAX: &[u8] = b"ERR syntax error";

/// Refreshes an expired login token and pins/renews replica reader leases.
///
/// Returns `false` if a pinned replica lease is no longer live and the
/// connection must close immediately.
pub(super) async fn maintain_login<P: TenantPlaneSpi, K: KvStore>(
  ctx: &ConnCtx<P, K>,
  login: &mut Option<Login>,
  usage: &mut MeteredUsage<'_>,
  policy: Policy,
) -> bool {
  if let Some(current) = login.as_ref()
    && current.checked.elapsed() >= ctx.refresh
  {
    usage.settle();
    let refreshed = match ResourceId::new(current.session.resource.get()) {
      Some(id) => {
        verify(
          ctx.plane.as_ref(),
          &ctx.kv,
          id,
          &current.token,
          policy.secure,
        )
        .await
      }
      None => None,
    };
    if let Some((mut next, source)) = refreshed {
      if let Some(current) = login.as_mut() {
        let gen_changed = next.generation != current.session.generation;
        let replica_changed = next.access.replica != current.session.access.replica;
        next.version = current.session.version;
        next.scripts = current.session.scripts.clone();
        current.sub.update_prefix(&next.access.prefix);
        current.tracking.update_access(&next.access);
        if gen_changed || replica_changed {
          current.tx.reset();
        }
        current.session = next;
        current
          .tracking
          .update_scope(KeyScope::from_head(session_head(&current.session)));
        current.source = source;
        if current.source.is_none() {
          current.pin = None;
        }
        current.checked = Instant::now();
      }
    } else {
      *login = None;
    }
  }
  if let Some(current) = login.as_mut()
    && current.source.is_some()
  {
    let matched = current.pin.as_ref().is_some_and(|pin| {
      pin.org() == current.session.org.get()
        && pin.resource() == current.session.resource.get()
        && pin.generation() == current.session.generation
    });
    if !matched {
      usage.settle();
      let prev_gen = current.session.generation;
      current.pin = None;
      current.pin = pin_generation(
        &ctx.board,
        &ctx.kv,
        &mut current.session,
        current.source.as_deref(),
      )
      .await;
      if current.pin.is_none() {
        *login = None;
      } else {
        if current.session.generation != prev_gen {
          current.tx.reset();
        }
        current
          .tracking
          .update_scope(KeyScope::from_head(session_head(&current.session)));
      }
    }
  }
  if let Some(current) = login.as_ref()
    && current.source.is_some()
    && !current
      .pin
      .as_ref()
      .is_some_and(|pin| ctx.board.pin_live(pin))
  {
    usage.settle();
    return false;
  }
  true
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
    drop(cur.pin);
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
    && !allowed_in_resp2_pubsub(routed, name)
  {
    record_command();
    let msg = pubsub::subscribed_mode_err(name);
    let emitted = write_err(state.out, state.gate, &msg)?;
    state.usage.prepare(&active.session);
    state.usage.add_bytes(read_len, emitted as u64);
    return Ok(RouteOutcome::Handled(ConnAction::Continue));
  }
  let class = match routed {
    WireRoute::Conn(class) => class,
    WireRoute::Session(_) => ConnClass::Session,
  };
  match class {
    ConnClass::Session | ConnClass::Auth | ConnClass::Hello => Ok(RouteOutcome::PassThrough),
    ConnClass::Quit | ConnClass::Reset | ConnClass::Echo => {
      let before = state.out.len();
      let Some(action) = exec_conn_cmd(cmd, class, state.login.is_some(), state.gate, state.out)?
      else {
        return Ok(RouteOutcome::PassThrough);
      };
      record_command();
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
      if let Some(action) = exec_conn_cmd(cmd, class, state.login.is_some(), state.gate, state.out)?
      {
        record_command();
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
