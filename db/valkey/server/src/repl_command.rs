//! Inbound replication commands: `REPLICAOF`, `SLAVEOF` and `ROLE`.
//!
//! Each tenant owns one upstream link, so a command issued by one tenant never
//! observes or replaces the replication state of another. `REPLICAOF` builds a
//! [`ReplicaClient`] state machine for the calling tenant; the worker core owns
//! the socket that feeds it, while `ROLE` and `INFO replication` report the
//! state stored here.

use core::str::from_utf8;
use std::collections::BTreeMap;

use anydb_base::TenantId;
use anydb_kv::KvClient;
use anydb_valkey_proto::{
  CmdArg, CmdArgList, DEFAULT_PORT, put_array_len, put_bulk, put_err_msg, put_integer, put_ok,
};
use anydb_valkey_repl::{ReplicaCfg, ReplicaClient, ReplicaState, is_repl_id};
use hio::RemoteWake;
use hio_buf::LocalBufMut;

use crate::{
  command::SessionControl, error::Result, login_reply::clamp_i64, server::ValkeyServer,
  session::ValkeySession,
};

/// Upper bound of one upstream host name.
const MAX_REPLICA_HOST_BYTES: usize = 255;

/// Identifier reported before the primary hands out a real one.
const ZERO_REPL_ID: &str = "0000000000000000000000000000000000000000";

/// One configured upstream link of a single tenant.
#[derive(Debug)]
pub(crate) struct Upstream {
  /// Upstream host name or numeric address.
  host: String,
  /// Upstream client port.
  port: u16,
  /// Replica link state machine.
  client: ReplicaClient,
}

impl Upstream {
  /// Host the link dials.
  #[inline]
  pub(crate) fn host(&self) -> &str {
    &self.host
  }

  /// Port the link dials.
  #[inline]
  pub(crate) const fn port(&self) -> u16 {
    self.port
  }

  /// Link state machine.
  #[inline]
  pub(crate) const fn client(&self) -> &ReplicaClient {
    &self.client
  }

  /// Whether the incremental stream is attached.
  #[inline]
  pub(crate) fn is_linked(&self) -> bool {
    matches!(self.client.state(), ReplicaState::Stream)
  }
}

/// Per-tenant replication plane of one server core.
#[derive(Debug, Default)]
pub(crate) struct ReplPlane {
  upstream_map: BTreeMap<TenantId, Upstream>,
}

impl ReplPlane {
  /// Builds an empty plane.
  #[inline]
  pub(crate) const fn new() -> Self {
    Self {
      upstream_map: BTreeMap::new(),
    }
  }

  /// Installs one already-started upstream for a tenant.
  pub(crate) fn set(
    &mut self,
    tenant_id: TenantId,
    host: String,
    port: u16,
    client: ReplicaClient,
  ) {
    self
      .upstream_map
      .insert(tenant_id, Upstream { host, port, client });
  }

  /// Drops the upstream of one tenant, reporting whether one existed.
  pub(crate) fn clear(&mut self, tenant_id: TenantId) -> bool {
    self.upstream_map.remove(&tenant_id).is_some()
  }

  /// Upstream configured by one tenant.
  #[inline]
  pub(crate) fn upstream(&self, tenant_id: TenantId) -> Option<&Upstream> {
    self.upstream_map.get(&tenant_id)
  }

  /// Whether one tenant is configured as a replica.
  #[inline]
  pub(crate) fn is_replica(&self, tenant_id: TenantId) -> bool {
    self.upstream_map.contains_key(&tenant_id)
  }
}

impl<B: KvClient + 'static, W: RemoteWake> ValkeyServer<B, W> {
  /// Serves `REPLICAOF <host> <port>` and its `SLAVEOF` alias.
  pub(crate) fn cmd_replicaof(
    &self,
    session: &ValkeySession,
    list: &CmdArgList<'_>,
    out: &mut LocalBufMut,
  ) -> Result<SessionControl> {
    let tenant_id = session.tenant_id();
    let arg_li = list.rest();
    if arg_li.len() == 2
      && arg_li[0].as_bytes().eq_ignore_ascii_case(b"NO")
      && arg_li[1].as_bytes().eq_ignore_ascii_case(b"ONE")
    {
      self.repl.borrow_mut().clear(tenant_id);
      put_ok(out)?;
      return Ok(SessionControl::Continue);
    }
    let [host_arg, port_arg] = arg_li else {
      put_err_msg(out, b"syntax error")?;
      return Ok(SessionControl::Continue);
    };
    let Some(host) = replica_host(host_arg) else {
      put_err_msg(out, b"invalid master host")?;
      return Ok(SessionControl::Continue);
    };
    let Some(port) = replica_port(port_arg) else {
      put_err_msg(out, b"invalid master port")?;
      return Ok(SessionControl::Continue);
    };
    let cfg = ReplicaCfg::new(host.as_str(), port, DEFAULT_PORT);
    let Ok(mut client) = ReplicaClient::new(cfg) else {
      put_err_msg(out, b"invalid master address")?;
      return Ok(SessionControl::Continue);
    };
    if client.start().is_err() {
      put_err_msg(out, b"replica link could not be started")?;
      return Ok(SessionControl::Continue);
    }
    self.repl.borrow_mut().set(tenant_id, host, port, client);
    put_ok(out)?;
    Ok(SessionControl::Continue)
  }

  /// Serves `ROLE` in the `master` or `slave` layout.
  pub(crate) fn cmd_role(
    &self,
    session: &ValkeySession,
    out: &mut LocalBufMut,
  ) -> Result<SessionControl> {
    let plane = self.repl.borrow();
    match plane.upstream(session.tenant_id()) {
      Some(upstream) => {
        let client = upstream.client();
        let state = match client.state() {
          ReplicaState::Stream => "connected",
          ReplicaState::Snapshot => "sync",
          _ => "connect",
        };
        put_array_len(out, Some(5))?;
        put_bulk(out, Some(b"slave"))?;
        put_bulk(out, Some(upstream.host().as_bytes()))?;
        put_integer(out, i64::from(upstream.port()))?;
        put_bulk(out, Some(state.as_bytes()))?;
        put_integer(out, clamp_i64(client.offset()))?;
      }
      None => {
        put_array_len(out, Some(3))?;
        put_bulk(out, Some(b"master"))?;
        put_integer(out, 0)?;
        put_array_len(out, Some(0))?;
      }
    }
    Ok(SessionControl::Continue)
  }

  /// Renders the `Replication` section of `INFO`.
  pub(crate) fn replication_info(&self, session: &ValkeySession) -> String {
    let tenant_id = session.tenant_id();
    let plane = self.repl.borrow();
    match plane.upstream(tenant_id) {
      Some(upstream) => {
        let client = upstream.client();
        let link = if upstream.is_linked() { "up" } else { "down" };
        let raw_repl_id = client.repl_id();
        let repl_id = if is_repl_id(raw_repl_id) {
          String::from_utf8_lossy(raw_repl_id).into_owned()
        } else {
          ZERO_REPL_ID.to_owned()
        };
        let progress = match client.state() {
          ReplicaState::Snapshot => 1,
          _ => 0,
        };
        format!(
          "role:slave\r\nmaster_host:{}\r\nmaster_port:{}\r\nmaster_link_status:{}\r\n\
           master_sync_in_progress:{}\r\nmaster_replid:{}\r\nmaster_repl_offset:{}\r\n\
           slave_repl_offset:{}\r\nconnected_slaves:0\r\n",
          upstream.host(),
          upstream.port(),
          link,
          progress,
          repl_id,
          client.offset(),
          client.offset()
        )
      }
      None => {
        "role:master\r\nconnected_slaves:0\r\nmaster_replid:0000000000000000000000000000000000000000\r\n\
         master_repl_offset:0\r\nslave_repl_offset:0\r\nmaster_sync_in_progress:0\r\n"
          .to_owned()
      }
    }
  }
}

/// Validates one upstream host argument.
fn replica_host(arg: &CmdArg<'_>) -> Option<String> {
  let raw = arg.as_bytes();
  if raw.is_empty() || raw.len() > MAX_REPLICA_HOST_BYTES {
    return None;
  }
  let host = from_utf8(raw).ok()?;
  if host
    .bytes()
    .any(|byte| byte.is_ascii_control() || byte == b' ')
  {
    return None;
  }
  Some(host.to_owned())
}

/// Parses one non-zero TCP port.
fn replica_port(arg: &CmdArg<'_>) -> Option<u16> {
  let text = from_utf8(arg.as_bytes()).ok()?;
  if text.is_empty() || !text.bytes().all(|byte| byte.is_ascii_digit()) {
    return None;
  }
  match text.parse::<u16>() {
    Ok(port) if port != 0 => Some(port),
    _ => None,
  }
}
