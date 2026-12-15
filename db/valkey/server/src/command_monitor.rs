//! `MONITOR` command stream.
//!
//! One worker core keeps the monitoring sessions of its own listeners. Every
//! command that core serves is formatted like the upstream monitor line and
//! appended to the outbox of each monitoring session; the owner connection
//! drains its own outbox, so a monitor never blocks the command that produced
//! the line. The registry is per-core and an entry disappears with its
//! session, so no cross-node state exists.

use core::cell::RefCell;
use std::{collections::VecDeque, rc::Rc};

use anydb_base::TenantId;
use anydb_kv::{GcPd, KvClient};
use anydb_valkey_proto::{CmdArg, CmdFlags, command_spec, command_spec_sub, put_ok, put_simple};
use hio::r#trait::RemoteWake;
use hio_buf::LocalBufMut;
use hio_sync::Notify;
use itoa::Buffer;

use crate::{
  cmd_table::{RouteFlag, RouteKind, resolve},
  command::SessionControl,
  error::Result,
  server::ValkeyServer,
  session::ValkeySession,
};

/// Largest number of lines buffered for one monitoring client.
pub const MONITOR_PENDING_MAX_LINE: usize = 1024;

/// Out-of-band stream state of one monitoring session.
pub(crate) struct MonitorState {
  /// Buffered monitor lines not yet written to the socket.
  outbox: Rc<RefCell<VecDeque<Vec<u8>>>>,
  /// Wake signal shared with the parked active loop of this session.
  wake: Rc<Notify>,
  /// Per-core registry owning this subscription.
  hub: Rc<RefCell<MonitorHub>>,
  /// Wire client identifier used as the registry key.
  client_id: u64,
  /// Tenant of the authenticated identity that owns this subscription.
  tenant_id: TenantId,
}

impl MonitorState {
  /// Registers one monitoring session with the per-core hub.
  fn register(hub: Rc<RefCell<MonitorHub>>, client_id: u64, tenant_id: TenantId) -> Self {
    let outbox = Rc::new(RefCell::new(VecDeque::new()));
    let wake = Rc::new(Notify::new());
    hub.borrow_mut().subscribe(MonitorSub {
      client_id,
      tenant_id,
      outbox: Rc::clone(&outbox),
      wake: Rc::clone(&wake),
    });
    Self {
      outbox,
      wake,
      hub,
      client_id,
      tenant_id,
    }
  }

  /// Wake signal used by the active loop to flush pending lines.
  #[inline]
  pub(crate) fn wake(&self) -> &Notify {
    &self.wake
  }

  /// Rebinds the subscription to the tenant of a re-authenticated identity.
  pub(crate) fn set_tenant(&mut self, tenant_id: TenantId) {
    if self.tenant_id == tenant_id {
      return;
    }
    self.tenant_id = tenant_id;
    if let Ok(mut hub) = self.hub.try_borrow_mut() {
      hub.set_tenant(self.client_id, tenant_id);
    }
  }

  /// Appends every buffered line to `out` as a simple string reply.
  ///
  /// # Errors
  ///
  /// Returns a reply-encoding failure.
  pub(crate) fn drain(&self, out: &mut LocalBufMut) -> Result<()> {
    let line_li: Vec<Vec<u8>> = self.outbox.borrow_mut().drain(..).collect();
    for line in line_li {
      put_simple(out, &line)?;
    }
    Ok(())
  }
}

impl Drop for MonitorState {
  fn drop(&mut self) {
    if let Ok(mut hub) = self.hub.try_borrow_mut() {
      hub.unsubscribe(self.client_id);
    }
  }
}

/// One registered monitoring session of this core.
struct MonitorSub {
  /// Wire client identifier.
  client_id: u64,
  /// Tenant whose commands this subscription may observe.
  tenant_id: TenantId,
  /// Buffered lines shared with the session.
  outbox: Rc<RefCell<VecDeque<Vec<u8>>>>,
  /// Wake signal shared with the session.
  wake: Rc<Notify>,
}

/// Per-core registry of monitoring sessions.
#[derive(Default)]
pub(crate) struct MonitorHub {
  sub_li: Vec<MonitorSub>,
}

impl MonitorHub {
  /// Builds an empty registry.
  pub(crate) fn new() -> Self {
    Self::default()
  }

  /// Registers one monitoring session.
  fn subscribe(&mut self, sub: MonitorSub) {
    if self
      .sub_li
      .iter()
      .any(|held| held.client_id == sub.client_id)
    {
      return;
    }
    self.sub_li.push(sub);
  }

  /// Removes one monitoring session.
  fn unsubscribe(&mut self, client_id: u64) {
    self.sub_li.retain(|sub| sub.client_id != client_id);
  }

  /// Rebinds one subscription to another tenant.
  fn set_tenant(&mut self, client_id: u64, tenant_id: TenantId) {
    if let Some(sub) = self
      .sub_li
      .iter_mut()
      .find(|sub| sub.client_id == client_id)
    {
      sub.tenant_id = tenant_id;
    }
  }

  /// Whether no session is monitoring this core.
  #[inline]
  pub(crate) fn is_empty(&self) -> bool {
    self.sub_li.is_empty()
  }

  /// Delivers one formatted line to every monitoring session of `tenant_id`.
  fn broadcast(&self, tenant_id: TenantId, line: &[u8]) {
    for sub in self.sub_li.iter().filter(|sub| sub.tenant_id == tenant_id) {
      let mut outbox = sub.outbox.borrow_mut();
      if outbox.len() >= MONITOR_PENDING_MAX_LINE {
        // A monitor that cannot keep up loses the oldest line instead of
        // growing this core's memory without bound.
        outbox.pop_front();
      }
      outbox.push_back(line.to_vec());
      sub.wake.notify_one();
    }
  }
}

impl<B: KvClient + 'static, W: RemoteWake, P: GcPd + Clone + 'static> ValkeyServer<B, W, P> {
  /// Serves `MONITOR`.
  pub(crate) fn cmd_monitor(
    &self,
    session: &mut ValkeySession,
    out: &mut LocalBufMut,
  ) -> Result<SessionControl> {
    if session.monitor.is_none() {
      session.monitor = Some(MonitorState::register(
        Rc::clone(&self.monitor),
        session.client_id,
        session.tenant_id(),
      ));
    }
    put_ok(out)?;
    Ok(SessionControl::Continue)
  }

  /// Pushes one command of this core to every monitoring session.
  pub(crate) fn monitor_feed(&self, session: &ValkeySession, arg_li: &[CmdArg<'_>]) {
    if self.monitor.borrow().is_empty() {
      return;
    }
    let Some(name) = arg_li.first().map(CmdArg::as_bytes) else {
      return;
    };
    if skip_monitor(name, arg_li) {
      return;
    }
    let Some(line) = monitor_line(session, arg_li) else {
      return;
    };
    self.monitor.borrow().broadcast(session.tenant_id(), &line);
  }

  /// Resolves when the session or its core receives a monitor line.
  pub(crate) async fn await_monitor(&self, session: &ValkeySession) {
    if let Some(monitor) = &session.monitor {
      monitor.wake().notified().await;
    }
  }
}

/// Whether one command is hidden from the monitor stream.
fn skip_monitor(name: &[u8], arg_li: &[CmdArg<'_>]) -> bool {
  if resolve(name).is_some_and(|route| route.flag.contains(RouteFlag::LOG_IN)) {
    return true;
  }
  if command_spec(name).is_some_and(|spec| spec.command_flag.contains(CmdFlags::CMD_SKIP_MONITOR)) {
    return true;
  }
  let sub = arg_li.get(1).map(CmdArg::as_bytes);
  if let Some(spec) = sub.and_then(|sub| command_spec_sub(name, sub))
    && spec.command_flag.contains(CmdFlags::CMD_SKIP_MONITOR)
  {
    return true;
  }
  // Credential-bearing rewrites would expose a plaintext password or a new
  // verifier to every monitor of the tenant, so the whole line is suppressed.
  let sub_is = |want: &[u8]| sub.is_some_and(|sub| sub.eq_ignore_ascii_case(want));
  match resolve(name).map(|route| route.kind) {
    Some(RouteKind::Core) if name.eq_ignore_ascii_case(b"ACL") => {
      return sub_is(b"SETUSER") || sub_is(b"DELUSER");
    }
    Some(RouteKind::Core) if name.eq_ignore_ascii_case(b"CONFIG") => {
      return sub_is(b"SET")
        && arg_li
          .iter()
          .skip(2)
          .any(|arg| is_credential_key(arg.as_bytes()));
    }
    _ => {}
  }
  false
}

/// Whether one `CONFIG SET` key carries an authentication secret.
fn is_credential_key(raw: &[u8]) -> bool {
  [
    b"requirepass".as_slice(),
    b"masterauth",
    b"aclfile",
    b"tls-key-file-pass",
  ]
  .iter()
  .any(|name| raw.eq_ignore_ascii_case(name))
}

/// Formats one monitor line from the executor's cached wall clock.
fn monitor_line(session: &ValkeySession, arg_li: &[CmdArg<'_>]) -> Option<Vec<u8>> {
  let now_us = u64::try_from(anydb_base::now_us()).unwrap_or(u64::MAX);
  let mut line =
    Vec::with_capacity(64 + arg_li.iter().map(|arg| arg.as_bytes().len()).sum::<usize>());
  let mut sec_buf = Buffer::new();
  line.extend_from_slice(sec_buf.format(now_us / 1_000_000).as_bytes());
  line.push(b'.');
  let mut usec_buf = Buffer::new();
  let usec = usec_buf.format(now_us % 1_000_000).as_bytes();
  let padding = 6_usize.saturating_sub(usec.len());
  line.resize(line.len() + padding, b'0');
  line.extend_from_slice(usec);
  line.extend_from_slice(b" [");
  let mut db_buf = Buffer::new();
  line.extend_from_slice(db_buf.format(session.db_id.get()).as_bytes());
  line.push(b' ');
  match session.peer {
    Some(peer) => line.extend_from_slice(peer.to_string().as_bytes()),
    None => line.extend_from_slice(b"unknown"),
  }
  line.extend_from_slice(b"]");
  for arg in arg_li {
    line.push(b' ');
    quote_arg(&mut line, arg.as_bytes());
  }
  Some(line)
}

/// Appends one argument quoted like the upstream monitor formatter.
fn quote_arg(out: &mut Vec<u8>, raw: &[u8]) {
  out.push(b'"');
  for &byte in raw {
    match byte {
      b'\\' => out.extend_from_slice(b"\\\\"),
      b'"' => out.extend_from_slice(b"\\\""),
      b'\n' => out.extend_from_slice(b"\\n"),
      b'\r' => out.extend_from_slice(b"\\r"),
      b'\t' => out.extend_from_slice(b"\\t"),
      0x07 => out.extend_from_slice(b"\\a"),
      0x08 => out.extend_from_slice(b"\\b"),
      0x20..=0x7e => out.push(byte),
      _ => {
        out.extend_from_slice(b"\\x");
        out.push(hex_digit(byte >> 4));
        out.push(hex_digit(byte & 0x0f));
      }
    }
  }
  out.push(b'"');
}

/// Lowercase hexadecimal digit of one nibble.
fn hex_digit(nibble: u8) -> u8 {
  match nibble {
    0..=9 => b'0' + nibble,
    _ => b'a' + (nibble - 10),
  }
}
