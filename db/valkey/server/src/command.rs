//! RESP command dispatch over one authenticated or pending Valkey session.
//!
//! The connection and introspection commands (`HELLO`, `AUTH`, `SELECT`,
//! `PING`, `ACL`, `CLIENT`, `COMMAND`, `INFO`) are served here. Every other
//! command passes through the compiled [`AclPolicy`] first, so a key-pattern or
//! command-category denial yields `-NOPERM` before the storage wave sees it.

use core::{str::from_utf8, time::Duration};
use std::time::Instant;

use anydb_base::{AuthCredential, EngineKind, TimeoutBudget};
use anydb_engine_spi::{EngineAuthSpi, EngineLoginReq};
use anydb_valkey_proto::{
  AuthArg, CmdArg, CmdArgList, CommandArg, CoreCmd, ErrReply, Error as ProtoError, HelloArg,
  InfoArg, SubArg, put_array_len, put_bulk, put_err_code, put_err_msg, put_err_reply, put_integer,
  put_map_len, put_noauth, put_noperm, put_ok, put_pong,
};
use hio_buf::LocalBufMut;
use hio_sync::AbortToken;
use hipstr::LocalHipStr;

use crate::{
  acl_category::{COMMAND_TABLE, CommandCategory, command_category_li},
  auth::{constant_time_eq, sha256},
  error::Result,
  server::ValkeyServer,
  session::{CLIENT_NAME_MAX_BYTE, ValkeySession},
};

/// Bound on one `AUTH` lookup.
const AUTH_TIMEOUT: Duration = Duration::from_secs(5);
/// Server version reported by `HELLO` and `INFO`.
const SERVER_VERSION: &str = "9.0.0";

/// How the active session loop continues after one command.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SessionControl {
  /// Keep the connection open.
  Continue,
  /// Close the connection after the reply is written.
  Close,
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

impl ValkeyServer {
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
    let Some(name) = list.name() else {
      return Ok(SessionControl::Continue);
    };
    if name.eq_ignore_ascii_case(b"QUIT") {
      put_ok(out)?;
      return Ok(SessionControl::Close);
    }
    if name.eq_ignore_ascii_case(b"ECHO") {
      match list.rest() {
        [msg] => put_bulk(out, Some(msg.as_bytes()))?,
        _ => put_err_msg(out, b"wrong number of arguments")?,
      }
      return Ok(SessionControl::Continue);
    }
    let started = Instant::now();
    let control = match list.parse_core() {
      Ok(CoreCmd::Hello(arg)) => self.cmd_hello(session, arg, out, abort).await?,
      Ok(CoreCmd::Ping(arg)) => {
        match arg.msg {
          Some(msg) => put_bulk(out, Some(msg))?,
          None => put_pong(out)?,
        }
        SessionControl::Continue
      }
      Ok(CoreCmd::Auth(arg)) => self.cmd_auth(session, arg, out, abort).await?,
      Ok(CoreCmd::Select(arg)) => {
        session.select(arg.db);
        put_ok(out)?;
        SessionControl::Continue
      }
      Ok(CoreCmd::Acl(arg)) => self.cmd_acl(session, arg, out)?,
      Ok(CoreCmd::Client(arg)) => self.cmd_client(session, arg, out)?,
      Ok(CoreCmd::Command(arg)) => self.cmd_command(session, arg, out)?,
      Ok(CoreCmd::Info(arg)) => self.cmd_info(session, arg, out)?,
      Ok(CoreCmd::Other) => self.cmd_other(session, name, &list, out)?,
      Err(err) => {
        put_parse_error(out, name, &err)?;
        SessionControl::Continue
      }
    };
    let category_li = command_category_li(name);
    let read_op = u64::from(category_li.contains(&CommandCategory::Read));
    let write_op = u64::from(
      category_li.contains(&CommandCategory::Write)
        || category_li.contains(&CommandCategory::Dangerous),
    );
    let cpu_us = u64::try_from(started.elapsed().as_micros()).unwrap_or(u64::MAX);
    session.add_usage(0, read_op, write_op, cpu_us);
    Ok(control)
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
      if !self.do_auth(session, spec, out, abort).await? {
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
    put_str(out, "master")?;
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
    if self.do_auth(session, spec, out, abort).await? {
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
    if spec.user.is_empty() {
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
    let Ok(lookup) = self
      .auth()
      .resolve_with_host(&req, peer_host.as_deref(), budget, abort)
      .await
    else {
      put_wrongpass(out)?;
      return Ok(false);
    };
    if !verify_credential(&lookup.credential, spec.password) {
      put_wrongpass(out)?;
      return Ok(false);
    }
    if let Some(old) = session.lease.take() {
      let _ = self.auth().release_conn_lease(old).await;
    }
    if session.driver_id != 0 {
      self.release_guard(session.driver_id).await;
    }
    let Ok(lease) = self
      .auth()
      .acquire_conn_lease(&lookup, TimeoutBudget::empty(), abort)
      .await
    else {
      put_err_msg(out, b"max number of clients reached")?;
      return Ok(false);
    };
    session.authenticate(lookup);
    session.lease = Some(lease);
    Ok(true)
  }

  /// Serves `ACL SETUSER|DELUSER|LIST|WHOAMI|CAT`.
  fn cmd_acl(
    &self,
    session: &mut ValkeySession,
    arg: SubArg<'_>,
    out: &mut LocalBufMut,
  ) -> Result<SessionControl> {
    let Some(identity) = session.identity.as_ref() else {
      put_noauth(out)?;
      return Ok(SessionControl::Continue);
    };
    let tenant_name = identity.tenant_name.as_str();
    if arg.sub.eq_ignore_ascii_case(b"WHOAMI") {
      put_bulk(out, Some(identity.role_name.as_str().as_bytes()))?;
    } else if arg.sub.eq_ignore_ascii_case(b"LIST") {
      let record_li = self.auth().user_li(tenant_name);
      put_array_len(out, Some(record_li.len()))?;
      for record in record_li {
        let line = record.policy.render(record.name.as_str(), record.enabled);
        put_bulk(out, Some(line.as_bytes()))?;
      }
    } else if arg.sub.eq_ignore_ascii_case(b"CAT") {
      match arg.arg_li.first() {
        Some(category_arg) => {
          let Some(category) = CommandCategory::from_name(category_arg.as_bytes()) else {
            put_err_msg(out, b"unknown command category")?;
            return Ok(SessionControl::Continue);
          };
          let command_li = category.command_li();
          put_array_len(out, Some(command_li.len()))?;
          for command in command_li {
            put_bulk(out, Some(command.as_bytes()))?;
          }
        }
        None => {
          put_array_len(out, Some(CommandCategory::ALL.len()))?;
          for category in CommandCategory::ALL {
            put_bulk(out, Some(category.name().as_bytes()))?;
          }
        }
      }
    } else if arg.sub.eq_ignore_ascii_case(b"SETUSER") {
      let Some(name) = arg.arg_li.first() else {
        put_err_msg(out, b"wrong number of arguments")?;
        return Ok(SessionControl::Continue);
      };
      let Some(name) = protocol_text(name.as_bytes(), CLIENT_NAME_MAX_BYTE) else {
        put_err_msg(out, b"invalid user name")?;
        return Ok(SessionControl::Continue);
      };
      let clause_li: Vec<Vec<u8>> = arg
        .arg_li
        .iter()
        .skip(1)
        .map(|clause| clause.as_bytes().to_vec())
        .collect();
      if let Err(err) = self.auth().set_user(tenant_name, name, &clause_li) {
        put_err_msg(out, err.to_string().as_bytes())?;
      } else {
        let is_self = session
          .identity
          .as_ref()
          .is_some_and(|identity| identity.role_name.as_str() == name);
        if is_self && let Some(record) = self.auth().user(tenant_name, name) {
          session.policy = record.policy;
        }
        put_ok(out)?;
      }
    } else if arg.sub.eq_ignore_ascii_case(b"DELUSER") {
      let mut removed = 0_u64;
      for name in arg.arg_li {
        if let Ok(name) = from_utf8(name.as_bytes())
          && self.auth().del_user(tenant_name, name)
        {
          removed = removed.saturating_add(1);
        }
      }
      put_integer(out, clamp_i64(removed))?;
    } else {
      put_err_msg(out, b"unknown ACL subcommand")?;
    }
    Ok(SessionControl::Continue)
  }

  /// Serves `CLIENT SETNAME|GETNAME|ID|LIST|KILL`.
  fn cmd_client(
    &self,
    session: &mut ValkeySession,
    arg: SubArg<'_>,
    out: &mut LocalBufMut,
  ) -> Result<SessionControl> {
    if arg.sub.eq_ignore_ascii_case(b"SETNAME") {
      let Some(name) = arg.arg_li.first() else {
        put_err_msg(out, b"wrong number of arguments")?;
        return Ok(SessionControl::Continue);
      };
      if set_client_name(session, name.as_bytes()) {
        put_ok(out)?;
      } else {
        put_err_msg(out, b"invalid client name")?;
      }
    } else if arg.sub.eq_ignore_ascii_case(b"GETNAME") {
      put_bulk(
        out,
        session
          .client_name
          .as_ref()
          .map(|name| name.as_str().as_bytes()),
      )?;
    } else if arg.sub.eq_ignore_ascii_case(b"ID") {
      put_integer(out, clamp_i64(session.client_id))?;
    } else if arg.sub.eq_ignore_ascii_case(b"LIST") {
      let line = client_line(session);
      put_bulk(out, Some(line.as_bytes()))?;
    } else if arg.sub.eq_ignore_ascii_case(b"KILL") {
      let Some(id) = client_kill_id(arg.arg_li) else {
        put_err_msg(out, b"syntax error")?;
        return Ok(SessionControl::Continue);
      };
      if id == session.client_id {
        put_integer(out, 1)?;
        return Ok(SessionControl::Close);
      }
      put_integer(out, 0)?;
    } else {
      put_err_msg(out, b"unknown CLIENT subcommand")?;
    }
    Ok(SessionControl::Continue)
  }

  /// Serves `COMMAND [DOCS|INFO|COUNT]`.
  fn cmd_command(
    &self,
    session: &ValkeySession,
    arg: CommandArg<'_>,
    out: &mut LocalBufMut,
  ) -> Result<SessionControl> {
    match arg.sub {
      Some(sub) if sub.eq_ignore_ascii_case(b"COUNT") => {
        put_integer(out, clamp_i64(COMMAND_TABLE.len() as u64))?;
      }
      Some(sub) if sub.eq_ignore_ascii_case(b"DOCS") => {
        let name_li: Vec<&[u8]> = arg.arg_li.iter().map(CmdArg::as_bytes).collect();
        put_map_len(out, session.version, Some(name_li.len()))?;
        for name in name_li {
          put_bulk(out, Some(name))?;
          put_map_len(out, session.version, Some(2))?;
          put_str(out, "summary")?;
          put_bulk(out, Some(b"anydb valkey command"))?;
          put_str(out, "since")?;
          put_str(out, SERVER_VERSION)?;
        }
      }
      Some(sub) if sub.eq_ignore_ascii_case(b"INFO") => {
        let name_li: Vec<&[u8]> = arg.arg_li.iter().map(CmdArg::as_bytes).collect();
        let entry_li: Vec<(&str, &[CommandCategory])> = if name_li.is_empty() {
          COMMAND_TABLE.to_vec()
        } else {
          COMMAND_TABLE
            .iter()
            .copied()
            .filter(|(name, _)| {
              name_li
                .iter()
                .any(|wanted| wanted.eq_ignore_ascii_case(name.as_bytes()))
            })
            .collect()
        };
        put_array_len(out, Some(entry_li.len()))?;
        for (name, _) in entry_li {
          put_command_entry(out, name)?;
        }
      }
      Some(_) => {
        put_array_len(out, Some(0))?;
      }
      None => {
        put_array_len(out, Some(COMMAND_TABLE.len()))?;
        for (name, _) in COMMAND_TABLE {
          put_command_entry(out, name)?;
        }
      }
    }
    Ok(SessionControl::Continue)
  }

  /// Serves `INFO [section ...]`.
  fn cmd_info(
    &self,
    session: &ValkeySession,
    _arg: InfoArg<'_>,
    out: &mut LocalBufMut,
  ) -> Result<SessionControl> {
    let name = session
      .identity
      .as_ref()
      .map_or("default", |identity| identity.role_name.as_str());
    let resp = session.version.hello_ver();
    let text = format!(
      "# Server\r\nredis_version:{SERVER_VERSION}\r\nvalkey_version:{SERVER_VERSION}\r\nresp:{resp}\r\n\
       # Clients\r\nconnected_clients:1\r\nblocked_clients:0\r\n\
       # Memory\r\nused_memory:0\r\n\
       # Persistence\r\nloading:0\r\n\
       # Stats\r\ntotal_connections_received:1\r\ntotal_commands_processed:1\r\n\
       # Replication\r\nrole:master\r\nconnected_slaves:0\r\n\
       # CPU\r\nused_cpu_sys:0.0\r\nused_cpu_user:0.0\r\n\
       # Keyspace\r\ndb{}:keys=0,expires=0,avg_ttl=0\r\n\
       # Users\r\nuser:{name}\r\n",
      session.db_id.get()
    );
    put_bulk(out, Some(text.as_bytes()))?;
    Ok(SessionControl::Continue)
  }

  /// Serves every command outside the core connection and introspection set.
  fn cmd_other(
    &self,
    session: &ValkeySession,
    name: &[u8],
    list: &CmdArgList<'_>,
    out: &mut LocalBufMut,
  ) -> Result<SessionControl> {
    if !session.policy.allows_command(name) {
      put_noperm_reply(out, name)?;
      return Ok(SessionControl::Continue);
    }
    if let Some((start, end)) = key_span(name) {
      let arg_li = list.arg_li();
      let stop = if end == usize::MAX {
        arg_li.len()
      } else {
        end.saturating_add(1).min(arg_li.len())
      };
      for idx in start..stop {
        if let Some(arg) = arg_li.get(idx)
          && !session.policy.allows_key(arg.as_bytes())
        {
          put_noperm_reply(out, name)?;
          return Ok(SessionControl::Continue);
        }
      }
    }
    put_err_msg(out, b"unknown command")?;
    Ok(SessionControl::Continue)
  }
}

/// Writes one bulk string from a static string.
fn put_str(out: &mut LocalBufMut, raw: &str) -> Result<()> {
  put_bulk(out, Some(raw.as_bytes()))?;
  Ok(())
}

/// Writes `-WRONGPASS invalid username-password pair or user is disabled.`.
fn put_wrongpass(out: &mut LocalBufMut) -> Result<()> {
  put_err_code(
    out,
    b"WRONGPASS",
    b"invalid username-password pair or user is disabled.",
  )?;
  Ok(())
}

/// Writes `-NOPERM this user has no permissions to run the '<name>' command`.
fn put_noperm_reply(out: &mut LocalBufMut, name: &[u8]) -> Result<()> {
  let mut msg = Vec::with_capacity(name.len() + 48);
  msg.extend_from_slice(b"this user has no permissions to run the '");
  msg.extend_from_slice(name);
  msg.extend_from_slice(b"' command");
  put_noperm(out, &msg)?;
  Ok(())
}

/// Writes the RESP error of one malformed core command.
fn put_parse_error(out: &mut LocalBufMut, name: &[u8], err: &ProtoError) -> Result<()> {
  match err {
    ProtoError::ProtoVersion => put_err_reply(out, ErrReply::NoProto)?,
    ProtoError::Arity => {
      let mut msg = Vec::with_capacity(name.len() + 40);
      msg.extend_from_slice(b"wrong number of arguments for '");
      msg.extend_from_slice(name);
      msg.extend_from_slice(b"' command");
      put_err_msg(out, &msg)?;
    }
    ProtoError::Inline | ProtoError::InlineTooLong => {
      put_err_msg(out, b"Protocol error")?;
    }
    _ => put_err_msg(out, b"syntax error")?,
  }
  Ok(())
}

/// Writes one `COMMAND` catalogue entry.
fn put_command_entry(out: &mut LocalBufMut, name: &str) -> Result<()> {
  put_array_len(out, Some(6))?;
  put_bulk(out, Some(name.as_bytes()))?;
  put_integer(out, -1)?;
  put_array_len(out, Some(0))?;
  put_integer(out, 0)?;
  put_integer(out, 0)?;
  put_integer(out, 0)?;
  Ok(())
}

/// Stores one validated client name.
fn set_client_name(session: &mut ValkeySession, raw: &[u8]) -> bool {
  let Some(name) = protocol_text(raw, CLIENT_NAME_MAX_BYTE) else {
    return false;
  };
  session.client_name = Some(LocalHipStr::from(name.to_owned()));
  true
}

/// Renders the `CLIENT LIST` line of one session.
fn client_line(session: &ValkeySession) -> String {
  let name = session.client_name.as_ref().map_or("", LocalHipStr::as_str);
  let identity = session
    .identity
    .as_ref()
    .map_or("default", |identity| identity.role_name.as_str());
  format!(
    "id={} name={} user={} db={} resp={} flags=N",
    session.client_id,
    name,
    identity,
    session.db_id.get(),
    session.version.hello_ver()
  )
}

/// Parses the identifier of one `CLIENT KILL` invocation.
fn client_kill_id(arg_li: &[CmdArg<'_>]) -> Option<u64> {
  match arg_li {
    [id] => parse_u64(id.as_bytes()),
    [filter, id] if filter.as_bytes().eq_ignore_ascii_case(b"ID") => parse_u64(id.as_bytes()),
    _ => None,
  }
}

/// Parses a strict decimal `u64`.
fn parse_u64(raw: &[u8]) -> Option<u64> {
  if raw.is_empty() {
    return None;
  }
  let mut value = 0_u64;
  for byte in raw {
    if !byte.is_ascii_digit() {
      return None;
    }
    value = value
      .checked_mul(10)
      .and_then(|acc| acc.checked_add(u64::from(byte - b'0')))?;
  }
  Some(value)
}

/// Validates one printable protocol token.
fn protocol_text(raw: &[u8], max: usize) -> Option<&str> {
  if raw.is_empty() || raw.len() > max {
    return None;
  }
  if raw.iter().any(|byte| *byte < 0x21 || *byte > 0x7e) {
    return None;
  }
  from_utf8(raw).ok()
}

/// Key argument span of one data command, or `None` when it has no key.
fn key_span(name: &[u8]) -> Option<(usize, usize)> {
  if name.eq_ignore_ascii_case(b"MGET")
    || name.eq_ignore_ascii_case(b"DEL")
    || name.eq_ignore_ascii_case(b"UNLINK")
    || name.eq_ignore_ascii_case(b"EXISTS")
    || name.eq_ignore_ascii_case(b"SDIFF")
    || name.eq_ignore_ascii_case(b"SINTER")
    || name.eq_ignore_ascii_case(b"SUNION")
    || name.eq_ignore_ascii_case(b"PFCOUNT")
    || name.eq_ignore_ascii_case(b"WATCH")
  {
    return Some((1, usize::MAX));
  }
  if name.eq_ignore_ascii_case(b"RENAME")
    || name.eq_ignore_ascii_case(b"RENAMENX")
    || name.eq_ignore_ascii_case(b"SMOVE")
    || name.eq_ignore_ascii_case(b"LMOVE")
    || name.eq_ignore_ascii_case(b"COPY")
    || name.eq_ignore_ascii_case(b"ZRANGESTORE")
  {
    return Some((1, 2));
  }
  if command_category_li(name).contains(&CommandCategory::KeySpace) {
    return Some((1, 1));
  }
  None
}

/// Verifies one password against the stored Valkey verifier.
fn verify_credential(credential: &AuthCredential, password: &[u8]) -> bool {
  match credential {
    AuthCredential::None => true,
    AuthCredential::ValkeySha256(stored) => constant_time_eq(&sha256(password), stored),
    _ => false,
  }
}

/// Clamps one unsigned counter into the RESP integer range.
fn clamp_i64(raw: u64) -> i64 {
  i64::try_from(raw).unwrap_or(i64::MAX)
}
