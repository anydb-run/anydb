//! Administration and introspection commands: `ACL`, `CLIENT`, `COMMAND`, `INFO`.

use core::{fmt::Write, str::from_utf8};

use anydb_base::AuthCredential;
use anydb_kv::KvClient;
use anydb_valkey_proto::{
  CmdArg, CommandArg, InfoArg, RespFrame, SubArg, encode, put_array_len, put_bulk, put_err_msg,
  put_integer, put_map_len, put_noauth, put_ok,
};
use hio_buf::LocalBufMut;
use hipstr::LocalHipStr;

use crate::{
  acl_category::{COMMAND_TABLE, CommandCategory},
  command::{SERVER_VERSION, SessionControl, clamp_i64, put_str},
  error::Result,
  server::ValkeyServer,
  session::{CLIENT_NAME_MAX_BYTE, ValkeySession},
};

impl<B: KvClient> ValkeyServer<B> {
  /// Serves `ACL SETUSER|DELUSER|LIST|WHOAMI|CAT`.
  pub(crate) async fn cmd_acl(
    &self,
    session: &mut ValkeySession,
    arg: SubArg<'_>,
    out: &mut LocalBufMut,
  ) -> Result<SessionControl> {
    let Some(identity) = session.identity.as_ref() else {
      put_noauth(out)?;
      return Ok(SessionControl::Continue);
    };
    let tenant_id = identity.tenant_id;
    let tenant_name = identity.tenant_name.as_str();
    if arg.sub.eq_ignore_ascii_case(b"WHOAMI") {
      put_bulk(out, Some(identity.role_name.as_str().as_bytes()))?;
    } else if arg.sub.eq_ignore_ascii_case(b"LIST") {
      if let Err(err) = self.sync_acl_if_stale(tenant_id, tenant_name, false).await {
        put_err_msg(out, err.to_string().as_bytes())?;
        return Ok(SessionControl::Continue);
      }
      let record_li = self.auth().user_li(tenant_name);
      put_array_len(out, Some(record_li.len()))?;
      for record in record_li {
        let line = record.policy.render(record.name.as_str(), record.enabled);
        put_bulk(out, Some(line.as_bytes()))?;
      }
    } else if arg.sub.eq_ignore_ascii_case(b"GETUSER") {
      if let Err(err) = self.sync_acl_if_stale(tenant_id, tenant_name, false).await {
        put_err_msg(out, err.to_string().as_bytes())?;
        return Ok(SessionControl::Continue);
      }
      let Some(name) = arg.arg_li.first() else {
        put_err_msg(out, b"wrong number of arguments")?;
        return Ok(SessionControl::Continue);
      };
      let Ok(name) = from_utf8(name.as_bytes()) else {
        put_err_msg(out, b"invalid user name")?;
        return Ok(SessionControl::Continue);
      };
      let Some(record) = self.auth().get_user(tenant_name, name) else {
        encode(&RespFrame::Null, session.version, out)?;
        return Ok(SessionControl::Continue);
      };
      let mut flag_li = vec![if record.enabled { "on" } else { "off" }];
      let mut pass_li = Vec::new();
      match &record.credential {
        Some(AuthCredential::None) => flag_li.push("nopass"),
        Some(AuthCredential::ValkeySha256(digest)) => pass_li.push(hex_sha256(digest)),
        _ => {}
      }
      let key_li = record.policy.key_pattern_li();
      let cmd_rules = record.policy.command_rules_str();
      put_map_len(out, session.version, Some(6))?;
      put_str(out, "flags")?;
      put_array_len(out, Some(flag_li.len()))?;
      for flag in flag_li {
        put_bulk(out, Some(flag.as_bytes()))?;
      }
      put_str(out, "passwords")?;
      put_array_len(out, Some(pass_li.len()))?;
      for pass in pass_li {
        put_bulk(out, Some(pass.as_bytes()))?;
      }
      put_str(out, "commands")?;
      put_bulk(out, Some(cmd_rules.as_bytes()))?;
      put_str(out, "keys")?;
      put_array_len(out, Some(key_li.len()))?;
      for pattern in key_li {
        put_bulk(out, Some(pattern.as_bytes()))?;
      }
      let channel_li = record.policy.channel_pattern_li();
      put_str(out, "channels")?;
      put_array_len(out, Some(channel_li.len()))?;
      for pattern in channel_li {
        put_bulk(out, Some(pattern.as_bytes()))?;
      }
      put_str(out, "selectors")?;
      put_array_len(out, Some(0))?;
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
      if let Err(err) = self
        .apply_acl_set_user(tenant_id, tenant_name, name, &clause_li)
        .await
      {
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
      match self
        .apply_acl_del_user_li(tenant_id, tenant_name, arg.arg_li)
        .await
      {
        Ok(removed) => put_integer(out, clamp_i64(removed))?,
        Err(err) => put_err_msg(out, err.to_string().as_bytes())?,
      }
    } else {
      put_err_msg(out, b"unknown ACL subcommand")?;
    }
    Ok(SessionControl::Continue)
  }

  /// Serves `CLIENT SETNAME|GETNAME|ID|LIST|KILL`.
  pub(crate) fn cmd_client(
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
      match client_kill_target(arg.arg_li) {
        Some(KillTarget::Id(id)) => {
          if id == session.client_id {
            put_integer(out, 1)?;
            return Ok(SessionControl::Close);
          }
          let killed = self.kill_session_by_id(id);
          put_integer(out, clamp_i64(killed))?;
        }
        Some(KillTarget::User { user, skip_me }) => {
          let Ok(user_name) = from_utf8(user) else {
            put_integer(out, 0)?;
            return Ok(SessionControl::Continue);
          };
          let tenant_name = session
            .identity
            .as_ref()
            .map_or("", |identity| identity.tenant_name.as_str());
          let skip_id = if skip_me {
            Some(session.client_id)
          } else {
            None
          };
          // With `SKIPME NO` the active table already holds this session, so
          // `kill_session_by_user` aborts, removes and counts it exactly once.
          // Adding it again would report `2` for a self-kill.
          let killed = self.kill_session_by_user(tenant_name, user_name, skip_id);
          let self_match = !skip_me
            && session
              .identity
              .as_ref()
              .is_some_and(|identity| identity.role_name.as_str() == user_name);
          put_integer(out, clamp_i64(killed))?;
          if self_match {
            return Ok(SessionControl::Close);
          }
        }
        None => {
          put_err_msg(out, b"syntax error")?;
        }
      }
    } else {
      put_err_msg(out, b"unknown CLIENT subcommand")?;
    }
    Ok(SessionControl::Continue)
  }

  /// Serves `COMMAND [DOCS|INFO|COUNT]`.
  pub(crate) fn cmd_command(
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
  pub(crate) fn cmd_info(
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
    let replication = self.replication_info(session);
    let text = format!(
      "# Server\r\nredis_version:{SERVER_VERSION}\r\nvalkey_version:{SERVER_VERSION}\r\nresp:{resp}\r\n\
       # Clients\r\nconnected_clients:1\r\nblocked_clients:0\r\n\
       # Memory\r\nused_memory:0\r\n\
       # Persistence\r\nloading:0\r\n\
       # Stats\r\ntotal_connections_received:1\r\ntotal_commands_processed:1\r\n\
       # Replication\r\n{replication}\
       # CPU\r\nused_cpu_sys:0.0\r\nused_cpu_user:0.0\r\n\
       # Keyspace\r\ndb{}:keys=0,expires=0,avg_ttl=0\r\n\
       # Users\r\nuser:{name}\r\n",
      session.db_id.get()
    );
    put_bulk(out, Some(text.as_bytes()))?;
    Ok(SessionControl::Continue)
  }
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
pub(crate) fn set_client_name(session: &mut ValkeySession, raw: &[u8]) -> bool {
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

enum KillTarget<'a> {
  Id(u64),
  User { user: &'a [u8], skip_me: bool },
}

/// Parses `CLIENT KILL` arguments (`<id>`, `ID <id>`, or `USER <user> [SKIPME yes|no]`).
fn client_kill_target<'a>(arg_li: &'a [CmdArg<'a>]) -> Option<KillTarget<'a>> {
  if let [id] = arg_li {
    return parse_u64(id.as_bytes()).map(KillTarget::Id);
  }
  let mut id_target = None;
  let mut user_target = None;
  let mut skip_me = true;
  let mut idx = 0_usize;
  if !arg_li.len().is_multiple_of(2) || arg_li.is_empty() {
    return None;
  }
  while idx < arg_li.len() {
    let key = arg_li[idx].as_bytes();
    let val = arg_li[idx + 1].as_bytes();
    if key.eq_ignore_ascii_case(b"ID") {
      id_target = Some(parse_u64(val)?);
    } else if key.eq_ignore_ascii_case(b"USER") {
      user_target = Some(val);
    } else if key.eq_ignore_ascii_case(b"SKIPME") {
      if val.eq_ignore_ascii_case(b"NO") {
        skip_me = false;
      } else if val.eq_ignore_ascii_case(b"YES") {
        skip_me = true;
      } else {
        return None;
      }
    } else {
      return None;
    }
    idx += 2;
  }
  if let Some(id) = id_target {
    Some(KillTarget::Id(id))
  } else {
    user_target.map(|user| KillTarget::User { user, skip_me })
  }
}

/// Formats one 32-byte SHA-256 digest as lowercase hex.
fn hex_sha256(digest: &[u8; 32]) -> String {
  let mut hex = String::with_capacity(64);
  for byte in digest {
    let _ = write!(hex, "{byte:02x}");
  }
  hex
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
