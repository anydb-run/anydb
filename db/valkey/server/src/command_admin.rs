//! Administration and introspection commands: `ACL`, `CLIENT`, `COMMAND`, `INFO`.

use core::{fmt::Write, str::from_utf8};

use anydb_base::{AuthCredential, DatabaseId};
use anydb_kv::KvClient;
use anydb_valkey_proto::{
  COMMAND_SPEC_TABLE, CmdArg, CmdFlags, CommandArg, CommandSpec, InfoArg, KeyBeginSearch, KeyFind,
  RespFrame, SubArg, command_spec, encode, put_array_len, put_bulk, put_err_msg, put_integer,
  put_map_len, put_noauth, put_ok,
};
use hio::RemoteWake;
use hio_buf::LocalBufMut;
use hipstr::LocalHipStr;

use crate::{
  acl_category::CommandCategory,
  command::{SERVER_VERSION, SessionControl},
  error::Result,
  login_reply::{clamp_i64, put_str},
  meta_codec::{client_core_id, client_node_id},
  server::ValkeyServer,
  session::{CLIENT_NAME_MAX_BYTE, ValkeySession},
};

impl<B: KvClient + 'static, W: RemoteWake> ValkeyServer<B, W> {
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
      if let Err(err) = self.sync_acl_if_dirty(tenant_id, tenant_name, false).await {
        put_err_msg(out, err.to_string().as_bytes())?;
        return Ok(SessionControl::Continue);
      }
      let record_li = match self.auth().user_li(tenant_name) {
        Ok(record_li) => record_li,
        Err(err) => {
          put_err_msg(out, err.to_string().as_bytes())?;
          return Ok(SessionControl::Continue);
        }
      };
      put_array_len(out, Some(record_li.len()))?;
      for record in record_li {
        let line = record.policy.render(record.name.as_str(), record.enabled);
        put_bulk(out, Some(line.as_bytes()))?;
      }
    } else if arg.sub.eq_ignore_ascii_case(b"GETUSER") {
      if let Err(err) = self.sync_acl_if_dirty(tenant_id, tenant_name, false).await {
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
      let record = match self.auth().get_user(tenant_name, name) {
        Ok(record) => record,
        Err(err) => {
          put_err_msg(out, err.to_string().as_bytes())?;
          return Ok(SessionControl::Continue);
        }
      };
      let Some(record) = record else {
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
  pub(crate) async fn cmd_client(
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
          let target_node = client_node_id(id);
          let target_core = client_core_id(id);
          let killed = if target_node == self.node_id() && target_core == self.core_id() {
            self.kill_session_by_id(session.tenant_id(), id)
          } else {
            // The target lives on another worker core or node, so the trusted
            // catalog cancel signal is consumed by the owning core's CDC
            // consumer, which validates the same tenant before aborting.
            self
              .backend
              .write_cancel_signal(self.control_client(), target_node, session.tenant_id(), id)
              .await?;
            1
          };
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
        put_integer(out, clamp_i64(top_level_spec().count() as u64))?;
      }
      Some(sub) if sub.eq_ignore_ascii_case(b"DOCS") => {
        let name_li: Vec<&[u8]> = arg.arg_li.iter().map(CmdArg::as_bytes).collect();
        let doc_li: Vec<&CommandSpec> = if name_li.is_empty() {
          top_level_spec().collect()
        } else {
          name_li
            .iter()
            .filter_map(|name| command_spec(name))
            .collect()
        };
        put_map_len(out, session.version, Some(doc_li.len()))?;
        for spec in doc_li {
          put_bulk(out, Some(spec.name))?;
          put_map_len(out, session.version, Some(4))?;
          put_str(out, "summary")?;
          put_bulk(out, Some(b"anydb valkey command"))?;
          put_str(out, "since")?;
          put_str(out, SERVER_VERSION)?;
          put_str(out, "group")?;
          put_bulk(out, Some(command_group(spec).as_bytes()))?;
          put_str(out, "arity")?;
          put_integer(out, i64::from(spec.arity))?;
        }
      }
      Some(sub) if sub.eq_ignore_ascii_case(b"INFO") => {
        let name_li: Vec<&[u8]> = arg.arg_li.iter().map(CmdArg::as_bytes).collect();
        if name_li.is_empty() {
          put_array_len(out, Some(top_level_spec().count()))?;
          for spec in top_level_spec() {
            put_command_entry(out, spec)?;
          }
        } else {
          // Unknown names keep their slot as a null entry so the reply stays
          // index-aligned with the request.
          put_array_len(out, Some(name_li.len()))?;
          for name in name_li {
            match command_spec(name) {
              Some(spec) => put_command_entry(out, spec)?,
              None => encode(&RespFrame::Null, session.version, out)?,
            }
          }
        }
      }
      Some(_) => {
        put_array_len(out, Some(0))?;
      }
      None => {
        put_array_len(out, Some(top_level_spec().count()))?;
        for spec in top_level_spec() {
          put_command_entry(out, spec)?;
        }
      }
    }
    Ok(SessionControl::Continue)
  }

  /// Serves `INFO [section ...]` with the requested sections only.
  pub(crate) async fn cmd_info(
    &self,
    session: &ValkeySession,
    arg: InfoArg<'_>,
    out: &mut LocalBufMut,
  ) -> Result<SessionControl> {
    let all = arg.section_li.is_empty()
      || arg.section_li.iter().any(|section| {
        let raw = section.as_bytes();
        raw.eq_ignore_ascii_case(b"all") || raw.eq_ignore_ascii_case(b"default")
      });
    let want = |name: &[u8]| {
      all
        || arg
          .section_li
          .iter()
          .any(|section| section.as_bytes().eq_ignore_ascii_case(name))
    };
    let name = session
      .identity
      .as_ref()
      .map_or("default", |identity| identity.role_name.as_str());
    let mut text = String::new();
    if want(b"server") {
      let resp = session.version.hello_ver();
      text.push_str(&format!(
        "# Server\r\nredis_version:{SERVER_VERSION}\r\nvalkey_version:{SERVER_VERSION}\r\nresp:{resp}\r\n"
      ));
    }
    if want(b"clients") {
      text.push_str(&format!(
        "# Clients\r\nconnected_clients:{}\r\nblocked_clients:{}\r\n",
        self.live_conn(),
        self.backend.blocked_cnt()
      ));
    }
    if want(b"stats") {
      text.push_str(&format!(
        "# Stats\r\ntotal_connections_received:{}\r\ntotal_commands_processed:{}\r\n",
        self.total_conn(),
        self.total_cmd()
      ));
    }
    if want(b"replication") {
      text.push_str("# Replication\r\n");
      text.push_str(&self.replication_info(session));
    }
    if want(b"cpu") {
      let cpu_sec = self.cpu_us() as f64 / 1_000_000.0;
      text.push_str(&format!(
        "# CPU\r\nused_cpu_sys:0.000000\r\nused_cpu_user:{cpu_sec:.6}\r\n"
      ));
    }
    if want(b"users") {
      text.push_str(&format!("# Users\r\nuser:{name}\r\n"));
    }
    if want(b"keyspace") && session.tenant_id().get() != 0 {
      let tenant_id = session.tenant_id();
      let mut db_id_li = self.backend.db_logical_li(tenant_id).await?;
      if !db_id_li.contains(&session.db_id.get()) {
        db_id_li.push(session.db_id.get());
      }
      db_id_li.sort_unstable();
      db_id_li.dedup();
      text.push_str("# Keyspace\r\n");
      for db_raw in db_id_li {
        let db_id = DatabaseId::new(db_raw);
        // Resolve first so a peer rotation is observed before the stat scan.
        self.backend.ensure_db(tenant_id, db_id, false).await?;
        let store = self.backend.open(tenant_id, db_id)?;
        let stat = store.db_key_stat().await?;
        if stat.key_cnt > 0 {
          text.push_str(&format!(
            "db{db_raw}:keys={},expires={},avg_ttl={}\r\n",
            stat.key_cnt, stat.expire_cnt, stat.avg_ttl_ms
          ));
        }
      }
    }
    put_bulk(out, Some(text.as_bytes()))?;
    Ok(SessionControl::Continue)
  }
}

/// ACL group of one catalogue command, used by `COMMAND DOCS`.
fn command_group(spec: &CommandSpec) -> &'static str {
  CommandCategory::ALL
    .into_iter()
    .find(|category| spec.acl_cat.contains(category.acl_flag()))
    .map_or("generic", CommandCategory::name)
}

/// Every top-level command of the static catalogue.
fn top_level_spec() -> impl Iterator<Item = &'static CommandSpec> {
  COMMAND_SPEC_TABLE
    .iter()
    .filter(|spec| !spec.name.contains(&b'|'))
}

/// Writes one `COMMAND` catalogue entry from the static protocol metadata.
fn put_command_entry(out: &mut LocalBufMut, spec: &CommandSpec) -> Result<()> {
  put_array_len(out, Some(6))?;
  put_bulk(out, Some(spec.name))?;
  put_integer(out, i64::from(spec.arity))?;
  let flag_li = command_flag_li(spec.command_flag);
  put_array_len(out, Some(flag_li.len()))?;
  for flag in &flag_li {
    put_bulk(out, Some(flag.as_bytes()))?;
  }
  let (first, last, step) = legacy_key_range(spec);
  put_integer(out, first)?;
  put_integer(out, last)?;
  put_integer(out, step)?;
  Ok(())
}

/// Client-visible flag names of one command.
fn command_flag_li(flag: CmdFlags) -> Vec<&'static str> {
  const FLAG_LI: &[(CmdFlags, &str)] = &[
    (CmdFlags::CMD_WRITE, "write"),
    (CmdFlags::CMD_READONLY, "readonly"),
    (CmdFlags::CMD_DENYOOM, "denyoom"),
    (CmdFlags::CMD_ADMIN, "admin"),
    (CmdFlags::CMD_PUBSUB, "pubsub"),
    (CmdFlags::CMD_NOSCRIPT, "noscript"),
    (CmdFlags::CMD_BLOCKING, "blocking"),
    (CmdFlags::CMD_LOADING, "loading"),
    (CmdFlags::CMD_STALE, "stale"),
    (CmdFlags::CMD_SKIP_MONITOR, "skip_monitor"),
    (CmdFlags::CMD_ASKING, "asking"),
    (CmdFlags::CMD_FAST, "fast"),
    (CmdFlags::CMD_MOVABLE_KEYS, "movablekeys"),
    (CmdFlags::CMD_NO_AUTH, "no_auth"),
    (CmdFlags::CMD_MAY_REPLICATE, "may_replicate"),
  ];
  FLAG_LI
    .iter()
    .filter(|(known, _)| flag.contains(*known))
    .map(|(_, name)| *name)
    .collect()
}

/// Legacy `first_key`, `last_key` and `step` columns of one command.
fn legacy_key_range(spec: &CommandSpec) -> (i64, i64, i64) {
  let Some(key) = spec.key_spec_li.first() else {
    return (0, 0, 0);
  };
  let base = match key.begin_search {
    KeyBeginSearch::Index { pos } => i64::from(pos),
    KeyBeginSearch::Keyword { start_from, .. } => i64::from(start_from),
    KeyBeginSearch::Unknown => return (0, 0, 0),
  };
  match key.key_find {
    KeyFind::Range { last_key, step, .. } => (base, i64::from(last_key), i64::from(step)),
    // `KeyNum` resolves the first key relative to the begin-search position and
    // the key count is dynamic, so the last key spans the remaining arguments.
    KeyFind::KeyNum {
      first_key, step, ..
    } => (
      base.saturating_add(i64::from(first_key)),
      -1,
      i64::from(step),
    ),
    KeyFind::Unknown => (0, 0, 0),
  }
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
