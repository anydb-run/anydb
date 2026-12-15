//! Administration and introspection commands: `ACL`, `CLIENT`, `COMMAND`, `INFO`.

use core::{mem::MaybeUninit, str::from_utf8};

use anydb_base::{DatabaseId, now_ms};
use anydb_kv::{GcPd, KvClient};
use anydb_valkey_proto::{
  COMMAND_SPEC_TABLE, CmdArg, CmdFlags, CommandArg, CommandSpec, InfoArg, KeyBeginSearch, KeyFind,
  RespFrame, SubArg, command_spec, encode, put_array_len, put_bulk, put_err_msg, put_integer,
  put_map_len, put_ok,
};
use hio::r#trait::RemoteWake;
use hio_buf::LocalBufMut;
use hipstr::LocalHipStr;

use crate::{
  acl::AclCatFlags,
  command::{SERVER_VERSION, SessionControl},
  error::Result,
  login_reply::{clamp_i64, put_str},
  meta_codec::{client_core_id, client_node_id},
  server::ValkeyServer,
  session::{CLIENT_INFO_MAX_BYTE, CLIENT_NAME_MAX_BYTE, ValkeySession},
};

impl<B: KvClient + 'static, W: RemoteWake, P: GcPd + Clone + 'static> ValkeyServer<B, W, P> {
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
    } else if arg.sub.eq_ignore_ascii_case(b"INFO") {
      if !arg.arg_li.is_empty() {
        put_err_msg(out, b"wrong number of arguments for 'client|info' command")?;
        return Ok(SessionControl::Continue);
      }
      let line = client_info_line(session);
      put_bulk(out, Some(line.as_bytes()))?;
    } else if arg.sub.eq_ignore_ascii_case(b"SETINFO") {
      set_client_info(session, arg.arg_li, out)?;
    } else if arg.sub.eq_ignore_ascii_case(b"CAPA") {
      // Valkey acknowledges every declared capability and ignores names it
      // does not know, so the client handshake only needs a non-empty list.
      if arg.arg_li.is_empty() {
        put_err_msg(out, b"wrong number of arguments for 'client|capa' command")?;
      } else {
        put_ok(out)?;
      }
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
          // Every sibling core and every peer node observes the broadcast row
          // through its own CDC feed, so the kill is not limited to this core.
          self
            .backend
            .write_user_kill_signal(
              self.control_client(),
              session.tenant_id(),
              skip_id.unwrap_or(0),
              user_name.as_bytes(),
            )
            .await?;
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
    if want(b"memory") {
      let tenant_id = session.tenant_id();
      let used_memory = if tenant_id.get() == 0 {
        0
      } else {
        let mut db_id_li = self.backend.db_logical_li(tenant_id).await?;
        if !db_id_li.contains(&session.db_id.get()) {
          db_id_li.push(session.db_id.get());
        }
        db_id_li.sort_unstable();
        db_id_li.dedup();
        let mut sum = 0_u64;
        for db_raw in db_id_li {
          let db_id = DatabaseId::new(db_raw);
          self.backend.ensure_db(tenant_id, db_id, false).await?;
          let store = self.backend.open(tenant_id, db_id)?;
          sum = sum.saturating_add(store.db_key_stat().await?.used_memory);
        }
        sum
      };
      text.push_str(&format!(
        "# Memory\r\nused_memory:{used_memory}\r\nmaxmemory:0\r\nmaxmemory_policy:noeviction\r\n"
      ));
    }
    if want(b"cpu") {
      text.push_str("# CPU\r\n");
      if let Some((sys, user)) = process_cpu_seconds() {
        text.push_str(&format!(
          "used_cpu_sys:{sys:.6}\r\nused_cpu_user:{user:.6}\r\n"
        ));
      }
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

/// Process CPU seconds split into system and user time.
///
/// `getrusage` reports the counters the kernel already accumulated for this
/// process, so the value is identical on Linux and macOS without parsing a
/// platform file.
#[cfg(unix)]
fn process_cpu_seconds() -> Option<(f64, f64)> {
  let mut usage = MaybeUninit::<libc::rusage>::uninit();
  // SAFETY: `getrusage` fills the structure on success; a failure leaves it
  // untouched, and the `assume_init` below only runs after success.
  if unsafe { libc::getrusage(libc::RUSAGE_SELF, usage.as_mut_ptr()) } != 0 {
    return None;
  }
  // SAFETY: the call above returned success, so every field is initialized.
  let usage = unsafe { usage.assume_init() };
  /// Seconds represented by one `timeval` in the kernel ABI.
  fn seconds(t: libc::timeval) -> f64 {
    t.tv_sec as f64 + t.tv_usec as f64 / 1_000_000.0
  }
  Some((seconds(usage.ru_stime), seconds(usage.ru_utime)))
}

/// Process CPU counters are unavailable on non-Unix hosts.
#[cfg(not(unix))]
fn process_cpu_seconds() -> Option<(f64, f64)> {
  None
}

/// ACL group of one catalogue command, used by `COMMAND DOCS`.
fn command_group(spec: &CommandSpec) -> &'static str {
  AclCatFlags::CATEGORY_LI
    .iter()
    .find(|(_, flag)| spec.acl_cat.contains(*flag))
    .map_or("generic", |(name, _)| *name)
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
  let Some(name) = client_name_text(raw) else {
    return false;
  };
  session.client_name = Some(name);
  true
}

/// Validates one `CLIENT SETNAME` value without installing it.
pub(crate) fn client_name_text(raw: &[u8]) -> Option<LocalHipStr<'static>> {
  protocol_text(raw, CLIENT_NAME_MAX_BYTE).map(|name| LocalHipStr::from(name.to_owned()))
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

/// Renders the `CLIENT INFO` line of the current session.
fn client_info_line(session: &ValkeySession) -> String {
  let name = session.client_name.as_ref().map_or("", LocalHipStr::as_str);
  let identity = session
    .identity
    .as_ref()
    .map_or("default", |identity| identity.role_name.as_str());
  let cmd = session.current_cmd.as_ref().map_or("", LocalHipStr::as_str);
  let addr = session
    .peer
    .map_or_else(String::new, |peer| peer.to_string());
  let lib_name = session.lib_name.as_ref().map_or("", LocalHipStr::as_str);
  let lib_ver = session.lib_ver.as_ref().map_or("", LocalHipStr::as_str);
  let now = now_ms();
  let age = now.saturating_sub(session.connected_at_ms) / 1_000;
  let idle = now.saturating_sub(session.last_cmd_ms) / 1_000;
  format!(
    "id={} addr={} name={} age={age} idle={idle} flags=N db={} resp={} cmd={cmd} user={identity} lib-name={lib_name} lib-ver={lib_ver}",
    session.client_id,
    addr,
    name,
    session.db_id.get(),
    session.version.hello_ver()
  )
}

/// Applies one `CLIENT SETINFO` option.
fn set_client_info(
  session: &mut ValkeySession,
  arg_li: &[CmdArg<'_>],
  out: &mut LocalBufMut,
) -> Result<()> {
  let [option, value] = arg_li else {
    put_err_msg(
      out,
      b"wrong number of arguments for 'client|setinfo' command",
    )?;
    return Ok(());
  };
  let raw = value.as_bytes();
  if raw.len() > CLIENT_INFO_MAX_BYTE {
    put_err_msg(
      out,
      b"lib-name/lib-ver must be a string of 128 characters or less",
    )?;
    return Ok(());
  }
  let Ok(text) = from_utf8(raw) else {
    put_err_msg(
      out,
      b"lib-name/lib-ver must be a string of 128 characters or less",
    )?;
    return Ok(());
  };
  let text = LocalHipStr::from(text.to_owned());
  if option.as_bytes().eq_ignore_ascii_case(b"LIB-NAME") {
    session.lib_name = Some(text);
  } else if option.as_bytes().eq_ignore_ascii_case(b"LIB-VER") {
    session.lib_ver = Some(text);
  } else {
    put_err_msg(
      out,
      b"CLIENT SETINFO must be specified with one of the following options: LIB-NAME, LIB-VER",
    )?;
    return Ok(());
  }
  put_ok(out)?;
  Ok(())
}

enum KillTarget<'a> {
  Id(u64),
  User { user: &'a [u8], skip_me: bool },
}

/// Parses `CLIENT KILL` arguments (`<id>`, `ID <id>`, or `USER <user> [SKIPME yes|no]`).
fn client_kill_target<'a>(arg_li: &'a [CmdArg<'a>]) -> Option<KillTarget<'a>> {
  if let [id] = arg_li {
    return anydb_base::parse_u64(id.as_bytes()).map(KillTarget::Id);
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
      id_target = Some(anydb_base::parse_u64(val)?);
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
