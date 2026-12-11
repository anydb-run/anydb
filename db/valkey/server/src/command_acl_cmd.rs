//! The Valkey 9.2.1 `ACL` subcommands.

use core::str::from_utf8;

use anydb_base::{AuthCredential, TenantId};
use anydb_kv::KvClient;
use anydb_valkey_proto::{
  CmdArg, RespFrame, RespVersion, SubArg, command_spec, encode, put_array_len, put_bulk,
  put_double, put_err_msg, put_integer, put_map_len, put_noauth, put_ok,
};
use getrandom::fill as fill_random;
use hio::RemoteWake;
use hio_buf::LocalBufMut;
use sha2::{Digest, Sha256};

use crate::{
  acl::{
    ACL_LOG_MAX_CNT, AclPolicy, DenyReason, category_command_li, category_flag, category_name_li,
    command_has_sub, hex_lower, role_name_validate,
  },
  auth::AclUserRecord,
  command::{SessionControl, is_db_independent_cmd},
  error::Result,
  key_meta::keys_allowed,
  login_reply::{clamp_i64, put_str},
  server::ValkeyServer,
  session::{CLIENT_NAME_MAX_BYTE, ValkeySession},
};

/// Default number of `ACL LOG` entries.
const ACL_LOG_DEFAULT_CNT: usize = 10;
/// Largest `ACL GENPASS` size in bits.
const GENPASS_MAX_BIT: u64 = 4_096;
/// Default `ACL GENPASS` size in bits.
const GENPASS_DEFAULT_BIT: i64 = 256;

impl<B: KvClient + 'static, W: RemoteWake> ValkeyServer<B, W> {
  /// Serves every `ACL` subcommand.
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
    let tenant_name = identity.tenant_name.clone();
    let sub = arg.sub;
    if sub.eq_ignore_ascii_case(b"WHOAMI") {
      put_bulk(out, Some(identity.role_name.as_str().as_bytes()))?;
    } else if sub.eq_ignore_ascii_case(b"LIST") {
      if !self
        .sync_acl_or_reply(tenant_id, tenant_name.as_str(), out)
        .await?
      {
        return Ok(SessionControl::Continue);
      }
      self.acl_list(tenant_name.as_str(), out)?;
    } else if sub.eq_ignore_ascii_case(b"USERS") {
      if !self
        .sync_acl_or_reply(tenant_id, tenant_name.as_str(), out)
        .await?
      {
        return Ok(SessionControl::Continue);
      }
      let user_li = self.acl_user_li(tenant_name.as_str(), out)?;
      let Some(user_li) = user_li else {
        return Ok(SessionControl::Continue);
      };
      put_array_len(out, Some(user_li.len()))?;
      for record in user_li {
        put_bulk(out, Some(record.name.as_str().as_bytes()))?;
      }
    } else if sub.eq_ignore_ascii_case(b"GETUSER") {
      if !self
        .sync_acl_or_reply(tenant_id, tenant_name.as_str(), out)
        .await?
      {
        return Ok(SessionControl::Continue);
      }
      self.acl_get_user(tenant_name.as_str(), arg, session, out)?;
    } else if sub.eq_ignore_ascii_case(b"CAT") {
      acl_cat(arg, out)?;
    } else if sub.eq_ignore_ascii_case(b"SETUSER") {
      self
        .acl_set_user(tenant_id, tenant_name.as_str(), arg, session, out)
        .await?;
    } else if sub.eq_ignore_ascii_case(b"DELUSER") {
      self
        .acl_del_user(tenant_id, tenant_name.as_str(), arg, session, out)
        .await?;
    } else if sub.eq_ignore_ascii_case(b"GENPASS") {
      acl_genpass(arg, out)?;
    } else if sub.eq_ignore_ascii_case(b"DRYRUN") {
      if !self
        .sync_acl_or_reply(tenant_id, tenant_name.as_str(), out)
        .await?
      {
        return Ok(SessionControl::Continue);
      }
      self.acl_dryrun(tenant_name.as_str(), arg, session, out)?;
    } else if sub.eq_ignore_ascii_case(b"DIGEST") {
      self
        .acl_digest(tenant_id, tenant_name.as_str(), out)
        .await?;
    } else if sub.eq_ignore_ascii_case(b"LOG") {
      self.acl_log(arg, session.version, out)?;
    } else if sub.eq_ignore_ascii_case(b"SETROLE") {
      self
        .acl_set_role(tenant_id, tenant_name.as_str(), arg, out)
        .await?;
    } else if sub.eq_ignore_ascii_case(b"DELROLE") {
      self
        .acl_del_role(tenant_id, tenant_name.as_str(), arg, out)
        .await?;
    } else if sub.eq_ignore_ascii_case(b"GETROLE") {
      if !self
        .sync_acl_or_reply(tenant_id, tenant_name.as_str(), out)
        .await?
      {
        return Ok(SessionControl::Continue);
      }
      self.acl_get_role(tenant_name.as_str(), arg, session.version, out)?;
    } else if sub.eq_ignore_ascii_case(b"ROLES") {
      if !self
        .sync_acl_or_reply(tenant_id, tenant_name.as_str(), out)
        .await?
      {
        return Ok(SessionControl::Continue);
      }
      let role_li = self.auth().role_li(tenant_name.as_str());
      put_array_len(out, Some(role_li.len()))?;
      for role in role_li {
        put_bulk(out, Some(role.name.as_str().as_bytes()))?;
      }
    } else if sub.eq_ignore_ascii_case(b"LOAD") || sub.eq_ignore_ascii_case(b"SAVE") {
      put_err_msg(
        out,
        b"This instance is not configured to use an ACL file. You may want to specify users via the ACL SETUSER command",
      )?;
    } else if sub.eq_ignore_ascii_case(b"HELP") {
      acl_help(out)?;
    } else {
      put_err_msg(out, b"unknown ACL subcommand")?;
    }
    Ok(SessionControl::Continue)
  }

  /// Synchronizes dirty ACL documents, returning `false` after writing an error.
  async fn sync_acl_or_reply(
    &self,
    tenant_id: TenantId,
    tenant_name: &str,
    out: &mut LocalBufMut,
  ) -> Result<bool> {
    match self.sync_acl_if_dirty(tenant_id, tenant_name, false).await {
      Ok(_) => Ok(true),
      Err(err) => {
        put_err_msg(out, err.to_string().as_bytes())?;
        Ok(false)
      }
    }
  }

  /// Loads the ACL users of one tenant, writing an error and returning `None`.
  fn acl_user_li(
    &self,
    tenant_name: &str,
    out: &mut LocalBufMut,
  ) -> Result<Option<Vec<AclUserRecord>>> {
    match self.auth().user_li(tenant_name) {
      Ok(user_li) => Ok(Some(user_li)),
      Err(err) => {
        put_err_msg(out, err.to_string().as_bytes())?;
        Ok(None)
      }
    }
  }

  fn acl_list(&self, tenant_name: &str, out: &mut LocalBufMut) -> Result<()> {
    let role_li = self.auth().role_li(tenant_name);
    let Some(user_li) = self.acl_user_li(tenant_name, out)? else {
      return Ok(());
    };
    put_array_len(out, Some(role_li.len().saturating_add(user_li.len())))?;
    for role in role_li {
      put_bulk(
        out,
        Some(role.policy.render_role(role.name.as_str()).as_bytes()),
      )?;
    }
    for record in user_li {
      let line = record.policy.render_user(
        record.name.as_str(),
        record.enabled,
        record.nopass,
        &record.verifier_li,
        &record.role_name_li,
      );
      put_bulk(out, Some(line.as_bytes()))?;
    }
    Ok(())
  }

  fn acl_get_user(
    &self,
    tenant_name: &str,
    arg: SubArg<'_>,
    session: &ValkeySession,
    out: &mut LocalBufMut,
  ) -> Result<()> {
    let Some(name) = arg.arg_li.first() else {
      put_err_msg(out, b"wrong number of arguments")?;
      return Ok(());
    };
    let Ok(name) = from_utf8(name.as_bytes()) else {
      put_err_msg(out, b"invalid user name")?;
      return Ok(());
    };
    let record = match self.auth().get_user(tenant_name, name) {
      Ok(record) => record,
      Err(err) => {
        put_err_msg(out, err.to_string().as_bytes())?;
        return Ok(());
      }
    };
    let Some(record) = record else {
      encode(&RespFrame::Null, session.version, out)?;
      return Ok(());
    };
    let mut flag_li = vec![if record.enabled { "on" } else { "off" }];
    if record.nopass {
      flag_li.push("nopass");
    }
    put_map_len(out, session.version, Some(8))?;
    put_str(out, "flags")?;
    put_array_len(out, Some(flag_li.len()))?;
    for flag in flag_li {
      put_bulk(out, Some(flag.as_bytes()))?;
    }
    put_str(out, "passwords")?;
    let pass_li: Vec<String> = record
      .verifier_li
      .iter()
      .filter_map(|verifier| match verifier {
        AuthCredential::ValkeySha256(digest) => Some(hex_lower(digest)),
        _ => None,
      })
      .collect();
    put_array_len(out, Some(pass_li.len()))?;
    for pass in pass_li {
      put_bulk(out, Some(pass.as_bytes()))?;
    }
    put_str(out, "commands")?;
    put_bulk(out, Some(record.policy.command_rule_str().as_bytes()))?;
    put_str(out, "keys")?;
    put_bulk(
      out,
      Some(record.policy.key_pattern_li().join(" ").as_bytes()),
    )?;
    put_str(out, "channels")?;
    put_bulk(
      out,
      Some(record.policy.channel_pattern_li().join(" ").as_bytes()),
    )?;
    put_str(out, "databases")?;
    put_bulk(out, Some(db_clause_of(&record.policy).as_bytes()))?;
    put_str(out, "selectors")?;
    let selector_li = record.policy.extra_selector_field_li();
    put_array_len(out, Some(selector_li.len()))?;
    for [commands, keys, channels, databases] in selector_li {
      put_map_len(out, session.version, Some(4))?;
      put_str(out, "commands")?;
      put_bulk(out, Some(commands.as_bytes()))?;
      put_str(out, "keys")?;
      put_bulk(out, Some(keys.as_bytes()))?;
      put_str(out, "channels")?;
      put_bulk(out, Some(channels.as_bytes()))?;
      put_str(out, "databases")?;
      put_bulk(out, Some(databases.as_bytes()))?;
    }
    put_str(out, "roles")?;
    put_array_len(out, Some(record.role_name_li.len()))?;
    for role in &record.role_name_li {
      put_bulk(out, Some(role.as_str().as_bytes()))?;
    }
    Ok(())
  }

  async fn acl_set_user(
    &self,
    tenant_id: TenantId,
    tenant_name: &str,
    arg: SubArg<'_>,
    session: &mut ValkeySession,
    out: &mut LocalBufMut,
  ) -> Result<()> {
    let Some(name) = arg.arg_li.first() else {
      put_err_msg(out, b"wrong number of arguments")?;
      return Ok(());
    };
    let Some(name) = protocol_text(name.as_bytes(), CLIENT_NAME_MAX_BYTE) else {
      put_err_msg(out, b"invalid user name")?;
      return Ok(());
    };
    let clause_li: Vec<Vec<u8>> = arg
      .arg_li
      .iter()
      .skip(1)
      .map(|clause| clause.as_bytes().to_vec())
      .collect();
    let commit_tso = match self
      .apply_acl_set_user(tenant_id, tenant_name, name, &clause_li)
      .await
    {
      Ok(commit_tso) => commit_tso,
      Err(err) => {
        put_err_msg(out, err.to_string().as_bytes())?;
        return Ok(());
      }
    };
    let is_self = session
      .identity
      .as_ref()
      .is_some_and(|identity| identity.role_name.as_str() == name);
    if is_self && let Some(record) = self.auth().user(tenant_name, name) {
      session.policy = self.auth().effective_policy(tenant_name, &record);
    }
    // Every stale session of the changed user may hold a revoked credential,
    // command rule or channel pattern, so it reconnects before its next command.
    let _killed =
      self
        .active
        .kill_stale_user_in_tenant(tenant_id, name, commit_tso, Some(session.client_id));
    put_ok(out)?;
    Ok(())
  }

  async fn acl_del_user(
    &self,
    tenant_id: TenantId,
    tenant_name: &str,
    arg: SubArg<'_>,
    session: &ValkeySession,
    out: &mut LocalBufMut,
  ) -> Result<()> {
    if arg.arg_li.iter().any(|name| name.as_bytes() == b"default") {
      put_err_msg(out, b"The 'default' user cannot be removed")?;
      return Ok(());
    }
    match self
      .apply_acl_del_user_li(tenant_id, tenant_name, arg.arg_li)
      .await
    {
      Ok((removed, commit_tso)) => {
        for name in arg.arg_li {
          if let Ok(name) = from_utf8(name.as_bytes()) {
            let _killed = self.active.kill_stale_user_in_tenant(
              tenant_id,
              name,
              commit_tso,
              Some(session.client_id),
            );
          }
        }
        put_integer(out, clamp_i64(removed))?;
      }
      Err(err) => put_err_msg(out, err.to_string().as_bytes())?,
    }
    Ok(())
  }

  fn acl_dryrun(
    &self,
    tenant_name: &str,
    arg: SubArg<'_>,
    session: &ValkeySession,
    out: &mut LocalBufMut,
  ) -> Result<()> {
    let [user, invocation @ ..] = arg.arg_li else {
      put_err_msg(out, b"wrong number of arguments")?;
      return Ok(());
    };
    let Ok(user) = from_utf8(user.as_bytes()) else {
      put_err_msg(out, b"invalid user name")?;
      return Ok(());
    };
    let Some(record) = self.auth().get_user(tenant_name, user)? else {
      let mut msg = Vec::new();
      msg.extend_from_slice(b"User '");
      msg.extend_from_slice(user.as_bytes());
      msg.extend_from_slice(b"' not found");
      put_err_msg(out, &msg)?;
      return Ok(());
    };
    let Some(name) = invocation.first() else {
      put_err_msg(out, b"wrong number of arguments")?;
      return Ok(());
    };
    let name = name.as_bytes();
    let Some(spec) = command_spec(name) else {
      put_err_msg(out, b"Command not found")?;
      return Ok(());
    };
    if !spec.accepts_arg_cnt(invocation.len()) {
      put_err_msg(out, b"wrong number of arguments")?;
      return Ok(());
    }
    let policy = self.auth().effective_policy(tenant_name, &record);
    let sub = if command_has_sub(name) {
      invocation.get(1).map(CmdArg::as_bytes)
    } else {
      None
    };
    if let Some(deny) = policy.check(name, sub, invocation, session.db_id.get()) {
      let msg = deny_message(deny.reason, name);
      put_bulk(out, Some(&msg))?;
      return Ok(());
    }
    if !keys_allowed(&policy, name, invocation) {
      put_bulk(
        out,
        Some(b"permissions to access one of the keys used as arguments"),
      )?;
      return Ok(());
    }
    if !is_db_independent_cmd(name) && !policy.allows_db(session.db_id.get()) {
      put_bulk(
        out,
        Some(b"permissions to access one of the databases used as arguments"),
      )?;
      return Ok(());
    }
    put_ok(out)?;
    Ok(())
  }

  async fn acl_digest(
    &self,
    tenant_id: TenantId,
    tenant_name: &str,
    out: &mut LocalBufMut,
  ) -> Result<()> {
    if !self.sync_acl_or_reply(tenant_id, tenant_name, out).await? {
      return Ok(());
    }
    let role_li = self.auth().role_li(tenant_name);
    let Some(user_li) = self.acl_user_li(tenant_name, out)? else {
      return Ok(());
    };
    let mut digest = [0_u8; 32];
    for role in role_li {
      digest_add(
        &mut digest,
        b"role ",
        role.name.as_str(),
        role.policy.render_role(role.name.as_str()),
      );
    }
    for record in user_li {
      digest_add(
        &mut digest,
        b"user ",
        record.name.as_str(),
        record.policy.render_user(
          record.name.as_str(),
          record.enabled,
          record.nopass,
          &record.verifier_li,
          &record.role_name_li,
        ),
      );
    }
    put_bulk(out, Some(hex_lower(&digest).as_bytes()))?;
    Ok(())
  }

  fn acl_log(&self, arg: SubArg<'_>, version: RespVersion, out: &mut LocalBufMut) -> Result<()> {
    let count = match arg.arg_li.first() {
      Some(limit) if limit.as_bytes().eq_ignore_ascii_case(b"reset") => {
        self.acl_log.borrow_mut().reset();
        put_ok(out)?;
        return Ok(());
      }
      Some(limit) => match parse_i64(limit.as_bytes()) {
        Some(count) => usize::try_from(count.max(0))
          .unwrap_or_default()
          .min(ACL_LOG_MAX_CNT),
        None => {
          put_err_msg(out, b"value is not an integer or out of range")?;
          return Ok(());
        }
      },
      None => ACL_LOG_DEFAULT_CNT,
    };
    let now = anydb_base::now_ms();
    let log = self.acl_log.borrow();
    let entry_li: Vec<_> = log.entry_li(count).collect();
    put_array_len(out, Some(entry_li.len()))?;
    for entry in entry_li {
      put_map_len(out, version, Some(10))?;
      put_str(out, "count")?;
      put_integer(out, clamp_i64(entry.count))?;
      put_str(out, "reason")?;
      put_bulk(out, Some(entry.reason.as_str().as_bytes()))?;
      put_str(out, "context")?;
      put_bulk(out, Some(entry.context.as_bytes()))?;
      put_str(out, "object")?;
      put_bulk(out, Some(&entry.object))?;
      put_str(out, "username")?;
      put_bulk(out, Some(entry.username.as_bytes()))?;
      put_str(out, "age-seconds")?;
      let age = now.saturating_sub(entry.created_ms) as f64 / 1_000.0;
      put_double(out, version, age)?;
      put_str(out, "client-info")?;
      put_bulk(out, Some(b"id=0"))?;
      put_str(out, "entry-id")?;
      put_integer(out, clamp_i64(entry.entry_id))?;
      put_str(out, "timestamp-created")?;
      put_integer(out, clamp_i64(entry.created_ms))?;
      put_str(out, "timestamp-last-updated")?;
      put_integer(out, clamp_i64(entry.last_ms))?;
    }
    Ok(())
  }

  async fn acl_set_role(
    &self,
    tenant_id: TenantId,
    tenant_name: &str,
    arg: SubArg<'_>,
    out: &mut LocalBufMut,
  ) -> Result<()> {
    let Some(name) = arg.arg_li.first() else {
      put_err_msg(out, b"wrong number of arguments")?;
      return Ok(());
    };
    let Ok(name) = role_name_validate(name.as_bytes()) else {
      put_err_msg(out, b"invalid role name")?;
      return Ok(());
    };
    let clause_li: Vec<Vec<u8>> = arg
      .arg_li
      .iter()
      .skip(1)
      .map(|clause| clause.as_bytes().to_vec())
      .collect();
    let commit_tso = match self
      .apply_acl_set_role(tenant_id, tenant_name, name, &clause_li)
      .await
    {
      Ok(commit_tso) => commit_tso,
      Err(err) => {
        put_err_msg(out, err.to_string().as_bytes())?;
        return Ok(());
      }
    };
    for user in self.auth().user_name_li_with_role(tenant_name, name) {
      let _killed = self
        .active
        .kill_stale_user_in_tenant(tenant_id, &user, commit_tso, None);
    }
    put_ok(out)?;
    Ok(())
  }

  async fn acl_del_role(
    &self,
    tenant_id: TenantId,
    tenant_name: &str,
    arg: SubArg<'_>,
    out: &mut LocalBufMut,
  ) -> Result<()> {
    match self
      .apply_acl_del_role_li(tenant_id, tenant_name, arg.arg_li)
      .await
    {
      Ok(removed) => put_integer(out, clamp_i64(removed))?,
      Err(err) => put_err_msg(out, err.to_string().as_bytes())?,
    }
    Ok(())
  }

  fn acl_get_role(
    &self,
    tenant_name: &str,
    arg: SubArg<'_>,
    version: RespVersion,
    out: &mut LocalBufMut,
  ) -> Result<()> {
    let Some(name) = arg.arg_li.first() else {
      put_err_msg(out, b"wrong number of arguments")?;
      return Ok(());
    };
    let Ok(name) = from_utf8(name.as_bytes()) else {
      put_err_msg(out, b"invalid role name")?;
      return Ok(());
    };
    let Some(role) = self.auth().role(tenant_name, name) else {
      encode(&RespFrame::Null, version, out)?;
      return Ok(());
    };
    let user_li = self.auth().user_name_li_with_role(tenant_name, name);
    put_map_len(out, version, Some(6))?;
    put_str(out, "commands")?;
    put_bulk(out, Some(role.policy.command_rule_str().as_bytes()))?;
    put_str(out, "keys")?;
    put_bulk(out, Some(role.policy.key_pattern_li().join(" ").as_bytes()))?;
    put_str(out, "channels")?;
    put_bulk(
      out,
      Some(role.policy.channel_pattern_li().join(" ").as_bytes()),
    )?;
    put_str(out, "databases")?;
    put_bulk(out, Some(db_clause_of(&role.policy).as_bytes()))?;
    put_str(out, "selectors")?;
    let selector_li = role.policy.extra_selector_text_li();
    put_array_len(out, Some(selector_li.len()))?;
    for selector in selector_li {
      put_bulk(out, Some(selector.as_bytes()))?;
    }
    put_str(out, "users")?;
    put_array_len(out, Some(user_li.len()))?;
    for user in user_li {
      put_bulk(out, Some(user.as_bytes()))?;
    }
    Ok(())
  }
}

fn acl_cat(arg: SubArg<'_>, out: &mut LocalBufMut) -> Result<()> {
  match arg.arg_li.first() {
    Some(category_arg) => {
      let Some(flag) = category_flag(category_arg.as_bytes()) else {
        put_err_msg(out, b"unknown command category")?;
        return Ok(());
      };
      let command_li: Vec<&str> = category_command_li(flag).collect();
      put_array_len(out, Some(command_li.len()))?;
      for command in command_li {
        put_bulk(out, Some(command.as_bytes()))?;
      }
    }
    None => {
      let name_li: Vec<&str> = category_name_li().collect();
      put_array_len(out, Some(name_li.len()))?;
      for name in name_li {
        put_bulk(out, Some(name.as_bytes()))?;
      }
    }
  }
  Ok(())
}

fn acl_genpass(arg: SubArg<'_>, out: &mut LocalBufMut) -> Result<()> {
  let bits = match arg.arg_li.first() {
    Some(raw) => match parse_i64(raw.as_bytes()) {
      Some(bits) => bits,
      None => {
        put_err_msg(out, b"value is not an integer or out of range")?;
        return Ok(());
      }
    },
    None => GENPASS_DEFAULT_BIT,
  };
  if bits <= 0 || u64::try_from(bits).unwrap_or_default() > GENPASS_MAX_BIT {
    put_err_msg(
      out,
      b"ACL GENPASS argument must be the number of bits for the output password, a positive number up to 4096",
    )?;
    return Ok(());
  }
  let chars = usize::try_from(bits).unwrap_or_default().div_ceil(4);
  let byte_cnt = chars.div_ceil(2);
  let mut raw = vec![0_u8; byte_cnt];
  if fill_random(&mut raw).is_err() {
    put_err_msg(out, b"The crypto provider could not supply random bytes")?;
    return Ok(());
  }
  let pass = hex_lower(&raw);
  put_bulk(
    out,
    Some(pass.get(..chars).unwrap_or(pass.as_str()).as_bytes()),
  )?;
  Ok(())
}

fn acl_help(out: &mut LocalBufMut) -> Result<()> {
  const HELP_LI: [&str; 18] = [
    "CAT [<category>]",
    "DELUSER <username> [<username> ...]",
    "DIGEST",
    "DRYRUN <username> <command> [<arg> ...]",
    "GETUSER <username>",
    "GENPASS [<bits>]",
    "SETROLE <rolename> <rule> [<rule> ...]",
    "DELROLE <rolename> [<rolename> ...]",
    "GETROLE <rolename>",
    "ROLES",
    "LIST",
    "LOAD",
    "LOG [<count> | RESET]",
    "SAVE",
    "SETUSER <username> <rule> [<rule> ...]",
    "USERS",
    "WHOAMI",
    "HELP",
  ];
  put_array_len(out, Some(HELP_LI.len()))?;
  for line in HELP_LI {
    put_bulk(out, Some(line.as_bytes()))?;
  }
  Ok(())
}

fn digest_add(digest: &mut [u8; 32], keyword: &[u8], name: &str, line: String) {
  let mut hasher = Sha256::new();
  hasher.update(keyword);
  hasher.update(name.as_bytes());
  hasher.update(b" ");
  hasher.update(line.as_bytes());
  let entry = hasher.finalize();
  for (slot, byte) in digest.iter_mut().zip(entry.iter()) {
    *slot ^= byte;
  }
}

fn deny_message(reason: DenyReason, name: &[u8]) -> Vec<u8> {
  let mut msg = Vec::new();
  match reason {
    DenyReason::Command => {
      msg.extend_from_slice(b"permissions to run the '");
      msg.extend_from_slice(name);
      msg.extend_from_slice(b"' command");
    }
    DenyReason::Key => {
      msg.extend_from_slice(b"permissions to access one of the keys used as arguments");
    }
    DenyReason::Channel => {
      msg.extend_from_slice(b"permissions to access one of the channels used as arguments");
    }
    DenyReason::Db => {
      msg.extend_from_slice(b"permissions to access one of the databases used as arguments");
    }
  }
  msg
}

fn db_clause_of(policy: &AclPolicy) -> String {
  policy.db_clause().unwrap_or_else(|| String::from("alldbs"))
}

fn parse_i64(raw: &[u8]) -> Option<i64> {
  from_utf8(raw).ok()?.parse().ok()
}

fn protocol_text(raw: &[u8], max: usize) -> Option<&str> {
  if raw.is_empty() || raw.len() > max {
    return None;
  }
  if raw.iter().any(|byte| *byte < 0x21 || *byte > 0x7e) {
    return None;
  }
  from_utf8(raw).ok()
}
