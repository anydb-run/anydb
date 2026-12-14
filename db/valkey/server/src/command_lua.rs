//! Lua `FUNCTION`, `FCALL`, `EVAL`, `EVALSHA` and `SCRIPT` command dispatch.
use core::{
  cell::Cell,
  future::{Future, ready},
  result::Result as CoreResult,
};
use std::rc::Rc;

use anydb_base::{
  DatabaseId, Error as BaseError, GuardedError, TenantId, TimeoutBudget, guarded, guarded_wait,
};
use anydb_kv::KvClient;
use anydb_valkey_lua::{
  Error as LuaError, FcallArgs, FunctionRegistry, LuaHost, LuaValue, LuaVm, Result as LuaResult,
  ScriptReply, ScriptStore, bind_args, error_table,
};
use anydb_valkey_proto::{CmdArg, MAX_DEPTH, RespVersion};
use anydb_valkey_store::Error as StoreError;
use hio::{sync::AbortToken, r#trait::RemoteWake};

use crate::{
  acl::{AclDeny, AclPolicy, command_has_sub},
  command::{DB_EPOCH_RETRY, is_db_independent_cmd},
  command_store::{
    CMD_CONFLICT_RETRY, conflict_backoff, conflict_retryable, exec_data_cmd, is_read_only_cmd,
  },
  error::Error as SrvError,
  function_restore::FunctionRestoreMode,
  lua_reply::{
    arg_bytes_li, arity_err_reply, format_function_list, hex_sha1, lua_cmd_err, lua_err_reply,
    parse_lua_select, split_key_arg_li, syntax_err_reply,
  },
  meta_kv::META_CAS_MAX_RETRY,
  reply::ReplySink,
  server::ValkeyServer,
  session::ValkeySession,
  store_ctx::StoreCtx,
};
/// Host used while loading a function library.
///
/// A library body only registers callbacks, so an engine call there is a script
/// error rather than a storage request.
pub(crate) struct FunctionLoadHost;
impl LuaHost for FunctionLoadHost {
  fn call(
    &mut self,
    _cmd: &[u8],
    _arg_li: &[LuaValue],
  ) -> impl Future<Output = LuaResult<LuaValue>> + '_ {
    ready(Err(LuaError::Runtime(
      "redis.call is not available during library load",
    )))
  }
  fn pcall(
    &mut self,
    _cmd: &[u8],
    _arg_li: &[LuaValue],
  ) -> impl Future<Output = LuaResult<LuaValue>> + '_ {
    ready(Err(LuaError::Runtime(
      "redis.pcall is not available during library load",
    )))
  }
  fn log(&mut self, _level: i32, _msg: &[u8]) {}
}
/// Rewrites every RESP2 null shape into the single RESP3 null reply.
///
/// A default script keeps RESP2 value semantics, so a `false` result arrives as
/// `NullBulk`; the wire dialect still has to emit `_` when the client negotiated
/// RESP3, which removed both the null bulk and the null array frame.
fn resp3_null_upgrade(reply: &mut ScriptReply, depth: usize) {
  if depth > MAX_DEPTH {
    return;
  }
  match reply {
    ScriptReply::NullBulk | ScriptReply::NullArray => *reply = ScriptReply::Null,
    ScriptReply::Array(item_li) | ScriptReply::Set(item_li) => {
      for item in item_li {
        resp3_null_upgrade(item, depth + 1);
      }
    }
    ScriptReply::Map(pair_li) => {
      for (key, value) in pair_li {
        resp3_null_upgrade(key, depth + 1);
        resp3_null_upgrade(value, depth + 1);
      }
    }
    _ => {}
  }
}

/// Projects one script result with the script dialect, then the session dialect.
fn script_reply(
  value: &LuaValue,
  script_ver: RespVersion,
  session_ver: RespVersion,
) -> ScriptReply {
  let mut reply = value.to_reply(script_ver);
  if session_ver == RespVersion::Resp3 {
    resp3_null_upgrade(&mut reply, 0);
  }
  reply
}

/// Async host bridge exposing [`ValkeyServer`]'s store to Lua scripts.
struct ServerLuaHost<'a, B: KvClient + 'static, W: RemoteWake> {
  server: &'a ValkeyServer<B, W>,
  tenant_id: TenantId,
  db_id: DatabaseId,
  policy: &'a AclPolicy,
  version: RespVersion,
  read_only: bool,
  budget: TimeoutBudget,
  abort: &'a AbortToken,
  /// Authenticated user reported by an `ACL LOG` entry.
  username: &'a str,
  /// Wire client identifier reported by an `ACL LOG` entry.
  client_id: u64,
  /// Logical payload bytes accumulated by the script's commands.
  logical_byte: &'a Cell<i64>,
}
impl<B: KvClient + 'static, W: RemoteWake> ServerLuaHost<'_, B, W> {
  async fn run_cmd(
    &mut self,
    cmd_upper: Vec<u8>,
    raw_arg_li: Vec<Vec<u8>>,
    is_pcall: bool,
  ) -> LuaResult<LuaValue> {
    if self.abort.is_aborted() {
      return Err(LuaError::Base(BaseError::Canceled));
    }
    if cmd_upper.eq_ignore_ascii_case(b"SELECT") {
      let [raw_db] = raw_arg_li.as_slice() else {
        return lua_cmd_err(is_pcall, b"ERR wrong number of arguments");
      };
      let db_raw = match parse_lua_select(raw_db) {
        Ok(db_raw) => db_raw,
        Err(msg) => return lua_cmd_err(is_pcall, msg),
      };
      if !self.server.backend.db_in_range(db_raw) {
        return lua_cmd_err(is_pcall, b"ERR DB index is out of range");
      }
      let select_li = [
        CmdArg::Borrowed(b"SELECT"),
        CmdArg::Borrowed(raw_db.as_slice()),
      ];
      if let Some(deny) = self
        .policy
        .check(b"SELECT", None, &select_li, self.db_id.get())
      {
        let object = select_li
          .get(deny.arg_idx)
          .map_or(b"SELECT".as_slice(), CmdArg::as_bytes);
        self.server.acl_log_entry(AclDeny {
          tenant_id: self.tenant_id,
          reason: deny.reason,
          context: "lua",
          object,
          username: self.username,
          client_id: self.client_id,
        });
        return lua_cmd_err(is_pcall, b"NOPERM database is not allowed");
      }
      self
        .server
        .backend
        .ensure_db(self.tenant_id, DatabaseId::new(db_raw), false)
        .await
        .map_err(|err| LuaError::Base(BaseError::from(SrvError::from(err))))?;
      let ok = ScriptReply::Simple(b"OK".to_vec());
      self.db_id = DatabaseId::new(db_raw);
      return Ok(LuaValue::from_reply(&ok, self.version));
    }
    if self.read_only && !is_read_only_cmd(&cmd_upper, &raw_arg_li) {
      return lua_cmd_err(
        is_pcall,
        b"Write commands are not allowed from read-only scripts",
      );
    }
    let mut full_li = Vec::with_capacity(raw_arg_li.len() + 1);
    full_li.push(CmdArg::Borrowed(&cmd_upper));
    for arg in &raw_arg_li {
      full_li.push(CmdArg::Borrowed(arg.as_slice()));
    }
    let sub = if command_has_sub(&cmd_upper) {
      full_li.get(1).map(CmdArg::as_bytes)
    } else {
      None
    };
    if let Some(deny) = self
      .policy
      .check(&cmd_upper, sub, &full_li, self.db_id.get())
    {
      let object = full_li
        .get(deny.arg_idx)
        .map_or(cmd_upper.as_slice(), CmdArg::as_bytes);
      self.server.acl_log_entry(AclDeny {
        tenant_id: self.tenant_id,
        reason: deny.reason,
        context: "lua",
        object,
        username: self.username,
        client_id: self.client_id,
      });
      return lua_cmd_err(
        is_pcall,
        b"NOPERM this user has no permissions to run this command or access this key",
      );
    }
    if cmd_upper.eq_ignore_ascii_case(b"PUBLISH") || cmd_upper.eq_ignore_ascii_case(b"SPUBLISH") {
      let [channel, payload] = raw_arg_li.as_slice() else {
        return lua_cmd_err(is_pcall, b"ERR wrong number of arguments");
      };
      let is_shard = cmd_upper.eq_ignore_ascii_case(b"SPUBLISH");
      let cnt = self
        .server
        .publish(self.tenant_id, is_shard, channel, payload)
        .await
        .map_err(|err| LuaError::Base(BaseError::from(err)))?;
      let reply = ScriptReply::Integer(i64::try_from(cnt).unwrap_or(i64::MAX));
      return Ok(LuaValue::from_reply(&reply, self.version));
    }
    // A Lua write on a non-zero database has to register the identity map row
    // just like a wire command, so `FLUSHALL` and `INFO keyspace` never miss it.
    let is_write = !is_read_only_cmd(&cmd_upper, &raw_arg_li);
    let mut epoch_attempt = 0_u32;
    let mut conflict_attempt = 0_u32;
    loop {
      if !is_db_independent_cmd(&cmd_upper) && self.tenant_id.get() != 0 {
        self
          .server
          .backend
          .ensure_db(self.tenant_id, self.db_id, is_write)
          .await
          .map_err(|err| LuaError::Base(BaseError::from(SrvError::from(err))))?;
      }
      let ctx = StoreCtx::new(
        &self.server.backend,
        self.tenant_id,
        self.db_id,
        self.policy,
        &self.server.watch,
      );
      let mut sink = ReplySink::lua(self.version);
      let logical_before = self.logical_byte.get();
      let result = guarded(
        exec_data_cmd(
          &ctx,
          &cmd_upper,
          &raw_arg_li,
          &mut sink,
          self.budget,
          self.abort,
        ),
        self.budget,
        self.abort,
      )
      .await;
      // A script can issue many commands, so the payload delta accumulates
      // across all of them and is recorded once when the script completes.
      self
        .logical_byte
        .set(self.logical_byte.get().saturating_add(ctx.take_logical()));
      if matches!(
        &result,
        Err(GuardedError::Inner(SrvError::Store(
          StoreError::DbEpochMismatch
        )))
      ) && epoch_attempt < DB_EPOCH_RETRY
      {
        // A rotation won the race after this command resolved its map row. The
        // rejected write is all-or-nothing, so the whole command re-runs against
        // the refreshed source and destination bindings.
        ctx
          .refresh_epoch(is_write)
          .await
          .map_err(|err| LuaError::Base(BaseError::from(SrvError::from(err))))?;
        epoch_attempt = epoch_attempt.saturating_add(1);
        continue;
      }
      let handled = match result {
        Ok(handled) => handled,
        Err(GuardedError::Inner(SrvError::Base(BaseError::Timeout(_)))) => {
          return lua_cmd_err(is_pcall, b"ERR statement timeout");
        }
        Err(GuardedError::Inner(err))
          if conflict_retryable(&err) && conflict_attempt < CMD_CONFLICT_RETRY =>
        {
          // The failed `redis.call` committed nothing, so replaying only that
          // call keeps the script state and every earlier call intact. Its
          // payload delta never reached the store either.
          self.logical_byte.set(logical_before);
          conflict_attempt = conflict_attempt.saturating_add(1);
          match guarded_wait(conflict_backoff(conflict_attempt), self.budget, self.abort).await {
            Ok(()) => {}
            Err(GuardedError::Aborted) => return Err(LuaError::Base(BaseError::Canceled)),
            Err(GuardedError::Expired(_)) => {
              return lua_cmd_err(is_pcall, b"ERR statement timeout");
            }
            Err(GuardedError::Inner(never)) => match never {},
          }
          continue;
        }
        Err(GuardedError::Inner(err)) => return Err(LuaError::Base(err.into())),
        Err(GuardedError::Aborted) => return Err(LuaError::Base(BaseError::Canceled)),
        Err(GuardedError::Expired(_)) => {
          return lua_cmd_err(is_pcall, b"ERR statement timeout");
        }
      };
      if !handled {
        return lua_cmd_err(is_pcall, b"Unknown Redis command called from script");
      }
      return match sink.into_reply() {
        ScriptReply::Error(msg) => lua_cmd_err(is_pcall, &msg),
        other => Ok(LuaValue::from_reply(&other, self.version)),
      };
    }
  }
}
impl<B: KvClient + 'static, W: RemoteWake> LuaHost for ServerLuaHost<'_, B, W> {
  fn call(
    &mut self,
    cmd: &[u8],
    arg_li: &[LuaValue],
  ) -> impl Future<Output = LuaResult<LuaValue>> + '_ {
    let mut cmd_upper = cmd.to_vec();
    cmd_upper.make_ascii_uppercase();
    let parsed = arg_bytes_li(arg_li);
    async move {
      let raw_arg_li = parsed?;
      self.run_cmd(cmd_upper, raw_arg_li, false).await
    }
  }
  fn pcall(
    &mut self,
    cmd: &[u8],
    arg_li: &[LuaValue],
  ) -> impl Future<Output = LuaResult<LuaValue>> + '_ {
    let mut cmd_upper = cmd.to_vec();
    cmd_upper.make_ascii_uppercase();
    let parsed = arg_bytes_li(arg_li);
    async move {
      let raw_arg_li = match parsed {
        Ok(li) => li,
        Err(err) => return Ok(error_table(err.to_string().as_bytes())),
      };
      self.run_cmd(cmd_upper, raw_arg_li, true).await
    }
  }
  fn log(&mut self, _level: i32, _msg: &[u8]) {}
  fn set_resp(&mut self, version: RespVersion) {
    self.version = version;
  }
}
impl<B: KvClient + 'static, W: RemoteWake> ValkeyServer<B, W> {
  /// Dispatches one Lua library or script command when `name` matches.
  pub(crate) async fn exec_lua_cmd(
    &self,
    session: &mut ValkeySession,
    name: &[u8],
    arg_li: &[Vec<u8>],
    abort: &AbortToken,
  ) -> Option<ScriptReply> {
    if name.eq_ignore_ascii_case(b"FUNCTION") {
      return Some(self.cmd_function(session, arg_li, abort).await);
    }
    if name.eq_ignore_ascii_case(b"FCALL") || name.eq_ignore_ascii_case(b"FCALL_RO") {
      let read_only = name.eq_ignore_ascii_case(b"FCALL_RO");
      return Some(self.cmd_fcall(session, arg_li, read_only, abort).await);
    }
    if name.eq_ignore_ascii_case(b"EVAL")
      || name.eq_ignore_ascii_case(b"EVALSHA")
      || name.eq_ignore_ascii_case(b"EVAL_RO")
      || name.eq_ignore_ascii_case(b"EVALSHA_RO")
    {
      let is_sha =
        name.eq_ignore_ascii_case(b"EVALSHA") || name.eq_ignore_ascii_case(b"EVALSHA_RO");
      let read_only =
        name.eq_ignore_ascii_case(b"EVAL_RO") || name.eq_ignore_ascii_case(b"EVALSHA_RO");
      return Some(
        self
          .cmd_eval(session, arg_li, is_sha, read_only, abort)
          .await,
      );
    }
    if name.eq_ignore_ascii_case(b"SCRIPT") {
      return Some(self.cmd_script(session, arg_li).await);
    }
    None
  }
  pub(crate) fn registry_rc(&self, tenant_id: TenantId) -> Rc<FunctionRegistry> {
    let mut map = self.lua.borrow_mut();
    Rc::clone(&map.entry(tenant_id).or_default().registry)
  }
  fn script_store_rc(&self, tenant_id: TenantId) -> Rc<ScriptStore> {
    let mut map = self.lua.borrow_mut();
    Rc::clone(&map.entry(tenant_id).or_default().script_store)
  }
  pub(crate) fn with_tenant_lua_mut<R>(
    &self,
    tenant_id: TenantId,
    f: impl FnOnce(&mut FunctionRegistry, &mut ScriptStore) -> R,
  ) -> R {
    let mut map = self.lua.borrow_mut();
    let state = map.entry(tenant_id).or_default();
    let registry = Rc::make_mut(&mut state.registry);
    let script_store = Rc::make_mut(&mut state.script_store);
    f(registry, script_store)
  }
  async fn cmd_function(
    &self,
    session: &ValkeySession,
    arg_li: &[Vec<u8>],
    abort: &AbortToken,
  ) -> ScriptReply {
    let Some(sub) = arg_li.first() else {
      return arity_err_reply(b"FUNCTION");
    };
    let rest = arg_li.get(1..).unwrap_or(&[]);
    let tenant_id = session.tenant_id();
    if sub.eq_ignore_ascii_case(b"LOAD") {
      let (replace, code) = match rest {
        [code] => (false, code.as_slice()),
        [flag, code] if flag.eq_ignore_ascii_case(b"REPLACE") => (true, code.as_slice()),
        _ => return syntax_err_reply(),
      };
      let budget = session.statement_budget(session.batch_now());
      return match self
        .apply_function_load(tenant_id, code, replace, budget, abort)
        .await
      {
        Ok(lib_name) => ScriptReply::Bulk(lib_name),
        Err(err) => lua_err_reply(&err),
      };
    }
    if sub.eq_ignore_ascii_case(b"DELETE") {
      let [lib_name] = rest else {
        return arity_err_reply(b"FUNCTION");
      };
      return match self.apply_function_delete(tenant_id, lib_name, abort).await {
        Ok(()) => ScriptReply::status(b"OK"),
        Err(err) => lua_err_reply(&err),
      };
    }
    if sub.eq_ignore_ascii_case(b"FLUSH") {
      if rest.len() > 1 {
        return syntax_err_reply();
      }
      if let Some(mode) = rest.first()
        && !mode.eq_ignore_ascii_case(b"ASYNC")
        && !mode.eq_ignore_ascii_case(b"SYNC")
      {
        return syntax_err_reply();
      }
      return match self.apply_function_flush(tenant_id).await {
        Ok(()) => ScriptReply::status(b"OK"),
        Err(err) => ScriptReply::Error(format!("ERR {err}").into_bytes()),
      };
    }
    if sub.eq_ignore_ascii_case(b"RESTORE") {
      let Some(serialized) = rest.first() else {
        return arity_err_reply(b"FUNCTION");
      };
      let mode = match rest.get(1) {
        None => FunctionRestoreMode::Append,
        Some(mode) if mode.eq_ignore_ascii_case(b"FLUSH") => FunctionRestoreMode::Flush,
        Some(mode) if mode.eq_ignore_ascii_case(b"APPEND") => FunctionRestoreMode::Append,
        Some(mode) if mode.eq_ignore_ascii_case(b"REPLACE") => FunctionRestoreMode::Replace,
        Some(_) => return syntax_err_reply(),
      };
      if rest.len() > 2 {
        return syntax_err_reply();
      }
      let budget = session.statement_budget(session.batch_now());
      return match self
        .apply_function_restore(tenant_id, serialized, mode, budget, abort)
        .await
      {
        Ok(()) => ScriptReply::status(b"OK"),
        Err(err) => lua_err_reply(&err),
      };
    }
    if sub.eq_ignore_ascii_case(b"LIST") {
      if let Err(err) = self.sync_func_if_stale(tenant_id, abort, false).await {
        return ScriptReply::Error(format!("ERR {err}").into_bytes());
      }
      let registry = self.registry_rc(tenant_id);
      let info_li = registry.list();
      return format_function_list(&info_li, session.version);
    }
    ScriptReply::error(b"ERR unknown FUNCTION subcommand")
  }
  /// Persists one script row and reconciles the local cache with the live epoch.
  ///
  /// The persisted epoch is compared with the local one: a higher remote epoch
  /// drops every prototype the flush invalidated before inserting the new one,
  /// while a lower one means the local flush is ahead and the persist is
  /// retried under the new epoch instead of caching a row that no longer
  /// belongs to the live generation.
  async fn cache_persisted_script(
    &self,
    tenant_id: TenantId,
    sha1: &[u8; 20],
    src: &[u8],
    proto: Rc<anydb_valkey_lua::LuaProto>,
  ) -> CoreResult<(), String> {
    for _ in 0..META_CAS_MAX_RETRY {
      let epoch = self
        .persist_script_live(tenant_id, sha1, src)
        .await
        .map_err(|err| err.to_string())?;
      // Read the local epoch after the store round trip: a `SCRIPT FLUSH` may
      // have landed while the persist was in flight, and inserting the row
      // against the pre-flight epoch would resurrect a flushed prototype.
      let cur = self
        .script_epoch
        .borrow()
        .get(&tenant_id)
        .copied()
        .unwrap_or(0);
      if epoch < cur {
        continue;
      }
      if epoch > cur {
        self.with_tenant_lua_mut(tenant_id, |_, store| store.flush());
      }
      self.with_tenant_lua_mut(tenant_id, |_, store| {
        store.insert_digest(sha1, Rc::clone(&proto));
      });
      self.record_script_epoch(tenant_id, epoch);
      return Ok(());
    }
    Err(String::from(
      "valkey script epoch reconciliation retry exhausted",
    ))
  }
  async fn cmd_fcall(
    &self,
    session: &mut ValkeySession,
    arg_li: &[Vec<u8>],
    read_only: bool,
    abort: &AbortToken,
  ) -> ScriptReply {
    let cmd_name = if read_only {
      b"FCALL_RO".as_slice()
    } else {
      b"FCALL"
    };
    let (Some(fn_name), Some(raw_num_key)) = (arg_li.first(), arg_li.get(1)) else {
      return arity_err_reply(cmd_name);
    };
    let rest = arg_li.get(2..).unwrap_or(&[]);
    let Some((key_li, call_arg_li)) = split_key_arg_li(raw_num_key, rest) else {
      return ScriptReply::error(b"ERR invalid number of keys");
    };
    let tenant_id = session.tenant_id();
    if let Err(err) = self.sync_func_if_stale(tenant_id, abort, false).await {
      return ScriptReply::Error(format!("ERR {err}").into_bytes());
    }
    let registry = self.registry_rc(tenant_id);
    let budget = session.statement_budget(session.batch_now());
    let logical_byte = Cell::new(0_i64);
    let host = ServerLuaHost {
      server: self,
      tenant_id,
      db_id: session.db_id,
      policy: &session.policy,
      version: RespVersion::Resp2,
      read_only,
      budget,
      abort,
      username: session
        .identity
        .as_ref()
        .map_or("default", |identity| identity.role_name.as_str()),
      client_id: session.client_id,
      logical_byte: &logical_byte,
    };
    let mut vm = LuaVm::with_shared_env(&self.lua_env, host);
    vm.set_timeout(budget);
    let reply = match Box::pin(vm.fcall(
      &registry,
      fn_name,
      FcallArgs {
        key_li,
        arg_li: call_arg_li,
        read_only,
      },
      abort,
    ))
    .await
    {
      Ok(val) => script_reply(&val, vm.resp_version(), session.version),
      Err(err) => lua_err_reply(&err),
    };
    session.add_logical_byte(logical_byte.get());
    reply
  }
  async fn cmd_eval(
    &self,
    session: &mut ValkeySession,
    arg_li: &[Vec<u8>],
    is_sha: bool,
    read_only: bool,
    abort: &AbortToken,
  ) -> ScriptReply {
    let cmd_name = match (is_sha, read_only) {
      (true, true) => b"EVALSHA_RO".as_slice(),
      (true, false) => b"EVALSHA".as_slice(),
      (false, true) => b"EVAL_RO".as_slice(),
      (false, false) => b"EVAL".as_slice(),
    };
    let (Some(src_or_sha), Some(raw_num_key)) = (arg_li.first(), arg_li.get(1)) else {
      return arity_err_reply(cmd_name);
    };
    let rest = arg_li.get(2..).unwrap_or(&[]);
    let Some((key_li, arg_li)) = split_key_arg_li(raw_num_key, rest) else {
      return ScriptReply::error(b"ERR invalid number of keys");
    };
    let tenant_id = session.tenant_id();
    if !self.script_epoch.borrow().contains_key(&tenant_id)
      && let Err(err) = self.sync_script_epoch(tenant_id).await
    {
      return ScriptReply::Error(format!("ERR {err}").into_bytes());
    }
    let budget = session.statement_budget(session.batch_now());
    let logical_byte = Cell::new(0_i64);
    let host = ServerLuaHost {
      server: self,
      tenant_id,
      db_id: session.db_id,
      policy: &session.policy,
      version: RespVersion::Resp2,
      read_only,
      budget,
      abort,
      username: session
        .identity
        .as_ref()
        .map_or("default", |identity| identity.role_name.as_str()),
      client_id: session.client_id,
      logical_byte: &logical_byte,
    };
    let mut vm = LuaVm::with_shared_env(&self.lua_env, host);
    vm.set_timeout(budget);
    // Compile first and install the local cache only after the KV write
    // commits. A concurrent `SCRIPT FLUSH` either wins the optimistic conflict
    // or clears the cache after this call, and the epoch comparison below keeps
    // a flushed prototype from being reinserted.
    let prepared = if is_sha {
      let store = self.script_store_rc(tenant_id);
      match store.prepare_evalsha(&mut vm, src_or_sha, key_li, arg_li) {
        Err(LuaError::NoScript) => {
          let Some(sha1) = ScriptStore::digest_from_hex(src_or_sha) else {
            return lua_err_reply(&LuaError::NoScript);
          };
          let (remote_epoch, src_opt) = match self.load_script_source(tenant_id, &sha1).await {
            Ok(pair) => pair,
            Err(err) => return ScriptReply::Error(format!("ERR {err}").into_bytes()),
          };
          let Some(src) = src_opt else {
            return lua_err_reply(&LuaError::NoScript);
          };
          let proto = match ScriptStore::compile(&src) {
            Ok((_, proto)) => proto,
            Err(err) => return lua_err_reply(&err),
          };
          let local_epoch = self
            .script_epoch
            .borrow()
            .get(&tenant_id)
            .copied()
            .unwrap_or(0);
          // A delayed snapshot may report an older epoch; only a strictly
          // newer flush may discard prototypes cached after the local load.
          if remote_epoch > local_epoch {
            // A peer flushed the cache between the local miss and this read, so
            // every older cached prototype is stale before the source lands.
            self.with_tenant_lua_mut(tenant_id, |_, store| store.flush());
            self.record_script_epoch(tenant_id, remote_epoch);
          }
          self.with_tenant_lua_mut(tenant_id, |_, store| {
            store.insert_digest(&sha1, Rc::clone(&proto));
          });
          bind_args(&mut vm, key_li, arg_li);
          Ok(proto)
        }
        other => other,
      }
    } else {
      let (sha1, proto) = match ScriptStore::compile(src_or_sha) {
        Ok(compiled) => compiled,
        Err(err) => return lua_err_reply(&err),
      };
      if let Err(msg) = self
        .cache_persisted_script(tenant_id, &sha1, src_or_sha, Rc::clone(&proto))
        .await
      {
        return ScriptReply::Error(format!("ERR {msg}").into_bytes());
      }
      bind_args(&mut vm, key_li, arg_li);
      Ok(proto)
    };
    let proto = match prepared {
      Ok(proto) => proto,
      Err(err) => return lua_err_reply(&err),
    };
    let reply = match Box::pin(vm.execute(&proto, abort)).await {
      Ok(val) => script_reply(&val, vm.resp_version(), session.version),
      Err(err) => lua_err_reply(&err),
    };
    session.add_logical_byte(logical_byte.get());
    reply
  }
  async fn cmd_script(&self, session: &ValkeySession, arg_li: &[Vec<u8>]) -> ScriptReply {
    let Some(sub) = arg_li.first() else {
      return arity_err_reply(b"SCRIPT");
    };
    let rest = arg_li.get(1..).unwrap_or(&[]);
    let tenant_id = session.tenant_id();
    if !self.script_epoch.borrow().contains_key(&tenant_id)
      && let Err(err) = self.sync_script_epoch(tenant_id).await
    {
      return ScriptReply::Error(format!("ERR {err}").into_bytes());
    }
    if sub.eq_ignore_ascii_case(b"LOAD") {
      let [src] = rest else {
        return arity_err_reply(b"SCRIPT");
      };
      let (sha1, proto) = match ScriptStore::compile(src) {
        Ok(compiled) => compiled,
        Err(err) => return lua_err_reply(&err),
      };
      if let Err(msg) = self
        .cache_persisted_script(tenant_id, &sha1, src, proto)
        .await
      {
        return ScriptReply::Error(format!("ERR {msg}").into_bytes());
      }
      return ScriptReply::Bulk(hex_sha1(&sha1));
    }
    if sub.eq_ignore_ascii_case(b"EXISTS") {
      // An invalid digest is simply absent; the valid ones still share one
      // snapshot batch, so a mixed request never costs a per-digest round trip.
      let mut sha_li = Vec::with_capacity(rest.len());
      let mut pos_li = Vec::with_capacity(rest.len());
      let mut exists_li = vec![0_i64; rest.len()];
      for (idx, raw) in rest.iter().enumerate() {
        if let Some(sha1) = ScriptStore::digest_from_hex(raw) {
          sha_li.push(sha1);
          pos_li.push(idx);
        }
      }
      if !sha_li.is_empty() {
        let (remote_epoch, source_li) = match self.load_script_source_many(tenant_id, &sha_li).await
        {
          Ok(pair) => pair,
          Err(err) => return ScriptReply::Error(format!("ERR {err}").into_bytes()),
        };
        let local_epoch = self
          .script_epoch
          .borrow()
          .get(&tenant_id)
          .copied()
          .unwrap_or(0);
        if remote_epoch > local_epoch {
          self.with_tenant_lua_mut(tenant_id, |_, store| store.flush());
          self.record_script_epoch(tenant_id, remote_epoch);
        }
        let store = self.script_store_rc(tenant_id);
        for ((sha1, source), idx) in sha_li.iter().zip(source_li).zip(pos_li) {
          if let Some(slot) = exists_li.get_mut(idx) {
            *slot = i64::from(store.contains_digest(sha1) || source.is_some());
          }
        }
      }
      return ScriptReply::Array(exists_li.into_iter().map(ScriptReply::Integer).collect());
    }
    if sub.eq_ignore_ascii_case(b"FLUSH") {
      return match self.flush_script(tenant_id).await {
        Ok(epoch) => {
          self.with_tenant_lua_mut(tenant_id, |_, script_store| script_store.flush());
          self.record_script_epoch(tenant_id, epoch);
          ScriptReply::status(b"OK")
        }
        Err(err) => ScriptReply::Error(format!("ERR {err}").into_bytes()),
      };
    }
    ScriptReply::error(b"ERR unknown SCRIPT subcommand")
  }
}
