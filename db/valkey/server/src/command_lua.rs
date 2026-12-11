//! Lua `FUNCTION`, `FCALL`, `EVAL`, `EVALSHA` and `SCRIPT` command dispatch.
use core::{
  cell::Cell,
  fmt::Write,
  future::{Future, ready},
  result::Result as CoreResult,
  str::from_utf8,
};
use std::{rc::Rc, time::Instant};

use anydb_base::{DatabaseId, Error as BaseError, GuardedError, TenantId, TimeoutBudget, guarded};
use anydb_kv::KvClient;
use anydb_valkey_lua::{
  Error as LuaError, FcallArgs, FunctionRegistry, LuaHost, LuaValue, LuaVm, Result as LuaResult,
  ScriptReply, ScriptStore, bind_args, clean_line, error_table,
};
use anydb_valkey_proto::{CmdArg, RespVersion};
use hio::{RemoteWake, sync::AbortToken};
use itoa::Buffer as ItoaBuffer;
use zmij::Buffer as ZmijBuffer;

use crate::{
  acl::AclPolicy,
  backend::StoreCtx,
  command::is_db_independent_cmd,
  command_store::{exec_data_cmd, is_read_only_cmd, parse_i64},
  error::Error as SrvError,
  function_restore::FunctionRestoreMode,
  key_meta::keys_allowed,
  meta_kv::META_CAS_MAX_RETRY,
  reply::{ReplySink, arity_err_body},
  server::ValkeyServer,
  session::ValkeySession,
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
      let Some(db_raw) = from_utf8(raw_db).ok().and_then(|raw| raw.parse().ok()) else {
        return lua_cmd_err(is_pcall, b"ERR DB index is out of range");
      };
      if !self.server.backend.db_in_range(db_raw)
        || !self.policy.allows_command(b"SELECT")
        || !self.policy.allows_db(db_raw)
      {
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
    if !self.policy.allows_command(&cmd_upper) || !keys_allowed(self.policy, &cmd_upper, &full_li) {
      return lua_cmd_err(
        is_pcall,
        b"NOPERM this user has no permissions to run this command or access this key",
      );
    }
    if !is_db_independent_cmd(&cmd_upper)
      && (!self.policy.allows_db(self.db_id.get())
        || (cmd_upper.eq_ignore_ascii_case(b"FLUSHALL") && !self.policy.allows_all_dbs()))
    {
      return lua_cmd_err(
        is_pcall,
        b"NOPERM this user has no permissions to access this database",
      );
    }
    let ctx = StoreCtx::new(
      &self.server.backend,
      self.tenant_id,
      self.db_id,
      self.policy,
      &self.server.watch,
    );
    let mut sink = ReplySink::lua(self.version);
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
    // A script can issue many commands, so the payload delta accumulates across
    // all of them and is recorded once when the script completes.
    self
      .logical_byte
      .set(self.logical_byte.get().saturating_add(ctx.take_logical()));
    let handled = match result {
      Ok(handled) => handled,
      Err(GuardedError::Inner(SrvError::Base(BaseError::Timeout(_)))) => {
        return lua_cmd_err(is_pcall, b"ERR statement timeout");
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
    match sink.into_reply() {
      ScriptReply::Error(msg) => lua_cmd_err(is_pcall, &msg),
      other => Ok(LuaValue::from_reply(&other, self.version)),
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
      let budget = session.statement_budget(Instant::now());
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
      let budget = session.statement_budget(Instant::now());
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
    let budget = session.statement_budget(Instant::now());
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
      Ok(val) => val.to_reply(vm.resp_version()),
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
    let budget = session.statement_budget(Instant::now());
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
          if remote_epoch != local_epoch {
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
      Ok(val) => val.to_reply(vm.resp_version()),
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
        if local_epoch != remote_epoch {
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
/// Builds the arity error reply of one Lua command.
fn arity_err_reply(name: &[u8]) -> ScriptReply {
  ScriptReply::Error(arity_err_body(name))
}
/// Builds the syntax error reply of one Lua command.
fn syntax_err_reply() -> ScriptReply {
  ScriptReply::error(b"ERR syntax error")
}
type SplitKeyArg<'a> = (&'a [Vec<u8>], &'a [Vec<u8>]);
type LibGroup<'a> = (&'a [u8], Vec<&'a anydb_valkey_lua::FunctionInfo>);
fn split_key_arg_li<'a>(raw_num_key: &[u8], rest: &'a [Vec<u8>]) -> Option<SplitKeyArg<'a>> {
  let numkey = parse_i64(raw_num_key)?;
  if numkey < 0 {
    return None;
  }
  let numkey = usize::try_from(numkey).ok()?;
  if numkey > rest.len() {
    return None;
  }
  Some((&rest[..numkey], &rest[numkey..]))
}
fn arg_bytes_li(arg_li: &[LuaValue]) -> LuaResult<Vec<Vec<u8>>> {
  let mut out = Vec::with_capacity(arg_li.len());
  let mut int_buf = ItoaBuffer::new();
  let mut float_buf = ZmijBuffer::new();
  for val in arg_li {
    let bytes = match val {
      LuaValue::Str(raw) => raw.to_vec(),
      LuaValue::Number(num) => {
        if *num == 0.0 {
          b"0".to_vec()
        } else if num.fract() == 0.0 && *num >= (i64::MIN as f64) && *num < -(i64::MIN as f64) {
          // `2^63` is exactly representable as `f64` but overflows `i64`;
          // requiring the strict upper bound avoids a silent saturation to
          // `i64::MAX` and keeps such values in their decimal form.
          int_buf.format(*num as i64).as_bytes().to_vec()
        } else {
          float_buf.format(*num).as_bytes().to_vec()
        }
      }
      LuaValue::Bool(flag) => {
        if *flag {
          b"1".to_vec()
        } else {
          b"0".to_vec()
        }
      }
      LuaValue::Nil | LuaValue::Null | LuaValue::Table(_) => {
        return Err(LuaError::Runtime(
          "Lua redis() command arguments must be strings or integers",
        ));
      }
    };
    out.push(bytes);
  }
  Ok(out)
}
fn lua_cmd_err(is_pcall: bool, msg: &[u8]) -> LuaResult<LuaValue> {
  if is_pcall {
    Ok(error_table(msg))
  } else {
    Err(LuaError::Raised(String::from_utf8_lossy(msg).into()))
  }
}
fn lua_err_reply(err: &LuaError) -> ScriptReply {
  let body = match err {
    LuaError::Raised(msg) => {
      if msg.starts_with("NOPERM ") || msg.starts_with("ERR ") || msg.starts_with("WRONGTYPE ") {
        msg.as_bytes().to_vec()
      } else {
        format!("ERR {msg}").into_bytes()
      }
    }
    LuaError::NoScript => b"NOSCRIPT No matching script. Please use EVAL.".to_vec(),
    LuaError::Runtime("function not found") => b"ERR Function not found".to_vec(),
    other => format!("ERR {other}").into_bytes(),
  };
  ScriptReply::Error(clean_line(&body))
}
fn format_function_list(
  info_li: &[anydb_valkey_lua::FunctionInfo],
  version: RespVersion,
) -> ScriptReply {
  let mut lib_li: Vec<LibGroup<'_>> = Vec::new();
  for info in info_li {
    if let Some((_, fn_li)) = lib_li
      .iter_mut()
      .find(|(lib_name, _)| *lib_name == info.library.as_slice())
    {
      fn_li.push(info);
    } else {
      lib_li.push((info.library.as_slice(), vec![info]));
    }
  }
  let mut out = Vec::with_capacity(lib_li.len());
  for (lib_name, fn_li) in lib_li {
    let fn_frame_li: Vec<ScriptReply> = fn_li
      .into_iter()
      .map(|info| {
        let flag_li: Vec<ScriptReply> = info
          .flag_li
          .iter()
          .map(|flag| ScriptReply::Bulk(flag.clone()))
          .collect();
        let pair_li = vec![
          (
            ScriptReply::Bulk(b"name".to_vec()),
            ScriptReply::Bulk(info.name.clone()),
          ),
          (
            ScriptReply::Bulk(b"description".to_vec()),
            if version == RespVersion::Resp3 {
              ScriptReply::Null
            } else {
              ScriptReply::NullBulk
            },
          ),
          (
            ScriptReply::Bulk(b"flags".to_vec()),
            ScriptReply::Array(flag_li),
          ),
        ];
        kv_container(pair_li, version)
      })
      .collect();
    let pair_li = vec![
      (
        ScriptReply::Bulk(b"library_name".to_vec()),
        ScriptReply::Bulk(lib_name.to_vec()),
      ),
      (
        ScriptReply::Bulk(b"engine".to_vec()),
        ScriptReply::Bulk(b"LUA".to_vec()),
      ),
      (
        ScriptReply::Bulk(b"functions".to_vec()),
        ScriptReply::Array(fn_frame_li),
      ),
    ];
    out.push(kv_container(pair_li, version));
  }
  ScriptReply::Array(out)
}
fn kv_container(pair_li: Vec<(ScriptReply, ScriptReply)>, version: RespVersion) -> ScriptReply {
  if version == RespVersion::Resp3 {
    ScriptReply::Map(pair_li)
  } else {
    let mut flat = Vec::with_capacity(pair_li.len() * 2);
    for (k, v) in pair_li {
      flat.push(k);
      flat.push(v);
    }
    ScriptReply::Array(flat)
  }
}
fn hex_sha1(digest: &[u8; 20]) -> Vec<u8> {
  let mut out = String::with_capacity(40);
  for byte in digest {
    let _ = write!(out, "{byte:02x}");
  }
  out.into_bytes()
}
