//! Script commands share the caller's snapshot, key checks and mutation set.
mod dump;

use core::time::Duration;
use std::{rc::Rc, time::Instant};

use anydb_base::{Error as BaseError, TimeoutBudget};
use anydb_spi_kv::KvStore;
use anydb_valkey_lua::{
  self as lua, ActiveCallGuard, ActiveCallInfo, ActiveCallKind, FcallArgs, KillOutcome, LuaHost,
  LuaProto, LuaTable, LuaValue, LuaVm, ScriptReply as Reply, ScriptStore, SharedLuaEnv,
  compile_with_timeout, error_table,
};
use anydb_valkey_proto::{CmdArg, RespVersion};
use byte_wild::glob_match;
use dump::{
  FunctionMutation, PreparedLibrary, RestoreMode, compile_library_source, function_dump,
  function_restore, persist_function_mutation, sync_functions,
};
use hio_sync::AbortToken;
use itoa::Buffer;

use crate::{
  Access, Failure, Result, Session,
  cmd::{CmdId, Entry, commands, is_container, resolve as resolve_cmd},
  meter,
  storage::{Batch, SYNTAX, number, stream_read::StreamReadCmd},
};

thread_local! {
  static SHARED_ENV: SharedLuaEnv = SharedLuaEnv::new();
}

/// Runs `f` with this core's shared sealed Lua standard-library environment.
pub(super) fn with_shared_lua_env<R>(f: impl FnOnce(&SharedLuaEnv) -> R) -> R {
  SHARED_ENV.with(f)
}

struct Host<'a, 'b, K: KvStore> {
  batch: &'a mut Batch<'b, K>,
  access: &'a Access,
  call_guard: &'a ActiveCallGuard,
  failed: bool,
  resp: RespVersion,
}

impl<K: KvStore> Host<'_, '_, K> {
  async fn invoke(&mut self, name: &[u8], args: &[LuaValue]) -> Result<LuaValue> {
    let sub = if is_container(name) {
      args.first().and_then(|v| match v {
        LuaValue::Str(s) => Some(s.as_ref()),
        _ => None,
      })
    } else {
      None
    };
    let resolved = resolve_cmd(Entry::Script, name, sub, args.len())?;
    let args = args
      .iter()
      .map(|v| match v {
        LuaValue::Str(s) => Ok(CmdArg::Borrowed(s.as_ref())),
        LuaValue::Number(n) if n.is_finite() => {
          if n.fract() == 0.0 && n.abs() < 1e15 && n.to_bits() != (-0.0_f64).to_bits() {
            Ok(CmdArg::Owned(
              Buffer::new().format(*n as i64).as_bytes().to_vec(),
            ))
          } else {
            Ok(CmdArg::Owned(n.to_string().into_bytes()))
          }
        }
        _ => Err(SYNTAX),
      })
      .collect::<Result<Vec<_>>>()?;
    let res = match resolved.desc.id {
      CmdId::Xread | CmdId::XreadGroup => {
        let sr_cmd = if resolved.desc.id == CmdId::Xread {
          StreamReadCmd::Xread
        } else {
          StreamReadCmd::XreadGroup
        };
        self
          .batch
          .stream_read_script(sr_cmd, self.access, &args, self.resp)
          .await
      }
      _ => {
        self
          .batch
          .run_cmd(self.access, resolved.desc, &args, self.call_guard.token())
          .await
      }
    };
    if !self.batch.fences.is_empty() {
      self.call_guard.mark_wrote();
    }
    let reply = res?;
    Ok(LuaValue::from_reply(&reply, self.resp))
  }

  fn fail(&mut self, err: Failure) -> lua::Error {
    if !matches!(err, Failure::Command(_)) {
      self.failed = true;
      return lua::Error::Base(BaseError::Internal("script storage failure"));
    }
    lua::Error::Raised(err.to_string().into_boxed_str())
  }
}

impl<K: KvStore> LuaHost for Host<'_, '_, K> {
  async fn call(&mut self, cmd: &[u8], args: &[LuaValue]) -> lua::Result<LuaValue> {
    self.invoke(cmd, args).await.map_err(|e| self.fail(e))
  }
  async fn pcall(&mut self, cmd: &[u8], args: &[LuaValue]) -> lua::Result<LuaValue> {
    match self.invoke(cmd, args).await {
      Ok(v) => Ok(v),
      Err(Failure::Command(msg)) => Ok(error_table(msg.as_bytes())),
      Err(e) => Err(self.fail(e)),
    }
  }
  fn log(&mut self, _level: i32, _msg: &[u8]) {}
  fn set_resp(&mut self, version: RespVersion) {
    self.resp = version;
  }
}

/// Host used while evaluating a library body, where commands are not allowed.
pub(crate) struct LibraryHost;

impl LuaHost for LibraryHost {
  async fn call(&mut self, _cmd: &[u8], _args: &[LuaValue]) -> lua::Result<LuaValue> {
    Err(lua::Error::Runtime(
      "commands are not allowed during library load",
    ))
  }

  async fn pcall(&mut self, _cmd: &[u8], _args: &[LuaValue]) -> lua::Result<LuaValue> {
    Ok(error_table(
      b"ERR commands are not allowed during library load",
    ))
  }

  fn log(&mut self, _level: i32, _msg: &[u8]) {}
}

type CachedScript = ([u8; 20], Rc<LuaProto>);

// Only immutable code may be reused. Permissions, VM globals and the transaction
// belong to the current invocation, even on a cache hit.
fn cached_script(
  scripts: &mut ScriptStore,
  src: &[u8],
  timeout: TimeoutBudget,
) -> Result<CachedScript> {
  let digest = ScriptStore::digest(src);
  let proto = match scripts.find_digest(&digest) {
    Ok(proto) => proto,
    Err(lua::Error::NoScript) => {
      let proto = compile_with_timeout(src, timeout)?;
      scripts.insert_digest_with_source(&digest, Rc::clone(&proto), src);
      proto
    }
    Err(err) => return Err(err.into()),
  };
  Ok((digest, proto))
}

fn array(args: &[CmdArg<'_>]) -> LuaValue {
  LuaValue::Table(Box::new(LuaTable::from_array(
    args.iter().map(|arg| LuaValue::bytes(arg.as_bytes())),
  )))
}

const NOT_BUSY: Failure = Failure::Command("NOTBUSY No scripts in execution right now.");
const UNKILLABLE: Failure = Failure::Command(
  "UNKILLABLE Sorry the script already executed write commands against the dataset. You can either wait the script termination or kill the server in a hard way using the SHUTDOWN NOSAVE command.",
);

fn script_help_line(name: &[u8]) -> Option<&'static [u8]> {
  match name {
    b"SCRIPT|EXISTS" => {
      Some(b"SCRIPT EXISTS <sha1> [<sha1> ...] -- Return existence flags for cached scripts.")
    }
    b"SCRIPT|FLUSH" => Some(b"SCRIPT FLUSH [ASYNC|SYNC] -- Flush the scripting cache."),
    b"SCRIPT|HELP" => Some(b"SCRIPT HELP -- Return this help."),
    b"SCRIPT|KILL" => Some(b"SCRIPT KILL -- Terminate a running read-only script."),
    b"SCRIPT|LOAD" => {
      Some(b"SCRIPT LOAD <script> -- Load a script into the cache without executing it.")
    }
    b"SCRIPT|SHOW" => Some(b"SCRIPT SHOW <sha1> -- Return the source of a cached script."),
    _ => None,
  }
}

fn function_help_line(name: &[u8]) -> Option<&'static [u8]> {
  match name {
    b"FUNCTION|DELETE" => {
      Some(b"FUNCTION DELETE <library-name> -- Delete a library and all its functions.")
    }
    b"FUNCTION|DUMP" => {
      Some(b"FUNCTION DUMP -- Return a serialized payload of all loaded libraries.")
    }
    b"FUNCTION|FLUSH" => Some(b"FUNCTION FLUSH [ASYNC|SYNC] -- Delete all libraries."),
    b"FUNCTION|HELP" => Some(b"FUNCTION HELP -- Return this help."),
    b"FUNCTION|KILL" => Some(b"FUNCTION KILL -- Terminate a running read-only function."),
    b"FUNCTION|LIST" => Some(
      b"FUNCTION LIST [LIBRARYNAME <pattern>] [WITHCODE] -- List loaded libraries and functions.",
    ),
    b"FUNCTION|LOAD" => Some(b"FUNCTION LOAD [REPLACE] <function-code> -- Load a library."),
    b"FUNCTION|RESTORE" => Some(
      b"FUNCTION RESTORE <serialized-value> [FLUSH|APPEND|REPLACE] -- Restore libraries from a payload.",
    ),
    b"FUNCTION|STATS" => {
      Some(b"FUNCTION STATS -- Return information about the running script and engines.")
    }
    _ => None,
  }
}

type HelpLineFn = fn(&[u8]) -> Option<&'static [u8]>;

fn help_reply(params: &[CmdArg<'_>], line_for: HelpLineFn) -> Result<Reply> {
  if !params.is_empty() {
    return Err(SYNTAX);
  }
  Ok(Reply::Array(
    commands()
      .filter_map(|desc| line_for(desc.name))
      .map(|line| Reply::Bulk(line.to_vec()))
      .collect(),
  ))
}

fn map_kill_outcome(outcome: KillOutcome) -> Result<Reply> {
  match outcome {
    KillOutcome::Killed => Ok(Reply::status(b"OK")),
    KillOutcome::NotBusy => Err(NOT_BUSY),
    KillOutcome::Unkillable => Err(UNKILLABLE),
  }
}

/// Requests cooperative cancellation of active read-only scripts on this resource.
pub(crate) fn kill_script(
  session: &mut Session,
  params: &[CmdArg<'_>],
  abort: &AbortToken,
) -> Result<Reply> {
  if !params.is_empty() {
    return Err(SYNTAX);
  }
  abort
    .check()
    .map_err(|_| lua::Error::Base(BaseError::Canceled))?;
  session.scripts.bind_resource(session.org, session.resource);
  map_kill_outcome(session.scripts.kill_active_script())
}

/// Lists implemented `FUNCTION` subcommands derived from the command table.
pub(crate) fn function_help(params: &[CmdArg<'_>]) -> Result<Reply> {
  help_reply(params, function_help_line)
}

/// Requests cooperative cancellation of active read-only functions on this resource.
pub(crate) fn function_kill(
  session: &mut Session,
  params: &[CmdArg<'_>],
  abort: &AbortToken,
) -> Result<Reply> {
  if !params.is_empty() {
    return Err(SYNTAX);
  }
  abort
    .check()
    .map_err(|_| lua::Error::Base(BaseError::Canceled))?;
  session.scripts.bind_resource(session.org, session.resource);
  map_kill_outcome(session.scripts.kill_active_function())
}

fn running_script_reply(info: Option<ActiveCallInfo>) -> Reply {
  let Some(info) = info else {
    return Reply::Null;
  };
  let cmd: &[u8] = match info.kind {
    ActiveCallKind::Script => b"EVALSHA",
    ActiveCallKind::Function => b"FCALL",
  };
  let duration_ms = i64::try_from(info.duration_ms()).unwrap_or(i64::MAX);
  Reply::Map(vec![
    (
      Reply::Bulk(b"name".to_vec()),
      Reply::Bulk(info.name.to_vec()),
    ),
    (
      Reply::Bulk(b"command".to_vec()),
      Reply::Array(vec![
        Reply::Bulk(cmd.to_vec()),
        Reply::Bulk(info.name.to_vec()),
      ]),
    ),
    (
      Reply::Bulk(b"duration_ms".to_vec()),
      Reply::Integer(duration_ms),
    ),
  ])
}

fn engine_stats_reply(scripts: &ScriptStore) -> Result<Reply> {
  let mut libraries_count = 0_usize;
  let mut functions_count = 0_usize;
  scripts.visit_function_libraries(
    |_| true,
    false,
    |_, func_li, _| {
      libraries_count = libraries_count.saturating_add(1);
      functions_count = functions_count.saturating_add(func_li.count());
    },
  );
  let libraries_count = i64::try_from(libraries_count).map_err(|_| Failure::Storage)?;
  let functions_count = i64::try_from(functions_count).map_err(|_| Failure::Storage)?;
  Ok(Reply::Map(vec![(
    Reply::Bulk(b"LUA".to_vec()),
    Reply::Map(vec![
      (
        Reply::Bulk(b"libraries_count".to_vec()),
        Reply::Integer(libraries_count),
      ),
      (
        Reply::Bulk(b"functions_count".to_vec()),
        Reply::Integer(functions_count),
      ),
    ]),
  )]))
}

/// Returns active call status and engine counts strictly for this resource (`FUNCTION STATS`).
pub(crate) async fn function_stats<K: KvStore>(
  session: &mut Session,
  store: &K,
  params: &[CmdArg<'_>],
  abort: &AbortToken,
  cpu: &mut u64,
) -> Result<Reply> {
  if !params.is_empty() {
    return Err(SYNTAX);
  }
  abort
    .check()
    .map_err(|_| lua::Error::Base(BaseError::Canceled))?;
  meter::cpu_time(sync_functions(store, session, abort), cpu).await?;
  let running = running_script_reply(session.scripts.active_call_info());
  let engines = engine_stats_reply(&session.scripts)?;
  Ok(Reply::Map(vec![
    (Reply::Bulk(b"running_script".to_vec()), running),
    (Reply::Bulk(b"engines".to_vec()), engines),
  ]))
}

pub(crate) async fn manage(
  session: &mut Session,
  id: CmdId,
  params: &[CmdArg<'_>],
  abort: &AbortToken,
  cpu: &mut u64,
) -> Result<Reply> {
  let (org, resource) = (session.org, session.resource);
  abort
    .check()
    .map_err(|_| lua::Error::Base(BaseError::Canceled))?;
  match id {
    CmdId::ScriptLoad => {
      let [src] = params else { return Err(SYNTAX) };
      session.scripts.bind_resource(org, resource);
      let timeout = TimeoutBudget::new(Some(Instant::now() + Duration::from_secs(5)), None, None);
      let (digest, _) = meter::cpu_time(
        async { cached_script(&mut session.scripts, src.as_bytes(), timeout) },
        cpu,
      )
      .await?;
      Ok(Reply::Bulk(ScriptStore::digest_hex(&digest).into_vec()))
    }
    CmdId::ScriptExists => {
      if params.is_empty() {
        return Err(SYNTAX);
      }
      session.scripts.bind_resource(org, resource);
      Ok(Reply::Array(
        params
          .iter()
          .map(|param| {
            let cached = ScriptStore::digest_from_hex(param.as_bytes())
              .is_some_and(|digest| session.scripts.contains_digest(&digest));
            Reply::Integer(i64::from(cached))
          })
          .collect(),
      ))
    }
    CmdId::ScriptFlush => {
      let sync = match params {
        [] => true,
        [mode] if mode.as_bytes().eq_ignore_ascii_case(b"SYNC") => true,
        [mode] if mode.as_bytes().eq_ignore_ascii_case(b"ASYNC") => false,
        _ => return Err(SYNTAX),
      };
      session.scripts.bind_resource(org, resource);
      if sync {
        session.scripts.flush_confirmed().await;
      } else {
        session.scripts.flush();
      }
      Ok(Reply::status(b"OK"))
    }
    CmdId::ScriptHelp => help_reply(params, script_help_line),
    CmdId::ScriptKill => kill_script(session, params, abort),
    CmdId::ScriptShow => {
      let [sha] = params else { return Err(SYNTAX) };
      session.scripts.bind_resource(org, resource);
      Ok(Reply::Bulk(
        session.scripts.find_source(sha.as_bytes())?.to_vec(),
      ))
    }
    _ => Err(Failure::Command("ERR unsupported command")),
  }
}

pub(crate) async fn run<K: KvStore>(
  session: &mut Session,
  batch: &mut Batch<'_, K>,
  id: CmdId,
  args: &[CmdArg<'_>],
  abort: &AbortToken,
) -> Result<Reply> {
  let (org, resource) = (session.org, session.resource);
  abort
    .check()
    .map_err(|_| lua::Error::Base(BaseError::Canceled))?;
  let timeout = TimeoutBudget::new(Some(Instant::now() + Duration::from_secs(5)), None, None);
  let [target, count, tail @ ..] = args else {
    return Err(SYNTAX);
  };
  let cnt = number::<usize>(count.as_bytes())?;
  let (keys, argv) = tail.split_at_checked(cnt).ok_or(SYNTAX)?;
  for k in keys {
    if !k.as_bytes().starts_with(&session.access.prefix) {
      return Err(Failure::Command("NOPERM key access denied"));
    }
  }
  session.scripts.bind_resource(org, resource);
  let is_fcall = matches!(id, CmdId::Fcall | CmdId::FcallRo);
  if is_fcall {
    sync_functions(batch.store, session, abort).await?;
  }
  let read_only = matches!(id, CmdId::EvalRo | CmdId::EvalShaRo | CmdId::FcallRo);
  let restricted;
  let access = if read_only && session.access.write {
    restricted = Access {
      write: false,
      ..session.access.clone()
    };
    &restricted
  } else {
    &session.access
  };
  let src = target.as_bytes();
  let (proto, call_name) = if is_fcall {
    (None, src.to_vec())
  } else if matches!(id, CmdId::EvalSha | CmdId::EvalShaRo) {
    (Some(session.scripts.find(src)?), src.to_vec())
  } else {
    let (digest, proto) = cached_script(&mut session.scripts, src, timeout)?;
    (Some(proto), ScriptStore::digest_hex(&digest).into_vec())
  };
  let kind = if is_fcall {
    ActiveCallKind::Function
  } else {
    ActiveCallKind::Script
  };
  let guard = session.scripts.begin_call(kind, &call_name, abort);
  let mut vm = with_shared_lua_env(|shared| {
    LuaVm::with_shared_env(
      shared,
      Host {
        batch,
        access,
        call_guard: &guard,
        failed: false,
        resp: RespVersion::Resp2,
      },
    )
  });
  vm.set_timeout(timeout);
  let result = if let Some(proto) = proto {
    vm.set_global("KEYS", array(keys));
    vm.set_global("ARGV", array(argv));
    vm.execute(&proto, guard.token())
      .await
      .map_err(Failure::from)
  } else {
    let key_li: Vec<_> = keys.iter().map(|k| k.as_bytes().to_vec()).collect();
    let arg_li: Vec<_> = argv.iter().map(|a| a.as_bytes().to_vec()).collect();
    session
      .scripts
      .fcall(
        &mut vm,
        src,
        FcallArgs {
          key_li: &key_li,
          arg_li: &arg_li,
          read_only,
        },
        guard.token(),
      )
      .await
      .map_err(function_failure)
  };
  let failed = vm.host_mut().failed;
  drop(vm);
  drop(guard);
  if failed {
    return Err(Failure::Storage);
  }
  Ok(result?.to_reply(session.version))
}

pub(crate) fn function_failure(err: lua::Error) -> Failure {
  match err {
    lua::Error::Runtime("library already exists") => Failure::Command("ERR Library already exists"),
    lua::Error::Runtime("library not found") => Failure::Command("ERR Library not found"),
    lua::Error::Runtime("function already exists") => {
      Failure::Command("ERR Function already exists")
    }
    lua::Error::Runtime("function not found") => Failure::Command("ERR Function not found"),
    lua::Error::Runtime("Can not execute a script with write flag using *_ro command") => {
      Failure::Command("ERR Can not execute a script with write flag using *_ro command")
    }
    other => Failure::Script(other),
  }
}

pub(crate) fn require_script_write(access: &Access) -> Result<()> {
  if !access.write || !access.prefix.is_empty() {
    return Err(Failure::Command("NOPERM write access denied"));
  }
  if access.replica {
    return Err(Failure::Command(
      "READONLY You can't write against a read only replica.",
    ));
  }
  Ok(())
}

fn function_info_reply(name: &[u8], flag_li: &[Vec<u8>]) -> Reply {
  Reply::Map(vec![
    (Reply::Bulk(b"name".to_vec()), Reply::Bulk(name.to_vec())),
    (Reply::Bulk(b"description".to_vec()), Reply::NullBulk),
    (
      Reply::Bulk(b"flags".to_vec()),
      Reply::Array(
        flag_li
          .iter()
          .map(|flag| Reply::status(flag.clone()))
          .collect(),
      ),
    ),
  ])
}

fn function_list(session: &mut Session, params: &[CmdArg<'_>]) -> Result<Reply> {
  let mut filter = None;
  let mut with_code = false;
  let mut param_li = params.iter();
  while let Some(param) = param_li.next() {
    let raw = param.as_bytes();
    if raw.eq_ignore_ascii_case(b"LIBRARYNAME") {
      filter = Some(param_li.next().ok_or(SYNTAX)?.as_bytes());
    } else if raw.eq_ignore_ascii_case(b"WITHCODE") {
      with_code = true;
    } else {
      return Err(SYNTAX);
    }
  }
  let mut out = Vec::new();
  session.scripts.visit_function_libraries(
    |name| filter.is_none_or(|pattern| glob_match(pattern, name)),
    with_code,
    |name, func_li, source| {
      let mut fields = vec![
        (
          Reply::Bulk(b"library_name".to_vec()),
          Reply::Bulk(name.to_vec()),
        ),
        (
          Reply::Bulk(b"engine".to_vec()),
          Reply::Bulk(b"LUA".to_vec()),
        ),
        (
          Reply::Bulk(b"functions".to_vec()),
          Reply::Array(
            func_li
              .map(|(func_name, flag_li)| function_info_reply(func_name, flag_li))
              .collect(),
          ),
        ),
      ];
      if let Some(code) = source {
        fields.push((
          Reply::Bulk(b"library_code".to_vec()),
          Reply::Bulk(code.to_vec()),
        ));
      }
      out.push(Reply::Map(fields));
    },
  );
  Ok(Reply::Array(out))
}

/// Manages `FUNCTION` subcommands over the current tenant resource.
pub(crate) async fn manage_function<K: KvStore>(
  session: &mut Session,
  store: &K,
  id: CmdId,
  params: &[CmdArg<'_>],
  abort: &AbortToken,
  cpu: &mut u64,
) -> Result<Reply> {
  abort
    .check()
    .map_err(|_| lua::Error::Base(BaseError::Canceled))?;
  match id {
    CmdId::FunctionLoad => {
      let (replace, src) = match params {
        [src] => (false, src.as_bytes()),
        [opt, src] if opt.as_bytes().eq_ignore_ascii_case(b"REPLACE") => (true, src.as_bytes()),
        _ => return Err(SYNTAX),
      };
      let timeout = TimeoutBudget::new(Some(Instant::now() + Duration::from_secs(5)), None, None);
      let name = meter::cpu_time(
        async {
          let lib = compile_library_source(src, abort, timeout).await?;
          let name = lib.name().to_vec();
          let mode = if replace {
            RestoreMode::Replace
          } else {
            RestoreMode::Append
          };
          persist_function_mutation(
            session,
            store,
            abort,
            FunctionMutation::Load {
              lib_li: vec![PreparedLibrary {
                lib,
                name: name.clone(),
                src: src.to_vec(),
              }],
              mode,
            },
          )
          .await?;
          Ok::<Vec<u8>, Failure>(name)
        },
        cpu,
      )
      .await?;
      Ok(Reply::Bulk(name))
    }
    CmdId::FunctionDelete => {
      let [name] = params else { return Err(SYNTAX) };
      let name = name.as_bytes().to_vec();
      meter::cpu_time(
        persist_function_mutation(session, store, abort, FunctionMutation::Delete { name }),
        cpu,
      )
      .await?;
      Ok(Reply::status(b"OK"))
    }
    CmdId::FunctionFlush => {
      let mode_ok = match params {
        [] => true,
        [mode] => {
          mode.as_bytes().eq_ignore_ascii_case(b"ASYNC")
            || mode.as_bytes().eq_ignore_ascii_case(b"SYNC")
        }
        _ => false,
      };
      if !mode_ok {
        return Err(SYNTAX);
      }
      meter::cpu_time(
        persist_function_mutation(session, store, abort, FunctionMutation::Flush),
        cpu,
      )
      .await?;
      Ok(Reply::status(b"OK"))
    }
    CmdId::FunctionDump => function_dump(session, store, params, abort, cpu).await,
    CmdId::FunctionHelp => function_help(params),
    CmdId::FunctionKill => function_kill(session, params, abort),
    CmdId::FunctionList => {
      meter::cpu_time(sync_functions(store, session, abort), cpu).await?;
      function_list(session, params)
    }
    CmdId::FunctionRestore => function_restore(session, store, params, abort, cpu).await,
    CmdId::FunctionStats => function_stats(session, store, params, abort, cpu).await,
    _ => Err(Failure::Command("ERR unsupported command")),
  }
}
