//! Scale and protocol verification for `LA5_49`: library filtering before
//! materializing function entries or copying source code.

use core::future::{Future, ready};
use std::error::Error;

use anydb_base::{DatabaseId, OrgId, UserId};
use anydb_mock_kv::MemKvStore;
use anydb_spi_kv::KvStore;
use anydb_usage::channel_pair;
use anydb_valkey_engine::{Access, Meter, Session};
use anydb_valkey_lua::{
  Error as LuaError, FunctionRegistry, LuaHost, LuaValue, LuaVm, Result as LuaResult, ScriptStore,
};
use anydb_valkey_proto::RespVersion;
use hio::MockRuntime;
use hio_buf::LocalBufMut;
use hio_sync::AbortSource;

type TestResult = Result<(), Box<dyn Error>>;

fn session_with_version(version: RespVersion, scripts: ScriptStore) -> Session {
  Session {
    org: OrgId::new(49),
    resource: DatabaseId::new(4901),
    user: UserId::new(1),
    generation: 4901,
    db: 0,
    access: Access {
      prefix: b"p:".to_vec(),
      read: true,
      write: true,
      script: true,
      replica: false,
    },
    scripts,
    version,
  }
}

fn resp_cmd(part_li: &[&str]) -> String {
  let mut out = format!("*{}\r\n", part_li.len());
  for part in part_li {
    out.push_str(&format!("${}\r\n{part}\r\n", part.len()));
  }
  out
}

fn bulk(raw: &str) -> String {
  format!("${}\r\n{raw}\r\n", raw.len())
}

fn lib_src(idx: usize) -> (String, String, Vec<&'static str>) {
  let name = format!("lib_{idx:05}");
  if idx == 0 {
    let src = format!(
      "#!lua name={name}\n\
       redis.register_function('f_{idx:05}_a', function() return 'a' end)\n\
       redis.register_function{{function_name='f_{idx:05}_b', callback=function() return 'b' end, flags={{'no-writes'}}}}\n"
    );
    (name, src, vec!["no-writes"])
  } else {
    let src = format!(
      "#!lua name={name}\n\
       redis.register_function('f_{idx:05}', function() return 1 end)\n"
    );
    (name, src, Vec::new())
  }
}

struct NullHost;

impl LuaHost for NullHost {
  fn call(
    &mut self,
    _cmd: &[u8],
    _arg_li: &[LuaValue],
  ) -> impl Future<Output = LuaResult<LuaValue>> {
    ready(Err(LuaError::Runtime("redis.call is not available")))
  }

  fn pcall(
    &mut self,
    _cmd: &[u8],
    _arg_li: &[LuaValue],
  ) -> impl Future<Output = LuaResult<LuaValue>> {
    ready(Err(LuaError::Runtime("redis.pcall is not available")))
  }

  fn log(&mut self, _level: i32, _msg: &[u8]) {}
}

async fn load_libraries(count: usize) -> Result<(ScriptStore, usize, usize), Box<dyn Error>> {
  let mut vm = LuaVm::with_host(NullHost);
  let mut registry = FunctionRegistry::new();
  let abort = AbortSource::new();
  let mut total_funcs = 0usize;
  let mut total_src_bytes = 0usize;
  for idx in 0..count {
    let (_name, src, _flags) = lib_src(idx);
    total_funcs += if idx == 0 { 2 } else { 1 };
    total_src_bytes += src.len();
    let compiled = vm.compile_function(src.as_bytes(), &abort.token()).await?;
    registry.install_compiled(compiled, false)?;
  }
  let mut store = ScriptStore::new();
  store.bind_resource(OrgId::new(49), DatabaseId::new(4901));
  let reload_seq = store.function_reload_seq();
  store.set_function_registry(registry, 1, reload_seq);
  Ok((store, total_funcs, total_src_bytes))
}

async fn run<K: KvStore>(
  store: &K,
  session: &mut Session,
  raw: &str,
) -> Result<String, Box<dyn Error>> {
  let (tx, _rx) = channel_pair(1);
  let meter = Meter::new(tx.sink());
  let mut out = LocalBufMut::new();
  let abort = AbortSource::new();
  let used = session
    .pipeline(store, &meter, raw.as_bytes(), &mut out, &abort.token())
    .await?;
  if used != raw.len() {
    return Err("pipeline did not consume full command".into());
  }
  Ok(str::from_utf8(out.as_slice())?.to_owned())
}

fn check_visit_stats(
  scripts: &ScriptStore,
  count: usize,
  total_funcs: usize,
  total_src_bytes: usize,
) {
  // Missing library: zero function visits and zero source bytes even with `with_code = true`.
  let mut lib_hits = 0usize;
  let mut func_visits = 0usize;
  let mut code_bytes = 0usize;
  scripts.visit_function_libraries(
    |name| name == b"missing_lib",
    true,
    |_name, func_li, source| {
      lib_hits += 1;
      for _ in func_li {
        func_visits += 1;
      }
      if let Some(raw) = source {
        code_bytes += raw.len();
      }
    },
  );
  assert_eq!((lib_hits, func_visits, code_bytes), (0, 0, 0));

  // Single library hit without code: visits only that library's 2 functions and copies 0 bytes.
  let (target_name, target_src, _flags) = lib_src(0);
  let mut single_no_code = (0usize, 0usize, 0usize);
  let mut seen_flags = Vec::new();
  scripts.visit_function_libraries(
    |name| name == target_name.as_bytes(),
    false,
    |_name, func_li, source| {
      single_no_code.0 += 1;
      for (_fn_name, flags) in func_li {
        single_no_code.1 += 1;
        seen_flags.push(flags.to_vec());
      }
      if let Some(raw) = source {
        single_no_code.2 += raw.len();
      }
    },
  );
  assert_eq!(single_no_code, (1, 2, 0));
  assert_eq!(seen_flags, vec![Vec::new(), vec![b"no-writes".to_vec()]]);

  // Full listing without code: every function visited strictly once and zero source bytes copied.
  let mut all_no_code = (0usize, 0usize, 0usize);
  scripts.visit_function_libraries(
    |_| true,
    false,
    |_name, func_li, source| {
      all_no_code.0 += 1;
      for _ in func_li {
        all_no_code.1 += 1;
      }
      if let Some(raw) = source {
        all_no_code.2 += raw.len();
      }
    },
  );
  assert_eq!(all_no_code, (count, total_funcs, 0));

  // Single hit with code returns the exact source bytes.
  let mut single_code = 0usize;
  scripts.visit_function_libraries(
    |name| name == target_name.as_bytes(),
    true,
    |_name, _func_li, source| {
      if let Some(raw) = source {
        assert_eq!(raw, target_src.as_bytes());
        single_code += raw.len();
      }
    },
  );
  assert_eq!(single_code, target_src.len());

  // Full listing with code visits every function once and exposes every source byte.
  let mut all_with_code = (0usize, 0usize, 0usize);
  scripts.visit_function_libraries(
    |_| true,
    true,
    |_name, func_li, source| {
      all_with_code.0 += 1;
      for _ in func_li {
        all_with_code.1 += 1;
      }
      if let Some(raw) = source {
        all_with_code.2 += raw.len();
      }
    },
  );
  assert_eq!(all_with_code, (count, total_funcs, total_src_bytes));
}

fn expected_single_reply(version: RespVersion, with_code: bool) -> String {
  let (name, src, _flags) = lib_src(0);
  let (map_lib, map_fn, null_desc) = match version {
    RespVersion::Resp2 => (
      if with_code { "*8\r\n" } else { "*6\r\n" },
      "*6\r\n",
      "$-1\r\n",
    ),
    RespVersion::Resp3 => (
      if with_code { "%4\r\n" } else { "%3\r\n" },
      "%3\r\n",
      // Matches current `script.rs:606` (`Reply::NullBulk` encodes as `$-1\r\n`).
      "$-1\r\n",
    ),
  };
  let fn_a = format!(
    "{map_fn}{}{}{}{}{}*0\r\n",
    bulk("name"),
    bulk("f_00000_a"),
    bulk("description"),
    null_desc,
    bulk("flags"),
  );
  let fn_b = format!(
    "{map_fn}{}{}{}{}{}*1\r\n+no-writes\r\n",
    bulk("name"),
    bulk("f_00000_b"),
    bulk("description"),
    null_desc,
    bulk("flags"),
  );
  let mut out = format!(
    "*1\r\n{map_lib}{}{}{}{}{}*2\r\n{fn_a}{fn_b}",
    bulk("library_name"),
    bulk(&name),
    bulk("engine"),
    bulk("LUA"),
    bulk("functions"),
  );
  if with_code {
    out.push_str(&format!("{}{}", bulk("library_code"), bulk(&src)));
  }
  out
}

async fn check_protocol_queries(
  store: &MemKvStore,
  scripts: ScriptStore,
  count: usize,
  version: RespVersion,
) -> TestResult {
  let mut sess = session_with_version(version, scripts);
  let tag = format!("{count}-{version:?}");

  let absent = run(
    store,
    &mut sess,
    &resp_cmd(&["FUNCTION", "LIST", "LIBRARYNAME", "missing_lib"]),
  )
  .await?;
  assert_eq!(absent, "*0\r\n", "{tag}");

  let (target_name, target_src, _flags) = lib_src(0);
  let single_no_code = run(
    store,
    &mut sess,
    &resp_cmd(&["FUNCTION", "LIST", "LIBRARYNAME", &target_name]),
  )
  .await?;
  assert_eq!(
    single_no_code,
    expected_single_reply(version, false),
    "{tag}"
  );

  let single_with_code = run(
    store,
    &mut sess,
    &resp_cmd(&["FUNCTION", "LIST", "LIBRARYNAME", &target_name, "WITHCODE"]),
  )
  .await?;
  assert_eq!(
    single_with_code,
    expected_single_reply(version, true),
    "{tag}"
  );

  let all_no_code = run(store, &mut sess, &resp_cmd(&["FUNCTION", "LIST"])).await?;
  let header = format!("*{count}\r\n");
  assert!(all_no_code.starts_with(&header), "{tag}");
  assert!(!all_no_code.contains("library_code"), "{tag}");
  assert_eq!(all_no_code.matches("library_name").count(), count, "{tag}");

  let all_with_code = run(
    store,
    &mut sess,
    &resp_cmd(&["FUNCTION", "LIST", "WITHCODE"]),
  )
  .await?;
  assert!(all_with_code.starts_with(&header), "{tag}");
  assert_eq!(
    all_with_code.matches("library_code").count(),
    count,
    "{tag}"
  );
  assert!(
    all_with_code.contains(&format!("{}{}", bulk("library_code"), bulk(&target_src))),
    "{tag}"
  );
  Ok(())
}

#[test]
fn la5_49_scale_1k_and_10k_resp2_and_resp3() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let kv = MemKvStore::new();
    for count in [1_000usize, 10_000usize] {
      let (scripts, total_funcs, total_src_bytes) = load_libraries(count).await?;
      check_visit_stats(&scripts, count, total_funcs, total_src_bytes);
      check_protocol_queries(&kv, scripts.clone(), count, RespVersion::Resp2).await?;
      check_protocol_queries(&kv, scripts, count, RespVersion::Resp3).await?;
    }
    TestResult::Ok(())
  })
}
