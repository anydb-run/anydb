//! Function library management, FCALL/FCALL_RO permissions and recovery.

use std::{error::Error, thread};

use anydb_base::{DatabaseId, OrgId, RawUsageDelta, UserId};
use anydb_mock_kv::MemKvStore;
use anydb_spi_kv::KvStore;
use anydb_spi_type::EngineId;
use anydb_usage::channel_pair;
use anydb_valkey_engine::{Access, METERING_ENABLED, Meter, Session};
use anydb_valkey_lua::ScriptStore;
use hio::MockRuntime;
use hio_buf::LocalBufMut;
use hio_sync::AbortSource;

#[path = "support/shared_kv.rs"]
mod shared_kv;
use shared_kv::SharedMemKv;

type TestResult = Result<(), Box<dyn Error>>;

fn session(org: u64, resource: u64, user: u64) -> Session {
  Session {
    org: OrgId::new(org),
    resource: DatabaseId::new(resource),
    user: UserId::new(user),
    generation: resource,
    db: 0,
    access: Access {
      prefix: Vec::new(),
      read: true,
      write: true,
      script: true,
      replica: false,
    },
    scripts: ScriptStore::new(),
    version: Default::default(),
  }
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
    return Err("pipeline did not consume the full request".into());
  }
  Ok(str::from_utf8(out.as_slice())?.to_owned())
}

fn library(name: &str, body: &str) -> String {
  format!("#!lua name={name}\\n{body}")
}

fn load(code: &str) -> String {
  format!("FUNCTION LOAD \"{code}\"\r\n")
}

fn replace(code: &str) -> String {
  format!("FUNCTION LOAD REPLACE \"{code}\"\r\n")
}

#[test]
fn function_loads_lists_and_calls() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let mut s = session(71, 7101, 1);
    let code = library(
      "greet",
      "redis.register_function('hello', function(keys, args) \
       return 'hi:' .. args[1] end)",
    );
    let raw = format!(
      "{}FCALL hello 0 bob\r\n\
       FUNCTION LIST\r\n\
       {}FCALL missing 0\r\n",
      load(&code),
      load(&code),
    );
    let reply = run(&store, &mut s, &raw).await?;
    assert!(
      reply.starts_with("$5\r\ngreet\r\n$6\r\nhi:bob\r\n"),
      "{reply}"
    );
    assert!(
      reply.contains("library_name") && reply.contains("hello"),
      "{reply}"
    );
    assert!(reply.contains("-ERR Library already exists\r\n"), "{reply}");
    assert!(reply.ends_with("-ERR Function not found\r\n"), "{reply}");
    let mut prefix_limited = session(71, 7101, 2);
    prefix_limited.access.prefix = b"p:".to_vec();
    let denied = run(&store, &mut prefix_limited, "FCALL hello 1 q:key\r\n").await?;
    assert!(denied.contains("NOPERM key access denied"), "{denied}");
    TestResult::Ok(())
  })
}

#[test]
fn replace_delete_and_shared_connections_are_atomic() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let mut owner = session(72, 7201, 1);
    let mut peer = session(72, 7201, 2);
    let v1 = library(
      "swap",
      "redis.register_function('value', function() return 'v1' end)",
    );
    let v2 = library(
      "swap",
      "redis.register_function('value', function() return 'v2' end)",
    );
    let bad = library(
      "swap",
      "redis.register_function('one', function() return 1 end)\
       redis.register_function('one', function() return 2 end)",
    );
    assert_eq!(run(&store, &mut owner, &load(&v1)).await?, "$4\r\nswap\r\n");
    assert_eq!(
      run(&store, &mut peer, "FCALL value 0\r\n").await?,
      "$2\r\nv1\r\n"
    );
    assert_eq!(
      run(&store, &mut owner, &replace(&bad)).await?,
      "-ERR Function already exists\r\n"
    );
    assert_eq!(
      run(&store, &mut peer, "FCALL value 0\r\n").await?,
      "$2\r\nv1\r\n"
    );
    assert_eq!(
      run(&store, &mut owner, &replace(&v2)).await?,
      "$4\r\nswap\r\n"
    );
    assert_eq!(
      run(&store, &mut peer, "FCALL value 0\r\nFCALL one 0\r\n").await?,
      "$2\r\nv2\r\n-ERR Function not found\r\n"
    );
    let raw = "FUNCTION DELETE swap\r\n\
      FUNCTION DELETE swap\r\n\
      FCALL value 0\r\n";
    assert_eq!(
      run(&store, &mut peer, raw).await?,
      "+OK\r\n-ERR Library not found\r\n-ERR Function not found\r\n"
    );
    TestResult::Ok(())
  })
}

#[test]
fn same_named_functions_stay_isolated_across_tenants() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let mut other_org = session(74, 7301, 1);
    let mut other_resource = session(73, 7302, 1);
    let mut owner = session(73, 7301, 1);
    let cases = [
      (
        "redis.register_function('echo', function() return 'a' end)",
        "$6\r\nshared\r\n$1\r\na\r\n",
      ),
      (
        "redis.register_function('echo', function() return 'b' end)",
        "$6\r\nshared\r\n$1\r\nb\r\n",
      ),
      (
        "redis.register_function('echo', function() return 'c' end)",
        "$6\r\nshared\r\n$1\r\nc\r\n",
      ),
    ];
    for (index, (body, expected)) in cases.into_iter().enumerate() {
      let target = match index {
        0 => &mut owner,
        1 => &mut other_resource,
        _ => &mut other_org,
      };
      let code = library("shared", body);
      let raw = format!("{}FCALL echo 0\r\n", load(&code));
      assert_eq!(run(&store, target, &raw).await?, expected);
    }
    assert_eq!(
      run(&store, &mut owner, "FCALL echo 0\r\n").await?,
      "$1\r\na\r\n"
    );
    TestResult::Ok(())
  })
}

#[test]
fn fcall_ro_rejects_writes_including_no_writes_functions() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let mut s = session(75, 7501, 1);
    let body = "redis.register_function('read', function(keys, args) \
      return redis.call('GET', keys[1]) end)\
      redis.register_function{function_name='ro_read', callback=function(keys, args) \
      return redis.call('GET', keys[1]) end, flags={'no-writes'}}\
      redis.register_function{function_name='pure', callback=function(keys, args) \
      return 'pure' end, flags={'no-writes'}}\
      redis.register_function{function_name='sneaky', callback=function(keys, args) \
      redis.call('SET', keys[1], args[1]); return 'wrote' end, flags={'no-writes'}}";
    let code = library("roles", body);
    let raw = format!(
      "SET p:ro old\r\n\
       {}FCALL read 1 p:ro\r\n\
       FCALL_RO read 1 p:ro\r\n\
       FCALL_RO ro_read 1 p:ro\r\n\
       FCALL_RO pure 0\r\n\
       FCALL_RO sneaky 1 p:ro new\r\n\
       GET p:ro\r\n",
      load(&code),
    );
    assert_eq!(
      run(&store, &mut s, &raw).await?,
      "+OK\r\n$5\r\nroles\r\n$3\r\nold\r\n\
       -ERR Can not execute a script with write flag using *_ro command\r\n\
       $3\r\nold\r\n$4\r\npure\r\n\
       -ERR lua error: NOPERM access denied\r\n$3\r\nold\r\n"
    );
    TestResult::Ok(())
  })
}

#[test]
fn replica_and_unprivileged_sessions_cannot_mutate_functions() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let mut owner = session(76, 7601, 1);
    let mut replica = session(76, 7601, 2);
    replica.access.replica = true;
    let writer = library(
      "mut",
      "redis.register_function('write', function(keys, args) \
       redis.call('SET', keys[1], args[1]); return 'done' end)\
       redis.register_function{function_name='pure', callback=function() \
       return 'ok' end, flags={'no-writes'}}",
    );
    assert_eq!(
      run(&store, &mut owner, &load(&writer)).await?,
      "$3\r\nmut\r\n"
    );
    let replica_raw = format!(
      "{}\
       FUNCTION DELETE mut\r\n\
       FUNCTION FLUSH\r\n\
       FCALL_RO pure 0\r\n\
       FCALL write 1 p:rep new\r\n",
      load(&writer),
    );
    let mutations = store.mutation_cnt();
    let reply = run(&store, &mut replica, &replica_raw).await?;
    assert_eq!(reply.matches("READONLY").count(), 4, "{reply}");
    assert!(reply.contains("$2\r\nok\r\n"), "{reply}");
    assert_eq!(store.mutation_cnt(), mutations);
    let list = run(&store, &mut owner, "FUNCTION LIST\r\n").await?;
    assert!(list.contains("library_name"), "{list}");
    assert!(list.contains("mut"), "{list}");
    assert_eq!(
      run(&store, &mut owner, "FCALL write 1 p:rep new\r\n").await?,
      "$4\r\ndone\r\n"
    );
    let mut no_script = session(76, 7601, 3);
    no_script.access.script = false;
    let denied = format!("{}FCALL write 0\r\n", load(&writer));
    let reply = run(&store, &mut no_script, &denied).await?;
    assert_eq!(reply.matches("NOPERM script access denied").count(), 2);
    let mut no_write = session(76, 7601, 4);
    no_write.access.write = false;
    let denied = format!(
      "{}{}FUNCTION DELETE mut\r\n",
      load(&library(
        "extra",
        "redis.register_function('x', function() return 1 end)"
      )),
      load(&writer),
    );
    let reply = run(&store, &mut no_write, &denied).await?;
    assert_eq!(reply.matches("NOPERM write access denied").count(), 3);
    assert_eq!(
      run(&store, &mut owner, "FCALL write 1 p:rep again\r\n").await?,
      "$4\r\ndone\r\n"
    );
    TestResult::Ok(())
  })
}

#[test]
fn function_subcalls_do_not_double_count_usage() -> TestResult {
  if !METERING_ENABLED {
    return TestResult::Ok(());
  }
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let mut s = session(77, 7701, 1);
    let code = library(
      "meter",
      "redis.register_function('metered', function(keys, args) \
       redis.call('SET', keys[1], args[1]); \
       redis.call('GET', keys[2]); \
       return redis.call('GET', keys[1]) end)",
    );
    assert_eq!(run(&store, &mut s, &load(&code)).await?, "$5\r\nmeter\r\n");
    let (tx, rx) = channel_pair(8);
    let meter = Meter::new(tx.sink());
    let mut collector = rx.into_collector_with_id(1, 2, EngineId::VALKEY);
    let abort = AbortSource::new();
    let mut out = LocalBufMut::new();
    let raw = b"FCALL metered 2 p:a p:b hello\r\n";
    assert_eq!(
      s.pipeline(&store, &meter, raw, &mut out, &abort.token())
        .await?,
      raw.len()
    );
    assert_eq!(out.as_slice(), b"$5\r\nhello\r\n");
    meter.flush();
    collector.drain();
    let rows = collector
      .batch()
      .try_snapshot_dirty_li()
      .expect("snapshot_dirty_li");
    assert_eq!(rows.len(), 1);
    let delta: RawUsageDelta = rows[0].1;
    assert_eq!(delta.read_byte, raw.len() as u64);
    assert_eq!(delta.write_byte, out.len() as u64);
    assert!(delta.lua_cpu_ns > 0);
    TestResult::Ok(())
  })
}

#[test]
fn restart_restores_persisted_libraries() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = SharedMemKv::new();
    let code = library(
      "restart",
      "redis.register_function('hello', function() return 'ready' end)",
    );
    let mut first = session(78, 7801, 1);
    assert_eq!(
      run(&store, &mut first, &load(&code)).await?,
      "$7\r\nrestart\r\n"
    );
    assert_eq!(
      run(&store, &mut first, "FCALL hello 0\r\n").await?,
      "$5\r\nready\r\n"
    );
    drop(first);
    let worker_store = store.clone();
    let handle = thread::Builder::new()
      .name("function-lib-restart".to_owned())
      .spawn(move || -> Result<(), String> {
        let runtime = MockRuntime::new().map_err(|err| err.to_string())?;
        runtime.block_on(async {
          let mut restarted = session(78, 7801, 2);
          let raw = "FCALL hello 0\r\nFUNCTION LIST WITHCODE\r\n";
          let reply = run(&worker_store, &mut restarted, raw)
            .await
            .map_err(|err| err.to_string())?;
          if !reply.starts_with("$5\r\nready\r\n") {
            return Err(format!("restarted core lost library: {reply}"));
          }
          if !reply.contains("library_name")
            || !reply.contains("restart")
            || !reply.contains("return 'ready'")
          {
            return Err(format!("restarted core lost library code: {reply}"));
          }
          Result::<(), String>::Ok(())
        })
      })
      .map_err(|err| err.to_string())?;
    handle
      .join()
      .map_err(|_| "restart worker panicked".to_owned())??;
    TestResult::Ok(())
  })
}

#[test]
fn function_flush_clears_libraries_and_calls() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let mut s = session(82, 8201, 1);
    let code = library(
      "keep",
      "redis.register_function('ping', function() return 'pong' end)",
    );
    let raw = format!(
      "{}FCALL ping 0\r\nFUNCTION FLUSH\r\nFUNCTION LIST\r\nFCALL ping 0\r\n",
      load(&code),
    );
    assert_eq!(
      run(&store, &mut s, &raw).await?,
      "$4\r\nkeep\r\n$4\r\npong\r\n+OK\r\n*0\r\n-ERR Function not found\r\n"
    );
    TestResult::Ok(())
  })
}

#[test]
fn function_calls_ignore_ascii_case_and_list_preserves_spelling() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let mut s = session(89, 8901, 1);
    let code = library(
      "Mixed",
      "redis.register_function('Hello', function(keys, args) return 'hi:' .. args[1] end)\
       redis.register_function{function_name='ReadOnly', callback=function() \
       return 'ro' end, flags={'no-writes'}}\
       redis.register_function('Writer', function() return 'rw' end)",
    );
    let raw = format!(
      "{}FCALL HELLO 0 bob\r\n\
       FCALL heLLo 0 ann\r\n\
       FCALL_RO READONLY 0\r\n\
       FCALL_RO writer 0\r\n\
       FCALL missing 0\r\n\
       FUNCTION LIST\r\n",
      load(&code),
    );
    let reply = run(&store, &mut s, &raw).await?;
    assert!(reply.starts_with("$5\r\nMixed\r\n"), "{reply}");
    assert!(reply.contains("$6\r\nhi:bob\r\n"), "{reply}");
    assert!(reply.contains("$6\r\nhi:ann\r\n"), "{reply}");
    assert!(reply.contains("$2\r\nro\r\n"), "{reply}");
    assert!(
      reply.contains("-ERR Can not execute a script with write flag using *_ro command\r\n"),
      "{reply}"
    );
    assert!(reply.contains("-ERR Function not found\r\n"), "{reply}");
    for name in ["$5\r\nHello\r\n", "$8\r\nReadOnly\r\n", "$6\r\nWriter\r\n"] {
      assert!(reply.contains(name), "{reply}");
    }
    TestResult::Ok(())
  })
}

#[test]
fn new_session_lists_library_on_first_command() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let mut owner = session(83, 8301, 1);
    let mut fresh = session(83, 8301, 2);
    let code = library(
      "shared",
      "redis.register_function('hello', function() return 'ready' end)",
    );
    assert_eq!(
      run(&store, &mut owner, &load(&code)).await?,
      "$6\r\nshared\r\n"
    );
    let list = run(&store, &mut fresh, "FUNCTION LIST\r\n").await?;
    assert!(list.contains("library_name"), "{list}");
    assert!(list.contains("shared"), "{list}");
    assert!(list.contains("hello"), "{list}");
    assert_eq!(
      run(&store, &mut fresh, "FCALL hello 0\r\n").await?,
      "$5\r\nready\r\n"
    );
    TestResult::Ok(())
  })
}

#[test]
fn function_flush_keeps_colliding_and_other_org_resources() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let mut target = session(1, 1, 1);
    let mut colliding = session(209, 209, 1);
    let mut other_org = session(210, 209, 1);
    let a = library(
      "shared",
      "redis.register_function('echo', function() return 'a' end)",
    );
    let b = library(
      "shared",
      "redis.register_function('echo', function() return 'b' end)",
    );
    let c = library(
      "shared",
      "redis.register_function('echo', function() return 'c' end)",
    );
    assert_eq!(
      run(&store, &mut target, &load(&a)).await?,
      "$6\r\nshared\r\n"
    );
    assert_eq!(
      run(&store, &mut colliding, &load(&b)).await?,
      "$6\r\nshared\r\n"
    );
    assert_eq!(
      run(&store, &mut other_org, &load(&c)).await?,
      "$6\r\nshared\r\n"
    );
    assert_eq!(
      run(&store, &mut target, "FCALL echo 0\r\n").await?,
      "$1\r\na\r\n"
    );
    assert_eq!(
      run(&store, &mut target, "FUNCTION FLUSH\r\n").await?,
      "+OK\r\n"
    );
    assert_eq!(
      run(&store, &mut target, "FCALL echo 0\r\n").await?,
      "-ERR Function not found\r\n"
    );
    assert_eq!(
      run(&store, &mut colliding, "FCALL echo 0\r\n").await?,
      "$1\r\nb\r\n"
    );
    assert_eq!(
      run(&store, &mut other_org, "FCALL echo 0\r\n").await?,
      "$1\r\nc\r\n"
    );
    let hits = "FCALL echo 0\r\n".repeat(100);
    let reply = run(&store, &mut colliding, &hits).await?;
    assert_eq!(reply.matches("$1\r\nb\r\n").count(), 100);
    let list = run(&store, &mut other_org, "FUNCTION LIST WITHCODE\r\n").await?;
    assert!(list.contains("return 'c'"), "{list}");
    TestResult::Ok(())
  })
}

#[test]
fn delete_and_flush_do_not_resurrect_after_restart() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let code = library(
      "gone",
      "redis.register_function('hello', function() return 'ready' end)",
    );
    let mut first = session(85, 8501, 1);
    assert_eq!(
      run(&store, &mut first, &load(&code)).await?,
      "$4\r\ngone\r\n"
    );
    assert_eq!(
      run(&store, &mut first, "FUNCTION DELETE gone\r\n").await?,
      "+OK\r\n"
    );
    drop(first);
    let mut after_delete = session(85, 8501, 2);
    assert_eq!(
      run(
        &store,
        &mut after_delete,
        "FCALL hello 0\r\nFUNCTION LIST\r\n"
      )
      .await?,
      "-ERR Function not found\r\n*0\r\n"
    );
    assert_eq!(
      run(&store, &mut after_delete, &load(&code)).await?,
      "$4\r\ngone\r\n"
    );
    assert_eq!(
      run(&store, &mut after_delete, "FUNCTION FLUSH\r\n").await?,
      "+OK\r\n"
    );
    drop(after_delete);
    let mut after_flush = session(85, 8501, 3);
    assert_eq!(
      run(
        &store,
        &mut after_flush,
        "FCALL hello 0\r\nFUNCTION LIST\r\n"
      )
      .await?,
      "-ERR Function not found\r\n*0\r\n"
    );
    TestResult::Ok(())
  })
}

#[test]
fn replace_keeps_unchanged_library_available_after_restart() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let alpha_v1 = library(
      "alpha",
      "redis.register_function('alpha', function() return 'a1' end)",
    );
    let beta = library(
      "beta",
      "redis.register_function('beta', function() return 'b1' end)",
    );
    let alpha_v2 = library(
      "alpha",
      "redis.register_function('alpha', function() return 'a2' end)",
    );
    let mut owner = session(86, 8601, 1);
    for code in [&alpha_v1, &beta] {
      assert!(run(&store, &mut owner, &load(code)).await?.starts_with('$'));
    }
    assert_eq!(
      run(&store, &mut owner, &replace(&alpha_v2)).await?,
      "$5\r\nalpha\r\n"
    );
    drop(owner);
    let mut restarted = session(86, 8601, 2);
    assert_eq!(
      run(&store, &mut restarted, "FCALL alpha 0\r\nFCALL beta 0\r\n").await?,
      "$2\r\na2\r\n$2\r\nb1\r\n"
    );
    TestResult::Ok(())
  })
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

fn lib_header(pair_cnt: usize, name: &str) -> String {
  format!(
    "*1\r\n*{}\r\n{}{}{}{}{}",
    pair_cnt * 2,
    bulk("library_name"),
    bulk(name),
    bulk("engine"),
    bulk("LUA"),
    bulk("functions"),
  )
}

fn func_entry(name: &str, flag_li: &[&str]) -> String {
  let mut flags = format!("*{}\r\n", flag_li.len());
  for flag in flag_li {
    flags.push_str(&format!("+{flag}\r\n"));
  }
  format!(
    "*6\r\n{}{}{}{}{}{}",
    bulk("name"),
    bulk(name),
    bulk("description"),
    "$-1\r\n",
    bulk("flags"),
    flags,
  )
}

#[test]
fn function_list_filters_libraries_empty_and_withcode() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let mut s = session(90, 9001, 1);

    let alpha_one = "#!lua name=alpha_one\n\
      redis.register_function('a1', function() return 'one' end)\n\
      redis.register_function{function_name='a1_ro', callback=function() return 'ro' end, flags={'no-writes'}}\n";
    let alpha_two = "#!lua name=alpha_two\n\
      redis.register_function('a2', function() return 'two' end)\n";
    let beta = "#!lua name=beta\n\
      redis.register_function('b1', function() return 'beta' end)\n";
    let empty_lib = "#!lua name=empty_lib\n";

    for (name, src) in [
      ("alpha_one", alpha_one),
      ("alpha_two", alpha_two),
      ("beta", beta),
      ("empty_lib", empty_lib),
    ] {
      assert_eq!(
        run(&store, &mut s, &resp_cmd(&["FUNCTION", "LOAD", src])).await?,
        bulk(name)
      );
    }

    // Missing library returns an empty array.
    let absent = run(
      &store,
      &mut s,
      &resp_cmd(&["FUNCTION", "LIST", "LIBRARYNAME", "absent"]),
    )
    .await?;
    assert_eq!(absent, "*0\r\n");

    // Exact match without WITHCODE returns metadata and flags without library_code.
    let exact = run(
      &store,
      &mut s,
      &resp_cmd(&["FUNCTION", "LIST", "LIBRARYNAME", "alpha_one"]),
    )
    .await?;
    assert_eq!(
      exact,
      format!(
        "{}*2\r\n{}{}",
        lib_header(3, "alpha_one"),
        func_entry("a1", &[]),
        func_entry("a1_ro", &["no-writes"]),
      )
    );

    // Empty library keeps an empty functions array both with and without WITHCODE.
    let empty_no_code = run(
      &store,
      &mut s,
      &resp_cmd(&["FUNCTION", "LIST", "LIBRARYNAME", "empty_lib"]),
    )
    .await?;
    assert_eq!(empty_no_code, format!("{}*0\r\n", lib_header(3, "empty_lib")));
    let empty_with_code = run(
      &store,
      &mut s,
      &resp_cmd(&["FUNCTION", "LIST", "LIBRARYNAME", "empty_lib", "WITHCODE"]),
    )
    .await?;
    assert_eq!(
      empty_with_code,
      format!(
        "{}*0\r\n{}{}",
        lib_header(4, "empty_lib"),
        bulk("library_code"),
        bulk(empty_lib),
      )
    );

    // Wildcard filters select only matching libraries.
    let wild = run(&store, &mut s, &resp_cmd(&["FUNCTION", "LIST", "LIBRARYNAME", "alpha_*"])).await?;
    assert!(wild.starts_with("*2\r\n"), "{wild}");
    assert!(wild.contains(&bulk("alpha_one")) && wild.contains(&bulk("alpha_two")), "{wild}");
    assert!(!wild.contains(&bulk("beta")) && !wild.contains(&bulk("empty_lib")), "{wild}");
    assert!(!wild.contains("library_code"), "{wild}");

    let wild_code = run(
      &store,
      &mut s,
      &resp_cmd(&["FUNCTION", "LIST", "LIBRARYNAME", "alpha_?wo", "WITHCODE"]),
    )
    .await?;
    assert_eq!(
      wild_code,
      format!(
        "{}*1\r\n{}{}{}",
        lib_header(4, "alpha_two"),
        func_entry("a2", &[]),
        bulk("library_code"),
        bulk(alpha_two),
      )
    );
    // Full listing without and with WITHCODE preserves every library and raw source.
    let all_no_code = run(&store, &mut s, &resp_cmd(&["FUNCTION", "LIST"])).await?;
    assert!(all_no_code.starts_with("*4\r\n") && !all_no_code.contains("library_code"), "{all_no_code}");
    for name in ["alpha_one", "alpha_two", "beta", "empty_lib"] {
      assert!(all_no_code.contains(&bulk(name)), "{all_no_code}");
    }
    let all_with_code = run(&store, &mut s, &resp_cmd(&["FUNCTION", "LIST", "WITHCODE"])).await?;
    assert!(all_with_code.starts_with("*4\r\n"), "{all_with_code}");
    assert_eq!(all_with_code.matches("library_code").count(), 4);
    for src in [alpha_one, alpha_two, beta, empty_lib] {
      assert!(all_with_code.contains(&format!("{}{}", bulk("library_code"), bulk(src))), "{all_with_code}");
    }
    TestResult::Ok(())
  })
}
