//! Cross-core function replacement, flush acknowledgement and failure recovery.

use core::{
  pin::pin,
  task::{Context, Poll, Waker},
};
use std::{error::Error, thread};

use anydb_base::{DatabaseId, OrgId, UserId};
use anydb_mock_kv::MemKvStore;
use anydb_spi_kv::KvStore;
use anydb_usage::channel_pair;
use anydb_valkey_engine::{Access, Meter, Session};
use anydb_valkey_lua::{ScriptStore, function_compile_cnt};
use hio::{
  MockRuntime,
  chan::{mpsc, oneshot},
  spawn_local, yield_now,
};
use hio_buf::LocalBufMut;
use hio_sync::AbortSource;

#[path = "support/fault_kv.rs"]
mod fault_kv;
#[path = "support/shared_kv.rs"]
mod shared_kv;
use fault_kv::FaultKv;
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
      prefix: b"p:".to_vec(),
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
fn cross_thread_function_changes_invalidate_stale_core() -> TestResult {
  let v1 = library(
    "swap",
    "redis.register_function('value', function() return 'v1' end)",
  );
  let v2 = library(
    "swap",
    "redis.register_function('value', function() return 'v2' end)",
  );
  let stable = library(
    "stable",
    "redis.register_function('steady', function() return 's1' end)",
  );
  let store = SharedMemKv::new();
  let worker_store = store.clone();
  let (start_tx, start_rx) = oneshot::channel::<()>();
  let (first_tx, first_rx) = oneshot::channel::<()>();
  let (replace_tx, replace_rx) = oneshot::channel::<()>();
  let (done_tx, done_rx) = oneshot::channel::<()>();
  let handle = thread::Builder::new()
    .name("function-lib-worker".to_owned())
    .spawn(move || -> Result<(), String> {
      let runtime = MockRuntime::new().map_err(|err| err.to_string())?;
      runtime.block_on(async {
        let mut worker = session(89, 8901, 1);
        start_rx
          .await
          .map_err(|_| "start channel closed".to_owned())?;
        let reply = run(
          &worker_store,
          &mut worker,
          "FCALL value 0\r\nFCALL steady 0\r\n",
        )
        .await
        .map_err(|err| err.to_string())?;
        if reply != "$2\r\nv1\r\n$2\r\ns1\r\n" {
          return Err(format!("worker first call failed: {reply}"));
        }
        first_tx
          .send(())
          .map_err(|_| "first call channel closed".to_owned())?;
        replace_rx
          .await
          .map_err(|_| "replace channel closed".to_owned())?;
        let compiled = function_compile_cnt();
        let reply = run(
          &worker_store,
          &mut worker,
          "FCALL value 0\r\nFCALL steady 0\r\n",
        )
        .await
        .map_err(|err| err.to_string())?;
        if reply != "$2\r\nv2\r\n$2\r\ns1\r\n" {
          return Err(format!("stale core kept old function: {reply}"));
        }
        if function_compile_cnt() != compiled + 1 {
          return Err(format!(
            "unexpected recompilation count: {} -> {}",
            compiled,
            function_compile_cnt()
          ));
        }
        let compiled = function_compile_cnt();
        let reply = run(&worker_store, &mut worker, &"FCALL value 0\r\n".repeat(100))
          .await
          .map_err(|err| err.to_string())?;
        if reply.matches("$2\r\nv2\r\n").count() != 100 {
          return Err("replaced function unavailable after first call".to_owned());
        }
        if function_compile_cnt() != compiled {
          return Err("stable calls recompiled function libraries".to_owned());
        }
        done_tx
          .send(())
          .map_err(|_| "done channel closed".to_owned())?;
        Result::<(), String>::Ok(())
      })
    })
    .map_err(|err| err.to_string())?;
  let runtime = MockRuntime::new()?;
  runtime.block_on(async {
    let mut owner = session(89, 8901, 2);
    for code in [&v1, &stable] {
      assert!(run(&store, &mut owner, &load(code)).await?.starts_with('$'));
    }
    start_tx
      .send(())
      .map_err(|_| "start channel closed".to_owned())?;
    first_rx
      .await
      .map_err(|_| "worker never made its first call".to_owned())?;
    assert_eq!(
      run(&store, &mut owner, &replace(&v2)).await?,
      "$4\r\nswap\r\n"
    );
    assert_eq!(
      run(&store, &mut owner, "FCALL value 0\r\n").await?,
      "$2\r\nv2\r\n"
    );
    replace_tx
      .send(())
      .map_err(|_| "replace channel closed".to_owned())?;
    done_rx
      .await
      .map_err(|_| "worker stopped early".to_owned())?;
    TestResult::Ok(())
  })?;
  handle
    .join()
    .map_err(|_| "worker thread panicked".to_owned())??;
  TestResult::Ok(())
}

#[test]
fn interrupted_function_replace_before_commit_keeps_previous_version() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = FaultKv::new();
    let gate = store.gate();
    let mut s = session(91, 9101, 1);
    let v1 = library(
      "atomic",
      "redis.register_function('value', function() return 'v1' end) \
       redis.register_function('check', function() return 'c1' end)",
    );
    let v2 = library(
      "atomic",
      "redis.register_function('value', function() return 'v2' end) \
       redis.register_function('check', function() return 'c2' end)",
    );
    assert_eq!(run(&store, &mut s, &load(&v1)).await?, "$6\r\natomic\r\n");
    assert_eq!(
      run(&store, &mut s, "FCALL value 0\r\nFCALL check 0\r\n").await?,
      "$2\r\nv1\r\n$2\r\nc1\r\n"
    );
    gate.set(false);
    let (tx, _rx) = channel_pair(8);
    let meter = Meter::new(tx.sink());
    let mut out = LocalBufMut::new();
    let abort = AbortSource::new();
    let raw = replace(&v2);
    let used = {
      let token = abort.token();
      let mut fut = pin!(s.pipeline(&store, &meter, raw.as_bytes(), &mut out, &token));
      let mut cx = Context::from_waker(Waker::noop());
      assert!(fut.as_mut().poll(&mut cx).is_pending());
      abort.abort();
      gate.set(true);
      let mut used = None;
      for _ in 0..256 {
        if let Poll::Ready(result) = fut.as_mut().poll(&mut cx) {
          used = Some(result);
          break;
        }
      }
      used.ok_or("replacement pipeline did not resume after abort")??
    };
    assert_eq!(used, raw.len());
    assert_eq!(
      str::from_utf8(out.as_slice())?,
      "-ERR operation canceled\r\n"
    );
    drop(s);
    let mut recovered = session(91, 9101, 2);
    assert_eq!(
      run(&store, &mut recovered, "FCALL value 0\r\nFCALL check 0\r\n").await?,
      "$2\r\nv1\r\n$2\r\nc1\r\n"
    );
    let list = run(&store, &mut recovered, "FUNCTION LIST WITHCODE\r\n").await?;
    assert!(list.contains("return 'v1'"), "{list}");
    assert!(list.contains("return 'c1'"), "{list}");
    assert!(!list.contains("return 'v2'"), "{list}");
    assert!(!list.contains("return 'c2'"), "{list}");
    TestResult::Ok(())
  })
}

#[test]
fn interrupted_function_replace_after_commit_recovers_committed_version() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = FaultKv::new();
    let fail_commit = store.fail_commit();
    let mut s = session(92, 9201, 1);
    let v1 = library(
      "atomic",
      "redis.register_function('value', function() return 'v1' end) \
       redis.register_function('check', function() return 'c1' end)",
    );
    let v2 = library(
      "atomic",
      "redis.register_function('value', function() return 'v2' end) \
       redis.register_function('check', function() return 'c2' end)",
    );
    assert_eq!(run(&store, &mut s, &load(&v1)).await?, "$6\r\natomic\r\n");
    fail_commit.set(true);
    assert_eq!(
      run(&store, &mut s, &replace(&v2)).await?,
      "-ERR storage error\r\n"
    );
    let expected = "$2\r\nv2\r\n$2\r\nc2\r\n";
    assert_eq!(
      run(&store, &mut s, "FCALL value 0\r\nFCALL check 0\r\n").await?,
      expected
    );
    drop(s);
    let mut recovered = session(92, 9201, 2);
    assert_eq!(
      run(&store, &mut recovered, "FCALL value 0\r\nFCALL check 0\r\n").await?,
      expected
    );
    let list = run(&store, &mut recovered, "FUNCTION LIST WITHCODE\r\n").await?;
    assert!(list.contains("return 'v2'"), "{list}");
    assert!(list.contains("return 'c2'"), "{list}");
    assert!(!list.contains("return 'v1'"), "{list}");
    assert!(!list.contains("return 'c1'"), "{list}");
    TestResult::Ok(())
  })
}

#[test]
fn stable_function_calls_reuse_directory_and_compiled_callbacks() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let code = library(
      "stable",
      "redis.register_function('hello', function() return 'ready' end)",
    );
    let mut s = session(87, 8701, 1);
    assert_eq!(run(&store, &mut s, &load(&code)).await?, "$6\r\nstable\r\n");
    assert_eq!(
      run(&store, &mut s, "FCALL hello 0\r\n").await?,
      "$5\r\nready\r\n"
    );
    let before = (
      store.lookup_cnt(),
      store.mutation_cnt(),
      store.scan_call_cnt(),
      function_compile_cnt(),
    );
    let calls = "FCALL hello 0\r\n".repeat(10_000);
    let reply = run(&store, &mut s, &calls).await?;
    assert_eq!(reply.matches("$5\r\nready\r\n").count(), 10_000);
    assert_eq!(store.lookup_cnt(), before.0);
    assert_eq!(store.mutation_cnt(), before.1);
    assert_eq!(store.scan_call_cnt(), before.2);
    assert_eq!(function_compile_cnt(), before.3);
    TestResult::Ok(())
  })
}

#[test]
fn function_flush_waits_for_receiver_ack_before_success() -> TestResult {
  let v1 = library(
    "blocked",
    "redis.register_function('value', function() return 'v1' end)",
  );
  let store = SharedMemKv::new();
  let worker_store = store.clone();
  let (start_tx, start_rx) = mpsc::bounded_block::<()>(1);
  let (loaded_tx, loaded_rx) = oneshot::channel::<()>();
  let (go_tx, go_rx) = mpsc::bounded_block::<()>(1);
  let (done_tx, done_rx) = oneshot::channel::<()>();
  let handle = thread::Builder::new()
    .name("function-lib-blocked".to_owned())
    .spawn(move || -> Result<(), String> {
      start_rx
        .recv()
        .map_err(|_| "start channel closed".to_owned())?;
      let runtime = MockRuntime::new().map_err(|err| err.to_string())?;
      runtime.block_on(async {
        let mut worker = session(90, 9001, 1);
        let reply = run(&worker_store, &mut worker, &load(&v1))
          .await
          .map_err(|err| err.to_string())?;
        if !reply.starts_with("$7\r\nblocked\r\n") {
          return Err("worker load failed".to_owned());
        }
        loaded_tx
          .send(())
          .map_err(|_| "load channel closed".to_owned())?;
        go_rx.recv().map_err(|_| "go channel closed".to_owned())?;
        done_rx
          .await
          .map_err(|_| "done channel closed".to_owned())?;
        if !worker.scripts.functions_need_sync() {
          return Err("receiver acknowledgement preceded invalidation".to_owned());
        }
        let reply = run(
          &worker_store,
          &mut worker,
          "FCALL value 0\r\nFUNCTION LIST\r\n",
        )
        .await
        .map_err(|err| err.to_string())?;
        if reply != "-ERR Function not found\r\n*0\r\n" {
          return Err(format!("flushed function still available: {reply}"));
        }
        Result::<(), String>::Ok(())
      })
    })
    .map_err(|err| err.to_string())?;
  let runtime = MockRuntime::new()?;
  runtime.block_on(async {
    start_tx
      .send(())
      .map_err(|_| "start channel closed".to_owned())?;
    loaded_rx
      .await
      .map_err(|_| "worker never loaded library".to_owned())?;
    let mut owner = session(90, 9001, 2);
    let flush_store = store.clone();
    let flush = spawn_local(async move {
      run(&flush_store, &mut owner, "FUNCTION FLUSH\r\n")
        .await
        .map_err(|err| err.to_string())
    });
    for _ in 0..64 {
      yield_now().await;
    }
    if flush.is_finished() {
      return Err("flush returned before receiver acknowledgement".into());
    }
    go_tx.send(()).map_err(|_| "go channel closed".to_owned())?;
    let reply = flush
      .await
      .map_err(|err| err.to_string())?
      .map_err(|err| err.to_string())?;
    if reply != "+OK\r\n" {
      return Err(format!("unexpected flush reply: {reply}").into());
    }
    done_tx
      .send(())
      .map_err(|_| "done channel closed".to_owned())?;
    let mut check = session(90, 9001, 3);
    assert_eq!(
      run(&store, &mut check, "FCALL value 0\r\nFUNCTION LIST\r\n").await?,
      "-ERR Function not found\r\n*0\r\n"
    );
    TestResult::Ok(())
  })?;
  handle
    .join()
    .map_err(|_| "worker thread panicked".to_owned())??;
  TestResult::Ok(())
}
