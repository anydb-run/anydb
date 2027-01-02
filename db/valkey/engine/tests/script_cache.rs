use std::{error::Error, rc::Rc, thread};

use anydb_base::{DatabaseId, OrgId, UserId};
use anydb_mock_kv::MemKvStore;
use anydb_usage::channel_pair;
use anydb_valkey_engine::{Access, Meter, Session};
use anydb_valkey_lua::{ScriptStore, compile_source};
use hio::{
  MockRuntime,
  chan::{mpsc, oneshot},
  spawn_local, yield_now,
};
use hio_buf::LocalBufMut;
use hio_sync::AbortSource;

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

async fn run(
  store: &MemKvStore,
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

fn sha1_hex(src: &str) -> Result<String, Box<dyn Error>> {
  Ok(str::from_utf8(&ScriptStore::sha1hex(src.as_bytes()))?.to_owned())
}

#[test]
fn same_resource_connections_share_compiled_scripts_without_kv_reads() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let src = "local c = (rawget(_G, 'COUNTER') or 0) + 1; \
      rawset(_G, 'COUNTER', c); \
      return KEYS[1] .. ':' .. ARGV[1] .. ':' .. tostring(c)";
    let sha = sha1_hex(src)?;
    let mut first = session(41, 4101, 1);
    let load = format!("SCRIPT LOAD \"{src}\"\r\n");
    assert_eq!(
      run(&store, &mut first, &load).await?,
      format!("$40\r\n{sha}\r\n")
    );
    let proto_first = first.scripts.find(sha.as_bytes())?;
    let before = (store.lookup_cnt(), store.mutation_cnt());
    let mut second = session(41, 4101, 2);
    let call = format!("EVALSHA {sha} 1 p:k one\r\nEVAL \"{src}\" 1 p:z two\r\n");
    let reply = run(&store, &mut second, &call).await?;
    let first_body = "p:k:one:1";
    let second_body = "p:z:two:1";
    assert_eq!(
      reply,
      format!(
        "${}\r\n{first_body}\r\n${}\r\n{second_body}\r\n",
        first_body.len(),
        second_body.len()
      )
    );
    assert_eq!(store.lookup_cnt(), before.0);
    assert_eq!(store.mutation_cnt(), before.1);
    let proto_second = second.scripts.find(sha.as_bytes())?;
    assert!(Rc::ptr_eq(&proto_first, &proto_second));
    TestResult::Ok(())
  })
}

#[test]
fn tenant_and_resource_caches_stay_isolated() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let src = "return 'ok'";
    let sha = sha1_hex(src)?;
    let load = format!("SCRIPT LOAD \"{src}\"\r\n");
    let call = format!("SCRIPT EXISTS {sha}\r\nEVALSHA {sha} 0\r\n");
    let missing = "*1\r\n:0\r\n-NOSCRIPT No matching script. Please use EVAL.\r\n";
    let mut owner = session(42, 4201, 1);
    assert_eq!(
      run(&store, &mut owner, &load).await?,
      format!("$40\r\n{sha}\r\n")
    );
    let mut other_resource = session(42, 4202, 1);
    let mut other_org = session(43, 4201, 1);
    assert_eq!(run(&store, &mut other_resource, &call).await?, missing);
    assert_eq!(run(&store, &mut other_org, &call).await?, missing);
    assert_eq!(
      run(&store, &mut owner, &call).await?,
      "*1\r\n:1\r\n$2\r\nok\r\n"
    );
    let flush_other = format!("SCRIPT LOAD \"{src}\"\r\nSCRIPT FLUSH\r\nEVALSHA {sha} 0\r\n");
    assert_eq!(
      run(&store, &mut other_resource, &flush_other).await?,
      format!("$40\r\n{sha}\r\n+OK\r\n-NOSCRIPT No matching script. Please use EVAL.\r\n")
    );
    assert_eq!(
      run(&store, &mut owner, &call).await?,
      "*1\r\n:1\r\n$2\r\nok\r\n"
    );
    TestResult::Ok(())
  })
}

#[test]
fn resource_cache_keeps_capacity_and_evicts_across_handles() -> TestResult {
  let org = OrgId::new(44);
  let database = DatabaseId::new(4401);
  let mut first = ScriptStore::for_resource(org, database);
  let second = ScriptStore::for_resource(org, database);
  let other = ScriptStore::for_resource(org, DatabaseId::new(4402));
  let proto = anydb_valkey_lua::compile_source(b"return 1")?;
  let mut digest_li = Vec::new();
  for index in 0u32..1025 {
    let mut digest = [0u8; 20];
    digest[..4].copy_from_slice(&index.to_be_bytes());
    first.insert_digest(&digest, Rc::clone(&proto));
    digest_li.push(digest);
  }
  assert_eq!(
    digest_li
      .iter()
      .filter(|digest| second.contains_digest(digest))
      .count(),
    1024
  );
  assert!(!digest_li.iter().any(|digest| other.contains_digest(digest)));
  assert!(
    digest_li
      .iter()
      .any(|digest| !first.contains_digest(digest))
  );
  first.flush();
  assert!(
    !digest_li
      .iter()
      .any(|digest| second.contains_digest(digest))
  );
  TestResult::Ok(())
}

#[test]
fn flush_clears_only_target_resource() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let src = "redis.call('SET', KEYS[1], ARGV[1]); return 'done'";
    let sha = sha1_hex(src)?;
    let load = format!("SCRIPT LOAD \"{src}\"\r\n");
    let hit = format!("EVALSHA {sha} 1 p:a 1\r\n");
    let mut writer = session(45, 4501, 1);
    let mut peer = session(45, 4501, 2);
    let mut other = session(45, 4502, 1);
    assert_eq!(
      run(&store, &mut writer, &load).await?,
      format!("$40\r\n{sha}\r\n")
    );
    assert_eq!(run(&store, &mut peer, &hit).await?, "$4\r\ndone\r\n");
    let flush = format!("SCRIPT FLUSH\r\nSCRIPT EXISTS {sha}\r\nEVALSHA {sha} 1 p:a 2\r\n");
    assert_eq!(
      run(&store, &mut peer, &flush).await?,
      "+OK\r\n*1\r\n:0\r\n-NOSCRIPT No matching script. Please use EVAL.\r\n"
    );
    assert!(run(&store, &mut writer, &hit).await?.contains("NOSCRIPT"));
    assert!(
      run(&store, &mut writer, &load)
        .await?
        .starts_with("$40\r\n")
    );
    assert!(run(&store, &mut other, &load).await?.starts_with("$40\r\n"));
    assert!(
      run(&store, &mut writer, &load)
        .await?
        .starts_with("$40\r\n")
    );
    assert_eq!(run(&store, &mut peer, "SCRIPT FLUSH\r\n").await?, "+OK\r\n");
    assert!(run(&store, &mut writer, &hit).await?.contains("NOSCRIPT"));
    assert_eq!(run(&store, &mut other, &hit).await?, "$4\r\ndone\r\n");
    TestResult::Ok(())
  })
}

#[test]
fn cross_thread_flush_invalidates_cached_scripts() -> TestResult {
  let src = "return 'cached'";
  let sha = sha1_hex(src)?;
  let load = format!("SCRIPT LOAD \"{src}\"\r\n");
  let hit = format!("EVALSHA {sha} 0\r\n");
  let (loaded_tx, loaded_rx) = oneshot::channel::<()>();
  let (done_tx, done_rx) = oneshot::channel::<()>();
  let handle = thread::Builder::new()
    .name("script-cache-worker".to_owned())
    .spawn(move || -> Result<(), String> {
      let runtime = MockRuntime::new().map_err(|err| err.to_string())?;
      runtime.block_on(async {
        let store = MemKvStore::new();
        let mut worker = session(47, 4701, 1);
        let reply = run(&store, &mut worker, &load)
          .await
          .map_err(|err| err.to_string())?;
        if !reply.starts_with("$40\r\n") {
          return Err("worker load failed".to_owned());
        }
        loaded_tx
          .send(())
          .map_err(|_| "load channel closed".to_owned())?;
        done_rx
          .await
          .map_err(|_| "flush channel closed".to_owned())?;
        let reply = run(&store, &mut worker, &hit)
          .await
          .map_err(|err| err.to_string())?;
        if !reply.contains("NOSCRIPT") {
          return Err("stale cache survived cross-thread flush".to_owned());
        }
        Result::<(), String>::Ok(())
      })
    })
    .map_err(|err| err.to_string())?;
  loaded_rx
    .recv()
    .map_err(|_| "worker never populated its cache".to_owned())?;
  let runtime = MockRuntime::new()?;
  runtime.block_on(async {
    let store = MemKvStore::new();
    let mut flusher = session(47, 4701, 2);
    assert_eq!(
      run(&store, &mut flusher, "SCRIPT FLUSH\r\n").await?,
      "+OK\r\n"
    );
    done_tx
      .send(())
      .map_err(|_| "worker stopped early".to_owned())?;
    TestResult::Ok(())
  })?;
  handle
    .join()
    .map_err(|_| "worker thread panicked".to_owned())??;
  TestResult::Ok(())
}

#[test]
fn dropped_handles_release_core_cache_entries() -> TestResult {
  let org = OrgId::new(48);
  let database = DatabaseId::new(4801);
  let before = ScriptStore::resource_count();
  let digest = ScriptStore::digest(b"return 1");
  let proto = anydb_valkey_lua::compile_source(b"return 1")?;
  {
    let mut first = ScriptStore::for_resource(org, database);
    let second = ScriptStore::for_resource(org, database);
    first.insert_digest(&digest, Rc::clone(&proto));
    assert!(second.contains_digest(&digest));
    assert_eq!(ScriptStore::resource_count(), before + 1);
  }
  assert_eq!(ScriptStore::resource_count(), before);
  let fresh = ScriptStore::for_resource(org, database);
  assert!(!fresh.contains_digest(&digest));
  assert_eq!(ScriptStore::resource_count(), before + 1);
  drop(fresh);
  assert_eq!(ScriptStore::resource_count(), before);
  TestResult::Ok(())
}

#[test]
fn rejected_requests_do_not_bind_resource_caches() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let before = ScriptStore::resource_count();
    let mut denied = session(50, 5001, 1);
    denied.access.prefix = b"p:".to_vec();
    let eval = "EVAL \"return 1\" 1 q:key\r\n";
    assert!(run(&store, &mut denied, eval).await?.contains("NOPERM"));
    assert_eq!(ScriptStore::resource_count(), before);
    let invalid = "SCRIPT BOGUS\r\n";
    assert!(run(&store, &mut denied, invalid).await?.contains("syntax"));
    assert_eq!(ScriptStore::resource_count(), before);
    TestResult::Ok(())
  })
}

#[test]
fn revoked_access_is_rechecked_on_shared_scripts() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let src = "redis.call('SET', KEYS[1], ARGV[1]); return 'done'";
    let sha = sha1_hex(src)?;
    let load = format!("SCRIPT LOAD \"{src}\"\r\n");
    let hit = |value: &str| format!("EVALSHA {sha} 1 p:a {value}\r\n");
    let mut owner = session(46, 4601, 1);
    assert!(run(&store, &mut owner, &load).await?.starts_with("$40\r\n"));
    assert_eq!(run(&store, &mut owner, &hit("1")).await?, "$4\r\ndone\r\n");
    let mut reader = session(46, 4601, 2);
    reader.access.write = false;
    assert!(
      run(&store, &mut reader, &hit("2"))
        .await?
        .contains("NOPERM")
    );
    reader.access.write = true;
    reader.access.prefix = b"q:".to_vec();
    assert!(
      run(&store, &mut reader, &hit("3"))
        .await?
        .contains("NOPERM")
    );
    reader.access.prefix = b"p:".to_vec();
    reader.access.replica = true;
    assert!(
      run(&store, &mut reader, &hit("4"))
        .await?
        .contains("READONLY")
    );
    reader.access.replica = false;
    reader.access.script = false;
    assert!(
      run(&store, &mut reader, &hit("5"))
        .await?
        .contains("NOPERM")
    );
    assert_eq!(run(&store, &mut owner, "GET p:a\r\n").await?, "$1\r\n1\r\n");
    let mut revoked = session(46, 4601, 3);
    revoked.access.write = false;
    let eval = format!("EVAL \"{src}\" 1 p:a 6\r\n");
    assert!(run(&store, &mut revoked, &eval).await?.contains("NOPERM"));
    assert_eq!(run(&store, &mut owner, "GET p:a\r\n").await?, "$1\r\n1\r\n");
    TestResult::Ok(())
  })
}

#[test]
fn read_and_ro_revocation_rechecked_on_shared_scripts() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let read_src = "redis.call('GET', KEYS[1]); return 'read'";
    let write_src = "redis.call('SET', KEYS[1], ARGV[1]); return 'done'";
    let read_sha = sha1_hex(read_src)?;
    let write_sha = sha1_hex(write_src)?;
    let mut owner = session(51, 5101, 1);
    let load_read = format!("SCRIPT LOAD \"{read_src}\"\r\n");
    let load_write = format!("SCRIPT LOAD \"{write_src}\"\r\n");
    assert!(
      run(&store, &mut owner, &load_read)
        .await?
        .starts_with("$40\r\n")
    );
    assert!(
      run(&store, &mut owner, &load_write)
        .await?
        .starts_with("$40\r\n")
    );
    let hit_read = format!("EVALSHA {read_sha} 1 p:a\r\n");
    let hit_write = format!("EVALSHA {write_sha} 1 p:a one\r\n");
    assert_eq!(run(&store, &mut owner, &hit_read).await?, "$4\r\nread\r\n");
    assert_eq!(run(&store, &mut owner, &hit_write).await?, "$4\r\ndone\r\n");
    for raw in [
      format!("EVALSHA_RO {write_sha} 1 p:a two\r\n"),
      format!("EVAL_RO \"{write_src}\" 1 p:a two\r\n"),
    ] {
      assert!(run(&store, &mut owner, &raw).await?.contains("NOPERM"));
    }
    let mut no_read = session(51, 5101, 2);
    no_read.access.read = false;
    assert!(
      run(&store, &mut no_read, &hit_read)
        .await?
        .contains("NOPERM")
    );
    let hit_read_ro = format!("EVALSHA_RO {read_sha} 1 p:a\r\n");
    assert!(
      run(&store, &mut no_read, &hit_read_ro)
        .await?
        .contains("NOPERM")
    );
    let eval_read_ro = format!("EVAL_RO \"{read_src}\" 1 p:a\r\n");
    assert!(
      run(&store, &mut no_read, &eval_read_ro)
        .await?
        .contains("NOPERM")
    );
    let mut reader = session(51, 5101, 3);
    reader.access.write = false;
    assert_eq!(
      run(&store, &mut reader, &hit_read_ro).await?,
      "$4\r\nread\r\n"
    );
    let hit_write_ro = format!("EVALSHA {write_sha} 1 p:a three\r\n");
    assert!(
      run(&store, &mut reader, &hit_write_ro)
        .await?
        .contains("NOPERM")
    );
    let eval_write_ro = format!("EVAL_RO \"{write_src}\" 1 p:a three\r\n");
    assert!(
      run(&store, &mut reader, &eval_write_ro)
        .await?
        .contains("NOPERM")
    );
    assert_eq!(
      run(&store, &mut owner, "GET p:a\r\n").await?,
      "$3\r\none\r\n"
    );
    TestResult::Ok(())
  })
}

#[test]
fn colliding_resource_hashes_keep_script_caches_isolated() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let src = "return 'ok'";
    let sha = sha1_hex(src)?;
    let load = format!("SCRIPT LOAD \"{src}\"\r\n");
    let hit = format!("EVALSHA {sha} 0\r\n");
    let mut first = session(1, 1, 1);
    let mut second = session(209, 209, 1);
    assert_eq!(
      run(&store, &mut first, &load).await?,
      format!("$40\r\n{sha}\r\n")
    );
    assert_eq!(
      run(&store, &mut second, &load).await?,
      format!("$40\r\n{sha}\r\n")
    );
    assert_eq!(
      run(&store, &mut second, "SCRIPT FLUSH\r\n").await?,
      "+OK\r\n"
    );
    assert!(run(&store, &mut second, &hit).await?.contains("NOSCRIPT"));
    assert_eq!(run(&store, &mut first, &hit).await?, "$2\r\nok\r\n");
    let reply = run(&store, &mut first, &hit.repeat(10_000)).await?;
    assert_eq!(reply.matches("$2\r\nok\r\n").count(), 10_000);
    TestResult::Ok(())
  })
}

#[test]
fn cross_core_flush_keeps_non_target_scripts_hot() -> TestResult {
  let src = "return 'cached'";
  let sha = sha1_hex(src)?;
  let load = format!("SCRIPT LOAD \"{src}\"\r\n");
  let hit = format!("EVALSHA {sha} 0\r\n");
  let (loaded_tx, loaded_rx) = oneshot::channel::<()>();
  let (done_tx, done_rx) = oneshot::channel::<()>();
  let load_peer = load.clone();
  let hit_peer = hit.clone();
  let handle = thread::Builder::new()
    .name("script-cache-holder".to_owned())
    .spawn(move || -> Result<(), String> {
      let runtime = MockRuntime::new().map_err(|err| err.to_string())?;
      runtime.block_on(async {
        let store = MemKvStore::new();
        let mut peer = session(61, 6101, 1);
        let reply = run(&store, &mut peer, &load_peer)
          .await
          .map_err(|err| err.to_string())?;
        if !reply.starts_with("$40\r\n") {
          return Err("peer load failed".to_owned());
        }
        loaded_tx
          .send(())
          .map_err(|_| "load channel closed".to_owned())?;
        done_rx
          .await
          .map_err(|_| "flush channel closed".to_owned())?;
        let reply = run(&store, &mut peer, &hit_peer)
          .await
          .map_err(|err| err.to_string())?;
        if !reply.contains("NOSCRIPT") {
          return Err("stale script survived cross-core flush".to_owned());
        }
        Result::<(), String>::Ok(())
      })
    })
    .map_err(|err| err.to_string())?;
  loaded_rx
    .recv()
    .map_err(|_| "peer never loaded its cache".to_owned())?;
  let runtime = MockRuntime::new()?;
  runtime.block_on(async {
    let store = MemKvStore::new();
    let mut owner = session(61, 6101, 2);
    let mut other_org = session(62, 6101, 1);
    assert_eq!(
      run(&store, &mut owner, &load).await?,
      format!("$40\r\n{sha}\r\n")
    );
    assert_eq!(
      run(&store, &mut other_org, &load).await?,
      format!("$40\r\n{sha}\r\n")
    );
    assert_eq!(
      run(&store, &mut owner, "SCRIPT FLUSH\r\n").await?,
      "+OK\r\n"
    );
    assert_eq!(run(&store, &mut other_org, &hit).await?, "$6\r\ncached\r\n");
    let reply = run(&store, &mut other_org, &hit.repeat(10_000)).await?;
    assert_eq!(reply.matches("$6\r\ncached\r\n").count(), 10_000);
    done_tx
      .send(())
      .map_err(|_| "peer stopped early".to_owned())?;
    TestResult::Ok(())
  })?;
  handle
    .join()
    .map_err(|_| "holder thread panicked".to_owned())??;
  TestResult::Ok(())
}

#[test]
fn flush_waits_for_receiver_ack_before_success() -> TestResult {
  let org = OrgId::new(63);
  let database = DatabaseId::new(6301);
  let digest = ScriptStore::digest(b"return 'blocked'");
  let (loaded_tx, loaded_rx) = oneshot::channel::<()>();
  let (go_tx, go_rx) = mpsc::bounded_block::<()>(1);
  let (done_tx, done_rx) = mpsc::bounded_block::<()>(1);
  let handle = thread::Builder::new()
    .name("script-cache-passive".to_owned())
    .spawn(move || -> Result<(), String> {
      let mut store = ScriptStore::for_resource(org, database);
      let proto = compile_source(b"return 'blocked'").map_err(|err| err.to_string())?;
      store.insert_digest(&digest, proto);
      loaded_tx
        .send(())
        .map_err(|_| "load channel closed".to_owned())?;
      go_rx.recv().map_err(|_| "go channel closed".to_owned())?;
      if store.contains_digest(&digest) {
        return Err("passive cache kept stale script".to_owned());
      }
      done_rx
        .recv()
        .map_err(|_| "done channel closed".to_owned())?;
      if store.find_digest(&digest).is_ok() {
        return Err("stale script survived after flush success".to_owned());
      }
      Result::<(), String>::Ok(())
    })
    .map_err(|err| err.to_string())?;
  loaded_rx
    .recv()
    .map_err(|_| "passive thread never populated its cache".to_owned())?;
  let runtime = MockRuntime::new()?;
  runtime.block_on(async {
    let flush = spawn_local(async move {
      let store = MemKvStore::new();
      let mut flusher = session(63, 6301, 2);
      run(&store, &mut flusher, "SCRIPT FLUSH\r\n")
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
    TestResult::Ok(())
  })?;
  handle
    .join()
    .map_err(|_| "passive thread panicked".to_owned())??;
  TestResult::Ok(())
}
