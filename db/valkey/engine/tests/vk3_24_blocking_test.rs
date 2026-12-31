//! Integration tests for `VK3_24`: blocking list and sorted-set commands
//! (`BLMOVE`, `BLMPOP`, `BLPOP`, `BRPOP`, `BRPOPLPUSH`, `BZMPOP`, `BZPOPMAX`, `BZPOPMIN`).

use core::time::Duration;
use std::{cell::Cell, error::Error, rc::Rc};

use anydb_base::{DatabaseId, OrgId, UserId};
use anydb_mock_kv::MemKvStore;
use anydb_spi_kv::KvStore;
use anydb_valkey_engine::{
  Access, Meter, Session,
  blocking::{
    BlockScope, BlockTarget, BlockingCmd, CLIENT_UNBLOCK_ERR, WaiterHub, WaiterLimits,
    run_client_unblock,
  },
};
use anydb_valkey_lua::ScriptStore;
use anydb_valkey_proto::{CmdArgLi, Request, RequestDecoder, RespVersion};
use hio::{MockRuntime, time::sleep, try_spawn_local};
use hio_buf::LocalBufMut;
use hio_sync::{AbortSource, AbortToken};

type TestResult = Result<(), Box<dyn Error>>;

const DENIED_ERR: &str = "-NOPERM access denied\r\n";
const READ_ONLY_ERR: &str = "-READONLY You can't write against a read only replica.\r\n";
const TIMEOUT_NEG_ERR: &str = "-ERR timeout is negative\r\n";
const TIMEOUT_NAN_ERR: &str = "-ERR timeout is not a float or out of range\r\n";

fn session(prefix: &[u8], read: bool, write: bool, replica: bool, version: RespVersion) -> Session {
  Session {
    org: OrgId::new(1),
    resource: DatabaseId::new(1),
    user: UserId::new(if replica { 2 } else { 1 }),
    generation: 1,
    db: 0,
    access: Access {
      prefix: prefix.to_vec(),
      read,
      write,
      script: true,
      replica,
    },
    scripts: ScriptStore::new(),
    version,
  }
}

fn default_session() -> Session {
  session(b"p:", true, true, false, RespVersion::Resp2)
}

async fn run<K: KvStore>(
  store: &K,
  sess: &mut Session,
  raw: &str,
) -> Result<String, Box<dyn Error>> {
  let (tx, _rx) = anydb_usage::channel_pair(1);
  let meter = Meter::new(tx.sink());
  let mut out = LocalBufMut::new();
  let abort = AbortSource::new();
  assert_eq!(
    sess
      .pipeline(store, &meter, raw.as_bytes(), &mut out, &abort.token())
      .await?,
    raw.len()
  );
  Ok(String::from_utf8(out.as_slice().to_vec())?)
}

async fn run_with_abort<K: KvStore>(
  store: &K,
  sess: &mut Session,
  raw: &str,
  abort: &AbortToken,
) -> Result<String, Box<dyn Error>> {
  let (tx, _rx) = anydb_usage::channel_pair(1);
  let meter = Meter::new(tx.sink());
  let mut out = LocalBufMut::new();
  let _ = sess
    .pipeline(store, &meter, raw.as_bytes(), &mut out, abort)
    .await?;
  Ok(String::from_utf8(out.as_slice().to_vec())?)
}

#[test]
fn immediate_pop_and_parse_errors() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let mut s = default_session();

    run(&store, &mut s, "RPUSH p:l a b c\r\n").await?;
    assert_eq!(
      run(&store, &mut s, "BLPOP p:empty p:l 1\r\n").await?,
      "*2\r\n$3\r\np:l\r\n$1\r\na\r\n"
    );
    assert_eq!(
      run(&store, &mut s, "BRPOP p:l 1\r\n").await?,
      "*2\r\n$3\r\np:l\r\n$1\r\nc\r\n"
    );
    assert_eq!(
      run(&store, &mut s, "BLMOVE p:l p:dst LEFT RIGHT 1\r\n").await?,
      "$1\r\nb\r\n"
    );
    assert_eq!(
      run(&store, &mut s, "BRPOPLPUSH p:dst p:dst2 1\r\n").await?,
      "$1\r\nb\r\n"
    );
    assert_eq!(
      run(&store, &mut s, "BLMPOP 1 2 p:empty p:dst2 LEFT COUNT 1\r\n").await?,
      "*2\r\n$6\r\np:dst2\r\n*1\r\n$1\r\nb\r\n"
    );

    run(&store, &mut s, "ZADD p:z 1 m1 2 m2 3 m3\r\n").await?;
    assert_eq!(
      run(&store, &mut s, "BZPOPMIN p:z 1\r\n").await?,
      "*3\r\n$3\r\np:z\r\n$2\r\nm1\r\n$1\r\n1\r\n"
    );
    assert_eq!(
      run(&store, &mut s, "BZPOPMAX p:z 1\r\n").await?,
      "*3\r\n$3\r\np:z\r\n$2\r\nm3\r\n$1\r\n3\r\n"
    );
    assert_eq!(
      run(&store, &mut s, "BZMPOP 1 1 p:z MIN COUNT 1\r\n").await?,
      "*2\r\n$3\r\np:z\r\n*1\r\n*2\r\n$2\r\nm2\r\n$1\r\n2\r\n"
    );

    assert_eq!(
      run(&store, &mut s, "BLPOP p:l -1\r\n").await?,
      TIMEOUT_NEG_ERR
    );
    assert_eq!(
      run(&store, &mut s, "BZPOPMIN p:z NaN\r\n").await?,
      TIMEOUT_NAN_ERR
    );
    assert_eq!(
      run(&store, &mut s, "BLPOP p:l 9223372036854776\r\n").await?,
      "-ERR timeout is out of range\r\n"
    );
    assert_eq!(
      run(&store, &mut s, "BLMPOP 1 0 p:l LEFT\r\n").await?,
      "-ERR numkeys should be greater than 0\r\n"
    );
    TestResult::Ok(())
  })
}

#[test]
fn timeout_replies_for_resp2_and_resp3() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let mut r2 = session(b"p:", true, true, false, RespVersion::Resp2);
    let mut r3 = session(b"p:", true, true, false, RespVersion::Resp3);

    assert_eq!(
      run(&store, &mut r2, "BLPOP p:miss 0.03\r\n").await?,
      "*-1\r\n"
    );
    assert_eq!(
      run(&store, &mut r2, "BZPOPMIN p:miss 0.03\r\n").await?,
      "*-1\r\n"
    );
    assert_eq!(
      run(&store, &mut r2, "BLMOVE p:a p:b LEFT RIGHT 0.03\r\n").await?,
      "$-1\r\n"
    );

    assert_eq!(
      run(&store, &mut r3, "BLPOP p:miss 0.03\r\n").await?,
      "_\r\n"
    );
    assert_eq!(
      run(&store, &mut r3, "BZPOPMAX p:miss 0.03\r\n").await?,
      "_\r\n"
    );
    assert_eq!(
      run(&store, &mut r3, "BRPOPLPUSH p:a p:b 0.03\r\n").await?,
      "_\r\n"
    );
    TestResult::Ok(())
  })
}

#[test]
fn blocking_wakeup_from_push_zadd_self_move_and_sort_store() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();

    // 1. BLPOP woken by RPUSH.
    let s1 = store.clone();
    let waiter = try_spawn_local(async move {
      let mut s = default_session();
      run(&s1, &mut s, "BLPOP p:wl 2\r\n")
        .await
        .map_err(|e| e.to_string())
    })?;
    sleep(Duration::from_millis(20)).await;
    let mut writer = default_session();
    run(&store, &mut writer, "RPUSH p:wl hello\r\n").await?;
    assert_eq!(waiter.await??, "*2\r\n$4\r\np:wl\r\n$5\r\nhello\r\n");

    // 2. BZPOPMIN woken by ZADD.
    let s2 = store.clone();
    let zwaiter = try_spawn_local(async move {
      let mut s = default_session();
      run(&s2, &mut s, "BZPOPMIN p:wz 2\r\n")
        .await
        .map_err(|e| e.to_string())
    })?;
    sleep(Duration::from_millis(20)).await;
    run(&store, &mut writer, "ZADD p:wz 5 item\r\n").await?;
    assert_eq!(
      zwaiter.await??,
      "*3\r\n$4\r\np:wz\r\n$4\r\nitem\r\n$1\r\n5\r\n"
    );

    // 3. Self-move BLMOVE (src == dst) keeps the element and wakes a sibling waiter.
    let s3 = store.clone();
    let sm_waiter = try_spawn_local(async move {
      let mut s = default_session();
      run(&s3, &mut s, "BLMOVE p:sm p:sm LEFT RIGHT 2\r\n")
        .await
        .map_err(|e| e.to_string())
    })?;
    sleep(Duration::from_millis(10)).await;
    let s3b = store.clone();
    let sm_waiter_b = try_spawn_local(async move {
      let mut s = default_session();
      run(&s3b, &mut s, "BLPOP p:sm 2\r\n")
        .await
        .map_err(|e| e.to_string())
    })?;
    sleep(Duration::from_millis(20)).await;
    run(&store, &mut writer, "RPUSH p:sm one\r\n").await?;
    assert_eq!(sm_waiter.await??, "$3\r\none\r\n");
    assert_eq!(sm_waiter_b.await??, "*2\r\n$4\r\np:sm\r\n$3\r\none\r\n");

    // 4. BLPOP woken by SORT ... STORE.
    run(&store, &mut writer, "RPUSH p:src 3 1 2\r\n").await?;
    let s4 = store.clone();
    let sort_waiter = try_spawn_local(async move {
      let mut s = default_session();
      run(&s4, &mut s, "BLPOP p:sorted 2\r\n")
        .await
        .map_err(|e| e.to_string())
    })?;
    sleep(Duration::from_millis(20)).await;
    assert_eq!(
      run(&store, &mut writer, "SORT p:src STORE p:sorted\r\n").await?,
      ":3\r\n"
    );
    assert_eq!(sort_waiter.await??, "*2\r\n$8\r\np:sorted\r\n$1\r\n1\r\n");
    TestResult::Ok(())
  })
}

#[test]
fn abort_and_acl_replica_checks() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let mut ro = session(b"p:", true, false, false, RespVersion::Resp2);
    let mut scoped = session(b"p:", true, true, false, RespVersion::Resp2);
    let mut rep = session(b"p:", true, true, true, RespVersion::Resp2);

    assert_eq!(
      run(&store, &mut scoped, "BLPOP x:l 1\r\n").await?,
      DENIED_ERR
    );
    assert_eq!(
      run(&store, &mut scoped, "BLMOVE p:l x:dst LEFT RIGHT 1\r\n").await?,
      DENIED_ERR
    );
    assert_eq!(run(&store, &mut ro, "BLPOP p:l 1\r\n").await?, DENIED_ERR);
    assert_eq!(
      run(&store, &mut rep, "BLPOP p:l 1\r\n").await?,
      READ_ONLY_ERR
    );

    // Abort releases a blocked waiter immediately with an error.
    let abort = AbortSource::new();
    let a_tok = abort.token();
    let s_clone = store.clone();
    let done = Rc::new(Cell::new(false));
    let done_c = Rc::clone(&done);
    let task = try_spawn_local(async move {
      let mut s = default_session();
      let res = run_with_abort(&s_clone, &mut s, "BLPOP p:ab 5\r\n", &a_tok).await;
      done_c.set(true);
      res.map_err(|e| e.to_string())
    })?;
    sleep(Duration::from_millis(20)).await;
    abort.abort();
    let reply = task.await??;
    assert!(done.get());
    assert!(reply.contains("disconnected") || reply.is_empty());

    // Direct hub unblock check (ERROR mode).
    let hub = WaiterHub::new(WaiterLimits::default());
    let scope = BlockScope::from_head(anydb_ddl::ValkeyDbHead::new(
      OrgId::new(1),
      1,
      anydb_ddl::VALKEY_SPACE_IDENTITY,
      0,
    ));
    let cid = hub.next_client_id();
    let ticket = hub
      .register(&scope, cid, BlockTarget::List, &[b"k"])
      .map_err(|e| format!("{e:?}"))?;
    let raw_unblock = format!("UNBLOCK {cid} ERROR\r\n");
    let mut dec = RequestDecoder::new(raw_unblock.as_bytes());
    let Some(Request::Inline(args)) = dec.next_request()? else {
      return Err("expected inline request".into());
    };
    let cli = CmdArgLi::from_arg_li(args);
    let res = run_client_unblock(
      &hub,
      anydb_ddl::ValkeyDbHead::new(OrgId::new(1), 1, anydb_ddl::VALKEY_SPACE_IDENTITY, 0),
      cli.rest(),
    )?;
    assert_eq!(res, anydb_valkey_lua::ScriptReply::Integer(1));
    assert!(ticket.unblock_mode().is_some());
    assert_eq!(BlockingCmd::Blpop.target(), Some(BlockTarget::List));
    assert!(!CLIENT_UNBLOCK_ERR.is_empty());
    TestResult::Ok(())
  })
}
