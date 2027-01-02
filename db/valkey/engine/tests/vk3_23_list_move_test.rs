//! Integration tests for `VK3_23`: `LMOVE`, `LMPOP`, and `RPOPLPUSH`.

use core::{cell::Cell, future::Future};
use std::{error::Error, rc::Rc};

use anydb_base::{DatabaseId, OrgId, UserId};
use anydb_ddl::{VALKEY_SPACE_IDENTITY, ValkeyDbHead, valkey_meta_key};
use anydb_mock_kv::{MemKvStore, MemKvTxn};
use anydb_spi_kv::{
  CommitRes, KeyRange, KvBatch, KvErr, KvResult, KvStore, KvTxn, LockMode, LockWaitPolicy,
  ScanStatus, ShardFence, VersionedVal, WriteCond, WriteItem,
};
use anydb_spi_type::{DeadlineMs, Epoch, HlcTs};
use anydb_valkey_engine::{
  Access, Meter, Session,
  replica::{Checkpoint, Receiver},
};
use anydb_valkey_lua::ScriptStore;
use anydb_valkey_proto::RespVersion;
use anydb_valkey_repl::{ReplPos, ReplicaAction as Action, ReplicaApply, ReplicaWrite};
use hio::MockRuntime;
use hio_buf::LocalBufMut;
use hio_sync::AbortSource;
use ihash::fnv1a64;

type TestResult = Result<(), Box<dyn Error>>;

const CHUNK_MAX: usize = 64;
const LIST_TAG: u8 = b'L';
const SYNTAX_ERR: &str = "-ERR syntax error\r\n";
const INT_ERR: &str = "-ERR value is not an integer or out of range\r\n";
const NUMKEYS_ERR: &str = "-ERR numkeys should be greater than 0\r\n";
const NUMKEYS_ARGS_ERR: &str = "-ERR Number of keys can't be greater than number of args\r\n";
const COUNT_POS_ERR: &str = "-ERR count should be greater than 0\r\n";
const DENIED_ERR: &str = "-NOPERM access denied\r\n";
const RO_ERR: &str = "-READONLY You can't write against a read only replica.\r\n";
const WRONGTYPE_ERR: &str =
  "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n";

fn session(org: OrgId, generation: u64, replica: bool) -> Session {
  Session {
    org,
    resource: DatabaseId::new(1),
    user: UserId::new(if replica { 2 } else { 1 }),
    generation,
    db: 0,
    access: Access {
      prefix: if replica { Vec::new() } else { b"p:".to_vec() },
      read: true,
      write: true,
      script: !replica,
      replica,
    },
    scripts: ScriptStore::new(),
    version: RespVersion::Resp2,
  }
}

async fn run<K: KvStore, I, S>(
  store: &K,
  s: &mut Session,
  items: I,
) -> Result<String, Box<dyn Error>>
where
  I: IntoIterator<Item = S>,
  S: AsRef<str>,
{
  let items: Vec<_> = items.into_iter().collect();
  let mut raw = format!("*{}\r\n", items.len());
  for item in &items {
    let v = item.as_ref();
    raw.push_str(&format!("${}\r\n{v}\r\n", v.len()));
  }
  let (tx, _rx) = anydb_usage::channel_pair(1);
  let meter = Meter::new(tx.sink());
  let mut out = LocalBufMut::new();
  let abort = AbortSource::new();
  assert_eq!(
    s.pipeline(store, &meter, raw.as_bytes(), &mut out, &abort.token())
      .await?,
    raw.len()
  );
  Ok(str::from_utf8(out.as_slice())?.to_owned())
}

fn bulk(s: &str) -> String {
  format!("${}\r\n{s}\r\n", s.len())
}

fn arr(items: &[&str]) -> String {
  let mut out = format!("*{}\r\n", items.len());
  for item in items {
    out.push_str(&bulk(item));
  }
  out
}

fn arr_owned(items: &[String]) -> String {
  let mut out = format!("*{}\r\n", items.len());
  for item in items {
    out.push_str(&bulk(item));
  }
  out
}

fn lmpop_ok(key: &str, items: &[&str]) -> String {
  format!("*2\r\n{}{}", bulk(key), arr(items))
}

fn meta_key(org: OrgId, generation: u64, raw: &[u8]) -> Vec<u8> {
  valkey_meta_key(
    ValkeyDbHead::new(org, generation, VALKEY_SPACE_IDENTITY, 0),
    fnv1a64(raw).to_be_bytes(),
    raw,
  )
}

async fn count_chunks<K: KvStore>(
  store: &K,
  org: OrgId,
  generation: u64,
  raw_key: &[u8],
) -> Result<usize, Box<dyn Error>> {
  let txn = store.begin(None).await?;
  let base = meta_key(org, generation, raw_key);
  let Some(head_raw) = txn.get(&base, None).await? else {
    txn.rollback().await?;
    return Ok(0);
  };
  let instance: [u8; 16] = head_raw[10..26].try_into()?;
  let mut prefix = base;
  prefix.push(LIST_TAG);
  prefix.extend_from_slice(&instance);
  let mut end = prefix.clone();
  while end.last() == Some(&u8::MAX) {
    end.pop();
  }
  if let Some(last) = end.last_mut() {
    *last += 1;
  }
  let (mut cursor, mut count, mut batch) = (prefix, 0_usize, KvBatch::new());
  loop {
    let range = KeyRange::forward(cursor.clone(), end.clone(), 64);
    let status = txn.scan_into(&range, &mut batch, None).await?;
    count += batch.iter().count();
    match status {
      ScanStatus::Exhausted => break,
      ScanStatus::More(_) => {
        let last = batch.iter().last().map(|(k, _)| k).ok_or("no cursor")?;
        let mut next = last.to_vec();
        next.push(0);
        if next >= end {
          txn.rollback().await?;
          return Err("cursor overflow".into());
        }
        cursor = next;
      }
    }
  }
  txn.rollback().await?;
  Ok(count)
}

async fn assert_ttl<K: KvStore>(store: &K, s: &mut Session, key: &str) -> TestResult {
  let ttl = run(store, s, ["TTL", key]).await?;
  assert!(ttl.starts_with(':') && ttl != ":-1\r\n" && ttl != ":-2\r\n");
  Ok(())
}

async fn all<K: KvStore>(store: &K, s: &mut Session, key: &str) -> Result<String, Box<dyn Error>> {
  run(store, s, ["LRANGE", key, "0", "-1"]).await
}

fn write_act(offset: u64, cmd: &[&[u8]]) -> Action {
  Action::Write(ReplicaWrite {
    offset: Some(offset),
    arg_li: cmd.iter().map(|x| x.to_vec()).collect(),
  })
}

fn block_on<F: Future<Output = TestResult>>(f: F) -> TestResult {
  MockRuntime::new()?.block_on(f)
}

struct ConflictStore {
  inner: MemKvStore,
  fail: Rc<Cell<bool>>,
}

struct ConflictTxn {
  inner: MemKvTxn,
  fail: Rc<Cell<bool>>,
}

impl KvStore for ConflictStore {
  type Txn = ConflictTxn;
  fn epoch(&self) -> Epoch {
    self.inner.epoch()
  }
  fn shard_fence(&self, key: &[u8]) -> KvResult<ShardFence> {
    self.inner.shard_fence(key)
  }
  async fn get(
    &self,
    k: &[u8],
    ts: Option<HlcTs>,
    dl: Option<DeadlineMs>,
  ) -> KvResult<Option<Vec<u8>>> {
    self.inner.get(k, ts, dl).await
  }
  async fn get_versioned(
    &self,
    k: &[u8],
    ts: Option<HlcTs>,
    dl: Option<DeadlineMs>,
  ) -> KvResult<Option<VersionedVal>> {
    self.inner.get_versioned(k, ts, dl).await
  }
  async fn batch_get(
    &self,
    ks: &[&[u8]],
    ts: Option<HlcTs>,
    dl: Option<DeadlineMs>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    self.inner.batch_get(ks, ts, dl).await
  }
  async fn scan_into(
    &self,
    r: &KeyRange,
    ts: Option<HlcTs>,
    out: &mut KvBatch,
    dl: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    self.inner.scan_into(r, ts, out, dl).await
  }
  async fn write_batch(
    &self,
    f: &[ShardFence],
    items: &[WriteItem],
    dl: Option<DeadlineMs>,
  ) -> KvResult<HlcTs> {
    self.inner.write_batch(f, items, dl).await
  }
  async fn delete_range(
    &self,
    f: &[ShardFence],
    start: &[u8],
    end: &[u8],
    dl: Option<DeadlineMs>,
  ) -> KvResult<u64> {
    self.inner.delete_range(f, start, end, dl).await
  }
  async fn begin(&self, dl: Option<DeadlineMs>) -> KvResult<Self::Txn> {
    Ok(ConflictTxn {
      inner: self.inner.begin(dl).await?,
      fail: Rc::clone(&self.fail),
    })
  }
}

impl KvTxn for ConflictTxn {
  fn start_ts(&self) -> HlcTs {
    self.inner.start_ts()
  }
  async fn get(&self, k: &[u8], dl: Option<DeadlineMs>) -> KvResult<Option<Vec<u8>>> {
    self.inner.get(k, dl).await
  }
  async fn batch_get(
    &self,
    ks: &[&[u8]],
    dl: Option<DeadlineMs>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    self.inner.batch_get(ks, dl).await
  }
  async fn scan_into(
    &self,
    r: &KeyRange,
    out: &mut KvBatch,
    dl: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    self.inner.scan_into(r, out, dl).await
  }
  fn put(&mut self, k: Vec<u8>, v: Vec<u8>) -> KvResult<()> {
    self.inner.put(k, v)
  }
  fn put_cond(&mut self, k: Vec<u8>, v: Vec<u8>, c: WriteCond) -> KvResult<()> {
    self.inner.put_cond(k, v, c)
  }
  fn delete(&mut self, k: Vec<u8>) -> KvResult<()> {
    self.inner.delete(k)
  }
  fn delete_cond(&mut self, k: Vec<u8>, c: WriteCond) -> KvResult<()> {
    self.inner.delete_cond(k, c)
  }
  fn set_txn_source(&mut self, src: u64) {
    self.inner.set_txn_source(src);
  }
  async fn lock_keys(
    &mut self,
    ks: &[&[u8]],
    m: LockMode,
    w: LockWaitPolicy,
    dl: Option<DeadlineMs>,
  ) -> KvResult<()> {
    self.inner.lock_keys(ks, m, w, dl).await
  }
  async fn unlock_keys(&mut self, ks: &[&[u8]]) -> KvResult<()> {
    self.inner.unlock_keys(ks).await
  }
  async fn commit(self, f: &[ShardFence], dl: Option<DeadlineMs>) -> KvResult<CommitRes> {
    if self.fail.get() {
      self.inner.rollback().await?;
      return Err(KvErr::Conflict);
    }
    self.inner.commit(f, dl).await
  }
  async fn rollback(self) -> KvResult<()> {
    self.inner.rollback().await
  }
}

#[test]
fn lmove_all_directions_rpoplpush_and_ttl() -> TestResult {
  block_on(async {
    let (store, org) = (MemKvStore::new(), OrgId::new(1));
    let mut s = session(org, 1, false);
    assert_eq!(
      run(&store, &mut s, ["LMOVE", "p:m", "p:d", "LEFT", "RIGHT"]).await?,
      "$-1\r\n"
    );
    assert_eq!(
      run(&store, &mut s, ["RPOPLPUSH", "p:m", "p:d"]).await?,
      "$-1\r\n"
    );
    assert_eq!(run(&store, &mut s, ["EXISTS", "p:d"]).await?, ":0\r\n");

    run(&store, &mut s, ["RPUSH", "p:s", "a", "b", "c", "d"]).await?;
    run(&store, &mut s, ["EXPIRE", "p:s", "300"]).await?;
    assert_eq!(
      run(&store, &mut s, ["LMOVE", "p:s", "p:d", "left", "right"]).await?,
      bulk("a")
    );
    run(&store, &mut s, ["EXPIRE", "p:d", "300"]).await?;
    assert_eq!(
      run(&store, &mut s, ["LMOVE", "p:s", "p:d", "RIGHT", "LEFT"]).await?,
      bulk("d")
    );
    assert_eq!(
      run(&store, &mut s, ["LMOVE", "p:s", "p:d", "LEFT", "LEFT"]).await?,
      bulk("b")
    );
    assert_eq!(
      run(&store, &mut s, ["RPOPLPUSH", "p:s", "p:d"]).await?,
      bulk("c")
    );
    assert_eq!(run(&store, &mut s, ["EXISTS", "p:s"]).await?, ":0\r\n");
    assert_eq!(count_chunks(&store, org, 1, b"p:s").await?, 0);
    assert_eq!(
      all(&store, &mut s, "p:d").await?,
      arr(&["c", "b", "d", "a"])
    );
    assert_ttl(&store, &mut s, "p:d").await?;

    // Remaining source TTL survives partial pop; fresh destination has no TTL.
    run(&store, &mut s, ["RPUSH", "p:s2", "x", "y"]).await?;
    run(&store, &mut s, ["EXPIRE", "p:s2", "300"]).await?;
    assert_eq!(
      run(&store, &mut s, ["LMOVE", "p:s2", "p:d2", "RIGHT", "RIGHT"]).await?,
      bulk("y")
    );
    assert_ttl(&store, &mut s, "p:s2").await?;
    assert_eq!(run(&store, &mut s, ["TTL", "p:d2"]).await?, ":-1\r\n");
    Ok(())
  })
}

#[test]
fn lmove_same_key_rotation_single_multi_and_oversized() -> TestResult {
  block_on(async {
    let (store, org) = (MemKvStore::new(), OrgId::new(2));
    let mut s = session(org, 1, false);

    // Single-element and same-side self moves are read-only no-ops keeping TTL.
    run(&store, &mut s, ["RPUSH", "p:one", "only"]).await?;
    run(&store, &mut s, ["EXPIRE", "p:one", "300"]).await?;
    for cmd in [
      ["LMOVE", "p:one", "p:one", "LEFT", "RIGHT"].as_slice(),
      ["RPOPLPUSH", "p:one", "p:one"].as_slice(),
    ] {
      assert_eq!(run(&store, &mut s, cmd).await?, bulk("only"));
    }
    assert_ttl(&store, &mut s, "p:one").await?;

    run(&store, &mut s, ["RPUSH", "p:rot", "a", "b", "c"]).await?;
    run(&store, &mut s, ["EXPIRE", "p:rot", "300"]).await?;
    assert_eq!(
      run(&store, &mut s, ["LMOVE", "p:rot", "p:rot", "LEFT", "LEFT"]).await?,
      bulk("a")
    );
    assert_eq!(
      run(
        &store,
        &mut s,
        ["LMOVE", "p:rot", "p:rot", "RIGHT", "RIGHT"]
      )
      .await?,
      bulk("c")
    );
    assert_eq!(all(&store, &mut s, "p:rot").await?, arr(&["a", "b", "c"]));
    assert_eq!(
      run(&store, &mut s, ["LMOVE", "p:rot", "p:rot", "LEFT", "RIGHT"]).await?,
      bulk("a")
    );
    assert_eq!(all(&store, &mut s, "p:rot").await?, arr(&["b", "c", "a"]));
    assert_eq!(
      run(&store, &mut s, ["RPOPLPUSH", "p:rot", "p:rot"]).await?,
      bulk("a")
    );
    assert_eq!(all(&store, &mut s, "p:rot").await?, arr(&["a", "b", "c"]));
    assert_ttl(&store, &mut s, "p:rot").await?;

    // Multi-chunk rotation across a full 64-item boundary coalesces back cleanly.
    let mut exp: Vec<String> = (0..CHUNK_MAX * 2).map(|i| format!("e{i}")).collect();
    let mut push = vec!["RPUSH".to_owned(), "p:big".to_owned()];
    push.extend(exp.iter().cloned());
    assert_eq!(run(&store, &mut s, &push).await?, ":128\r\n");
    assert_eq!(count_chunks(&store, org, 1, b"p:big").await?, 2);

    assert_eq!(
      run(&store, &mut s, ["LMOVE", "p:big", "p:big", "LEFT", "RIGHT"]).await?,
      bulk("e0")
    );
    let first = exp.remove(0);
    exp.push(first);
    assert_eq!(count_chunks(&store, org, 1, b"p:big").await?, 3);
    assert_eq!(all(&store, &mut s, "p:big").await?, arr_owned(&exp));

    assert_eq!(
      run(&store, &mut s, ["RPOPLPUSH", "p:big", "p:big"]).await?,
      bulk("e0")
    );
    let last = exp.pop().ok_or("empty expected")?;
    exp.insert(0, last);
    assert_eq!(count_chunks(&store, org, 1, b"p:big").await?, 2);
    assert_eq!(all(&store, &mut s, "p:big").await?, arr_owned(&exp));

    // Oversized head chunk rotates cleanly to tail without merging.
    let giant = "G".repeat(20 * 1024);
    run(&store, &mut s, ["RPUSH", "p:ov", &giant, "n1"]).await?;
    assert_eq!(count_chunks(&store, org, 1, b"p:ov").await?, 2);
    assert_eq!(
      run(&store, &mut s, ["LMOVE", "p:ov", "p:ov", "LEFT", "RIGHT"]).await?,
      bulk(&giant)
    );
    assert_eq!(count_chunks(&store, org, 1, b"p:ov").await?, 2);
    assert_eq!(
      run(&store, &mut s, ["LINDEX", "p:ov", "0"]).await?,
      bulk("n1")
    );
    assert_eq!(
      run(&store, &mut s, ["LINDEX", "p:ov", "1"]).await?,
      bulk(&giant)
    );
    Ok(())
  })
}

#[test]
fn lmpop_second_hit_partial_count_duplicates_and_resp3() -> TestResult {
  block_on(async {
    let (store, org) = (MemKvStore::new(), OrgId::new(3));
    let mut s = session(org, 1, false);
    assert_eq!(
      run(&store, &mut s, ["LMPOP", "2", "p:m1", "p:m2", "LEFT"]).await?,
      "*-1\r\n"
    );
    s.version = RespVersion::Resp3;
    assert_eq!(
      run(&store, &mut s, ["LMPOP", "2", "p:m1", "p:m2", "LEFT"]).await?,
      "_\r\n"
    );
    s.version = RespVersion::Resp2;

    // Second key hits; trailing third key of wrong type is ignored.
    run(&store, &mut s, ["RPUSH", "p:k2", "a", "b", "c"]).await?;
    run(&store, &mut s, ["EXPIRE", "p:k2", "300"]).await?;
    run(&store, &mut s, ["SET", "p:k3", "notalist"]).await?;
    let hit = run(
      &store,
      &mut s,
      ["LMPOP", "3", "p:e", "p:k2", "p:k3", "LEFT"],
    )
    .await?;
    assert_eq!(hit, lmpop_ok("p:k2", &["a"]));
    assert_ttl(&store, &mut s, "p:k2").await?;

    // Partial count with duplicate key drains remaining elements and deletes chunks.
    let drain = run(
      &store,
      &mut s,
      ["LMPOP", "2", "p:k2", "p:k2", "RIGHT", "count", "5"],
    )
    .await?;
    assert_eq!(drain, lmpop_ok("p:k2", &["c", "b"]));
    assert_eq!(run(&store, &mut s, ["EXISTS", "p:k2"]).await?, ":0\r\n");
    assert_eq!(count_chunks(&store, org, 1, b"p:k2").await?, 0);

    // Pop across chunk boundary returns exact order.
    let mut push = vec!["RPUSH".to_owned(), "p:span".to_owned()];
    push.extend((0..70).map(|i| format!("s{i}")));
    run(&store, &mut s, &push).await?;
    let got = run(
      &store,
      &mut s,
      ["LMPOP", "1", "p:span", "LEFT", "COUNT", "66"],
    )
    .await?;
    let exp: Vec<String> = (0..66).map(|i| format!("s{i}")).collect();
    assert_eq!(got, format!("*2\r\n{}{}", bulk("p:span"), arr_owned(&exp)));
    assert_eq!(run(&store, &mut s, ["LLEN", "p:span"]).await?, ":4\r\n");
    Ok(())
  })
}

#[test]
fn wrongtype_syntax_permissions_and_replica_readonly() -> TestResult {
  block_on(async {
    let (store, org) = (MemKvStore::new(), OrgId::new(4));
    let mut s = session(org, 1, false);
    run(&store, &mut s, ["SET", "p:str", "v"]).await?;
    run(&store, &mut s, ["RPUSH", "p:l", "x"]).await?;

    let err_cases: &[(&[&str], &str)] = &[
      (&["LMOVE", "p:l", "p:str", "LEFT", "RIGHT"], WRONGTYPE_ERR),
      (&["RPOPLPUSH", "p:l", "p:str"], WRONGTYPE_ERR),
      (&["LMOVE", "p:str", "p:l", "LEFT", "RIGHT"], WRONGTYPE_ERR),
      (&["LMOVE", "p:miss", "p:str", "LEFT", "RIGHT"], "$-1\r\n"),
      (
        &["LMPOP", "3", "p:miss", "p:str", "p:l", "LEFT"],
        WRONGTYPE_ERR,
      ),
      (&["LMOVE", "p:l", "p:d", "UP", "RIGHT"], SYNTAX_ERR),
      (&["LMOVE", "p:l", "p:d", "LEFT", "DOWN"], SYNTAX_ERR),
      (&["LMOVE", "p:l", "p:d", "LEFT"], SYNTAX_ERR),
      (&["RPOPLPUSH", "p:l"], SYNTAX_ERR),
      (&["LMPOP", "0", "p:l", "LEFT"], NUMKEYS_ERR),
      (&["LMPOP", "-1", "p:l", "LEFT"], NUMKEYS_ERR),
      (&["LMPOP", "abc", "p:l", "LEFT"], INT_ERR),
      (&["LMPOP", "5", "p:l", "LEFT"], NUMKEYS_ARGS_ERR),
      (&["LMPOP", "2", "p:a", "p:b"], SYNTAX_ERR),
      (&["LMPOP", "1", "p:l", "MIDDLE"], SYNTAX_ERR),
      (&["LMPOP", "1", "p:l", "LEFT", "COUNT"], SYNTAX_ERR),
      (&["LMPOP", "1", "p:l", "LEFT", "COUNT", "0"], COUNT_POS_ERR),
      (&["LMPOP", "1", "p:l", "LEFT", "COUNT", "-2"], COUNT_POS_ERR),
      (&["LMPOP", "1", "p:l", "LEFT", "COUNT", "abc"], INT_ERR),
      (
        &["LMPOP", "1", "p:l", "LEFT", "COUNT", "1", "X"],
        SYNTAX_ERR,
      ),
      (&["LMPOP", "1", "p:l", "LEFT", "BOGUS", "1"], SYNTAX_ERR),
      (&["LMOVE", "p:l", "denied:d", "LEFT", "RIGHT"], DENIED_ERR),
      (&["LMOVE", "denied:s", "p:l", "LEFT", "RIGHT"], DENIED_ERR),
      (&["RPOPLPUSH", "p:l", "denied:d"], DENIED_ERR),
      (&["LMPOP", "2", "p:l", "denied:k", "LEFT"], DENIED_ERR),
    ];
    for (cmd, want) in err_cases {
      assert_eq!(run(&store, &mut s, *cmd).await?, *want, "cmd: {cmd:?}");
    }
    assert_eq!(all(&store, &mut s, "p:l").await?, arr(&["x"]));

    let mut ro = session(org, 1, true);
    for cmd in [
      ["LMOVE", "p:l", "p:d", "LEFT", "RIGHT"].as_slice(),
      ["RPOPLPUSH", "p:l", "p:d"].as_slice(),
      ["LMPOP", "1", "p:l", "LEFT"].as_slice(),
    ] {
      assert_eq!(run(&store, &mut ro, cmd).await?, RO_ERR);
    }
    Ok(())
  })
}

#[test]
fn conflict_rollback_and_lua_replica_replay() -> TestResult {
  block_on(async {
    let fail = Rc::new(Cell::new(false));
    let store = ConflictStore {
      inner: MemKvStore::new(),
      fail: Rc::clone(&fail),
    };
    let mut s = session(OrgId::new(5), 1, false);
    run(&store, &mut s, ["RPUSH", "p:src", "a", "b"]).await?;
    run(&store, &mut s, ["RPUSH", "p:dst", "z"]).await?;

    // Failed commits roll back all source and destination mutations atomically.
    fail.set(true);
    for cmd in [
      ["LMOVE", "p:src", "p:dst", "LEFT", "RIGHT"].as_slice(),
      ["RPOPLPUSH", "p:src", "p:dst"].as_slice(),
      ["LMPOP", "1", "p:src", "LEFT", "COUNT", "2"].as_slice(),
      ["LMOVE", "p:src", "p:src", "LEFT", "RIGHT"].as_slice(),
    ] {
      let reply = run(&store, &mut s, cmd).await?;
      assert!(reply.starts_with('-'), "expected error reply, got {reply}");
    }
    fail.set(false);
    assert_eq!(all(&store, &mut s, "p:src").await?, arr(&["a", "b"]));
    assert_eq!(all(&store, &mut s, "p:dst").await?, arr(&["z"]));

    // Lua scripts execute LMOVE, RPOPLPUSH, and LMPOP in one transaction.
    let lua = "local m = redis.call('LMOVE', KEYS[1], KEYS[2], 'LEFT', 'RIGHT'); \
      local r = redis.call('RPOPLPUSH', KEYS[1], KEYS[2]); \
      local p = redis.call('LMPOP', '2', KEYS[1], KEYS[2], 'LEFT', 'COUNT', '2'); \
      return {m, r, p[1], p[2][1], p[2][2]}";
    let got = run(&store, &mut s, ["EVAL", lua, "2", "p:src", "p:dst"]).await?;
    assert_eq!(got, arr(&["a", "b", "p:dst", "b", "z"]));
    assert_eq!(run(&store, &mut s, ["EXISTS", "p:src"]).await?, ":0\r\n");
    assert_eq!(all(&store, &mut s, "p:dst").await?, arr(&["a"]));

    // Replication replays all three ops atomically alongside checkpoint.
    let (repl_store, repl_org) = (MemKvStore::new(), OrgId::new(6));
    let mut rx = Receiver::open(&repl_store, repl_org).await?;
    rx.apply(
      vec![
        Action::FullResync(ReplPos::new([b'c'; 40], 10)),
        Action::Streaming,
      ],
      10,
    )
    .await?;
    rx.apply(
      vec![
        write_act(20, &[b"RPUSH", b"src", b"1", b"2", b"3"]),
        write_act(30, &[b"LMOVE", b"src", b"dst", b"LEFT", b"RIGHT"]),
        write_act(40, &[b"RPOPLPUSH", b"src", b"dst"]),
        write_act(
          50,
          &[b"LMPOP", b"2", b"src", b"dst", b"LEFT", b"COUNT", b"2"],
        ),
      ],
      50,
    )
    .await?;
    let cp = rx.checkpoint().ok_or("missing checkpoint")?;
    assert_eq!(cp.pos.offset, 50);
    assert_eq!(Checkpoint::load(&repl_store, repl_org).await?, Some(cp));

    let mut reader = session(repl_org, cp.generation, true);
    assert_eq!(
      run(&repl_store, &mut reader, ["EXISTS", "src"]).await?,
      ":0\r\n"
    );
    assert_eq!(
      all(&repl_store, &mut reader, "dst").await?,
      arr(&["3", "1"])
    );
    Ok(())
  })
}
