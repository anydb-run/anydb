//! Integration tests for `VK3_35`: `XREAD` and `XREADGROUP`.
//!
//! Tests run through `Session::pipeline` and `replica::Receiver`, matching
//! `tests/vk3_33_stream_test.rs`. Consumer-group tests expect `XADD` / `XDEL`
//! (`VK3_33`) and `XGROUP CREATE` / `XPENDING` / `XINFO GROUPS` (`VK3_34`) to
//! be wired alongside `XREAD` and `XREADGROUP`.

use std::{cell::Cell, error::Error, rc::Rc};

use anydb_base::{DatabaseId, OrgId, UserId};
use anydb_mock_kv::MemKvStore;
use anydb_spi_kv::{
  CommitRes, KeyRange, KvBatch, KvResult, KvStore, KvTxn, LockMode, LockWaitPolicy, ScanStatus,
  ShardFence, VersionedVal, WriteCond, WriteItem,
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

type TestResult = Result<(), Box<dyn Error>>;

const SYNTAX_ERR: &str = "-ERR syntax error\r\n";
const INTEGER_ERR: &str = "-ERR value is not an integer or out of range\r\n";
const NEG_TIMEOUT_ERR: &str = "-ERR timeout is negative\r\n";
const INVALID_ID_ERR: &str = "-ERR Invalid stream ID specified as stream command argument\r\n";
const WRONGTYPE_ERR: &str =
  "-WRONGTYPE Operation against a key holding the wrong kind of value\r\n";
const DENIED_ERR: &str = "-NOPERM access denied\r\n";
const READ_ONLY_ERR: &str = "-READONLY You can't write against a read only replica.\r\n";
const UNBALANCED_XREAD_ERR: &str = "-ERR Unbalanced 'XREAD' list of streams: for each stream key an ID or '$' must be specified.\r\n";
const DOLLAR_GROUP_ERR: &str = "-ERR The $ ID is meaningless in the context of XREADGROUP: you want to read the history of this consumer by specifying a proper ID, or use the > ID to get new messages. The $ ID would just return an empty result set.\r\n";
const NOGROUP_ERR: &str =
  "-NOGROUP No such key or consumer group in XREADGROUP with GROUP option\r\n";

struct WriteCountingStore {
  inner: MemKvStore,
  commits: Rc<Cell<u64>>,
}

struct WriteCountingTxn<T> {
  inner: T,
  commits: Rc<Cell<u64>>,
}

impl WriteCountingStore {
  fn new() -> Self {
    Self {
      inner: MemKvStore::new(),
      commits: Rc::new(Cell::new(0)),
    }
  }

  fn commits(&self) -> u64 {
    self.commits.get()
  }

  fn reset_commits(&self) {
    self.commits.set(0);
  }
}

impl<T: KvTxn> KvTxn for WriteCountingTxn<T> {
  fn start_ts(&self) -> HlcTs {
    self.inner.start_ts()
  }

  fn get(
    &self,
    key: &[u8],
    deadline: Option<DeadlineMs>,
  ) -> impl Future<Output = KvResult<Option<Vec<u8>>>> {
    self.inner.get(key, deadline)
  }

  fn batch_get(
    &self,
    key_li: &[&[u8]],
    deadline: Option<DeadlineMs>,
  ) -> impl Future<Output = KvResult<Vec<Option<Vec<u8>>>>> {
    self.inner.batch_get(key_li, deadline)
  }

  fn scan_into(
    &self,
    range: &KeyRange,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> impl Future<Output = KvResult<ScanStatus>> {
    self.inner.scan_into(range, out, deadline)
  }

  fn put(&mut self, key: Vec<u8>, val: Vec<u8>) -> KvResult<()> {
    self.inner.put(key, val)
  }

  fn put_cond(&mut self, key: Vec<u8>, val: Vec<u8>, cond: WriteCond) -> KvResult<()> {
    self.inner.put_cond(key, val, cond)
  }

  fn delete(&mut self, key: Vec<u8>) -> KvResult<()> {
    self.inner.delete(key)
  }

  fn delete_cond(&mut self, key: Vec<u8>, cond: WriteCond) -> KvResult<()> {
    self.inner.delete_cond(key, cond)
  }

  fn set_txn_source(&mut self, txn_source: u64) {
    self.inner.set_txn_source(txn_source);
  }

  fn lock_keys(
    &mut self,
    key_li: &[&[u8]],
    mode: LockMode,
    wait: LockWaitPolicy,
    deadline: Option<DeadlineMs>,
  ) -> impl Future<Output = KvResult<()>> {
    self.inner.lock_keys(key_li, mode, wait, deadline)
  }

  fn unlock_keys(&mut self, key_li: &[&[u8]]) -> impl Future<Output = KvResult<()>> {
    self.inner.unlock_keys(key_li)
  }

  async fn commit(
    self,
    fence_li: &[ShardFence],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<CommitRes> {
    self.commits.set(self.commits.get() + 1);
    self.inner.commit(fence_li, deadline).await
  }

  fn rollback(self) -> impl Future<Output = KvResult<()>> {
    self.inner.rollback()
  }
}

impl KvStore for WriteCountingStore {
  type Txn = WriteCountingTxn<<MemKvStore as KvStore>::Txn>;

  fn epoch(&self) -> Epoch {
    self.inner.epoch()
  }

  fn shard_fence(&self, key: &[u8]) -> KvResult<ShardFence> {
    self.inner.shard_fence(key)
  }

  fn get(
    &self,
    key: &[u8],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> impl Future<Output = KvResult<Option<Vec<u8>>>> {
    self.inner.get(key, read_ts, deadline)
  }

  fn get_versioned(
    &self,
    key: &[u8],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> impl Future<Output = KvResult<Option<VersionedVal>>> {
    self.inner.get_versioned(key, read_ts, deadline)
  }

  fn batch_get(
    &self,
    key_li: &[&[u8]],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> impl Future<Output = KvResult<Vec<Option<Vec<u8>>>>> {
    self.inner.batch_get(key_li, read_ts, deadline)
  }

  fn scan_into(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> impl Future<Output = KvResult<ScanStatus>> {
    self.inner.scan_into(range, read_ts, out, deadline)
  }

  fn write_batch(
    &self,
    fence_li: &[ShardFence],
    item_li: &[WriteItem],
    deadline: Option<DeadlineMs>,
  ) -> impl Future<Output = KvResult<HlcTs>> {
    self.commits.set(self.commits.get() + 1);
    self.inner.write_batch(fence_li, item_li, deadline)
  }

  fn delete_range(
    &self,
    fence_li: &[ShardFence],
    start: &[u8],
    end: &[u8],
    deadline: Option<DeadlineMs>,
  ) -> impl Future<Output = KvResult<u64>> {
    self.commits.set(self.commits.get() + 1);
    self.inner.delete_range(fence_li, start, end, deadline)
  }

  async fn begin(&self, deadline: Option<DeadlineMs>) -> KvResult<Self::Txn> {
    Ok(WriteCountingTxn {
      inner: self.inner.begin(deadline).await?,
      commits: Rc::clone(&self.commits),
    })
  }
}

fn session(org: OrgId, generation: u64) -> Session {
  Session {
    org,
    resource: DatabaseId::new(1),
    user: UserId::new(1),
    generation,
    db: 0,
    access: Access {
      prefix: b"s:".to_vec(),
      read: true,
      write: true,
      script: true,
      replica: false,
    },
    scripts: ScriptStore::new(),
    version: RespVersion::Resp2,
  }
}

fn replica_session(org: OrgId, generation: u64) -> Session {
  Session {
    org,
    resource: DatabaseId::new(1),
    user: UserId::new(2),
    generation,
    db: 0,
    access: Access {
      read: true,
      write: true,
      replica: true,
      ..Default::default()
    },
    scripts: ScriptStore::new(),
    version: RespVersion::Resp2,
  }
}

async fn run_bytes<K: KvStore>(
  store: &K,
  session: &mut Session,
  raw: &[u8],
) -> Result<Vec<u8>, Box<dyn Error>> {
  let (tx, _rx) = anydb_usage::channel_pair(1);
  let meter = Meter::new(tx.sink());
  let mut out = LocalBufMut::new();
  let abort = AbortSource::new();
  assert_eq!(
    session
      .pipeline(store, &meter, raw, &mut out, &abort.token())
      .await?,
    raw.len()
  );
  Ok(out.as_slice().to_vec())
}

async fn run<K: KvStore>(
  store: &K,
  session: &mut Session,
  raw: &str,
) -> Result<String, Box<dyn Error>> {
  Ok(String::from_utf8(
    run_bytes(store, session, raw.as_bytes()).await?,
  )?)
}

fn resp_cmd(arg_li: &[&[u8]]) -> Vec<u8> {
  let mut out = Vec::new();
  out.push(b'*');
  out.extend_from_slice(arg_li.len().to_string().as_bytes());
  out.extend_from_slice(b"\r\n");
  for arg in arg_li {
    out.push(b'$');
    out.extend_from_slice(arg.len().to_string().as_bytes());
    out.extend_from_slice(b"\r\n");
    out.extend_from_slice(arg);
    out.extend_from_slice(b"\r\n");
  }
  out
}

fn write_act(offset: u64, cmd: &[&[u8]]) -> Action {
  Action::Write(ReplicaWrite {
    offset: Some(offset),
    arg_li: cmd.iter().map(|x| x.to_vec()).collect(),
  })
}

#[test]
fn xread_multi_stream_latest_max_count_and_zero_writes() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = WriteCountingStore::new();
    let mut s = session(OrgId::new(1), 1);

    assert_eq!(
      run(
        &store,
        &mut s,
        "XADD s:a 1-0 k a1\r\n\
         XADD s:a 2-0 k a2\r\n\
         XADD s:a 3-0 k a3\r\n\
         XADD s:b 1-0 k b1\r\n\
         XADD s:b 2-0 k b2\r\n"
      )
      .await?,
      "$3\r\n1-0\r\n$3\r\n2-0\r\n$3\r\n3-0\r\n$3\r\n1-0\r\n$3\r\n2-0\r\n"
    );

    store.reset_commits();
    // Interleaved multi-stream read with per-stream COUNT.
    assert_eq!(
      run(
        &store,
        &mut s,
        "XREAD COUNT 2 STREAMS s:a s:b 0 1-0\r\n\
         XREAD STREAMS s:a s:b $ $\r\n\
         XREAD STREAMS s:a s:missing + 0-0\r\n\
         XREAD COUNT 0 STREAMS s:a 1-0\r\n\
         XREAD STREAMS s:a 18446744073709551615-18446744073709551615\r\n"
      )
      .await?,
      "*2\r\n\
       *2\r\n$3\r\ns:a\r\n*2\r\n\
       *2\r\n$3\r\n1-0\r\n*2\r\n$1\r\nk\r\n$2\r\na1\r\n\
       *2\r\n$3\r\n2-0\r\n*2\r\n$1\r\nk\r\n$2\r\na2\r\n\
       *2\r\n$3\r\ns:b\r\n*1\r\n\
       *2\r\n$3\r\n2-0\r\n*2\r\n$1\r\nk\r\n$2\r\nb2\r\n\
       *-1\r\n\
       *1\r\n*2\r\n$3\r\ns:a\r\n*1\r\n\
       *2\r\n$3\r\n3-0\r\n*2\r\n$1\r\nk\r\n$2\r\na3\r\n\
       *1\r\n*2\r\n$3\r\ns:a\r\n*2\r\n\
       *2\r\n$3\r\n2-0\r\n*2\r\n$1\r\nk\r\n$2\r\na2\r\n\
       *2\r\n$3\r\n3-0\r\n*2\r\n$1\r\nk\r\n$2\r\na3\r\n\
       *-1\r\n"
    );
    // Plain XREAD must never commit any KV writes.
    assert_eq!(store.commits(), 0);

    // RESP3 encodes XREAD replies as a map and empty results as null (`_`).
    s.version = RespVersion::Resp3;
    let r3 = run(
      &store,
      &mut s,
      "XREAD STREAMS s:a 2-0\r\nXREAD STREAMS s:a $\r\n",
    )
    .await?;
    assert!(r3.starts_with("%1\r\n$3\r\ns:a\r\n*1\r\n"));
    assert!(r3.ends_with("_\r\n"));
    assert_eq!(store.commits(), 0);
    TestResult::Ok(())
  })
}

#[test]
fn xread_pagination_syntax_wrongtype_and_acl_matrix() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let mut s = session(OrgId::new(2), 1);

    // More than 256 entries exercise cursor advancement via `last || 0x00`.
    for i in 1..=270_u64 {
      let id = format!("{i}-0");
      let val = format!("v{i}");
      let cmd = resp_cmd(&[b"XADD", b"s:big", id.as_bytes(), b"n", val.as_bytes()]);
      assert_eq!(
        run_bytes(&store, &mut s, &cmd).await?,
        format!("${}\r\n{id}\r\n", id.len()).into_bytes()
      );
    }
    let big = run(&store, &mut s, "XREAD STREAMS s:big 0-0\r\n").await?;
    assert!(big.contains("*270\r\n"));
    assert!(big.contains("270-0"));

    // Illegal combinations, duplicate options, unbalanced lists, and invalid IDs.
    assert_eq!(
      run(
        &store,
        &mut s,
        "XREAD STREAMS s:a\r\n\
         XREAD STREAMS s:a s:b 0-0\r\n\
         XREAD GROUP g c STREAMS s:a 0-0\r\n\
         XREAD NOACK STREAMS s:a 0-0\r\n\
         XREAD COUNT 1 COUNT 2 STREAMS s:a 0-0\r\n\
         XREAD BLOCK 10 BLOCK 20 STREAMS s:a 0-0\r\n\
         XREAD BLOCK -1 STREAMS s:a 0-0\r\n\
         XREAD COUNT abc STREAMS s:a 0-0\r\n\
         XREAD STREAMS s:a >\r\n\
         XREAD STREAMS s:a 00-1\r\n\
         XREADGROUP STREAMS s:a >\r\n\
         XREADGROUP GROUP g c STREAMS s:a\r\n\
         XREADGROUP GROUP g c GROUP g2 c2 STREAMS s:a >\r\n\
         XREADGROUP GROUP g c NOACK NOACK STREAMS s:a >\r\n\
         XREADGROUP GROUP g c STREAMS s:a $\r\n\
         XREADGROUP GROUP g c STREAMS s:a +\r\n\
         XREADGROUP GROUP g c STREAMS s:missing >\r\n"
      )
      .await?,
      format!(
        "{SYNTAX_ERR}{UNBALANCED_XREAD_ERR}{SYNTAX_ERR}{SYNTAX_ERR}\
         {SYNTAX_ERR}{SYNTAX_ERR}{NEG_TIMEOUT_ERR}{INTEGER_ERR}{INVALID_ID_ERR}{INVALID_ID_ERR}\
         {SYNTAX_ERR}{SYNTAX_ERR}{SYNTAX_ERR}{SYNTAX_ERR}\
         {DOLLAR_GROUP_ERR}{INVALID_ID_ERR}{NOGROUP_ERR}"
      )
    );

    // WRONGTYPE and ACL prefix enforcement.
    assert_eq!(
      run(
        &store,
        &mut s,
        "SET s:str val\r\nXREAD STREAMS s:str 0-0\r\n"
      )
      .await?,
      format!("+OK\r\n{WRONGTYPE_ERR}")
    );
    assert_eq!(
      run(&store, &mut s, "XREAD STREAMS other:k 0-0\r\n").await?,
      DENIED_ERR
    );
    let mut ro = replica_session(OrgId::new(2), 1);
    assert_eq!(
      run(&store, &mut ro, "XREADGROUP GROUP g c STREAMS s:big >\r\n").await?,
      READ_ONLY_ERR
    );
    TestResult::Ok(())
  })
}

#[test]
fn xreadgroup_delivery_history_noack_duplicate_streams_and_groups() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let mut s = session(OrgId::new(3), 1);

    assert_eq!(
      run(
        &store,
        &mut s,
        "XADD s:ev 1-0 m a\r\n\
         XADD s:ev 2-0 m b\r\n\
         XADD s:ev 3-0 m c\r\n\
         XGROUP CREATE s:ev g1 0\r\n\
         XGROUP CREATE s:ev g2 0\r\n"
      )
      .await?,
      "$3\r\n1-0\r\n$3\r\n2-0\r\n$3\r\n3-0\r\n+OK\r\n+OK\r\n"
    );

    // Duplicate stream keys in one XREADGROUP must advance sequentially without double PEL.
    let dup = run(
      &store,
      &mut s,
      "XREADGROUP GROUP g1 c1 COUNT 1 STREAMS s:ev s:ev > >\r\n",
    )
    .await?;
    assert!(dup.contains("1-0"));
    assert!(dup.contains("2-0"));
    let pend_g1 = run(&store, &mut s, "XPENDING s:ev g1\r\n").await?;
    assert!(pend_g1.starts_with("*4\r\n:2\r\n$3\r\n1-0\r\n$3\r\n2-0\r\n"));

    // History re-read returns consumer's own pending entries without duplicating PEL records.
    let hist_c1 = run(
      &store,
      &mut s,
      "XREADGROUP GROUP g1 c1 STREAMS s:ev 0-0\r\n",
    )
    .await?;
    assert!(hist_c1.contains("1-0"));
    assert!(hist_c1.contains("2-0"));
    let hist_c2 = run(
      &store,
      &mut s,
      "XREADGROUP GROUP g1 c2 STREAMS s:ev 0-0\r\n",
    )
    .await?;
    assert_eq!(hist_c2, "*1\r\n*2\r\n$4\r\ns:ev\r\n*0\r\n");
    let pend_after = run(&store, &mut s, "XPENDING s:ev g1\r\n").await?;
    assert!(pend_after.starts_with("*4\r\n:2\r\n$3\r\n1-0\r\n$3\r\n2-0\r\n"));

    // Duplicate `> ... 0-0` in one XREADGROUP sees buffered deliveries immediately,
    // and rewinding last_id re-delivers an already-pending entry to the new consumer
    // without double-counting the group PEL length.
    assert_eq!(
      run(
        &store,
        &mut s,
        "XADD s:dup 1-0 m x\r\nXGROUP CREATE s:dup grp 0\r\n"
      )
      .await?,
      "$3\r\n1-0\r\n+OK\r\n"
    );
    let same_cmd = run(
      &store,
      &mut s,
      "XREADGROUP GROUP grp c1 STREAMS s:dup s:dup > 0-0\r\n",
    )
    .await?;
    assert_eq!(
      same_cmd,
      "*2\r\n\
       *2\r\n$5\r\ns:dup\r\n*1\r\n*2\r\n$3\r\n1-0\r\n*2\r\n$1\r\nm\r\n$1\r\nx\r\n\
       *2\r\n$5\r\ns:dup\r\n*1\r\n*2\r\n$3\r\n1-0\r\n*2\r\n$1\r\nm\r\n$1\r\nx\r\n"
    );
    assert_eq!(
      run(&store, &mut s, "XGROUP SETID s:dup grp 0\r\n").await?,
      "+OK\r\n"
    );
    let redeliv = run(
      &store,
      &mut s,
      "XREADGROUP GROUP grp c2 STREAMS s:dup >\r\n",
    )
    .await?;
    assert!(redeliv.contains("1-0"));
    let redeliv_pend = run(&store, &mut s, "XPENDING s:dup grp\r\n").await?;
    assert!(redeliv_pend.starts_with("*4\r\n:1\r\n$3\r\n1-0\r\n$3\r\n1-0\r\n"));
    assert!(redeliv_pend.contains("$2\r\nc2\r\n"));
    assert_eq!(
      run(
        &store,
        &mut s,
        "XREADGROUP GROUP grp c1 STREAMS s:dup 0-0\r\n"
      )
      .await?,
      "*1\r\n*2\r\n$5\r\ns:dup\r\n*0\r\n"
    );
    let c2_hist = run(
      &store,
      &mut s,
      "XREADGROUP GROUP grp c2 STREAMS s:dup 0-0\r\n",
    )
    .await?;
    assert!(c2_hist.contains("1-0"));

    // NOACK advances progress without adding to PEL.
    let noack = run(
      &store,
      &mut s,
      "XREADGROUP GROUP g1 c1 NOACK STREAMS s:ev >\r\n",
    )
    .await?;
    assert!(noack.contains("3-0"));
    let pend_noack = run(&store, &mut s, "XPENDING s:ev g1\r\n").await?;
    assert!(pend_noack.starts_with("*4\r\n:2\r\n$3\r\n1-0\r\n$3\r\n2-0\r\n"));

    // Second consumer group g2 reads independently from 0.
    let g2_read = run(&store, &mut s, "XREADGROUP GROUP g2 w1 STREAMS s:ev >\r\n").await?;
    assert!(g2_read.contains("1-0"));
    assert!(g2_read.contains("2-0"));
    assert!(g2_read.contains("3-0"));
    let pend_g2 = run(&store, &mut s, "XPENDING s:ev g2\r\n").await?;
    assert!(pend_g2.starts_with("*4\r\n:3\r\n$3\r\n1-0\r\n$3\r\n3-0\r\n"));

    // Deleting a pending entry causes history re-read to return null fields.
    assert_eq!(run(&store, &mut s, "XDEL s:ev 1-0\r\n").await?, ":1\r\n");
    let hist_del = run(
      &store,
      &mut s,
      "XREADGROUP GROUP g1 c1 COUNT 1 STREAMS s:ev 0-0\r\n",
    )
    .await?;
    assert_eq!(
      hist_del,
      "*1\r\n*2\r\n$4\r\ns:ev\r\n*1\r\n*2\r\n$3\r\n1-0\r\n$-1\r\n"
    );
    TestResult::Ok(())
  })
}

#[test]
fn xread_block_timeout_script_nonblocking_and_replica_replay() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let mut s = session(OrgId::new(4), 1);

    // Lua scripts must never block on BLOCK option; RESP2 maps Lua `false` to `$-1\r\n`.
    let lua_read = b"return redis.call('XREAD', 'BLOCK', '5000', 'STREAMS', KEYS[1], '$')";
    assert_eq!(
      run_bytes(
        &store,
        &mut s,
        &resp_cmd(&[b"EVAL", lua_read, b"1", b"s:wait"])
      )
      .await?,
      b"$-1\r\n"
    );

    // Short BLOCK timeout returns null array without hanging or committing.
    let timed = run(&store, &mut s, "XREAD BLOCK 10 STREAMS s:wait $\r\n").await?;
    assert_eq!(timed, "*-1\r\n");

    // Replica replay commits group delivery state atomically with checkpoint.
    let org = OrgId::new(5);
    let pos = ReplPos::new([b'a'; 40], 10);
    let mut rx = Receiver::open(&store, org).await?;
    rx.apply(vec![Action::FullResync(pos), Action::Streaming], 10)
      .await?;
    rx.apply(
      vec![
        write_act(20, &[b"XADD", b"ev", b"10-0", b"k", b"v1"]),
        write_act(40, &[b"XADD", b"ev", b"20-0", b"k", b"v2"]),
        write_act(60, &[b"XGROUP", b"CREATE", b"ev", b"grp", b"0"]),
        write_act(
          80,
          &[
            b"XREADGROUP",
            b"GROUP",
            b"grp",
            b"c1",
            b"COUNT",
            b"1",
            b"STREAMS",
            b"ev",
            b">",
          ],
        ),
      ],
      80,
    )
    .await?;
    let ckpt = Checkpoint::load(&store, org)
      .await?
      .ok_or("missing checkpoint")?;
    assert_eq!(ckpt.pos.offset, 80);

    // Failed replay batch rolls back both data and checkpoint atomically.
    let mut rx2 = Receiver::open(&store, org).await?;
    assert!(
      rx2
        .apply(
          vec![
            Action::Continue(None),
            write_act(100, &[b"XADD", b"ev", b"30-0", b"k", b"v3"]),
            write_act(
              120,
              &[
                b"XREADGROUP",
                b"GROUP",
                b"missing",
                b"c1",
                b"STREAMS",
                b"ev",
                b">",
              ],
            ),
          ],
          120,
        )
        .await
        .is_err()
    );
    assert_eq!(Checkpoint::load(&store, org).await?, Some(ckpt));
    let mut reader = replica_session(org, ckpt.generation);
    assert_eq!(run(&store, &mut reader, "XLEN ev\r\n").await?, ":2\r\n");
    TestResult::Ok(())
  })
}
