//! Integration tests for Wave-3 item 11: Valkey TTL 1PC colocation routing,
//! `MGET`/`MSET` batch fast paths, and `wire.rs` pipelined batching + shrink.

use core::cell::{Cell, RefCell};
use std::{error::Error, rc::Rc};

use anydb_base::{DatabaseId, OrgId, UserId, now_ms};
use anydb_ddl::{VALKEY_SPACE_IDENTITY, ValkeyDbHead, valkey_meta_key};
use anydb_mock_kv::{MemKvStore, MemKvTxn};
use anydb_spi_kv::{
  CommitRes, KeyRange, KvBatch, KvErr, KvResult, KvStore, KvTxn, LockMode, LockWaitPolicy,
  ScanStatus, ShardFence, VersionedVal, WriteCond, WriteItem,
};
use anydb_spi_type::{DeadlineMs, Epoch, HlcTs, NodeId, ShardId, colocation_shard_slice};
use anydb_usage::channel_pair;
use anydb_valkey_engine::{
  Access, ExpireReclaimCfg, Meter, PipelineOutcome, PipelineState, ReplySink, ScanCursors, Session,
  encode_index_key, reclaim_db_expired,
  tx::{TxLimits, TxState},
};
use anydb_valkey_lua::ScriptStore;
use anydb_valkey_proto::RespVersion;
use hio::MockRuntime;
use hio_buf::LocalBufMut;
use hio_sync::AbortSource;
use ihash::{HashSet, HashSetExt, fnv1a64};

type TestResult = Result<(), Box<dyn Error>>;

const OK: &[u8] = b"+OK\r\n";
const QUEUED: &[u8] = b"+QUEUED\r\n";
const SHARD_COUNT: u64 = 16;

#[derive(Clone)]
struct ShardedCountKv {
  inner: MemKvStore,
  begins: Rc<Cell<usize>>,
  gets: Rc<Cell<usize>>,
  batch_gets: Rc<Cell<usize>>,
  batch_get_fasts: Rc<Cell<usize>>,
  write_batches: Rc<Cell<usize>>,
  last_fences: Rc<RefCell<Vec<ShardFence>>>,
  max_fences: Rc<Cell<usize>>,
}

struct ShardedCountTxn {
  inner: MemKvTxn,
  last_fences: Rc<RefCell<Vec<ShardFence>>>,
  max_fences: Rc<Cell<usize>>,
}

impl ShardedCountKv {
  fn new() -> Self {
    Self {
      inner: MemKvStore::new(),
      begins: Rc::new(Cell::new(0)),
      gets: Rc::new(Cell::new(0)),
      batch_gets: Rc::new(Cell::new(0)),
      batch_get_fasts: Rc::new(Cell::new(0)),
      write_batches: Rc::new(Cell::new(0)),
      last_fences: Rc::new(RefCell::new(Vec::new())),
      max_fences: Rc::new(Cell::new(0)),
    }
  }

  fn reset(&self) {
    self.begins.set(0);
    self.gets.set(0);
    self.batch_gets.set(0);
    self.batch_get_fasts.set(0);
    self.write_batches.set(0);
    self.last_fences.borrow_mut().clear();
    self.max_fences.set(0);
  }
}

fn shard_fence_for(key: &[u8], epoch: Epoch) -> KvResult<ShardFence> {
  let slice = colocation_shard_slice(key).map_err(|err| KvErr::Internal(err.to_string().into()))?;
  let shard = ShardId::new(fnv1a64(slice) % SHARD_COUNT);
  Ok(ShardFence::new(shard, NodeId::new(1), epoch))
}

impl KvStore for ShardedCountKv {
  type Txn = ShardedCountTxn;

  fn epoch(&self) -> Epoch {
    self.inner.epoch()
  }

  fn shard_fence(&self, key: &[u8]) -> KvResult<ShardFence> {
    shard_fence_for(key, self.inner.epoch())
  }

  async fn get(
    &self,
    key: &[u8],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Option<Vec<u8>>> {
    self.gets.set(self.gets.get() + 1);
    self.inner.get(key, read_ts, deadline).await
  }

  async fn get_versioned(
    &self,
    key: &[u8],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Option<VersionedVal>> {
    self.inner.get_versioned(key, read_ts, deadline).await
  }

  async fn batch_get(
    &self,
    key_li: &[&[u8]],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    self.batch_gets.set(self.batch_gets.get() + 1);
    self.inner.batch_get(key_li, read_ts, deadline).await
  }

  async fn batch_get_unpinned_fast(
    &self,
    key_li: &[&[u8]],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    self.batch_get_fasts.set(self.batch_get_fasts.get() + 1);
    self.inner.batch_get(key_li, None, deadline).await
  }

  async fn scan_into(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    self.inner.scan_into(range, read_ts, out, deadline).await
  }

  async fn write_batch(
    &self,
    fence_li: &[ShardFence],
    item_li: &[WriteItem],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<HlcTs> {
    self.write_batches.set(self.write_batches.get() + 1);
    *self.last_fences.borrow_mut() = fence_li.to_vec();
    self
      .max_fences
      .set(self.max_fences.get().max(fence_li.len()));
    let inner_fence = self.inner.shard_fence(b"k")?;
    self
      .inner
      .write_batch(&[inner_fence], item_li, deadline)
      .await
  }

  async fn delete_range(
    &self,
    fence_li: &[ShardFence],
    start: &[u8],
    end: &[u8],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<u64> {
    let inner_fence = self.inner.shard_fence(start)?;
    let _ = fence_li;
    self
      .inner
      .delete_range(&[inner_fence], start, end, deadline)
      .await
  }

  async fn begin(&self, deadline: Option<DeadlineMs>) -> KvResult<Self::Txn> {
    self.begins.set(self.begins.get() + 1);
    Ok(ShardedCountTxn {
      inner: self.inner.begin(deadline).await?,
      last_fences: Rc::clone(&self.last_fences),
      max_fences: Rc::clone(&self.max_fences),
    })
  }
}

impl KvTxn for ShardedCountTxn {
  fn start_ts(&self) -> HlcTs {
    self.inner.start_ts()
  }

  async fn get(&self, key: &[u8], deadline: Option<DeadlineMs>) -> KvResult<Option<Vec<u8>>> {
    self.inner.get(key, deadline).await
  }

  async fn batch_get(
    &self,
    key_li: &[&[u8]],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    self.inner.batch_get(key_li, deadline).await
  }

  async fn scan_into(
    &self,
    range: &KeyRange,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    self.inner.scan_into(range, out, deadline).await
  }

  fn put(&mut self, key: Vec<u8>, value: Vec<u8>) -> KvResult<()> {
    self.inner.put(key, value)
  }

  fn put_cond(&mut self, key: Vec<u8>, value: Vec<u8>, cond: WriteCond) -> KvResult<()> {
    self.inner.put_cond(key, value, cond)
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

  async fn lock_keys(
    &mut self,
    key_li: &[&[u8]],
    mode: LockMode,
    wait: LockWaitPolicy,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<()> {
    self.inner.lock_keys(key_li, mode, wait, deadline).await
  }

  async fn unlock_keys(&mut self, key_li: &[&[u8]]) -> KvResult<()> {
    self.inner.unlock_keys(key_li).await
  }

  async fn commit(
    self,
    fence_li: &[ShardFence],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<CommitRes> {
    *self.last_fences.borrow_mut() = fence_li.to_vec();
    self
      .max_fences
      .set(self.max_fences.get().max(fence_li.len()));
    let dummy_mem = MemKvStore::new();
    let inner_fence = dummy_mem.shard_fence(b"k")?;
    self.inner.commit(&[inner_fence], deadline).await
  }

  async fn rollback(self) -> KvResult<()> {
    self.inner.rollback().await
  }
}

struct ClientSess {
  sess: Session,
  tx: TxState,
  cursors: ScanCursors,
}

impl ClientSess {
  fn new(org: u64, version: RespVersion) -> Self {
    Self {
      sess: Session {
        org: OrgId::new(org),
        resource: DatabaseId::new(1),
        user: UserId::new(1),
        generation: 1,
        db: 0,
        access: Access {
          prefix: b"p:".to_vec(),
          read: true,
          write: true,
          script: true,
          replica: false,
        },
        scripts: ScriptStore::new(),
        version,
      },
      tx: TxState::new(),
      cursors: ScanCursors::new(),
    }
  }
}

fn resp_cmd(parts: &[&[u8]]) -> Vec<u8> {
  let mut out = format!("*{}\r\n", parts.len()).into_bytes();
  for part in parts {
    out.extend_from_slice(format!("${}\r\n", part.len()).as_bytes());
    out.extend_from_slice(part);
    out.extend_from_slice(b"\r\n");
  }
  out
}

async fn run_parts<K: KvStore>(
  store: &K,
  cs: &mut ClientSess,
  parts: &[&[u8]],
) -> Result<Vec<u8>, Box<dyn Error>> {
  let raw = resp_cmd(parts);
  run_raw(store, cs, &raw).await
}

async fn run_raw<K: KvStore>(
  store: &K,
  cs: &mut ClientSess,
  raw: &[u8],
) -> Result<Vec<u8>, Box<dyn Error>> {
  let (tx, _rx) = channel_pair(4);
  let meter = Meter::new(tx.sink());
  let abort = AbortSource::new().token();
  let limits = TxLimits::default();
  let mut out = LocalBufMut::new();
  let mut sink = ReplySink {
    out: &mut out,
    max_output: usize::MAX,
  };
  let mut state = PipelineState {
    cursors: &mut cs.cursors,
    tx: &mut cs.tx,
    limits: &limits,
    abort: &abort,
  };
  let outcome = cs
    .sess
    .pipeline_with_state(store, &meter, raw, &mut sink, &mut state)
    .await?;
  let PipelineOutcome::Consumed(used) = outcome else {
    return Err("unexpected oversize reply".into());
  };
  assert_eq!(used, raw.len());
  Ok(out.as_slice().to_vec())
}

#[test]
fn ttl_writes_and_collection_subkeys_route_to_single_shard_1pc() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = ShardedCountKv::new();
    let head = ValkeyDbHead::new(OrgId::new(1), 1, VALKEY_SPACE_IDENTITY, 0);

    // Every raw key's meta_key, subkey, and expiry index_key must share one shard fence.
    let mut distinct_shards = HashSet::new();
    for idx in 0..100_u32 {
      let raw = format!("p:ttl_key_{idx}");
      let mk = valkey_meta_key(head, fnv1a64(raw.as_bytes()).to_be_bytes(), raw.as_bytes());
      let mut sub = mk.clone();
      sub.push(b'H');
      sub.extend_from_slice(&(u128::from(idx) + 1).to_le_bytes());
      sub.extend_from_slice(b"field_x");
      let ik = encode_index_key(&mk, 1_700_000_000_000 + u64::from(idx) * 1_000)?;
      assert_eq!(
        colocation_shard_slice(&mk)?,
        colocation_shard_slice(&ik)?,
        "meta and index must share anchor"
      );
      assert_eq!(
        colocation_shard_slice(&mk)?,
        colocation_shard_slice(&sub)?,
        "meta and subkey must share anchor"
      );
      let f_mk = store.shard_fence(&mk)?;
      let f_sub = store.shard_fence(&sub)?;
      let f_ik = store.shard_fence(&ik)?;
      assert_eq!(f_mk.shard, f_ik.shard);
      assert_eq!(f_mk.shard, f_sub.shard);
      distinct_shards.insert(f_mk.shard);
    }
    assert!(
      distinct_shards.len() > 8,
      "keys should distribute across shards"
    );

    // End-to-end TTL fastpath and Batch TTL commands emit exactly 1 ShardFence (1PC).
    let mut cs = ClientSess::new(1, RespVersion::Resp2);
    let future_ms = now_ms() + 60_000;
    let future_s = future_ms.to_string();
    for idx in 0..24_u32 {
      let key = format!("p:ttl:{idx}");
      store.reset();
      assert_eq!(
        run_parts(
          &store,
          &mut cs,
          &[b"SET", key.as_bytes(), b"val", b"PXAT", future_s.as_bytes()],
        )
        .await?,
        OK
      );
      assert_eq!(store.begins.get(), 0);
      assert_eq!(store.max_fences.get(), 1, "SET PXAT must use 1PC");

      store.reset();
      assert_eq!(
        run_parts(&store, &mut cs, &[b"EXPIRE", key.as_bytes(), b"120"]).await?,
        b":1\r\n"
      );
      assert_eq!(store.max_fences.get(), 1, "EXPIRE must use 1PC");

      store.reset();
      assert_eq!(
        run_parts(&store, &mut cs, &[b"PERSIST", key.as_bytes()]).await?,
        b":1\r\n"
      );
      assert_eq!(store.max_fences.get(), 1, "PERSIST must use 1PC");

      store.reset();
      assert_eq!(
        run_parts(&store, &mut cs, &[b"EXPIRE", key.as_bytes(), b"30"]).await?,
        b":1\r\n"
      );
      assert_eq!(store.max_fences.get(), 1);

      store.reset();
      assert_eq!(
        run_parts(&store, &mut cs, &[b"DEL", key.as_bytes()]).await?,
        b":1\r\n"
      );
      assert_eq!(store.begins.get(), 0);
      assert_eq!(store.max_fences.get(), 1, "DEL with TTL must use 1PC");
    }

    // Collection + key-level TTL also stays 1PC and expire_index reclaim still sweeps.
    store.reset();
    assert_eq!(
      run_parts(
        &store,
        &mut cs,
        &[b"HSET", b"p:hcol", b"f1", b"v1", b"f2", b"v2"]
      )
      .await?,
      b":2\r\n"
    );
    assert_eq!(store.max_fences.get(), 1);
    store.reset();
    let short_deadline = now_ms() + 100;
    let short_str = short_deadline.to_string();
    assert_eq!(
      run_parts(
        &store,
        &mut cs,
        &[b"PEXPIREAT", b"p:hcol", short_str.as_bytes()],
      )
      .await?,
      b":1\r\n"
    );
    assert_eq!(store.max_fences.get(), 1);

    let reclaim = reclaim_db_expired(
      &store,
      head,
      short_deadline + 5_000,
      ExpireReclaimCfg::default(),
    )
    .await?;
    assert_eq!(reclaim.deleted_entities, 1);
    assert_eq!(
      run_parts(&store, &mut cs, &[b"EXISTS", b"p:hcol"]).await?,
      b":0\r\n"
    );
    TestResult::Ok(())
  })
}

#[test]
fn mget_and_mset_fastpaths_preserve_atomicity_ttl_watch_and_errors() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = ShardedCountKv::new();
    for version in [RespVersion::Resp2, RespVersion::Resp3] {
      let org = if version == RespVersion::Resp2 {
        20
      } else {
        21
      };
      let mut cs = ClientSess::new(org, version);
      let mut other = ClientSess::new(org, version);

      // Seed one key with a TTL and one hash key to check TTL clear & non-string nil.
      assert_eq!(
        run_parts(&store, &mut cs, &[b"SET", b"p:ttl_k", b"old", b"EX", b"60"]).await?,
        OK
      );
      assert_eq!(
        run_parts(&store, &mut cs, &[b"HSET", b"p:hash_k", b"f", b"v"]).await?,
        b":1\r\n"
      );
      assert_eq!(
        run_parts(
          &store,
          &mut cs,
          &[b"SET", b"p:exp_k", b"gone", b"PXAT", b"1"]
        )
        .await?,
        OK
      );

      // MSET fastpath: zero begins, 1 write_batch, duplicate last-wins, clears TTL.
      store.reset();
      assert_eq!(
        run_parts(
          &store,
          &mut cs,
          &[
            b"MSET", b"p:ttl_k", b"first", b"p:k2", b"v2", b"p:ttl_k", b"new"
          ],
        )
        .await?,
        OK
      );
      assert_eq!(store.begins.get(), 0);
      assert_eq!(store.write_batches.get(), 1);
      assert_eq!(
        run_parts(&store, &mut cs, &[b"PTTL", b"p:ttl_k"]).await?,
        b":-1\r\n"
      );

      // Reclaim on the DB cleans stale expiry index for p:ttl_k without deleting p:ttl_k.
      let head = ValkeyDbHead::new(OrgId::new(org), 1, VALKEY_SPACE_IDENTITY, 0);
      let reclaim = reclaim_db_expired(
        &store,
        head,
        now_ms() + 120_000,
        ExpireReclaimCfg::default(),
      )
      .await?;
      assert_eq!(reclaim.deleted_entities, 0);
      assert_eq!(reclaim.stale_index, 1);

      // MGET fastpath: zero begins, 1 batch_get_unpinned_fast, handles nil/expired/hash.
      store.reset();
      let got = run_parts(
        &store,
        &mut cs,
        &[
          b"MGET",
          b"p:ttl_k",
          b"p:missing",
          b"p:exp_k",
          b"p:hash_k",
          b"p:k2",
        ],
      )
      .await?;
      assert_eq!(got, b"*5\r\n$3\r\nnew\r\n$-1\r\n$-1\r\n$-1\r\n$2\r\nv2\r\n");
      assert_eq!(store.begins.get(), 0);
      assert_eq!(store.gets.get(), 0);
      assert_eq!(store.batch_get_fasts.get(), 1);

      // Validation errors reject before any KV read or write.
      store.reset();
      assert_eq!(
        run_parts(&store, &mut cs, &[b"MGET", b"p:k2", b"other:k"]).await?,
        b"-NOPERM access denied\r\n"
      );
      assert_eq!(
        run_parts(&store, &mut cs, &[b"MSET", b"p:k2", b"x", b"other:k", b"y"]).await?,
        b"-NOPERM access denied\r\n"
      );
      assert_eq!(
        run_parts(&store, &mut cs, &[b"MSET", b"p:k2", b"x", b"p:odd"]).await?,
        b"-ERR syntax error\r\n"
      );
      cs.sess.access.replica = true;
      assert_eq!(
        run_parts(&store, &mut cs, &[b"MSET", b"p:k2", b"ro"]).await?,
        b"-READONLY You can't write against a read only replica.\r\n"
      );
      cs.sess.access.replica = false;
      assert_eq!(
        (
          store.begins.get(),
          store.batch_get_fasts.get(),
          store.write_batches.get(),
        ),
        (0, 0, 0)
      );

      // WATCH is invalidated when fastpath MSET updates a watched key.
      assert_eq!(
        run_parts(&store, &mut other, &[b"WATCH", b"p:k2"]).await?,
        OK
      );
      assert_eq!(run_parts(&store, &mut other, &[b"MULTI"]).await?, OK);
      assert_eq!(
        run_parts(&store, &mut other, &[b"SET", b"p:guard", b"1"]).await?,
        QUEUED
      );
      store.reset();
      assert_eq!(
        run_parts(&store, &mut cs, &[b"MSET", b"p:k2", b"mutated"]).await?,
        OK
      );
      assert_eq!(store.begins.get(), 0);
      let expected_exec = match version {
        RespVersion::Resp2 => b"*-1\r\n".as_slice(),
        RespVersion::Resp3 => b"_\r\n".as_slice(),
      };
      assert_eq!(
        run_parts(&store, &mut other, &[b"EXEC"]).await?,
        expected_exec
      );
      assert_eq!(
        run_parts(&store, &mut cs, &[b"GET", b"p:guard"]).await?,
        b"$-1\r\n"
      );

      // MULTI/EXEC still queues and executes MGET/MSET inside a single Batch.
      store.reset();
      assert_eq!(run_parts(&store, &mut cs, &[b"MULTI"]).await?, OK);
      assert_eq!(
        run_parts(&store, &mut cs, &[b"MSET", b"p:tx1", b"a", b"p:tx2", b"b"]).await?,
        QUEUED
      );
      assert_eq!(
        run_parts(&store, &mut cs, &[b"MGET", b"p:tx1", b"p:tx2"]).await?,
        QUEUED
      );
      assert_eq!(
        run_parts(&store, &mut cs, &[b"EXEC"]).await?,
        b"*2\r\n+OK\r\n*2\r\n$1\r\na\r\n$1\r\nb\r\n"
      );
      assert_eq!(store.begins.get(), 1);
    }

    // Oversize MGET/MSET reply aborts without mutating KV.
    let mut cs = ClientSess::new(22, RespVersion::Resp2);
    assert_eq!(
      run_parts(&store, &mut cs, &[b"SET", b"p:ov", b"abcdef"]).await?,
      OK
    );
    let (tx, _rx) = channel_pair(1);
    let meter = Meter::new(tx.sink());
    let abort = AbortSource::new().token();
    let limits = TxLimits::default();
    let mut out = LocalBufMut::new();
    let mut sink = ReplySink {
      out: &mut out,
      max_output: 4,
    };
    let mut state = PipelineState {
      cursors: &mut cs.cursors,
      tx: &mut cs.tx,
      limits: &limits,
      abort: &abort,
    };
    store.reset();
    let res = cs
      .sess
      .pipeline_with_state(&store, &meter, b"MSET p:ov z\r\n", &mut sink, &mut state)
      .await?;
    assert!(matches!(res, PipelineOutcome::Oversize));
    assert_eq!(store.write_batches.get(), 0);
    assert_eq!(
      run_parts(&store, &mut cs, &[b"GET", b"p:ov"]).await?,
      b"$6\r\nabcdef\r\n"
    );
    TestResult::Ok(())
  })
}
