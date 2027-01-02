//! Regression tests for W3-A Batch 1 (`GV6_31`, `GV6_32`, `GV6_33`, `GV7_01`, `GV7_02`, `GV7_15`, `GV7_18`, `FD2_45`).

use core::{future::Future, str};
use std::{error::Error, thread, time::Duration};

use anydb_base::{DatabaseId, OrgId, UserId, now_ms, update_wall_clock};
use anydb_ddl::{SYS_VALKEY_DOMAIN_PREFIX, VALKEY_SPACE_IDENTITY, ValkeyDbHead};
use anydb_mock_kv::{MemKvStore, MemKvTxn};
use anydb_spi_kv::{
  CommitRes, KeyRange, KvBatch, KvPair, KvResult, KvStore, KvTxn, LockMode, LockWaitPolicy,
  ScanStatus, ShardFence, VersionedVal, WriteCond, WriteItem, WriteOp,
};
use anydb_spi_type::{DeadlineMs, Epoch, HlcTs};
use anydb_valkey_engine::{
  Access, ExpireReclaimCfg, ExpireReclaimReq, Meter, Session, reclaim_db_expired_with,
  replica::{
    GenerationTracker, ReaderBoard, Receiver, ReclaimBlock, ReclaimCfg, list_generation_info,
    reader_key, reclaim_generation,
  },
};
use anydb_valkey_lua::ScriptStore;
use anydb_valkey_repl::{
  PathHashPath, ReplPos, ReplicaAction as Action, ReplicaApply, SnapshotEntry, SnapshotValue,
  StreamConsumer, StreamGroup, StreamId, StreamListpack, StreamPending, StreamRecord,
};
use hio::MockRuntime;
use hio_buf::LocalBufMut;
use hio_sync::AbortSource;

type TestResult = Result<(), Box<dyn Error>>;

fn session(org: OrgId, generation: u64) -> Session {
  Session {
    org,
    resource: DatabaseId::new(1),
    user: UserId::new(1),
    generation,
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

async fn exec<K: KvStore>(
  store: &K,
  sess: &mut Session,
  parts: &[&[u8]],
) -> Result<Vec<u8>, Box<dyn Error>> {
  let mut raw = format!("*{}\r\n", parts.len()).into_bytes();
  for part in parts {
    raw.extend_from_slice(format!("${}\r\n", part.len()).as_bytes());
    raw.extend_from_slice(part);
    raw.extend_from_slice(b"\r\n");
  }
  let (tx, _rx) = anydb_usage::channel_pair(1);
  let meter = Meter::new(tx.sink());
  let mut out = LocalBufMut::new();
  let abort = AbortSource::new();
  assert_eq!(
    sess
      .pipeline(store, &meter, &raw, &mut out, &abort.token())
      .await?,
    raw.len()
  );
  Ok(out.as_slice().to_vec())
}

fn parse_bulk(reply: &[u8]) -> Result<Vec<u8>, Box<dyn Error>> {
  assert_eq!(reply.first().copied(), Some(b'$'));
  let crlf = reply
    .windows(2)
    .position(|win| win == b"\r\n")
    .ok_or("missing crlf")?;
  let len: usize = str::from_utf8(&reply[1..crlf])?.parse()?;
  let start = crlf + 2;
  let end = start + len;
  assert_eq!(&reply[end..], b"\r\n");
  Ok(reply[start..end].to_vec())
}

fn listpack(item_li: &[&[u8]]) -> Vec<u8> {
  let mut body = Vec::new();
  for item in item_li {
    body.push(0x80 | (item.len() as u8));
    body.extend_from_slice(item);
    body.push(1 + item.len() as u8);
  }
  let mut out = Vec::new();
  out.extend_from_slice(&((6 + body.len() + 1) as u32).to_le_bytes());
  out.extend_from_slice(&(item_li.len() as u16).to_le_bytes());
  out.extend_from_slice(&body);
  out.push(0xFF);
  out
}

/// KV store wrapper that forces `scan_into` to cap pages at 1 entry with `ScanStatus::More`
/// whenever more keys remain, ensuring loops cannot treat short pages as exhausted.
#[derive(Clone)]
struct ShortPageKv {
  inner: MemKvStore,
}

struct ShortPageTxn {
  inner: MemKvTxn,
}

impl KvTxn for ShortPageTxn {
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

  fn scan(
    &self,
    range: &KeyRange,
    deadline: Option<DeadlineMs>,
  ) -> impl Future<Output = KvResult<Vec<KvPair>>> {
    self.inner.scan(range, deadline)
  }

  async fn scan_into(
    &self,
    range: &KeyRange,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    let capped = KeyRange {
      start: range.start.clone(),
      end: range.end.clone(),
      limit: range.limit.min(1),
      reverse: range.reverse,
    };
    self.inner.scan_into(&capped, out, deadline).await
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
    keys: &[&[u8]],
    mode: LockMode,
    policy: LockWaitPolicy,
    deadline: Option<DeadlineMs>,
  ) -> impl Future<Output = KvResult<()>> {
    self.inner.lock_keys(keys, mode, policy, deadline)
  }

  fn unlock_keys(&mut self, key_li: &[&[u8]]) -> impl Future<Output = KvResult<()>> {
    self.inner.unlock_keys(key_li)
  }

  fn commit(
    self,
    fences: &[ShardFence],
    deadline: Option<DeadlineMs>,
  ) -> impl Future<Output = KvResult<CommitRes>> {
    self.inner.commit(fences, deadline)
  }

  fn rollback(self) -> impl Future<Output = KvResult<()>> {
    self.inner.rollback()
  }
}

impl KvStore for ShortPageKv {
  type Txn = ShortPageTxn;

  fn epoch(&self) -> Epoch {
    self.inner.epoch()
  }

  async fn begin(&self, deadline: Option<DeadlineMs>) -> KvResult<Self::Txn> {
    Ok(ShortPageTxn {
      inner: self.inner.begin(deadline).await?,
    })
  }

  fn get(
    &self,
    key: &[u8],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> impl Future<Output = KvResult<Option<Vec<u8>>>> {
    self.inner.get(key, read_ts, deadline)
  }

  fn batch_get(
    &self,
    keys: &[&[u8]],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> impl Future<Output = KvResult<Vec<Option<Vec<u8>>>>> {
    self.inner.batch_get(keys, read_ts, deadline)
  }

  fn get_versioned(
    &self,
    key: &[u8],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> impl Future<Output = KvResult<Option<VersionedVal>>> {
    self.inner.get_versioned(key, read_ts, deadline)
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

  fn shard_fence(&self, key: &[u8]) -> KvResult<ShardFence> {
    self.inner.shard_fence(key)
  }

  fn write_batch(
    &self,
    fences: &[ShardFence],
    items: &[WriteItem],
    deadline: Option<DeadlineMs>,
  ) -> impl Future<Output = KvResult<HlcTs>> {
    self.inner.write_batch(fences, items, deadline)
  }

  fn delete_range(
    &self,
    fences: &[ShardFence],
    start: &[u8],
    end: &[u8],
    deadline: Option<DeadlineMs>,
  ) -> impl Future<Output = KvResult<u64>> {
    self.inner.delete_range(fences, start, end, deadline)
  }
}

#[test]
fn gv6_33_dump_skips_expired_hash_fields_and_returns_null_when_all_expired() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let mut s = session(OrgId::new(1), 1);

    assert_eq!(
      run(
        &store,
        &mut s,
        "HSET p:h live keep\r\n\
         HSETEX p:h PX 15 FIELDS 1 secret stale\r\n\
         HSETEX p:all_exp PX 15 FIELDS 1 gone val\r\n"
      )
      .await?,
      ":1\r\n:1\r\n:1\r\n"
    );
    thread::sleep(Duration::from_millis(35));
    update_wall_clock();

    let dump_h = parse_bulk(&exec(&store, &mut s, &[b"DUMP", b"p:h"]).await?)?;
    assert_eq!(
      exec(&store, &mut s, &[b"RESTORE", b"p:h2", b"0", &dump_h]).await?,
      b"+OK\r\n"
    );
    assert_eq!(
      run(&store, &mut s, "HGETALL p:h2\r\n").await?,
      "*2\r\n$4\r\nlive\r\n$4\r\nkeep\r\n"
    );

    // Hash whose fields all expired must dump as null bulk.
    assert_eq!(
      exec(&store, &mut s, &[b"DUMP", b"p:all_exp"]).await?,
      b"$-1\r\n"
    );
    TestResult::Ok(())
  })
}

#[test]
fn gv6_31_xdelex_and_xackdel_honor_pel_and_undelivered_last_id() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let mut s = session(OrgId::new(2), 1);

    assert_eq!(
      run(
        &store,
        &mut s,
        "XADD p:s 1-0 f 1\r\n\
         XADD p:s 2-0 f 2\r\n\
         XGROUP CREATE p:s g1 0-0\r\n\
         XGROUP CREATE p:s g2 $\r\n\
         XREADGROUP GROUP g1 c1 COUNT 1 STREAMS p:s >\r\n\
         XADD p:s 3-0 f 3\r\n\
         XDELEX p:s ACKED IDS 3 1-0 3-0 99-0\r\n\
         XACKDEL p:s g1 ACKED IDS 1 3-0\r\n\
         XLEN p:s\r\n"
      )
      .await?,
      "$3\r\n1-0\r\n$3\r\n2-0\r\n+OK\r\n+OK\r\n\
       *1\r\n*2\r\n$3\r\np:s\r\n*1\r\n*2\r\n$3\r\n1-0\r\n*2\r\n$1\r\nf\r\n$1\r\n1\r\n\
       $3\r\n3-0\r\n\
       *3\r\n:2\r\n:2\r\n:-1\r\n\
       *1\r\n:2\r\n\
       :3\r\n"
    );

    // `XDELEX DELREF` removes the stream entry and clears all group PELs + consumer counters.
    assert_eq!(
      run(
        &store,
        &mut s,
        "XDELEX p:s DELREF IDS 1 1-0\r\n\
         XPENDING p:s g1\r\n"
      )
      .await?,
      "*1\r\n:1\r\n*4\r\n:0\r\n$-1\r\n$-1\r\n*0\r\n"
    );
    let consumers = run(&store, &mut s, "XINFO CONSUMERS p:s g1\r\n").await?;
    assert!(consumers.contains("$2\r\nc1\r\n$7\r\npending\r\n:0\r\n"));
    TestResult::Ok(())
  })
}

#[test]
fn gv6_32_copy_and_rename_sync_expire_index_and_clone_stream_groups() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let org = OrgId::new(3);
    let mut s = session(org, 1);

    assert_eq!(
      run(
        &store,
        &mut s,
        "SET p:k1 val PX 1000\r\n\
         COPY p:k1 p:k1_copy\r\n\
         SET p:src val2 PX 1000\r\n\
         RENAME p:src p:dst\r\n\
         XADD p:s1 1-0 f v\r\n\
         XGROUP CREATE p:s1 g1 0-0\r\n\
         XREADGROUP GROUP g1 c1 COUNT 1 STREAMS p:s1 >\r\n\
         COPY p:s1 p:s2\r\n\
         RENAME p:s1 p:s3\r\n"
      )
      .await?,
      "+OK\r\n:1\r\n+OK\r\n+OK\r\n$3\r\n1-0\r\n+OK\r\n\
       *1\r\n*2\r\n$4\r\np:s1\r\n*1\r\n*2\r\n$3\r\n1-0\r\n*2\r\n$1\r\nf\r\n$1\r\nv\r\n\
       :1\r\n+OK\r\n"
    );

    assert_eq!(
      run(
        &store,
        &mut s,
        "XPENDING p:s2 g1\r\n\
         XACK p:s2 g1 1-0\r\n\
         XPENDING p:s3 g1\r\n"
      )
      .await?,
      "*4\r\n:1\r\n$3\r\n1-0\r\n$3\r\n1-0\r\n*1\r\n*2\r\n$2\r\nc1\r\n$1\r\n1\r\n\
       :1\r\n\
       *4\r\n:1\r\n$3\r\n1-0\r\n$3\r\n1-0\r\n*1\r\n*2\r\n$2\r\nc1\r\n$1\r\n1\r\n"
    );

    let head = ValkeyDbHead::new(org, 1, VALKEY_SPACE_IDENTITY, 0);
    let out = reclaim_db_expired_with(
      &store,
      ExpireReclaimReq {
        head,
        now_ms: now_ms() + 10_000,
        cfg: ExpireReclaimCfg::default(),
        expected_gen: None,
        resume_cursor: None,
      },
    )
    .await?;
    assert!(out.done);
    assert_eq!(out.deleted_entities, 3);
    assert_eq!(out.stale_index, 0);
    TestResult::Ok(())
  })
}

#[test]
fn gv7_15_and_fd2_45_stream_groups_xinfo_and_pathhash_snapshot() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let org = OrgId::new(4);
    let mut rx = Receiver::open_for(&store, org, 1, "m:6379").await?;
    let stream_rec = StreamRecord {
      listpack_li: vec![StreamListpack {
        id: StreamId::new(1, 0).to_wire(),
        body: listpack(&[b"1", b"0", b"1", b"f", b"0", b"2", b"0", b"0", b"v", b"4"]),
      }],
      length: 1,
      last_id: StreamId::new(1, 0),
      first_id: StreamId::new(1, 0),
      max_deleted_id: StreamId::new(0, 0),
      entries_added: 1,
      group_li: vec![StreamGroup {
        name: b"g".to_vec(),
        last_id: StreamId::new(1, 0),
        entries_read: 1,
        pending_li: vec![StreamPending {
          id: StreamId::new(1, 0),
          delivery_time_ms: 1_700_000_000_000,
          delivery_count: 2,
        }],
        consumer_li: vec![StreamConsumer {
          name: b"c".to_vec(),
          seen_time_ms: 1_700_000_000_000,
          active_time_ms: 1_700_000_000_001,
          pel_id_li: vec![StreamId::new(1, 0)],
        }],
      }],
    };
    rx.apply(
      vec![
        Action::FullResync(ReplPos::new([b'a'; 40], 1)),
        Action::Snapshot(SnapshotEntry {
          db_id: 0,
          key: b"p:s".to_vec(),
          expire_at_ms: None,
          value: SnapshotValue::Stream(Box::new(stream_rec)),
        }),
        Action::Snapshot(SnapshotEntry {
          db_id: 0,
          key: b"p:ph".to_vec(),
          expire_at_ms: None,
          value: SnapshotValue::PathHash(vec![PathHashPath {
            path: b"a/b".to_vec(),
            field_li: vec![(b"f1".to_vec(), b"v1".to_vec())],
          }]),
        }),
        Action::Streaming,
      ],
      1,
    )
    .await?;

    let ckpt = rx.checkpoint().ok_or("missing checkpoint")?;
    let mut s = session(org, ckpt.generation);
    s.access.replica = true;
    let summary = run(&store, &mut s, "XINFO STREAM p:s\r\n").await?;
    assert!(summary.contains("groups\r\n:1\r\n"));
    let full = run(&store, &mut s, "XINFO STREAM p:s FULL\r\n").await?;
    assert!(full.contains("$1\r\ng\r\n"));
    assert_eq!(
      run(
        &store,
        &mut s,
        "PHGET p:ph a/b f1\r\nPHPATHCOUNT p:ph PREFIX a/\r\n"
      )
      .await?,
      "*1\r\n$2\r\nv1\r\n:1\r\n"
    );
    TestResult::Ok(())
  })
}

#[test]
fn gv7_18_function_dump_restore_uses_shared_codec() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let mut s = session(OrgId::new(5), 1);

    assert_eq!(
      exec(
        &store,
        &mut s,
        &[
          b"FUNCTION",
          b"LOAD",
          b"#!lua name=mylib\nredis.register_function('f', function() return 42 end)"
        ],
      )
      .await?,
      b"$5\r\nmylib\r\n"
    );
    let dump = parse_bulk(&exec(&store, &mut s, &[b"FUNCTION", b"DUMP"]).await?)?;
    assert_eq!(run(&store, &mut s, "FUNCTION FLUSH\r\n").await?, "+OK\r\n");
    assert_eq!(
      exec(&store, &mut s, &[b"FUNCTION", b"RESTORE", &dump]).await?,
      b"+OK\r\n"
    );
    assert_eq!(run(&store, &mut s, "FCALL f 0\r\n").await?, ":42\r\n");
    let mut corrupt = dump;
    corrupt[0] = 0xff;
    assert_eq!(
      exec(&store, &mut s, &[b"FUNCTION", b"RESTORE", &corrupt]).await?,
      b"-ERR DUMP payload version or checksum are wrong\r\n"
    );
    TestResult::Ok(())
  })
}

#[test]
fn gv7_01_and_gv7_02_reader_owner_64bit_and_short_page_reclaim() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let mem = MemKvStore::new();
    let short_kv = ShortPageKv { inner: mem.clone() };
    let org = OrgId::new(6);
    let pos = ReplPos::new([b'1'; 40], 10);

    let mut old = Receiver::open_for(&mem, org, 1, "m:6379").await?;
    old
      .apply(
        vec![
          Action::FullResync(pos),
          Action::Snapshot(SnapshotEntry {
            db_id: 0,
            key: b"k1".to_vec(),
            expire_at_ms: None,
            value: SnapshotValue::String(b"v1".to_vec()),
          }),
          Action::Snapshot(SnapshotEntry {
            db_id: 0,
            key: b"k2".to_vec(),
            expire_at_ms: None,
            value: SnapshotValue::String(b"v2".to_vec()),
          }),
          Action::Streaming,
        ],
        10,
      )
      .await?;
    let retired = old.checkpoint().ok_or("retired checkpoint")?;

    let mut current = Receiver::open_for(&mem, org, 1, "m:6379").await?;
    current
      .apply(
        vec![
          Action::FullResync(pos),
          Action::Snapshot(SnapshotEntry {
            db_id: 0,
            key: b"k1".to_vec(),
            expire_at_ms: None,
            value: SnapshotValue::String(b"v3".to_vec()),
          }),
          Action::Streaming,
        ],
        10,
      )
      .await?;
    let visible = current.checkpoint().ok_or("visible checkpoint")?;

    // Distinct high-32-bit node IDs with identical low 32 bits and core must not collide.
    let board_a = ReaderBoard::new(0x0000_0001_0000_0007, 0);
    let board_b = ReaderBoard::new(0x0000_0002_0000_0007, 0);
    assert_ne!(board_a.owner(), board_b.owner());
    assert_ne!(
      reader_key(org, 1, board_a.owner()),
      reader_key(org, 1, board_b.owner())
    );

    let pin_a = board_a
      .pin(&mem, org, 1, retired.generation, now_ms())
      .await?;
    let pin_b = board_b
      .pin(&mem, org, 1, visible.generation, now_ms())
      .await?;

    let tracker = GenerationTracker::new();
    let cfg = ReclaimCfg {
      batch_keys: 64,
      max_batches: 1,
    };
    let blocked = reclaim_generation(&short_kv, org, retired.generation, &tracker, cfg).await?;
    assert_eq!(blocked.blocked, Some(ReclaimBlock::Readers));

    drop(pin_a);
    board_a.refresh(&mem, now_ms()).await?;
    let mut freed = 0_u64;
    let mut invocations = 0_usize;
    loop {
      let out = reclaim_generation(&short_kv, org, retired.generation, &tracker, cfg).await?;
      invocations += 1;
      freed += out.deleted;
      if out.is_done() {
        break;
      }
      assert!(invocations < 16);
    }
    assert!(freed >= 2);
    drop(pin_b);

    // Corrupt lifecycle record fails closed in `list_generation_info` instead of skipping.
    let bad_key = [
      SYS_VALKEY_DOMAIN_PREFIX,
      &org.get().to_be_bytes(),
      b"l",
      &999_u64.to_be_bytes(),
    ]
    .concat();
    let fence = mem.shard_fence(&bad_key)?;
    mem
      .write_batch(
        &[fence],
        &[WriteItem {
          key: bad_key,
          op: WriteOp::Put(b"corrupt".to_vec()),
          cond: WriteCond::None,
        }],
        None,
      )
      .await?;
    assert!(list_generation_info(&mem, org).await.is_err());
    TestResult::Ok(())
  })
}
