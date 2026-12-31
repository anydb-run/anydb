//! Integration tests for `VK3_09`: atomic `MSETNX` and `MSETEX`.

use core::cell::Cell;
use std::{error::Error, rc::Rc};

use anydb_base::{DatabaseId, OrgId, UserId, now_ms};
use anydb_ddl::{VALKEY_SPACE_IDENTITY, VALKEY_SPACE_ROTATION, ValkeyDbHead, valkey_meta_key};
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
use anydb_valkey_repl::{ReplPos, ReplicaAction as Action, ReplicaApply, ReplicaWrite};
use hio::MockRuntime;
use hio_buf::LocalBufMut;
use hio_sync::AbortSource;
use ihash::fnv1a64;

type TestResult = Result<(), Box<dyn Error>>;

const ID: u8 = VALKEY_SPACE_IDENTITY;
const SYNTAX_ERR: &str = "-ERR syntax error\r\n";
const INTEGER_ERR: &str = "-ERR value is not an integer or out of range\r\n";
const NUMKEYS_ERR: &str = "-ERR numkeys should be greater than 0\r\n";
const DENIED_ERR: &str = "-NOPERM access denied\r\n";
const READ_ONLY_ERR: &str = "-READONLY You can't write against a read only replica.\r\n";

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
    version: Default::default(),
  }
}

async fn run_bytes(
  store: &impl KvStore,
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

async fn run(
  store: &impl KvStore,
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

fn resp_bulk(body: &[u8]) -> Vec<u8> {
  let mut out = Vec::new();
  out.push(b'$');
  out.extend_from_slice(body.len().to_string().as_bytes());
  out.extend_from_slice(b"\r\n");
  out.extend_from_slice(body);
  out.extend_from_slice(b"\r\n");
  out
}

fn meta_key(org: OrgId, generation: u64, space: u8, raw: &[u8]) -> Vec<u8> {
  valkey_meta_key(
    ValkeyDbHead::new(org, generation, space, 0),
    fnv1a64(raw).to_be_bytes(),
    raw,
  )
}

async fn stored_expiry(
  store: &impl KvStore,
  org: OrgId,
  generation: u64,
  space: u8,
  raw: &[u8],
) -> Result<Option<u64>, Box<dyn Error>> {
  let Some(value) = store
    .get(&meta_key(org, generation, space, raw), None, None)
    .await?
  else {
    return Ok(None);
  };
  let (header, _) = value
    .split_first_chunk::<8>()
    .ok_or("stored value missing expiry header")?;
  Ok(Some(u64::from_le_bytes(*header)))
}

fn write_act(offset: u64, cmd: &[&[u8]]) -> Action {
  Action::Write(ReplicaWrite {
    offset: Some(offset),
    arg_li: cmd.iter().map(|x| x.to_vec()).collect(),
  })
}

struct ConflictStore {
  inner: MemKvStore,
  fail_commit: Rc<Cell<bool>>,
}

struct ConflictTxn {
  inner: MemKvTxn,
  fail_commit: Rc<Cell<bool>>,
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
    key: &[u8],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Option<Vec<u8>>> {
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
    self.inner.batch_get(key_li, read_ts, deadline).await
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
    self.inner.write_batch(fence_li, item_li, deadline).await
  }

  async fn delete_range(
    &self,
    fence_li: &[ShardFence],
    start: &[u8],
    end: &[u8],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<u64> {
    self
      .inner
      .delete_range(fence_li, start, end, deadline)
      .await
  }

  async fn begin(&self, deadline: Option<DeadlineMs>) -> KvResult<Self::Txn> {
    Ok(ConflictTxn {
      inner: self.inner.begin(deadline).await?,
      fail_commit: Rc::clone(&self.fail_commit),
    })
  }
}

impl KvTxn for ConflictTxn {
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
    if self.fail_commit.get() {
      self.inner.rollback().await?;
      return Err(KvErr::Conflict);
    }
    self.inner.commit(fence_li, deadline).await
  }

  async fn rollback(self) -> KvResult<()> {
    self.inner.rollback().await
  }
}

#[test]
fn msetnx_sets_all_or_none_and_checks_last_key() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let org = OrgId::new(1);
    let mut s = session(org, 1);

    // Basic MSETNX writes all keys persistently and returns 1.
    assert_eq!(
      run(
        &store,
        &mut s,
        "MSETNX p:a 1 p:b 2 p:c 3\r\nMGET p:a p:b p:c\r\nPTTL p:a\r\nPTTL p:c\r\n"
      )
      .await?,
      ":1\r\n*3\r\n$1\r\n1\r\n$1\r\n2\r\n$1\r\n3\r\n:-1\r\n:-1\r\n"
    );

    // When only the last key is live, nothing is written and its value/TTL stay intact.
    let deadline = now_ms() + 60_000;
    assert_eq!(
      run(&store, &mut s, &format!("PEXPIREAT p:c {deadline}\r\n")).await?,
      ":1\r\n"
    );
    assert_eq!(
      run(
        &store,
        &mut s,
        "MSETNX p:x 10 p:y 20 p:c 30\r\nEXISTS p:x p:y\r\nGET p:c\r\n"
      )
      .await?,
      ":0\r\n:0\r\n$1\r\n3\r\n"
    );
    assert_eq!(
      stored_expiry(&store, org, 1, ID, b"p:c").await?,
      Some(deadline)
    );

    // Expired key is treated as absent.
    assert_eq!(
      run(
        &store,
        &mut s,
        "SET p:exp old\r\nPEXPIREAT p:exp 1\r\n\
         MSETNX p:n1 v1 p:exp new\r\nMGET p:n1 p:exp\r\nPTTL p:exp\r\n"
      )
      .await?,
      "+OK\r\n:1\r\n:1\r\n*2\r\n$2\r\nv1\r\n$3\r\nnew\r\n:-1\r\n"
    );

    // Non-string live key blocks MSETNX without raising WRONGTYPE.
    assert_eq!(
      run(
        &store,
        &mut s,
        "HSET p:h f v\r\nMSETNX p:n2 v2 p:h other\r\nEXISTS p:n2\r\n"
      )
      .await?,
      ":1\r\n:0\r\n:0\r\n"
    );

    // Odd argument count is rejected before authorization checks or writes.
    assert_eq!(
      run(
        &store,
        &mut s,
        "MSETNX p:odd 1 denied:k\r\nEXISTS p:odd\r\n"
      )
      .await?,
      format!("{SYNTAX_ERR}:0\r\n")
    );

    // Unauthorized last key rejects the entire command without partial writes.
    assert_eq!(
      run(
        &store,
        &mut s,
        "MSETNX p:ok 1 denied:k 2\r\nEXISTS p:ok\r\n"
      )
      .await?,
      format!("{DENIED_ERR}:0\r\n")
    );

    // Two duplicate groups: last duplicate wins when absent, and blocks when live.
    assert_eq!(
      run(
        &store,
        &mut s,
        "MSETNX p:d1 first p:d2 a p:d1 second p:d2 b\r\nMGET p:d1 p:d2\r\n\
         MSETNX p:d3 fresh p:d1 third\r\nEXISTS p:d3\r\nGET p:d1\r\n"
      )
      .await?,
      ":1\r\n*2\r\n$6\r\nsecond\r\n$1\r\nb\r\n:0\r\n:0\r\n$6\r\nsecond\r\n"
    );

    // Binary keys and values round-trip cleanly.
    let key = b"p:bin\x00\xff";
    let val = b"\x00\r\n\xfe";
    assert_eq!(
      run_bytes(&store, &mut s, &resp_cmd(&[b"MSETNX", key, val])).await?,
      b":1\r\n"
    );
    assert_eq!(
      run_bytes(&store, &mut s, &resp_cmd(&[b"GET", key])).await?,
      resp_bulk(val)
    );

    // Read-only replica session rejects writes.
    let mut ro = replica_session(org, 1);
    assert_eq!(
      run(&store, &mut ro, "MSETNX p:ro 1\r\n").await?,
      READ_ONLY_ERR
    );
    TestResult::Ok(())
  })
}

#[test]
fn msetex_covers_conditions_expiry_modes_and_same_time_base() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let org = OrgId::new(2);
    let mut s = session(org, 1);

    // Plain MSETEX overwrites and clears previous TTL.
    let old_deadline = now_ms() + 60_000;
    assert_eq!(
      run(
        &store,
        &mut s,
        &format!(
          "SET p:k1 old\r\nPEXPIREAT p:k1 {old_deadline}\r\n\
           MSETEX 2 p:k1 new1 p:k2 new2\r\nMGET p:k1 p:k2\r\nPTTL p:k1\r\nPTTL p:k2\r\n"
        )
      )
      .await?,
      "+OK\r\n:1\r\n:1\r\n*2\r\n$4\r\nnew1\r\n$4\r\nnew2\r\n:-1\r\n:-1\r\n"
    );

    // NX fails with no partial writes when only the last key is live.
    assert_eq!(
      run(
        &store,
        &mut s,
        "MSETEX 2 p:nx1 a p:k2 b NX EX 60\r\nEXISTS p:nx1\r\nGET p:k2\r\n"
      )
      .await?,
      ":0\r\n:0\r\n$4\r\nnew2\r\n"
    );

    // NX succeeds when all keys are absent or expired, and shares one time base.
    assert_eq!(
      run(
        &store,
        &mut s,
        "SET p:exp old\r\nPEXPIREAT p:exp 1\r\n\
         MSETEX 3 p:t1 v1 p:t2 v2 p:exp v3 EX 60 NX\r\n"
      )
      .await?,
      "+OK\r\n:1\r\n:1\r\n"
    );
    let e1 = stored_expiry(&store, org, 1, ID, b"p:t1").await?;
    let e2 = stored_expiry(&store, org, 1, ID, b"p:t2").await?;
    let e3 = stored_expiry(&store, org, 1, ID, b"p:exp").await?;
    assert!(e1.is_some_and(|ts| ts > now_ms()));
    assert_eq!(e1, e2);
    assert_eq!(e2, e3);

    // XX fails with no partial writes when only the last key is missing or expired.
    assert_eq!(
      run(
        &store,
        &mut s,
        "SET p:expx gone\r\nPEXPIREAT p:expx 1\r\n\
         MSETEX 2 p:t1 changed p:miss b XX\r\nGET p:t1\r\n\
         MSETEX 2 p:t1 changed p:expx b XX\r\nGET p:t1\r\n"
      )
      .await?,
      "+OK\r\n:1\r\n:0\r\n$2\r\nv1\r\n:0\r\n$2\r\nv1\r\n"
    );
    assert_eq!(stored_expiry(&store, org, 1, ID, b"p:t1").await?, e1);

    // PX, EXAT and PXAT apply identically across the group.
    let exat_sec = (now_ms() / 1000) + 120;
    let pxat_ms = now_ms() + 90_000;
    assert_eq!(
      run(
        &store,
        &mut s,
        &format!(
          "MSETEX 2 p:t1 p1 p:t2 p2 PX 50000 XX\r\n\
           MSETEX 2 p:e1 a p:e2 b EXAT {exat_sec} NX\r\n\
           MSETEX 2 p:p1 a p:p2 b PXAT {pxat_ms} NX\r\n"
        )
      )
      .await?,
      ":1\r\n:1\r\n:1\r\n"
    );
    let px1 = stored_expiry(&store, org, 1, ID, b"p:t1").await?;
    let px2 = stored_expiry(&store, org, 1, ID, b"p:t2").await?;
    assert_eq!(px1, px2);
    let (exat_opt, pxat_opt) = (Some(exat_sec * 1000), Some(pxat_ms));
    assert_eq!(stored_expiry(&store, org, 1, ID, b"p:e1").await?, exat_opt);
    assert_eq!(stored_expiry(&store, org, 1, ID, b"p:e2").await?, exat_opt);
    assert_eq!(stored_expiry(&store, org, 1, ID, b"p:p1").await?, pxat_opt);
    assert_eq!(stored_expiry(&store, org, 1, ID, b"p:p2").await?, pxat_opt);

    // KEEPTTL preserves each key's TTL individually while missing/expired stay persistent.
    assert_eq!(
      run(
        &store,
        &mut s,
        "MSETEX 4 p:t1 kept_ttl p:k1 kept_persist p:expx from_exp p:new from_miss KEEPTTL\r\n\
         MGET p:t1 p:k1 p:expx p:new\r\n"
      )
      .await?,
      ":1\r\n*4\r\n$8\r\nkept_ttl\r\n$12\r\nkept_persist\r\n$8\r\nfrom_exp\r\n$9\r\nfrom_miss\r\n"
    );
    assert_eq!(stored_expiry(&store, org, 1, ID, b"p:t1").await?, px1);
    assert_eq!(stored_expiry(&store, org, 1, ID, b"p:k1").await?, Some(0));
    assert_eq!(stored_expiry(&store, org, 1, ID, b"p:expx").await?, Some(0));
    assert_eq!(stored_expiry(&store, org, 1, ID, b"p:new").await?, Some(0));

    // Past PXAT deletes live keys when XX passes, leaves live keys under NX, and skips creation.
    assert_eq!(
      run(
        &store,
        &mut s,
        "MSETEX 1 p:past 1 NX PXAT 1\r\nEXISTS p:past\r\n\
         MSETEX 1 p:k1 1 NX PXAT 1\r\nEXISTS p:k1\r\n\
         MSETEX 1 p:k1 1 XX PXAT 1\r\nEXISTS p:k1\r\n"
      )
      .await?,
      ":1\r\n:0\r\n:0\r\n:1\r\n:1\r\n:0\r\n"
    );

    // Duplicate groups: last value wins under both NX+EX and XX+KEEPTTL.
    assert_eq!(
      run(
        &store,
        &mut s,
        "MSETEX 4 p:g1 v1 p:g2 w1 p:g1 v2 p:g2 w2 NX EX 60\r\nMGET p:g1 p:g2\r\n"
      )
      .await?,
      ":1\r\n*2\r\n$2\r\nv2\r\n$2\r\nw2\r\n"
    );
    let g1_exp = stored_expiry(&store, org, 1, ID, b"p:g1").await?;
    let g2_exp = stored_expiry(&store, org, 1, ID, b"p:g2").await?;
    assert_eq!(g1_exp, g2_exp);
    assert_eq!(
      run(
        &store,
        &mut s,
        "MSETEX 4 p:g1 x1 p:g2 y1 p:g1 x2 p:g2 y2 XX KEEPTTL\r\nMGET p:g1 p:g2\r\n"
      )
      .await?,
      ":1\r\n*2\r\n$2\r\nx2\r\n$2\r\ny2\r\n"
    );
    assert_eq!(stored_expiry(&store, org, 1, ID, b"p:g1").await?, g1_exp);
    assert_eq!(stored_expiry(&store, org, 1, ID, b"p:g2").await?, g2_exp);

    // Live non-string key blocks NX without WRONGTYPE and is overwritten by plain MSETEX.
    assert_eq!(
      run(
        &store,
        &mut s,
        "HSET p:h f v\r\nMSETEX 1 p:h s NX\r\nMSETEX 1 p:h s\r\nGET p:h\r\n"
      )
      .await?,
      ":1\r\n:0\r\n:1\r\n$1\r\ns\r\n"
    );
    TestResult::Ok(())
  })
}

#[test]
fn msetex_rejects_invalid_args_options_and_unauthorized_last_key() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let org = OrgId::new(3);
    let mut s = session(org, 1);

    let cases = [
      ("MSETEX 0 p:a 1\r\n", NUMKEYS_ERR),
      ("MSETEX -1 p:a 1\r\n", NUMKEYS_ERR),
      ("MSETEX abc p:a 1\r\n", INTEGER_ERR),
      ("MSETEX +1 p:a 1\r\n", INTEGER_ERR),
      ("MSETEX 01 p:a 1\r\n", INTEGER_ERR),
      ("MSETEX 1 p:a\r\n", SYNTAX_ERR),
      ("MSETEX 2 p:a 1 p:b\r\n", SYNTAX_ERR),
      ("MSETEX 1 p:a 1 FOO\r\n", SYNTAX_ERR),
      ("MSETEX 1 p:a 1 p:b 2\r\n", SYNTAX_ERR),
      ("MSETEX 1 p:a 1 NX NX\r\n", SYNTAX_ERR),
      ("MSETEX 1 p:a 1 XX XX\r\n", SYNTAX_ERR),
      ("MSETEX 1 p:a 1 NX XX\r\n", SYNTAX_ERR),
      ("MSETEX 1 p:a 1 XX NX\r\n", SYNTAX_ERR),
      ("MSETEX 1 p:a 1 EX 10 EX 20\r\n", SYNTAX_ERR),
      ("MSETEX 1 p:a 1 EX 10 PX 20\r\n", SYNTAX_ERR),
      ("MSETEX 1 p:a 1 EX 10 KEEPTTL\r\n", SYNTAX_ERR),
      ("MSETEX 1 p:a 1 KEEPTTL KEEPTTL\r\n", SYNTAX_ERR),
      ("MSETEX 1 p:a 1 KEEPTTL EXAT 100\r\n", SYNTAX_ERR),
      ("MSETEX 1 p:a 1 EXAT 100 PXAT 200\r\n", SYNTAX_ERR),
      ("MSETEX 1 p:a 1 EX\r\n", SYNTAX_ERR),
      ("MSETEX 1 p:a 1 PX\r\n", SYNTAX_ERR),
      ("MSETEX 1 p:a 1 EXAT\r\n", SYNTAX_ERR),
      ("MSETEX 1 p:a 1 PXAT\r\n", SYNTAX_ERR),
      ("MSETEX 1 p:a 1 EX 0\r\n", INTEGER_ERR),
      ("MSETEX 1 p:a 1 PX 0\r\n", INTEGER_ERR),
      ("MSETEX 1 p:a 1 EX -1\r\n", INTEGER_ERR),
      ("MSETEX 1 p:a 1 EX +5\r\n", INTEGER_ERR),
      ("MSETEX 1 p:a 1 EX 05\r\n", INTEGER_ERR),
      ("MSETEX 1 p:a 1 EX 9223372036854775807\r\n", INTEGER_ERR),
      ("MSETEX 1 p:a 1 PXAT 9223372036854775808\r\n", INTEGER_ERR),
      ("MSETEX 2 p:ok 1 denied:k 2 NX EX 10\r\n", DENIED_ERR),
    ];
    for (cmd, expected) in cases {
      assert_eq!(run(&store, &mut s, cmd).await?, expected, "cmd: {cmd}");
    }
    assert_eq!(run(&store, &mut s, "EXISTS p:a p:ok\r\n").await?, ":0\r\n");

    let mut ro = replica_session(org, 1);
    assert_eq!(
      run(&store, &mut ro, "MSETEX 1 p:ro 1\r\n").await?,
      READ_ONLY_ERR
    );
    TestResult::Ok(())
  })
}

#[test]
fn commit_conflict_rolls_back_all_writes_atomically() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let fail_commit = Rc::new(Cell::new(false));
    let store = ConflictStore {
      inner: MemKvStore::new(),
      fail_commit: Rc::clone(&fail_commit),
    };
    let org = OrgId::new(4);
    let mut s = session(org, 1);

    fail_commit.set(true);
    let reply = run(&store, &mut s, "MSETNX p:c1 1 p:c2 2\r\n").await?;
    assert!(reply.starts_with('-'), "expected error reply, got {reply}");
    let reply = run(&store, &mut s, "MSETEX 2 p:c3 3 p:c4 4 EX 60\r\n").await?;
    assert!(reply.starts_with('-'), "expected error reply, got {reply}");

    fail_commit.set(false);
    assert_eq!(
      run(&store, &mut s, "EXISTS p:c1 p:c2 p:c3 p:c4\r\n").await?,
      ":0\r\n"
    );
    TestResult::Ok(())
  })
}

#[test]
fn scripts_and_replica_replay_commit_mset_with_checkpoint() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let org = OrgId::new(5);
    let mut s = session(org, 1);

    let lua = b"local a = redis.call('MSETNX', KEYS[1], '1', KEYS[2], '2'); \
      local b = redis.call('MSETEX', '2', KEYS[1], '10', KEYS[2], '20', 'XX', 'EX', '60'); \
      local c = redis.call('MSETEX', '2', KEYS[1], '11', KEYS[2], '22', 'XX', 'KEEPTTL'); \
      return {a, b, c, redis.call('GET', KEYS[1]), redis.call('GET', KEYS[2])}";
    assert_eq!(
      run_bytes(
        &store,
        &mut s,
        &resp_cmd(&[b"EVAL", lua, b"2", b"p:s1", b"p:s2"])
      )
      .await?,
      b"*5\r\n:1\r\n:1\r\n:1\r\n$2\r\n11\r\n$2\r\n22\r\n"
    );
    assert_eq!(
      stored_expiry(&store, org, 1, ID, b"p:s1").await?,
      stored_expiry(&store, org, 1, ID, b"p:s2").await?
    );

    // Replication replays MSETNX and MSETEX and commits data together with the checkpoint.
    let repl_org = OrgId::new(6);
    let deadline = now_ms() + 60_000;
    let deadline_bytes = deadline.to_string();
    let pos = ReplPos::new([b'd'; 40], 10);
    let mut rx = Receiver::open(&store, repl_org).await?;
    rx.apply(vec![Action::FullResync(pos), Action::Streaming], 10)
      .await?;
    rx.apply(
      vec![
        write_act(
          30,
          &[
            b"MSETEX",
            b"2",
            b"k1",
            b"v1",
            b"k2",
            b"v2",
            b"NX",
            b"PXAT",
            deadline_bytes.as_bytes(),
          ],
        ),
        write_act(
          50,
          &[
            b"MSETEX", b"2", b"k1", b"w1", b"k2", b"w2", b"XX", b"KEEPTTL",
          ],
        ),
        write_act(70, &[b"MSETNX", b"k3", b"v3", b"k4", b"v4"]),
      ],
      70,
    )
    .await?;
    let ckpt = Checkpoint::load(&store, repl_org)
      .await?
      .ok_or("missing checkpoint")?;
    assert_eq!(ckpt.pos.offset, 70);
    let mut reader = replica_session(repl_org, ckpt.generation);
    assert_eq!(
      run(&store, &mut reader, "MGET k1 k2 k3 k4\r\n").await?,
      "*4\r\n$2\r\nw1\r\n$2\r\nw2\r\n$2\r\nv3\r\n$2\r\nv4\r\n"
    );
    let rot = VALKEY_SPACE_ROTATION;
    assert_eq!(
      stored_expiry(&store, repl_org, ckpt.generation, rot, b"k1").await?,
      Some(deadline)
    );
    assert_eq!(
      stored_expiry(&store, repl_org, ckpt.generation, rot, b"k2").await?,
      Some(deadline)
    );

    // A failing replicated MSETEX rolls back both data and checkpoint atomically.
    let mut rx2 = Receiver::open(&store, repl_org).await?;
    assert!(
      rx2
        .apply(
          vec![
            Action::Continue(None),
            write_act(85, &[b"MSETNX", b"k5", b"v5"]),
            write_act(
              100,
              &[b"MSETEX", b"2", b"k1", b"bad", b"k2", b"bad", b"NX", b"XX"],
            ),
          ],
          100,
        )
        .await
        .is_err()
    );
    assert_eq!(Checkpoint::load(&store, repl_org).await?, Some(ckpt));
    assert_eq!(
      run(&store, &mut reader, "EXISTS k5\r\nGET k1\r\n").await?,
      ":0\r\n$2\r\nw1\r\n"
    );
    TestResult::Ok(())
  })
}
