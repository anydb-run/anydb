//! Regression tests for `w4n-valkey-r4`: `GV9_02`, `GV10_06`, `GV9_03`, `GV9_23`,
//! `GV9_24` (hash TTL delayed promotion & control-plane AnyFrame), `GV10_19`, and `GV10_24`.

use std::error::Error;

use anydb_base::{DatabaseId, OrgId, UserId, now_ms};
use anydb_ddl::{
  SYS_VALKEY_DOMAIN_PREFIX, VALKEY_DB_HEAD_LEN, VALKEY_SPACE_IDENTITY, ValkeyDbHead,
  valkey_meta_key,
};
use anydb_mock_kv::MemKvStore;
use anydb_spi_kv::{KeyRange, KvStore, WriteCond, WriteItem, WriteOp};
use anydb_usage::channel_pair;
use anydb_valkey_engine::{
  Access, ExpireReclaimCfg, IndexTarget, Meter, Session, encode_index_key, expire_bucket,
  expire_bucket_bounds, expire_index_end, expire_index_prefix, publish_flush_db,
  reclaim_db_expired,
  replica::{GenerationTracker, Receiver, ReclaimCfg, load_generation, reclaim_generation},
};
use anydb_valkey_lua::ScriptStore;
use anydb_valkey_proto::{MAX_BULK_LEN, RespVersion};
use anydb_valkey_repl::{ReplPos, ReplicaAction, ReplicaApply, SnapshotEntry, SnapshotValue};
use hio::MockRuntime;
use hio_buf::LocalBufMut;
use hio_sync::AbortSource;
use ihash::fnv1a64;

type TestResult = Result<(), Box<dyn Error>>;

const TAG_ZSET: u8 = 4;
const TAG_PATHHASH: u8 = 5;
const ENC_INLINE: u8 = 1;

fn session(org: u64, resource: u64, prefix: &[u8]) -> Session {
  Session {
    org: OrgId::new(org),
    resource: DatabaseId::new(resource),
    user: UserId::new(1),
    generation: resource,
    db: 0,
    access: Access {
      prefix: prefix.to_vec(),
      read: true,
      write: true,
      script: true,
      replica: false,
    },
    scripts: ScriptStore::new(),
    version: RespVersion::Resp2,
  }
}

async fn run<K: KvStore>(
  store: &K,
  sess: &mut Session,
  raw: &str,
) -> Result<String, Box<dyn Error>> {
  let out = exec_raw(store, sess, raw.as_bytes()).await?;
  Ok(String::from_utf8(out)?)
}

async fn exec<K: KvStore>(
  store: &K,
  sess: &mut Session,
  args: &[&[u8]],
) -> Result<Vec<u8>, Box<dyn Error>> {
  let mut wire = format!("*{}\r\n", args.len()).into_bytes();
  for arg in args {
    wire.extend_from_slice(format!("${}\r\n", arg.len()).as_bytes());
    wire.extend_from_slice(arg);
    wire.extend_from_slice(b"\r\n");
  }
  exec_raw(store, sess, &wire).await
}

async fn exec_raw<K: KvStore>(
  store: &K,
  sess: &mut Session,
  raw: &[u8],
) -> Result<Vec<u8>, Box<dyn Error>> {
  let (tx, _rx) = channel_pair(1);
  let meter = Meter::new(tx.sink());
  let mut out = LocalBufMut::new();
  let abort = AbortSource::new();
  let used = sess
    .pipeline(store, &meter, raw, &mut out, &abort.token())
    .await?;
  assert_eq!(used, raw.len());
  Ok(out.as_slice().to_vec())
}

fn meta_key(org: u64, generation: u64, raw: &[u8]) -> Vec<u8> {
  let head = ValkeyDbHead::new(OrgId::new(org), generation, VALKEY_SPACE_IDENTITY, 0);
  valkey_meta_key(head, fnv1a64(raw).to_be_bytes(), raw)
}

fn ctrl_key(org: OrgId, tag: u8, id: Option<u64>) -> Vec<u8> {
  let mut out = Vec::with_capacity(SYS_VALKEY_DOMAIN_PREFIX.len() + 17);
  out.extend_from_slice(SYS_VALKEY_DOMAIN_PREFIX);
  out.extend_from_slice(&org.get().to_be_bytes());
  out.push(tag);
  if let Some(id) = id {
    out.extend_from_slice(&id.to_be_bytes());
  }
  out
}

async fn put_raw(store: &MemKvStore, key: Vec<u8>, value: Vec<u8>) -> TestResult {
  let fence = store.shard_fence(&key)?;
  let item = WriteItem {
    key,
    op: WriteOp::Put(value),
    cond: WriteCond::None,
  };
  store.write_batch(&[fence], &[item], None).await?;
  Ok(())
}

#[test]
fn gv9_02_and_gv10_06_pathhash_ttl_reclaim_and_compact_expire_index_key() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let org = 202_u64;
    let gen_id = 1_u64;
    let head = ValkeyDbHead::new(OrgId::new(org), gen_id, VALKEY_SPACE_IDENTITY, 0);
    let mut s = session(org, gen_id, b"p:");

    // GV10_06: index key layout has no redundant 8-byte bucket_be8 prefix.
    let raw_k = b"p:ph";
    let mk = meta_key(org, gen_id, raw_k);
    let ts = 1_700_000_050_123_u64;
    let ik = encode_index_key(&mk, ts)?;
    assert_eq!(ik.len(), VALKEY_DB_HEAD_LEN + 1 + 8 + 8 + raw_k.len());
    assert_eq!(
      &ik[VALKEY_DB_HEAD_LEN + 1..VALKEY_DB_HEAD_LEN + 9],
      &ts.to_be_bytes()
    );

    // Bucket bounds cleanly bracket keys without bucket_be8 and handle u64::MAX overflow.
    let b = expire_bucket(ts);
    let (b_start, b_end) = expire_bucket_bounds(head, b);
    assert!(ik >= b_start && ik < b_end);
    let (ov_start, ov_end) = expire_bucket_bounds(head, u64::MAX);
    assert_eq!(ov_start, expire_index_end(head));
    assert_eq!(ov_end, expire_index_end(head));

    // GV9_02: IndexTarget::from_raw rejects ENC_INLINE for TAG_PATHHASH and skips ENC_OUTLINE.
    assert!(IndexTarget::from_raw(TAG_PATHHASH, &[ENC_INLINE, 1]).is_err());
    let mut outline_body = vec![0_u8];
    outline_body.extend_from_slice(&0x1234_5678_9abc_def0_u128.to_le_bytes());
    outline_body.extend_from_slice(&1_u64.to_le_bytes());
    assert_eq!(
      IndexTarget::from_raw(TAG_PATHHASH, &outline_body)?,
      IndexTarget::Collection {
        tag: TAG_PATHHASH,
        instance: 0x1234_5678_9abc_def0,
      }
    );

    // End-to-end PATHHASH with TTL -> expire -> reclaim_db_expired deletes BOTH entity & index.
    assert_eq!(
      run(
        &store,
        &mut s,
        "PHSET p:ph /a FIELDS 1 f v\r\nPEXPIRE p:ph 5000\r\n",
      )
      .await?,
      "+OK\r\n:1\r\n"
    );
    assert!(store.get(&mk, None, None).await?.is_some());
    let idx_before = store
      .scan(
        &KeyRange::forward(
          expire_index_prefix(head).to_vec(),
          expire_index_end(head).to_vec(),
          16,
        ),
        None,
        None,
      )
      .await?;
    assert_eq!(idx_before.len(), 1);

    let future = now_ms() + 60_000;
    let outcome = reclaim_db_expired(&store, head, future, ExpireReclaimCfg::default()).await?;
    assert!(outcome.done);
    assert_eq!(outcome.deleted_entities, 1);
    assert_eq!(outcome.stale_index, 0);
    assert_eq!(store.get(&mk, None, None).await?, None);
    let idx_after = store
      .scan(
        &KeyRange::forward(
          expire_index_prefix(head).to_vec(),
          expire_index_end(head).to_vec(),
          16,
        ),
        None,
        None,
      )
      .await?;
    assert!(idx_after.is_empty());
    Ok(())
  })
}

#[test]
fn gv9_03_dump_and_function_dump_enforce_single_max_bulk_len_limit() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let mut s = session(903, 1, b"");

    // String slightly below MAX_BULK_LEN whose DUMP envelope pushes total > MAX_BULK_LEN
    // must be rejected cleanly before building/returning an unsendable bulk frame.
    let near_bulk = vec![b'a'; MAX_BULK_LEN - 4];
    assert_eq!(
      exec(&store, &mut s, &[b"SET", b"p:big", &near_bulk]).await?,
      b"+OK\r\n"
    );
    let dump_reply = exec(&store, &mut s, &[b"DUMP", b"p:big"]).await?;
    assert_eq!(dump_reply, b"-ERR DUMP payload exceeds size limit\r\n");

    // Multi-chunk collection exceeding MAX_BULK_LEN aborts during scan before full allocation.
    let chunk_val = vec![b'z'; 1024 * 1024];
    for idx in 0..17_usize {
      let field = format!("f{idx:02}");
      assert_eq!(
        exec(
          &store,
          &mut s,
          &[b"HSET", b"p:bigh", field.as_bytes(), &chunk_val]
        )
        .await?,
        b":1\r\n"
      );
    }
    let hdump_reply = exec(&store, &mut s, &[b"DUMP", b"p:bigh"]).await?;
    assert_eq!(hdump_reply, b"-ERR DUMP payload exceeds size limit\r\n");

    // FUNCTION DUMP rejects combined library payloads exceeding MAX_BULK_LEN.
    let pad = "a".repeat(9 * 1024 * 1024);
    let lib1 =
      format!("#!lua name=l1\n-- {pad}\nredis.register_function('f1', function() return 1 end)\n");
    let lib2 =
      format!("#!lua name=l2\n-- {pad}\nredis.register_function('f2', function() return 2 end)\n");
    assert_eq!(
      exec(&store, &mut s, &[b"FUNCTION", b"LOAD", lib1.as_bytes()]).await?,
      b"$2\r\nl1\r\n"
    );
    let over_dir = exec(&store, &mut s, &[b"FUNCTION", b"LOAD", lib2.as_bytes()]).await?;
    assert_eq!(
      over_dir,
      b"-ERR FUNCTION DUMP payload exceeds size limit\r\n"
    );
    Ok(())
  })
}

#[test]
fn gv9_23_inline_zset_score_rejects_unsorted_and_duplicate_members() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let mut s = session(923, 1, b"p:");

    // Craft an inline zset with duplicate member `m` at scores 1.0 and 2.0 (strictly ascending ord,
    // but duplicate member) and another with unsorted `(ord, member)`.
    let mk_dup = meta_key(923, 1, b"p:zdup");
    let mut dup_row = Vec::new();
    dup_row.extend_from_slice(&0_u64.to_le_bytes());
    dup_row.push(TAG_ZSET);
    dup_row.push(ENC_INLINE);
    dup_row.push(2);
    dup_row.push(1);
    dup_row.push(b'm');
    dup_row.extend_from_slice(&1.0_f64.to_le_bytes());
    dup_row.push(1);
    dup_row.push(b'm');
    dup_row.extend_from_slice(&2.0_f64.to_le_bytes());
    put_raw(&store, mk_dup, dup_row).await?;

    let mk_unsorted = meta_key(923, 1, b"p:zunsort");
    let mut unsort_row = Vec::new();
    unsort_row.extend_from_slice(&0_u64.to_le_bytes());
    unsort_row.push(TAG_ZSET);
    unsort_row.push(ENC_INLINE);
    unsort_row.push(2);
    unsort_row.push(1);
    unsort_row.push(b'b');
    unsort_row.extend_from_slice(&5.0_f64.to_le_bytes());
    unsort_row.push(1);
    unsort_row.push(b'a');
    unsort_row.extend_from_slice(&1.0_f64.to_le_bytes());
    put_raw(&store, mk_unsorted, unsort_row).await?;

    assert_eq!(
      run(&store, &mut s, "ZSCORE p:zdup m\r\n").await?,
      "-ERR storage error\r\n"
    );
    assert_eq!(
      run(&store, &mut s, "ZSCORE p:zunsort a\r\n").await?,
      "-ERR storage error\r\n"
    );
    assert_eq!(
      run(&store, &mut s, "ZCARD p:zdup\r\n").await?,
      "-ERR storage error\r\n"
    );
    Ok(())
  })
}

#[test]
fn gv9_24_delayed_hash_ttl_promotion_keeps_inline_on_noop_and_expires_when_set() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let mut s = session(924, 1, b"p:");

    assert_eq!(run(&store, &mut s, "HSET p:h a 1 b 2\r\n").await?, ":2\r\n");
    let hk = meta_key(924, 1, b"p:h");
    let initial = store.get(&hk, None, None).await?.ok_or("missing p:h")?;
    assert_eq!(initial[9], ENC_INLINE);

    // No-op HEXPIRE / HGETEX / HSETEX commands must not promote ENC_INLINE to ENC_OUTLINE.
    assert_eq!(
      run(
        &store,
        &mut s,
        "HEXPIRE p:h 60 FIELDS 1 missing\r\n\
         HEXPIRE p:h 60 XX FIELDS 1 a\r\n\
         HEXPIRE p:h 60 GT FIELDS 1 a\r\n\
         HGETEX p:h EX 60 FIELDS 1 missing\r\n\
         HSETEX p:h NX EX 60 FIELDS 1 c 3\r\n\
         HSETEX p:h FNX EX 60 FIELDS 1 a 9\r\n\
         HSETEX p:h FXX EX 60 FIELDS 1 missing 9\r\n\
         HSETEX p:h FIELDS 1 a 10\r\n",
      )
      .await?,
      "*1\r\n:-2\r\n*1\r\n:0\r\n*1\r\n:0\r\n*1\r\n$-1\r\n:0\r\n:0\r\n:0\r\n:1\r\n"
    );
    let after_noop = store.get(&hk, None, None).await?.ok_or("missing p:h")?;
    assert_eq!(after_noop[9], ENC_INLINE);
    assert_eq!(run(&store, &mut s, "HGET p:h a\r\n").await?, "$2\r\n10\r\n");

    // Immediate deletion via HEXPIRE 0 / HGETEX EXAT 1 stays inline without promotion.
    assert_eq!(
      run(&store, &mut s, "HEXPIRE p:h 0 FIELDS 1 b\r\n").await?,
      "*1\r\n:2\r\n"
    );
    let after_del = store.get(&hk, None, None).await?.ok_or("missing p:h")?;
    assert_eq!(after_del[9], ENC_INLINE);

    // Setting a real positive field TTL promotes to ENC_OUTLINE and tracks TTL accurately.
    assert_eq!(
      run(
        &store,
        &mut s,
        "HEXPIRE p:h 120 FIELDS 1 a\r\nHTTL p:h FIELDS 1 a\r\n",
      )
      .await?,
      "*1\r\n:1\r\n*1\r\n:120\r\n"
    );
    let promoted = store.get(&hk, None, None).await?.ok_or("missing p:h")?;
    assert_eq!(promoted[9], 0);
    Ok(())
  })
}

#[test]
fn gv9_24_control_plane_anyframe_envelopes_for_flush_and_staging() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let org = OrgId::new(925);
    let resource = 1_u64;

    // FLUSHDB control records (`b'h'`, `b'd'`, `b'f'`) use AnyFrame v1 envelopes.
    let published = publish_flush_db(&store, org, resource, 0, resource).await?;
    let alloc_k = ctrl_key(org, b'h', None);
    let mut slot_k = ctrl_key(org, b'd', Some(resource));
    slot_k.extend_from_slice(&0_u64.to_be_bytes());
    let mut task_k = ctrl_key(org, b'f', Some(resource));
    task_k.extend_from_slice(&0_u64.to_be_bytes());
    task_k.extend_from_slice(&published.retired_gen.to_be_bytes());

    let raw_alloc = store
      .get(&alloc_k, None, None)
      .await?
      .ok_or("missing b'h'")?;
    let raw_slot = store
      .get(&slot_k, None, None)
      .await?
      .ok_or("missing b'd'")?;
    let raw_task = store
      .get(&task_k, None, None)
      .await?
      .ok_or("missing b'f'")?;
    assert!(raw_alloc.starts_with(b"VKFG"));
    assert!(raw_slot.starts_with(b"VKDS"));
    assert!(raw_task.starts_with(b"VKFT"));

    // Bit-flip on FLUSHDB slot envelope fails closed.
    let mut bad_slot = raw_slot.clone();
    let last = bad_slot.len() - 1;
    bad_slot[last] ^= 0xff;
    put_raw(&store, slot_k.clone(), bad_slot).await?;
    assert!(
      publish_flush_db(&store, org, resource, 0, resource)
        .await
        .is_err()
    );
    put_raw(&store, slot_k, raw_slot).await?;

    // Replica staging key (`b's'`) uses AnyFrame v1 (`VKGS`) and fails closed on corruption.
    let pos = ReplPos::new([b'a'; 40], 10);
    let mut rx = Receiver::open_for(&store, org, resource, "primary:6379").await?;
    rx.apply(
      vec![
        ReplicaAction::FullResync(pos),
        ReplicaAction::Snapshot(SnapshotEntry {
          db_id: 0,
          key: b"k".to_vec(),
          expire_at_ms: None,
          value: SnapshotValue::String(b"v".to_vec()),
        }),
      ],
      10,
    )
    .await?;
    let staging_k = ctrl_key(org, b's', Some(resource));
    let raw_staging = store
      .get(&staging_k, None, None)
      .await?
      .ok_or("missing b's'")?;
    assert!(raw_staging.starts_with(b"VKGS"));

    let mut bad_staging = raw_staging.clone();
    let slast = bad_staging.len() - 1;
    bad_staging[slast] ^= 0xff;
    put_raw(&store, staging_k, bad_staging).await?;
    let tracker = GenerationTracker::new();
    let gen_id = load_generation(&store, org, 1)
      .await?
      .ok_or("missing generation 1")?
      .generation;
    assert!(
      reclaim_generation(&store, org, gen_id, &tracker, ReclaimCfg::default())
        .await
        .is_err()
    );
    Ok(())
  })
}

#[test]
fn gv10_19_stream_group_and_pathhash_prefixes_preserve_exact_semantics() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let mut s = session(1019, 1, b"p:");

    assert!(
      run(
        &store,
        &mut s,
        "XADD p:st 1-0 f v\r\n\
         XGROUP CREATE p:st g1 0\r\n\
         XREADGROUP GROUP g1 c1 STREAMS p:st >\r\n",
      )
      .await?
      .contains("1-0")
    );
    assert!(
      run(&store, &mut s, "XINFO GROUPS p:st\r\n")
        .await?
        .contains("g1")
    );

    assert_eq!(
      run(
        &store,
        &mut s,
        "PHSET p:ph /a FIELDS 1 k 1\r\n\
         PHSET p:ph /a/b FIELDS 1 k 2\r\n\
         PHPREFIXES p:ph /a/b/c\r\n",
      )
      .await?,
      "+OK\r\n+OK\r\n*2\r\n$4\r\n/a/b\r\n$2\r\n/a\r\n"
    );
    Ok(())
  })
}
