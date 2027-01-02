use std::error::Error;

use anydb_base::{DatabaseId, OrgId, UserId, now_ms};
use anydb_ddl::{VALKEY_SPACE_IDENTITY, VALKEY_SPACE_ROTATION, ValkeyDbHead, valkey_meta_key};
use anydb_mock_kv::MemKvStore;
use anydb_spi_kv::{KeyRange, KvStore, WriteCond, WriteItem, WriteOp};
use anydb_valkey_engine::{
  Access, EXPIRE_BUCKET_MS, ExpireReclaimBlock, ExpireReclaimCfg, ExpireReclaimErr,
  ExpireReclaimReq, IndexTarget, Meter, Session, encode_index_key, expire_bucket,
  expire_bucket_bounds, expire_index_end, expire_index_prefix, reclaim_db_expired,
  reclaim_db_expired_with,
};
use anydb_valkey_lua::ScriptStore;
use anydb_valkey_proto::RespVersion;
use hio::MockRuntime;
use hio_buf::LocalBufMut;
use hio_sync::AbortSource;
use ihash::fnv1a64;

type TestResult = Result<(), Box<dyn Error>>;

const TAG_STRING: u8 = 0;
const TAG_HASH: u8 = 1;

fn db_head(org: u64, org_gen: u64, space: u8, db: u64) -> ValkeyDbHead {
  ValkeyDbHead::new(OrgId::new(org), org_gen, space, db)
}

fn meta_key(head: ValkeyDbHead, raw: &[u8]) -> Vec<u8> {
  valkey_meta_key(head, fnv1a64(raw).to_be_bytes(), raw)
}

fn pack_string(body: &[u8], expiry: u64) -> Vec<u8> {
  let mut out = Vec::with_capacity(9 + body.len());
  out.extend_from_slice(&expiry.to_le_bytes());
  out.push(TAG_STRING);
  out.extend_from_slice(body);
  out
}

fn pack_collection_head(tag: u8, instance: u128, len: u64, expiry: u64) -> Vec<u8> {
  let mut out = Vec::with_capacity(9 + 25);
  out.extend_from_slice(&expiry.to_le_bytes());
  out.push(tag);
  out.push(0);
  out.extend_from_slice(&instance.to_le_bytes());
  out.extend_from_slice(&len.to_le_bytes());
  out
}

async fn put_raw(store: &MemKvStore, key: Vec<u8>, val: Vec<u8>) -> TestResult {
  let fence = store.shard_fence(&key)?;
  let item = WriteItem {
    key,
    op: WriteOp::Put(val),
    cond: WriteCond::None,
  };
  store.write_batch(&[fence], &[item], None).await?;
  Ok(())
}

async fn put_expiring_string(
  store: &MemKvStore,
  head: ValkeyDbHead,
  raw_key: &[u8],
  val: &[u8],
  expiry: u64,
) -> TestResult {
  let mk = meta_key(head, raw_key);
  let ik = encode_index_key(&mk, expiry)?;
  put_raw(store, mk, pack_string(val, expiry)).await?;
  put_raw(store, ik, IndexTarget::String.encode()).await?;
  Ok(())
}

async fn count_index_entries(
  store: &MemKvStore,
  head: ValkeyDbHead,
) -> Result<usize, Box<dyn Error>> {
  let start = expire_index_prefix(head).to_vec();
  let end = expire_index_end(head).to_vec();
  let mut total = 0_usize;
  let mut cursor = start;
  loop {
    let page = store
      .scan(&KeyRange::forward(cursor, end.clone(), 512), None, None)
      .await?;
    if page.is_empty() {
      break;
    }
    total += page.len();
    if page.len() < 512 {
      break;
    }
    let Some(last) = page.last() else {
      break;
    };
    let mut next = last.key.clone();
    next.push(0);
    if next >= end {
      break;
    }
    cursor = next;
  }
  Ok(total)
}

async fn drain_all(
  store: &MemKvStore,
  head: ValkeyDbHead,
  now_ms: u64,
  cfg: ExpireReclaimCfg,
) -> Result<(u64, u64), Box<dyn Error>> {
  let mut deleted = 0_u64;
  let mut stale = 0_u64;
  let mut resume: Option<Vec<u8>> = None;
  loop {
    let out = reclaim_db_expired_with(
      store,
      ExpireReclaimReq {
        head,
        now_ms,
        cfg,
        expected_gen: None,
        resume_cursor: resume.as_deref(),
      },
    )
    .await?;
    assert_eq!(out.blocked, None);
    deleted += out.deleted_entities;
    stale += out.stale_index;
    if out.done {
      break;
    }
    resume = Some(out.next_cursor);
  }
  Ok((deleted, stale))
}

#[test]
fn drain_ten_thousand_short_lived_keys_leaves_zero_residue() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let head = db_head(7, 1, VALKEY_SPACE_IDENTITY, 0);
    let base = 1_700_000_000_000_u64;
    let total = 10_000_usize;

    // Seed 10,000 expiring cold keys spanning multiple second buckets.
    for idx in 0..total {
      let name = format!("cold:{idx:05}");
      let expiry = base + (idx as u64 % 5_000) + 1;
      put_expiring_string(&store, head, name.as_bytes(), b"v", expiry).await?;
    }
    // Seed one permanent key: zero index entry written.
    let perm_key = meta_key(head, b"perm");
    put_raw(&store, perm_key.clone(), pack_string(b"keep", 0)).await?;
    assert_eq!(count_index_entries(&store, head).await?, total);

    // Before the earliest deadline, nothing is reclaimed.
    let early = reclaim_db_expired(&store, head, base, ExpireReclaimCfg::default()).await?;
    assert!(early.done);
    assert_eq!(early.deleted_entities, 0);
    assert_eq!(early.stale_index, 0);
    assert_eq!(count_index_entries(&store, head).await?, total);

    // Advance past every deadline and drain with a bounded budget.
    let (deleted, stale) = drain_all(
      &store,
      head,
      base + 10_000,
      ExpireReclaimCfg {
        batch_keys: 256,
        max_batches: 4,
      },
    )
    .await?;
    assert_eq!(deleted, total as u64);
    assert_eq!(stale, 0);
    assert_eq!(count_index_entries(&store, head).await?, 0);

    // Every cold entity is gone while the permanent key remains untouched.
    for idx in [0_usize, 1, 4999, 9999] {
      let name = format!("cold:{idx:05}");
      assert!(
        store
          .get(&meta_key(head, name.as_bytes()), None, None)
          .await?
          .is_none()
      );
    }
    assert_eq!(
      store.get(&perm_key, None, None).await?,
      Some(pack_string(b"keep", 0))
    );
    Ok(())
  })
}

#[test]
fn renew_persist_and_rebuild_clean_stale_index_without_misdelete() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let head = db_head(9, 1, VALKEY_SPACE_IDENTITY, 0);
    let t1 = 1_700_000_010_000_u64;
    let t2 = t1 + 60_000;

    // Renewed key: stale entry at t1, live entity expires at t2.
    let renew_mk = meta_key(head, b"renew");
    put_raw(&store, renew_mk.clone(), pack_string(b"v2", t2)).await?;
    put_raw(
      &store,
      encode_index_key(&renew_mk, t1)?,
      IndexTarget::String.encode(),
    )
    .await?;
    put_raw(
      &store,
      encode_index_key(&renew_mk, t2)?,
      IndexTarget::String.encode(),
    )
    .await?;

    // Persisted key: stale entry at t1, live entity has expiry 0.
    let persist_mk = meta_key(head, b"persist");
    put_raw(&store, persist_mk.clone(), pack_string(b"keep", 0)).await?;
    put_raw(
      &store,
      encode_index_key(&persist_mk, t1)?,
      IndexTarget::String.encode(),
    )
    .await?;

    // Rebuilt collection at the exact same deadline with a new instance id.
    let col_mk = meta_key(head, b"rebuilt_hash");
    put_raw(
      &store,
      col_mk.clone(),
      pack_collection_head(TAG_HASH, 222, 1, t1),
    )
    .await?;
    put_raw(
      &store,
      encode_index_key(&col_mk, t1)?,
      IndexTarget::Collection {
        tag: TAG_HASH,
        instance: 111,
      }
      .encode(),
    )
    .await?;

    // Reclaim at t1 removes all 3 stale entries and mis-deletes zero live entities.
    let out = reclaim_db_expired(&store, head, t1, ExpireReclaimCfg::default()).await?;
    assert!(out.done);
    assert_eq!(out.deleted_entities, 0);
    assert_eq!(out.stale_index, 3);
    assert!(store.get(&renew_mk, None, None).await?.is_some());
    assert!(store.get(&persist_mk, None, None).await?.is_some());
    assert!(store.get(&col_mk, None, None).await?.is_some());
    // Only the live t2 index entry for `renew` remains.
    assert_eq!(count_index_entries(&store, head).await?, 1);

    // After restart (fresh call at t2), `renew` is reclaimed cleanly.
    let out2 = reclaim_db_expired(&store, head, t2, ExpireReclaimCfg::default()).await?;
    assert!(out2.done);
    assert_eq!(out2.deleted_entities, 1);
    assert_eq!(out2.stale_index, 0);
    assert!(store.get(&renew_mk, None, None).await?.is_none());
    assert!(store.get(&persist_mk, None, None).await?.is_some());
    assert!(store.get(&col_mk, None, None).await?.is_some());
    assert_eq!(count_index_entries(&store, head).await?, 0);
    Ok(())
  })
}

#[test]
fn guards_block_replica_invalid_clock_and_generation_rotation() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let replica_head = db_head(11, 2, VALKEY_SPACE_ROTATION, 0);
    let gen1 = db_head(11, 1, VALKEY_SPACE_IDENTITY, 0);
    let gen2 = db_head(11, 2, VALKEY_SPACE_IDENTITY, 0);
    let ts = 1_700_000_050_000_u64;

    put_expiring_string(&store, replica_head, b"rk", b"rv", ts).await?;
    put_expiring_string(&store, gen1, b"k", b"old_gen", ts).await?;
    put_expiring_string(&store, gen2, b"k", b"new_gen", ts + 5_000).await?;

    // Replica space is never swept by local wall clock.
    let rep = reclaim_db_expired(
      &store,
      replica_head,
      ts + 10_000,
      ExpireReclaimCfg::default(),
    )
    .await?;
    assert_eq!(rep.blocked, Some(ExpireReclaimBlock::ReplicaSpace));
    assert_eq!(count_index_entries(&store, replica_head).await?, 1);

    // Zero or overflowing clock is blocked.
    let bad0 = reclaim_db_expired(&store, gen1, 0, ExpireReclaimCfg::default()).await?;
    assert_eq!(bad0.blocked, Some(ExpireReclaimBlock::InvalidClock));
    let bad_max = reclaim_db_expired(
      &store,
      gen1,
      i64::MAX as u64 + 1,
      ExpireReclaimCfg::default(),
    )
    .await?;
    assert_eq!(bad_max.blocked, Some(ExpireReclaimBlock::InvalidClock));

    // Stale generation guard blocks gen1 when active generation rotated to 2.
    let rotated = reclaim_db_expired_with(
      &store,
      ExpireReclaimReq {
        head: gen1,
        now_ms: ts + 10_000,
        cfg: ExpireReclaimCfg::default(),
        expected_gen: Some(2),
        resume_cursor: None,
      },
    )
    .await?;
    assert_eq!(rotated.blocked, Some(ExpireReclaimBlock::StaleGeneration));
    assert_eq!(count_index_entries(&store, gen1).await?, 1);

    // Foreign-DB resume cursor is rejected explicitly.
    let foreign_cursor = expire_index_prefix(gen2).to_vec();
    let err = reclaim_db_expired_with(
      &store,
      ExpireReclaimReq {
        head: gen1,
        now_ms: ts + 10_000,
        cfg: ExpireReclaimCfg::default(),
        expected_gen: None,
        resume_cursor: Some(&foreign_cursor),
      },
    )
    .await;
    assert_eq!(err, Err(ExpireReclaimErr::InvalidCursor));

    // Reclaiming gen1 leaves gen2 completely untouched.
    let ok = reclaim_db_expired(&store, gen1, ts, ExpireReclaimCfg::default()).await?;
    assert!(ok.done);
    assert_eq!(ok.deleted_entities, 1);
    assert_eq!(count_index_entries(&store, gen1).await?, 0);
    assert_eq!(count_index_entries(&store, gen2).await?, 1);
    assert!(
      store
        .get(&meta_key(gen2, b"k"), None, None)
        .await?
        .is_some()
    );

    // Verify bucket bounds partition exact segments cleanly.
    let bucket = expire_bucket(ts);
    let (b_start, b_end) = expire_bucket_bounds(gen2, bucket + 5);
    assert_eq!(bucket + 5, (ts + 5_000) / EXPIRE_BUCKET_MS);
    let gen2_ik = encode_index_key(&meta_key(gen2, b"k"), ts + 5_000)?;
    assert!(gen2_ik >= b_start && gen2_ik < b_end);
    Ok(())
  })
}

async fn run_cmd(store: &MemKvStore, sess: &mut Session, cmd: &str) -> TestResult {
  let (tx, _rx) = anydb_usage::channel_pair(1);
  let meter = Meter::new(tx.sink());
  let mut out = LocalBufMut::new();
  let abort = AbortSource::new();
  sess
    .pipeline(store, &meter, cmd.as_bytes(), &mut out, &abort.token())
    .await?;
  let text = String::from_utf8(out.as_slice().to_vec())?;
  assert!(!text.starts_with('-'), "command failed: {cmd} -> {text}");
  Ok(())
}

#[test]
fn real_command_paths_maintain_expiry_index() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let org = OrgId::new(42);
    let head = db_head(42, 7, VALKEY_SPACE_IDENTITY, 0);
    let mut sess = Session {
      org,
      resource: DatabaseId::new(7),
      user: UserId::new(1),
      generation: 7,
      db: 0,
      access: Access {
        prefix: Vec::new(),
        read: true,
        write: true,
        script: false,
        replica: false,
      },
      scripts: ScriptStore::new(),
      version: RespVersion::Resp2,
    };

    // Persistent write adds zero index entries.
    run_cmd(&store, &mut sess, "SET p v\r\n").await?;
    assert_eq!(count_index_entries(&store, head).await?, 0);

    // SET PX adds 1 index entry; PERSIST removes it; EXPIRE adds it back; DEL removes it.
    run_cmd(&store, &mut sess, "SET a 1 PX 60000\r\n").await?;
    assert_eq!(count_index_entries(&store, head).await?, 1);
    run_cmd(&store, &mut sess, "PERSIST a\r\n").await?;
    assert_eq!(count_index_entries(&store, head).await?, 0);
    run_cmd(&store, &mut sess, "EXPIRE a 60\r\n").await?;
    assert_eq!(count_index_entries(&store, head).await?, 1);
    run_cmd(&store, &mut sess, "DEL a\r\n").await?;
    assert_eq!(count_index_entries(&store, head).await?, 0);

    // MSETEX with PX adds index entries for every written key; INCREX updates deadline in place.
    run_cmd(&store, &mut sess, "MSETEX 2 m1 10 m2 20 PX 60000\r\n").await?;
    assert_eq!(count_index_entries(&store, head).await?, 2);
    run_cmd(&store, &mut sess, "INCREX m1 BYINT 5 PX 120000\r\n").await?;
    assert_eq!(count_index_entries(&store, head).await?, 2);
    run_cmd(&store, &mut sess, "GETDEL m1\r\n").await?;
    assert_eq!(count_index_entries(&store, head).await?, 1);
    run_cmd(&store, &mut sess, "INCREX m2 BYINT 1 PERSIST\r\n").await?;
    assert_eq!(count_index_entries(&store, head).await?, 0);

    // Expiring key written via SET PX is swept once the wall clock advances past it.
    run_cmd(&store, &mut sess, "SET short gone PX 100\r\n").await?;
    assert_eq!(count_index_entries(&store, head).await?, 1);
    let future = now_ms() + 10_000;
    let res = reclaim_db_expired(&store, head, future, ExpireReclaimCfg::default()).await?;
    assert!(res.done);
    assert_eq!(res.deleted_entities, 1);
    assert_eq!(count_index_entries(&store, head).await?, 0);
    assert!(
      store
        .get(&meta_key(head, b"short"), None, None)
        .await?
        .is_none()
    );
    assert!(
      store
        .get(&meta_key(head, b"p"), None, None)
        .await?
        .is_some()
    );
    Ok(())
  })
}
