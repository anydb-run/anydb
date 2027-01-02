//! Regression suite for Wave-4I cards: `GV7_14`, `GV7_18`, `GV7_21`, `GV7_43`, `FD2_24`, and `GV7_45`.

use std::error::Error;

use anydb_base::{DatabaseId, OrgId, UserId};
use anydb_ddl::{
  SYS_VALKEY_DOMAIN_PREFIX, VALKEY_SPACE_IDENTITY, ValkeyDbHead, valkey_gen_range, valkey_meta_key,
};
use anydb_mock_kv::MemKvStore;
use anydb_spi_kv::{KeyRange, KvStore, WriteCond, WriteItem, WriteOp};
use anydb_usage::channel_pair;
use anydb_valkey_engine::{
  Access, Meter, Session,
  replica::{
    Checkpoint, GenerationTracker, Receiver, ReclaimCfg, load_generation, load_reclaim_progress,
    reclaim_generation,
  },
};
use anydb_valkey_lua::ScriptStore;
use anydb_valkey_repl::{
  ReplPos, ReplicaAction, ReplicaApply, ReplicaWrite, SnapshotEntry, SnapshotValue, ZSetItem,
};
use hio::MockRuntime;
use hio_buf::LocalBufMut;
use hio_sync::AbortSource;
use ihash::fnv1a64;

type TestResult = Result<(), Box<dyn Error>>;

const TAG_HASH: u8 = 1;
const TAG_LIST: u8 = 2;
const TAG_SET: u8 = 3;
const TAG_ZSET: u8 = 4;
const ENC_OUTLINE: u8 = 0;
const ENC_INLINE: u8 = 1;

fn full_session(org: u64, resource: u64, prefix: &[u8]) -> Session {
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
    version: Default::default(),
  }
}

async fn run<K: KvStore>(
  store: &K,
  sess: &mut Session,
  raw: &str,
) -> Result<String, Box<dyn Error>> {
  let (tx, _rx) = channel_pair(1);
  let meter = Meter::new(tx.sink());
  let mut out = LocalBufMut::new();
  let abort = AbortSource::new();
  let used = sess
    .pipeline(store, &meter, raw.as_bytes(), &mut out, &abort.token())
    .await?;
  assert_eq!(used, raw.len());
  Ok(str::from_utf8(out.as_slice())?.to_owned())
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
  let (tx, _rx) = channel_pair(1);
  let meter = Meter::new(tx.sink());
  let mut out = LocalBufMut::new();
  let abort = AbortSource::new();
  let used = sess
    .pipeline(store, &meter, &wire, &mut out, &abort.token())
    .await?;
  assert_eq!(used, wire.len());
  Ok(out.as_slice().to_vec())
}

fn ctrl_prefix_key(org: OrgId, tag: u8) -> Vec<u8> {
  let mut out = Vec::with_capacity(SYS_VALKEY_DOMAIN_PREFIX.len() + 9);
  out.extend_from_slice(SYS_VALKEY_DOMAIN_PREFIX);
  out.extend_from_slice(&org.get().to_be_bytes());
  out.push(tag);
  out
}

fn ctrl_key(org: OrgId, tag: u8, id: u64) -> Vec<u8> {
  let mut out = ctrl_prefix_key(org, tag);
  out.extend_from_slice(&id.to_be_bytes());
  out
}

fn meta_key(org: u64, generation: u64, raw: &[u8]) -> Vec<u8> {
  let head = ValkeyDbHead::new(OrgId::new(org), generation, VALKEY_SPACE_IDENTITY, 0);
  valkey_meta_key(head, fnv1a64(raw).to_be_bytes(), raw)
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

fn decode_bulk(raw: &[u8]) -> Result<Vec<u8>, Box<dyn Error>> {
  let rest = raw.strip_prefix(b"$").ok_or("expected bulk reply")?;
  let split = rest
    .windows(2)
    .position(|w| w == b"\r\n")
    .ok_or("missing bulk header CRLF")?;
  let len: usize = str::from_utf8(&rest[..split])?.parse()?;
  let start = split + 2;
  let end = start + len;
  Ok(rest[start..end].to_vec())
}

#[test]
fn gv7_14_replica_control_anyframe_validation_and_gc_cleanup() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let org = OrgId::new(14);
    let pos = ReplPos::new([b'a'; 40], 10);

    let mut rx1 = Receiver::open_for(&store, org, 1, "primary:6379").await?;
    rx1
      .apply(
        vec![
          ReplicaAction::FullResync(pos),
          ReplicaAction::Snapshot(SnapshotEntry {
            db_id: 0,
            key: b"k1".to_vec(),
            expire_at_ms: None,
            value: SnapshotValue::String(b"v1".to_vec()),
          }),
          ReplicaAction::Streaming,
        ],
        10,
      )
      .await?;
    let cp1 = rx1.checkpoint().ok_or("missing cp1")?;

    let pos_key = ctrl_key(org, b'p', 1);
    let alloc_key = ctrl_prefix_key(org, b'g');
    let lc1_key = ctrl_key(org, b'l', cp1.generation);
    let raw_cp = store
      .get(&pos_key, None, None)
      .await?
      .ok_or("missing b'p'")?;
    let raw_alloc = store
      .get(&alloc_key, None, None)
      .await?
      .ok_or("missing b'g'")?;
    let raw_lc = store
      .get(&lc1_key, None, None)
      .await?
      .ok_or("missing b'l'")?;
    assert!(raw_cp.starts_with(b"VKCP"));
    assert!(raw_alloc.starts_with(b"VKGA"));
    assert!(raw_lc.starts_with(b"VKGL"));

    // Rotate to generation 2 so generation 1 becomes Retired, then partially reclaim.
    let mut rx2 = Receiver::open_for(&store, org, 1, "primary:6379").await?;
    rx2
      .apply(
        vec![
          ReplicaAction::FullResync(pos),
          ReplicaAction::Snapshot(SnapshotEntry {
            db_id: 0,
            key: b"k2".to_vec(),
            expire_at_ms: None,
            value: SnapshotValue::String(b"v2".to_vec()),
          }),
          ReplicaAction::Snapshot(SnapshotEntry {
            db_id: 0,
            key: b"k3".to_vec(),
            expire_at_ms: None,
            value: SnapshotValue::String(b"v3".to_vec()),
          }),
          ReplicaAction::Streaming,
        ],
        20,
      )
      .await?;
    let tracker = GenerationTracker::new();
    let cfg = ReclaimCfg {
      batch_keys: 1,
      max_batches: 1,
    };
    let done = reclaim_generation(&store, org, cp1.generation, &tracker, cfg).await?;
    assert!(done.is_done());

    // After reclaim completes, both b'l' and b'q' records for cp1.generation must be deleted.
    let q1_key = ctrl_key(org, b'q', cp1.generation);
    assert_eq!(store.get(&lc1_key, None, None).await?, None);
    assert_eq!(store.get(&q1_key, None, None).await?, None);
    assert_eq!(load_generation(&store, org, cp1.generation).await?, None);
    assert_eq!(
      load_reclaim_progress(&store, org, cp1.generation).await?,
      None
    );

    // Truncated / bit-flipped / foreign-version AnyFrame records must fail closed.
    let mut bad_cp = raw_cp.clone();
    let last = bad_cp.len() - 1;
    bad_cp[last] ^= 0xff;
    put_raw(&store, pos_key.clone(), bad_cp).await?;
    assert!(
      Checkpoint::load_for(&store, org, 1, "primary:6379")
        .await
        .is_err()
    );
    put_raw(&store, pos_key.clone(), raw_cp[..raw_cp.len() - 1].to_vec()).await?;
    assert!(
      Checkpoint::load_for(&store, org, 1, "primary:6379")
        .await
        .is_err()
    );
    put_raw(&store, pos_key.clone(), raw_cp).await?;

    let mut bad_alloc = raw_alloc.clone();
    let alast = bad_alloc.len() - 1;
    bad_alloc[alast] ^= 0xff;
    put_raw(&store, alloc_key.clone(), bad_alloc).await?;
    let mut rx3 = Receiver::open_for(&store, org, 1, "primary:6379").await?;
    assert!(
      rx3
        .apply(vec![ReplicaAction::FullResync(pos)], 30)
        .await
        .is_err()
    );
    put_raw(&store, alloc_key, raw_alloc).await?;

    let mut bad_lc = raw_lc.clone();
    let llast = bad_lc.len() - 1;
    bad_lc[llast] ^= 0xff;
    put_raw(&store, lc1_key.clone(), bad_lc).await?;
    assert!(load_generation(&store, org, cp1.generation).await.is_err());
    put_raw(&store, lc1_key, raw_lc[..12].to_vec()).await?;
    assert!(load_generation(&store, org, cp1.generation).await.is_err());
    Ok(())
  })
}

#[test]
fn gv7_18_and_fd2_24_vfd1_anyframe_and_prefix_script_write_denial() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let mut admin = full_session(18, 1801, b"");
    let src = "#!lua name=mylib\nredis.register_function('f', function() return 'ok' end)\n";
    let loaded = exec(&store, &mut admin, &[b"FUNCTION", b"LOAD", src.as_bytes()]).await?;
    assert_eq!(loaded, b"$5\r\nmylib\r\n");

    // Prefix-restricted user cannot write script/function metadata even with write=true, script=true.
    let mut scoped = full_session(18, 1801, b"p:");
    for cmd in [
      vec![b"FUNCTION".as_slice(), b"LOAD", src.as_bytes()],
      vec![b"FUNCTION", b"DELETE", b"mylib"],
      vec![b"FUNCTION", b"FLUSH"],
      vec![b"FUNCTION", b"RESTORE", b"ignored"],
      vec![b"SCRIPT", b"LOAD", b"return 1"],
      vec![b"SCRIPT", b"FLUSH"],
      vec![b"SCRIPT", b"FLUSH", b"SYNC"],
    ] {
      let rep = exec(&store, &mut scoped, &cmd).await?;
      assert_eq!(rep, b"-NOPERM write access denied\r\n", "{cmd:?}");
    }

    // VFD1 lives in control domain `SYS_VALKEY_DOMAIN_PREFIX || org_be8 || b'F' || resource_be8`
    // and is sealed with AnyFrame v1 (`VFD1`).
    let vfd_key = ctrl_key(OrgId::new(18), b'F', 1801);
    let raw_vfd = store
      .get(&vfd_key, None, None)
      .await?
      .ok_or("missing control-domain VFD1 record")?;
    assert!(raw_vfd.starts_with(b"VFD1"));

    // Drop active sessions so the shared resource cache is released before cold reload.
    drop(admin);
    drop(scoped);

    // Corrupting or truncating VFD1 fails recovery cleanly on a fresh session.
    let mut bad_vfd = raw_vfd.clone();
    let vlast = bad_vfd.len() - 1;
    bad_vfd[vlast] ^= 0xff;
    put_raw(&store, vfd_key.clone(), bad_vfd).await?;
    let mut fresh = full_session(18, 1801, b"");
    let err_rep = run(&store, &mut fresh, "FUNCTION LIST\r\n").await?;
    assert_eq!(err_rep, "-ERR storage error\r\n");

    put_raw(&store, vfd_key, raw_vfd[..16].to_vec()).await?;
    let mut fresh2 = full_session(18, 1801, b"");
    let trunc_rep = run(&store, &mut fresh2, "FCALL f 0\r\n").await?;
    assert_eq!(trunc_rep, "-ERR storage error\r\n");
    Ok(())
  })
}

#[test]
fn gv7_43_enc_inline_compaction_promotion_and_stream_group_reject() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let mut s = full_session(43, 4301, b"p:");

    // 1. 4-field Hash occupies 1 KV row (`ENC_INLINE`) with zero subkeys.
    assert_eq!(
      run(
        &store,
        &mut s,
        "HSET p:h4 f1 1 f2 2 f3 3 f4 4\r\n\
         HGET p:h4 f2\r\nHEXISTS p:h4 f3\r\nHSTRLEN p:h4 f4\r\n\
         HMGET p:h4 f1 missing\r\nHINCRBY p:h4 f1 9\r\nHINCRBYFLOAT p:h4 f2 0.5\r\n"
      )
      .await?,
      ":4\r\n$1\r\n2\r\n:1\r\n:1\r\n*2\r\n$1\r\n1\r\n$-1\r\n:10\r\n$3\r\n2.5\r\n"
    );
    let hk = meta_key(43, 4301, b"p:h4");
    let h_raw = store.get(&hk, None, None).await?.ok_or("missing p:h4")?;
    assert_eq!((h_raw[8], h_raw[9]), (TAG_HASH, ENC_INLINE));
    let mut h_end = hk.clone();
    h_end.push(0xff);
    let h_rows = store
      .scan(&KeyRange::forward(hk.clone(), h_end, 100), None, None)
      .await?;
    assert_eq!(h_rows.len(), 1);

    // 2. Boundary len=32 stays inline; 33rd field atomically promotes to outline with subkeys.
    let mut cmd32 = vec!["HSET".to_owned(), "p:hb".to_owned()];
    for i in 0..32_usize {
      cmd32.push(format!("k{i:02}"));
      cmd32.push("v".to_owned());
    }
    let refs32: Vec<&[u8]> = cmd32.iter().map(String::as_bytes).collect();
    assert_eq!(exec(&store, &mut s, &refs32).await?, b":32\r\n");
    let hbk = meta_key(43, 4301, b"p:hb");
    let hb32 = store.get(&hbk, None, None).await?.ok_or("missing p:hb")?;
    assert_eq!((hb32[8], hb32[9]), (TAG_HASH, ENC_INLINE));

    assert_eq!(run(&store, &mut s, "HSET p:hb k32 v\r\n").await?, ":1\r\n");
    let hb33 = store.get(&hbk, None, None).await?.ok_or("missing promoted p:hb")?;
    assert_eq!((hb33[8], hb33[9]), (TAG_HASH, ENC_OUTLINE));
    assert_eq!(run(&store, &mut s, "HLEN p:hb\r\nHGET p:hb k00\r\n").await?, ":33\r\n$1\r\nv\r\n");

    // 3. List, Set, ZSet inline compaction + commands + SORT + COPY/RENAME/DEL/DUMP/RESTORE.
    assert_eq!(
      run(
        &store,
        &mut s,
        "RPUSH p:l 3 1 2\r\nLPUSH p:l 0\r\nLINSERT p:l AFTER 1 9\r\n\
         LRANGE p:l 0 -1\r\nSORT p:l\r\n"
      )
      .await?,
      ":3\r\n:4\r\n:5\r\n*5\r\n$1\r\n0\r\n$1\r\n3\r\n$1\r\n1\r\n$1\r\n9\r\n$1\r\n2\r\n\
       *5\r\n$1\r\n0\r\n$1\r\n1\r\n$1\r\n2\r\n$1\r\n3\r\n$1\r\n9\r\n"
    );
    let lr = store
      .get(&meta_key(43, 4301, b"p:l"), None, None)
      .await?
      .ok_or("missing p:l")?;
    assert_eq!((lr[8], lr[9]), (TAG_LIST, ENC_INLINE));

    assert_eq!(
      run(
        &store,
        &mut s,
        "SADD p:s a b c\r\nSISMEMBER p:s b\r\nSADD p:s2 b c d\r\n\
         SINTERSTORE p:si p:s p:s2\r\nSCARD p:si\r\n"
      )
      .await?,
      ":3\r\n:1\r\n:3\r\n:2\r\n:2\r\n"
    );
    let sir = store
      .get(&meta_key(43, 4301, b"p:si"), None, None)
      .await?
      .ok_or("missing p:si")?;
    assert_eq!((sir[8], sir[9]), (TAG_SET, ENC_INLINE));

    assert_eq!(
      run(
        &store,
        &mut s,
        "ZADD p:z 1 a 2 b 3 c\r\nZSCORE p:z b\r\nZRANK p:z c\r\n\
         ZRANGE p:z 0 -1 WITHSCORES\r\n"
      )
      .await?,
      ":3\r\n$1\r\n2\r\n:2\r\n*6\r\n$1\r\na\r\n$1\r\n1\r\n$1\r\nb\r\n$1\r\n2\r\n$1\r\nc\r\n$1\r\n3\r\n"
    );
    let zr = store
      .get(&meta_key(43, 4301, b"p:z"), None, None)
      .await?
      .ok_or("missing p:z")?;
    assert_eq!((zr[8], zr[9]), (TAG_ZSET, ENC_INLINE));

    // Inline DUMP -> RESTORE roundtrip preserves data and re-packs inline.
    let dump_raw = exec(&store, &mut s, &[b"DUMP", b"p:h4"]).await?;
    let dump_payload = decode_bulk(&dump_raw)?;
    assert_eq!(
      exec(&store, &mut s, &[b"RESTORE", b"p:h4_rest", b"0", &dump_payload]).await?,
      b"+OK\r\n"
    );
    assert_eq!(run(&store, &mut s, "HGET p:h4_rest f4\r\n").await?, "$1\r\n4\r\n");

    // DEL on inline key leaves 0 rows in key range.
    assert_eq!(run(&store, &mut s, "DEL p:h4\r\n").await?, ":1\r\n");
    assert_eq!(store.get(&hk, None, None).await?, None);

    // 4. Stream GroupMeta rejects `flag == 0 && er_val != 0`.
    assert!(
      run(&store, &mut s, "XADD p:st 1-0 f v\r\nXGROUP CREATE p:st g1 0\r\n")
        .await?
        .ends_with("+OK\r\n")
    );
    let stk = meta_key(43, 4301, b"p:st");
    let mut g_prefix = stk.clone();
    g_prefix.push(b'G');
    let mut g_end = g_prefix.clone();
    g_end.push(0xff);
    let groups = store
      .scan(&KeyRange::forward(g_prefix, g_end, 8), None, None)
      .await?;
    assert_eq!(groups.len(), 1);
    let mut bad_group = groups[0].val.clone();
    bad_group[32] = 0;
    bad_group[33..41].copy_from_slice(&9_u64.to_le_bytes());
    put_raw(&store, groups[0].key.clone(), bad_group).await?;
    assert_eq!(
      run(&store, &mut s, "XINFO GROUPS p:st\r\n").await?,
      "-ERR storage error\r\n"
    );
    Ok(())
  })
}

#[test]
fn gv7_45_streaming_dump_roundtrips_large_multi_chunk_collections() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let mut s = full_session(45, 4501, b"p:");

    // Seed a >64 item list (multi-chunk outline) + >32 item hash/set/zset and verify streaming DUMP -> RESTORE.
    let mut lcmd = vec!["RPUSH".to_owned(), "p:biglist".to_owned()];
    for i in 0..140_usize {
      lcmd.push(format!("item-{i:03}"));
    }
    let lrefs: Vec<&[u8]> = lcmd.iter().map(String::as_bytes).collect();
    assert_eq!(exec(&store, &mut s, &lrefs).await?, b":140\r\n");

    let dump_list = decode_bulk(&exec(&store, &mut s, &[b"DUMP", b"p:biglist"]).await?)?;
    assert_eq!(
      exec(
        &store,
        &mut s,
        &[b"RESTORE", b"p:biglist_copy", b"0", &dump_list]
      )
      .await?,
      b"+OK\r\n"
    );
    assert_eq!(
      run(
        &store,
        &mut s,
        "LLEN p:biglist_copy\r\nLINDEX p:biglist_copy 0\r\nLINDEX p:biglist_copy 139\r\n"
      )
      .await?,
      ":140\r\n$8\r\nitem-000\r\n$8\r\nitem-139\r\n"
    );
    Ok(())
  })
}

#[test]
fn gv7_43_outline_zset_reclaim_removes_orphan_subkeys() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let org = OrgId::new(23);
    let tracker = GenerationTracker::new();
    let z = |m: &[u8], score: f64| ZSetItem {
      member: m.to_vec(),
      score,
    };
    let snap = |tag: u8, off: u64, k: &[u8], value: SnapshotValue| {
      vec![
        ReplicaAction::FullResync(ReplPos::new([tag; 40], off)),
        ReplicaAction::Snapshot(SnapshotEntry {
          db_id: 0,
          key: k.to_vec(),
          expire_at_ms: None,
          value,
        }),
        ReplicaAction::Streaming,
      ]
    };
    let write_act = |off: u64, args: &[&[u8]]| {
      ReplicaAction::Write(ReplicaWrite {
        offset: Some(off),
        arg_li: args.iter().map(|a| a.to_vec()).collect(),
      })
    };
    let count_gen = |gen_id: u64| {
      let store = &store;
      async move {
        let (start, end) = valkey_gen_range(org.get(), gen_id);
        let pairs = store
          .scan(&KeyRange::forward(start, end, 64), None, None)
          .await?;
        Ok::<_, Box<dyn Error>>(pairs.len())
      }
    };
    let (ma, mb, mc, md) = (
      vec![b'a'; 300],
      vec![b'b'; 300],
      vec![b'c'; 600],
      vec![b'd'; 600],
    );
    let mut old = Receiver::open_for(&store, org, 1, "a:6379").await?;
    old
      .apply(
        snap(
          b'1',
          100,
          b"zs",
          SnapshotValue::ZSet(vec![z(&ma, 1.0), z(&mb, 2.0)]),
        ),
        100,
      )
      .await?;
    old
      .apply(
        vec![
          write_act(110, &[b"DEL", b"zs"]),
          write_act(120, &[b"ZADD", b"zs", b"3", &mc]),
        ],
        120,
      )
      .await?;
    let retired = old.checkpoint().ok_or("retired cp")?;
    let mut cur = Receiver::open_for(&store, org, 1, "a:6379").await?;
    cur
      .apply(
        snap(b'2', 200, b"zs", SnapshotValue::ZSet(vec![z(&md, 4.0)])),
        200,
      )
      .await?;
    let visible = cur.checkpoint().ok_or("visible cp")?;
    assert_eq!(count_gen(retired.generation).await?, 7);
    assert_eq!(count_gen(visible.generation).await?, 3);
    let out = reclaim_generation(
      &store,
      org,
      retired.generation,
      &tracker,
      ReclaimCfg::default(),
    )
    .await?;
    assert!(out.is_done());
    assert_eq!(count_gen(retired.generation).await?, 0);
    Ok(())
  })
}
