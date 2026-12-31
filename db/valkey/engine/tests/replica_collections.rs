use std::error::Error;

use anydb_base::{DatabaseId, OrgId, UserId, now_ms};
use anydb_mock_kv::MemKvStore;
use anydb_valkey_engine::{
  Access, Meter, Session,
  replica::{Checkpoint, Receiver},
};
use anydb_valkey_lua::ScriptStore;
use anydb_valkey_repl::{
  HashField, ReplPos, ReplicaAction as Action, ReplicaApply, ReplicaWrite, SnapshotEntry,
  SnapshotValue, StreamId, StreamRecord, ZSetItem,
};
use hio::MockRuntime;
use hio_buf::LocalBufMut;
use hio_sync::AbortSource;

type TestResult = Result<(), Box<dyn Error>>;

fn session(org: OrgId, generation: u64) -> Session {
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

async fn run(
  store: &MemKvStore,
  session: &mut Session,
  raw: &str,
) -> Result<String, Box<dyn Error>> {
  let (tx, _rx) = anydb_usage::channel_pair(1);
  let meter = Meter::new(tx.sink());
  let mut out = LocalBufMut::new();
  let abort = AbortSource::new();
  assert_eq!(
    session
      .pipeline(store, &meter, raw.as_bytes(), &mut out, &abort.token())
      .await?,
    raw.len()
  );
  Ok(str::from_utf8(out.as_slice())?.to_owned())
}

fn entry(key: &[u8], value: SnapshotValue, expire_at_ms: Option<u64>) -> Action {
  Action::Snapshot(SnapshotEntry {
    db_id: 0,
    key: key.to_vec(),
    expire_at_ms,
    value,
  })
}

fn hash_field(field: &[u8], value: &[u8]) -> HashField {
  HashField {
    field: field.to_vec(),
    value: value.to_vec(),
    expire_at_ms: None,
  }
}

fn zset_item(member: &[u8], score: f64) -> ZSetItem {
  ZSetItem {
    member: member.to_vec(),
    score,
  }
}

fn write(offset: u64, cmd: &[&[u8]]) -> Action {
  Action::Write(ReplicaWrite {
    offset: Some(offset),
    arg_li: cmd.iter().map(|x| x.to_vec()).collect(),
  })
}

fn stream_record() -> StreamRecord {
  StreamRecord {
    listpack_li: Vec::new(),
    length: 0,
    last_id: StreamId::new(0, 0),
    first_id: StreamId::new(0, 0),
    max_deleted_id: StreamId::new(0, 0),
    entries_added: 0,
    group_li: Vec::new(),
  }
}

#[test]
fn snapshot_imports_all_collection_types_with_expiry() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let org = OrgId::new(5);
    let deadline = now_ms() + 60_000;
    let pos = ReplPos::new([b'a'; 40], 100);
    let mut rx = Receiver::open(&store, org).await?;
    rx.apply(
      vec![
        Action::FullResync(pos),
        entry(b"s", SnapshotValue::String(b"str".to_vec()), None),
        entry(
          b"h",
          SnapshotValue::Hash(vec![hash_field(b"f1", b"v1"), hash_field(b"f2", b"v2")]),
          Some(deadline),
        ),
        entry(
          b"l",
          SnapshotValue::List(vec![b"a".to_vec(), b"b".to_vec(), b"c".to_vec()]),
          None,
        ),
        entry(
          b"set",
          SnapshotValue::Set(vec![b"x".to_vec(), b"y".to_vec()]),
          None,
        ),
        entry(
          b"z",
          SnapshotValue::ZSet(vec![
            zset_item(b"a", -0.0),
            zset_item(b"b", 2.0),
            zset_item(b"c", 2.0),
          ]),
          None,
        ),
        entry(b"empty", SnapshotValue::Hash(Vec::new()), None),
        Action::Streaming,
      ],
      100,
    )
    .await?;
    let generation = rx.checkpoint().ok_or("missing checkpoint")?.generation;
    let mut reader = session(org, generation);
    let reply = run(
      &store,
      &mut reader,
      "GET s\r\nHGETALL h\r\nHLEN h\r\nLRANGE l 0 -1\r\nSMEMBERS set\r\n\
       ZRANGE z 0 -1 WITHSCORES\r\nZSCORE z a\r\nZCARD z\r\n",
    )
    .await?;
    assert_eq!(
      reply,
      "$3\r\nstr\r\n*4\r\n$2\r\nf1\r\n$2\r\nv1\r\n$2\r\nf2\r\n$2\r\nv2\r\n\
       :2\r\n*3\r\n$1\r\na\r\n$1\r\nb\r\n$1\r\nc\r\n*2\r\n$1\r\nx\r\n$1\r\ny\r\n\
       *6\r\n$1\r\na\r\n$1\r\n0\r\n$1\r\nb\r\n$1\r\n2\r\n$1\r\nc\r\n$1\r\n2\r\n\
       $1\r\n0\r\n:3\r\n"
    );
    assert_eq!(
      run(&store, &mut reader, "PTTL s\r\nTTL s\r\n").await?,
      ":-1\r\n:-1\r\n"
    );
    let pttl = run(&store, &mut reader, "PTTL h\r\n").await?;
    let h_pttl = pttl
      .strip_prefix(':')
      .and_then(|v| v.strip_suffix("\r\n"))
      .and_then(|v| v.parse::<i64>().ok())
      .ok_or("invalid hash pttl")?;
    assert!(
      (1..=60_000).contains(&h_pttl),
      "unexpected hash pttl {h_pttl}"
    );
    assert_eq!(
      run(&store, &mut reader, "EXISTS empty\r\n").await?,
      ":0\r\n"
    );
    TestResult::Ok(())
  })
}

#[test]
fn incremental_replay_applies_collection_commands() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let org = OrgId::new(5);
    let pos = ReplPos::new([b'a'; 40], 100);
    let mut rx = Receiver::open(&store, org).await?;
    rx.apply(
      vec![
        Action::FullResync(pos),
        entry(
          b"h",
          SnapshotValue::Hash(vec![hash_field(b"f1", b"v1"), hash_field(b"f2", b"v2")]),
          None,
        ),
        entry(
          b"l",
          SnapshotValue::List(vec![b"a".to_vec(), b"b".to_vec(), b"c".to_vec()]),
          None,
        ),
        entry(
          b"set",
          SnapshotValue::Set(vec![b"x".to_vec(), b"y".to_vec()]),
          None,
        ),
        entry(
          b"z",
          SnapshotValue::ZSet(vec![zset_item(b"a", 1.0), zset_item(b"b", 2.0)]),
          None,
        ),
        Action::Streaming,
      ],
      100,
    )
    .await?;
    let published = rx.checkpoint().ok_or("missing checkpoint")?;
    let mut reader = session(org, published.generation);
    rx.apply(
      vec![
        write(110, &[b"HSET", b"h", b"f3", b"v3"]),
        write(120, &[b"HDEL", b"h", b"f1"]),
        write(130, &[b"LPUSH", b"l", b"z"]),
        write(140, &[b"RPUSH", b"l", b"d"]),
        write(150, &[b"LPOP", b"l"]),
        write(160, &[b"RPOP", b"l"]),
        write(170, &[b"SADD", b"set", b"z"]),
        write(180, &[b"SREM", b"set", b"x"]),
        write(190, &[b"ZADD", b"z", b"3", b"d"]),
        write(200, &[b"ZREM", b"z", b"a"]),
      ],
      200,
    )
    .await?;
    let current = rx.checkpoint().ok_or("missing updated checkpoint")?;
    assert_eq!(current.generation, published.generation);
    assert_eq!(current.pos.offset, 200);
    assert_eq!(
      run(
        &store,
        &mut reader,
        "HGETALL h\r\nLRANGE l 0 -1\r\nSMEMBERS set\r\n\
         ZRANGE z 0 -1 WITHSCORES\r\n"
      )
      .await?,
      "*4\r\n$2\r\nf2\r\n$2\r\nv2\r\n$2\r\nf3\r\n$2\r\nv3\r\n\
       *3\r\n$1\r\na\r\n$1\r\nb\r\n$1\r\nc\r\n\
       *2\r\n$1\r\ny\r\n$1\r\nz\r\n\
       *4\r\n$1\r\nb\r\n$1\r\n2\r\n$1\r\nd\r\n$1\r\n3\r\n"
    );
    assert_eq!(Checkpoint::load(&store, org).await?, Some(current));
    TestResult::Ok(())
  })
}

#[test]
fn incremental_replay_applies_duplicate_zadd_members_in_order() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let org = OrgId::new(5);
    let pos = ReplPos::new([b'a'; 40], 100);
    let mut rx = Receiver::open(&store, org).await?;
    rx.apply(
      vec![
        Action::FullResync(pos),
        entry(b"z", SnapshotValue::ZSet(vec![zset_item(b"a", 1.0)]), None),
        Action::Streaming,
      ],
      100,
    )
    .await?;
    let published = rx.checkpoint().ok_or("missing checkpoint")?;
    let mut reader = session(org, published.generation);
    rx.apply(
      vec![
        write(110, &[b"ZADD", b"z", b"GT", b"5", b"a", b"2", b"a"]),
        write(120, &[b"ZADD", b"y", b"NX", b"1", b"a", b"2", b"a"]),
        write(130, &[b"ZADD", b"w", b"CH", b"1", b"a", b"2", b"a"]),
        write(140, &[b"ZADD", b"e", b"5", b"a"]),
        write(150, &[b"ZADD", b"e", b"LT", b"1", b"a", b"9", b"a"]),
        write(160, &[b"ZADD", b"x", b"XX", b"1", b"a", b"2", b"a"]),
      ],
      160,
    )
    .await?;
    let current = rx.checkpoint().ok_or("missing updated checkpoint")?;
    assert_eq!(current.generation, published.generation);
    assert_eq!(current.pos.offset, 160);
    assert_eq!(
      run(
        &store,
        &mut reader,
        "ZSCORE z a\r\nZSCORE y a\r\nZSCORE w a\r\nZSCORE e a\r\nEXISTS x\r\n"
      )
      .await?,
      "$1\r\n5\r\n$1\r\n1\r\n$1\r\n2\r\n$1\r\n1\r\n:0\r\n"
    );
    TestResult::Ok(())
  })
}

#[test]
fn snapshot_rejects_field_expiry_and_stream_without_advancing() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let org = OrgId::new(6);
    let pos = ReplPos::new([b'a'; 40], 100);
    let mut rx = Receiver::open(&store, org).await?;
    rx.apply(
      vec![
        Action::FullResync(pos),
        entry(b"x", SnapshotValue::String(b"1".to_vec()), None),
        Action::Streaming,
      ],
      100,
    )
    .await?;
    let old = rx.checkpoint().ok_or("missing old checkpoint")?;
    let mut reader = session(org, old.generation);
    let mut bad = Receiver::open(&store, org).await?;
    assert!(
      bad
        .apply(
          vec![
            Action::FullResync(ReplPos::new([b'a'; 40], 200)),
            entry(
              b"h",
              SnapshotValue::Hash(vec![HashField {
                field: b"f".to_vec(),
                value: b"v".to_vec(),
                expire_at_ms: Some(0),
              }]),
              None,
            ),
          ],
          200,
        )
        .await
        .is_err()
    );
    assert_eq!(Checkpoint::load(&store, org).await?, Some(old));
    let mut bad_stream = stream_record();
    // Mismatched length must fail closed without advancing the checkpoint.
    bad_stream.length = 1;
    let mut bad = Receiver::open(&store, org).await?;
    assert!(
      bad
        .apply(
          vec![
            Action::FullResync(ReplPos::new([b'a'; 40], 300)),
            entry(b"st", SnapshotValue::Stream(Box::new(bad_stream)), None),
            Action::Streaming,
          ],
          300,
        )
        .await
        .is_err()
    );
    assert_eq!(Checkpoint::load(&store, org).await?, Some(old));
    assert_eq!(rx.checkpoint(), Some(old));
    assert_eq!(run(&store, &mut reader, "GET x\r\n").await?, "$1\r\n1\r\n");
    assert_eq!(run(&store, &mut reader, "EXISTS h st\r\n").await?, ":0\r\n");
    TestResult::Ok(())
  })
}

#[test]
fn replay_rejects_wrongtype_and_unsupported_commands() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let org = OrgId::new(6);
    let pos = ReplPos::new([b'a'; 40], 100);
    let mut rx = Receiver::open(&store, org).await?;
    rx.apply(
      vec![
        Action::FullResync(pos),
        entry(b"x", SnapshotValue::String(b"1".to_vec()), None),
        entry(
          b"h",
          SnapshotValue::Hash(vec![hash_field(b"f", b"v")]),
          None,
        ),
        Action::Streaming,
      ],
      100,
    )
    .await?;
    let old = rx.checkpoint().ok_or("missing old checkpoint")?;
    let mut reader = session(org, old.generation);
    let mut bad = Receiver::open(&store, org).await?;
    assert!(
      bad
        .apply(
          vec![
            Action::Continue(None),
            write(110, &[b"HSET", b"x", b"f", b"v"]),
          ],
          110,
        )
        .await
        .is_err()
    );
    assert_eq!(Checkpoint::load(&store, org).await?, Some(old));
    let mut bad = Receiver::open(&store, org).await?;
    assert!(
      bad
        .apply(
          vec![Action::Continue(None), write(110, &[b"FLUSHALL"])],
          110,
        )
        .await
        .is_err()
    );
    assert_eq!(Checkpoint::load(&store, org).await?, Some(old));
    assert_eq!(rx.checkpoint(), Some(old));
    assert_eq!(
      run(&store, &mut reader, "GET x\r\nHGET h f\r\n").await?,
      "$1\r\n1\r\n$1\r\nv\r\n"
    );
    TestResult::Ok(())
  })
}
