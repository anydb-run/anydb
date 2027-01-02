use std::{env, error::Error, rc::Rc, time::Duration};

use anydb_base::{DatabaseId, OrgId, UserId, now_ms};
use anydb_ddl::SYS_VALKEY_DOMAIN_PREFIX;
use anydb_mock_kv::MemKvStore;
use anydb_spi_kv::{
  KvStore, KvTxn, LockMode as M, LockWaitPolicy as W, WriteCond, WriteItem, WriteOp,
};
use anydb_valkey_engine::{
  Access, Meter, Session,
  replica::{
    Checkpoint, GenerationState, GenerationTracker, Receiver as Rx, Receiver, ReclaimBlock,
    ReclaimCfg, list_generation_info, load_generation, load_reclaim_progress, reclaim_generation,
    reclaim_generations,
  },
};
use anydb_valkey_lua::ScriptStore;
use anydb_valkey_repl::{
  ReplPos, ReplicaAction as Action, ReplicaApply, ReplicaCfg, ReplicaWrite, SnapshotEntry,
  SnapshotValue, replica_connect, replicaof_run,
};
use hio::{
  Either, MockRuntime, Runtime,
  buf::{AsyncReadRent, WriteRentExt},
  select,
  tcp::connect_host,
  time::sleep,
};
use hio_buf::LocalBufMut;
use hio_sync::AbortSource;

mod support;
type TestResult = Result<(), Box<dyn Error>>;

fn session(org: OrgId, resource: u64, generation: u64, db: u64) -> Session {
  Session {
    org,
    resource: DatabaseId::new(resource),
    user: UserId::new(2),
    generation,
    db,
    access: Access {
      read: true,
      write: true,
      script: true,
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

fn snapshot_entry(db_id: u64, key: &[u8], value: &[u8]) -> Action {
  Action::Snapshot(SnapshotEntry {
    db_id,
    key: key.to_vec(),
    value: SnapshotValue::String(value.to_vec()),
    expire_at_ms: None,
  })
}

fn snapshot(db_id: u64, value: &[u8]) -> Action {
  snapshot_entry(db_id, b"x", value)
}

fn full(pos: ReplPos, value: &[u8]) -> Vec<Action> {
  vec![
    Action::FullResync(pos),
    snapshot(0, value),
    Action::Streaming,
  ]
}

fn write(offset: u64, cmd: &[&[u8]]) -> Action {
  Action::Write(ReplicaWrite {
    offset: Some(offset),
    arg_li: cmd.iter().map(|x| x.to_vec()).collect(),
  })
}

type R<T> = Result<T, Box<dyn Error>>;
fn ctrl(o: OrgId, t: u8, id: u64) -> Vec<u8> {
  let mut k = [SYS_VALKEY_DOMAIN_PREFIX, &o.get().to_be_bytes()].concat();
  k.push(t);
  k.extend_from_slice(&id.to_be_bytes());
  k
}
async fn raw(s: &MemKvStore, k: Vec<u8>, op: WriteOp) -> TestResult {
  let f = s.shard_fence(&k)?;
  let item = WriteItem {
    key: k,
    op,
    cond: WriteCond::None,
  };
  s.write_batch(&[f], &[item], None).await?;
  Ok(())
}
async fn publish(s: &MemKvStore, o: OrgId, r: u64, v: &[u8]) -> R<Checkpoint> {
  let mut rx = Rx::open_for(s, o, r, "a:6379").await?;
  let pos = ReplPos::new([b'a'; 40], 14);
  let mut acts = vec![Action::FullResync(pos)];
  acts.push(snapshot(0, v));
  acts.push(Action::Streaming);
  rx.apply(acts, 14).await?;
  Ok(rx.checkpoint().ok_or("missing checkpoint")?)
}
async fn get(s: &MemKvStore, o: OrgId, r: u64, g: u64, want: &str) -> TestResult {
  assert_eq!(run(s, &mut session(o, r, g, 0), "GET x\r\n").await?, want);
  Ok(())
}
async fn blk(s: &MemKvStore, o: OrgId, g: u64, t: &GenerationTracker) -> R<Option<ReclaimBlock>> {
  let c = ReclaimCfg::default();
  let out = reclaim_generation(s, o, g, t, c).await?;
  Ok(out.blocked)
}
async fn gen_of(s: &MemKvStore, o: OrgId, r: u64) -> R<u64> {
  let li = list_generation_info(s, o).await?;
  Ok(
    li.into_iter()
      .find(|i| i.resource == r)
      .ok_or("g")?
      .generation,
  )
}
#[test]
fn snapshot_and_cross_packet_transaction_publish_only_on_success() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let org = OrgId::new(3);
    let mut rx = Receiver::open(&store, org).await?;
    let pos = ReplPos::new([b'a'; 40], 14);
    let snapshot = snapshot(2, b"2");
    assert_eq!(
      rx.apply(vec![Action::FullResync(pos), snapshot], 14)
        .await?,
      None
    );
    assert_eq!(rx.ack_offset(), None);
    assert_eq!(Checkpoint::load(&store, org).await?, None);
    assert_eq!(rx.apply(vec![Action::Streaming], 14).await?, Some(14));
    assert_eq!(rx.ack_offset(), Some(14));
    let published = rx.checkpoint();
    let mut reader = session(org, 1, published.ok_or("missing snapshot")?.generation, 2);
    assert_eq!(
      rx.apply(
        vec![
          write(32, &[b"SELECT", b"2"]),
          write(40, &[b"MULTI"]),
          write(65, &[b"INCR", b"x"])
        ],
        65
      )
      .await?,
      None
    );
    assert_eq!(rx.ack_offset(), Some(14));
    assert_eq!(Checkpoint::load(&store, org).await?, published);
    assert_eq!(run(&store, &mut reader, "GET x\r\n").await?, "$1\r\n2\r\n");
    assert_eq!(rx.apply(vec![write(72, &[b"EXEC"])], 72).await?, Some(72));
    assert_eq!(rx.ack_offset(), Some(72));
    assert_eq!(rx.apply(vec![], 72).await?, Some(72));
    assert_eq!(rx.ack_offset(), Some(72));
    let state = Checkpoint::load(&store, org).await?.ok_or("checkpoint")?;
    assert_eq!(run(&store, &mut reader, "GET x\r\n").await?, "$1\r\n3\r\n");
    assert_eq!((state.db, state.pos.offset), (2, 72));
    let mut rx = Receiver::open(&store, org).await?;
    assert!(
      rx.apply(
        vec![
          Action::Continue(None),
          write(80, &[b"INCR", b"x"]),
          write(88, &[b"FLUSHALL"])
        ],
        88
      )
      .await
      .is_err()
    );
    assert_eq!(Checkpoint::load(&store, org).await?, Some(state));
    assert_eq!(run(&store, &mut reader, "GET x\r\n").await?, "$1\r\n3\r\n");
    assert!(rx.apply(vec![], 88).await.is_err());
    let mut rx = Receiver::open(&store, org).await?;
    assert!(
      rx.apply(
        vec![Action::Continue(None), write(72, &[b"INCR", b"x"])],
        72
      )
      .await
      .is_err()
    );
    assert_eq!(run(&store, &mut reader, "GET x\r\n").await?, "$1\r\n3\r\n");
    assert_eq!(Checkpoint::load(&store, org).await?, Some(state));
    TestResult::Ok(())
  })
}

#[test]
fn resource_switch_requires_a_new_snapshot_and_fences_the_old_source() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let org = OrgId::new(3);
    let pos = ReplPos::new([b'a'; 40], 14);
    let mut first = Receiver::open_for(&store, org, 1, "a:6379").await?;
    first.apply(full(pos, b"1"), 14).await?;
    let old = first.checkpoint().ok_or("old snapshot")?;
    let mut ordinary = session(org, old.generation, old.generation, 0);
    ordinary.access.replica = false;
    assert_eq!(
      run(&store, &mut ordinary, "SET x own\r\n").await?,
      "+OK\r\n"
    );
    let mut second = Receiver::open_for(&store, org, 2, "a:6379").await?;
    assert_eq!(second.checkpoint(), None);
    second.apply(full(pos, b"2"), 14).await?;
    let other = second.checkpoint().ok_or("other resource")?;
    assert!(old.generation < other.generation);
    assert_eq!(Checkpoint::load_for(&store, org, 1, "b:6379").await?, None);
    let mut replacement = Receiver::open_for(&store, org, 1, "b:6379").await?;
    assert_eq!(replacement.checkpoint(), None);
    replacement
      .apply(vec![Action::FullResync(pos), snapshot(0, b"3")], 14)
      .await?;
    assert_eq!(
      Checkpoint::load_for(&store, org, 1, "a:6379").await?,
      Some(old)
    );
    get(&store, org, 1, old.generation, "$1\r\n1\r\n").await?;
    replacement.apply(vec![Action::Streaming], 14).await?;
    let current = replacement.checkpoint().ok_or("new source")?;
    assert!(other.generation < current.generation);
    assert_eq!(Checkpoint::load_for(&store, org, 1, "a:6379").await?, None);
    assert!(
      first
        .apply(vec![write(31, &[b"INCR", b"x"])], 31)
        .await
        .is_err()
    );
    assert_eq!(
      Checkpoint::load_for(&store, org, 1, "b:6379").await?,
      Some(current)
    );
    assert_eq!(
      Checkpoint::load_for(&store, org, 2, "a:6379").await?,
      Some(other)
    );
    get(&store, org, 1, current.generation, "$1\r\n3\r\n").await?;
    get(&store, org, 2, other.generation, "$1\r\n2\r\n").await?;
    assert_eq!(
      run(&store, &mut ordinary, "GET x\r\n").await?,
      "$3\r\nown\r\n"
    );
    TestResult::Ok(())
  })
}

#[test]
fn cached_scripts_use_current_arguments_and_privileges() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store=MemKvStore::new();
    let mut s=session(OrgId::new(3), 1,1,0);
    s.access.replica=false;
    s.access.prefix=b"p:".to_vec();
    let src="return redis.call('SET',KEYS[1],ARGV[1])";
    let digest=ScriptStore::sha1hex(src.as_bytes());
    let sha=str::from_utf8(&digest)?;
    let load=format!("SCRIPT LOAD \"{src}\"\r\n");
    assert_eq!(run(&store,&mut s,&load).await?,format!("$40\r\n{sha}\r\n"));
    let proto=s.scripts.find(&digest)?;
    let call=format!("EVAL \"{src}\" 1 p:a 2\r\nEVAL \"{src}\" 1 p:b 3\r\nMGET p:a p:b\r\n");
    assert_eq!(run(&store,&mut s,&call).await?, "+OK\r\n+OK\r\n*2\r\n$1\r\n2\r\n$1\r\n3\r\n");
    assert!(Rc::ptr_eq(&proto,&s.scripts.find(&digest)?));
    let rollback="EVAL \"redis.call('SET','p:a','4');return redis.call('SET','private','5')\" 0\r\nGET p:a\r\n";
    let reply=run(&store,&mut s,rollback).await?;
    assert!(reply.contains("NOPERM") && reply.ends_with("$1\r\n2\r\n"),"{reply}");
    let call=format!("EVALSHA {sha} 1 p:a 6\r\n");
    s.access.write=false;
    assert!(run(&store,&mut s,&call).await?.contains("NOPERM"));
    s.access.write=true;
    s.access.replica=true;
    assert!(run(&store,&mut s,&call).await?.contains("READONLY"));
    s.access.replica=false;
    assert_eq!(run(&store,&mut s,"GET p:a\r\n").await?, "$1\r\n2\r\n");
    let flush=format!("SCRIPT EXISTS {sha}\r\nSCRIPT FLUSH\r\nSCRIPT EXISTS {sha}\r\n{call}");
    assert!(run(&store,&mut s,&flush).await?.starts_with("*1\r\n:1\r\n+OK\r\n*1\r\n:0\r\n-NOSCRIPT"));
    TestResult::Ok(())
  })
}

#[test]
fn ttl_and_integer_bounds_are_checked_before_mutation() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let mut s = session(OrgId::new(3), 1, 1, 0);
    s.access.replica = false;
    let cmd = "SET x 1 PXAT 9223372036854775807\r\nSET x 2 XX KEEPTTL\r\nPERSIST x\r\n";
    assert_eq!(run(&store, &mut s, cmd).await?, "+OK\r\n+OK\r\n:1\r\n");
    let cmd = "PEXPIREAT x 18446744073709551615\r\nTTL x\r\nPEXPIREAT x -1\r\nGET x\r\n";
    let reply = run(&store, &mut s, cmd).await?;
    assert!(
      reply.starts_with("-ERR") && reply.ends_with(":-1\r\n:1\r\n$-1\r\n"),
      "{reply}"
    );
    let reply = run(&store, &mut s, "SET x 01\r\nINCR x\r\nGET x\r\n").await?;
    assert!(
      reply.starts_with("+OK\r\n-ERR") && reply.ends_with("$2\r\n01\r\n"),
      "{reply}"
    );
    TestResult::Ok(())
  })
}

#[test]
fn retired_generation_waits_for_last_reader_and_keeps_visible_data() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let org = OrgId::new(3);
    let tracker = GenerationTracker::new();
    let pos = ReplPos::new([b'a'; 40], 14);
    let mut first = Receiver::open_for(&store, org, 1, "a:6379").await?;
    first.apply(full(pos, b"1"), 14).await?;
    let old = first.checkpoint().ok_or("old snapshot")?;
    let reader = tracker.acquire_reader(old.generation);
    let mut second = Receiver::open_for(&store, org, 1, "a:6379").await?;
    second.apply(full(pos, b"2"), 14).await?;
    let current = second.checkpoint().ok_or("current snapshot")?;
    assert!(old.generation < current.generation);
    assert_eq!(
      load_generation(&store, org, old.generation)
        .await?
        .map(|info| info.state),
      Some(GenerationState::Retired)
    );
    assert_eq!(
      load_generation(&store, org, current.generation)
        .await?
        .map(|info| info.state),
      Some(GenerationState::Visible)
    );
    let cfg = ReclaimCfg::default();
    let blocked = reclaim_generation(&store, org, old.generation, &tracker, cfg).await?;
    assert_eq!(blocked.blocked, Some(ReclaimBlock::Readers));
    get(&store, org, 1, old.generation, "$1\r\n1\r\n").await?;
    let visible = reclaim_generation(&store, org, current.generation, &tracker, cfg).await?;
    assert_eq!(visible.blocked, Some(ReclaimBlock::Visible));
    get(&store, org, 1, current.generation, "$1\r\n2\r\n").await?;
    drop(reader);
    let done = reclaim_generation(&store, org, old.generation, &tracker, cfg).await?;
    assert!(done.is_done(), "{done:?}");
    get(&store, org, 1, old.generation, "$-1\r\n").await?;
    get(&store, org, 1, current.generation, "$1\r\n2\r\n").await?;
    let repeat = reclaim_generation(&store, org, old.generation, &tracker, cfg).await?;
    assert!(repeat.is_done());
    assert_eq!((repeat.batches, repeat.deleted), (0, 0));
    let progress = load_reclaim_progress(&store, org, old.generation)
      .await?
      .ok_or("progress")?;
    assert!(progress.done);
    assert_eq!(progress.deleted, 1);
    TestResult::Ok(())
  })
}

#[test]
fn reclaim_skips_active_staging_and_removes_abandoned_snapshot() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let org = OrgId::new(3);
    let tracker = GenerationTracker::new();
    let pos = ReplPos::new([b'b'; 40], 20);
    let mut live = Receiver::open_for(&store, org, 1, "a:6379").await?;
    live.apply(full(pos, b"live"), 20).await?;
    let visible = live.checkpoint().ok_or("visible snapshot")?;
    let mut abandoned = Receiver::open_for(&store, org, 2, "a:6379").await?;
    abandoned
      .apply(vec![Action::FullResync(pos), snapshot(0, b"abandoned")], 20)
      .await?;
    let mut active = Receiver::open_for_tracked(&store, org, 3, "a:6379", tracker.clone()).await?;
    active
      .apply(vec![Action::FullResync(pos), snapshot(0, b"active")], 20)
      .await?;
    let info_li = list_generation_info(&store, org).await?;
    assert_eq!(info_li.len(), 3);
    let orphan = info_li
      .iter()
      .find(|info| info.resource == 2)
      .ok_or("orphan metadata")?;
    assert_eq!(orphan.state, GenerationState::Staging);
    let active_info = info_li
      .iter()
      .find(|info| info.resource == 3)
      .ok_or("active metadata")?;
    assert_eq!(active_info.state, GenerationState::Staging);
    let cfg = ReclaimCfg::default();
    let blocked = reclaim_generation(&store, org, active_info.generation, &tracker, cfg).await?;
    assert_eq!(blocked.blocked, Some(ReclaimBlock::Staging));
    get(&store, org, 3, active_info.generation, "$6\r\nactive\r\n").await?;
    let reclaimed = reclaim_generation(&store, org, orphan.generation, &tracker, cfg).await?;
    assert!(reclaimed.is_done(), "{reclaimed:?}");
    get(&store, org, 2, orphan.generation, "$-1\r\n").await?;
    assert!(
      abandoned.apply(vec![Action::Streaming], 20).await.is_err(),
      "reclaimed staging must not publish"
    );
    assert_eq!(Checkpoint::load_for(&store, org, 2, "a:6379").await?, None);
    let report_li = reclaim_generations(&store, org, &tracker, cfg).await?;
    assert_eq!(report_li.len(), 3);
    assert!(
      report_li
        .iter()
        .any(|outcome| outcome.blocked == Some(ReclaimBlock::Visible))
    );
    assert!(
      report_li
        .iter()
        .any(|outcome| outcome.blocked == Some(ReclaimBlock::Staging))
    );
    get(&store, org, 1, visible.generation, "$4\r\nlive\r\n").await?;
    active.apply(vec![Action::Streaming], 20).await?;
    let published = active.checkpoint().ok_or("active published")?;
    assert_eq!(
      load_generation(&store, org, published.generation)
        .await?
        .map(|info| info.state),
      Some(GenerationState::Visible)
    );
    assert_eq!(tracker.staging_count(published.generation), 0);
    get(&store, org, 3, published.generation, "$6\r\nactive\r\n").await?;
    TestResult::Ok(())
  })
}

#[test]
fn bounded_reclaim_resumes_progress_and_preserves_visible_generation() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let org = OrgId::new(3);
    let pos = ReplPos::new([b'c'; 40], 32);
    let mut old = Receiver::open_for(&store, org, 1, "a:6379").await?;
    let mut actions = vec![Action::FullResync(pos)];
    for idx in 0..20_u8 {
      let key = format!("k{idx:02}");
      actions.push(snapshot_entry(0, key.as_bytes(), &[idx]));
    }
    actions.push(Action::Streaming);
    old.apply(actions, 32).await?;
    let retired = old.checkpoint().ok_or("retired snapshot")?;
    let mut current = Receiver::open_for(&store, org, 1, "a:6379").await?;
    current.apply(full(pos, b"current"), 32).await?;
    let visible = current.checkpoint().ok_or("visible snapshot")?;
    let cfg = ReclaimCfg {
      batch_keys: 3,
      max_batches: 1,
    };
    let tracker = GenerationTracker::new();
    let mut calls = 0_usize;
    let mut saw_partial = false;
    loop {
      let outcome = reclaim_generation(&store, org, retired.generation, &tracker, cfg).await?;
      assert_eq!(outcome.blocked, None);
      assert!(outcome.batches <= 1, "{outcome:?}");
      assert!(outcome.deleted <= 3, "{outcome:?}");
      calls += 1;
      if outcome.is_done() {
        break;
      }
      saw_partial = true;
      assert!(!outcome.progress.cursor.is_empty());
      assert!(calls < 100, "{outcome:?}");
      if calls == 2 {
        let progress = load_reclaim_progress(&store, org, retired.generation)
          .await?
          .ok_or("partial progress")?;
        assert!(!progress.done);
        assert!(progress.deleted > 0 && progress.deleted < 20);
      }
    }
    assert!(saw_partial && calls > 1);
    let progress = load_reclaim_progress(&store, org, retired.generation)
      .await?
      .ok_or("final progress")?;
    assert!(progress.done);
    assert_eq!(progress.deleted, 20);
    assert_eq!(
      run(
        &store,
        &mut session(org, 1, retired.generation, 0),
        "GET k00\r\n"
      )
      .await?,
      "$-1\r\n"
    );
    let blocked = reclaim_generation(&store, org, visible.generation, &tracker, cfg).await?;
    assert_eq!(blocked.blocked, Some(ReclaimBlock::Visible));
    get(&store, org, 1, visible.generation, "$7\r\ncurrent\r\n").await?;
    let repeat = reclaim_generation(&store, org, retired.generation, &tracker, cfg).await?;
    assert!(repeat.is_done());
    assert_eq!((repeat.batches, repeat.deleted), (0, 0));
    TestResult::Ok(())
  })
}

#[test]
fn reclaim_is_scoped_and_protects_visible_without_position() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let s = MemKvStore::new();
    let (o, o2) = (OrgId::new(3), OrgId::new(4));
    let (t, c) = (GenerationTracker::new(), ReclaimCfg::default());
    let old = publish(&s, o, 1, b"old").await?;
    let cur = publish(&s, o, 1, b"cur").await?;
    let res2 = publish(&s, o, 2, b"res2").await?;
    let cross = publish(&s, o2, 1, b"cross").await?;
    let out = reclaim_generation(&s, o, old.generation, &t, c).await?;
    assert!(out.is_done(), "{out:?}");
    for (o, r, g, want) in [
      (o, 1, old.generation, "$-1\r\n"),
      (o, 1, cur.generation, "$3\r\ncur\r\n"),
      (o, 2, res2.generation, "$4\r\nres2\r\n"),
      (o2, 1, cross.generation, "$5\r\ncross\r\n"),
    ] {
      get(&s, o, r, g, want).await?;
    }
    let p = load_reclaim_progress(&s, o, res2.generation).await?;
    assert_eq!(p, None);
    let pos = ctrl(o, b'p', 1);
    let raw_pos = s.get(&pos, None, None).await?.ok_or("pos")?;
    raw(&s, pos.clone(), WriteOp::Delete).await?;
    let b = blk(&s, o, cur.generation, &t).await?;
    assert_eq!(b, Some(ReclaimBlock::Visible));
    get(&s, o, 1, cur.generation, "$3\r\ncur\r\n").await?;
    raw(&s, pos, WriteOp::Put(raw_pos)).await?;
    let vis = [&[1_u8][..], &1_u64.to_be_bytes()].concat();
    raw(&s, ctrl(o, b'l', old.generation), WriteOp::Put(vis)).await?;
    let b = blk(&s, o, old.generation, &t).await?;
    assert_eq!(b, Some(ReclaimBlock::Visible));
    let cp = Checkpoint::load_for(&s, o, 1, "a:6379").await?;
    assert_eq!(cp, Some(cur));
    let cp = Checkpoint::load_for(&s, o, 2, "a:6379").await?;
    assert_eq!(cp, Some(res2));
    let cp = Checkpoint::load_for(&s, o2, 1, "a:6379").await?;
    assert_eq!(cp, Some(cross));
    let info = load_generation(&s, o2, cross.generation).await?;
    assert_eq!(info.map(|i| i.state), Some(GenerationState::Visible));
    TestResult::Ok(())
  })
}
#[test]
fn partial_reclaim_blocks_staging_publish() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let s = MemKvStore::new();
    let (o, t) = (OrgId::new(3), GenerationTracker::new());
    let pos = ReplPos::new([b'b'; 40], 20);
    let mut rx = Rx::open_for(&s, o, 2, "a:6379").await?;
    let mut acts = vec![Action::FullResync(pos)];
    for i in 0..8_u8 {
      acts.push(snapshot_entry(0, format!("k{i}").as_bytes(), &[i]));
    }
    rx.apply(acts, 20).await?;
    let sg = gen_of(&s, o, 2).await?;
    let c = ReclaimCfg {
      batch_keys: 2,
      max_batches: 1,
    };
    let out = reclaim_generation(&s, o, sg, &t, c).await?;
    assert!(!out.progress.done && out.deleted > 0, "{out:?}");
    assert!(rx.apply(vec![Action::Streaming], 20).await.is_err());
    let cp = Checkpoint::load_for(&s, o, 2, "a:6379").await?;
    assert_eq!(cp, None);
    let info = load_generation(&s, o, sg).await?;
    assert_eq!(info.map(|i| i.state), Some(GenerationState::Reclaiming));
    TestResult::Ok(())
  })
}
#[test]
fn reader_and_staging_leases_release_and_guard() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let s = MemKvStore::new();
    let (o, t) = (OrgId::new(3), GenerationTracker::new());
    let pos = ReplPos::new([b'c'; 40], 22);
    let old = publish(&s, o, 1, b"old").await?;
    let _cur = publish(&s, o, 1, b"cur").await?;
    let g = old.generation;
    let (r1, r2) = (t.acquire_reader(g), t.acquire_reader(g));
    let b = blk(&s, o, g, &t).await?;
    assert_eq!(b, Some(ReclaimBlock::Readers));
    drop(r1);
    let b = blk(&s, o, g, &t).await?;
    assert_eq!(b, Some(ReclaimBlock::Readers));
    drop(r2);
    let c = ReclaimCfg::default();
    let out = reclaim_generation(&s, o, g, &t, c).await?;
    assert!(out.is_done());
    let mut d = Rx::open_for_tracked(&s, o, 2, "a:6379", t.clone()).await?;
    let mut acts = vec![Action::FullResync(pos)];
    acts.push(snapshot(0, b"drop"));
    d.apply(acts, 22).await?;
    let dg = gen_of(&s, o, 2).await?;
    assert_eq!(t.staging_count(dg), 1);
    let b = blk(&s, o, dg, &t).await?;
    assert_eq!(b, Some(ReclaimBlock::Staging));
    drop(d);
    assert_eq!(t.staging_count(dg), 0);
    let out = reclaim_generation(&s, o, dg, &t, c).await?;
    assert!(out.is_done());
    let mut q = Rx::open_for_tracked(&s, o, 3, "a:6379", t.clone()).await?;
    let mut acts = vec![Action::FullResync(pos)];
    acts.push(snapshot(0, b"bad"));
    q.apply(acts, 22).await?;
    let bg = gen_of(&s, o, 3).await?;
    assert!(q.apply(vec![Action::Continue(None)], 22).await.is_err());
    assert_eq!(t.staging_count(bg), 0);
    let out = reclaim_generation(&s, o, bg, &t, c).await?;
    assert!(out.is_done());
    TestResult::Ok(())
  })
}
#[test]
fn reclaim_rejects_bad_scope_and_reports_busy() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let s = MemKvStore::new();
    let (o, t) = (OrgId::new(3), GenerationTracker::new());
    let old = publish(&s, o, 1, b"old").await?;
    let _cur = publish(&s, o, 1, b"cur").await?;
    let og = old.generation;
    let key = ctrl(o, b'l', og);
    let mut txn = s.begin(None).await?;
    let k = [key.as_slice()];
    txn.lock_keys(&k, M::Exclusive, W::NoWait, None).await?;
    assert_eq!(blk(&s, o, og, &t).await?, Some(ReclaimBlock::Busy));
    txn.rollback().await?;
    let c = ReclaimCfg::default();
    let z = OrgId::new(0);
    for (o, g) in [(z, 1), (o, 0), (o, u64::MAX)] {
      assert!(reclaim_generation(&s, o, g, &t, c).await.is_err());
    }
    assert!(reclaim_generations(&s, z, &t, c).await.is_err());
    assert!(load_generation(&s, z, 1).await.is_err());
    let out = reclaim_generations(&s, o, &t, c).await?;
    assert!(out.iter().any(|o| o.generation == og && o.is_done()));
    let st = load_generation(&s, o, og).await?.map(|i| i.state);
    assert_eq!(st, Some(GenerationState::Retired));
    raw(&s, ctrl(o, b'l', 999), WriteOp::Put(vec![9])).await?;
    assert!(reclaim_generations(&s, o, &t, c).await.is_err());
    TestResult::Ok(())
  })
}

/// Run against a disposable loopback primary seeded with SET probe 41.
#[test]
#[ignore = "requires VALKEY_TEST_PORT on a disposable seeded primary"]
fn upstream_full_and_partial_resync() -> TestResult {
  let port = env::var("VALKEY_TEST_PORT")?.parse::<u16>()?;
  let probe_ts = 4102444800000_i64;
  Runtime::new()?.block_on(async {
    let store = MemKvStore::new();
    let org = OrgId::new(3);
    let abort = AbortSource::new();
    let mut first = None;
    for i in 0..2 {
      let mut cfg = ReplicaCfg::new("127.0.0.1", port, 6379);
      let receiver = Receiver::open(&store, org).await?;
      cfg.checkpoint = receiver.checkpoint().map(|c| c.pos);
      let token = abort.token();
      let stream = replica_connect(&cfg, &token).await?;
      let link = replicaof_run(cfg, stream, receiver, &token);
      let verify = async {
        for _ in 0..200 {
          sleep(Duration::from_millis(50)).await;
          if let Some(checkpoint) = Checkpoint::load(&store, org).await?
            && first.is_none_or(|v: Checkpoint| checkpoint.pos.offset > v.pos.offset)
          {
            return Ok::<_, Box<dyn Error>>(checkpoint);
          }
        }
        Err("timed out waiting for a checkpoint".into())
      };
      let state = match select(link, verify).await {
        Either::Left(result) => {
          result?;
          return Err("replica link stopped".into());
        }
        Either::Right(result) => result?,
      };
      if i == 0 {
        first = Some(state);
        let mut reader = session(org, 1, state.generation, 0);
        assert_eq!(
          run(&store, &mut reader, "GET probe\r\n").await?,
          "$2\r\n41\r\n"
        );
        // Issue writes while disconnected. They must be replayed once by PSYNC.
        let update = async {
          let mut primary = connect_host("127.0.0.1", port).await?;
          let cmd = format!(
            "MULTI\r\nINCR probe\r\nSET marker 9\r\nZADD zdup NX 1 a 2 a\r\n\
             PEXPIREAT probe {probe_ts} NX\r\nEXEC\r\nZSCORE zdup a\r\n"
          );
          primary.write_all(cmd.into_bytes()).await.0?;
          let expected = b"+OK\r\n+QUEUED\r\n+QUEUED\r\n+QUEUED\r\n+QUEUED\r\n\
            *4\r\n:42\r\n+OK\r\n:1\r\n:1\r\n$1\r\n1\r\n";
          let mut reply = Vec::new();
          while reply.len() < expected.len() {
            let (n, raw) = primary.read(vec![0; 128]).await;
            let n = n?;
            if n == 0 {
              break;
            }
            reply.extend_from_slice(&raw[..n]);
          }
          assert_eq!(reply, expected);
          TestResult::Ok(())
        };
        match select(update, sleep(Duration::from_secs(5))).await {
          Either::Left(result) => result?,
          Either::Right(()) => return Err("primary transaction timed out".into()),
        }
      } else {
        assert_eq!(first.map(|c| c.generation), Some(state.generation));
        let mut reader = session(org, 1, state.generation, 0);
        reader.access.replica = false;
        assert_eq!(
          run(
            &store,
            &mut reader,
            "MGET probe marker\r\nZSCORE zdup a\r\n"
          )
          .await?,
          "*2\r\n$2\r\n42\r\n$1\r\n9\r\n$1\r\n1\r\n"
        );
        let pttl = run(&store, &mut reader, "PTTL probe\r\n").await?;
        let ms = pttl.trim_end().strip_prefix(':').ok_or("pttl")?;
        let ms = ms.parse::<i64>()?;
        assert!((ms - (probe_ts - now_ms() as i64)).abs() < 5_000, "{pttl}");
        let (t1, t2) = (probe_ts + 1, probe_ts + 2);
        let cmd = format!(
          "DEL c\r\nPEXPIREAT c {probe_ts} NX\r\nPEXPIREAT c {probe_ts} XX\r\n\
           PEXPIREAT c {probe_ts} GT\r\nPEXPIREAT c {probe_ts} LT\r\nSET c 1\r\n\
           PEXPIREAT c {probe_ts} XX\r\nPEXPIREAT c {probe_ts} GT\r\n\
           PEXPIREAT c {probe_ts} XX GT\r\nPEXPIREAT c {probe_ts} XX LT\r\n\
           PEXPIREAT c {probe_ts} NX NX\r\nPEXPIREAT c {probe_ts} NX\r\n\
           PEXPIREAT c {probe_ts} XX\r\nPEXPIREAT c {probe_ts} GT\r\n\
           PEXPIREAT c {probe_ts} LT\r\nPEXPIREAT c {t1} GT\r\n\
           PEXPIREAT c {t1} XX GT\r\nPEXPIREAT c {t2} XX GT\r\n\
           PEXPIREAT c {t1} XX LT\r\nPEXPIREAT c {t1} XX LT\r\n\
           PEXPIREAT c {probe_ts} LT\r\nPEXPIREAT c {probe_ts} NX XX\r\n\
           PEXPIREAT c {probe_ts} NX GT\r\nPEXPIREAT c {probe_ts} NX LT\r\n\
           PEXPIREAT c {probe_ts} GT LT\r\n\
           PEXPIREAT c -1 GT\r\nPEXPIREAT c -1 LT\r\nEXISTS c\r\n\
           SET p 1\r\nPEXPIREAT p {probe_ts} LT\r\nSET p2 1\r\nPEXPIREAT p2 {probe_ts} NX\r\n"
        );
        let replica_reply = run(&store, &mut reader, &cmd).await?;
        let mut primary = connect_host("127.0.0.1", port).await?;
        primary.write_all(cmd.into_bytes()).await.0?;
        let mut raw = Vec::new();
        while support::resp_frames(&raw) < support::resp_frames(replica_reply.as_bytes()) {
          let (n, buf) = primary.read(vec![0_u8; 1024]).await;
          let n = n?;
          assert_ne!(n, 0, "primary closed before replying");
          raw.extend_from_slice(&buf[..n]);
        }
        assert_eq!(replica_reply, str::from_utf8(&raw)?);
      }
    }
    TestResult::Ok(())
  })
}
