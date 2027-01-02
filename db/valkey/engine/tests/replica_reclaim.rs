use std::error::Error;

use anydb_base::{DatabaseId, OrgId, UserId, now_ms};
use anydb_ddl::valkey_gen_range;
use anydb_mock_kv::MemKvStore;
use anydb_spi_kv::{KeyRange, KvStore, WriteCond, WriteItem, WriteOp};
use anydb_valkey_engine::{
  Access, Meter, Session,
  replica::{
    Checkpoint, GenerationState, GenerationTracker, READER_LEASE_TTL_MS, ReaderBoard, ReaderLease,
    Receiver, ReclaimBlock, ReclaimCfg, list_generation_info, load_generation, load_reader_lease,
    load_reclaim_progress, reader_key, reader_owner, reclaim_generation, reclaim_generations,
    release_lease, save_reader_lease, try_acquire_lease,
  },
};
use anydb_valkey_lua::ScriptStore;
use anydb_valkey_repl::{
  ReplPos, ReplicaAction as Action, ReplicaApply, ReplicaWrite, SnapshotEntry, SnapshotValue,
};
use hio::MockRuntime;
use hio_buf::LocalBufMut;
use hio_sync::AbortSource;

type TestResult = Result<(), Box<dyn Error>>;

fn session(org: OrgId, resource: u64, generation: u64) -> Session {
  Session {
    org,
    resource: DatabaseId::new(resource),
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

async fn get(
  store: &MemKvStore,
  org: OrgId,
  resource: u64,
  generation: u64,
  want: &str,
) -> TestResult {
  let (tx, _rx) = anydb_usage::channel_pair(1);
  let meter = Meter::new(tx.sink());
  let mut out = LocalBufMut::new();
  let abort = AbortSource::new();
  let mut session = session(org, resource, generation);
  let raw = "GET x\r\n";
  assert_eq!(
    session
      .pipeline(store, &meter, raw.as_bytes(), &mut out, &abort.token())
      .await?,
    raw.len()
  );
  assert_eq!(str::from_utf8(out.as_slice())?, want);
  TestResult::Ok(())
}

fn snapshot(value: &[u8]) -> Action {
  snapshot_kv(b"x", value)
}

fn snapshot_kv(key: &[u8], value: &[u8]) -> Action {
  Action::Snapshot(SnapshotEntry {
    db_id: 0,
    key: key.to_vec(),
    value: SnapshotValue::String(value.to_vec()),
    expire_at_ms: None,
  })
}

fn full(pos: ReplPos, value: &[u8]) -> Vec<Action> {
  vec![Action::FullResync(pos), snapshot(value), Action::Streaming]
}

fn write(offset: u64, cmd: &[&[u8]]) -> Action {
  Action::Write(ReplicaWrite {
    offset: Some(offset),
    arg_li: cmd.iter().map(|x| x.to_vec()).collect(),
  })
}

async fn data_keys(
  store: &MemKvStore,
  org: OrgId,
  generation: u64,
) -> Result<usize, Box<dyn Error>> {
  let (start, end) = valkey_gen_range(org.get(), generation);
  let pair_li = store
    .scan(&KeyRange::forward(start, end, 1024), None, None)
    .await?;
  Ok(pair_li.len())
}

async fn resource_generation(
  store: &MemKvStore,
  org: OrgId,
  resource: u64,
) -> Result<u64, Box<dyn Error>> {
  list_generation_info(store, org)
    .await?
    .into_iter()
    .find(|info| info.resource == resource)
    .map(|info| info.generation)
    .ok_or_else(|| "missing generation".into())
}

async fn raw_put(store: &MemKvStore, key: Vec<u8>, value: Vec<u8>) -> TestResult {
  let fence = store.shard_fence(&key)?;
  let item = WriteItem {
    key,
    op: WriteOp::Put(value),
    cond: WriteCond::None,
  };
  store.write_batch(&[fence], &[item], None).await?;
  TestResult::Ok(())
}

#[test]
fn durable_reader_leases_block_reclaim_until_released() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let org = OrgId::new(3);
    let tracker = GenerationTracker::new();
    let cfg = ReclaimCfg::default();
    let pos = ReplPos::new([b'a'; 40], 14);
    let mut first = Receiver::open_for(&store, org, 1, "a:6379").await?;
    first.apply(full(pos, b"old"), 14).await?;
    let old = first.checkpoint().ok_or("old snapshot")?;
    let mut second = Receiver::open_for(&store, org, 1, "a:6379").await?;
    second.apply(full(pos, b"new"), 14).await?;
    let current = second.checkpoint().ok_or("current snapshot")?;
    assert!(old.generation < current.generation);
    // Two worker cores of two nodes each read the retired generation.
    let left = ReaderBoard::new(11, 0);
    let right = ReaderBoard::new(12, 1);
    let left_pin = left.pin(&store, org, 1, old.generation, now_ms()).await?;
    let right_pin = right.pin(&store, org, 1, old.generation, now_ms()).await?;
    assert!(left.is_pinned(org, 1, old.generation));
    for board in [&left, &right] {
      let lease = load_reader_lease(&store, org, 1, board.owner())
        .await?
        .ok_or("missing reader lease")?;
      assert_eq!(lease.generation_li, vec![old.generation]);
      assert!(lease.expire_ms > now_ms());
    }
    let blocked = reclaim_generation(&store, org, old.generation, &tracker, cfg).await?;
    assert_eq!(blocked.blocked, Some(ReclaimBlock::Readers));
    get(&store, org, 1, old.generation, "$3\r\nold\r\n").await?;
    // Releasing one core keeps the protection of the other core.
    drop(left_pin);
    left.refresh(&store, now_ms()).await?;
    let released = load_reader_lease(&store, org, 1, left.owner())
      .await?
      .ok_or("missing released lease")?;
    assert!(released.generation_li.is_empty());
    assert_eq!(released.expire_ms, 0);
    let blocked = reclaim_generation(&store, org, old.generation, &tracker, cfg).await?;
    assert_eq!(blocked.blocked, Some(ReclaimBlock::Readers));
    drop(right_pin);
    right.refresh(&store, now_ms()).await?;
    let reclaimed = reclaim_generation(&store, org, old.generation, &tracker, cfg).await?;
    assert!(reclaimed.is_done(), "{reclaimed:?}");
    assert_eq!(data_keys(&store, org, old.generation).await?, 0);
    get(&store, org, 1, old.generation, "$-1\r\n").await?;
    get(&store, org, 1, current.generation, "$3\r\nnew\r\n").await?;
    // A repeated pass never grows the current generation or its checkpoint.
    for _ in 0..2 {
      let report_li = reclaim_generations(&store, org, &tracker, cfg).await?;
      assert!(
        report_li.iter().all(|outcome| outcome.deleted == 0),
        "{report_li:?}"
      );
    }
    assert_eq!(
      Checkpoint::load_for(&store, org, 1, "a:6379").await?,
      Some(current)
    );
    get(&store, org, 1, current.generation, "$3\r\nnew\r\n").await?;
    TestResult::Ok(())
  })
}

#[test]
fn expired_reader_lease_and_orphan_staging_are_reclaimed() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let org = OrgId::new(3);
    let tracker = GenerationTracker::new();
    let cfg = ReclaimCfg::default();
    let pos = ReplPos::new([b'b'; 40], 20);
    let mut live = Receiver::open_for(&store, org, 1, "a:6379").await?;
    live.apply(full(pos, b"live"), 20).await?;
    let visible = live.checkpoint().ok_or("visible snapshot")?;
    // A half-written snapshot of a worker that stopped before publishing.
    let started = now_ms();
    let token = try_acquire_lease(&store, org, 2, 11, 5_000, started)
      .await?
      .ok_or("missing write lease")?;
    let mut crashed = Receiver::open_for(&store, org, 2, "a:6379")
      .await?
      .with_lease(token);
    crashed
      .apply(vec![Action::FullResync(pos), snapshot(b"half")], 20)
      .await?;
    let orphan = resource_generation(&store, org, 2).await?;
    assert_eq!(
      load_generation(&store, org, orphan)
        .await?
        .map(|info| info.state),
      Some(GenerationState::Staging)
    );
    // The live write lease keeps the active staging generation protected.
    let blocked = reclaim_generation(&store, org, orphan, &tracker, cfg).await?;
    assert_eq!(blocked.blocked, Some(ReclaimBlock::Staging));
    drop(crashed);
    assert!(release_lease(&store, org, 2, token).await?);
    let reclaimed = reclaim_generation(&store, org, orphan, &tracker, cfg).await?;
    assert!(reclaimed.is_done(), "{reclaimed:?}");
    assert_eq!(
      load_generation(&store, org, orphan)
        .await?
        .map(|info| info.state),
      Some(GenerationState::Reclaiming)
    );
    assert_eq!(Checkpoint::load_for(&store, org, 2, "a:6379").await?, None);
    assert_eq!(data_keys(&store, org, orphan).await?, 0);
    get(&store, org, 1, visible.generation, "$4\r\nlive\r\n").await?;
    // A worker that stops renewing loses its protection after the lease expiry.
    let mut next = Receiver::open_for(&store, org, 1, "a:6379").await?;
    next.apply(full(pos, b"next"), 20).await?;
    let current = next.checkpoint().ok_or("current snapshot")?;
    let board = ReaderBoard::new(21, 0);
    let pin = board
      .pin(&store, org, 1, visible.generation, now_ms())
      .await?;
    let blocked = reclaim_generation(&store, org, visible.generation, &tracker, cfg).await?;
    assert_eq!(blocked.blocked, Some(ReclaimBlock::Readers));
    // Simulate a worker that stopped renewing: its durable lease runs out.
    let expired = ReaderLease {
      expire_ms: now_ms().saturating_sub(1),
      generation_li: vec![visible.generation],
    };
    save_reader_lease(&store, org, 1, board.owner(), &expired).await?;
    let reclaimed = reclaim_generation(&store, org, visible.generation, &tracker, cfg).await?;
    assert!(reclaimed.is_done(), "{reclaimed:?}");
    assert_eq!(data_keys(&store, org, visible.generation).await?, 0);
    drop(pin);
    // A worker whose own lease already expired refuses to read its generation.
    let late = ReaderBoard::new(22, 0);
    let stale_start = now_ms() - READER_LEASE_TTL_MS - 1;
    let late_pin = late
      .pin(&store, org, 1, current.generation, stale_start)
      .await?;
    assert!(!late.is_pinned(org, 1, current.generation));
    drop(late_pin);
    late.refresh(&store, now_ms()).await?;
    get(&store, org, 1, current.generation, "$4\r\nnext\r\n").await?;
    TestResult::Ok(())
  })
}

#[test]
fn reader_board_aggregates_generations_and_bounds_writes() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let org = OrgId::new(3);
    let board = ReaderBoard::new(7, 2);
    let start = now_ms();
    let first = board.pin(&store, org, 1, 4, start).await?;
    let lease = load_reader_lease(&store, org, 1, board.owner())
      .await?
      .ok_or("missing lease")?;
    assert_eq!(lease.generation_li, vec![4]);
    let expire_ms = lease.expire_ms;
    assert_eq!(expire_ms, start + READER_LEASE_TTL_MS);
    // A second session of the same generation adds no lease write.
    let second = board.pin(&store, org, 1, 4, start).await?;
    let lease = load_reader_lease(&store, org, 1, board.owner())
      .await?
      .ok_or("missing lease")?;
    assert_eq!(lease.expire_ms, expire_ms);
    // Renewal happens once the lease is close to expiry, not per pin.
    board.refresh(&store, start + 1).await?;
    let lease = load_reader_lease(&store, org, 1, board.owner())
      .await?
      .ok_or("missing lease")?;
    assert_eq!(lease.expire_ms, expire_ms);
    board
      .refresh(&store, start + READER_LEASE_TTL_MS / 2 + 1)
      .await?;
    let lease = load_reader_lease(&store, org, 1, board.owner())
      .await?
      .ok_or("missing lease")?;
    assert!(lease.expire_ms > expire_ms);
    // A new generation of the same resource joins the aggregated lease.
    let third = board.pin(&store, org, 1, 5, start).await?;
    let lease = load_reader_lease(&store, org, 1, board.owner())
      .await?
      .ok_or("missing lease")?;
    assert_eq!(lease.generation_li, vec![4, 5]);
    assert!(board.is_pinned(org, 1, 4) && board.is_pinned(org, 1, 5));
    // Dropping one session of a generation keeps the other one pinned.
    drop(first);
    board.refresh(&store, now_ms()).await?;
    assert!(board.is_pinned(org, 1, 4));
    drop(second);
    drop(third);
    board.refresh(&store, now_ms()).await?;
    assert!(!board.is_pinned(org, 1, 4));
    let released = load_reader_lease(&store, org, 1, board.owner())
      .await?
      .ok_or("missing lease")?;
    assert!(released.generation_li.is_empty());
    assert_eq!(released.expire_ms, 0);
    TestResult::Ok(())
  })
}

#[test]
fn stale_reader_generation_is_refused_and_repins_current() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let org = OrgId::new(3);
    let pos = ReplPos::new([b'c'; 40], 14);
    let mut first = Receiver::open_for(&store, org, 1, "a:6379").await?;
    first.apply(full(pos, b"one"), 14).await?;
    let old = first.checkpoint().ok_or("old snapshot")?;
    let mut second = Receiver::open_for(&store, org, 1, "a:6379").await?;
    second
      .apply(
        vec![Action::FullResync(pos), snapshot(b"two"), Action::Streaming],
        14,
      )
      .await?;
    let current = second.checkpoint().ok_or("current snapshot")?;
    assert!(old.generation < current.generation);
    let board = ReaderBoard::new(9, 0);
    // Pinning a generation the resource already replaced writes its lease so a
    // caller that rechecks the checkpoint can move to the current generation.
    let stale = board.pin(&store, org, 1, old.generation, now_ms()).await?;
    assert_eq!(stale.generation(), old.generation);
    drop(stale);
    let fresh = board
      .pin(&store, org, 1, current.generation, now_ms())
      .await?;
    let lease = load_reader_lease(&store, org, 1, board.owner())
      .await?
      .ok_or("missing lease")?;
    assert_eq!(lease.generation_li, vec![current.generation]);
    board.refresh(&store, now_ms()).await?;
    assert!(board.is_pinned(org, 1, current.generation));
    drop(fresh);
    board.refresh(&store, now_ms()).await?;
    let tracker = GenerationTracker::new();
    let reclaimed =
      reclaim_generation(&store, org, old.generation, &tracker, ReclaimCfg::default()).await?;
    assert!(reclaimed.is_done(), "{reclaimed:?}");
    let advanced = second
      .apply(vec![write(32, &[b"SET", b"x", b"done"])], 32)
      .await?;
    assert_eq!(advanced, Some(32));
    get(&store, org, 1, current.generation, "$4\r\ndone\r\n").await?;
    assert_eq!(
      Checkpoint::load_for(&store, org, 1, "a:6379")
        .await?
        .map(|c| c.generation),
      Some(current.generation)
    );
    TestResult::Ok(())
  })
}

#[test]
fn three_generation_switch_keeps_inflight_reader_and_reclaims_orphan() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let org = OrgId::new(3);
    let tracker = GenerationTracker::new();
    let cfg = ReclaimCfg::default();
    let pos = ReplPos::new([b'd'; 40], 40);
    let mut first = Receiver::open_for(&store, org, 1, "a:6379").await?;
    first.apply(full(pos, b"g1"), 40).await?;
    let g1 = first.checkpoint().ok_or("g1")?;
    let mut second = Receiver::open_for(&store, org, 1, "a:6379").await?;
    second.apply(full(pos, b"g2"), 40).await?;
    let g2 = second.checkpoint().ok_or("g2")?;
    let mut third = Receiver::open_for(&store, org, 1, "a:6379").await?;
    third.apply(full(pos, b"g3"), 40).await?;
    let g3 = third.checkpoint().ok_or("g3")?;
    assert!(g1.generation < g2.generation && g2.generation < g3.generation);
    // One old session still reads the first retired generation.
    let board = ReaderBoard::new(31, 0);
    let pin = board.pin(&store, org, 1, g1.generation, now_ms()).await?;
    assert!(board.pin_live(&pin));
    let blocked = reclaim_generation(&store, org, g1.generation, &tracker, cfg).await?;
    assert_eq!(blocked.blocked, Some(ReclaimBlock::Readers));
    // The middle retired generation has no reader and reclaims immediately.
    let middle = reclaim_generation(&store, org, g2.generation, &tracker, cfg).await?;
    assert!(middle.is_done(), "{middle:?}");
    assert_eq!(data_keys(&store, org, g2.generation).await?, 0);
    let visible = reclaim_generation(&store, org, g3.generation, &tracker, cfg).await?;
    assert_eq!(visible.blocked, Some(ReclaimBlock::Visible));
    get(&store, org, 1, g3.generation, "$2\r\ng3\r\n").await?;
    // A full resync interrupted halfway leaves an orphan staging generation.
    let token = try_acquire_lease(&store, org, 2, 31, 5_000, now_ms())
      .await?
      .ok_or("missing write lease")?;
    let mut crashed = Receiver::open_for(&store, org, 2, "a:6379")
      .await?
      .with_lease(token);
    crashed
      .apply(vec![Action::FullResync(pos), snapshot(b"half")], 40)
      .await?;
    let orphan = resource_generation(&store, org, 2).await?;
    let active = reclaim_generation(&store, org, orphan, &tracker, cfg).await?;
    assert_eq!(active.blocked, Some(ReclaimBlock::Staging));
    drop(crashed);
    assert!(release_lease(&store, org, 2, token).await?);
    let reclaimed_orphan = reclaim_generation(&store, org, orphan, &tracker, cfg).await?;
    assert!(reclaimed_orphan.is_done(), "{reclaimed_orphan:?}");
    assert_eq!(data_keys(&store, org, orphan).await?, 0);
    // Releasing the last old reader allows the first generation to vanish.
    drop(pin);
    board.refresh(&store, now_ms()).await?;
    let reclaimed = reclaim_generation(&store, org, g1.generation, &tracker, cfg).await?;
    assert!(reclaimed.is_done(), "{reclaimed:?}");
    assert_eq!(data_keys(&store, org, g1.generation).await?, 0);
    get(&store, org, 1, g1.generation, "$-1\r\n").await?;
    get(&store, org, 1, g3.generation, "$2\r\ng3\r\n").await?;
    let checkpoint = Checkpoint::load_for(&store, org, 1, "a:6379").await?;
    assert_eq!(checkpoint, Some(g3));
    for _ in 0..2 {
      let report_li = reclaim_generations(&store, org, &tracker, cfg).await?;
      assert!(
        report_li.iter().all(|outcome| outcome.deleted == 0),
        "{report_li:?}"
      );
    }
    assert_eq!(
      Checkpoint::load_for(&store, org, 1, "a:6379").await?,
      Some(g3)
    );
    get(&store, org, 1, g3.generation, "$2\r\ng3\r\n").await?;
    TestResult::Ok(())
  })
}

#[test]
fn four_owners_of_two_nodes_and_two_cores_block_until_all_release() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let org = OrgId::new(3);
    let tracker = GenerationTracker::new();
    let cfg = ReclaimCfg::default();
    let pos = ReplPos::new([b'e'; 40], 14);
    let mut old = Receiver::open_for(&store, org, 1, "a:6379").await?;
    old.apply(full(pos, b"old"), 14).await?;
    let retired = old.checkpoint().ok_or("old snapshot")?;
    let mut current = Receiver::open_for(&store, org, 1, "a:6379").await?;
    current.apply(full(pos, b"cur"), 14).await?;
    let visible = current.checkpoint().ok_or("current snapshot")?;
    let boards = [
      ReaderBoard::new(11, 0),
      ReaderBoard::new(11, 1),
      ReaderBoard::new(12, 0),
      ReaderBoard::new(12, 1),
    ];
    let mut owners = boards.iter().map(|board| board.owner()).collect::<Vec<_>>();
    owners.sort_unstable();
    owners.dedup();
    assert_eq!(owners.len(), 4);
    let mut pins = Vec::new();
    for board in &boards {
      let pin = board
        .pin(&store, org, 1, retired.generation, now_ms())
        .await?;
      assert!(board.pin_live(&pin));
      let lease = load_reader_lease(&store, org, 1, board.owner())
        .await?
        .ok_or("missing reader lease")?;
      assert_eq!(lease.generation_li, vec![retired.generation]);
      pins.push(Some(pin));
    }
    for idx in 0..boards.len() {
      let blocked = reclaim_generation(&store, org, retired.generation, &tracker, cfg).await?;
      assert_eq!(blocked.blocked, Some(ReclaimBlock::Readers), "owner {idx}");
      pins[idx] = None;
      boards[idx].refresh(&store, now_ms()).await?;
    }
    let reclaimed = reclaim_generation(&store, org, retired.generation, &tracker, cfg).await?;
    assert!(reclaimed.is_done(), "{reclaimed:?}");
    assert_eq!(data_keys(&store, org, retired.generation).await?, 0);
    for board in &boards {
      let lease = load_reader_lease(&store, org, 1, board.owner())
        .await?
        .ok_or("missing released lease")?;
      assert!(lease.generation_li.is_empty());
      assert_eq!(lease.expire_ms, 0);
    }
    get(&store, org, 1, visible.generation, "$3\r\ncur\r\n").await?;
    TestResult::Ok(())
  })
}

#[test]
fn bounded_reclaim_resumes_after_restart_and_keeps_current_generation() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let org = OrgId::new(3);
    let pos = ReplPos::new([b'f'; 40], 40);
    let mut old = Receiver::open_for(&store, org, 1, "a:6379").await?;
    let mut actions = vec![Action::FullResync(pos)];
    for idx in 0..18_u8 {
      actions.push(snapshot_kv(format!("k{idx:02}").as_bytes(), &[idx]));
    }
    actions.push(Action::Streaming);
    old.apply(actions, 40).await?;
    let retired = old.checkpoint().ok_or("retired snapshot")?;
    let mut current = Receiver::open_for(&store, org, 1, "a:6379").await?;
    current.apply(full(pos, b"cur"), 40).await?;
    let visible = current.checkpoint().ok_or("current snapshot")?;
    let cfg = ReclaimCfg {
      batch_keys: 2,
      max_batches: 1,
    };
    let first_tracker = GenerationTracker::new();
    let first = reclaim_generation(&store, org, retired.generation, &first_tracker, cfg).await?;
    assert_eq!(first.blocked, None, "{first:?}");
    assert!(!first.is_done(), "{first:?}");
    assert_eq!(first.batches, 1);
    assert!(first.deleted > 0 && first.deleted < 18, "{first:?}");
    let progress = load_reclaim_progress(&store, org, retired.generation)
      .await?
      .ok_or("partial progress")?;
    assert!(!progress.done);
    assert!(!progress.cursor.is_empty());
    assert_eq!(progress.deleted, first.deleted);
    // A restarted worker builds a fresh tracker and resumes from durable progress.
    let resumed_tracker = GenerationTracker::new();
    let mut calls = 1_usize;
    let mut total_deleted = first.deleted;
    loop {
      let outcome =
        reclaim_generation(&store, org, retired.generation, &resumed_tracker, cfg).await?;
      assert_eq!(outcome.blocked, None, "{outcome:?}");
      assert!(outcome.batches <= 1, "{outcome:?}");
      assert!(outcome.deleted <= 2, "{outcome:?}");
      total_deleted = total_deleted.saturating_add(outcome.deleted);
      calls += 1;
      if outcome.is_done() {
        break;
      }
      assert!(calls < 100, "{outcome:?}");
    }
    assert!(calls > 1);
    assert_eq!(total_deleted, 18);
    assert_eq!(data_keys(&store, org, retired.generation).await?, 0);
    let final_progress = load_reclaim_progress(&store, org, retired.generation)
      .await?
      .ok_or("final progress")?;
    assert!(final_progress.done);
    assert_eq!(final_progress.deleted, 18);
    let repeat = reclaim_generation(&store, org, retired.generation, &resumed_tracker, cfg).await?;
    assert!(repeat.is_done(), "{repeat:?}");
    assert_eq!((repeat.batches, repeat.deleted), (0, 0));
    let blocked =
      reclaim_generation(&store, org, visible.generation, &resumed_tracker, cfg).await?;
    assert_eq!(blocked.blocked, Some(ReclaimBlock::Visible));
    assert_eq!(
      Checkpoint::load_for(&store, org, 1, "a:6379").await?,
      Some(visible)
    );
    get(&store, org, 1, visible.generation, "$3\r\ncur\r\n").await?;
    TestResult::Ok(())
  })
}

#[test]
fn reader_lease_writes_stay_flat_when_read_traffic_doubles() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let org = OrgId::new(3);
    let pos = ReplPos::new([b'1'; 40], 14);
    let mut receiver = Receiver::open_for(&store, org, 1, "a:6379").await?;
    receiver.apply(full(pos, b"v"), 14).await?;
    let current = receiver.checkpoint().ok_or("current snapshot")?;
    let board = ReaderBoard::new(41, 0);
    let start = now_ms();
    let before = store.mutation_cnt();
    let base = board.pin(&store, org, 1, current.generation, start).await?;
    let after_first = store.mutation_cnt();
    assert_eq!(after_first - before, 1);
    // Refreshing inside the same lease period writes nothing.
    board.refresh(&store, start + 1).await?;
    let steady = store.mutation_cnt();
    assert_eq!(steady, after_first);
    let small_reads = 8_u8;
    let mut small_pins = Vec::new();
    for _ in 0..small_reads {
      small_pins.push(
        board
          .pin(&store, org, 1, current.generation, start + 1)
          .await?,
      );
    }
    for _ in 0..small_reads {
      get(&store, org, 1, current.generation, "$1\r\nv\r\n").await?;
    }
    let small_writes = store.mutation_cnt();
    assert_eq!(small_writes, steady);
    let large_reads = 16_u8;
    let mut large_pins = Vec::new();
    for _ in 0..large_reads {
      large_pins.push(
        board
          .pin(&store, org, 1, current.generation, start + 1)
          .await?,
      );
    }
    for _ in 0..large_reads {
      get(&store, org, 1, current.generation, "$1\r\nv\r\n").await?;
    }
    let large_writes = store.mutation_cnt();
    assert_eq!(large_writes, small_writes);
    assert_eq!(large_writes, steady);
    // Dropping sessions alone never writes a lease record.
    drop(large_pins);
    drop(small_pins);
    drop(base);
    assert_eq!(store.mutation_cnt(), steady);
    board.refresh(&store, start + 1).await?;
    let released = load_reader_lease(&store, org, 1, board.owner())
      .await?
      .ok_or("missing released lease")?;
    assert!(released.generation_li.is_empty());
    assert_eq!(released.expire_ms, 0);
    TestResult::Ok(())
  })
}

#[test]
fn expired_reader_epoch_is_not_revived_by_a_new_pin() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let org = OrgId::new(3);
    let board = ReaderBoard::new(51, 0);
    let start = now_ms();
    let old_pin = board.pin(&store, org, 1, 4, start).await?;
    assert!(board.pin_live(&old_pin));
    let later = start + READER_LEASE_TTL_MS + 1;
    // A new session pinning the same generation after expiry opens a fresh
    // epoch, so the expired session never regains protection.
    let revived = board.pin(&store, org, 1, 4, later).await?;
    assert!(board.is_pinned(org, 1, 4));
    assert!(board.pin_live(&revived));
    assert!(!board.pin_live(&old_pin));
    let lease = load_reader_lease(&store, org, 1, board.owner())
      .await?
      .ok_or("missing lease")?;
    assert_eq!(lease.generation_li, vec![4]);
    assert_eq!(lease.expire_ms, later + READER_LEASE_TTL_MS);
    // Dropping a pin from the old epoch never decrements the new session.
    drop(old_pin);
    // Refreshing after the stale epoch dropped must keep the fresh session
    // protected and never decrement its pinned count.
    board.refresh(&store, later).await?;
    let lease = load_reader_lease(&store, org, 1, board.owner())
      .await?
      .ok_or("missing lease")?;
    assert_eq!(lease.generation_li, vec![4]);
    assert!(board.pin_live(&revived));
    drop(revived);
    let new_pin = board.pin(&store, org, 1, 5, later).await?;
    assert!(!board.is_pinned(org, 1, 4));
    assert!(board.pin_live(&new_pin));
    let lease = load_reader_lease(&store, org, 1, board.owner())
      .await?
      .ok_or("missing lease")?;
    assert_eq!(lease.generation_li, vec![5]);
    assert_eq!(lease.expire_ms, later + READER_LEASE_TTL_MS);
    drop(new_pin);
    board.refresh(&store, later).await?;
    let released = load_reader_lease(&store, org, 1, board.owner())
      .await?
      .ok_or("missing released lease")?;
    assert!(released.generation_li.is_empty());
    assert_eq!(released.expire_ms, 0);
    TestResult::Ok(())
  })
}

#[test]
fn corrupted_reader_lease_fails_closed_and_blocks_reclaim() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let org = OrgId::new(3);
    let tracker = GenerationTracker::new();
    let cfg = ReclaimCfg::default();
    let pos = ReplPos::new([b'2'; 40], 14);
    let mut old = Receiver::open_for(&store, org, 1, "a:6379").await?;
    old.apply(full(pos, b"old"), 14).await?;
    let retired = old.checkpoint().ok_or("old snapshot")?;
    let mut current = Receiver::open_for(&store, org, 1, "a:6379").await?;
    current.apply(full(pos, b"cur"), 14).await?;
    let visible = current.checkpoint().ok_or("current snapshot")?;
    let key = reader_key(org, 1, reader_owner(77, 0));
    raw_put(&store, key.clone(), vec![0_u8; 7]).await?;
    assert_eq!(
      store.get(&key, None, None).await?.map(|raw| raw.len()),
      Some(7)
    );
    assert!(
      reclaim_generation(&store, org, retired.generation, &tracker, cfg)
        .await
        .is_err()
    );
    assert!(data_keys(&store, org, retired.generation).await? > 0);
    // Removing the damaged record lets the bounded reclaim complete.
    let fence = store.shard_fence(&key)?;
    let item = WriteItem {
      key,
      op: WriteOp::Delete,
      cond: WriteCond::None,
    };
    store.write_batch(&[fence], &[item], None).await?;
    let reclaimed = reclaim_generation(&store, org, retired.generation, &tracker, cfg).await?;
    assert!(reclaimed.is_done(), "{reclaimed:?}");
    assert_eq!(data_keys(&store, org, retired.generation).await?, 0);
    get(&store, org, 1, visible.generation, "$3\r\ncur\r\n").await?;
    TestResult::Ok(())
  })
}
