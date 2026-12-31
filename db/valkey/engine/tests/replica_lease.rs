use std::error::Error;

use anydb_base::{DatabaseId, OrgId, UserId, now_ms};
use anydb_ddl::{VALKEY_SPACE_ROTATION, ValkeyDbHead, valkey_meta_key};
use anydb_mock_kv::MemKvStore;
use anydb_spi_kv::{KvStore, KvTxn, LockMode, LockWaitPolicy, WriteCond, WriteItem, WriteOp};
use anydb_valkey_engine::{
  Access, Meter, Session,
  replica::{
    Checkpoint, LeaseToken, Receiver, lease_key, list_generation_info, release_lease, renew_lease,
    try_acquire_lease,
  },
};
use anydb_valkey_lua::ScriptStore;
use anydb_valkey_repl::{
  Error as ReplError, ReplPos, ReplicaAction as Action, ReplicaApply, ReplicaWrite, SnapshotEntry,
  SnapshotValue,
};
use hio::MockRuntime;
use hio_buf::LocalBufMut;
use hio_sync::AbortSource;
use ihash::fnv1a64;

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

fn snapshot(value: &[u8]) -> Action {
  Action::Snapshot(SnapshotEntry {
    db_id: 0,
    key: b"x".to_vec(),
    value: SnapshotValue::String(value.to_vec()),
    expire_at_ms: None,
  })
}

fn write(offset: u64, cmd: &[&[u8]]) -> Action {
  Action::Write(ReplicaWrite {
    offset: Some(offset),
    arg_li: cmd.iter().map(|x| x.to_vec()).collect(),
  })
}

async fn get(
  store: &MemKvStore,
  org: OrgId,
  resource: u64,
  generation: u64,
  want: &str,
) -> TestResult {
  assert_eq!(
    run(store, &mut session(org, resource, generation), "GET x\r\n").await?,
    want
  );
  Ok(())
}

async fn put_raw(store: &MemKvStore, key: &[u8], value: &[u8]) -> TestResult {
  let fence = store.shard_fence(key)?;
  let item = WriteItem {
    key: key.to_vec(),
    op: WriteOp::Put(value.to_vec()),
    cond: WriteCond::None,
  };
  store.write_batch(&[fence], &[item], None).await?;
  Ok(())
}

#[test]
fn concurrent_acquire_grants_only_one_holder() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let org = OrgId::new(3);
    let resource = 1;
    let now = now_ms();
    let (left, right) = hio::join(
      try_acquire_lease(&store, org, resource, 11, 5_000, now),
      try_acquire_lease(&store, org, resource, 12, 5_000, now),
    )
    .await;
    let left = left?;
    let right = right?;
    assert!(left.is_some() ^ right.is_some(), "{left:?} {right:?}");
    let winner = left.or(right).ok_or("missing lease winner")?;
    assert_eq!(winner.epoch, 1);
    assert_eq!(
      try_acquire_lease(&store, org, resource, 13, 5_000, now).await?,
      None
    );
    let key = lease_key(org, resource);
    assert_eq!(key.len(), 19);
    let mut txn = store.begin(None).await?;
    let key_li: [&[u8]; 1] = [key.as_slice()];
    txn
      .lock_keys(&key_li, LockMode::Exclusive, LockWaitPolicy::NoWait, None)
      .await?;
    assert_eq!(
      try_acquire_lease(&store, org, resource, 14, 5_000, now).await?,
      None
    );
    assert!(
      try_acquire_lease(&store, org, resource + 1, 15, 5_000, now)
        .await?
        .is_some()
    );
    txn.rollback().await?;
    TestResult::Ok(())
  })
}

#[test]
fn expired_lease_is_taken_over_with_next_epoch() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let org = OrgId::new(3);
    let resource = 1;
    let start = 10_000;
    let first = try_acquire_lease(&store, org, resource, 11, 100, start)
      .await?
      .ok_or("first lease")?;
    assert_eq!(
      first,
      LeaseToken {
        owner: 11,
        epoch: 1
      }
    );
    assert!(renew_lease(&store, org, resource, first, 100, start + 50).await?);
    assert_eq!(
      try_acquire_lease(&store, org, resource, 12, 100, start + 149).await?,
      None
    );
    assert!(!renew_lease(&store, org, resource, first, 100, start + 150).await?);
    let second = try_acquire_lease(&store, org, resource, 12, 100, start + 150)
      .await?
      .ok_or("second lease")?;
    assert_eq!(
      second,
      LeaseToken {
        owner: 12,
        epoch: 2
      }
    );
    assert!(!renew_lease(&store, org, resource, first, 100, start + 200).await?);
    assert!(!release_lease(&store, org, resource, first).await?);
    TestResult::Ok(())
  })
}

#[test]
fn release_allows_immediate_takeover_with_next_epoch() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let org = OrgId::new(3);
    let resource = 1;
    let now = now_ms();
    let first = try_acquire_lease(&store, org, resource, 11, 5_000, now)
      .await?
      .ok_or("first lease")?;
    let wrong_owner = LeaseToken {
      owner: 12,
      epoch: first.epoch,
    };
    let wrong_epoch = LeaseToken {
      owner: first.owner,
      epoch: first.epoch + 1,
    };
    assert!(!release_lease(&store, org, resource, wrong_owner).await?);
    assert!(!release_lease(&store, org, resource, wrong_epoch).await?);
    assert!(release_lease(&store, org, resource, first).await?);
    assert!(!release_lease(&store, org, resource, first).await?);
    let second = try_acquire_lease(&store, org, resource, 22, 5_000, now)
      .await?
      .ok_or("second lease")?;
    assert_eq!(
      second,
      LeaseToken {
        owner: 22,
        epoch: 2
      }
    );
    TestResult::Ok(())
  })
}

#[test]
fn old_holder_cannot_mutate_after_new_epoch_takes_over() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let org = OrgId::new(3);
    let resource = 1;
    let source = "a:6379";
    let pos = ReplPos::new([b'a'; 40], 14);
    let started = now_ms();
    let old_token = try_acquire_lease(&store, org, resource, 11, 60_000, started)
      .await?
      .ok_or("old lease")?;
    let mut old = Receiver::open_for(&store, org, resource, source)
      .await?
      .with_lease(old_token);
    old
      .apply(
        vec![Action::FullResync(pos), snapshot(b"old"), Action::Streaming],
        14,
      )
      .await?;
    let first = old.checkpoint().ok_or("old checkpoint")?;
    assert_eq!(first.pos.offset, 14);
    let takeover = try_acquire_lease(&store, org, resource, 22, 60_000, started + 60_000)
      .await?
      .ok_or("new lease")?;
    assert_eq!(
      takeover,
      LeaseToken {
        owner: 22,
        epoch: 2
      }
    );
    let mut new = Receiver::open_for(&store, org, resource, source)
      .await?
      .with_lease(takeover);
    new
      .apply(
        vec![Action::FullResync(pos), snapshot(b"new"), Action::Streaming],
        14,
      )
      .await?;
    let current = new.checkpoint().ok_or("new checkpoint")?;
    assert!(current.generation > first.generation);
    assert_eq!(current.pos.offset, 14);
    assert!(!renew_lease(&store, org, resource, old_token, 60_000, started + 60_001).await?);
    assert!(!release_lease(&store, org, resource, old_token).await?);
    assert!(
      old
        .apply(vec![write(30, &[b"SET", b"x", b"evil"])], 30)
        .await
        .is_err()
    );
    assert_eq!(
      Checkpoint::load_for(&store, org, resource, source).await?,
      Some(current)
    );
    let mut stale = Receiver::open_for(&store, org, resource, source)
      .await?
      .with_lease(old_token);
    assert!(
      stale
        .apply(
          vec![
            Action::FullResync(pos),
            snapshot(b"stale"),
            Action::Streaming,
          ],
          14,
        )
        .await
        .is_err()
    );
    assert_eq!(list_generation_info(&store, org).await?.len(), 2);
    assert_eq!(
      Checkpoint::load_for(&store, org, resource, source).await?,
      Some(current)
    );
    get(&store, org, resource, current.generation, "$3\r\nnew\r\n").await?;
    get(&store, org, resource, first.generation, "$3\r\nold\r\n").await?;
    new
      .apply(vec![write(30, &[b"SET", b"x", b"later"])], 30)
      .await?;
    let advanced = Checkpoint::load_for(&store, org, resource, source)
      .await?
      .ok_or("advanced checkpoint")?;
    assert_eq!(advanced.generation, current.generation);
    assert_eq!(advanced.pos.offset, 30);
    get(&store, org, resource, current.generation, "$5\r\nlater\r\n").await?;
    TestResult::Ok(())
  })
}

#[test]
fn new_holder_resumes_from_persisted_checkpoint() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let org = OrgId::new(3);
    let resource = 1;
    let source = "a:6379";
    let pos = ReplPos::new([b'a'; 40], 100);
    let started = now_ms();
    let old_token = try_acquire_lease(&store, org, resource, 11, 60_000, started)
      .await?
      .ok_or("old lease")?;
    let mut old = Receiver::open_for(&store, org, resource, source)
      .await?
      .with_lease(old_token);
    old
      .apply(
        vec![Action::FullResync(pos), snapshot(b"1"), Action::Streaming],
        100,
      )
      .await?;
    let persisted = old.checkpoint().ok_or("persisted checkpoint")?;
    assert_eq!(persisted.pos.offset, 100);
    let takeover = try_acquire_lease(&store, org, resource, 22, 60_000, started + 60_000)
      .await?
      .ok_or("new lease")?;
    let mut fresh = Receiver::open_for(&store, org, resource, source)
      .await?
      .with_lease(takeover);
    assert_eq!(fresh.checkpoint(), Some(persisted));
    fresh
      .apply(
        vec![Action::Continue(None), write(120, &[b"INCR", b"x"])],
        120,
      )
      .await?;
    let current = Checkpoint::load_for(&store, org, resource, source)
      .await?
      .ok_or("current checkpoint")?;
    assert_eq!(current.generation, persisted.generation);
    assert_eq!(current.pos.offset, 120);
    get(&store, org, resource, persisted.generation, "$1\r\n2\r\n").await?;
    TestResult::Ok(())
  })
}

#[test]
fn corrupt_lease_payload_is_rejected() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let org = OrgId::new(3);
    let resource = 1;
    let key = lease_key(org, resource);
    put_raw(&store, &key, &[0_u8; 23]).await?;
    assert!(matches!(
      try_acquire_lease(&store, org, resource, 11, 5_000, 10_000).await,
      Err(ReplError::Corrupt)
    ));
    put_raw(&store, &key, &[0_u8; 24]).await?;
    assert!(matches!(
      try_acquire_lease(&store, org, resource, 11, 5_000, 10_000).await,
      Err(ReplError::Corrupt)
    ));
    let mut zero_epoch = vec![0_u8; 24];
    zero_epoch[..8].copy_from_slice(&11_u64.to_be_bytes());
    zero_epoch[16..].copy_from_slice(&20_000_u64.to_be_bytes());
    put_raw(&store, &key, &zero_epoch).await?;
    assert!(matches!(
      try_acquire_lease(&store, org, resource, 12, 5_000, 10_000).await,
      Err(ReplError::Corrupt)
    ));
    TestResult::Ok(())
  })
}

#[test]
fn zero_org_and_zero_ttl_are_rejected() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let org = OrgId::new(0);
    let token = LeaseToken {
      owner: 11,
      epoch: 1,
    };
    assert!(matches!(
      try_acquire_lease(&store, org, 1, 11, 5_000, 10_000).await,
      Err(ReplError::Corrupt)
    ));
    assert!(matches!(
      renew_lease(&store, org, 1, token, 5_000, 10_000).await,
      Err(ReplError::Corrupt)
    ));
    assert!(matches!(
      release_lease(&store, org, 1, token).await,
      Err(ReplError::Corrupt)
    ));
    let org = OrgId::new(3);
    assert!(matches!(
      try_acquire_lease(&store, org, 1, 11, 0, 10_000).await,
      Err(ReplError::Link(_))
    ));
    let live = try_acquire_lease(&store, org, 1, 11, 5_000, 10_000)
      .await?
      .ok_or("live lease")?;
    assert!(matches!(
      renew_lease(&store, org, 1, live, 0, 10_000).await,
      Err(ReplError::Link(_))
    ));
    TestResult::Ok(())
  })
}

#[test]
fn stale_holder_intermediate_batch_is_rejected() -> TestResult {
  MockRuntime::new()?.block_on(async {
    let store = MemKvStore::new();
    let org = OrgId::new(3);
    let resource = 1;
    let source = "a:6379";
    let pos = ReplPos::new([b'a'; 40], 14);
    let started = now_ms();
    let old_token = try_acquire_lease(&store, org, resource, 11, 60_000, started)
      .await?
      .ok_or("old lease")?;
    let mut old = Receiver::open_for(&store, org, resource, source)
      .await?
      .with_lease(old_token);
    old.apply(vec![Action::FullResync(pos)], 14).await?;
    let staged = list_generation_info(&store, org).await?;
    assert_eq!(staged.len(), 1);
    let generation = staged[0].generation;
    let takeover = try_acquire_lease(&store, org, resource, 22, 60_000, started + 60_000)
      .await?
      .ok_or("new lease")?;
    let mut new = Receiver::open_for(&store, org, resource, source)
      .await?
      .with_lease(takeover);
    new
      .apply(
        vec![Action::FullResync(pos), snapshot(b"new"), Action::Streaming],
        14,
      )
      .await?;
    let current = new.checkpoint().ok_or("new checkpoint")?;
    assert!(old.apply(vec![snapshot(b"stale")], 14).await.is_err());
    let head = ValkeyDbHead::new(org, generation, VALKEY_SPACE_ROTATION, 0);
    let data_key = valkey_meta_key(head, fnv1a64(b"x").to_be_bytes(), b"x");
    assert_eq!(store.get(&data_key, None, None).await?, None);
    assert_eq!(
      Checkpoint::load_for(&store, org, resource, source).await?,
      Some(current)
    );
    let info = list_generation_info(&store, org).await?;
    assert_eq!(info.len(), 2);
    assert_eq!(info[0].generation, generation);
    get(&store, org, resource, current.generation, "$3\r\nnew\r\n").await?;
    TestResult::Ok(())
  })
}
