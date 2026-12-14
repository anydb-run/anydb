use core::{
  cell::Cell,
  future::Future,
  pin::pin,
  task::{Context, Poll, Waker},
};

use anydb_base::{DatabaseId, TenantId, tso_physical_ms};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_valkey_queue::{
  AddId, Error, GroupStart, IdBound, QueueCfg, StreamId, StreamReadId, TrimBy, TrimCfg,
  ValkeyQueue, XAddCfg, XReadCfg,
};
use anydb_valkey_store::{
  GcTask, PhysDb, ValkeyKeyspace, ValkeyMeta, ValkeyType, decode_meta, encode_meta, gc_queue_end,
  gc_queue_prefix, meta_key,
};

thread_local! {
  static NOW_MS: Cell<u64> = const { Cell::new(1_700_000_000_000) };
}

fn now_ms() -> u64 {
  NOW_MS.with(Cell::get)
}

fn set_now(ms: u64) {
  NOW_MS.with(|cell| cell.set(ms));
}

fn block_on<F: Future>(fut: F) -> F::Output {
  let mut fut = pin!(fut);
  let mut cx = Context::from_waker(Waker::noop());
  loop {
    if let Poll::Ready(value) = fut.as_mut().poll(&mut cx) {
      return value;
    }
  }
}

fn tenant() -> TenantId {
  TenantId::new(1)
}

fn db() -> DatabaseId {
  DatabaseId::new(2)
}

fn phys() -> PhysDb {
  PhysDb::identity(db().get())
}

fn setup() -> (ValkeyQueue<MockTiKvClient>, MockCluster, ValkeyKeyspace) {
  let cluster = MockCluster::new();
  let codec = cluster.codec("anydb").unwrap();
  let keyspace = ValkeyKeyspace::new(codec.id(), codec.name());
  let client = MockTiKvClient::new(cluster.clone(), codec);
  let queue = ValkeyQueue::new(
    client,
    keyspace.clone(),
    tenant(),
    db(),
    QueueCfg::default(),
  )
  .unwrap()
  .with_clock(now_ms);
  (queue, cluster, keyspace)
}

fn seed_meta(cluster: &MockCluster, keyspace: &ValkeyKeyspace, key: &[u8], meta: &ValkeyMeta) {
  let raw = encode_meta(meta).unwrap();
  let physical = keyspace.pack(&meta_key(tenant(), phys(), key));
  let ts = cluster.tso_one();
  cluster.commit_write(vec![(physical, Some(raw))], ts, ts, 0);
}

fn physical(cluster: &MockCluster, keyspace: &ValkeyKeyspace, key: &[u8]) -> Option<Vec<u8>> {
  let physical = keyspace.pack(&meta_key(tenant(), phys(), key));
  cluster.get_value(&physical, cluster.tso_one())
}

fn v(text: &str) -> Vec<u8> {
  text.as_bytes().to_vec()
}

fn pair(field: &str, value: &str) -> Vec<Vec<u8>> {
  vec![v(field), v(value)]
}

fn add(queue: &ValkeyQueue<MockTiKvClient>, key: &[u8], id: AddId) -> StreamId {
  block_on(queue.xadd(key, id, &pair("f", "v"), &XAddCfg::default()))
    .unwrap()
    .unwrap()
}

fn entry_id_li(entry_li: &[anydb_valkey_queue::StreamEntry]) -> Vec<StreamId> {
  entry_li.iter().map(|entry| entry.id).collect()
}

#[test]
fn xadd_generates_monotonic_ids() {
  let (queue, ..) = setup();
  let first = add(&queue, b"s", AddId::Auto);
  assert_eq!(first, StreamId::new(now_ms(), 0));
  assert_eq!(add(&queue, b"s", AddId::Auto), StreamId::new(now_ms(), 1));
  assert_eq!(
    add(&queue, b"s", AddId::AutoSeq(now_ms())),
    StreamId::new(now_ms(), 2)
  );
  assert_eq!(
    add(&queue, b"s", AddId::AutoSeq(now_ms() + 5)),
    StreamId::new(now_ms() + 5, 0)
  );
  assert_eq!(
    add(
      &queue,
      b"s",
      AddId::Explicit(StreamId::new(now_ms() + 5, 9))
    ),
    StreamId::new(now_ms() + 5, 9)
  );
  assert!(matches!(
    block_on(queue.xadd(
      b"s",
      AddId::Explicit(StreamId::new(now_ms(), 0)),
      &pair("a", "b"),
      &XAddCfg::default()
    )),
    Err(Error::InvalidId)
  ));
  assert!(matches!(
    block_on(queue.xadd(
      b"s",
      AddId::Explicit(StreamId::ZERO),
      &pair("a", "b"),
      &XAddCfg::default()
    )),
    Err(Error::InvalidId)
  ));
  assert!(matches!(
    block_on(queue.xadd(
      b"s",
      AddId::AutoSeq(now_ms() - 1),
      &pair("a", "b"),
      &XAddCfg::default()
    )),
    Err(Error::InvalidId)
  ));
  assert_eq!(block_on(queue.xlen(b"s")).unwrap(), 5);
}

#[test]
fn xadd_requires_field_value_pairs_and_nomkstream() {
  let (queue, ..) = setup();
  let empty = XAddCfg {
    nomkstream: true,
    trim: None,
  };
  assert!(
    block_on(queue.xadd(b"missing", AddId::Auto, &pair("a", "b"), &empty))
      .unwrap()
      .is_none()
  );
  assert_eq!(block_on(queue.xlen(b"missing")).unwrap(), 0);
  assert!(matches!(
    block_on(queue.xadd(b"s", AddId::Auto, &[], &XAddCfg::default())),
    Err(Error::BadOption)
  ));
  assert!(matches!(
    block_on(queue.xadd(b"s", AddId::Auto, &[v("odd")], &XAddCfg::default())),
    Err(Error::BadOption)
  ));
}

#[test]
fn maxlen_and_minid_trimming_is_bounded() {
  let (queue, ..) = setup();
  for idx in 1..=10_u64 {
    add(&queue, b"s", AddId::Explicit(StreamId::new(idx, 0)));
  }
  let maxlen = TrimCfg {
    by: TrimBy::MaxLen(4),
    approx: false,
    limit: None,
  };
  assert_eq!(block_on(queue.xtrim(b"s", &maxlen)).unwrap(), 6);
  assert_eq!(block_on(queue.xlen(b"s")).unwrap(), 4);
  let first = block_on(queue.xrange(b"s", IdBound::Minus, IdBound::Plus, Some(1))).unwrap();
  assert_eq!(first[0].id, StreamId::new(7, 0));

  let minid = TrimCfg {
    by: TrimBy::MinId(StreamId::new(9, 0)),
    approx: false,
    limit: None,
  };
  assert_eq!(block_on(queue.xtrim(b"s", &minid)).unwrap(), 2);
  assert_eq!(block_on(queue.xlen(b"s")).unwrap(), 2);
  for idx in 11..=13_u64 {
    add(&queue, b"s", AddId::Explicit(StreamId::new(idx, 0)));
  }
  assert_eq!(block_on(queue.xlen(b"s")).unwrap(), 5);

  let bounded = TrimCfg {
    by: TrimBy::MaxLen(0),
    approx: true,
    limit: Some(2),
  };
  assert_eq!(block_on(queue.xtrim(b"s", &bounded)).unwrap(), 2);
  assert_eq!(block_on(queue.xlen(b"s")).unwrap(), 3);
  assert!(matches!(
    block_on(queue.xtrim(
      b"s",
      &TrimCfg {
        by: TrimBy::MaxLen(0),
        approx: false,
        limit: Some(1),
      }
    )),
    Err(Error::BadOption)
  ));
}

#[test]
fn xadd_applies_trim_in_the_same_transaction() {
  let (queue, ..) = setup();
  for idx in 1..=5_u64 {
    add(&queue, b"s", AddId::Explicit(StreamId::new(idx, 0)));
  }
  let cfg = XAddCfg {
    nomkstream: false,
    trim: Some(TrimCfg {
      by: TrimBy::MaxLen(2),
      approx: false,
      limit: None,
    }),
  };
  let id = block_on(queue.xadd(
    b"s",
    AddId::Explicit(StreamId::new(6, 0)),
    &pair("k", "v"),
    &cfg,
  ))
  .unwrap()
  .unwrap();
  assert_eq!(id, StreamId::new(6, 0));
  assert_eq!(block_on(queue.xlen(b"s")).unwrap(), 2);
  let entry_li = block_on(queue.xrange(b"s", IdBound::Minus, IdBound::Plus, None)).unwrap();
  assert_eq!(
    entry_id_li(&entry_li),
    vec![StreamId::new(5, 0), StreamId::new(6, 0)]
  );
}

#[test]
fn trim_drops_the_new_entry_when_its_own_id_is_rejected() {
  let (queue, ..) = setup();
  let minid = XAddCfg {
    nomkstream: false,
    trim: Some(TrimCfg {
      by: TrimBy::MinId(StreamId::new(9_999, 0)),
      approx: false,
      limit: None,
    }),
  };
  let id = block_on(queue.xadd(
    b"s",
    AddId::Explicit(StreamId::new(1, 0)),
    &pair("f", "v"),
    &minid,
  ))
  .unwrap()
  .unwrap();
  assert_eq!(id, StreamId::new(1, 0));
  assert_eq!(block_on(queue.xlen(b"s")).unwrap(), 0);
  let info = block_on(queue.xinfo_stream(b"s")).unwrap();
  assert_eq!(info.len, 0);
  assert_eq!(info.last_id, StreamId::new(1, 0));
  assert_eq!(info.entries_added, 1);
  assert_eq!(info.max_deleted_id, StreamId::new(1, 0));

  let maxlen_zero = XAddCfg {
    nomkstream: false,
    trim: Some(TrimCfg {
      by: TrimBy::MaxLen(0),
      approx: false,
      limit: None,
    }),
  };
  let id = block_on(queue.xadd(
    b"s",
    AddId::Explicit(StreamId::new(2, 0)),
    &pair("f", "v"),
    &maxlen_zero,
  ))
  .unwrap()
  .unwrap();
  assert_eq!(id, StreamId::new(2, 0));
  assert_eq!(block_on(queue.xlen(b"s")).unwrap(), 0);
}

#[test]
fn approximate_trim_limit_keeps_the_new_entry_when_budget_runs_out() {
  let (queue, ..) = setup();
  for idx in 1..=5_u64 {
    add(&queue, b"s", AddId::Explicit(StreamId::new(idx, 0)));
  }
  let maxlen = XAddCfg {
    nomkstream: false,
    trim: Some(TrimCfg {
      by: TrimBy::MaxLen(0),
      approx: true,
      limit: Some(2),
    }),
  };
  let id = block_on(queue.xadd(
    b"s",
    AddId::Explicit(StreamId::new(6, 0)),
    &pair("f", "v"),
    &maxlen,
  ))
  .unwrap()
  .unwrap();
  assert_eq!(id, StreamId::new(6, 0));
  let entry_li = block_on(queue.xrange(b"s", IdBound::Minus, IdBound::Plus, None)).unwrap();
  assert_eq!(
    entry_id_li(&entry_li),
    vec![
      StreamId::new(3, 0),
      StreamId::new(4, 0),
      StreamId::new(5, 0),
      StreamId::new(6, 0)
    ]
  );

  let minid = XAddCfg {
    nomkstream: false,
    trim: Some(TrimCfg {
      by: TrimBy::MinId(StreamId::new(9_999, 0)),
      approx: true,
      limit: Some(2),
    }),
  };
  let id = block_on(queue.xadd(
    b"s",
    AddId::Explicit(StreamId::new(7, 0)),
    &pair("f", "v"),
    &minid,
  ))
  .unwrap()
  .unwrap();
  assert_eq!(id, StreamId::new(7, 0));
  let entry_li = block_on(queue.xrange(b"s", IdBound::Minus, IdBound::Plus, None)).unwrap();
  assert_eq!(
    entry_id_li(&entry_li),
    vec![
      StreamId::new(5, 0),
      StreamId::new(6, 0),
      StreamId::new(7, 0)
    ]
  );
}

#[test]
fn exact_maxlen_zero_records_the_new_id_as_deleted() {
  let (queue, ..) = setup();
  let maxlen_zero = XAddCfg {
    nomkstream: false,
    trim: Some(TrimCfg {
      by: TrimBy::MaxLen(0),
      approx: false,
      limit: None,
    }),
  };
  let id = block_on(queue.xadd(
    b"s",
    AddId::Explicit(StreamId::new(7, 0)),
    &pair("f", "v"),
    &maxlen_zero,
  ))
  .unwrap()
  .unwrap();
  assert_eq!(id, StreamId::new(7, 0));
  let info = block_on(queue.xinfo_stream(b"s")).unwrap();
  assert_eq!(info.len, 0);
  assert_eq!(info.last_id, StreamId::new(7, 0));
  assert_eq!(info.entries_added, 1);
  assert_eq!(info.max_deleted_id, StreamId::new(7, 0));
  assert!(
    block_on(queue.xrange(b"s", IdBound::Minus, IdBound::Plus, None))
      .unwrap()
      .is_empty()
  );
}

#[test]
fn ranges_are_ordered_and_honor_exclusive_bounds() {
  let (queue, ..) = setup();
  for idx in 1..=5_u64 {
    add(&queue, b"s", AddId::Explicit(StreamId::new(idx, 0)));
  }
  let all = block_on(queue.xrange(b"s", IdBound::Minus, IdBound::Plus, None)).unwrap();
  assert_eq!(
    entry_id_li(&all),
    (1..=5).map(|idx| StreamId::new(idx, 0)).collect::<Vec<_>>()
  );
  let inside = block_on(queue.xrange(
    b"s",
    IdBound::Included(StreamId::new(2, 0)),
    IdBound::Included(StreamId::new(4, 0)),
    None,
  ))
  .unwrap();
  assert_eq!(
    entry_id_li(&inside),
    vec![
      StreamId::new(2, 0),
      StreamId::new(3, 0),
      StreamId::new(4, 0)
    ]
  );
  let after = block_on(queue.xrange(
    b"s",
    IdBound::Excluded(StreamId::new(2, 0)),
    IdBound::Plus,
    None,
  ))
  .unwrap();
  assert_eq!(
    entry_id_li(&after),
    vec![
      StreamId::new(3, 0),
      StreamId::new(4, 0),
      StreamId::new(5, 0)
    ]
  );
  let before = block_on(queue.xrange(
    b"s",
    IdBound::Minus,
    IdBound::Excluded(StreamId::new(4, 0)),
    None,
  ))
  .unwrap();
  assert_eq!(
    entry_id_li(&before),
    vec![
      StreamId::new(1, 0),
      StreamId::new(2, 0),
      StreamId::new(3, 0)
    ]
  );
  let count = block_on(queue.xrange(b"s", IdBound::Minus, IdBound::Plus, Some(2))).unwrap();
  assert_eq!(
    entry_id_li(&count),
    vec![StreamId::new(1, 0), StreamId::new(2, 0)]
  );
  let reverse = block_on(queue.xrevrange(b"s", IdBound::Plus, IdBound::Minus, None)).unwrap();
  assert_eq!(
    entry_id_li(&reverse),
    (1..=5)
      .rev()
      .map(|idx| StreamId::new(idx, 0))
      .collect::<Vec<_>>()
  );
  let window = block_on(queue.xrevrange(
    b"s",
    IdBound::Excluded(StreamId::new(5, 0)),
    IdBound::Included(StreamId::new(3, 0)),
    None,
  ))
  .unwrap();
  assert_eq!(
    entry_id_li(&window),
    vec![StreamId::new(4, 0), StreamId::new(3, 0)]
  );
}

#[test]
fn xdel_xsetid_and_xinfo_track_boundaries() {
  let (queue, ..) = setup();
  for idx in 1..=5_u64 {
    add(&queue, b"s", AddId::Explicit(StreamId::new(idx, 0)));
  }
  assert_eq!(
    block_on(queue.xdel(
      b"s",
      &[
        StreamId::new(2, 0),
        StreamId::new(4, 0),
        StreamId::new(9, 0),
        StreamId::new(2, 0),
      ]
    ))
    .unwrap(),
    2
  );
  assert_eq!(block_on(queue.xlen(b"s")).unwrap(), 3);
  let info = block_on(queue.xinfo_stream(b"s")).unwrap();
  assert_eq!(info.len, 3);
  assert_eq!(info.first.unwrap().id, StreamId::new(1, 0));
  assert_eq!(info.last.unwrap().id, StreamId::new(5, 0));
  assert_eq!(info.last_id, StreamId::new(5, 0));
  assert_eq!(info.entries_added, 5);
  assert_eq!(info.max_deleted_id, StreamId::new(4, 0));
  assert_eq!(info.group_cnt, 0);

  block_on(queue.xsetid(
    b"s",
    StreamId::new(10, 0),
    Some(100),
    Some(StreamId::new(6, 0)),
  ))
  .unwrap();
  let info = block_on(queue.xinfo_stream(b"s")).unwrap();
  assert_eq!(info.last_id, StreamId::new(10, 0));
  assert_eq!(info.entries_added, 100);
  assert_eq!(info.max_deleted_id, StreamId::new(6, 0));
  assert!(matches!(
    block_on(queue.xsetid(b"s", StreamId::new(0, 5), None, None)),
    Err(Error::InvalidId)
  ));
  assert!(matches!(
    block_on(queue.xsetid(b"missing", StreamId::new(1, 0), None, None)),
    Err(Error::NoStream)
  ));
  assert!(matches!(
    block_on(queue.xinfo_stream(b"missing")),
    Err(Error::NoStream)
  ));
}

#[test]
fn identifier_parsing_helpers() {
  assert_eq!(StreamId::parse(b"12-34").unwrap(), StreamId::new(12, 34));
  assert_eq!(StreamId::parse(b"12").unwrap(), StreamId::new(12, 0));
  assert!(matches!(StreamId::parse(b"12-"), Err(Error::InvalidId)));
  assert!(matches!(StreamId::parse(b"-34"), Err(Error::InvalidId)));
  assert_eq!(AddId::parse(b"*").unwrap(), AddId::Auto);
  assert_eq!(AddId::parse(b"12-*").unwrap(), AddId::AutoSeq(12));
  assert_eq!(
    AddId::parse(b"12-34").unwrap(),
    AddId::Explicit(StreamId::new(12, 34))
  );
  assert_eq!(IdBound::parse(b"-").unwrap(), IdBound::Minus);
  assert_eq!(IdBound::parse(b"+").unwrap(), IdBound::Plus);
  assert_eq!(
    IdBound::parse(b"(12-34").unwrap(),
    IdBound::Excluded(StreamId::new(12, 34))
  );
  assert_eq!(
    IdBound::parse(b"12-34").unwrap(),
    IdBound::Included(StreamId::new(12, 34))
  );
  assert_eq!(GroupStart::parse(b"$").unwrap(), GroupStart::Last);
  assert_eq!(
    GroupStart::parse(b"1-2").unwrap(),
    GroupStart::Id(StreamId::new(1, 2))
  );
  assert_eq!(StreamReadId::parse(b"$").unwrap(), StreamReadId::Last);
  assert_eq!(
    StreamReadId::parse(b"1-2").unwrap(),
    StreamReadId::Id(StreamId::new(1, 2))
  );
}

#[test]
fn xread_multi_key_count_and_tail() {
  let (queue, ..) = setup();
  for idx in 1..=3_u64 {
    add(&queue, b"s1", AddId::Explicit(StreamId::new(idx, 0)));
    add(&queue, b"s2", AddId::Explicit(StreamId::new(idx, 0)));
  }
  let reads = block_on(queue.xread(
    &[b"s1".to_vec(), b"s2".to_vec()],
    &[
      StreamReadId::Id(StreamId::ZERO),
      StreamReadId::Id(StreamId::new(1, 0)),
    ],
    &XReadCfg {
      count: Some(2),
      block: None,
    },
  ))
  .unwrap()
  .unwrap();
  assert_eq!(reads.len(), 2);
  assert_eq!(
    entry_id_li(&reads[0].entry_li),
    vec![StreamId::new(1, 0), StreamId::new(2, 0)]
  );
  assert_eq!(
    entry_id_li(&reads[1].entry_li),
    vec![StreamId::new(2, 0), StreamId::new(3, 0)]
  );
  assert!(
    block_on(queue.xread(
      &[b"s1".to_vec()],
      &[StreamReadId::Id(StreamId::new(3, 0))],
      &XReadCfg {
        count: None,
        block: None,
      },
    ))
    .unwrap()
    .is_none()
  );
}

#[test]
fn wrong_type_and_ttl_are_enforced() {
  let (queue, cluster, keyspace) = setup();
  seed_meta(
    &cluster,
    &keyspace,
    b"hash",
    &ValkeyMeta::new(ValkeyType::Hash, cluster.tso_one()),
  );
  assert!(matches!(
    block_on(queue.xadd(b"hash", AddId::Auto, &pair("a", "b"), &XAddCfg::default())),
    Err(Error::WrongType)
  ));
  assert!(matches!(
    block_on(queue.xlen(b"hash")),
    Err(Error::WrongType)
  ));
  assert!(matches!(
    block_on(queue.xrange(b"hash", IdBound::Minus, IdBound::Plus, None)),
    Err(Error::WrongType)
  ));
  assert!(matches!(
    block_on(queue.xinfo_groups(b"hash")),
    Err(Error::WrongType)
  ));
  assert!(matches!(
    block_on(queue.xgroup_create(b"hash", b"g", GroupStart::Last, true, None)),
    Err(Error::WrongType)
  ));
  // Seed a real stream row with a valid extension and expire it, so the lazy
  // expiry path exercises the same row layout a live stream owns.
  add(&queue, b"stale", AddId::Auto);
  let stale_key = keyspace.pack(&meta_key(tenant(), phys(), b"stale"));
  let raw = cluster.get_value(&stale_key, cluster.tso_one()).unwrap();
  let mut expired = decode_meta(&raw).unwrap();
  expired.expire_at_ms = now_ms().saturating_sub(1);
  seed_meta(&cluster, &keyspace, b"stale", &expired);
  assert_eq!(block_on(queue.xlen(b"stale")).unwrap(), 0);
  assert!(physical(&cluster, &keyspace, b"stale").is_none());
  set_now(now_ms().saturating_add(10));
}

#[test]
fn del_enqueues_one_version_gc_task() {
  let (queue, cluster, keyspace) = setup();
  add(&queue, b"s", AddId::Auto);
  let meta_key_physical = keyspace.pack(&meta_key(tenant(), phys(), b"s"));
  let raw = cluster
    .get_value(&meta_key_physical, cluster.tso_one())
    .unwrap();
  let meta = decode_meta(&raw).unwrap();
  assert_eq!(block_on(queue.del(&[b"s".to_vec()])).unwrap(), 1);
  assert!(
    cluster
      .get_value(&meta_key_physical, cluster.tso_one())
      .is_none()
  );
  // The queue key is time-ordered, so the task is found by scanning the
  // tenant/database queue and matched by its discarded version.
  let queue_prefix = keyspace.pack(&gc_queue_prefix(tenant(), phys()));
  let queue_end = keyspace.pack(&gc_queue_end(tenant(), phys()));
  let (_, value) = cluster
    .scan_range(&queue_prefix, &queue_end, cluster.tso_one(), 8)
    .pop()
    .unwrap();
  let task = GcTask::decode(&value).unwrap();
  // The ordered key must agree with the complete task carried by the value.
  assert_eq!(
    task.key().unwrap(),
    GcTask::new(tenant(), phys(), meta.version, task.enqueued_ts.get())
      .key()
      .unwrap()
  );
  assert_eq!(task.tenant_id.get(), tenant().get());
  assert_eq!(task.db_id.get(), db().get());
  assert_eq!(task.version.get(), meta.version);
  // The enqueue stamp is the complete commit TSO, not its truncated
  // millisecond part.
  let now = cluster.tso_one();
  assert!(task.enqueued_ts.get() <= now);
  assert!(task.enqueued_ts.get() > tso_physical_ms(now));
}
