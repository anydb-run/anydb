use core::{
  cell::{Cell, RefCell},
  future::Future,
  pin::Pin,
  task::{Context, Poll, Waker},
};

use anydb_base::{
  DatabaseId, KeyRange, MetaUsageDelta, OrgId, RawUsageDelta, TimeoutBudget, UserId,
};
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore};
use anydb_rel_sys::{
  USAGE_DELTA_SCHEMA, USAGE_META_DELTA_SCHEMA, USAGE_PUB_SCHEMA, USAGE_ROLLUP_SCHEMA, UsagePubRow,
  UsageRollupRow,
};
use anydb_spi_type::EngineId;
use anydb_usage::{
  GRANULARITY_LIFETIME, KvUsageStore, LocalMetaUsageMap, LocalUsageMap, Result, SUBJECT_DB,
  SUBJECT_TENANT, SUBJECT_USER, UnifiedMetaUsageBatch, UnifiedUsageBatch, UsageRow, UsageStore,
  UsageTarget, decode_usage_delta_row, decode_usage_meta_delta_row, decode_usage_pub_row,
  decode_usage_rollup_row, delta_to_usage_row, encode_usage_delta_row, encode_usage_meta_delta_row,
  encode_usage_pub_row, encode_usage_rollup_row, meta_delta_from_row, meta_delta_to_row,
  parse_colocated_usage_key, raw_delta_from_row, usage_delta_key, usage_meta_delta_key,
  usage_pub_key, usage_rollup_key,
};
use hio_sync::{AbortSource, AbortToken};

#[derive(Default)]
pub(super) struct MemoryStore {
  pub(super) rows: RefCell<Vec<UsageRow>>,
  pub(super) epoch_calls: Cell<u32>,
  pub(super) fail_next: Cell<bool>,
}

impl MemoryStore {
  pub(super) fn new() -> Self {
    Self::default()
  }
}

impl UsageStore for MemoryStore {
  async fn writer_epoch(&self) -> Result<u64> {
    self.epoch_calls.set(self.epoch_calls.get() + 1);
    Ok(42)
  }

  async fn write_target(
    &self,
    target: UsageTarget,
    row_li: &[UsageRow],
    _budget: TimeoutBudget,
    _abort: &AbortToken,
  ) -> Result<()> {
    if self.fail_next.replace(false) {
      return Err(anydb_usage::Error::InvalidUsage);
    }
    let mut rows = self.rows.borrow_mut();
    for row in row_li {
      assert_eq!(row.target, target);
      if let Some(slot) = rows.iter_mut().find(|existing| existing.key == row.key) {
        slot.value = row.value.clone();
      } else {
        rows.push(row.clone());
      }
    }
    Ok(())
  }

  async fn scan_range(
    &self,
    _target: UsageTarget,
    _range: &KeyRange,
    _budget: TimeoutBudget,
    _abort: &AbortToken,
  ) -> Result<Vec<UsageRow>> {
    Ok(Vec::new())
  }

  async fn delete_range(
    &self,
    _target: UsageTarget,
    _range: &KeyRange,
    _budget: TimeoutBudget,
    _abort: &AbortToken,
  ) -> Result<()> {
    Ok(())
  }
}

pub(super) fn block_on<F: Future>(mut fut: Pin<Box<F>>) -> F::Output {
  let mut cx = Context::from_waker(Waker::noop());
  loop {
    if let Poll::Ready(out) = fut.as_mut().poll(&mut cx) {
      return out;
    }
  }
}

pub(super) fn empty_budget() -> TimeoutBudget {
  TimeoutBudget::empty()
}

pub(super) fn test_abort() -> (AbortSource, AbortToken) {
  let src = AbortSource::new();
  let token = src.token();
  (src, token)
}

pub(super) fn raw_db_row(
  target: UsageTarget,
  hour: u64,
  org: u64,
  db: u64,
  delta: RawUsageDelta,
) -> UsageRow {
  let engine = match target {
    UsageTarget::Sys => EngineId::SYS,
    UsageTarget::Engine(id) => id,
  };
  let row = delta_to_usage_row(org, SUBJECT_DB, db, engine, hour, delta);
  UsageRow {
    target,
    key: usage_delta_key(org, SUBJECT_DB, db, engine.get(), hour),
    value: encode_usage_delta_row(&row).expect("valid delta row"),
  }
}

pub(super) fn raw_user_row(
  target: UsageTarget,
  hour: u64,
  org: u64,
  user: u64,
  delta: RawUsageDelta,
) -> UsageRow {
  let engine = match target {
    UsageTarget::Sys => EngineId::SYS,
    UsageTarget::Engine(id) => id,
  };
  let row = delta_to_usage_row(org, SUBJECT_USER, user, engine, hour, delta);
  UsageRow {
    target,
    key: usage_delta_key(org, SUBJECT_USER, user, engine.get(), hour),
    value: encode_usage_delta_row(&row).expect("valid delta row"),
  }
}

pub(super) fn raw_pair(
  target: UsageTarget,
  hour: u64,
  org: u64,
  db: u64,
  user: u64,
  delta: RawUsageDelta,
) -> Vec<UsageRow> {
  let mut out = vec![raw_db_row(target, hour, org, db, delta)];
  if user != 0 {
    out.push(raw_user_row(target, hour, org, user, delta));
  }
  out
}

pub(super) fn meta_row(
  target: UsageTarget,
  hour: u64,
  org: u64,
  db: u64,
  delta: MetaUsageDelta,
) -> UsageRow {
  let row = meta_delta_to_row(org, db, 1, 2, hour, delta);
  UsageRow {
    target,
    key: usage_meta_delta_key(org, db, 1, 2, hour),
    value: encode_usage_meta_delta_row(&row).expect("valid meta delta row"),
  }
}

pub(super) async fn open_store() -> Result<(MockKvCluster, KvUsageStore<ScopedMemKvStore>)> {
  let cluster = MockKvCluster::new();
  let sys = cluster.scoped_by_name("anydb")?;
  let engine = cluster.scoped_by_name("anydb_pg")?;
  Ok((
    cluster,
    KvUsageStore::new(sys).with_engine(EngineId::PG, engine),
  ))
}

#[test]
fn r03_key_and_delta_roundtrips_are_canonical() {
  let delta_key = usage_delta_key(11, SUBJECT_DB, 22, EngineId::PG.get(), 33);
  let delta_row = delta_to_usage_row(
    11,
    SUBJECT_DB,
    22,
    EngineId::PG,
    33,
    RawUsageDelta::new(5, 7, -128).with_io_byte(1_024, 2_048),
  );
  let encoded_delta = encode_usage_delta_row(&delta_row).expect("valid delta row");
  let decoded_delta = decode_usage_delta_row(delta_key.as_slice(), encoded_delta.as_slice())
    .expect("valid delta row");
  assert_eq!(
    raw_delta_from_row(&decoded_delta),
    RawUsageDelta::new(5, 7, -128).with_io_byte(1_024, 2_048)
  );
  assert_eq!(
    parse_colocated_usage_key(delta_key.as_slice()),
    Some((11, USAGE_DELTA_SCHEMA.table_id, b'r'))
  );

  let meta_key = usage_meta_delta_key(11, 22, 3, 99, 44);
  let meta_row_val = meta_delta_to_row(11, 22, 3, 99, 44, MetaUsageDelta::new(4_096, 0, 0, 3));
  let encoded_meta = encode_usage_meta_delta_row(&meta_row_val).expect("valid meta row");
  let decoded_meta = decode_usage_meta_delta_row(meta_key.as_slice(), encoded_meta.as_slice())
    .expect("valid meta row");
  assert_eq!(
    meta_delta_from_row(&decoded_meta),
    MetaUsageDelta::new(4_096, 0, 0, 3)
  );
  assert_eq!(
    parse_colocated_usage_key(meta_key.as_slice()),
    Some((11, USAGE_META_DELTA_SCHEMA.table_id, b'r'))
  );

  let rollup_key = usage_rollup_key(
    1,
    SUBJECT_DB,
    2,
    EngineId::PG.get(),
    GRANULARITY_LIFETIME,
    0,
  );
  let rollup_row = UsageRollupRow {
    tenant_id: 1,
    subject_kind: SUBJECT_DB,
    subject_id: 2,
    engine_id: EngineId::PG.get(),
    granularity: GRANULARITY_LIFETIME,
    period_ts: 0,
    obj_cnt: 3,
    byte_cnt: 100,
    req_cnt: 4,
    in_byte: 5,
    out_byte: u64::MAX,
    lua_cpu_ns: 0,
  };
  let decoded_rollup = decode_usage_rollup_row(
    rollup_key.as_slice(),
    encode_usage_rollup_row(&rollup_row)
      .expect("valid rollup row")
      .as_slice(),
  )
  .expect("valid rollup row");
  assert_eq!(decoded_rollup, rollup_row);
  assert_eq!(
    parse_colocated_usage_key(rollup_key.as_slice()),
    Some((1, USAGE_ROLLUP_SCHEMA.table_id, b'r'))
  );

  let pub_key = usage_pub_key(1, 202601, EngineId::PG.get(), SUBJECT_TENANT, 1);
  let pub_row = UsagePubRow {
    tenant_id: 1,
    period_ts: 202601,
    engine_id: EngineId::PG.get(),
    subject_kind: SUBJECT_TENANT,
    subject_id: 1,
    manifest: vec![1, 2, 3],
    detail: vec![4, 5],
    published_ms: 99,
  };
  let decoded_pub = decode_usage_pub_row(
    pub_key.as_slice(),
    encode_usage_pub_row(&pub_row)
      .expect("valid pub row")
      .as_slice(),
  )
  .expect("valid pub row");
  assert_eq!(decoded_pub, pub_row);
  assert_eq!(
    parse_colocated_usage_key(pub_key.as_slice()),
    Some((1, USAGE_PUB_SCHEMA.table_id, b'r'))
  );
}

#[test]
fn local_maps_keep_raw_and_metadata_buffers_independent() {
  let mut raw = LocalUsageMap::with_limits(1, 2);
  let user = UserId::new(3);
  assert!(raw.record(
    OrgId::new(1),
    DatabaseId::new(1),
    user,
    1,
    RawUsageDelta::new(1, 0, 0)
  ));
  assert!(raw.record(
    OrgId::new(1),
    DatabaseId::new(1),
    user,
    1,
    RawUsageDelta::new(2, 0, 0)
  ));
  assert!(raw.record(
    OrgId::new(1),
    DatabaseId::new(1),
    user,
    2,
    RawUsageDelta::new(0, 1, 0)
  ));
  assert!(!raw.record(
    OrgId::new(1),
    DatabaseId::new(1),
    user,
    3,
    RawUsageDelta::new(0, 0, 1)
  ));
  assert_eq!(raw.dropped_cnt(), 1);
  assert_eq!(raw.len(), 2);

  let mut meta = LocalMetaUsageMap::with_limits(1, 4);
  assert!(meta.record(
    OrgId::new(1),
    DatabaseId::new(1),
    1,
    MetaUsageDelta::new(128, 1, 0, 0)
  ));
  assert!(!meta.is_empty());
  assert_eq!(meta.len(), 1);
  assert_eq!(raw.len(), 2);
  assert_eq!(meta.take_batch().len(), 1);
  assert!(meta.is_empty());

  let mut unified = UnifiedUsageBatch::with_limits(1, 3, 4);
  assert!(unified.record(
    (OrgId::new(1), DatabaseId::new(1), user, 1),
    RawUsageDelta::new(1, 0, 0)
  ));
  assert!(unified.high_water());
  assert_eq!(
    unified.get((OrgId::new(1), DatabaseId::new(1), user, 1)),
    Some(RawUsageDelta::new(1, 0, 0))
  );
  let mut unified_meta = UnifiedMetaUsageBatch::with_limits(1, 3, 4);
  assert!(unified_meta.record(
    (OrgId::new(1), DatabaseId::new(1), 1),
    MetaUsageDelta::new(10, 0, 0, 0)
  ));
  assert!(unified_meta.high_water());
  assert_eq!(
    unified_meta.get((OrgId::new(1), DatabaseId::new(1), 1)),
    Some(MetaUsageDelta::new(10, 0, 0, 0))
  );
}
