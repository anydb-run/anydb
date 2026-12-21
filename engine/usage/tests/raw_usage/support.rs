//! Shared fixtures and layout checks for usage store tests.

use super::*;

pub(super) type TestResult = StdResult<(), Box<dyn error::Error>>;

pub(super) struct MemoryStore {
  pub(super) epoch_calls: Cell<u32>,
  pub(super) fail_next: Cell<bool>,
  pub(super) rows: RefCell<Vec<UsageRow>>,
}

impl MemoryStore {
  pub(super) fn new() -> Self {
    Self {
      epoch_calls: Cell::new(0),
      fail_next: Cell::new(false),
      rows: RefCell::default(),
    }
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
      return Err(Error::InvalidUsage);
    }
    self
      .rows
      .borrow_mut()
      .extend(row_li.iter().filter(|row| row.target == target).cloned());
    Ok(())
  }

  async fn scan_range(
    &self,
    _target: UsageTarget,
    _range: &KeyRange,
    _budget: TimeoutBudget,
    _abort: &AbortToken,
  ) -> Result<Vec<RowAlias>> {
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

pub(super) fn empty_budget() -> TimeoutBudget {
  TimeoutBudget::empty()
}

pub(super) fn test_abort() -> (AbortSource, AbortToken) {
  let source = AbortSource::new();
  let token = source.token();
  (source, token)
}

pub(super) fn raw_row(
  target: UsageTarget,
  hour: u64,
  org: u64,
  db: u64,
  user: u64,
  delta: RawUsageDelta,
) -> UsageRow {
  UsageRow {
    target,
    key: raw_hourly_key(&RawUsageKey {
      hour,
      org_id: org,
      db_id: db,
      user_id: user,
      node_id: 1,
      boot_epoch: 2,
    }),
    value: KeyBuf::from_vec(encode_raw_delta(delta).to_vec()),
  }
}

pub(super) fn meta_row(
  target: UsageTarget,
  hour: u64,
  org: u64,
  db: u64,
  delta: MetaUsageDelta,
) -> UsageRow {
  UsageRow {
    target,
    key: meta_ledger_key(&anydb_usage::MetaUsageKey {
      hour,
      org_id: org,
      db_id: db,
      node_id: 1,
      boot_epoch: 2,
    }),
    value: KeyBuf::from_vec(encode_meta_delta(delta).to_vec()),
  }
}

pub(super) async fn open_store() -> Result<(MockCluster, TiKvUsageStore<MockTiKvClient>)> {
  let cluster = MockCluster::new();
  cluster.add_keyspace("anydb_pg");
  let sys = MockTiKvClient::new(cluster.clone(), cluster.codec("anydb")?);
  let engine = MockTiKvClient::new(cluster.clone(), cluster.codec("anydb_pg")?);
  Ok((
    cluster,
    TiKvUsageStore::new(sys).with_engine(EngineKind::Pg, engine),
  ))
}

#[test]
fn raw_meta_and_summary_layouts_are_fixed_width() {
  let raw_key = raw_hourly_key(&RawUsageKey {
    hour: 9,
    org_id: 3,
    db_id: 5,
    user_id: 7,
    node_id: 11,
    boot_epoch: 13,
  });
  assert_eq!(raw_key.len(), RAW_KEY_LEN);
  let decoded = decode_raw_hourly_key(&raw_key).expect("valid raw key");
  assert_eq!((decoded.org_id, decoded.db_id, decoded.user_id), (3, 5, 7));
  assert_eq!((decoded.node_id, decoded.boot_epoch), (11, 13));

  let delta = RawUsageDelta::new(13, 17, -42).with_io_byte(1_001, 2_002);
  let encoded = encode_raw_delta(delta);
  assert_eq!(encoded.len(), RAW_VALUE_LEN);
  assert_eq!(decode_raw_delta(&encoded).expect("valid raw value"), delta);
  assert!(matches!(
    decode_raw_delta(&encoded[..RAW_VALUE_LEN - 1]),
    Err(Error::CorruptValue)
  ));

  let meta_key = meta_ledger_key(&anydb_usage::MetaUsageKey {
    hour: 9,
    org_id: 3,
    db_id: 5,
    node_id: 11,
    boot_epoch: 13,
  });
  assert_eq!(meta_key.len(), META_LEDGER_KEY_LEN);
  let meta = decode_meta_ledger_key(&meta_key).expect("valid meta key");
  assert_eq!((meta.hour, meta.org_id, meta.db_id), (9, 3, 5));
  let meta_delta = MetaUsageDelta::new(1_234, 2, 3, 4);
  let meta_encoded = encode_meta_delta(meta_delta);
  assert_eq!(meta_encoded.len(), META_VALUE_LEN);
  assert_eq!(
    decode_meta_delta(&meta_encoded).expect("valid meta value"),
    meta_delta
  );

  let db = DbSummary {
    owner_user_id: 7,
    as_of_hour: 100,
    data_byte: 1_000,
    meta_byte: 200,
    table_cnt: 3,
    obj_cnt: 4,
    retired_at_hour: None,
  };
  assert_eq!(DbSummary::decode(&db.encode()).expect("db"), db);
  assert_eq!(db.encode().len(), DB_SUMMARY_VALUE_LEN);
  assert_eq!(db_summary_key(1, 2).len(), DB_SUMMARY_KEY_LEN);
  assert_eq!(
    decode_db_key(&db_summary_key(1, 2)).expect("db key"),
    (1, 2)
  );

  let user_space = UserSpaceSummary {
    as_of_hour: 100,
    db_cnt: 1,
    table_cnt: 2,
    obj_cnt: 3,
    data_byte: 4_000,
    meta_byte: 500,
  };
  assert_eq!(
    UserSpaceSummary::decode(&user_space.encode()).expect("user space"),
    user_space
  );
  assert_eq!(user_space.encode().len(), USER_SPACE_VALUE_LEN);
  let org_space = OrgSpaceSummary {
    as_of_hour: 100,
    db_cnt: 1,
    table_cnt: 2,
    obj_cnt: 3,
    data_byte: 4_000,
    meta_byte: 500,
    org_meta_byte: 77,
  };
  assert_eq!(
    OrgSpaceSummary::decode(&org_space.encode()).expect("org space"),
    org_space
  );
  assert_eq!(org_space.encode().len(), ORG_SPACE_VALUE_LEN);
  assert_eq!(user_summary_key(1, 2, 202601).len(), USER_SUMMARY_KEY_LEN);
  assert_eq!(
    decode_user_summary_key(&user_summary_key(1, 2, 202601)).expect("user summary key"),
    (1, 2, 202601)
  );

  let month = MonthSummary {
    settled_until_hour: 50,
    read_row_cnt: 1,
    write_row_cnt: 2,
    read_byte: 3,
    write_byte: 4,
    settled_byte_hour: u128::MAX - 7,
  };
  let month_encoded = month.encode();
  assert_eq!(month_encoded.len(), MONTH_SUMMARY_VALUE_LEN);
  assert_eq!(MonthSummary::decode(&month_encoded).expect("month"), month);

  let jan_start = month_start_hour(202401);
  assert_eq!(month_of_hour(jan_start), 202401);
  assert_eq!(next_month(202412), 202501);
  assert_eq!(prev_month(202501), 202412);
  assert_eq!(month_end_hour(202402) - month_start_hour(202402), 29 * 24);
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
  assert_eq!(LOCAL_META_HARD_CAP, 16_384);
  assert_eq!(meta.take_batch().len(), 1);
  assert!(meta.is_empty());

  let mut unified = UnifiedUsageBatch::with_limits(1, 3, 4);
  assert!(unified.record(
    (OrgId::new(1), DatabaseId::new(1), user, 1),
    RawUsageDelta::new(1, 0, 0)
  ));
  assert!(unified.high_water());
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
