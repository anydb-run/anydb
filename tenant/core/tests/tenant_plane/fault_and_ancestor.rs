use core::cell::Cell;
use std::rc::Rc;

use anydb_mock_kv::MemKvStore;
use anydb_rel_sys::{OutboxEntry, TenantRow, TenantRowKey};
use anydb_spi_kv::{
  CommitRes, KeyRange, KvErr, KvPair, KvResult, KvStore, KvTxn, LockMode, LockWaitPolicy,
  ScanStatus, ShardFence, VersionedVal, WriteCond, WriteItem,
};
use anydb_spi_proto::{EventEmitSpi, EventStageReq, ProtoErr};
use anydb_spi_rel::{RelRow, RelStaticTable, RelTxn};
use anydb_spi_tenant::{CapMask, EventInput, EventScope, TriggerCtx, sys_table_id};
use anydb_spi_type::{DatabaseId, DeadlineMs, EngineId, EngineMask, SchemaId, TenantId};
use anydb_tenant::{Error, RuleArgs, TenantPlane};
use hlc_clock::HlcTs;

use super::common::{
  TestSink, block_on, decode_rel_row, is_r03_outbox_key, key_table, outbox_entries, session,
};

#[test]
fn if30_cold_core_ancestor_matching_isolation_and_corrupted_path_errors() {
  block_on(Box::pin(async {
    let store = MemKvStore::new();
    let hot = TenantPlane::new(store.clone()).expect("hot plane");
    hot.bootstrap_root(EngineMask::ALL).await.expect("root");

    let parent_meta = hot
      .create_tenant(TenantId::ROOT, TenantId::ROOT, "parent", None)
      .await
      .expect("parent");
    let parent = TenantId::new(parent_meta.tenant_id).expect("parent id");
    let child_meta = hot
      .create_tenant(TenantId::ROOT, parent, "child", None)
      .await
      .expect("child");
    let child = TenantId::new(child_meta.tenant_id).expect("child id");
    let sibling_meta = hot
      .create_tenant(TenantId::ROOT, TenantId::ROOT, "sibling", None)
      .await
      .expect("sibling");
    let sibling = TenantId::new(sibling_meta.tenant_id).expect("sibling id");

    hot
      .register_rule(&RuleArgs {
        caller: &session(parent, 1, EngineId::SYS, CapMask::ALL),
        scope: EventScope::Subtree,
        engine_id: EngineId::SYS,
        source_pattern: "sys/*",
        target_fn_path: "worker/parent-audit",
        max_attempts: 2,
        base_backoff_ms: 100,
        max_depth: 0,
        is_alert_rule: false,
      })
      .await
      .expect("parent subtree rule");
    hot
      .register_rule(&RuleArgs {
        caller: &session(sibling, 1, EngineId::SYS, CapMask::ALL),
        scope: EventScope::Subtree,
        engine_id: EngineId::SYS,
        source_pattern: "sys/*",
        target_fn_path: "worker/sibling-audit",
        max_attempts: 2,
        base_backoff_ms: 100,
        max_depth: 0,
        is_alert_rule: false,
      })
      .await
      .expect("sibling subtree rule");
    hot
      .register_rule(&RuleArgs {
        caller: &session(child, 1, EngineId::PG, CapMask::ALL),
        scope: EventScope::SelfOnly,
        engine_id: EngineId::PG,
        source_pattern: "pg/*",
        target_fn_path: "worker/child-pg",
        max_attempts: 2,
        base_backoff_ms: 100,
        max_depth: 0,
        is_alert_rule: false,
      })
      .await
      .expect("child pg rule");

    let sys_event = EventInput {
      engine_id: EngineId::SYS,
      source_path: "sys/tenant".to_owned(),
      event_kind: "create".to_owned(),
      payload: b"ok".to_vec(),
    };
    let pg_event = EventInput {
      engine_id: EngineId::PG,
      source_path: "pg/db".to_owned(),
      event_kind: "write".to_owned(),
      payload: b"row".to_vec(),
    };

    // Cold core with empty cache must load the entire ancestor chain on prepare_tenant.
    let cold = TenantPlane::new(store).expect("cold plane");
    // Unwarmed cache rejects stage_in_txn explicitly instead of degrading to self-only.
    let mut unwarmed_sink = TestSink::default();
    let unwarmed_err = cold
      .stage_in_txn(
        &mut unwarmed_sink,
        &TriggerCtx::new(1),
        &EventStageReq {
          origin_tenant_id: child,
          occurred_ms: 10,
          occurrence_id: 9,
          input: sys_event.as_ref(),
        },
      )
      .unwrap_err();
    assert!(matches!(unwarmed_err, ProtoErr::EmitFailed(_)));

    cold
      .prepare_tenant(child)
      .await
      .expect("prepare child on cold core");
    assert!(cold.has_rules(child, EngineId::SYS, true));
    assert!(cold.has_rules(child, EngineId::PG, false));

    let mut hot_sink = TestSink::default();
    let mut cold_sink = TestSink::default();
    let req_sys = EventStageReq {
      origin_tenant_id: child,
      occurred_ms: 50,
      occurrence_id: 10,
      input: sys_event.as_ref(),
    };
    assert_eq!(
      hot
        .stage_in_txn(&mut hot_sink, &TriggerCtx::new(7), &req_sys)
        .unwrap(),
      1
    );
    assert_eq!(
      cold
        .stage_in_txn(&mut cold_sink, &TriggerCtx::new(7), &req_sys)
        .unwrap(),
      1
    );
    let cold_entries = outbox_entries(&cold_sink);
    assert_eq!(cold_entries.len(), 1);
    assert_eq!(cold_entries[0].2.runner_tenant_id, parent.get());
    assert_eq!(cold_entries[0].1.tenant_id, child.get());
    assert_ne!(cold_entries[0].2.runner_tenant_id, sibling.get());

    // Non-SYS event on child only matches child's PG rule, never ancestor/sibling rules.
    let mut pg_sink = TestSink::default();
    assert_eq!(
      cold
        .stage_in_txn(
          &mut pg_sink,
          &TriggerCtx::new(8),
          &EventStageReq {
            origin_tenant_id: child,
            occurred_ms: 51,
            occurrence_id: 11,
            input: pg_event.as_ref(),
          },
        )
        .unwrap(),
      1
    );
    let pg_entries = outbox_entries(&pg_sink);
    assert_eq!(pg_entries[0].2.runner_tenant_id, child.get());

    // Corrupted ancestor_path must return ProtoErr::InvalidConfig rather than silent degradation.
    let corrupt_store = MemKvStore::new();
    let corrupt_plane = TenantPlane::new(corrupt_store).expect("corrupt plane");
    corrupt_plane
      .bootstrap_root(EngineMask::ALL)
      .await
      .expect("root");
    let created = corrupt_plane
      .create_tenant(TenantId::ROOT, TenantId::ROOT, "c", None)
      .await
      .expect("c");
    let cid = TenantId::new(created.tenant_id).expect("cid");
    // Inject invalid persisted bytes below the public mutation API.
    let mut txn = corrupt_plane
      .rel()
      .begin(cid, DatabaseId::new(0), SchemaId::new(0), TenantRow::TABLE)
      .await
      .unwrap();
    let mut row = TenantRow::get(
      &txn,
      &TenantRowKey {
        tenant_id: cid.get(),
      },
    )
    .await
    .unwrap()
    .unwrap();
    row.ancestor_path = vec![cid.get()];
    TenantRow::put(&mut txn, &row).await.unwrap();
    txn.commit().await.unwrap();
    corrupt_plane.load_tenant(cid).await.unwrap();
    let mut corrupt_sink = TestSink::default();
    let corrupt_err = corrupt_plane
      .stage_in_txn(
        &mut corrupt_sink,
        &TriggerCtx::new(9),
        &EventStageReq {
          origin_tenant_id: cid,
          occurred_ms: 60,
          occurrence_id: 12,
          input: sys_event.as_ref(),
        },
      )
      .unwrap_err();
    assert!(matches!(corrupt_err, ProtoErr::InvalidConfig(_)));
  }));
}

#[derive(Clone, Default)]
struct FaultCfg {
  fail_outbox_put: Rc<Cell<bool>>,
  fail_commit: Rc<Cell<bool>>,
}

struct FaultKvTxn {
  inner: <MemKvStore as KvStore>::Txn,
  cfg: FaultCfg,
}

impl KvTxn for FaultKvTxn {
  fn start_ts(&self) -> HlcTs {
    self.inner.start_ts()
  }

  fn set_txn_source(&mut self, source: u64) {
    self.inner.set_txn_source(source);
  }

  async fn get(&self, key: &[u8], deadline: Option<DeadlineMs>) -> KvResult<Option<Vec<u8>>> {
    self.inner.get(key, deadline).await
  }

  async fn batch_get(
    &self,
    key_li: &[&[u8]],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    self.inner.batch_get(key_li, deadline).await
  }

  async fn scan(&self, range: &KeyRange, deadline: Option<DeadlineMs>) -> KvResult<Vec<KvPair>> {
    self.inner.scan(range, deadline).await
  }

  async fn scan_into(
    &self,
    range: &KeyRange,
    out: &mut anydb_spi_kv::KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    self.inner.scan_into(range, out, deadline).await
  }

  fn put(&mut self, key: Vec<u8>, val: Vec<u8>) -> KvResult<()> {
    if self.cfg.fail_outbox_put.get() && key_table(&key) == Some(sys_table_id::OUTBOX.get()) {
      return Err(KvErr::Unavailable(Box::from("injected outbox put failure")));
    }
    self.inner.put(key, val)
  }

  fn put_cond(&mut self, key: Vec<u8>, val: Vec<u8>, cond: WriteCond) -> KvResult<()> {
    self.inner.put_cond(key, val, cond)
  }

  fn delete(&mut self, key: Vec<u8>) -> KvResult<()> {
    self.inner.delete(key)
  }

  fn delete_cond(&mut self, key: Vec<u8>, cond: WriteCond) -> KvResult<()> {
    self.inner.delete_cond(key, cond)
  }

  async fn lock_keys(
    &mut self,
    key_li: &[&[u8]],
    mode: LockMode,
    wait: LockWaitPolicy,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<()> {
    self.inner.lock_keys(key_li, mode, wait, deadline).await
  }

  async fn unlock_keys(&mut self, key_li: &[&[u8]]) -> KvResult<()> {
    self.inner.unlock_keys(key_li).await
  }

  async fn commit(
    self,
    fence_li: &[ShardFence],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<CommitRes> {
    if self.cfg.fail_commit.get() {
      return Err(KvErr::Unavailable(Box::from("injected commit failure")));
    }
    self.inner.commit(fence_li, deadline).await
  }

  async fn rollback(self) -> KvResult<()> {
    self.inner.rollback().await
  }
}

#[derive(Clone)]
struct FaultKvStore {
  inner: MemKvStore,
  cfg: FaultCfg,
}

impl KvStore for FaultKvStore {
  type Txn = FaultKvTxn;

  fn epoch(&self) -> anydb_spi_type::Epoch {
    self.inner.epoch()
  }

  fn shard_fence(&self, key: &[u8]) -> KvResult<ShardFence> {
    self.inner.shard_fence(key)
  }

  async fn get(
    &self,
    key: &[u8],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Option<Vec<u8>>> {
    self.inner.get(key, read_ts, deadline).await
  }

  async fn get_versioned(
    &self,
    key: &[u8],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Option<VersionedVal>> {
    self.inner.get_versioned(key, read_ts, deadline).await
  }

  async fn batch_get(
    &self,
    key_li: &[&[u8]],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    self.inner.batch_get(key_li, read_ts, deadline).await
  }

  async fn scan(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<KvPair>> {
    self.inner.scan(range, read_ts, deadline).await
  }

  async fn scan_into(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    out: &mut anydb_spi_kv::KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    self.inner.scan_into(range, read_ts, out, deadline).await
  }

  async fn write_batch(
    &self,
    fence_li: &[ShardFence],
    item_li: &[WriteItem],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<HlcTs> {
    self.inner.write_batch(fence_li, item_li, deadline).await
  }

  async fn delete_range(
    &self,
    fence_li: &[ShardFence],
    start: &[u8],
    end: &[u8],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<u64> {
    self
      .inner
      .delete_range(fence_li, start, end, deadline)
      .await
  }

  async fn begin(&self, deadline: Option<DeadlineMs>) -> KvResult<Self::Txn> {
    Ok(FaultKvTxn {
      inner: self.inner.begin(deadline).await?,
      cfg: self.cfg.clone(),
    })
  }
}

#[test]
fn if22_create_tenant_and_outbox_event_commit_or_rollback_atomically() {
  block_on(Box::pin(async {
    let raw_kv = MemKvStore::new();
    let cfg = FaultCfg::default();
    let kv = FaultKvStore {
      inner: raw_kv.clone(),
      cfg: cfg.clone(),
    };
    let plane = TenantPlane::new(kv).expect("plane");
    plane.bootstrap_root(EngineMask::ALL).await.expect("root");

    // Without matching rules, create_tenant writes zero rows to R03 table 99.
    let no_rule_child = plane
      .create_tenant(TenantId::ROOT, TenantId::ROOT, "plain", Some("plain"))
      .await
      .expect("plain child");
    let all_pairs = raw_kv
      .scan(&KeyRange::forward(vec![b's'], vec![b't'], 1024), None, None)
      .await
      .expect("scan");
    assert!(
      all_pairs
        .iter()
        .all(|pair| key_table(&pair.key) != Some(sys_table_id::OUTBOX.get())),
      "no outbox rows may be written when no rule matches"
    );
    assert_eq!(
      plane
        .resolve_route_slug("plain")
        .await
        .expect("resolve")
        .map(|id| id.get()),
      Some(no_rule_child.tenant_id)
    );

    // Register a subtree rule on ROOT for sys/tenant#create.
    plane
      .register_rule(&RuleArgs {
        caller: &session(TenantId::ROOT, 1, EngineId::SYS, CapMask::ALL),
        scope: EventScope::Subtree,
        engine_id: EngineId::SYS,
        source_pattern: "sys/tenant#create",
        target_fn_path: "worker/on-tenant-create",
        max_attempts: 3,
        base_backoff_ms: 100,
        max_depth: 0,
        is_alert_rule: false,
      })
      .await
      .expect("subtree rule");

    // 1. Inject outbox table 99 write failure -> tenant row, child edge, route slug must roll back.
    cfg.fail_outbox_put.set(true);
    let err_put = plane
      .create_tenant(TenantId::ROOT, TenantId::ROOT, "fail-put", Some("fail-put"))
      .await
      .unwrap_err();
    assert!(matches!(err_put, Error::InvalidRow(_)));
    assert!(
      plane
        .resolve_route_slug("fail-put")
        .await
        .unwrap()
        .is_none()
    );
    assert_eq!(plane.children_of(TenantId::ROOT).await.unwrap().len(), 1);
    cfg.fail_outbox_put.set(false);

    // 2. Inject transaction commit failure -> nothing committed.
    cfg.fail_commit.set(true);
    let err_commit = plane
      .create_tenant(
        TenantId::ROOT,
        TenantId::ROOT,
        "fail-commit",
        Some("fail-commit"),
      )
      .await
      .unwrap_err();
    assert!(matches!(err_commit, Error::Kv(KvErr::Unavailable(_))));
    assert!(
      plane
        .resolve_route_slug("fail-commit")
        .await
        .unwrap()
        .is_none()
    );
    assert_eq!(plane.children_of(TenantId::ROOT).await.unwrap().len(), 1);
    cfg.fail_commit.set(false);

    // 3. Successful create_tenant atomically writes tenant + table 99 outbox row, readable after restart.
    let created = plane
      .create_tenant(
        TenantId::ROOT,
        TenantId::ROOT,
        "atomic-ok",
        Some("atomic-ok"),
      )
      .await
      .expect("atomic create");
    let created_id = TenantId::new(created.tenant_id).expect("created id");
    let restarted = TenantPlane::new(raw_kv.clone()).expect("restarted");
    assert_eq!(
      restarted
        .load_tenant(created_id)
        .await
        .expect("load created")
        .map(|m| m.tenant_id),
      Some(created_id.get())
    );

    let outbox_rows: Vec<(Vec<u8>, OutboxEntry)> = raw_kv
      .scan(&KeyRange::forward(vec![b's'], vec![b't'], 1024), None, None)
      .await
      .unwrap()
      .into_iter()
      .filter(|pair| is_r03_outbox_key(&pair.key))
      .map(|pair| {
        let entry: OutboxEntry = decode_rel_row(&pair.key, &pair.val).expect("decode outbox");
        (pair.key, entry)
      })
      .collect();
    assert_eq!(outbox_rows.len(), 1);
    let env = outbox_rows[0].1.decode_envelope().expect("env");
    assert_eq!(outbox_rows[0].1.tenant_id, created_id.get());
    assert_eq!(env.runner_tenant_id, TenantId::ROOT.get());
    assert_eq!(env.source_path, "sys/tenant");
    assert_eq!(env.event_kind, "create");
    assert_eq!(env.inline_payload, b"atomic-ok");
  }));
}
