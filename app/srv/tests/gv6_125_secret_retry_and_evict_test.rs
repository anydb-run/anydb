#![cfg(all(feature = "worker_workerd", feature = "role-sql"))]

//! Regression tests for `GV6_125`: worker_runtime secret retry backoff in `Local`
//! (`remote_probe == false`) mode, zero idle polling on steady state, and `pending_evict`
//! preservation across `ENGINE_BUSY` and `CoreSlot::Retiring` cancellation.

use core::{
  cell::{Cell, RefCell},
  time::Duration,
};
use std::{error::Error as StdError, rc::Rc};

use anydb_mock_kv::MemKvStore;
use anydb_mock_obj::MemObjStore;
use anydb_net::Shutdown;
use anydb_rel_sys::{WorkerSecretRow, WorkerSecretRowKey};
use anydb_spi_kv::{
  CdcCursor, CdcPage, CdcSource, KeyRange, KvBatch, KvErr, KvPair, KvResult, KvStore, KvTxn,
  ScanStatus, ShardFence, VersionedVal, WriteCond, WriteItem,
};
use anydb_spi_rel::{RelKey, RelRow, RowBuilder, RowKeyAad, row_key};
use anydb_spi_type::{DeadlineMs, Epoch, KeyspaceId, NodeId, TenantId};
use anydb_spi_worker::{
  ScheduledEvent, TriggerEvent, TriggerOutcome, WorkerBundle, WorkerMethod, WorkerReq, WorkerRes,
  WorkerResult,
};
use anydb_srv::worker_runtime::{CoreOpGate, WorkerCoreFactory, WorkerCoreRunner, WorkerdRuntime};
use anydb_worker_deploy::chunk_crc32;
use anydb_worker_host::{WorkerSecretKeyring, seal_worker_secret};
use hio::{Runtime, spawn_local};
use hio_exec::{Either, select, sleep};
use hio_sync::Notify;
use hlc_clock::HlcTs;
use ihash::{HashMap, HashMapExt};

type TestResult<T = ()> = Result<T, Box<dyn StdError>>;

#[derive(Default)]
struct TestGate {
  active_cnt: Cell<usize>,
  idle: Notify,
}

impl TestGate {
  fn enter(gate: &Rc<Self>) -> TestGateGuard {
    gate.active_cnt.set(gate.active_cnt.get().saturating_add(1));
    TestGateGuard(Rc::clone(gate))
  }
}

struct TestGateGuard(Rc<TestGate>);

impl Drop for TestGateGuard {
  fn drop(&mut self) {
    let left = self.0.active_cnt.get().saturating_sub(1);
    self.0.active_cnt.set(left);
    if left == 0 {
      self.0.idle.notify_one();
    }
  }
}

impl CoreOpGate for TestGate {
  fn active_cnt(&self) -> usize {
    self.active_cnt.get()
  }
  async fn wait_idle(&self) {
    while self.active_cnt.get() > 0 {
      self.idle.notified().await;
    }
  }
}

#[derive(Clone)]
struct IsolateMetrics {
  evict_cnt: Rc<Cell<usize>>,
  evict_call_cnt: Rc<Cell<usize>>,
  compile_cnt: Rc<Cell<usize>>,
  park_fetch: Rc<Cell<bool>>,
  fetch_entered: Rc<Notify>,
  fetch_release: Rc<Notify>,
  active_gate: Rc<RefCell<Option<Rc<TestGate>>>>,
}

impl IsolateMetrics {
  fn new() -> Self {
    Self {
      evict_cnt: Rc::new(Cell::new(0)),
      evict_call_cnt: Rc::new(Cell::new(0)),
      compile_cnt: Rc::new(Cell::new(0)),
      park_fetch: Rc::new(Cell::new(false)),
      fetch_entered: Rc::new(Notify::new()),
      fetch_release: Rc::new(Notify::new()),
      active_gate: Rc::new(RefCell::new(None)),
    }
  }
}

type EnvVarPair = (Box<str>, Box<str>);
type IsolateBundleKey = (TenantId, Box<str>, Box<str>);
type IsolateEnvCache = HashMap<IsolateBundleKey, Vec<EnvVarPair>>;

struct MockIsolateCore {
  cached: IsolateEnvCache,
  metrics: IsolateMetrics,
}

impl WorkerCoreRunner for MockIsolateCore {
  fn prepare_bundle(&self, _bundle: &WorkerBundle) -> WorkerResult<()> {
    Ok(())
  }

  async fn call_trigger_batch(
    &mut self,
    _bundle: &WorkerBundle,
    event_li: &[TriggerEvent],
  ) -> WorkerResult<Vec<TriggerOutcome>> {
    Ok(vec![TriggerOutcome::Ack; event_li.len()])
  }

  async fn call_fetch(
    &mut self,
    bundle: &WorkerBundle,
    _req: WorkerReq,
  ) -> WorkerResult<WorkerRes> {
    let ver = bundle.path.version.clone().unwrap_or_default();
    let key = (bundle.path.tenant_id, bundle.path.module.clone(), ver);
    let cf_val: Box<str> = {
      let env = if let Some(existing) = self.cached.get(&key) {
        existing
      } else {
        self
          .metrics
          .compile_cnt
          .set(self.metrics.compile_cnt.get() + 1);
        self.cached.insert(key.clone(), bundle.env_var_li.clone());
        &self.cached[&key]
      };
      env
        .iter()
        .find(|(k, _)| k.as_ref() == "CF_TOKEN")
        .map_or("<missing>", |(_, v)| v.as_ref())
        .into()
    };
    if self.metrics.park_fetch.get() {
      self.metrics.fetch_entered.notify_one();
      self.metrics.fetch_release.notified().await;
    }
    Ok(WorkerRes {
      status: 200,
      header_li: Vec::new(),
      body: cf_val.as_bytes().to_vec(),
    })
  }

  async fn call_scheduled(
    &mut self,
    _bundle: &WorkerBundle,
    _event: &ScheduledEvent,
  ) -> WorkerResult<()> {
    Ok(())
  }

  fn evict_bundle(&mut self, tenant_id: TenantId, module: &str) -> usize {
    self
      .metrics
      .evict_call_cnt
      .set(self.metrics.evict_call_cnt.get() + 1);
    let keys: Vec<_> = self
      .cached
      .keys()
      .filter(|(tid, mod_name, _)| *tid == tenant_id && mod_name.as_ref() == module)
      .cloned()
      .collect();
    let n = keys.len();
    for k in keys {
      self.cached.remove(&k);
    }
    self.metrics.evict_cnt.set(self.metrics.evict_cnt.get() + n);
    n
  }
}

struct MockIsolateFactory {
  metrics: IsolateMetrics,
}

impl WorkerCoreFactory for MockIsolateFactory {
  type Core = MockIsolateCore;
  type Gate = TestGate;

  fn build(&self) -> WorkerResult<(Self::Core, Rc<Self::Gate>)> {
    let gate = Rc::new(TestGate::default());
    *self.metrics.active_gate.borrow_mut() = Some(Rc::clone(&gate));
    Ok((
      MockIsolateCore {
        cached: HashMap::new(),
        metrics: self.metrics.clone(),
      },
      gate,
    ))
  }
}

#[derive(Clone)]
struct FaultSecretKvStore {
  inner: MemKvStore,
  epoch: Rc<Cell<u64>>,
  secret_prefix: Vec<u8>,
  fail_cdc_cnt: Rc<Cell<usize>>,
  cdc_poll_cnt: Rc<Cell<usize>>,
  fail_scan_cnt: Rc<Cell<usize>>,
  secret_scan_cnt: Rc<Cell<usize>>,
}

impl FaultSecretKvStore {
  fn new(secret_prefix: Vec<u8>) -> Self {
    Self {
      inner: MemKvStore::new(),
      epoch: Rc::new(Cell::new(1)),
      secret_prefix,
      fail_cdc_cnt: Rc::new(Cell::new(0)),
      cdc_poll_cnt: Rc::new(Cell::new(0)),
      fail_scan_cnt: Rc::new(Cell::new(0)),
      secret_scan_cnt: Rc::new(Cell::new(0)),
    }
  }
}

impl KvStore for FaultSecretKvStore {
  type Txn = <MemKvStore as KvStore>::Txn;

  fn epoch(&self) -> Epoch {
    Epoch::new(self.epoch.get())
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
    if range.start.starts_with(&self.secret_prefix) {
      self
        .secret_scan_cnt
        .set(self.secret_scan_cnt.get().saturating_add(1));
      if self.fail_scan_cnt.get() > 0 {
        self.fail_scan_cnt.set(self.fail_scan_cnt.get() - 1);
        return Err(KvErr::Unavailable(Box::from(
          "injected worker_secret scan failure",
        )));
      }
    }
    self.inner.scan(range, read_ts, deadline).await
  }

  async fn scan_into(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    out: &mut KvBatch,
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
    self.inner.begin(deadline).await
  }
}

impl CdcSource for FaultSecretKvStore {
  async fn poll_cdc(
    &self,
    after: CdcCursor,
    limit: usize,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<CdcPage> {
    self
      .cdc_poll_cnt
      .set(self.cdc_poll_cnt.get().saturating_add(1));
    if self.fail_cdc_cnt.get() > 0 {
      self.fail_cdc_cnt.set(self.fail_cdc_cnt.get() - 1);
      return Err(KvErr::Unavailable(Box::from(
        "injected worker_secret poll_cdc failure",
      )));
    }
    self.inner.poll_cdc(after, limit, deadline).await
  }
}

fn worker_secret_prefix(tenant_id: u64, worker_name: &str) -> TestResult<Vec<u8>> {
  let handle_prefix = WorkerSecretRowKey::worker_prefix(tenant_id, worker_name);
  Ok(
    row_key(
      true,
      &tenant_id.to_be_bytes(),
      WorkerSecretRow::TABLE,
      &handle_prefix,
    )?
    .into_vec(),
  )
}

async fn store_secret<K: KvStore>(
  kv: &K,
  ring: &WorkerSecretKeyring,
  plaintext: &[u8],
  updated_ms: u64,
) -> TestResult {
  let (_, ciphertext) = seal_worker_secret(ring, 7, "ops", "CF_TOKEN", plaintext)?;
  let row = WorkerSecretRow {
    tenant_id: 7,
    worker_name: String::from("ops"),
    secret_key: String::from("CF_TOKEN"),
    ciphertext,
    key_ver: 1,
    updated_ms,
  };
  let kv_key = row_key(
    true,
    &7_u64.to_be_bytes(),
    WorkerSecretRow::TABLE,
    row.key().to_handle().as_slice(),
  )?
  .into_vec();
  let fence = kv.shard_fence(&kv_key)?;
  let mut val = Vec::new();
  let aad = RowKeyAad::new(KeyspaceId::default(), &kv_key);
  row.encode(&mut RowBuilder::new_with_aad(&mut val, aad))?;
  let mut txn = kv.begin(None).await?;
  txn.put_cond(kv_key, val, WriteCond::None)?;
  txn.commit(&[fence], None).await?;
  Ok(())
}

fn deploy_body_json(tenant_id: u64, name: &str) -> Vec<u8> {
  let code = b"ok";
  let crc = chunk_crc32(code);
  format!(
    r#"{{
      "manifest": {{
        "tenant_id": {tenant_id},
        "name": "{name}",
        "entry": "index.js",
        "chunk_li": [{{"path":"index.js","kind":"esm","size":2,"crc32c":{crc},"encoding":"identity"}}],
        "env_var_li": [{{"key":"ENV_MODE","value":"prod"}}],
        "secret_key_li": ["CF_TOKEN"]
      }},
      "chunk_li": [{{"path":"index.js","data_b64":"b2s="}}]
    }}"#
  )
  .into_bytes()
}

fn fetch_req() -> WorkerReq {
  WorkerReq {
    method: WorkerMethod::Get,
    url: Box::from("https://worker.internal/"),
    header_li: Vec::new(),
    body: Vec::new(),
  }
}

#[test]
fn gv6_125_cdc_retry_backoff_evicts_without_wake_and_stops_idle_polling() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let kv = FaultSecretKvStore::new(worker_secret_prefix(7, "ops")?);
    let obj = MemObjStore::new();
    let metrics = IsolateMetrics::new();
    let ring = WorkerSecretKeyring::from_single(1, [0x41_u8; 32])?;
    store_secret(&kv, &ring, b"tok-v1", 100).await?;

    let runtime = Rc::new(
      WorkerdRuntime::from_factory(
        kv.clone(),
        NodeId::new(1),
        Some(obj.clone()),
        Some(MockIsolateFactory {
          metrics: metrics.clone(),
        }),
        false,
        true,
      )?
      .with_secret_keyring(ring.clone()),
    );
    let _ = runtime
      .deploy_json(&deploy_body_json(7, "ops"), 100)
      .await?;
    let _ = runtime.sync_secret_cdc_once().await?;
    assert_eq!(
      runtime.call_fetch(7, "ops", fetch_req()).await?.body,
      b"tok-v1"
    );
    assert_eq!(metrics.compile_cnt.get(), 1);
    let evict_before = metrics.evict_cnt.get();

    store_secret(&kv, &ring, b"tok-v2-retry", 200).await?;
    kv.fail_cdc_cnt.set(2);

    let stop = Shutdown::new();
    let rt_loop = Rc::clone(&runtime);
    let stop_loop = stop.clone();
    let handle = spawn_local(async move {
      rt_loop.run_with_secret_cdc(stop_loop, None, None).await;
    });

    for _ in 0..40 {
      if metrics.evict_cnt.get() > evict_before {
        break;
      }
      sleep(Duration::from_millis(30)).await;
    }
    assert_eq!(kv.fail_cdc_cnt.get(), 0);
    assert!(metrics.evict_cnt.get() > evict_before);
    assert_eq!(
      runtime.call_fetch(7, "ops", fetch_req()).await?.body,
      b"tok-v2-retry"
    );

    // Consecutive success with no changes clears `secret_retry_at` and performs zero idle polls.
    let polls_steady = kv.cdc_poll_cnt.get();
    sleep(Duration::from_millis(450)).await;
    assert_eq!(kv.cdc_poll_cnt.get(), polls_steady);

    stop.trigger();
    let _ = handle.await;
    Ok(())
  }))
}

#[test]
fn gv6_125_epoch_secret_retry_backoff_evicts_without_wake_and_stops_idle_polling() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let kv = FaultSecretKvStore::new(worker_secret_prefix(7, "ops")?);
    let obj = MemObjStore::new();
    let metrics = IsolateMetrics::new();
    let ring = WorkerSecretKeyring::from_single(1, [0x42_u8; 32])?;
    store_secret(&kv, &ring, b"tok-v1", 100).await?;

    let runtime = Rc::new(
      WorkerdRuntime::from_factory(
        kv.clone(),
        NodeId::new(1),
        Some(obj.clone()),
        Some(MockIsolateFactory {
          metrics: metrics.clone(),
        }),
        false,
        true,
      )?
      .with_secret_keyring(ring.clone()),
    );
    let _ = runtime
      .deploy_json(&deploy_body_json(7, "ops"), 100)
      .await?;
    assert_eq!(
      runtime.call_fetch(7, "ops", fetch_req()).await?.body,
      b"tok-v1"
    );
    assert_eq!(metrics.compile_cnt.get(), 1);

    store_secret(&kv, &ring, b"tok-v2-init", 200).await?;
    kv.fail_scan_cnt.set(1);

    let stop = Shutdown::new();
    let wake = Rc::new(Notify::new());
    let rt_loop = Rc::clone(&runtime);
    let stop_loop = stop.clone();
    let wake_loop = Rc::clone(&wake);
    let handle = spawn_local(async move {
      rt_loop
        .run_with_wake(stop_loop, None, Some(wake_loop))
        .await;
    });

    for _ in 0..40 {
      if metrics.evict_cnt.get() >= 1 {
        break;
      }
      sleep(Duration::from_millis(30)).await;
    }
    assert_eq!(kv.fail_scan_cnt.get(), 0);
    assert!(metrics.evict_cnt.get() >= 1);
    assert_eq!(
      runtime.call_fetch(7, "ops", fetch_req()).await?.body,
      b"tok-v2-init"
    );

    let scans_steady = kv.secret_scan_cnt.get();
    sleep(Duration::from_millis(450)).await;
    assert_eq!(kv.secret_scan_cnt.get(), scans_steady);

    store_secret(&kv, &ring, b"tok-v3-epoch", 300).await?;
    kv.fail_scan_cnt.set(2);
    kv.epoch.set(2);
    wake.notify_one();

    for _ in 0..40 {
      if metrics.evict_cnt.get() >= 2 {
        break;
      }
      sleep(Duration::from_millis(30)).await;
    }
    assert_eq!(kv.fail_scan_cnt.get(), 0);
    assert!(metrics.evict_cnt.get() >= 2);
    assert_eq!(
      runtime.call_fetch(7, "ops", fetch_req()).await?.body,
      b"tok-v3-epoch"
    );

    let scans_after_epoch = kv.secret_scan_cnt.get();
    sleep(Duration::from_millis(450)).await;
    assert_eq!(kv.secret_scan_cnt.get(), scans_after_epoch);

    stop.trigger();
    let _ = handle.await;
    Ok(())
  }))
}

#[test]
fn gv6_125_prepare_guard_preserves_pending_evict_across_engine_busy_and_retiring_cancel()
-> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let kv = MemKvStore::new();
    let obj = MemObjStore::new();
    let metrics = IsolateMetrics::new();
    let ring = WorkerSecretKeyring::from_single(1, [0x43_u8; 32])?;
    store_secret(&kv, &ring, b"tok-v1", 100).await?;

    let runtime = Rc::new(
      WorkerdRuntime::from_factory(
        kv.clone(),
        NodeId::new(1),
        Some(obj.clone()),
        Some(MockIsolateFactory {
          metrics: metrics.clone(),
        }),
        false,
        true,
      )?
      .with_secret_keyring(ring.clone()),
    );
    let _ = runtime
      .deploy_json(&deploy_body_json(7, "ops"), 100)
      .await?;
    let _ = runtime.sync_secret_cdc_once().await?;
    assert_eq!(
      runtime.call_fetch(7, "ops", fetch_req()).await?.body,
      b"tok-v1"
    );
    let evict_before_busy = metrics.evict_cnt.get();

    // Part A: `ENGINE_BUSY` in `prepare_guard` must not consume or drop `pending_evict`.
    metrics.park_fetch.set(true);
    let rt_task1 = Rc::clone(&runtime);
    let task1 = spawn_local(async move { rt_task1.call_fetch(7, "ops", fetch_req()).await });
    metrics.fetch_entered.notified().await;
    metrics.park_fetch.set(false);

    store_secret(&kv, &ring, b"tok-v2-busy", 200).await?;
    let _ = runtime.sync_secret_cdc_once().await?;

    let busy_err = runtime
      .call_fetch(7, "ops", fetch_req())
      .await
      .err()
      .ok_or("expected ENGINE_BUSY when core is in flight")?;
    assert!(busy_err.contains("worker core unavailable"));

    metrics.fetch_release.notify_one();
    let res1 = task1
      .await
      .map_err(|e| format!("task1 join error: {e:?}"))??;
    assert_eq!(res1.body, b"tok-v1");

    let res_after_busy = runtime.call_fetch(7, "ops", fetch_req()).await?;
    assert_eq!(res_after_busy.body, b"tok-v2-busy");
    assert!(metrics.evict_cnt.get() > evict_before_busy);

    // Part B: cancelling `prepare_guard` while waiting on `CoreSlot::Retiring` must preserve `pending_evict`.
    let gate = metrics
      .active_gate
      .borrow()
      .clone()
      .ok_or("missing active core gate")?;
    let op_guard = Some(TestGate::enter(&gate));
    metrics.park_fetch.set(true);
    let cancel_parked = select(
      runtime.call_fetch(7, "ops", fetch_req()),
      metrics.fetch_entered.notified(),
    )
    .await;
    assert!(matches!(cancel_parked, Either::Right(())));
    metrics.park_fetch.set(false);

    store_secret(&kv, &ring, b"tok-v3-retire-cancel", 300).await?;
    let _ = runtime.sync_secret_cdc_once().await?;

    let evict_calls_before = metrics.evict_call_cnt.get();
    let cancel_retiring = select(
      runtime.call_fetch(7, "ops", fetch_req()),
      sleep(Duration::from_millis(15)),
    )
    .await;
    assert!(matches!(cancel_retiring, Either::Right(())));
    assert_eq!(metrics.evict_call_cnt.get(), evict_calls_before);

    drop(op_guard);
    let res_after_retire = runtime.call_fetch(7, "ops", fetch_req()).await?;
    assert_eq!(res_after_retire.body, b"tok-v3-retire-cancel");
    assert!(metrics.evict_call_cnt.get() > evict_calls_before);

    Ok(())
  }))
}
