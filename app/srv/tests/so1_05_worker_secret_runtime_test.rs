#![cfg(all(feature = "worker_workerd", feature = "role-sql"))]

//! End-to-end runtime tests for `SO1_05`: `secret_key_li` JSON deploy, isolate startup
//! decryption, `worker_secret` CDC rotation with isolate eviction, deletion invalidation,
//! and cross-tenant isolation.

use core::{cell::Cell, time::Duration};
use std::{error::Error as StdError, rc::Rc};

use anydb_mock_kv::MemKvStore;
use anydb_mock_obj::MemObjStore;
use anydb_net::Shutdown;
use anydb_rel_sys::{WorkerSecretRow, WorkerSecretRowKey};
use anydb_spi_kv::{KvStore, KvTxn, WriteCond};
use anydb_spi_obj::{ObjKey, ObjStore};
use anydb_spi_rel::{RelKey, RelRow, RowBuilder, RowKeyAad, row_key};
use anydb_spi_type::{KeyspaceId, NodeId, TenantId};
use anydb_spi_worker::{
  ScheduledEvent, TriggerEvent, TriggerOutcome, WorkerBundle, WorkerMethod, WorkerReq, WorkerRes,
  WorkerResult,
};
use anydb_srv::worker_runtime::{CoreOpGate, WorkerCoreFactory, WorkerCoreRunner, WorkerdRuntime};
use anydb_worker_deploy::chunk_crc32;
use anydb_worker_host::{WorkerSecretKeyring, seal_worker_secret};
use hio::{Runtime, spawn_local};
use hio_exec::sleep;
use hio_sync::Notify;
use ihash::{HashMap, HashMapExt};

type TestResult<T = ()> = Result<T, Box<dyn StdError>>;

#[derive(Default)]
struct TestGate;

impl CoreOpGate for TestGate {
  fn active_cnt(&self) -> usize {
    0
  }
  async fn wait_idle(&self) {}
}

#[derive(Clone)]
struct IsolateMetrics {
  evict_cnt: Rc<Cell<usize>>,
  compile_cnt: Rc<Cell<usize>>,
}

impl IsolateMetrics {
  fn new() -> Self {
    Self {
      evict_cnt: Rc::new(Cell::new(0)),
      compile_cnt: Rc::new(Cell::new(0)),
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
    // Cache env inside the warm isolate until `evict_bundle` removes it, proving eviction works.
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
    let cf_val = env
      .iter()
      .find(|(k, _)| k.as_ref() == "CF_TOKEN")
      .map_or("<missing>", |(_, v)| v.as_ref());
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
    Ok((
      MockIsolateCore {
        cached: HashMap::new(),
        metrics: self.metrics.clone(),
      },
      Rc::new(TestGate),
    ))
  }
}

async fn put_secret(kv: &MemKvStore, row: &WorkerSecretRow) -> TestResult {
  let key = row.key();
  let kv_key = row_key(
    true,
    &row.tenant_id.to_be_bytes(),
    WorkerSecretRow::TABLE,
    key.to_handle().as_slice(),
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

async fn delete_secret(
  kv: &MemKvStore,
  tenant_id: u64,
  worker_name: &str,
  secret_key: &str,
) -> TestResult {
  let key = WorkerSecretRowKey {
    tenant_id,
    worker_name: String::from(worker_name),
    secret_key: String::from(secret_key),
  };
  let kv_key = row_key(
    true,
    &tenant_id.to_be_bytes(),
    WorkerSecretRow::TABLE,
    key.to_handle().as_slice(),
  )?
  .into_vec();
  let fence = kv.shard_fence(&kv_key)?;
  let mut txn = kv.begin(None).await?;
  txn.delete(kv_key)?;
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
fn runtime_secret_startup_cdc_rotation_eviction_and_deletion() -> TestResult {
  let rt = Runtime::new()?;
  rt.block_on(Box::pin(async {
    let kv = MemKvStore::new();
    let obj = MemObjStore::new();
    let metrics = IsolateMetrics::new();

    let mut ring = WorkerSecretKeyring::from_single(1, [0x71_u8; 32])?;
    let (_, ct_v1) = seal_worker_secret(&ring, 7, "ops", "CF_TOKEN", b"tok-v1-live")?;
    put_secret(
      &kv,
      &WorkerSecretRow {
        tenant_id: 7,
        worker_name: String::from("ops"),
        secret_key: String::from("CF_TOKEN"),
        ciphertext: ct_v1,
        key_ver: 1,
        updated_ms: 100,
      },
    )
    .await?;

    // Also store a tenant 8 secret under the same worker name to verify cross-tenant isolation.
    let (_, ct_t8) = seal_worker_secret(&ring, 8, "ops", "CF_TOKEN", b"tok-t8-other")?;
    put_secret(
      &kv,
      &WorkerSecretRow {
        tenant_id: 8,
        worker_name: String::from("ops"),
        secret_key: String::from("CF_TOKEN"),
        ciphertext: ct_t8,
        key_ver: 1,
        updated_ms: 101,
      },
    )
    .await?;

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

    let etag_7 = runtime
      .deploy_json(&deploy_body_json(7, "ops"), 100)
      .await?;
    let _etag_8 = runtime
      .deploy_json(&deploy_body_json(8, "ops"), 100)
      .await?;

    // Verify stored manifest in ObjStore carries no plaintext secret.
    let manifest_key = ObjKey::parse(&format!("worker/7/ops/@{etag_7}/manifest"))?;
    let manifest_bytes = obj.get(&manifest_key).await?.data;
    assert!(!manifest_bytes.windows(11).any(|w| w == b"tok-v1-live"));

    // First fetch decrypts v1 and injects `env.CF_TOKEN`.
    let res1 = runtime.call_fetch(7, "ops", fetch_req()).await?;
    assert_eq!(res1.body, b"tok-v1-live");
    assert_eq!(metrics.compile_cnt.get(), 1);

    // Second fetch hits warm cached isolate without recompile.
    let res1b = runtime.call_fetch(7, "ops", fetch_req()).await?;
    assert_eq!(res1b.body, b"tok-v1-live");
    assert_eq!(metrics.compile_cnt.get(), 1);

    // Tenant 8 worker sees only its own secret.
    let res_t8 = runtime.call_fetch(8, "ops", fetch_req()).await?;
    assert_eq!(res_t8.body, b"tok-t8-other");

    // Drain initial CDC events, then rotate master key v2 + secret v2 without redeploying code.
    let _ = runtime.sync_secret_cdc_once().await?;
    ring.insert(2, [0x82_u8; 32])?;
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
    let stop = Shutdown::new();
    let wake = Rc::new(Notify::new());
    let rt_loop = Rc::clone(&runtime);
    let stop_loop = stop.clone();
    let wake_loop = Rc::clone(&wake);
    let handle = spawn_local(async move {
      rt_loop
        .run_with_secret_cdc(stop_loop, None, Some(wake_loop))
        .await;
    });
    sleep(Duration::from_millis(15)).await;

    assert_eq!(
      runtime.call_fetch(7, "ops", fetch_req()).await?.body,
      b"tok-v1-live"
    );

    let (_, ct_v2) = seal_worker_secret(&ring, 7, "ops", "CF_TOKEN", b"tok-v2-rotated")?;
    put_secret(
      &kv,
      &WorkerSecretRow {
        tenant_id: 7,
        worker_name: String::from("ops"),
        secret_key: String::from("CF_TOKEN"),
        ciphertext: ct_v2,
        key_ver: 2,
        updated_ms: 200,
      },
    )
    .await?;
    wake.notify_one();
    sleep(Duration::from_millis(25)).await;

    let res2 = runtime.call_fetch(7, "ops", fetch_req()).await?;
    assert_eq!(res2.body, b"tok-v2-rotated");

    // Deleting the secret immediately invalidates it in new invocations.
    delete_secret(&kv, 7, "ops", "CF_TOKEN").await?;
    wake.notify_one();
    sleep(Duration::from_millis(25)).await;

    let res3 = runtime.call_fetch(7, "ops", fetch_req()).await?;
    assert_eq!(res3.body, b"<missing>");
    assert!(metrics.evict_cnt.get() >= 2);

    stop.trigger();
    let _ = handle.await;
    Ok::<(), Box<dyn StdError>>(())
  }))
}
