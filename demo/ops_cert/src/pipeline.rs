//! End-to-end demo orchestrator wiring `obj/api`, `worker/deploy`, `worker/v8`, `cron/sched`, and `worker/trigger`.

use std::{cell::RefCell, rc::Rc};

use anydb_cron_sched::{KvCronStore, ShardCronSched, TickStats};
use anydb_cron_spi::{CronAction, CronErr, CronJobMeta, CronResult, CronTarget};
use anydb_obj_api::MemObjStore;
use anydb_worker_deploy::{
  BUNDLE_SCHEMA_VER, BucketBundleBinding, BundleBinding, BundleChunk, BundleManifest,
  WorkerDeployer,
};
use anydb_worker_host::{KvErrorSink, ObjHostAdapter};
use anydb_worker_spi::{
  BucketBindingSpec, DbBindingSpec, FnPath, TriggerEvent, TriggerOutcome,
};
use anydb_worker_trigger::{DispatchStats, KvTriggerOutbox, TriggerDispatcher, WorkerInvoker};
use anydb_worker_v8::{BundleSpec, EnvVarPair, V8Cfg, V8HostBridge, V8Runtime};
use hio::Runtime;
use ihash::{HashMap, HashMapExt};

use crate::{
  OpsCertErr, OpsCertResult,
  mem_kv::MemKvStore,
  mock_ext::{MockExtBridge, MockExtLog, MockFaultCfg},
  state::{CertJobRow, CertRow, ErrLogRow, OpsDbState, PushJobRow, TargetKind},
  worker_src::{WORKER_ALERT_NOTIFY_JS, WORKER_CERT_DISPATCH_JS, WORKER_CERT_SCAN_JS},
};

const DEMO_TENANT_ID: u64 = 1;
const DEMO_EPOCH: u64 = 1;
const SCAN_BUNDLE: &str = "ops/cert/scan";
const DISPATCH_BUNDLE: &str = "ops/cert/dispatch";
const ALERT_BUNDLE: &str = "ops/alert/notify";

fn default_env_vars() -> Vec<EnvVarPair> {
  vec![
    (Box::from("ACME_URL"), Box::from("https://acme.mock")),
    (Box::from("ALIYUN_API_URL"), Box::from("https://aliyun.mock")),
    (Box::from("ALIYUN_ACCESS_KEY_ID"), Box::from("mock-ak-id")),
    (
      Box::from("ALIYUN_ACCESS_KEY_SECRET"),
      Box::from("mock-ak-secret"),
    ),
    (
      Box::from("ALERT_WEBHOOK_URL"),
      Box::from("https://alert.mock/webhook/alert"),
    ),
    (Box::from("PUSH_MAX_RETRY"), Box::from("3")),
  ]
}

fn load_bundle_from_obj(
  io: &Runtime,
  deployer: &WorkerDeployer<MemObjStore, KvCronStore<MemKvStore>>,
  tenant_id: u64,
  name: &str,
) -> OpsCertResult<BundleSpec> {
  let manifest = io
    .block_on(deployer.load_current(tenant_id, name))
    .map_err(|e| OpsCertErr::Deploy(e.to_string().into()))?
    .ok_or_else(|| OpsCertErr::Deploy(format!("bundle `{name}` missing").into()))?;
  let mut chunk_map = HashMap::new();
  for chunk in &manifest.chunk_li {
    let bytes = io
      .block_on(deployer.load_chunk(tenant_id, name, &manifest.etag, &chunk.path))
      .map_err(|e| OpsCertErr::Deploy(e.to_string().into()))?;
    chunk_map.insert(Box::from(chunk.path.as_str()), bytes);
  }
  Ok(BundleSpec {
    entry: Box::from(manifest.entry.as_str()),
    chunk_map,
    db_binding_li: manifest
      .binding_li
      .iter()
      .map(|b| DbBindingSpec {
        binding: Box::from(b.binding.as_str()),
        tenant_id,
        db_name: Box::from(b.db_name.as_str()),
        read_only: b.read_only,
      })
      .collect(),
    bucket_binding_li: manifest
      .bucket_li
      .iter()
      .map(|bk| BucketBindingSpec {
        binding: Box::from(bk.binding.as_str()),
        tenant_id,
        prefix: Box::from(bk.prefix.as_str()),
        read_only: bk.read_only,
      })
      .collect(),
    env_var_li: default_env_vars(),
  })
}

struct V8CronTarget {
  v8: Rc<RefCell<V8Runtime>>,
  bridge: Rc<MockExtBridge>,
  bundle_map: Rc<HashMap<Box<str>, BundleSpec>>,
}

impl CronTarget for V8CronTarget {
  async fn execute(&self, job: &CronJobMeta, fire_sec: i64) -> CronResult<()> {
    let CronAction::WorkerFn { path, .. } = &job.action else {
      return Err(CronErr::Store(Box::from("expected WorkerFn cron action")));
    };
    let bundle = self
      .bundle_map
      .get(path.module.as_ref())
      .ok_or_else(|| CronErr::Store(format!("unknown bundle `{}`", path.module).into()))?;
    let host: Rc<dyn V8HostBridge> = self.bridge.clone();
    self
      .v8
      .borrow_mut()
      .invoke_scheduled(path, &job.expr, (fire_sec.max(0) as u64) * 1000, bundle, host)
      .map_err(|e| CronErr::Store(e.to_string().into()))
  }
}

struct V8TriggerInvoker {
  v8: Rc<RefCell<V8Runtime>>,
  bridge: Rc<MockExtBridge>,
  bundle_map: Rc<HashMap<Box<str>, BundleSpec>>,
}

impl WorkerInvoker for V8TriggerInvoker {
  async fn invoke_trigger(&self, path: &FnPath, event: &TriggerEvent) -> TriggerOutcome {
    let Some(bundle) = self.bundle_map.get(path.module.as_ref()) else {
      return TriggerOutcome::Reject {
        code: Box::from("MISSING_BUNDLE"),
        msg: format!("bundle `{}` not deployed", path.module).into(),
      };
    };
    let host: Rc<dyn V8HostBridge> = self.bridge.clone();
    match self
      .v8
      .borrow_mut()
      .invoke_trigger(path, event, bundle, host)
    {
      Ok(outcome) => outcome,
      Err(err) => TriggerOutcome::Retry {
        code: Box::from("V8_EXEC_ERR"),
        msg: err.to_string().into(),
      },
    }
  }
}

/// Complete offline runnable certificate lifecycle demo cluster-in-a-box.
pub struct OpsCertDemo {
  io: Runtime,
  db: OpsDbState,
  bridge: Rc<MockExtBridge>,
  obj_store: MemObjStore,
  cron_sched: ShardCronSched<KvCronStore<MemKvStore>, V8CronTarget, KvErrorSink<MemKvStore>>,
  dispatcher: TriggerDispatcher<KvTriggerOutbox<MemKvStore>, V8TriggerInvoker, KvErrorSink<MemKvStore>>,
}

impl OpsCertDemo {
  /// Builds the demo, deploys all 3 JS workers into `MemObjStore`, and schedules `ops/cert/scan`.
  pub fn new(start_sec: i64) -> OpsCertResult<Self> {
    let io = Runtime::new().map_err(|e| OpsCertErr::Io(e.to_string().into()))?;
    let bridge_io = Runtime::new().map_err(|e| OpsCertErr::Io(e.to_string().into()))?;
    let kv = MemKvStore::new(DEMO_EPOCH);
    let obj_store = MemObjStore::new();
    let cron_store = KvCronStore::new(kv.clone());
    let outbox = KvTriggerOutbox::new(kv.clone());
    let err_sink = KvErrorSink::new(kv.clone());
    let deployer = WorkerDeployer::new(obj_store.clone(), cron_store.clone());

    let deploy_one = |name: &str, src: &str, cron_li: Vec<String>| -> OpsCertResult<()> {
      let bytes = src.as_bytes().to_vec();
      let manifest = BundleManifest {
        schema_ver: BUNDLE_SCHEMA_VER,
        tenant_id: DEMO_TENANT_ID,
        name: name.to_owned(),
        entry: String::from("index.js"),
        chunk_li: vec![BundleChunk {
          path: String::from("index.js"),
          size: bytes.len(),
          crc32: String::new(),
        }],
        binding_li: vec![BundleBinding {
          binding: String::from("OPS"),
          db_name: String::from("ops"),
          read_only: false,
        }],
        bucket_li: vec![BucketBundleBinding {
          binding: String::from("CERTS"),
          prefix: format!("tenant/{DEMO_TENANT_ID}"),
          read_only: false,
        }],
        cron_li,
        etag: String::new(),
      };
      io.block_on(deployer.deploy(manifest, &[(String::from("index.js"), bytes)], start_sec))
        .map(|_| ())
        .map_err(|e| OpsCertErr::Deploy(e.to_string().into()))
    };

    deploy_one(
      SCAN_BUNDLE,
      WORKER_CERT_SCAN_JS,
      vec![String::from("* * * * *")],
    )?;
    deploy_one(DISPATCH_BUNDLE, WORKER_CERT_DISPATCH_JS, Vec::new())?;
    deploy_one(ALERT_BUNDLE, WORKER_ALERT_NOTIFY_JS, Vec::new())?;

    let mut bundle_map = HashMap::new();
    for name in [SCAN_BUNDLE, DISPATCH_BUNDLE, ALERT_BUNDLE] {
      let spec = load_bundle_from_obj(&io, &deployer, DEMO_TENANT_ID, name)?;
      bundle_map.insert(Box::from(name), spec);
    }
    let bundle_map = Rc::new(bundle_map);

    let db = OpsDbState::new(DEMO_TENANT_ID, kv, outbox.clone());
    db.set_now_ms((start_sec.max(0) as u64) * 1000);
    let scoped_obj = ObjHostAdapter::scoped(obj_store.clone(), &format!("tenant/{DEMO_TENANT_ID}"), false)
      .map_err(|e| OpsCertErr::Obj(e.to_string().into()))?;
    let bridge = Rc::new(MockExtBridge::new(bridge_io, db.clone(), scoped_obj));
    let v8 = Rc::new(RefCell::new(V8Runtime::system(V8Cfg::default())));

    let cron_target = V8CronTarget {
      v8: Rc::clone(&v8),
      bridge: Rc::clone(&bridge),
      bundle_map: Rc::clone(&bundle_map),
    };
    let cron_sched = ShardCronSched::new(DEMO_EPOCH, cron_store, cron_target, err_sink.clone());

    let invoker = V8TriggerInvoker {
      v8,
      bridge: Rc::clone(&bridge),
      bundle_map,
    };
    let dispatcher = TriggerDispatcher::new(outbox, invoker, err_sink);

    Ok(Self {
      io,
      db,
      bridge,
      obj_store,
      cron_sched,
      dispatcher,
    })
  }

  /// Registers a domain in `cert.domain`.
  pub fn add_domain(&self, domain: &str, dns_provider: &str, dns_cred_ref: &str) -> i64 {
    self.db.add_domain(domain, dns_provider, dns_cred_ref)
  }

  /// Registers an active push target in `cert.target`.
  pub fn add_target(
    &self,
    domain_id: i64,
    kind: TargetKind,
    endpoint: &str,
    cred_ref: &str,
  ) -> OpsCertResult<i64> {
    self
      .db
      .add_target(domain_id, kind, endpoint, cred_ref)
      .map_err(|e| OpsCertErr::Db(e.to_string().into()))
  }

  /// Advances the shard-local cron scheduler at `now_sec`.
  pub fn cron_tick(&self, now_sec: i64) -> OpsCertResult<TickStats> {
    self.db.set_now_ms((now_sec.max(0) as u64) * 1000);
    self
      .io
      .block_on(self.cron_sched.tick(now_sec, 16))
      .map_err(|e| OpsCertErr::Cron(e.to_string().into()))
  }

  /// Dispatches ready trigger outbox items at `now_ms`.
  pub fn dispatch_triggers(&self, now_ms: u64) -> OpsCertResult<DispatchStats> {
    self.db.set_now_ms(now_ms);
    self
      .io
      .block_on(self.dispatcher.dispatch_once(now_ms, 32))
      .map_err(|e| OpsCertErr::Trigger(e.to_string().into()))
  }

  /// Exposes fault-injection controls on the offline external mock bridge.
  pub fn fault(&self) -> &MockFaultCfg {
    self.bridge.fault()
  }

  /// Returns a snapshot of recorded outbound ACME/Aliyun/TCP/webhook calls.
  pub fn ext_log(&self) -> MockExtLog {
    self.bridge.log_snapshot()
  }

  /// Reads stored object bytes from the underlying `MemObjStore` (e.g. `tenant/1/cert/example.com.pem`).
  pub fn read_obj(&self, key: &str) -> OpsCertResult<Option<Vec<u8>>> {
    let parsed = anydb_obj_api::ObjKey::parse(key).map_err(|e| OpsCertErr::Obj(e.to_string().into()))?;
    match self.io.block_on(anydb_obj_api::ObjStore::get(&self.obj_store, &parsed)) {
      Ok(bytes) => Ok(Some(bytes)),
      Err(anydb_obj_api::ObjErr::NotFound) => Ok(None),
      Err(e) => Err(OpsCertErr::Obj(e.to_string().into())),
    }
  }

  /// Returns rows currently in `cert.cert`.
  pub fn cert_li(&self) -> Vec<CertRow> {
    self.db.cert_li()
  }

  /// Returns rows currently in `cert.job`.
  pub fn job_li(&self) -> Vec<CertJobRow> {
    self.db.job_li()
  }

  /// Returns rows currently in `cert.push_job`.
  pub fn push_job_li(&self) -> Vec<PushJobRow> {
    self.db.push_job_li()
  }

  /// Returns rows currently in `ops.err_log`.
  pub fn err_log_li(&self) -> Vec<ErrLogRow> {
    self.db.err_log_li()
  }
}
