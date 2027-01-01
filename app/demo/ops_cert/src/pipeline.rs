//! End-to-end demo orchestrator wiring `obj/api`, `worker/deploy`, SPI engine, `cron/sched`, and `worker/trigger`.

use std::{cell::RefCell, rc::Rc, slice::from_ref};

use anydb_cron_sched::{KvCronStore, ShardCronSched, TickStats};
use anydb_spi_cron::{CronAction, CronErr, CronJobMeta, CronResult, CronTarget};
use anydb_spi_obj::{ObjErr, ObjKey, ObjStore};
use anydb_spi_type::{NodeId, TenantId};
use anydb_spi_worker::{
  BucketBindingSpec, DbBindingSpec, EnvVarPair, FnPath, ScheduledEvent, TriggerEvent,
  TriggerOutcome, WorkerBundle, WorkerChunk, WorkerEngine, WorkerQuota,
};
use anydb_worker_deploy::{
  BucketBundleBinding, BundleBinding, BundleChunk, BundleManifest, ChunkEncoding, ChunkKind,
  WorkerDeployer,
};
use anydb_worker_host::{KvErrorSink, ObjHostAdapter};
use anydb_worker_trigger::{DispatchStats, KvTriggerOutbox, TriggerDispatcher, WorkerInvoker};
use hio::Runtime;
use ihash::{HashMap, HashMapExt};

use crate::{
  OpsCertErr, OpsCertResult,
  engine::{DemoHost, PinnedEngine, SharedDemoEngine},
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
    (
      Box::from("ALIYUN_API_URL"),
      Box::from("https://aliyun.mock"),
    ),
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

fn load_bundle_from_obj<O: ObjStore>(
  io: &Runtime,
  deployer: &WorkerDeployer<O, KvCronStore<MemKvStore>>,
  tenant_id: u64,
  name: &str,
) -> OpsCertResult<WorkerBundle> {
  let manifest = io
    .block_on(Box::pin(deployer.load_current(tenant_id, name)))
    .map_err(|e| OpsCertErr::Deploy(e.to_string().into()))?
    .ok_or_else(|| OpsCertErr::Deploy(format!("bundle `{name}` missing").into()))?;
  let mut chunk_li = Vec::with_capacity(manifest.chunk_li.len());
  for chunk in &manifest.chunk_li {
    let data = io
      .block_on(Box::pin(deployer.load_chunk(
        tenant_id,
        name,
        &manifest.etag,
        &chunk.path,
      )))
      .map_err(|e| OpsCertErr::Deploy(e.to_string().into()))?;
    chunk_li.push(WorkerChunk {
      path: Box::from(chunk.path.as_str()),
      kind: chunk.kind.into(),
      data,
    });
  }
  let tid =
    TenantId::new(tenant_id).ok_or_else(|| OpsCertErr::Deploy(Box::from("zero tenant_id")))?;
  let etag_s = manifest.etag_str();
  let path = FnPath::parse_single(tid, name, Some(&etag_s))
    .map_err(|e| OpsCertErr::Deploy(e.to_string().into()))?;
  Ok(WorkerBundle {
    path,
    compat_date: Box::from("2026-01-01"),
    compat_flag_li: Vec::new(),
    entry: Box::from(manifest.entry.as_str()),
    chunk_li,
    db_binding_li: manifest
      .binding_li
      .iter()
      .map(|b| DbBindingSpec {
        binding: Box::from(b.binding.as_str()),
        tenant_id: tid,
        db_name: Box::from(b.db_name.as_str()),
        read_only: b.read_only,
      })
      .collect(),
    bucket_binding_li: manifest
      .bucket_li
      .iter()
      .map(|bk| BucketBindingSpec {
        binding: Box::from(bk.binding.as_str()),
        tenant_id: tid,
        prefix: Box::from(bk.prefix.as_str()),
        read_only: bk.read_only,
        jurisdiction: Default::default(),
        location_hint: Default::default(),
        default_consistency: Default::default(),
      })
      .collect(),
    email_binding_li: Vec::new(),
    valkey_binding_li: Vec::new(),
    env_var_li: default_env_vars(),
    quota: WorkerQuota::default(),
  })
}

struct EngineCronTarget<O: ObjStore + Clone + 'static> {
  engine: SharedDemoEngine<O>,
  host: Rc<DemoHost<O>>,
  bundle_map: Rc<HashMap<Box<str>, WorkerBundle>>,
}

impl<O: ObjStore + Clone + 'static> CronTarget for EngineCronTarget<O> {
  async fn execute(&self, job: &CronJobMeta, fire_sec: i64) -> CronResult<()> {
    let CronAction::WorkerFn { target, payload } = &job.action else {
      return Err(CronErr::Store(Box::from("expected WorkerFn cron action")));
    };
    let (module_part, _) = match target.rsplit_once('@') {
      Some((m, v)) if !v.is_empty() => (m, Some(v)),
      _ => (target.as_ref(), None),
    };
    let module_name = module_part
      .strip_suffix("/__scheduled")
      .unwrap_or(module_part);
    let bundle = self
      .bundle_map
      .get(module_name)
      .ok_or_else(|| CronErr::Store(format!("unknown bundle `{target}`").into()))?;
    let event = ScheduledEvent {
      cron: job.expr.clone(),
      scheduled_time_ms: (fire_sec.max(0) as u64) * 1000,
      payload: payload.clone(),
    };
    let mut engine = self
      .engine
      .borrow_mut()
      .take()
      .ok_or_else(|| CronErr::Store(Box::from("demo engine unavailable")))?;
    let res = engine
      .call_scheduled(bundle, &event, self.host.as_ref())
      .await;
    *self.engine.borrow_mut() = Some(engine);
    res.map_err(|e| CronErr::Store(e.to_string().into()))
  }
}

struct EngineTriggerInvoker<O: ObjStore + Clone + 'static> {
  engine: SharedDemoEngine<O>,
  host: Rc<DemoHost<O>>,
  bundle_map: Rc<HashMap<Box<str>, WorkerBundle>>,
}

impl<O: ObjStore + Clone + 'static> EngineTriggerInvoker<O> {
  async fn run_batch(&self, path: &FnPath, event_li: &[TriggerEvent]) -> Vec<TriggerOutcome> {
    let Some(bundle) = self.bundle_map.get(path.module.as_ref()) else {
      return event_li
        .iter()
        .map(|_| TriggerOutcome::Reject {
          code: Box::from("MISSING_BUNDLE"),
          msg: format!("bundle `{}` not deployed", path.module).into(),
        })
        .collect();
    };
    let Some(mut engine) = self.engine.borrow_mut().take() else {
      return vec![
        TriggerOutcome::Retry {
          code: Box::from("WORKER_ERR"),
          msg: Box::from("demo engine unavailable"),
        };
        event_li.len()
      ];
    };
    let res = engine
      .call_trigger_batch(bundle, event_li, self.host.as_ref())
      .await;
    *self.engine.borrow_mut() = Some(engine);
    match res {
      Ok(outcome_li) => outcome_li,
      Err(err) => vec![
        TriggerOutcome::Retry {
          code: Box::from("WORKER_ERR"),
          msg: err.to_string().into(),
        };
        event_li.len()
      ],
    }
  }
}

impl<O: ObjStore + Clone + 'static> WorkerInvoker for EngineTriggerInvoker<O> {
  async fn invoke_trigger(&self, path: &FnPath, event: &TriggerEvent) -> TriggerOutcome {
    let mut outcome_li = self.run_batch(path, from_ref(event)).await;
    outcome_li.remove(0)
  }

  async fn invoke_trigger_batch(
    &self,
    path: &FnPath,
    event_li: &[TriggerEvent],
  ) -> Vec<TriggerOutcome> {
    self.run_batch(path, event_li).await
  }
}

/// Complete offline runnable certificate lifecycle demo cluster-in-a-box.
pub struct OpsCertDemo<O: ObjStore + Clone + 'static> {
  io: Runtime,
  db: OpsDbState,
  bridge: Rc<MockExtBridge<O>>,
  obj_store: O,
  cron_sched: ShardCronSched<KvCronStore<MemKvStore>, EngineCronTarget<O>, KvErrorSink<MemKvStore>>,
  dispatcher: TriggerDispatcher<
    KvTriggerOutbox<MemKvStore>,
    EngineTriggerInvoker<O>,
    KvErrorSink<MemKvStore>,
  >,
}

impl<O: ObjStore + Clone + 'static> OpsCertDemo<O> {
  /// Builds the demo, deploys all 3 JS workers into `obj_store`, and schedules `ops/cert/scan`.
  pub fn new(start_sec: i64, obj_store: O) -> OpsCertResult<Self> {
    let io = Runtime::new().map_err(|e| OpsCertErr::Io(e.to_string().into()))?;
    let bridge_io = Runtime::new().map_err(|e| OpsCertErr::Io(e.to_string().into()))?;
    let kv = MemKvStore::new(DEMO_EPOCH);
    let cron_store = KvCronStore::new(kv.clone());
    let outbox = KvTriggerOutbox::new(kv.clone());
    let err_sink = KvErrorSink::new(kv.clone());
    let deployer = WorkerDeployer::new(obj_store.clone(), cron_store.clone());

    let deploy_one = |name: &str, src: &str, cron_li: Vec<String>| -> OpsCertResult<()> {
      let bytes = src.as_bytes().to_vec();
      let size = u64::try_from(bytes.len())
        .map_err(|_| OpsCertErr::Deploy(Box::from("chunk size overflows u64")))?;
      let manifest = BundleManifest {
        tenant_id: DEMO_TENANT_ID,
        name: name.to_owned(),
        entry: String::from("index.js"),
        chunk_li: vec![BundleChunk {
          path: String::from("index.js"),
          kind: ChunkKind::Esm,
          size,
          crc32: 0,
          encoding: ChunkEncoding::Identity,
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
        compat_date: String::from("2026-01-01"),
        compat_flag_li: Vec::new(),
        etag: [0; 32],
        env_var_li: Vec::new(),
        email_li: Vec::new(),
        secret_key_li: Vec::new(),
        valkey_binding_li: Vec::new(),
      };
      io.block_on(Box::pin(deployer.deploy(
        manifest,
        &[(String::from("index.js"), bytes)],
        start_sec,
      )))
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

    let mut bundle_map: HashMap<Box<str>, WorkerBundle> = HashMap::new();
    for name in [SCAN_BUNDLE, DISPATCH_BUNDLE, ALERT_BUNDLE] {
      let bundle = load_bundle_from_obj(&io, &deployer, DEMO_TENANT_ID, name)?;
      bundle_map.insert(Box::from(name), bundle);
    }
    let bundle_map = Rc::new(bundle_map);
    let db = OpsDbState::new(DEMO_TENANT_ID, kv, outbox.clone());
    db.set_now_ms((start_sec.max(0) as u64) * 1000);
    let scoped_obj = ObjHostAdapter::scoped(
      obj_store.clone(),
      &format!("tenant/{DEMO_TENANT_ID}"),
      false,
    )
    .map_err(|e| OpsCertErr::Obj(e.to_string().into()))?;
    let bridge = Rc::new(MockExtBridge::new(bridge_io, db.clone(), scoped_obj));
    let host = Rc::new(DemoHost::new(Rc::clone(&bridge)));
    let mut engine =
      PinnedEngine::new(host.as_ref()).map_err(|e| OpsCertErr::Worker(e.to_string().into()))?;
    for bundle in bundle_map.values() {
      engine
        .preload(bundle)
        .map_err(|e| OpsCertErr::Worker(e.to_string().into()))?;
    }
    let engine = Rc::new(RefCell::new(Some(engine)));

    let cron_target = EngineCronTarget {
      engine: Rc::clone(&engine),
      host: Rc::clone(&host),
      bundle_map: Rc::clone(&bundle_map),
    };
    let owner_node = NodeId::new(1);
    let cron_sched = ShardCronSched::new(
      DEMO_EPOCH,
      owner_node,
      cron_store,
      cron_target,
      err_sink.clone(),
    );

    let invoker = EngineTriggerInvoker {
      engine,
      host,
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
      .block_on(Box::pin(self.cron_sched.tick(now_sec, 16)))
      .map_err(|e| OpsCertErr::Cron(e.to_string().into()))
  }

  /// Dispatches ready trigger outbox items at `now_ms`.
  pub fn dispatch_triggers(&self, now_ms: u64) -> OpsCertResult<DispatchStats> {
    self.db.set_now_ms(now_ms);
    self
      .io
      .block_on(Box::pin(self.dispatcher.dispatch_once(now_ms, 32)))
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

  /// Reads stored object bytes from the underlying object store (e.g. `tenant/1/cert/example.com.pem`).
  pub fn read_obj(&self, key: &str) -> OpsCertResult<Option<Vec<u8>>> {
    let parsed = ObjKey::parse(key).map_err(|e| OpsCertErr::Obj(e.to_string().into()))?;
    match self
      .io
      .block_on(Box::pin(ObjStore::get(&self.obj_store, &parsed)))
    {
      Ok(obj) => Ok(Some(obj.data)),
      Err(ObjErr::NotFound) => Ok(None),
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
