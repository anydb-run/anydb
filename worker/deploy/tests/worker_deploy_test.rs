use std::{
  cell::{Cell, RefCell},
  mem::size_of,
  rc::Rc,
};

use anydb_cron_sched::{KvCronClaim, KvCronStore};
use anydb_mock_kv::spi::MemKvStore;
use anydb_mock_obj::MemObjStore;
use anydb_spi_cron::{
  CronAction, CronClaimReq, CronErr, CronJobMeta, CronResult, CronRunRecord, CronRunStatus,
  CronStore,
};
use anydb_spi_obj::{
  DeleteCond, ListPage, ListPageReq, ObjData, ObjErr, ObjKey, ObjMeta, ObjResult, ObjStore,
  PutCond, RangeSpec,
};
use anydb_spi_type::{Epoch, JobId, TenantId};
use anydb_spi_worker::{BundleLoader, FnPath, WorkerChunkKind, WorkerErr};
use anydb_worker_deploy::{
  BucketBundleBinding, BundleBinding, BundleChunk, BundleEnvVar, BundleManifest, ChunkEncoding,
  ChunkKind, DEFAULT_COMPAT_DATE, DeployErr, DeployJob, DeployResult, MANIFEST_MAGIC_VER,
  WorkerDeployer, chunk_crc32, decode_etag,
};
use icode::Encode;

const _: () = assert!(size_of::<DeployErr>() <= 96);

fn sample_manifest(name: &str, entry_js: &[u8], chunk_js: &[u8]) -> BundleManifest {
  BundleManifest {
    tenant_id: 7,
    name: String::from(name),
    entry: String::from("index.js"),
    chunk_li: vec![
      BundleChunk {
        path: String::from("index.js"),
        kind: ChunkKind::Esm,
        size: entry_js.len() as u64,
        crc32: chunk_crc32(entry_js),
        encoding: ChunkEncoding::Identity,
      },
      BundleChunk {
        path: String::from("chunks/cert.js"),
        kind: ChunkKind::Esm,
        size: chunk_js.len() as u64,
        crc32: chunk_crc32(chunk_js),
        encoding: ChunkEncoding::Identity,
      },
    ],
    binding_li: vec![BundleBinding {
      binding: String::from("OPS"),
      db_name: String::from("ops"),
      read_only: false,
    }],
    bucket_li: vec![BucketBundleBinding {
      binding: String::from("CERTS"),
      prefix: String::from("certs/prod"),
      read_only: false,
    }],
    cron_li: vec![String::from("* * * * *")],
    compat_date: String::from(DEFAULT_COMPAT_DATE),
    compat_flag_li: vec![String::from("nodejs_compat")],
    etag: [0_u8; 32],
    env_var_li: Vec::new(),
    email_li: Vec::new(),
    secret_key_li: Vec::new(),
  }
}

fn deploy_payloads(entry_js: &[u8], chunk_js: &[u8]) -> [(String, Vec<u8>); 2] {
  [
    (String::from("index.js"), entry_js.to_vec()),
    (String::from("chunks/cert.js"), chunk_js.to_vec()),
  ]
}

#[hio::test]
async fn multi_chunk_deploy_etag_pointer_and_cron_reconcile() {
  let obj = MemObjStore::new();
  let cron = KvCronStore::new(MemKvStore::new());
  let deployer = WorkerDeployer::new(obj.clone(), cron.clone());

  let entry_js = b"import { run } from './chunks/cert.js'; export default { fetch: run };".to_vec();
  let chunk_js = b"export const run = () => new Response('ok');".to_vec();
  let manifest = sample_manifest("ops", &entry_js, &chunk_js);
  let payload_li = deploy_payloads(&entry_js, &chunk_js);

  let deployed = deployer
    .deploy(manifest.clone(), &payload_li, 1_700_000_000)
    .await
    .unwrap();
  assert_ne!(deployed.etag, [0_u8; 32]);
  let deployed_etag_s = deployed.etag_str();
  let current = deployer.load_current(7, "ops").await.unwrap().unwrap();
  assert_eq!(current.etag, deployed.etag);
  assert_eq!(
    deployer
      .load_chunk(7, "ops", &current.etag, "chunks/cert.js")
      .await
      .unwrap(),
    chunk_js
  );
  assert_eq!(
    cron
      .list_job(TenantId::new(7).unwrap())
      .await
      .unwrap()
      .len(),
    1
  );

  // Explicit BundleLoader carries immutable version, compat metadata, and chunk kind.
  let bundle_path =
    FnPath::parse_single(TenantId::new(7).unwrap(), "ops", Some(&deployed_etag_s)).unwrap();
  let bundle = deployer.load_bundle(&bundle_path).await.unwrap();
  assert_eq!(
    bundle.path.version.as_deref(),
    Some(deployed_etag_s.as_str())
  );
  assert_eq!(bundle.compat_date.as_ref(), DEFAULT_COMPAT_DATE);
  assert_eq!(bundle.compat_flag_li.len(), 1);
  assert_eq!(bundle.chunk_li[0].kind, WorkerChunkKind::Esm);
  assert!(matches!(
    deployer
      .load_bundle(&FnPath::parse_single(TenantId::new(7).unwrap(), "ops", None).unwrap())
      .await,
    Err(WorkerErr::InvalidPath(_))
  ));
  assert!(matches!(
    deployer
      .load_bundle(&FnPath::parse_single(TenantId::new(7).unwrap(), "ops", Some("latest")).unwrap())
      .await,
    Err(WorkerErr::InvalidPath(_))
  ));
  assert!(matches!(
    deployer
      .load_bundle(
        &FnPath::parse_single(TenantId::new(7).unwrap(), "ops", Some("deadbeef")).unwrap()
      )
      .await,
    Err(WorkerErr::InvalidPath(_))
  ));

  // Reject manifest missing entry chunk and path traversal.
  let mut bad = manifest.clone();
  bad.entry = String::from("../evil.js");
  assert!(matches!(bad.validate(), Err(DeployErr::InvalidManifest(_))));
  let mut ctl = manifest.clone();
  ctl.entry = String::from("in\r\ndevalid.js");
  assert!(matches!(ctl.validate(), Err(DeployErr::InvalidManifest(_))));

  // Reject bucket binding colliding with DB binding or containing traversal.
  let mut dup_bucket = manifest.clone();
  dup_bucket.bucket_li[0].binding = String::from("OPS");
  assert!(matches!(
    dup_bucket.validate(),
    Err(DeployErr::InvalidManifest(_))
  ));
  let mut bad_bucket = manifest.clone();
  bad_bucket.bucket_li[0].prefix = String::from("certs/../leak");
  assert!(matches!(
    bad_bucket.validate(),
    Err(DeployErr::InvalidManifest(_))
  ));

  // Reject missing payload, mismatched digest, and traversal in load_chunk.
  assert!(matches!(
    deployer
      .deploy(manifest.clone(), &payload_li[..1], 1_700_000_001)
      .await,
    Err(DeployErr::ChunkMismatch(_))
  ));
  let mut bad_crc = manifest.clone();
  bad_crc.chunk_li[0].crc32 = bad_crc.chunk_li[0].crc32.wrapping_add(1).max(1);
  assert!(matches!(
    deployer.deploy(bad_crc, &payload_li, 1_700_000_002).await,
    Err(DeployErr::ChunkMismatch(_))
  ));
  assert!(matches!(
    deployer
      .load_chunk(7, "ops", &deployed.etag, "../evil.js")
      .await,
    Err(DeployErr::ChunkMismatch(ref msg)) if msg.contains("../evil.js")
  ));

  // Re-deploying with two crons reconciles cleanly (replaces old job).
  let mut v2 = manifest;
  v2.cron_li = vec![String::from("*/5 * * * *"), String::from("0 * * * *")];
  let deployed_v2 = deployer
    .deploy(v2, &payload_li, 1_700_000_060)
    .await
    .unwrap();
  assert_ne!(deployed_v2.etag, deployed.etag);
  assert_eq!(
    cron
      .list_job(TenantId::new(7).unwrap())
      .await
      .unwrap()
      .len(),
    2
  );
}

#[hio::test]
async fn text_compression_respects_ten_percent_threshold_and_never_sniffs_binary() {
  let obj = MemObjStore::new();
  let cron = KvCronStore::new(MemKvStore::new());
  let deployer = WorkerDeployer::new(obj.clone(), cron);

  let compressible = vec![b'a'; 4096];
  let tiny = b"hi".to_vec();
  let wasm_like = vec![0_u8; 4096];
  let manifest = BundleManifest {
    tenant_id: 7,
    name: String::from("coder"),
    entry: String::from("index.js"),
    chunk_li: vec![
      BundleChunk {
        path: String::from("index.js"),
        kind: ChunkKind::Json,
        size: compressible.len() as u64,
        crc32: chunk_crc32(&compressible),
        encoding: ChunkEncoding::Identity,
      },
      BundleChunk {
        path: String::from("tiny.txt"),
        kind: ChunkKind::Text,
        size: tiny.len() as u64,
        crc32: chunk_crc32(&tiny),
        encoding: ChunkEncoding::Identity,
      },
      BundleChunk {
        path: String::from("mod.wasm"),
        kind: ChunkKind::Wasm,
        size: wasm_like.len() as u64,
        crc32: chunk_crc32(&wasm_like),
        encoding: ChunkEncoding::Identity,
      },
    ],
    binding_li: Vec::new(),
    bucket_li: Vec::new(),
    cron_li: Vec::new(),
    compat_date: String::from(DEFAULT_COMPAT_DATE),
    compat_flag_li: Vec::new(),
    etag: [0_u8; 32],
    env_var_li: Vec::new(),
    email_li: Vec::new(),
    secret_key_li: Vec::new(),
  };
  let payload_li = vec![
    (String::from("index.js"), compressible.clone()),
    (String::from("tiny.txt"), tiny.clone()),
    (String::from("mod.wasm"), wasm_like.clone()),
  ];
  let deployed = deployer
    .deploy(manifest, &payload_li, 1_700_000_000)
    .await
    .unwrap();
  assert_eq!(deployed.chunk_li[0].encoding, ChunkEncoding::Lz4);
  assert_eq!(deployed.chunk_li[1].encoding, ChunkEncoding::Identity);
  assert_eq!(deployed.chunk_li[2].encoding, ChunkEncoding::Identity);
  assert_eq!(
    deployer
      .load_chunk(7, "coder", &deployed.etag, "index.js")
      .await
      .unwrap(),
    compressible
  );
  assert_eq!(
    deployer
      .load_chunk(7, "coder", &deployed.etag, "tiny.txt")
      .await
      .unwrap(),
    tiny
  );
  let stored_key = format!("worker/7/coder/@{}/mod.wasm", deployed.etag_str());
  let stored = obj.get(&ObjKey::parse(&stored_key).unwrap()).await.unwrap();
  assert_eq!(stored.data, wasm_like);
}

#[derive(Clone)]
struct FailCronStore {
  inner: KvCronStore<MemKvStore>,
  fail_upsert: Rc<Cell<bool>>,
}

impl CronStore for FailCronStore {
  type Claim = KvCronClaim;

  async fn upsert_job(&self, job: CronJobMeta) -> CronResult<()> {
    if self.fail_upsert.get() {
      return Err(CronErr::Store(Box::from("injected cron failure")));
    }
    self.inner.upsert_job(job).await
  }

  async fn remove_job(&self, tenant_id: TenantId, job_id: JobId) -> CronResult<bool> {
    self.inner.remove_job(tenant_id, job_id).await
  }
  async fn get_job(&self, tenant_id: TenantId, job_id: JobId) -> CronResult<Option<CronJobMeta>> {
    self.inner.get_job(tenant_id, job_id).await
  }
  async fn list_job(&self, tenant_id: TenantId) -> CronResult<Vec<CronJobMeta>> {
    self.inner.list_job(tenant_id).await
  }
  async fn poll_due(&self, now_sec: i64, limit: usize) -> CronResult<Vec<CronJobMeta>> {
    self.inner.poll_due(now_sec, limit).await
  }
  async fn poll_expired_run(&self, now_ms: u64, limit: usize) -> CronResult<Vec<CronRunRecord>> {
    self.inner.poll_expired_run(now_ms, limit).await
  }
  async fn claim_due(&self, req: CronClaimReq) -> CronResult<Option<KvCronClaim>> {
    self.inner.claim_due(req).await
  }
  async fn complete_run(
    &self,
    claim: &KvCronClaim,
    finished_sec: i64,
    status: CronRunStatus,
    err_msg: Option<Box<str>>,
  ) -> CronResult<()> {
    self
      .inner
      .complete_run(claim, finished_sec, status, err_msg)
      .await
  }
  async fn list_run(
    &self,
    tenant_id: TenantId,
    job_id: JobId,
    before_fire_sec: Option<i64>,
    limit: usize,
  ) -> CronResult<Vec<CronRunRecord>> {
    self
      .inner
      .list_run(tenant_id, job_id, before_fire_sec, limit)
      .await
  }
}

#[hio::test]
async fn interrupted_deploy_recovers_pointer_and_cron_consistency() {
  let obj = MemObjStore::new();
  let fail_upsert = Rc::new(Cell::new(false));
  let cron = FailCronStore {
    inner: KvCronStore::new(MemKvStore::new()),
    fail_upsert: Rc::clone(&fail_upsert),
  };
  let deployer = WorkerDeployer::new(obj.clone(), cron.clone());
  let v1 = deploy_ver(&deployer, "v1", &["* * * * *"], 1_700_000_000)
    .await
    .unwrap();

  fail_upsert.set(true);
  let failed = deploy_ver(&deployer, "v2", &["*/5 * * * *"], 1_700_000_030).await;
  assert!(matches!(failed, Err(DeployErr::Cron(_))));
  // Pointer already advanced even though cron reconciliation was interrupted.
  let current = deployer.load_current(7, "ops").await.unwrap().unwrap();
  assert_ne!(current.etag, v1.etag);
  let v2_etag = current.etag;
  let v2_etag_s = current.etag_str();
  fail_upsert.set(false);
  let recovered = deployer
    .recover(7, "ops", 1_700_000_060)
    .await
    .unwrap()
    .unwrap();
  assert_eq!(recovered.etag, v2_etag);
  let jobs = cron.list_job(TenantId::new(7).unwrap()).await.unwrap();
  assert_eq!(jobs.len(), 1);
  match &jobs[0].action {
    CronAction::WorkerFn { target, .. } => {
      assert!(target.ends_with(&format!("@{v2_etag_s}")));
    }
    CronAction::EngineCmd { .. } | CronAction::TriggerEvent { .. } => {
      panic!("expected worker cron action")
    }
  }
}

#[hio::test]
async fn concurrent_two_version_deploy_converges_pointer_and_crons() {
  let obj = MemObjStore::new();
  let cron = KvCronStore::new(MemKvStore::new());
  let deployer = WorkerDeployer::new(obj, cron.clone());
  let (res_a, res_b) = hio::join(
    deploy_ver(&deployer, "a", &["* * * * *"], 1_700_000_000),
    deploy_ver(&deployer, "b", &["*/5 * * * *", "0 * * * *"], 1_700_000_010),
  )
  .await;
  let out_a = res_a.expect("deploy a succeeds");
  let out_b = res_b.expect("deploy b succeeds");
  let current = deployer.load_current(7, "ops").await.unwrap().unwrap();
  assert!(current.etag == out_a.etag || current.etag == out_b.etag);
  let current_etag_s = current.etag_str();
  let jobs = cron.list_job(TenantId::new(7).unwrap()).await.unwrap();
  let expected_cnt = if current.etag == out_a.etag { 1 } else { 2 };
  assert_eq!(jobs.len(), expected_cnt);
  assert!(jobs.iter().all(|job| match &job.action {
    CronAction::WorkerFn { target, .. } => target.ends_with(&format!("@{current_etag_s}")),
    CronAction::EngineCmd { .. } | CronAction::TriggerEvent { .. } => false,
  }));
}

#[derive(Clone)]
struct FailObjStore {
  inner: MemObjStore,
  fail_put_suffix: Rc<RefCell<Option<String>>>,
  fail_get_contains: Rc<RefCell<Option<String>>>,
  not_found_get_once: Rc<RefCell<Option<String>>>,
}

impl FailObjStore {
  fn new(inner: MemObjStore) -> Self {
    Self {
      inner,
      fail_put_suffix: Rc::new(RefCell::new(None)),
      fail_get_contains: Rc::new(RefCell::new(None)),
      not_found_get_once: Rc::new(RefCell::new(None)),
    }
  }
}

impl ObjStore for FailObjStore {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    let fail = {
      self
        .fail_put_suffix
        .borrow()
        .as_deref()
        .is_some_and(|suffix| key.as_str().ends_with(suffix))
    };
    if fail {
      return Err(ObjErr::Backend(Box::from("injected obj put failure")));
    }
    self.inner.put(key, data, cond).await
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    let inject_not_found = {
      let mut once = self.not_found_get_once.borrow_mut();
      if once
        .as_deref()
        .is_some_and(|target| key.as_str().ends_with(target))
      {
        *once = None;
        true
      } else {
        false
      }
    };
    if inject_not_found {
      return Err(ObjErr::NotFound);
    }
    let fail = {
      self
        .fail_get_contains
        .borrow()
        .as_deref()
        .is_some_and(|needle| key.as_str().contains(needle))
    };
    if fail {
      return Err(ObjErr::Backend(Box::from("injected obj get failure")));
    }
    self.inner.get(key).await
  }

  async fn range_read(&self, key: &ObjKey, range: RangeSpec) -> ObjResult<Vec<u8>> {
    self.inner.range_read(key, range).await
  }

  async fn head(&self, key: &ObjKey) -> ObjResult<ObjMeta> {
    self.inner.head(key).await
  }

  async fn delete(&self, key: &ObjKey, cond: DeleteCond) -> ObjResult<bool> {
    self.inner.delete(key, cond).await
  }

  async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
    self.inner.list_page(req).await
  }

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self.inner.fence_epoch(scope, epoch).await
  }
}

async fn deploy_ver<O: ObjStore, C: CronStore>(
  deployer: &WorkerDeployer<O, C>,
  tag: &str,
  crons: &[&str],
  ts: i64,
) -> DeployResult<BundleManifest> {
  let entry =
    format!("export default {{ fetch() {{ return new Response('{tag}'); }} }}").into_bytes();
  let chunk = format!("export const run = () => '{tag}';").into_bytes();
  let mut manifest = sample_manifest("ops", &entry, &chunk);
  manifest.cron_li = crons.iter().map(|s| String::from(*s)).collect();
  deployer
    .deploy(manifest, &deploy_payloads(&entry, &chunk), ts)
    .await
}

async fn assert_cur_etag<O: ObjStore, C: CronStore>(
  deployer: &WorkerDeployer<O, C>,
  want: [u8; 32],
) {
  assert_eq!(
    deployer.load_current(7, "ops").await.unwrap().unwrap().etag,
    want
  );
}

#[hio::test]
async fn recover_propagates_job_and_manifest_errors_without_deleting_jobs() {
  let inner = MemObjStore::new();
  let obj = FailObjStore::new(inner.clone());
  let cron = KvCronStore::new(MemKvStore::new());
  let deployer = WorkerDeployer::new(obj.clone(), cron.clone());

  let v1 = deploy_ver(&deployer, "v1", &["* * * * *"], 1_700_000_000)
    .await
    .unwrap();

  // Interrupt v2 before pointer swap so jobs/{v2_etag} remains while current stays at v1.
  *obj.fail_put_suffix.borrow_mut() = Some(String::from("/current"));
  let interrupted = deploy_ver(
    &deployer,
    "v2",
    &["*/5 * * * *", "0 * * * *"],
    1_700_000_030,
  )
  .await;
  assert!(matches!(interrupted, Err(DeployErr::Obj(_))));
  *obj.fail_put_suffix.borrow_mut() = None;

  let jobs_before = inner
    .list_page(&ListPageReq::prefix("worker/7/ops/jobs/", 64))
    .await
    .unwrap()
    .item_li;
  assert_eq!(jobs_before.len(), 1);
  let v2_job_key = jobs_before[0].key.clone();
  let v2_etag_s = v2_job_key
    .as_str()
    .strip_prefix("worker/7/ops/jobs/")
    .unwrap()
    .to_owned();
  let v2_etag = decode_etag(&v2_etag_s).unwrap();

  // Transient error reading job record must propagate and preserve pending job files.
  *obj.fail_get_contains.borrow_mut() = Some(String::from("/jobs/"));
  let err_job = deployer.recover(7, "ops", 1_700_000_060).await;
  assert!(matches!(err_job, Err(DeployErr::Obj(_))));
  assert!(matches!(
    inner.head(&v2_job_key).await,
    Ok(meta) if meta.key == v2_job_key
  ));
  assert_cur_etag(&deployer, v1.etag).await;

  // Transient error loading target manifest must also propagate and preserve pending job files.
  *obj.fail_get_contains.borrow_mut() = Some(format!("@{v2_etag_s}/manifest"));
  let err_manifest = deployer.recover(7, "ops", 1_700_000_070).await;
  assert!(matches!(err_manifest, Err(DeployErr::Obj(_))));
  assert!(matches!(
    inner.head(&v2_job_key).await,
    Ok(meta) if meta.key == v2_job_key
  ));
  assert_cur_etag(&deployer, v1.etag).await;
  *obj.fail_get_contains.borrow_mut() = None;

  // Once transient faults clear, retry recovers pointer to v2, reconciles crons, and deletes job.
  let recovered = deployer
    .recover(7, "ops", 1_700_000_090)
    .await
    .unwrap()
    .unwrap();
  assert_eq!(recovered.etag, v2_etag);
  assert_cur_etag(&deployer, v2_etag).await;
  assert!(matches!(
    inner.head(&v2_job_key).await,
    Err(ObjErr::NotFound)
  ));
  let cron_li = cron.list_job(TenantId::new(7).unwrap()).await.unwrap();
  assert_eq!(cron_li.len(), 2);
  assert!(cron_li.iter().all(|job| match &job.action {
    CronAction::WorkerFn { target, .. } => target.ends_with(&format!("@{v2_etag_s}")),
    CronAction::EngineCmd { .. } | CronAction::TriggerEvent { .. } => false,
  }));
}

#[hio::test]
async fn recover_rejects_corrupt_job_and_skips_concurrent_not_found_job() {
  let inner = MemObjStore::new();
  let obj = FailObjStore::new(inner.clone());
  let cron = KvCronStore::new(MemKvStore::new());
  let deployer = WorkerDeployer::new(obj.clone(), cron);

  let entry_v1 = b"export default { fetch() { return new Response('v1'); } }".to_vec();
  let chunk_v1 = b"export const run = () => 1;".to_vec();
  let payload_v1 = deploy_payloads(&entry_v1, &chunk_v1);
  let v1 = deployer
    .deploy(
      sample_manifest("ops", &entry_v1, &chunk_v1),
      &payload_v1,
      1_700_000_000,
    )
    .await
    .unwrap();

  let corrupt_key = ObjKey::parse("worker/7/ops/jobs/corrupt").unwrap();
  inner
    .put(&corrupt_key, b"{invalid-binary-frame", PutCond::overwrite())
    .await
    .unwrap();

  // Corrupt job metadata must fail loudly instead of silently deleting pending recovery state.
  let err_corrupt = deployer.recover(7, "ops", 1_700_000_010).await;
  assert!(matches!(err_corrupt, Err(DeployErr::Codec(_))));
  assert!(matches!(
    inner.head(&corrupt_key).await,
    Ok(meta) if meta.key == corrupt_key
  ));
  inner.delete(&corrupt_key, DeleteCond::any()).await.unwrap();

  // Empty zero-digest immutable version must also propagate instead of being dropped.
  let bad_ver_key = ObjKey::parse("worker/7/ops/jobs/bad-ver").unwrap();
  let bad_job = DeployJob {
    etag: [0_u8; 32],
    entry: String::from("index.js"),
    created_sec: 1_700_000_015,
    target_rev: 2,
  };
  inner
    .put(&bad_ver_key, &bad_job.encode_frame(), PutCond::overwrite())
    .await
    .unwrap();
  let err_ver = deployer.recover(7, "ops", 1_700_000_016).await;
  assert!(matches!(err_ver, Err(DeployErr::InvalidManifest(_))));
  assert!(matches!(
    inner.head(&bad_ver_key).await,
    Ok(meta) if meta.key == bad_ver_key
  ));
  inner.delete(&bad_ver_key, DeleteCond::any()).await.unwrap();

  // Simulating a concurrently deleted job still converges cleanly.
  let race_key = ObjKey::parse("worker/7/ops/jobs/raced").unwrap();
  let race_job = DeployJob {
    etag: v1.etag,
    entry: String::from("index.js"),
    created_sec: 1_700_000_020,
    target_rev: 1,
  };
  inner
    .put(&race_key, &race_job.encode_frame(), PutCond::overwrite())
    .await
    .unwrap();
  *obj.not_found_get_once.borrow_mut() = Some(String::from("raced"));
  let recovered = deployer
    .recover(7, "ops", 1_700_000_030)
    .await
    .unwrap()
    .unwrap();
  assert_eq!(recovered.etag, v1.etag);
  assert!(matches!(inner.head(&race_key).await, Err(ObjErr::NotFound)));
}

#[hio::test]
async fn recover_paginates_past_1024_pending_jobs_and_cleans_all() {
  let inner = MemObjStore::new();
  let obj = FailObjStore::new(inner.clone());
  let cron = KvCronStore::new(MemKvStore::new());
  let deployer = WorkerDeployer::new(obj.clone(), cron.clone());

  let v1 = deploy_ver(&deployer, "v1", &["* * * * *"], 1_700_000_000)
    .await
    .unwrap();

  *obj.fail_put_suffix.borrow_mut() = Some(String::from("/current"));
  let interrupted = deploy_ver(
    &deployer,
    "v2",
    &["*/5 * * * *", "0 * * * *"],
    1_700_005_000,
  )
  .await;
  assert!(matches!(interrupted, Err(DeployErr::Obj(_))));
  *obj.fail_put_suffix.borrow_mut() = None;

  let existing_jobs = inner
    .list_page(&ListPageReq::prefix("worker/7/ops/jobs/", 16))
    .await
    .unwrap()
    .item_li;
  assert_eq!(existing_jobs.len(), 1);
  let v2_etag_s = existing_jobs[0]
    .key
    .as_str()
    .strip_prefix("worker/7/ops/jobs/")
    .unwrap()
    .to_owned();
  let v2_etag = decode_etag(&v2_etag_s).unwrap();

  // Pre-seed 1025 earlier jobs with `!` prefix so they all sort lexicographically before `{v2_etag_s}`.
  for i in 0..1025_u32 {
    let key = ObjKey::parse(&format!("worker/7/ops/jobs/!filler-{i:04}")).unwrap();
    let filler = DeployJob {
      etag: v1.etag,
      entry: String::from("index.js"),
      created_sec: 1_700_000_001 + i64::from(i),
      target_rev: 0,
    };
    inner
      .put(&key, &filler.encode_frame(), PutCond::overwrite())
      .await
      .unwrap();
  }

  let recovered = deployer
    .recover(7, "ops", 1_700_005_060)
    .await
    .unwrap()
    .unwrap();
  assert_eq!(recovered.etag, v2_etag);
  assert_cur_etag(&deployer, v2_etag).await;
  let remaining = inner
    .list_page(&ListPageReq::prefix("worker/7/ops/jobs/", 16))
    .await
    .unwrap()
    .item_li;
  assert!(remaining.is_empty());
  let cron_li = cron.list_job(TenantId::new(7).unwrap()).await.unwrap();
  assert_eq!(cron_li.len(), 2);
}

#[hio::test]
async fn env_var_li_load_validation_rotation_and_legacy_decode() {
  #[derive(Encode)]
  struct LegacyManifest(
    u64,
    String,
    String,
    Vec<BundleChunk>,
    Vec<BundleBinding>,
    Vec<BucketBundleBinding>,
    Vec<String>,
    String,
    Vec<String>,
    [u8; 32],
  );

  let ev = |k: &str, v: &str| BundleEnvVar {
    key: k.into(),
    value: v.into(),
  };
  let deployer = WorkerDeployer::new(MemObjStore::new(), KvCronStore::new(MemKvStore::new()));
  let (e_js, c_js) = (b"export default {};".to_vec(), b"export {};".to_vec());
  let mut m = sample_manifest("cert", &e_js, &c_js);
  let legacy_etag = m.compute_etag();
  let legacy = LegacyManifest(
    m.tenant_id,
    m.name.clone(),
    m.entry.clone(),
    m.chunk_li.clone(),
    m.binding_li.clone(),
    m.bucket_li.clone(),
    m.cron_li.clone(),
    m.compat_date.clone(),
    m.compat_flag_li.clone(),
    legacy_etag,
  );
  let mut frame = Vec::from(MANIFEST_MAGIC_VER);
  frame.extend_from_slice(&icode::encode(&legacy));
  let dec = BundleManifest::decode_frame(&frame).unwrap();
  assert_eq!(dec.etag, legacy_etag);
  assert!(dec.env_var_li.is_empty());

  m.env_var_li = vec![ev("ALERT", "https://a")];
  assert_ne!(m.compute_etag(), legacy_etag);
  let d = deployer
    .deploy(m.clone(), &deploy_payloads(&e_js, &c_js), 1)
    .await
    .unwrap();
  let path = FnPath::parse_single(TenantId::new(7).unwrap(), "cert", Some(&d.etag_str())).unwrap();
  let got = deployer.load_bundle(&path).await.unwrap().env_var_li;
  assert_eq!(got, vec![(Box::from("ALERT"), Box::from("https://a"))]);

  for bad in [
    vec![ev(" ", "secret-v")],
    vec![ev("K", "secret-v1"), ev("K", "secret-v2")],
  ] {
    let mut invalid = m.clone();
    invalid.env_var_li = bad;
    let err = invalid.validate().unwrap_err().to_string();
    assert!(!err.contains("secret-v"));
  }
}
