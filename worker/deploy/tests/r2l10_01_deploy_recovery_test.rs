//! Regression tests for `R2L10_01`:
//! - `recover()` must never roll back a committed higher version (`v2`) when a
//!   stale `jobs/v1` marker survives;
//! - `reconcile_crons()` must converge incrementally via upserts before removing
//!   obsolete jobs so a mid-upgrade failure never leaves crons wiped.

use std::{cell::Cell, rc::Rc};

use anydb_cron_sched::{KvCronClaim, KvCronStore};
use anydb_mock_kv::spi::MemKvStore;
use anydb_mock_obj::MemObjStore;
use anydb_spi_cron::{
  CronAction, CronClaimReq, CronErr, CronJobMeta, CronResult, CronRunRecord, CronRunStatus,
  CronStore,
};
use anydb_spi_obj::{ListPageReq, ObjErr, ObjKey, ObjStore, PutCond};
use anydb_spi_type::{JobId, TenantId};
use anydb_worker_deploy::{
  BundleChunk, BundleManifest, ChunkEncoding, ChunkKind, DEFAULT_COMPAT_DATE, DeployErr, DeployJob,
  WorkerDeployer, chunk_crc32,
};

type BuiltManifest = (BundleManifest, Vec<(String, Vec<u8>)>);

fn build_manifest(name: &str, entry: &[u8], chunk: &[u8], cron_li: Vec<String>) -> BuiltManifest {
  let mut manifest = BundleManifest {
    tenant_id: 7,
    name: name.to_owned(),
    etag: [0_u8; 32],
    compat_date: String::from(DEFAULT_COMPAT_DATE),
    compat_flag_li: Vec::new(),
    entry: String::from("index.js"),
    chunk_li: vec![
      BundleChunk {
        path: String::from("index.js"),
        kind: ChunkKind::Esm,
        size: entry.len() as u64,
        crc32: chunk_crc32(entry),
        encoding: ChunkEncoding::Identity,
      },
      BundleChunk {
        path: String::from("mod.js"),
        kind: ChunkKind::Esm,
        size: chunk.len() as u64,
        crc32: chunk_crc32(chunk),
        encoding: ChunkEncoding::Identity,
      },
    ],
    binding_li: Vec::new(),
    bucket_li: Vec::new(),
    cron_li,
    env_var_li: Vec::new(),
    email_li: Vec::new(),
    secret_key_li: Vec::new(),
    valkey_binding_li: Vec::new(),
  };
  manifest.etag = manifest.compute_etag();
  let payloads = vec![
    (String::from("index.js"), entry.to_vec()),
    (String::from("mod.js"), chunk.to_vec()),
  ];
  (manifest, payloads)
}

#[derive(Clone)]
struct FailOnNthUpsertCron {
  inner: KvCronStore<MemKvStore>,
  fail_on_upsert_no: Rc<Cell<Option<usize>>>,
  upsert_cnt: Rc<Cell<usize>>,
  remove_cnt: Rc<Cell<usize>>,
}

impl CronStore for FailOnNthUpsertCron {
  type Claim = KvCronClaim;

  async fn upsert_job(&self, job: CronJobMeta) -> CronResult<()> {
    let cur = self.upsert_cnt.get() + 1;
    self.upsert_cnt.set(cur);
    if self.fail_on_upsert_no.get() == Some(cur) {
      return Err(CronErr::Store(Box::from("injected nth upsert failure")));
    }
    self.inner.upsert_job(job).await
  }

  async fn remove_job(&self, tenant_id: TenantId, job_id: JobId) -> CronResult<bool> {
    self.remove_cnt.set(self.remove_cnt.get() + 1);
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
async fn recover_ignores_stale_v1_job_after_v2_committed_and_cleans_marker() {
  let obj = MemObjStore::new();
  let cron = KvCronStore::new(MemKvStore::new());
  let deployer = WorkerDeployer::new(obj.clone(), cron.clone());

  let entry_v1 = b"export default { fetch() { return new Response('v1'); } }";
  let chunk_v1 = b"export const v = 1;";
  let (manifest_v1, payload_v1) =
    build_manifest("ops", entry_v1, chunk_v1, vec![String::from("* * * * *")]);
  let v1 = deployer
    .deploy(manifest_v1, &payload_v1, 1_700_000_100)
    .await
    .unwrap();

  let entry_v2 = b"export default { fetch() { return new Response('v2'); } }";
  let chunk_v2 = b"export const v = 2;";
  let (manifest_v2, payload_v2) = build_manifest(
    "ops",
    entry_v2,
    chunk_v2,
    vec![String::from("*/5 * * * *"), String::from("0 * * * *")],
  );
  let v2 = deployer
    .deploy(manifest_v2, &payload_v2, 1_700_000_200)
    .await
    .unwrap();
  let v2_etag_s = v2.etag_str();

  // Re-plant a stale jobs/{v1_etag} with target_rev = 1 (simulating v1
  // crashing before cleaning its job marker while v2 has already committed rev=2).
  let stale_job_key = ObjKey::parse(&format!("worker/7/ops/jobs/{}", v1.etag_str())).unwrap();
  let stale_job = DeployJob {
    etag: v1.etag,
    entry: String::from("index.js"),
    created_sec: 1_700_000_100,
    target_rev: 1,
  };
  obj
    .put(
      &stale_job_key,
      &stale_job.encode_frame(),
      PutCond::overwrite(),
    )
    .await
    .unwrap();

  let recovered = deployer
    .recover(7, "ops", 1_700_000_300)
    .await
    .unwrap()
    .unwrap();
  assert_eq!(recovered.etag, v2.etag);
  assert_eq!(
    deployer.load_current(7, "ops").await.unwrap().unwrap().etag,
    v2.etag
  );
  assert!(matches!(
    obj.head(&stale_job_key).await,
    Err(ObjErr::NotFound)
  ));
  let cron_li = cron.list_job(TenantId::new(7).unwrap()).await.unwrap();
  assert_eq!(cron_li.len(), 2);
  assert!(cron_li.iter().all(|job| match &job.action {
    CronAction::WorkerFn { target, .. } => target.ends_with(&format!("@{v2_etag_s}")),
    CronAction::EngineCmd { .. } | CronAction::TriggerEvent { .. } => false,
  }));

  // Also cover the case where v1 crashed BEFORE swap_pointer (target_rev = 1)
  // and v2 then deployed cleanly at rev = 1, leaving stale jobs/{v1_etag}.
  let obj2 = MemObjStore::new();
  let cron2 = KvCronStore::new(MemKvStore::new());
  let deployer2 = WorkerDeployer::new(obj2.clone(), cron2.clone());
  let v2_first = deployer2
    .deploy(
      build_manifest("api", entry_v2, chunk_v2, vec![String::from("*/5 * * * *")]).0,
      &payload_v2,
      1_700_000_101,
    )
    .await
    .unwrap();
  let stale_before_swap = ObjKey::parse(&format!("worker/7/api/jobs/{}", v1.etag_str())).unwrap();
  obj2
    .put(
      &stale_before_swap,
      &stale_job.encode_frame(),
      PutCond::overwrite(),
    )
    .await
    .unwrap();
  let recovered2 = deployer2
    .recover(7, "api", 1_700_000_150)
    .await
    .unwrap()
    .unwrap();
  assert_eq!(recovered2.etag, v2_first.etag);
  assert_eq!(
    deployer2
      .load_current(7, "api")
      .await
      .unwrap()
      .unwrap()
      .etag,
    v2_first.etag
  );
  assert!(
    obj2
      .list_page(&ListPageReq::prefix("worker/7/api/jobs/", 16))
      .await
      .unwrap()
      .item_li
      .is_empty()
  );
}

#[hio::test]
async fn reconcile_crons_second_upsert_failure_preserves_existing_jobs_without_predelete() {
  let obj = MemObjStore::new();
  let fail_on_upsert_no = Rc::new(Cell::new(None));
  let upsert_cnt = Rc::new(Cell::new(0));
  let remove_cnt = Rc::new(Cell::new(0));
  let cron = FailOnNthUpsertCron {
    inner: KvCronStore::new(MemKvStore::new()),
    fail_on_upsert_no: Rc::clone(&fail_on_upsert_no),
    upsert_cnt: Rc::clone(&upsert_cnt),
    remove_cnt: Rc::clone(&remove_cnt),
  };
  let deployer = WorkerDeployer::new(obj, cron.clone());
  let tenant = TenantId::new(7).unwrap();

  let entry_v1 = b"export default { fetch() { return new Response('v1'); } }";
  let chunk_v1 = b"export const v = 1;";
  let (manifest_v1, payload_v1) = build_manifest(
    "ops",
    entry_v1,
    chunk_v1,
    vec![String::from("* * * * *"), String::from("*/2 * * * *")],
  );
  let v1 = deployer
    .deploy(manifest_v1, &payload_v1, 1_700_000_000)
    .await
    .unwrap();
  assert_eq!(remove_cnt.get(), 0);
  let before_jobs = cron.list_job(tenant).await.unwrap();
  assert_eq!(before_jobs.len(), 2);
  let v1_job1_id = before_jobs
    .iter()
    .find(|j| j.name.as_ref() == "worker:ops:1")
    .unwrap()
    .job_id;
  assert_eq!(v1_job1_id.get() >> 62, 1);

  // Inject failure on the 2nd upsert of v2 (4th total upsert).
  fail_on_upsert_no.set(Some(4));
  let entry_v2 = b"export default { fetch() { return new Response('v2'); } }";
  let chunk_v2 = b"export const v = 2;";
  let (manifest_v2, payload_v2) = build_manifest(
    "ops",
    entry_v2,
    chunk_v2,
    vec![String::from("*/5 * * * *"), String::from("0 * * * *")],
  );
  let err = deployer
    .deploy(manifest_v2, &payload_v2, 1_700_000_060)
    .await
    .unwrap_err();
  assert!(matches!(err, DeployErr::Cron(_)));
  // Incremental reconciliation must never pre-delete existing crons before upserts succeed.
  assert_eq!(remove_cnt.get(), 0);

  let after_fail_jobs = cron.list_job(tenant).await.unwrap();
  assert_eq!(after_fail_jobs.len(), 2);
  let surviving_job1 = after_fail_jobs
    .iter()
    .find(|j| j.job_id == v1_job1_id)
    .expect("existing 2nd cron must remain intact on 2nd upsert failure");
  assert_eq!(surviving_job1.expr.as_ref(), "*/2 * * * *");
  match &surviving_job1.action {
    CronAction::WorkerFn { target, .. } => {
      assert!(target.ends_with(&format!("@{}", v1.etag_str())));
    }
    CronAction::EngineCmd { .. } | CronAction::TriggerEvent { .. } => panic!("expected WorkerFn"),
  }

  // Clear fault and shrink cron count to 1: recovery removes only the surplus job.
  fail_on_upsert_no.set(None);
  let (manifest_v3, payload_v3) = build_manifest(
    "ops",
    b"export default { fetch() { return new Response('v3'); } }",
    b"export const v = 3;",
    vec![String::from("*/10 * * * *")],
  );
  let v3 = deployer
    .deploy(manifest_v3, &payload_v3, 1_700_000_120)
    .await
    .unwrap();
  let final_jobs = cron.list_job(tenant).await.unwrap();
  assert_eq!(final_jobs.len(), 1);
  assert_eq!(remove_cnt.get(), 1);
  assert_eq!(final_jobs[0].expr.as_ref(), "*/10 * * * *");
  match &final_jobs[0].action {
    CronAction::WorkerFn { target, .. } => {
      assert!(target.ends_with(&format!("@{}", v3.etag_str())));
    }
    CronAction::EngineCmd { .. } | CronAction::TriggerEvent { .. } => panic!("expected WorkerFn"),
  }
}
