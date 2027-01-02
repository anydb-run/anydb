//! Regression tests for `GV9_07`: concurrent scale-up and scale-down cron
//! reconciliation must never leave orphaned enabled cron jobs in `CronStore`.

use std::{cell::RefCell, error::Error as StdError, rc::Rc};

use anydb_cron_sched::{KvCronClaim, KvCronStore};
use anydb_mock_kv::spi::MemKvStore;
use anydb_mock_obj::MemObjStore;
use anydb_spi_cron::{
  CronAction, CronClaimReq, CronJobMeta, CronResult, CronRunRecord, CronRunStatus, CronStore,
};
use anydb_spi_type::{JobId, TenantId};
use anydb_worker_deploy::{
  BundleChunk, BundleManifest, ChunkEncoding, ChunkKind, DEFAULT_COMPAT_DATE, WorkerDeployer,
  chunk_crc32,
};

type TestResult<T = ()> = Result<T, Box<dyn StdError>>;

fn make_manifest(entry_js: &[u8], crons: &[&str]) -> BundleManifest {
  BundleManifest {
    tenant_id: 7,
    name: String::from("ops"),
    entry: String::from("index.js"),
    chunk_li: vec![BundleChunk {
      path: String::from("index.js"),
      kind: ChunkKind::Esm,
      size: entry_js.len() as u64,
      crc32: chunk_crc32(entry_js),
      encoding: ChunkEncoding::Identity,
    }],
    binding_li: Vec::new(),
    bucket_li: Vec::new(),
    cron_li: crons.iter().map(|s| String::from(*s)).collect(),
    compat_date: String::from(DEFAULT_COMPAT_DATE),
    compat_flag_li: Vec::new(),
    etag: [0_u8; 32],
    env_var_li: Vec::new(),
    email_li: Vec::new(),
    secret_key_li: Vec::new(),
    valkey_binding_li: Vec::new(),
  }
}

/// Injects an adversarial yield on `upsert_job` matching `target_expr` once,
/// forcing the scale-up task's `upsert_job` to interleave after a concurrent
/// scale-down task removes jobs and updates `cron_jobs`.
#[derive(Clone)]
struct InterleavingCronStore {
  inner: KvCronStore<MemKvStore>,
  yield_once_expr: Rc<RefCell<Option<String>>>,
}

impl CronStore for InterleavingCronStore {
  type Claim = KvCronClaim;

  async fn upsert_job(&self, job: CronJobMeta) -> CronResult<()> {
    let should_yield = {
      let mut slot = self.yield_once_expr.borrow_mut();
      if slot.as_deref() == Some(job.expr.as_ref()) {
        *slot = None;
        true
      } else {
        false
      }
    };
    if should_yield {
      hio::yield_now().await;
      hio::yield_now().await;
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
async fn gv9_07_concurrent_scale_up_and_scale_down_leaves_zero_orphaned_jobs() -> TestResult {
  let tenant = TenantId::new(7).ok_or("non-zero tenant")?;
  for shrink_to in [&[][..], &["*/15 * * * *"][..]] {
    let obj = MemObjStore::new();
    let yield_once_expr = Rc::new(RefCell::new(None));
    let cron = InterleavingCronStore {
      inner: KvCronStore::new(MemKvStore::new()),
      yield_once_expr: Rc::clone(&yield_once_expr),
    };
    let deployer = WorkerDeployer::new(obj, cron.clone());

    // Seed initial 3-cron deployment so `cron_jobs` has length 3.
    let seed_js = b"export default { async scheduled() {} };".to_vec();
    let _ = deployer
      .deploy(
        make_manifest(&seed_js, &["* * * * *", "*/2 * * * *", "*/3 * * * *"]),
        &[(String::from("index.js"), seed_js)],
        1_700_000_000,
      )
      .await?;

    // Arm adversarial yield on the scale-up task's 2nd cron upsert so it lands
    // after the concurrent scale-down task runs `remove_job` and shrinks/deletes `cron_jobs`.
    *yield_once_expr.borrow_mut() = Some(String::from("*/5 * * * *"));

    let up_js = b"export default { async scheduled() { return 3; } };".to_vec();
    let down_js = b"export default { async scheduled() { return 0; } };".to_vec();

    let (res_up, res_down) = hio::join(
      deployer.deploy(
        make_manifest(&up_js, &["*/4 * * * *", "*/5 * * * *", "*/6 * * * *"]),
        &[(String::from("index.js"), up_js)],
        1_700_000_010,
      ),
      deployer.deploy(
        make_manifest(&down_js, shrink_to),
        &[(String::from("index.js"), down_js)],
        1_700_000_020,
      ),
    )
    .await;
    let out_up = res_up?;
    let out_down = res_down?;

    let current = deployer
      .load_current(7, "ops")
      .await?
      .ok_or("missing current manifest")?;
    let expected_cnt = if current.etag == out_up.etag {
      3
    } else {
      assert_eq!(current.etag, out_down.etag);
      shrink_to.len()
    };
    let current_etag_s = current.etag_str();
    let jobs = cron.list_job(tenant).await?;
    assert_eq!(
      jobs.len(),
      expected_cnt,
      "orphaned worker cron leaked during concurrent scale-up/scale-down"
    );
    assert!(jobs.iter().all(|job| match &job.action {
      CronAction::WorkerFn { target, .. } => target.ends_with(&format!("@{current_etag_s}")),
      CronAction::EngineCmd { .. } | CronAction::TriggerEvent { .. } => false,
    }));
  }
  Ok(())
}
