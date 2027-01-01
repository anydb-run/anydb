//! Shared test fixtures and fault-injection stores for `worker_deploy_test`.

use std::{
  cell::{Cell, RefCell},
  rc::Rc,
};

use anydb_cron_sched::{KvCronClaim, KvCronStore};
use anydb_mock_kv::spi::MemKvStore;
use anydb_mock_obj::MemObjStore;
use anydb_spi_cron::{
  CronClaimReq, CronErr, CronJobMeta, CronResult, CronRunRecord, CronRunStatus, CronStore,
};
use anydb_spi_obj::{
  DeleteCond, ListPage, ListPageReq, ObjData, ObjErr, ObjKey, ObjMeta, ObjResult, ObjStore,
  PutCond, RangeSpec,
};
use anydb_spi_type::{Epoch, JobId, TenantId};
use anydb_worker_deploy::{
  BucketBundleBinding, BundleBinding, BundleChunk, BundleManifest, ChunkEncoding, ChunkKind,
  DEFAULT_COMPAT_DATE, DeployResult, WorkerDeployer, chunk_crc32,
};

pub(super) fn sample_manifest(name: &str, entry_js: &[u8], chunk_js: &[u8]) -> BundleManifest {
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
    valkey_binding_li: Vec::new(),
  }
}

pub(super) fn deploy_payloads(entry_js: &[u8], chunk_js: &[u8]) -> [(String, Vec<u8>); 2] {
  [
    (String::from("index.js"), entry_js.to_vec()),
    (String::from("chunks/cert.js"), chunk_js.to_vec()),
  ]
}

#[derive(Clone)]
pub(super) struct FailCronStore {
  pub(super) inner: KvCronStore<MemKvStore>,
  pub(super) fail_upsert: Rc<Cell<bool>>,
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

#[derive(Clone)]
pub(super) struct FailObjStore {
  pub(super) inner: MemObjStore,
  pub(super) fail_put_suffix: Rc<RefCell<Option<String>>>,
  pub(super) fail_get_contains: Rc<RefCell<Option<String>>>,
  pub(super) not_found_get_once: Rc<RefCell<Option<String>>>,
}

impl FailObjStore {
  pub(super) fn new(inner: MemObjStore) -> Self {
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

pub(super) async fn deploy_ver<O: ObjStore, C: CronStore>(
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

pub(super) async fn assert_cur_etag<O: ObjStore, C: CronStore>(
  deployer: &WorkerDeployer<O, C>,
  want: [u8; 32],
) {
  assert_eq!(
    deployer.load_current(7, "ops").await.unwrap().unwrap().etag,
    want
  );
}
