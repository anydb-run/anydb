//! Targeted regression tests for `GV7_60` (strict binding/manifest decoding & zero-etag
//! rejection in `swap_pointer`) and `GV6_43` (persistent worker cron `JobId` allocation without
//! `worker:{name}:` prefix scanning).

use std::error::Error as StdError;

use anydb_cron_sched::KvCronStore;
use anydb_mock_kv::spi::MemKvStore;
use anydb_mock_obj::MemObjStore;
use anydb_spi_cron::{CronAction, CronJobMeta, CronStore};
use anydb_spi_obj::{ObjKey, ObjStore, PutCond};
use anydb_spi_type::{JobId, TenantId};
use anydb_worker_deploy::{
  BucketBundleBinding, BundleBinding, BundleChunk, BundleEnvVar, BundleManifest, ChunkEncoding,
  ChunkKind, CurrentPointer, DEFAULT_COMPAT_DATE, DeployErr, EmailBundleBinding,
  MANIFEST_MAGIC_VER, POINTER_MAGIC_VER, ValkeyBundleBinding, WorkerDeployer, chunk_crc32,
};
use icode::Encode;

type TestResult<T = ()> = Result<T, Box<dyn StdError>>;

fn sample_manifest(name: &str, entry_js: &[u8], crons: &[&str]) -> BundleManifest {
  BundleManifest {
    tenant_id: 7,
    name: String::from(name),
    entry: String::from("index.js"),
    chunk_li: vec![BundleChunk {
      path: String::from("index.js"),
      kind: ChunkKind::Esm,
      size: entry_js.len() as u64,
      crc32: chunk_crc32(entry_js),
      encoding: ChunkEncoding::Identity,
    }],
    binding_li: vec![BundleBinding {
      binding: String::from("DB"),
      db_name: String::from("app"),
      read_only: true,
    }],
    bucket_li: vec![BucketBundleBinding {
      binding: String::from("R2"),
      prefix: String::from("isolated"),
      read_only: true,
    }],
    cron_li: crons.iter().map(|s| String::from(*s)).collect(),
    compat_date: String::from(DEFAULT_COMPAT_DATE),
    compat_flag_li: Vec::new(),
    etag: [0_u8; 32],
    env_var_li: Vec::new(),
    email_li: vec![EmailBundleBinding {
      binding: String::from("MAIL"),
      allow_domain_li: vec![String::from("example.com")],
      max_send_per_call: 2,
    }],
    secret_key_li: Vec::new(),
    valkey_binding_li: vec![ValkeyBundleBinding {
      binding: String::from("VK"),
      db: 1,
      prefix: String::from("vk:"),
      read_only: true,
      allow_script: false,
    }],
  }
}

#[test]
fn gv7_60_truncated_bindings_fail_closed_without_privilege_escalation() {
  #[derive(Encode)]
  struct TruncatedDbBinding(String, String);
  #[derive(Encode)]
  struct TruncatedBucketBinding(String);
  #[derive(Encode)]
  struct TruncatedEmailBinding(String);
  #[derive(Encode)]
  struct TruncatedValkeyBinding(String, u64);

  let db_bytes = icode::encode(&TruncatedDbBinding(String::from("DB"), String::from("app")));
  assert!(icode::decode::<BundleBinding>(&db_bytes).is_err());

  let bucket_bytes = icode::encode(&TruncatedBucketBinding(String::from("R2")));
  assert!(icode::decode::<BucketBundleBinding>(&bucket_bytes).is_err());

  let email_bytes = icode::encode(&TruncatedEmailBinding(String::from("MAIL")));
  assert!(icode::decode::<EmailBundleBinding>(&email_bytes).is_err());

  let valkey_bytes = icode::encode(&TruncatedValkeyBinding(String::from("VK"), 1));
  assert!(icode::decode::<ValkeyBundleBinding>(&valkey_bytes).is_err());

  #[derive(Encode)]
  struct ManifestWithoutValkey(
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
    Vec<BundleEnvVar>,
    Vec<EmailBundleBinding>,
    Vec<String>,
  );
  let mut full = sample_manifest("ops", b"export default {};", &[]);
  full.etag = full.compute_etag();
  let missing_valkey = ManifestWithoutValkey(
    full.tenant_id,
    full.name,
    full.entry,
    full.chunk_li,
    full.binding_li,
    full.bucket_li,
    full.cron_li,
    full.compat_date,
    full.compat_flag_li,
    full.etag,
    full.env_var_li,
    full.email_li,
    full.secret_key_li,
  );
  let mut missing_frame = Vec::from(MANIFEST_MAGIC_VER);
  missing_frame.extend_from_slice(&icode::encode(&missing_valkey));
  assert!(matches!(
    BundleManifest::decode_frame(&missing_frame),
    Err(DeployErr::Codec(_))
  ));
}

#[hio::test]
async fn gv7_60_swap_pointer_rejects_existing_zero_etag_record() -> TestResult {
  let obj = MemObjStore::new();
  let cron = KvCronStore::new(MemKvStore::new());
  let deployer = WorkerDeployer::new(obj.clone(), cron);

  let zero_ptr = CurrentPointer {
    etag: [0_u8; 32],
    entry: String::from("index.js"),
    rev: 5,
  };
  let mut raw_ptr = Vec::from(POINTER_MAGIC_VER);
  raw_ptr.extend_from_slice(&icode::encode(&zero_ptr));
  let ptr_key = ObjKey::parse("worker/7/ops/current")?;
  obj.put(&ptr_key, &raw_ptr, PutCond::overwrite()).await?;

  let entry = b"export default { fetch() { return new Response('ok'); } };".to_vec();
  let manifest = sample_manifest("ops", &entry, &[]);
  let err = deployer
    .deploy(
      manifest,
      &[(String::from("index.js"), entry)],
      1_700_000_000,
    )
    .await
    .err()
    .ok_or("deploy must reject pre-existing zero etag pointer")?;
  assert!(matches!(err, DeployErr::InvalidManifest(_)));
  Ok(())
}

#[hio::test]
async fn gv6_43_persistent_cron_ids_isolate_colliding_names_and_user_jobs() -> TestResult {
  let obj = MemObjStore::new();
  let cron = KvCronStore::new(MemKvStore::new());
  let deployer = WorkerDeployer::new(obj, cron.clone());
  let tenant = TenantId::new(7).ok_or("non-zero tenant")?;

  // Seed a user-managed cron whose name intentionally shares the `worker:ops:` prefix.
  let user_job_id = JobId::new(42).ok_or("non-zero job id")?;
  cron
    .upsert_job(CronJobMeta {
      job_id: user_job_id,
      tenant_id: tenant,
      username: Box::from("alice"),
      name: Box::from("worker:ops:0"),
      expr: Box::from("0 * * * *"),
      tz_offset_sec: 0,
      action: CronAction::WorkerFn {
        target: Box::from("custom/job"),
        payload: Vec::new(),
      },
      enabled: true,
      next_fire_sec: 1_700_003_600,
    })
    .await?;

  let entry_a = b"export default { async scheduled() {} };".to_vec();
  let entry_b = b"export default { async scheduled() { return 1; } };".to_vec();
  let deployed_a1 = deployer
    .deploy(
      sample_manifest("ops", &entry_a, &["* * * * *", "*/5 * * * *"]),
      &[(String::from("index.js"), entry_a.clone())],
      1_700_000_000,
    )
    .await?;
  let deployed_b = deployer
    .deploy(
      sample_manifest("ops:1", &entry_b, &["*/10 * * * *"]),
      &[(String::from("index.js"), entry_b)],
      1_700_000_010,
    )
    .await?;
  assert_ne!(deployed_a1.etag, deployed_b.etag);

  let jobs_mid = cron.list_job(tenant).await?;
  assert_eq!(jobs_mid.len(), 4);

  // Shrink `ops` from 2 crons down to 0: only `ops`'s 2 jobs are removed;
  // `user_job_id` ("worker:ops:0") and `ops:1`'s job remain completely untouched.
  let entry_a2 = b"export default { async scheduled() { return 2; } };".to_vec();
  let _ = deployer
    .deploy(
      sample_manifest("ops", &entry_a2, &[]),
      &[(String::from("index.js"), entry_a2)],
      1_700_000_020,
    )
    .await?;

  let jobs_after = cron.list_job(tenant).await?;
  assert_eq!(jobs_after.len(), 2);
  assert!(jobs_after.iter().any(|j| j.job_id == user_job_id));
  assert!(jobs_after.iter().any(|j| match &j.action {
    CronAction::WorkerFn { target, .. } => target.starts_with("ops:1/__scheduled@"),
    CronAction::EngineCmd { .. } | CronAction::TriggerEvent { .. } => false,
  }));
  Ok(())
}
