use std::mem::size_of;

use anydb_cron_sched::KvCronStore;
use anydb_cron_spi::CronStore;
use anydb_kv_mock::spi::MemKvStore;
use anydb_obj_api::MemObjStore;
use anydb_worker_deploy::{
  BUNDLE_SCHEMA_VER, BucketBundleBinding, BundleBinding, BundleChunk, BundleManifest, DeployErr,
  WorkerDeployer,
};
use crc32fast::Hasher;

fn crc_hex(data: &[u8]) -> String {
  let mut h = Hasher::new();
  h.update(data);
  format!("{:08x}", h.finalize())
}

#[hio::test]
async fn multi_chunk_deploy_etag_pointer_and_cron_reconcile() {
  assert!(size_of::<DeployErr>() <= 96);

  let obj = MemObjStore::new();
  let cron = KvCronStore::new(MemKvStore::new());
  let deployer = WorkerDeployer::new(obj, cron.clone());

  let entry_js = b"import { run } from './chunks/cert.js'; export default { fetch: run };".to_vec();
  let chunk_js = b"export const run = () => new Response('ok');".to_vec();

  let manifest = BundleManifest {
    schema_ver: BUNDLE_SCHEMA_VER,
    tenant_id: 7,
    name: String::from("ops"),
    entry: String::from("index.js"),
    chunk_li: vec![
      BundleChunk {
        path: String::from("index.js"),
        size: entry_js.len(),
        crc32: crc_hex(&entry_js),
      },
      BundleChunk {
        path: String::from("chunks/cert.js"),
        size: chunk_js.len(),
        crc32: crc_hex(&chunk_js),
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
    etag: String::new(),
  };

  let deployed = deployer
    .deploy(
      manifest.clone(),
      &[
        (String::from("index.js"), entry_js.clone()),
        (String::from("chunks/cert.js"), chunk_js.clone()),
      ],
      1_700_000_000,
    )
    .await
    .unwrap();
  assert!(!deployed.etag.is_empty());
  assert_eq!(deployed.etag, manifest.compute_etag());

  let current = deployer.load_current(7, "ops").await.unwrap().unwrap();
  assert_eq!(current.etag, deployed.etag);
  assert_eq!(
    deployer
      .load_chunk(7, "ops", &current.etag, "chunks/cert.js")
      .await
      .unwrap(),
    chunk_js
  );
  assert_eq!(cron.list_jobs(7).await.unwrap().len(), 1);

  // Reject manifest missing entry chunk and path traversal.
  let mut bad = manifest.clone();
  bad.entry = String::from("../evil.js");
  assert!(bad.validate().is_err());

  // Reject bucket binding colliding with DB binding or containing traversal.
  let mut dup_bucket = manifest.clone();
  dup_bucket.bucket_li[0].binding = String::from("OPS");
  assert!(dup_bucket.validate().is_err());
  let mut bad_bucket = manifest.clone();
  bad_bucket.bucket_li[0].prefix = String::from("certs/../leak");
  assert!(bad_bucket.validate().is_err());

  // Re-deploying with two crons reconciles cleanly (replaces old job).
  let mut v2 = manifest;
  v2.cron_li = vec![String::from("*/5 * * * *"), String::from("0 * * * *")];
  let deployed_v2 = deployer
    .deploy(
      v2,
      &[
        (String::from("index.js"), entry_js),
        (String::from("chunks/cert.js"), chunk_js),
      ],
      1_700_000_060,
    )
    .await
    .unwrap();
  assert_ne!(deployed_v2.etag, deployed.etag);
  assert_eq!(cron.list_jobs(7).await.unwrap().len(), 2);
}
