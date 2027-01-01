//! Unit tests for `BundleManifest::secret_key_li` validation, ETag determinism,
//! backward-compatible decoding, and secret-free error diagnostics (`SO1_05`).

use std::error::Error as StdError;

use anydb_cron_sched::KvCronStore;
use anydb_mock_kv::spi::MemKvStore;
use anydb_mock_obj::MemObjStore;
use anydb_spi_type::TenantId;
use anydb_spi_worker::{BundleLoader, FnPath};
use anydb_worker_deploy::{
  BucketBundleBinding, BundleBinding, BundleChunk, BundleEnvVar, BundleManifest, ChunkEncoding,
  ChunkKind, DEFAULT_COMPAT_DATE, EmailBundleBinding, MANIFEST_MAGIC_VER, WorkerDeployer,
  chunk_crc32, is_valid_secret_key,
};
use icode::Encode;

type TestResult<T = ()> = Result<T, Box<dyn StdError>>;

fn base_manifest(entry_js: &[u8]) -> BundleManifest {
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
    binding_li: vec![BundleBinding {
      binding: String::from("OPS"),
      db_name: String::from("ops"),
      read_only: false,
    }],
    bucket_li: vec![BucketBundleBinding {
      binding: String::from("CERTS"),
      prefix: String::from("certs"),
      read_only: true,
    }],
    cron_li: Vec::new(),
    compat_date: String::from(DEFAULT_COMPAT_DATE),
    compat_flag_li: Vec::new(),
    etag: [0_u8; 32],
    env_var_li: vec![BundleEnvVar {
      key: String::from("PUBLIC_MODE"),
      value: String::from("prod"),
    }],
    email_li: vec![EmailBundleBinding {
      binding: String::from("EMAIL"),
      allow_domain_li: vec![String::from("example.org")],
      max_send_per_call: 2,
    }],
    secret_key_li: Vec::new(),
    valkey_binding_li: Vec::new(),
  }
}

#[hio::test]
async fn secret_key_li_evolves_compatibly_affects_etag_and_never_embeds_values() -> TestResult {
  #[derive(Encode)]
  struct ManifestWithoutSecrets(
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
  );

  let entry = b"export default { fetch(_r, env) { return new Response(env.PUBLIC_MODE); } };";
  let mut manifest = base_manifest(entry);
  let base_etag = manifest.compute_etag();
  let legacy = ManifestWithoutSecrets(
    manifest.tenant_id,
    manifest.name.clone(),
    manifest.entry.clone(),
    manifest.chunk_li.clone(),
    manifest.binding_li.clone(),
    manifest.bucket_li.clone(),
    manifest.cron_li.clone(),
    manifest.compat_date.clone(),
    manifest.compat_flag_li.clone(),
    base_etag,
    manifest.env_var_li.clone(),
    manifest.email_li.clone(),
  );
  let mut frame = Vec::from(MANIFEST_MAGIC_VER);
  frame.extend_from_slice(&icode::encode(&legacy));
  let decoded = BundleManifest::decode_frame(&frame)?;
  assert_eq!(decoded.etag, base_etag);
  assert!(decoded.secret_key_li.is_empty());

  manifest.secret_key_li = vec![String::from("CF_TOKEN"), String::from("ALIYUN_SECRET")];
  let etag_a = manifest.compute_etag();
  assert_ne!(etag_a, base_etag);

  // Key order is canonicalized when hashing the manifest ETag.
  let mut reordered = manifest.clone();
  reordered.secret_key_li.reverse();
  assert_eq!(reordered.compute_etag(), etag_a);

  let obj = MemObjStore::new();
  let deployer = WorkerDeployer::new(obj.clone(), KvCronStore::new(MemKvStore::new()));
  let deployed = deployer
    .deploy(manifest, &[(String::from("index.js"), entry.to_vec())], 42)
    .await?;
  assert_eq!(deployed.etag, etag_a);
  assert_eq!(
    deployed.secret_key_li,
    vec![String::from("CF_TOKEN"), String::from("ALIYUN_SECRET")]
  );

  let path = FnPath::parse_single(
    TenantId::new(7).ok_or("tenant id must be non-zero")?,
    "ops",
    Some(&deployed.etag_str()),
  )?;
  let (bundle, declared) = deployer.load_bundle_with_secret_keys(&path).await?;
  assert_eq!(
    declared,
    vec![String::from("CF_TOKEN"), String::from("ALIYUN_SECRET")]
  );
  assert_eq!(
    bundle.env_var_li,
    vec![(Box::from("PUBLIC_MODE"), Box::from("prod"))]
  );
  let via_trait = deployer.load_bundle(&path).await?;
  assert_eq!(via_trait, bundle);
  Ok(())
}

#[test]
fn secret_key_li_rejects_invalid_duplicate_and_plaintext_leakage() -> TestResult {
  let entry = b"export default {};";
  let base = base_manifest(entry);

  assert!(is_valid_secret_key("CF_TOKEN"));
  assert!(is_valid_secret_key("_INTERNAL_KEY_2"));
  assert!(!is_valid_secret_key(""));
  assert!(!is_valid_secret_key("1TOKEN"));
  assert!(!is_valid_secret_key("CF-TOKEN"));
  assert!(!is_valid_secret_key("CF_TOKEN=plaintext"));

  for bad_key in [
    String::new(),
    String::from(" CF_TOKEN"),
    String::from("1CF_TOKEN"),
    String::from("CF-TOKEN"),
    String::from("CF_TOKEN=super_secret_plaintext_123"),
    "K".repeat(129),
  ] {
    let mut bad = base.clone();
    bad.secret_key_li = vec![bad_key];
    let Err(err) = bad.validate() else {
      return Err("must reject invalid key".into());
    };
    let err = err.to_string();
    assert!(!err.contains("super_secret_plaintext_123"));
  }

  let mut dup = base.clone();
  dup.secret_key_li = vec![String::from("CF_TOKEN"), String::from("CF_TOKEN")];
  assert!(dup.validate().is_err());

  // Overlapping env_var_li plaintext and secret_key_li must be rejected without leaking env value.
  let mut overlap_env = base.clone();
  overlap_env.env_var_li.push(BundleEnvVar {
    key: String::from("CF_TOKEN"),
    value: String::from("plaintext_leaked_val"),
  });
  overlap_env.secret_key_li = vec![String::from("CF_TOKEN")];
  let Err(err) = overlap_env.validate() else {
    return Err("must reject secret in env_var_li".into());
  };
  let err = err.to_string();
  assert!(!err.contains("plaintext_leaked_val"));

  for colliding in ["OPS", "CERTS", "EMAIL"] {
    let mut bad = base.clone();
    bad.secret_key_li = vec![String::from(colliding)];
    assert!(bad.validate().is_err());
  }
  Ok(())
}
