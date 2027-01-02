//! Quantitative acceptance tests for DF1_51 (compact icode binary frames) and
//! DF1_52 (256-bit SHA-256 ETag and binary CRC32C chunk verification).

use anydb_cron_sched::KvCronStore;
use anydb_mock_kv::spi::MemKvStore;
use anydb_mock_obj::MemObjStore;
use anydb_spi_obj::{ObjKey, ObjStore, PutCond};
use anydb_spi_type::TenantId;
use anydb_spi_worker::{BundleLoader, EmailBindingSpec, FnPath};
use anydb_worker_deploy::{
  BucketBundleBinding, BundleBinding, BundleChunk, BundleEnvVar, BundleManifest, ChunkEncoding,
  ChunkKind, CurrentPointer, DEFAULT_COMPAT_DATE, DeployErr, DeployJob, EmailBundleBinding,
  JOB_MAGIC_VER, MANIFEST_MAGIC_VER, POINTER_MAGIC_VER, ValkeyBundleBinding, WorkerDeployer,
  chunk_crc32, decode_chunk, encode_chunk,
};
use icode::{Decode, Encode};
use tier_codec::with_local_tier_codec;

fn build_rich_manifest(tenant_id: u64, mut chunk0_bytes: Vec<u8>) -> BundleManifest {
  let mut chunk_li = Vec::with_capacity(10);
  if chunk0_bytes.is_empty() {
    chunk0_bytes = b"export default { fetch() { return new Response('0'); } };".to_vec();
  }
  chunk_li.push(BundleChunk {
    path: String::from("index.js"),
    kind: ChunkKind::Esm,
    size: chunk0_bytes.len() as u64,
    crc32: chunk_crc32(&chunk0_bytes),
    encoding: ChunkEncoding::Identity,
  });
  for idx in 1..10_usize {
    let body = format!("export const chunk_{idx} = {idx};");
    chunk_li.push(BundleChunk {
      path: format!("chunks/mod_{idx}.js"),
      kind: ChunkKind::Esm,
      size: body.len() as u64,
      crc32: chunk_crc32(body.as_bytes()),
      encoding: if idx % 2 == 0 {
        ChunkEncoding::Lz4
      } else {
        ChunkEncoding::Identity
      },
    });
  }
  BundleManifest {
    tenant_id,
    name: String::from("edge_router"),
    entry: String::from("index.js"),
    chunk_li,
    binding_li: vec![
      BundleBinding {
        binding: String::from("PRIMARY_DB"),
        db_name: String::from("prod_main"),
        read_only: false,
      },
      BundleBinding {
        binding: String::from("ANALYTICS_DB"),
        db_name: String::from("prod_readonly"),
        read_only: true,
      },
    ],
    bucket_li: vec![
      BucketBundleBinding {
        binding: String::from("ASSETS_BUCKET"),
        prefix: String::from("static/assets"),
        read_only: true,
      },
      BucketBundleBinding {
        binding: String::from("UPLOAD_BUCKET"),
        prefix: String::from("user/uploads"),
        read_only: false,
      },
    ],
    cron_li: vec![String::from("*/5 * * * *"), String::from("0 * * * *")],
    compat_date: String::from(DEFAULT_COMPAT_DATE),
    compat_flag_li: vec![String::from("nodejs_compat")],
    etag: [0_u8; 32],
    env_var_li: Vec::new(),
    email_li: Vec::new(),
    secret_key_li: Vec::new(),
    valkey_binding_li: Vec::new(),
  }
}

#[test]
fn etag_differs_on_tenant_id_or_single_chunk_byte_and_shrinks_over_40_pct() {
  let payload_a = b"export default { fetch() { return new Response('ok'); } };".to_vec();
  let mut payload_b = payload_a.clone();
  payload_b[0] ^= 0x01;

  let m_t1 = build_rich_manifest(1, payload_a.clone());
  let m_t2 = build_rich_manifest(2, payload_a.clone());
  let mut m_t1_mut = build_rich_manifest(1, payload_b);

  let etag_t1 = m_t1.compute_etag();
  let etag_t2 = m_t2.compute_etag();
  let etag_mut = m_t1_mut.compute_etag();
  assert_ne!(etag_t1, etag_t2);
  assert_ne!(etag_t1, etag_mut);

  m_t1_mut.etag = etag_mut;
  let encoded = m_t1_mut.encode_frame();
  let decoded = BundleManifest::decode_frame(&encoded).expect("round-trip decode");
  assert_eq!(decoded, m_t1_mut);

  // Compute approximate baseline byte size of equivalent text key-value encoding for the 10-chunk/4-binding manifest.
  let approx_text_len: usize = 96
    + m_t1_mut
      .chunk_li
      .iter()
      .map(|c| c.path.len() + 68)
      .sum::<usize>()
    + m_t1_mut
      .binding_li
      .iter()
      .map(|b| b.binding.len() + b.db_name.len() + 48)
      .sum::<usize>()
    + m_t1_mut
      .bucket_li
      .iter()
      .map(|b| b.binding.len() + b.prefix.len() + 48)
      .sum::<usize>()
    + m_t1_mut.cron_li.iter().map(|s| s.len() + 4).sum::<usize>()
    + m_t1_mut.etag_str().len();
  assert!(
    encoded.len().saturating_mul(100) <= approx_text_len.saturating_mul(60),
    "binary manifest frame {} bytes must save >=40% over baseline {} bytes",
    encoded.len(),
    approx_text_len
  );
}

#[hio::test]
async fn tampered_chunk_triggers_chunk_mismatch_and_bad_magic_triggers_codec_err() {
  let obj = MemObjStore::new();
  let cron = KvCronStore::new(MemKvStore::new());
  let deployer = WorkerDeployer::new(obj.clone(), cron);

  let entry = b"export default { fetch() { return new Response('ok'); } };".to_vec();
  let mut manifest = BundleManifest {
    tenant_id: 9,
    name: String::from("probe"),
    entry: String::from("index.js"),
    chunk_li: vec![BundleChunk {
      path: String::from("index.js"),
      kind: ChunkKind::Esm,
      size: entry.len() as u64,
      crc32: chunk_crc32(&entry),
      encoding: ChunkEncoding::Identity,
    }],
    binding_li: Vec::new(),
    bucket_li: Vec::new(),
    cron_li: Vec::new(),
    compat_date: String::from(DEFAULT_COMPAT_DATE),
    compat_flag_li: Vec::new(),
    etag: [0_u8; 32],
    env_var_li: Vec::new(),
    email_li: Vec::new(),
    secret_key_li: Vec::new(),
    valkey_binding_li: Vec::new(),
  };
  manifest.etag = manifest.compute_etag();
  let payload_li = vec![(String::from("index.js"), entry.clone())];
  let deployed = deployer
    .deploy(manifest, &payload_li, 1_700_000_000)
    .await
    .unwrap();

  // Flip 1 byte in stored chunk while keeping length unchanged.
  let chunk_key =
    ObjKey::parse(&format!("worker/9/probe/@{}/index.js", deployed.etag_str())).unwrap();
  let mut tampered = entry;
  tampered[0] ^= 0xff;
  obj
    .put(&chunk_key, &tampered, PutCond::overwrite())
    .await
    .unwrap();
  let err = deployer
    .load_chunk(9, "probe", &deployed.etag, "index.js")
    .await;
  assert!(matches!(err, Err(DeployErr::ChunkMismatch(_))));

  // Corrupt version byte on current pointer: load_current rejects with DeployErr::Codec.
  let ptr_key = ObjKey::parse("worker/9/probe/current").unwrap();
  let clean_ptr = obj.get(&ptr_key).await.unwrap().data;
  assert_eq!(&clean_ptr[..4], &POINTER_MAGIC_VER);
  let mut bad_ptr = clean_ptr.clone();
  bad_ptr[3] ^= 0x01;
  obj
    .put(&ptr_key, &bad_ptr, PutCond::overwrite())
    .await
    .unwrap();
  assert!(matches!(
    deployer.load_current(9, "probe").await,
    Err(DeployErr::Codec(_))
  ));

  // Legacy text payloads must never fall back and must fail with DeployErr::Codec.
  obj
    .put(&ptr_key, br#"{"etag":"abc"}"#, PutCond::overwrite())
    .await
    .unwrap();
  assert!(matches!(
    deployer.load_current(9, "probe").await,
    Err(DeployErr::Codec(_))
  ));

  // Restore clean pointer and verify magic/version/truncation/JSON tampering on stored manifest.
  obj
    .put(&ptr_key, &clean_ptr, PutCond::overwrite())
    .await
    .unwrap();
  let manifest_key =
    ObjKey::parse(&format!("worker/9/probe/@{}/manifest", deployed.etag_str())).unwrap();
  let clean_manifest = obj.get(&manifest_key).await.unwrap().data;
  assert_eq!(&clean_manifest[..4], &MANIFEST_MAGIC_VER);

  let mut bad_manifest_magic = clean_manifest.clone();
  bad_manifest_magic[0] = b'X';
  obj
    .put(&manifest_key, &bad_manifest_magic, PutCond::overwrite())
    .await
    .unwrap();
  assert!(matches!(
    deployer.load_current(9, "probe").await,
    Err(DeployErr::Codec(_))
  ));

  let mut bad_manifest_ver = clean_manifest.clone();
  bad_manifest_ver[3] ^= 0x01;
  obj
    .put(&manifest_key, &bad_manifest_ver, PutCond::overwrite())
    .await
    .unwrap();
  assert!(matches!(
    deployer.load_current(9, "probe").await,
    Err(DeployErr::Codec(_))
  ));

  let truncated_len = clean_manifest.len() / 2;
  obj
    .put(
      &manifest_key,
      &clean_manifest[..truncated_len],
      PutCond::overwrite(),
    )
    .await
    .unwrap();
  assert!(matches!(
    deployer.load_current(9, "probe").await,
    Err(DeployErr::Codec(_))
  ));

  obj
    .put(&manifest_key, br#"{"name":"probe"}"#, PutCond::overwrite())
    .await
    .unwrap();
  assert!(matches!(
    deployer.load_current(9, "probe").await,
    Err(DeployErr::Codec(_))
  ));
  obj
    .put(&manifest_key, &clean_manifest, PutCond::overwrite())
    .await
    .unwrap();

  // Corrupt magic header on pending job: recover rejects with DeployErr::Codec.
  let job_key = ObjKey::parse("worker/9/probe/jobs/bad_magic").unwrap();
  let mut job_bytes = DeployJob {
    etag: deployed.etag,
    entry: String::from("index.js"),
    created_sec: 1_700_000_001,
    target_rev: 2,
  }
  .encode_frame();
  assert_eq!(&job_bytes[..4], &JOB_MAGIC_VER);
  job_bytes[0] = b'X';
  obj
    .put(&job_key, &job_bytes, PutCond::overwrite())
    .await
    .unwrap();
  assert!(matches!(
    deployer.recover(9, "probe", 1_700_000_010).await,
    Err(DeployErr::Codec(_))
  ));
}

#[test]
fn strict_manifest_pointer_job_rejects_missing_extra_and_zero_etag() {
  #[derive(Debug, Clone, PartialEq, Eq, Default, Encode, Decode)]
  struct BundleManifestVNext {
    tenant_id: u64,
    name: String,
    entry: String,
    chunk_li: Vec<BundleChunk>,
    binding_li: Vec<BundleBinding>,
    bucket_li: Vec<BucketBundleBinding>,
    cron_li: Vec<String>,
    compat_date: String,
    compat_flag_li: Vec<String>,
    etag: [u8; 32],
    env_var_li: Vec<BundleEnvVar>,
    email_li: Vec<EmailBundleBinding>,
    secret_key_li: Vec<String>,
    valkey_binding_li: Vec<ValkeyBundleBinding>,
    schema_note: String,
  }

  let mut cur = build_rich_manifest(42, b"export default {};".to_vec());
  cur.etag = cur.compute_etag();
  let cur_frame = cur.encode_frame();
  assert_eq!(
    BundleManifest::decode_frame(&cur_frame).expect("round-trip decode"),
    cur
  );

  let vnext_body = cur_frame
    .strip_prefix(&MANIFEST_MAGIC_VER)
    .expect("manifest header");
  assert!(icode::decode::<BundleManifestVNext>(vnext_body).is_err());

  let future = BundleManifestVNext {
    tenant_id: cur.tenant_id,
    name: cur.name.clone(),
    entry: cur.entry.clone(),
    chunk_li: cur.chunk_li.clone(),
    binding_li: cur.binding_li.clone(),
    bucket_li: cur.bucket_li.clone(),
    cron_li: cur.cron_li.clone(),
    compat_date: cur.compat_date.clone(),
    compat_flag_li: cur.compat_flag_li.clone(),
    etag: cur.etag,
    env_var_li: cur.env_var_li.clone(),
    email_li: cur.email_li.clone(),
    secret_key_li: cur.secret_key_li.clone(),
    valkey_binding_li: cur.valkey_binding_li.clone(),
    schema_note: String::from("future-field"),
  };
  let mut future_frame = Vec::from(MANIFEST_MAGIC_VER);
  future_frame.extend_from_slice(&icode::encode(&future));
  assert!(matches!(
    BundleManifest::decode_frame(&future_frame),
    Err(DeployErr::Codec(_))
  ));

  let mut zero_manifest = cur.clone();
  zero_manifest.etag = [0_u8; 32];
  assert!(matches!(
    BundleManifest::decode_frame(&zero_manifest.encode_frame()),
    Err(DeployErr::InvalidManifest(_))
  ));

  #[derive(Debug, Clone, PartialEq, Eq, Default, Encode, Decode)]
  struct CurrentPointerVNext {
    etag: [u8; 32],
    entry: String,
    rev: u64,
    rollout_tag: String,
  }

  #[derive(Debug, Clone, PartialEq, Eq, Default, Encode, Decode)]
  struct DeployJobVNext {
    etag: [u8; 32],
    entry: String,
    created_sec: i64,
    target_rev: u64,
    operator: String,
  }

  let ptr = CurrentPointer {
    etag: cur.etag,
    entry: String::from("index.js"),
    rev: 9,
  };
  let ptr_frame = ptr.encode_frame();
  assert_eq!(
    CurrentPointer::decode_frame(&ptr_frame).expect("pointer round-trip"),
    ptr
  );
  let ptr_json_len = format!(
    r#"{{"etag":"{}","entry":"{}","rev":{}}}"#,
    cur.etag_str(),
    ptr.entry,
    ptr.rev
  )
  .len();
  assert!(
    ptr_frame.len() < ptr_json_len,
    "pointer frame {} bytes must be smaller than json {} bytes",
    ptr_frame.len(),
    ptr_json_len
  );
  assert!(
    icode::decode::<CurrentPointerVNext>(
      ptr_frame.strip_prefix(&POINTER_MAGIC_VER).expect("ptr hdr")
    )
    .is_err()
  );

  let zero_ptr = CurrentPointer {
    etag: [0_u8; 32],
    entry: String::from("index.js"),
    rev: 9,
  };
  assert!(matches!(
    CurrentPointer::decode_frame(&zero_ptr.encode_frame()),
    Err(DeployErr::InvalidManifest(_))
  ));

  let job = DeployJob {
    etag: cur.etag,
    entry: String::from("index.js"),
    created_sec: 1_700_000_000,
    target_rev: 10,
  };
  let job_frame = job.encode_frame();
  assert_eq!(
    DeployJob::decode_frame(&job_frame).expect("job round-trip"),
    job
  );
  let job_json_len = format!(
    r#"{{"etag":"{}","entry":"{}","created_sec":{},"target_rev":{}}}"#,
    cur.etag_str(),
    job.entry,
    job.created_sec,
    job.target_rev
  )
  .len();
  assert!(
    job_frame.len() < job_json_len,
    "job frame {} bytes must be smaller than json {} bytes",
    job_frame.len(),
    job_json_len
  );
  assert!(
    icode::decode::<DeployJobVNext>(job_frame.strip_prefix(&JOB_MAGIC_VER).expect("job hdr"))
      .is_err()
  );

  let zero_job = DeployJob {
    etag: [0_u8; 32],
    entry: String::from("index.js"),
    created_sec: 1_700_000_000,
    target_rev: 10,
  };
  assert!(matches!(
    DeployJob::decode_frame(&zero_job.encode_frame()),
    Err(DeployErr::InvalidManifest(_))
  ));

  // Truncated frames always reject with DeployErr::Codec.
  assert!(matches!(
    BundleManifest::decode_frame(&cur_frame[..3]),
    Err(DeployErr::Codec(_))
  ));
  assert!(matches!(
    CurrentPointer::decode_frame(&ptr_frame[..ptr_frame.len() - 1]),
    Err(DeployErr::Codec(_))
  ));
  assert!(matches!(
    DeployJob::decode_frame(&job_frame[..job_frame.len() - 1]),
    Err(DeployErr::Codec(_))
  ));
}

#[hio::test]
async fn interrupted_publish_repeats_three_rounds_without_switching_on_reopen() {
  let obj = MemObjStore::new();
  let cron = KvCronStore::new(MemKvStore::new());
  let deployer = WorkerDeployer::new(obj.clone(), cron.clone());

  let v0_bytes = b"export default { fetch() { return new Response('v0'); } };".to_vec();
  let mut v0 = BundleManifest {
    tenant_id: 11,
    name: String::from("svc"),
    entry: String::from("index.js"),
    chunk_li: vec![BundleChunk {
      path: String::from("index.js"),
      kind: ChunkKind::Esm,
      size: v0_bytes.len() as u64,
      crc32: chunk_crc32(&v0_bytes),
      encoding: ChunkEncoding::Identity,
    }],
    binding_li: Vec::new(),
    bucket_li: Vec::new(),
    cron_li: Vec::new(),
    compat_date: String::from(DEFAULT_COMPAT_DATE),
    compat_flag_li: Vec::new(),
    etag: [0_u8; 32],
    env_var_li: Vec::new(),
    email_li: Vec::new(),
    secret_key_li: Vec::new(),
    valkey_binding_li: Vec::new(),
  };
  v0.etag = v0.compute_etag();
  let deployed_v0 = deployer
    .deploy(
      v0,
      &[(String::from("index.js"), v0_bytes.clone())],
      1_700_000_000,
    )
    .await
    .unwrap();

  for round in 1_u8..=3 {
    let next_bytes =
      format!("export default {{ fetch() {{ return new Response('v{round}'); }} }};").into_bytes();
    let mut candidate = deployed_v0.clone();
    candidate.chunk_li[0].size = next_bytes.len() as u64;
    candidate.chunk_li[0].crc32 = chunk_crc32(&next_bytes);
    candidate.etag = candidate.compute_etag();
    assert_ne!(candidate.etag, deployed_v0.etag);

    // Failed deploy attempt never flips the pointer.
    let mismatch_err = deployer
      .deploy(
        candidate.clone(),
        &[(String::from("index.js"), v0_bytes.clone())],
        1_700_000_000 + i64::from(round),
      )
      .await;
    assert!(matches!(mismatch_err, Err(DeployErr::ChunkMismatch(_))));

    // Simulate pre-pointer-commit crash leaving staged chunk and manifest bytes.
    let base = format!("worker/11/svc/@{}", candidate.etag_str());
    let staged_chunk_key = ObjKey::parse(&format!("{base}/index.js")).unwrap();
    let staged_manifest_key = ObjKey::parse(&format!("{base}/manifest")).unwrap();
    obj
      .put(&staged_chunk_key, &next_bytes, PutCond::if_absent())
      .await
      .unwrap();
    let frame = candidate.encode_frame();
    let persisted = if round == 2 {
      &frame[..frame.len() / 2]
    } else {
      &frame
    };
    obj
      .put(&staged_manifest_key, persisted, PutCond::if_absent())
      .await
      .unwrap();

    let live = deployer.load_current(11, "svc").await.unwrap().unwrap();
    assert_eq!(live, deployed_v0, "round {round} must not switch pointer");

    let reopened = WorkerDeployer::new(obj.clone(), cron.clone());
    let recovered = reopened
      .recover(11, "svc", 1_700_000_100 + i64::from(round))
      .await
      .unwrap()
      .unwrap();
    assert_eq!(
      recovered, deployed_v0,
      "reopen round {round} recover changed"
    );
    let reloaded = reopened.load_current(11, "svc").await.unwrap().unwrap();
    assert_eq!(
      reloaded, deployed_v0,
      "reopen round {round} current changed"
    );
    assert_eq!(
      reopened
        .load_chunk(11, "svc", &deployed_v0.etag, "index.js")
        .await
        .unwrap(),
      v0_bytes
    );
  }
}

#[test]
fn chunk_codec_policy_reentrancy_and_threshold_fallback_roundtrip() {
  const ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";
  let mut state = 0x5EED_1234_u64;
  let mut mild_text: Vec<u8> = (0..800)
    .map(|_| {
      state = state
        .wrapping_mul(6_364_136_223_846_793_005)
        .wrapping_add(1_442_695_040_888_963_407);
      ALPHABET[((state >> 33) & 63) as usize]
    })
    .collect();
  let fragment = mild_text[..32].to_vec();
  mild_text[400..432].copy_from_slice(&fragment);
  mild_text[650..682].copy_from_slice(&fragment);

  let (mild_stored, mild_enc) = encode_chunk(&mild_text, ChunkKind::Text).unwrap();
  assert_eq!(mild_enc, ChunkEncoding::Identity);
  assert_eq!(mild_stored, mild_text);
  assert_eq!(decode_chunk(&mild_stored, mild_enc).unwrap(), mild_text);

  let repetitive = b"export const handler = () => new Response('ok');\n".repeat(48);
  let (lz4_stored, lz4_enc) = encode_chunk(&repetitive, ChunkKind::Esm).unwrap();
  assert_eq!(lz4_enc, ChunkEncoding::Lz4);
  assert!(lz4_stored.len().saturating_mul(10) <= repetitive.len().saturating_mul(9));
  assert_eq!(decode_chunk(&lz4_stored, lz4_enc).unwrap(), repetitive);

  // Re-entering the shared TLS codec rejects compressed encode/decode with CodecBusy,
  // while Identity/binary chunks never touch TLS.
  with_local_tier_codec(|_| {
    let busy_enc = encode_chunk(&repetitive, ChunkKind::Esm);
    assert!(matches!(busy_enc, Err(DeployErr::Codec(ref msg)) if msg.contains("busy")));

    let busy_dec = decode_chunk(&lz4_stored, ChunkEncoding::Lz4);
    assert!(matches!(busy_dec, Err(DeployErr::Codec(ref msg)) if msg.contains("busy")));

    let (bin_stored, bin_enc) = encode_chunk(&repetitive, ChunkKind::Data).unwrap();
    assert_eq!(bin_enc, ChunkEncoding::Identity);
    assert_eq!(bin_stored, repetitive);
    assert_eq!(decode_chunk(&bin_stored, bin_enc).unwrap(), repetitive);
    Ok(())
  })
  .unwrap();

  // After releasing TLS borrow, 3 repeated rounds succeed and reject tampered CRC frames.
  for round in 0..3_u8 {
    let mut input = repetitive.clone();
    input[0] = b'a' + round;
    let (stored, enc) = encode_chunk(&input, ChunkKind::Esm).unwrap();
    assert_eq!(enc, ChunkEncoding::Lz4);
    assert_eq!(decode_chunk(&stored, enc).unwrap(), input);

    let mut bad = stored;
    let mid = bad.len() / 2;
    bad[mid] ^= 0xff;
    assert!(matches!(
      decode_chunk(&bad, ChunkEncoding::Lz4),
      Err(DeployErr::Codec(_))
    ));
  }
}

#[hio::test]
async fn email_li_rejects_truncated_manifest_and_flows_to_deployer() {
  #[derive(Encode)]
  struct ManifestWithoutEmail(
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
  );

  let deployer = WorkerDeployer::new(MemObjStore::new(), KvCronStore::new(MemKvStore::new()));
  let payload = b"export default { async email() {} };".to_vec();
  let mut manifest = build_rich_manifest(17, payload.clone());
  let baseline_etag = manifest.compute_etag();
  let old = ManifestWithoutEmail(
    manifest.tenant_id,
    manifest.name.clone(),
    manifest.entry.clone(),
    manifest.chunk_li.clone(),
    manifest.binding_li.clone(),
    manifest.bucket_li.clone(),
    manifest.cron_li.clone(),
    manifest.compat_date.clone(),
    manifest.compat_flag_li.clone(),
    baseline_etag,
    manifest.env_var_li.clone(),
  );
  let mut old_frame = Vec::from(MANIFEST_MAGIC_VER);
  old_frame.extend_from_slice(&icode::encode(&old));
  assert!(matches!(
    BundleManifest::decode_frame(&old_frame),
    Err(DeployErr::Codec(_))
  ));

  manifest.email_li = vec![EmailBundleBinding {
    binding: String::from("EMAIL"),
    allow_domain_li: vec![String::from("Sender.Example.")],
    max_send_per_call: 3,
  }];
  assert_ne!(manifest.compute_etag(), baseline_etag);
  manifest.etag = manifest.compute_etag();

  let mut upload_li = Vec::with_capacity(manifest.chunk_li.len());
  upload_li.push((String::from("index.js"), payload));
  for idx in 1..10_usize {
    upload_li.push((
      format!("chunks/mod_{idx}.js"),
      format!("export const chunk_{idx} = {idx};").into_bytes(),
    ));
  }

  let deployed = deployer
    .deploy(manifest.clone(), &upload_li, 1_700_000_001)
    .await
    .expect("deploy with email_li");
  let path = FnPath::parse_single(
    TenantId::new(17).expect("tenant 17"),
    "edge_router",
    Some(&deployed.etag_str()),
  )
  .expect("fn path");
  let loaded = deployer.load_bundle(&path).await.expect("load bundle");
  assert_eq!(
    loaded.email_binding_li,
    vec![EmailBindingSpec {
      binding: Box::from("EMAIL"),
      allow_domain_li: vec![Box::from("sender.example")],
      max_send_per_call: 3,
    }]
  );

  // Reject empty binding, duplicate binding across db/email, and empty domain entries.
  let mut dup = manifest.clone();
  dup.email_li[0].binding = String::from("PRIMARY_DB");
  assert!(matches!(dup.validate(), Err(DeployErr::InvalidManifest(_))));

  let mut empty_dom = manifest;
  empty_dom.email_li[0].allow_domain_li = vec![String::from(" ")];
  assert!(matches!(
    empty_dom.validate(),
    Err(DeployErr::InvalidManifest(_))
  ));
}
