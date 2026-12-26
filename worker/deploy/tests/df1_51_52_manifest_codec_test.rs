//! Quantitative acceptance tests for DF1_51 (compact icode binary frames) and
//! DF1_52 (256-bit SHA-256 ETag and binary CRC32C chunk verification).

use anydb_cron_sched::KvCronStore;
use anydb_mock_kv::spi::MemKvStore;
use anydb_mock_obj::MemObjStore;
use anydb_spi_obj::{ObjKey, ObjStore, PutCond};
use anydb_worker_deploy::{
  BucketBundleBinding, BundleBinding, BundleChunk, BundleManifest, ChunkEncoding, ChunkKind,
  CurrentPointer, DEFAULT_COMPAT_DATE, DeployErr, DeployJob, JOB_MAGIC_VER, MANIFEST_MAGIC_VER,
  POINTER_MAGIC_VER, WorkerDeployer, chunk_crc32,
};
use icode::{Decode, Encode};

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
  let mut ptr_bytes = obj.get(&ptr_key).await.unwrap().data;
  assert_eq!(&ptr_bytes[..4], &POINTER_MAGIC_VER);
  ptr_bytes[3] ^= 0x01;
  obj
    .put(&ptr_key, &ptr_bytes, PutCond::overwrite())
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
fn icode_default_supports_trailing_field_evolution_for_manifest_pointer_and_job() {
  #[derive(Debug, Clone, PartialEq, Eq, Default, Encode, Decode)]
  #[icode(default)]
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
    schema_note: String,
  }

  let mut cur = build_rich_manifest(42, b"export default {};".to_vec());
  cur.etag = cur.compute_etag();
  let cur_frame = cur.encode_frame();
  let vnext_body = cur_frame
    .strip_prefix(&MANIFEST_MAGIC_VER)
    .expect("manifest header");
  let decoded_vnext: BundleManifestVNext =
    icode::decode(vnext_body).expect("decode old into vnext");
  assert_eq!(decoded_vnext.tenant_id, cur.tenant_id);
  assert_eq!(decoded_vnext.etag, cur.etag);
  assert!(decoded_vnext.schema_note.is_empty());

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
    schema_note: String::from("future-field"),
  };
  let mut future_frame = Vec::from(MANIFEST_MAGIC_VER);
  future_frame.extend_from_slice(&icode::encode(&future));
  let decoded_cur = BundleManifest::decode_frame(&future_frame).expect("decode vnext into current");
  assert_eq!(decoded_cur, cur);

  // Verify CurrentPointer and DeployJob binary frames decode with zero loss.
  let ptr = CurrentPointer {
    etag: cur.etag,
    entry: String::from("index.js"),
    rev: 9,
  };
  assert_eq!(
    CurrentPointer::decode_frame(&ptr.encode_frame()).expect("pointer round-trip"),
    ptr
  );
  let job = DeployJob {
    etag: cur.etag,
    entry: String::from("index.js"),
    created_sec: 1_700_000_000,
    target_rev: 10,
  };
  assert_eq!(
    DeployJob::decode_frame(&job.encode_frame()).expect("job round-trip"),
    job
  );
}
