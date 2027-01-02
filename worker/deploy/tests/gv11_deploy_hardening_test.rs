//! Targeted regression tests for `GV11_27` (NUL rejection in manifest validation),
//! `GV11_29` (bounded `decode_chunk` against oversized LZ4 frame headers), and
//! `GV11_39` (`load_bundle_with_secret_keys` reading manifest once instead of N+1).

use std::{cell::Cell, error::Error as StdError, rc::Rc};

use anydb_cron_sched::KvCronStore;
use anydb_mock_kv::spi::MemKvStore;
use anydb_mock_obj::MemObjStore;
use anydb_spi_obj::{
  DeleteCond, ListPage, ListPageReq, ObjData, ObjKey, ObjMeta, ObjResult, ObjStore, PutCond,
  RangeSpec,
};
use anydb_spi_type::{Epoch, TenantId};
use anydb_spi_worker::{BundleLoader, FnPath};
use anydb_worker_deploy::{
  BundleChunk, BundleEnvVar, BundleManifest, ChunkEncoding, ChunkKind, DEFAULT_COMPAT_DATE,
  DeployErr, ValkeyBundleBinding, WorkerDeployer, chunk_crc32, decode_chunk, encode_chunk,
};
use crc32c_simd::crc32c;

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
  }
}

#[derive(Clone)]
struct CountingObjStore {
  inner: MemObjStore,
  get_cnt: Rc<Cell<usize>>,
}

impl ObjStore for CountingObjStore {
  async fn put(&self, key: &ObjKey, data: &[u8], cond: PutCond) -> ObjResult<ObjMeta> {
    self.inner.put(key, data, cond).await
  }

  async fn get(&self, key: &ObjKey) -> ObjResult<ObjData> {
    self.get_cnt.set(self.get_cnt.get() + 1);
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

  async fn fence_epoch(&self, scope: &str, epoch: Epoch) -> ObjResult<Epoch> {
    self.inner.fence_epoch(scope, epoch).await
  }

  async fn read_page(
    &self,
    req: anydb_spi_obj::ReadPageReq<'_>,
  ) -> ObjResult<anydb_spi_obj::ReadPage> {
    self.inner.read_page(req).await
  }

  async fn list_page(&self, req: &ListPageReq) -> ObjResult<ListPage> {
    self.inner.list_page(req).await
  }
}

#[test]
fn gv11_27_manifest_rejects_embedded_nul_in_valkey_prefix_and_env_vars() -> TestResult {
  let entry = b"export default {};";
  let mut bad_valkey = base_manifest(entry);
  bad_valkey.valkey_binding_li = vec![ValkeyBundleBinding {
    binding: String::from("CACHE"),
    db: 0,
    prefix: String::from("app:\0"),
    read_only: false,
    allow_script: false,
  }];
  assert!(matches!(
    bad_valkey.validate(),
    Err(DeployErr::InvalidManifest(_))
  ));

  let mut bad_env_val = base_manifest(entry);
  bad_env_val.env_var_li = vec![BundleEnvVar {
    key: String::from("API_CFG"),
    value: String::from("secret_tail\0rest"),
  }];
  let err = bad_env_val
    .validate()
    .err()
    .ok_or("env_var value with NUL must fail")?
    .to_string();
  assert!(!err.contains("secret_tail"));

  let mut bad_env_key = base_manifest(entry);
  bad_env_key.env_var_li = vec![BundleEnvVar {
    key: String::from("KEY\0X"),
    value: String::from("v"),
  }];
  assert!(matches!(
    bad_env_key.validate(),
    Err(DeployErr::InvalidManifest(_))
  ));
  Ok(())
}

#[test]
fn gv11_29_decode_chunk_rejects_oversized_lz4_header_and_size_mismatch_without_oom() -> TestResult {
  let sample = b"export const handler = () => new Response('ok');\n".repeat(48);
  let (mut crafted, enc) = encode_chunk(&sample, ChunkKind::Esm)?;
  assert_eq!(enc, ChunkEncoding::Lz4);

  // Overwrite the 4-byte LE raw_len inside the AnyFrame v1 payload (after the 24-byte header)
  // to claim 4_000_000_000 bytes and repair payload_crc + hdr_crc so only expected_len stops OOM.
  let huge_raw_len: u32 = 4_000_000_000;
  crafted[24..28].copy_from_slice(&huge_raw_len.to_le_bytes());
  let payload_crc = crc32c(&crafted[24..]);
  crafted[16..20].copy_from_slice(&payload_crc.to_le_bytes());
  let hdr_crc = crc32c(&crafted[..20]);
  crafted[20..24].copy_from_slice(&hdr_crc.to_le_bytes());

  assert!(matches!(
    decode_chunk(&crafted, ChunkEncoding::Lz4, sample.len() as u64),
    Err(DeployErr::ChunkMismatch(_))
  ));
  assert!(matches!(
    decode_chunk(&crafted, ChunkEncoding::Lz4, u64::from(huge_raw_len)),
    Err(DeployErr::ChunkMismatch(_))
  ));
  assert!(matches!(
    decode_chunk(b"abcd", ChunkEncoding::Identity, 10),
    Err(DeployErr::ChunkMismatch(_))
  ));
  Ok(())
}

#[hio::test]
async fn gv11_39_load_bundle_reads_manifest_once_for_multi_chunk_bundle() -> TestResult {
  let get_cnt = Rc::new(Cell::new(0));
  let obj = CountingObjStore {
    inner: MemObjStore::new(),
    get_cnt: Rc::clone(&get_cnt),
  };
  let deployer = WorkerDeployer::new(obj, KvCronStore::new(MemKvStore::new()));

  let mut chunks = Vec::new();
  let mut payloads = Vec::new();
  for i in 0..5_usize {
    let path = if i == 0 {
      String::from("index.js")
    } else {
      format!("chunks/m_{i}.js")
    };
    let body = format!("export const v_{i} = {i};").into_bytes();
    chunks.push(BundleChunk {
      path: path.clone(),
      kind: ChunkKind::Esm,
      size: body.len() as u64,
      crc32: chunk_crc32(&body),
      encoding: ChunkEncoding::Identity,
    });
    payloads.push((path, body));
  }
  let mut manifest = base_manifest(&[]);
  manifest.chunk_li = chunks;
  let deployed = deployer.deploy(manifest, &payloads, 1_700_000_000).await?;

  get_cnt.set(0);
  let path = FnPath::parse_single(
    TenantId::new(7).ok_or("tid")?,
    "ops",
    Some(&deployed.etag_str()),
  )?;
  let bundle = deployer.load_bundle(&path).await?;
  assert_eq!(bundle.chunk_li.len(), 5);
  // 1 manifest GET + 5 chunk GETs = 6 total (never 1 + 5*2 = 11).
  assert_eq!(get_cnt.get(), 6);
  Ok(())
}
