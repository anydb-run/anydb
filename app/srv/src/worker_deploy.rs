//! Worker bundle deployment service persisting immutable binary versions in KV and ObjStore.

use std::borrow::Cow;

use anydb_cron_sched::KvCronStore;
use anydb_spi_kv::KvStore;
use anydb_spi_obj::ObjStore;
use anydb_spi_worker::{BundleLoader, FnPath, WorkerBundle, WorkerResult};
use anydb_worker_deploy::{
  BucketBundleBinding, BundleBinding, BundleChunk, BundleManifest, ChunkEncoding, ChunkKind,
  DEFAULT_COMPAT_DATE, WorkerDeployer, parse_chunk_encoding, parse_chunk_kind,
};
use base64::{Engine as _, engine::general_purpose::STANDARD};
use serde::Deserialize;

/// One chunk entry in an external HTTP JSON deploy manifest.
#[derive(Deserialize)]
pub struct HttpBundleChunk {
  /// Relative path inside the bundle.
  pub path: String,
  /// Optional explicit chunk media kind (`esm`, `wasm`, `text`, `data`, `json`).
  #[serde(default)]
  pub kind: Option<String>,
  /// Logical decompressed byte length of the chunk payload.
  pub size: u64,
  /// Optional expected CRC32C checksum (0 lets the deployer compute and store it).
  #[serde(default)]
  pub crc32c: u32,
  /// Optional storage encoding marker (`identity` or `lz4`).
  #[serde(default)]
  pub encoding: Option<String>,
}

/// In-process database binding entry in an external HTTP JSON deploy manifest.
#[derive(Deserialize)]
pub struct HttpBundleBinding {
  /// Environment variable name (e.g. `OPS`).
  pub binding: String,
  /// Logical database name inside the tenant namespace.
  pub db_name: String,
  /// Whether this binding is read-only.
  #[serde(default)]
  pub read_only: bool,
}

/// In-process bucket binding entry in an external HTTP JSON deploy manifest.
#[derive(Deserialize)]
pub struct HttpBucketBundleBinding {
  /// Environment variable name (e.g. `CERTS`).
  pub binding: String,
  /// Isolated key prefix inside the tenant object store namespace.
  pub prefix: String,
  /// Whether this binding forbids writes and deletes.
  #[serde(default)]
  pub read_only: bool,
}

/// External HTTP JSON worker bundle manifest converted at the service boundary.
#[derive(Deserialize)]
pub struct HttpBundleManifest {
  /// Owning tenant identifier.
  pub tenant_id: u64,
  /// Worker bundle name.
  pub name: String,
  /// Entry ESM module path relative to the bundle root.
  pub entry: String,
  /// Chunk metadata list.
  pub chunk_li: Vec<HttpBundleChunk>,
  /// Database bindings.
  #[serde(default)]
  pub binding_li: Vec<HttpBundleBinding>,
  /// Bucket bindings.
  #[serde(default)]
  pub bucket_li: Vec<HttpBucketBundleBinding>,
  /// Cron expressions.
  #[serde(default)]
  pub cron_li: Vec<String>,
  /// Compatibility date.
  #[serde(default)]
  pub compat_date: Option<String>,
  /// Compatibility flags.
  #[serde(default)]
  pub compat_flag_li: Vec<String>,
}

impl HttpBundleManifest {
  fn into_manifest(self) -> Result<BundleManifest, String> {
    let mut chunk_li = Vec::with_capacity(self.chunk_li.len());
    for chunk in self.chunk_li {
      let kind = match chunk.kind.as_deref() {
        Some(raw) => parse_chunk_kind(raw).ok_or_else(|| format!("unknown chunk kind `{raw}`"))?,
        None => ChunkKind::Data,
      };
      let encoding = match chunk.encoding.as_deref() {
        Some(raw) => {
          parse_chunk_encoding(raw).ok_or_else(|| format!("unknown chunk encoding `{raw}`"))?
        }
        None => ChunkEncoding::Identity,
      };
      chunk_li.push(BundleChunk {
        path: chunk.path,
        kind,
        size: chunk.size,
        crc32: chunk.crc32c,
        encoding,
      });
    }
    Ok(BundleManifest {
      tenant_id: self.tenant_id,
      name: self.name,
      entry: self.entry,
      chunk_li,
      binding_li: self
        .binding_li
        .into_iter()
        .map(|bind| BundleBinding {
          binding: bind.binding,
          db_name: bind.db_name,
          read_only: bind.read_only,
        })
        .collect(),
      bucket_li: self
        .bucket_li
        .into_iter()
        .map(|bucket| BucketBundleBinding {
          binding: bucket.binding,
          prefix: bucket.prefix,
          read_only: bucket.read_only,
        })
        .collect(),
      cron_li: self.cron_li,
      compat_date: self
        .compat_date
        .filter(|d| !d.trim().is_empty())
        .unwrap_or_else(|| String::from(DEFAULT_COMPAT_DATE)),
      compat_flag_li: self.compat_flag_li,
      etag: [0_u8; 32],
    })
  }
}

/// One base64 encoded chunk in a deploy request.
#[derive(Deserialize)]
pub struct DeployChunk {
  /// Relative path inside the bundle.
  pub path: String,
  /// Standard base64 encoded bytes.
  pub data_b64: String,
}

/// Deploy request body emitted by `ops/cf` tooling.
#[derive(Deserialize)]
pub struct WorkerDeployReq {
  /// External HTTP JSON bundle manifest.
  pub manifest: HttpBundleManifest,
  /// Chunk payloads.
  pub chunk_li: Vec<DeployChunk>,
}

fn decode_chunk_base64(raw: &str) -> Result<Vec<u8>, String> {
  let cleaned: Cow<'_, str> = if raw.contains(['\r', '\n']) {
    Cow::Owned(
      raw
        .chars()
        .filter(|&ch| !matches!(ch, '\r' | '\n'))
        .collect(),
    )
  } else {
    Cow::Borrowed(raw)
  };
  STANDARD
    .decode(cleaned.as_ref())
    .map_err(|err| format!("invalid base64 chunk: {err}"))
}

/// KV + ObjStore-backed worker deploy and manifest loader service.
pub struct WorkerDeployService<B: KvStore + Clone + 'static, O: ObjStore + Clone + 'static> {
  deployer: WorkerDeployer<O, KvCronStore<B>>,
}

impl<B: KvStore + Clone + 'static, O: ObjStore + Clone + 'static> WorkerDeployService<B, O> {
  /// Builds a deploy service from explicit KV and object backends.
  pub fn new(backend: B, obj: O) -> Self {
    let cron = KvCronStore::new(backend);
    Self {
      deployer: WorkerDeployer::new(obj, cron),
    }
  }

  /// Parses and persists one deploy request.
  pub async fn deploy_json(&self, body: &[u8], now_sec: i64) -> Result<BundleManifest, String> {
    let req: WorkerDeployReq =
      sonic_rs::from_slice(body).map_err(|err| format!("invalid deploy json: {err}"))?;
    let manifest = req.manifest.into_manifest()?;
    let mut chunk_data_li = Vec::with_capacity(req.chunk_li.len());
    for chunk in req.chunk_li {
      let data = decode_chunk_base64(&chunk.data_b64)?;
      chunk_data_li.push((chunk.path, data));
    }
    self
      .deployer
      .deploy(manifest, &chunk_data_li, now_sec)
      .await
      .map_err(|err| err.to_string())
  }

  /// Loads the current deployed manifest of `name` for `tenant_id`.
  pub async fn load_current(
    &self,
    tenant_id: u64,
    name: &str,
  ) -> Result<Option<BundleManifest>, String> {
    self
      .deployer
      .load_current(tenant_id, name)
      .await
      .map_err(|err| err.to_string())
  }
}

impl<B: KvStore + Clone + 'static, O: ObjStore + Clone + 'static> BundleLoader
  for WorkerDeployService<B, O>
{
  async fn load_bundle(&self, path: &FnPath) -> WorkerResult<WorkerBundle> {
    self.deployer.load_bundle(path).await
  }
}
