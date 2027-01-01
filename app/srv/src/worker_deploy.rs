//! Worker bundle deployment service persisting immutable binary versions in KV and ObjStore.

use anydb_cron_sched::KvCronStore;
use anydb_spi_kv::KvStore;
use anydb_spi_obj::ObjStore;
use anydb_spi_worker::{BundleLoader, FnPath, WorkerBundle, WorkerResult};
use anydb_worker_deploy::{
  BucketBundleBinding, BundleBinding, BundleChunk, BundleEnvVar, BundleManifest, ChunkEncoding,
  ChunkKind, DEFAULT_COMPAT_DATE, EmailBundleBinding, ValkeyBundleBinding, WorkerDeployer,
  parse_chunk_encoding, parse_chunk_kind,
};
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

/// Environment variable entry in an external HTTP JSON deploy manifest.
#[derive(Deserialize)]
pub struct HttpBundleEnvVar {
  /// Environment variable name (e.g. `CERT_CONFIG`).
  pub key: String,
  /// Environment variable value.
  pub value: String,
}

/// In-process outbound email binding entry in an external HTTP JSON deploy manifest.
#[derive(Deserialize)]
pub struct HttpEmailBundleBinding {
  /// Environment variable name (e.g. `EMAIL`).
  pub binding: String,
  /// Allowed sender domains; empty denies every sender.
  #[serde(default)]
  pub allow_domain_li: Vec<String>,
  /// Maximum outbound messages accepted per invocation.
  #[serde(default)]
  pub max_send_per_call: u32,
}

/// In-process Valkey binding entry in an external HTTP JSON deploy manifest.
#[derive(Deserialize)]
pub struct HttpValkeyBundleBinding {
  /// Environment variable name (e.g. `VALKEY`).
  pub binding: String,
  /// Logical database index (`0..16`).
  #[serde(default)]
  pub db: u64,
  /// Optional key prefix enforced on every command.
  #[serde(default)]
  pub prefix: String,
  /// Whether mutations are forbidden.
  #[serde(default)]
  pub read_only: bool,
  /// Whether Lua scripting is allowed.
  #[serde(default)]
  pub allow_script: bool,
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
  /// Environment variables injected into `env.<KEY>`.
  #[serde(default)]
  pub env_var_li: Vec<HttpBundleEnvVar>,
  /// Email bindings injected into `env.<EMAIL>`.
  #[serde(default)]
  pub email_li: Vec<HttpEmailBundleBinding>,
  /// Secret variable key names resolved from encrypted `worker_secret` rows at runtime.
  #[serde(default)]
  pub secret_key_li: Vec<String>,
  /// In-process Valkey bindings injected into `env.<VALKEY>`.
  #[serde(default)]
  pub valkey_li: Vec<HttpValkeyBundleBinding>,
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
      env_var_li: self
        .env_var_li
        .into_iter()
        .map(|ev| BundleEnvVar {
          key: ev.key,
          value: ev.value,
        })
        .collect(),
      email_li: self
        .email_li
        .into_iter()
        .map(|email| EmailBundleBinding {
          binding: email.binding,
          allow_domain_li: email.allow_domain_li,
          max_send_per_call: email.max_send_per_call,
        })
        .collect(),
      secret_key_li: self.secret_key_li,
      valkey_binding_li: self
        .valkey_li
        .into_iter()
        .map(|vk| ValkeyBundleBinding {
          binding: vk.binding,
          db: vk.db,
          prefix: vk.prefix,
          read_only: vk.read_only,
          allow_script: vk.allow_script,
        })
        .collect(),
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
  byte_b64::decode_skip(raw.as_bytes(), |b| matches!(b, b'\r' | b'\n'))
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

  /// Loads one bundle alongside its declared `secret_key_li` metadata (`SO1_05`).
  pub async fn load_bundle_with_secret_keys(
    &self,
    path: &FnPath,
  ) -> WorkerResult<(WorkerBundle, Vec<String>)> {
    self.deployer.load_bundle_with_secret_keys(path).await
  }
}

impl<B: KvStore + Clone + 'static, O: ObjStore + Clone + 'static> BundleLoader
  for WorkerDeployService<B, O>
{
  async fn load_bundle(&self, path: &FnPath) -> WorkerResult<WorkerBundle> {
    self.deployer.load_bundle(path).await
  }
}
