//! Worker bundle deployment service persisting immutable versions in KV.

use anydb_cron_sched::KvCronStore;
use anydb_spi_kv::KvStore;
use anydb_spi_obj::ObjStore;
use anydb_spi_worker::{BundleLoader, FnPath, WorkerBundle, WorkerResult};
use anydb_worker_deploy::{BundleManifest, WorkerDeployer};
use serde::Deserialize;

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
  /// Bundle manifest.
  pub manifest: BundleManifest,
  /// Chunk payloads.
  pub chunk_li: Vec<DeployChunk>,
}

fn b64_decode(raw: &str) -> Result<Vec<u8>, String> {
  let mut out = Vec::with_capacity(raw.len() * 3 / 4);
  let mut acc = 0_u32;
  let mut bits = 0_u32;
  for ch in raw.bytes() {
    let value = match ch {
      b'A'..=b'Z' => ch - b'A',
      b'a'..=b'z' => ch - b'a' + 26,
      b'0'..=b'9' => ch - b'0' + 52,
      b'+' => 62,
      b'/' => 63,
      b'=' | b'\r' | b'\n' => continue,
      _ => return Err(String::from("invalid base64 chunk")),
    };
    acc = (acc << 6) | u32::from(value);
    bits += 6;
    if bits >= 8 {
      bits -= 8;
      out.push((acc >> bits) as u8);
    }
  }
  Ok(out)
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
    let mut chunk_data_li = Vec::with_capacity(req.chunk_li.len());
    for chunk in req.chunk_li {
      let data = b64_decode(&chunk.data_b64)?;
      chunk_data_li.push((chunk.path, data));
    }
    self
      .deployer
      .deploy(req.manifest, &chunk_data_li, now_sec)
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
