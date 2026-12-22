//! Atomic object-store bundle uploader and cron schedule reconciler.

use anydb_cron_spi::{CronAction, CronJobMeta, CronStore};
use anydb_obj_api::{ObjErr, ObjKey, ObjStore, PutMode};
use anydb_worker_spi::FnPath;
use cron_tick::CronExpr;
use ihash::{HashMap, HashMapExt};
use serde::{Deserialize, Serialize};

use crate::manifest::{BundleManifest, DeployErr, DeployResult, chunk_crc32_hex};

#[derive(Debug, Serialize, Deserialize)]
struct CurrentPointer {
  etag: String,
  entry: String,
}

/// Deploys multi-chunk ESM/Wasm bundles into `ObjStore` and reconciles `CronStore`.
pub struct WorkerDeployer<O, C> {
  obj: O,
  cron: C,
}

impl<O: ObjStore, C: CronStore> WorkerDeployer<O, C> {
  /// Creates a deployer backed by object storage `obj` and cron storage `cron`.
  pub fn new(obj: O, cron: C) -> Self {
    Self { obj, cron }
  }

  /// Atomically uploads all chunks, writes versioned manifest, swaps `current.json`, and reconciles cron jobs.
  pub async fn deploy(
    &self,
    mut manifest: BundleManifest,
    chunk_data_li: &[(String, Vec<u8>)],
    now_sec: i64,
  ) -> DeployResult<BundleManifest> {
    manifest.validate()?;
    let mut data_map: HashMap<&str, &[u8]> = HashMap::new();
    for (path, bytes) in chunk_data_li {
      data_map.insert(path.as_str(), bytes.as_slice());
    }
    if data_map.len() != manifest.chunk_li.len() {
      return Err(DeployErr::ChunkMismatch(Box::from(
        "chunk payload count does not match manifest",
      )));
    }
    for chunk in &manifest.chunk_li {
      let Some(bytes) = data_map.get(chunk.path.as_str()) else {
        return Err(DeployErr::ChunkMismatch(
          format!("missing payload for chunk `{}`", chunk.path).into(),
        ));
      };
      if bytes.len() != chunk.size {
        return Err(DeployErr::ChunkMismatch(
          format!("size mismatch for chunk `{}`", chunk.path).into(),
        ));
      }
      let actual_crc = chunk_crc32_hex(bytes);
      if !chunk.crc32.is_empty() && actual_crc != chunk.crc32 {
        return Err(DeployErr::ChunkMismatch(
          format!("crc32 mismatch for chunk `{}`", chunk.path).into(),
        ));
      }
    }

    manifest.etag = manifest.compute_etag();
    let base = format!(
      "worker/{}/{}/@{}",
      manifest.tenant_id, manifest.name, manifest.etag
    );

    // Upload immutable chunks before flipping current pointer.
    for chunk in &manifest.chunk_li {
      let bytes = data_map.get(chunk.path.as_str()).copied().unwrap_or(&[]);
      let key = parse_key(&format!("{base}/{}", chunk.path))?;
      self
        .obj
        .put(&key, bytes, PutMode::Overwrite)
        .await
        .map_err(|e| DeployErr::Obj(e.to_string().into()))?;
    }

    let manifest_json =
      sonic_rs::to_vec(&manifest).map_err(|e| DeployErr::Codec(e.to_string().into()))?;
    let manifest_key = parse_key(&format!("{base}/manifest.json"))?;
    self
      .obj
      .put(&manifest_key, &manifest_json, PutMode::Overwrite)
      .await
      .map_err(|e| DeployErr::Obj(e.to_string().into()))?;

    // Atomic pointer swap marks the new bundle version live.
    let pointer = CurrentPointer {
      etag: manifest.etag.clone(),
      entry: manifest.entry.clone(),
    };
    let pointer_json =
      sonic_rs::to_vec(&pointer).map_err(|e| DeployErr::Codec(e.to_string().into()))?;
    let pointer_key = parse_key(&format!(
      "worker/{}/{}/current.json",
      manifest.tenant_id, manifest.name
    ))?;
    self
      .obj
      .put(&pointer_key, &pointer_json, PutMode::Overwrite)
      .await
      .map_err(|e| DeployErr::Obj(e.to_string().into()))?;

    self.reconcile_crons(&manifest, now_sec).await?;
    Ok(manifest)
  }

  /// Loads the currently active manifest for `(tenant_id, name)`.
  pub async fn load_current(
    &self,
    tenant_id: u64,
    name: &str,
  ) -> DeployResult<Option<BundleManifest>> {
    let pointer_key = parse_key(&format!("worker/{tenant_id}/{name}/current.json"))?;
    let raw_ptr = match self.obj.get(&pointer_key).await {
      Ok(b) => b,
      Err(ObjErr::NotFound) => return Ok(None),
      Err(e) => return Err(DeployErr::Obj(e.to_string().into())),
    };
    let ptr: CurrentPointer =
      sonic_rs::from_slice(&raw_ptr).map_err(|e| DeployErr::Codec(e.to_string().into()))?;
    let manifest_key = parse_key(&format!(
      "worker/{tenant_id}/{name}/@{}/manifest.json",
      ptr.etag
    ))?;
    let raw_manifest = self
      .obj
      .get(&manifest_key)
      .await
      .map_err(|e| DeployErr::Obj(e.to_string().into()))?;
    let manifest: BundleManifest =
      sonic_rs::from_slice(&raw_manifest).map_err(|e| DeployErr::Codec(e.to_string().into()))?;
    Ok(Some(manifest))
  }

  /// Loads one chunk from an immutable bundle version.
  pub async fn load_chunk(
    &self,
    tenant_id: u64,
    name: &str,
    etag: &str,
    rel_path: &str,
  ) -> DeployResult<Vec<u8>> {
    let key = parse_key(&format!("worker/{tenant_id}/{name}/@{etag}/{rel_path}"))?;
    self
      .obj
      .get(&key)
      .await
      .map_err(|e| DeployErr::Obj(e.to_string().into()))
  }

  async fn reconcile_crons(&self, manifest: &BundleManifest, now_sec: i64) -> DeployResult<()> {
    let prefix = format!("worker:{}:", manifest.name);
    let existing = self
      .cron
      .list_jobs(manifest.tenant_id)
      .await
      .map_err(|e| DeployErr::Cron(e.to_string().into()))?;
    for job in existing {
      if job.name.starts_with(&prefix) {
        let _ = self
          .cron
          .remove_job(manifest.tenant_id, job.job_id)
          .await
          .map_err(|e| DeployErr::Cron(e.to_string().into()))?;
      }
    }
    for (idx, expr_str) in manifest.cron_li.iter().enumerate() {
      let expr = CronExpr::parse(expr_str).map_err(|e| DeployErr::Cron(e.to_string().into()))?;
      let next_fire_sec = expr
        .next_fire_sec(now_sec, 0)
        .map_err(|e| DeployErr::Cron(e.to_string().into()))?;
      let job_id = stable_job_id(manifest.tenant_id, &manifest.name, idx);
      let path = FnPath::parse_bundle(
        manifest.tenant_id,
        &manifest.name,
        &format!("{}/__scheduled", manifest.name),
        Some(&manifest.etag),
      )
      .map_err(|e| DeployErr::InvalidManifest(e.to_string().into()))?;
      self
        .cron
        .upsert_job(CronJobMeta {
          job_id,
          tenant_id: manifest.tenant_id,
          name: format!("{prefix}{idx}").into_boxed_str(),
          expr: expr_str.clone().into_boxed_str(),
          tz_offset_sec: 0,
          action: CronAction::WorkerFn {
            path,
            payload: Vec::new(),
          },
          enabled: true,
          next_fire_sec,
        })
        .await
        .map_err(|e| DeployErr::Cron(e.to_string().into()))?;
    }
    Ok(())
  }
}

fn parse_key(raw: &str) -> DeployResult<ObjKey> {
  ObjKey::parse(raw).map_err(|e| DeployErr::InvalidManifest(e.to_string().into()))
}

fn stable_job_id(tenant_id: u64, name: &str, idx: usize) -> u64 {
  let mut h = crc32fast::Hasher::new();
  h.update(&tenant_id.to_le_bytes());
  h.update(name.as_bytes());
  h.update(&(idx as u64).to_le_bytes());
  u64::from(h.finalize()) | (1_u64 << 62)
}
