//! Atomic object-store bundle uploader, recoverable pointer swap, cron reconciler, and bundle loader.

use anydb_spi_cron::{CronAction, CronJobMeta, CronStore};
use anydb_spi_obj::{DeleteCond, ListPageReq, ObjErr, ObjKey, ObjStore, PutCond};
use anydb_spi_type::{Epoch, JobId, TenantId};
use anydb_spi_worker::{
  BucketBindingSpec, BundleLoader, DbBindingSpec, EmailBindingSpec, FnPath, ValkeyBindingSpec,
  WorkerBundle, WorkerChunk, WorkerErr, WorkerQuota, WorkerResult,
};
use cron_tick::CronExpr;
use ihash::{HashMap, HashMapExt, HashSet, HashSetExt, hash64};

use crate::{
  codec::{decode_chunk, encode_chunk},
  manifest::{
    BundleManifest, DEFAULT_COMPAT_DATE, DeployErr, DeployResult, JOB_MAGIC_VER, POINTER_MAGIC_VER,
    chunk_crc32, decode_etag, decode_frame, encode_etag, encode_frame,
  },
};

/// Active bundle pointer persisted at `worker/{tenant_id}/{name}/current`.
#[derive(Debug, Clone, PartialEq, Eq, Default, icode::Encode, icode::Decode)]
#[icode(default)]
pub struct CurrentPointer {
  /// Active 256-bit bundle ETag digest.
  pub etag: [u8; 32],
  /// Entry module relative path.
  pub entry: String,
  /// Monotonic fence revision.
  pub rev: u64,
}

impl CurrentPointer {
  /// Encodes this pointer with its fixed magic and version frame prefix.
  pub fn encode_frame(&self) -> Vec<u8> {
    encode_frame(POINTER_MAGIC_VER, self)
  }

  /// Decodes a framed binary pointer, rejecting invalid magic or version headers.
  pub fn decode_frame(raw: &[u8]) -> DeployResult<Self> {
    decode_frame(POINTER_MAGIC_VER, "current pointer", raw)
  }
}

/// Recoverable deploy marker persisted at `worker/{tenant_id}/{name}/jobs/{etag}`.
#[derive(Debug, Clone, PartialEq, Eq, Default, icode::Encode, icode::Decode)]
#[icode(default)]
pub struct DeployJob {
  /// Target 256-bit bundle ETag digest.
  pub etag: [u8; 32],
  /// Entry module relative path.
  pub entry: String,
  /// Creation timestamp in Unix seconds.
  pub created_sec: i64,
  /// Target pointer revision.
  pub target_rev: u64,
}

impl DeployJob {
  /// Encodes this job record with its fixed magic and version frame prefix.
  pub fn encode_frame(&self) -> Vec<u8> {
    encode_frame(JOB_MAGIC_VER, self)
  }

  /// Decodes a framed binary job record, rejecting invalid magic or version headers.
  pub fn decode_frame(raw: &[u8]) -> DeployResult<Self> {
    decode_frame(JOB_MAGIC_VER, "deploy job", raw)
  }
}

/// Deploys multi-chunk typed bundles into `ObjStore` and reconciles `CronStore`.
pub struct WorkerDeployer<O, C> {
  obj: O,
  cron: C,
}

impl<O: ObjStore, C: CronStore> WorkerDeployer<O, C> {
  /// Creates a deployer backed by object storage `obj` and cron storage `cron`.
  pub fn new(obj: O, cron: C) -> Self {
    Self { obj, cron }
  }

  /// Atomically uploads typed chunks, writes an immutable binary manifest, swaps `current`, and reconciles cron jobs.
  pub async fn deploy(
    &self,
    mut manifest: BundleManifest,
    chunk_data_li: &[(String, Vec<u8>)],
    now_sec: i64,
  ) -> DeployResult<BundleManifest> {
    if manifest.compat_date.trim().is_empty() {
      manifest.compat_date = String::from(DEFAULT_COMPAT_DATE);
    }
    manifest.validate()?;
    let mut data_map: HashMap<&str, &[u8]> = HashMap::new();
    for (path, bytes) in chunk_data_li {
      if data_map.insert(path.as_str(), bytes.as_slice()).is_some() {
        return Err(DeployErr::ChunkMismatch(
          format!("duplicate payload for chunk `{path}`").into(),
        ));
      }
    }
    if data_map.len() != manifest.chunk_li.len() {
      return Err(DeployErr::ChunkMismatch(Box::from(
        "chunk payload count does not match manifest",
      )));
    }

    let mut stored_li = Vec::with_capacity(manifest.chunk_li.len());
    for chunk in &mut manifest.chunk_li {
      let Some(bytes) = data_map.get(chunk.path.as_str()).copied() else {
        return Err(DeployErr::ChunkMismatch(
          format!("missing payload for chunk `{}`", chunk.path).into(),
        ));
      };
      let expected_len = usize::try_from(chunk.size).map_err(|_| {
        DeployErr::ChunkMismatch(format!("size mismatch for chunk `{}`", chunk.path).into())
      })?;
      if bytes.len() != expected_len {
        return Err(DeployErr::ChunkMismatch(
          format!("size mismatch for chunk `{}`", chunk.path).into(),
        ));
      }
      let actual_crc = chunk_crc32(bytes);
      if chunk.crc32 != 0 && actual_crc != chunk.crc32 {
        return Err(DeployErr::ChunkMismatch(
          format!("crc32 mismatch for chunk `{}`", chunk.path).into(),
        ));
      }
      chunk.crc32 = actual_crc;
      let (stored, encoding) = encode_chunk(bytes, chunk.kind)?;
      chunk.encoding = encoding;
      stored_li.push(stored);
    }

    manifest.etag = manifest.compute_etag();
    manifest.validate()?;
    let etag_s = manifest.etag_str();
    let base = format!("worker/{}/{}/@{etag_s}", manifest.tenant_id, manifest.name);

    // Immutable content-addressed chunk writes use IfAbsent and never overwrite existing bytes.
    for (chunk, stored) in manifest.chunk_li.iter().zip(stored_li.iter()) {
      let key = parse_key(&format!("{base}/{}", chunk.path))?;
      self.put_immutable(&key, stored).await?;
    }

    let manifest_bytes = manifest.encode_frame();
    let manifest_key = parse_key(&format!("{base}/manifest"))?;
    self.put_immutable(&manifest_key, &manifest_bytes).await?;

    let current_rev = self
      .load_current_pointer(manifest.tenant_id, &manifest.name)
      .await?
      .map_or(0, |ptr| ptr.rev);
    let target_rev = current_rev.saturating_add(1);

    // Persist a recoverable job record before the pointer flip so cron convergence can resume.
    let job = DeployJob {
      etag: manifest.etag,
      entry: manifest.entry.clone(),
      created_sec: now_sec,
      target_rev,
    };
    let job_key = self.job_key(manifest.tenant_id, &manifest.name, &etag_s)?;
    let job_bytes = job.encode_frame();
    self
      .obj
      .put(&job_key, &job_bytes, PutCond::overwrite())
      .await
      .map_err(|e| DeployErr::Obj(e.to_string().into()))?;

    let _ = self
      .swap_pointer(
        manifest.tenant_id,
        &manifest.name,
        manifest.etag,
        &manifest.entry,
        None,
      )
      .await?;
    self.reconcile_crons(&manifest, now_sec).await?;

    // If a concurrent deploy advanced the pointer, converge crons to the current version.
    if let Some(current) = self
      .load_current(manifest.tenant_id, &manifest.name)
      .await?
      && current.etag != manifest.etag
    {
      self.reconcile_crons(&current, now_sec).await?;
    }

    match self.obj.delete(&job_key, DeleteCond::any()).await {
      Ok(_) | Err(ObjErr::NotFound) => {}
      Err(err) => return Err(DeployErr::Obj(err.to_string().into())),
    }
    Ok(manifest)
  }

  /// Resumes interrupted deployments and ensures cron jobs match the current immutable pointer.
  pub async fn recover(
    &self,
    tenant_id: u64,
    name: &str,
    now_sec: i64,
  ) -> DeployResult<Option<BundleManifest>> {
    let job_prefix = format!("worker/{tenant_id}/{name}/jobs/");
    let mut job_meta_li = Vec::new();
    let mut start_after = None;
    loop {
      let page = self
        .obj
        .list_page(&ListPageReq {
          prefix: Box::from(job_prefix.as_str()),
          start_after: start_after.clone(),
          limit: 1024,
        })
        .await
        .map_err(|e| DeployErr::Obj(e.to_string().into()))?;
      if page.item_li.is_empty() {
        break;
      }
      let next_cursor = page.next_cursor;
      let truncated = page.truncated;
      job_meta_li.extend(page.item_li);
      if !truncated {
        break;
      }
      let Some(cursor) = next_cursor else {
        break;
      };
      if start_after.as_ref().is_some_and(|prev| cursor <= *prev) {
        return Err(DeployErr::Obj(Box::from(
          "list_page cursor did not advance",
        )));
      }
      start_after = Some(cursor);
    }
    if job_meta_li.is_empty() {
      return self.load_current(tenant_id, name).await;
    }

    let mut pending_li: Vec<DeployJob> = Vec::new();
    for meta in &job_meta_li {
      let obj_data = match self.obj.get(&meta.key).await {
        Ok(data) => data,
        Err(ObjErr::NotFound) => continue,
        Err(err) => return Err(DeployErr::Obj(err.to_string().into())),
      };
      let job = DeployJob::decode_frame(&obj_data.data)?;
      if job.etag == [0_u8; 32] {
        return Err(DeployErr::InvalidManifest(Box::from(
          "empty deploy job etag",
        )));
      }
      pending_li.push(job);
    }
    pending_li.sort_by(|a, b| {
      a.target_rev
        .cmp(&b.target_rev)
        .then_with(|| a.created_sec.cmp(&b.created_sec))
        .then_with(|| a.etag.cmp(&b.etag))
    });

    let current_ptr = self.load_current_pointer(tenant_id, name).await?;
    let cur_rev = current_ptr.as_ref().map_or(0, |ptr| ptr.rev);
    let current = if let Some(job) = pending_li.last()
      && (current_ptr.is_none() || job.target_rev > cur_rev)
    {
      let manifest = self
        .load_manifest_version(tenant_id, name, &job.etag)
        .await?;
      let expected_rev = if current_ptr.is_none() {
        job.target_rev.max(1)
      } else {
        job.target_rev
      };
      if self
        .swap_pointer(
          tenant_id,
          name,
          manifest.etag,
          &manifest.entry,
          Some(expected_rev),
        )
        .await?
      {
        Some(manifest)
      } else {
        self.load_current(tenant_id, name).await?
      }
    } else {
      self.load_current(tenant_id, name).await?
    };

    if let Some(ref cur) = current {
      self.reconcile_crons(cur, now_sec).await?;
    }

    // Delete pending job markers only after pointer swap and cron convergence succeed.
    for meta in job_meta_li {
      match self.obj.delete(&meta.key, DeleteCond::any()).await {
        Ok(_) | Err(ObjErr::NotFound) => {}
        Err(err) => return Err(DeployErr::Obj(err.to_string().into())),
      }
    }
    Ok(current)
  }

  async fn load_current_pointer(
    &self,
    tenant_id: u64,
    name: &str,
  ) -> DeployResult<Option<CurrentPointer>> {
    let pointer_key = parse_key(&format!("worker/{tenant_id}/{name}/current"))?;
    let raw_ptr = match self.obj.get(&pointer_key).await {
      Ok(bytes) => bytes,
      Err(ObjErr::NotFound) => return Ok(None),
      Err(e) => return Err(DeployErr::Obj(e.to_string().into())),
    };
    let ptr = CurrentPointer::decode_frame(&raw_ptr.data)?;
    if ptr.etag == [0_u8; 32] {
      return Err(DeployErr::InvalidManifest(Box::from(
        "empty current pointer etag",
      )));
    }
    Ok(Some(ptr))
  }

  /// Loads the currently active manifest for `(tenant_id, name)`.
  pub async fn load_current(
    &self,
    tenant_id: u64,
    name: &str,
  ) -> DeployResult<Option<BundleManifest>> {
    let Some(ptr) = self.load_current_pointer(tenant_id, name).await? else {
      return Ok(None);
    };
    Ok(Some(
      self
        .load_manifest_version(tenant_id, name, &ptr.etag)
        .await?,
    ))
  }

  /// Loads and verifies one logical chunk from an immutable bundle version.
  pub async fn load_chunk(
    &self,
    tenant_id: u64,
    name: &str,
    etag: &[u8; 32],
    rel_path: &str,
  ) -> DeployResult<Vec<u8>> {
    let manifest = self.load_manifest_version(tenant_id, name, etag).await?;
    let chunk = manifest
      .chunk_li
      .iter()
      .find(|chunk| chunk.path == rel_path)
      .ok_or_else(|| DeployErr::ChunkMismatch(format!("missing chunk `{rel_path}`").into()))?;
    let etag_s = encode_etag(etag);
    let raw_key = parse_key(&format!("worker/{tenant_id}/{name}/@{etag_s}/{rel_path}"))?;
    let stored = self
      .obj
      .get(&raw_key)
      .await
      .map_err(|e| DeployErr::Obj(e.to_string().into()))?;
    let data = decode_chunk(&stored.data, chunk.encoding)?;
    if data.len() as u64 != chunk.size {
      return Err(DeployErr::ChunkMismatch(
        format!("decoded size mismatch for chunk `{rel_path}`").into(),
      ));
    }
    if chunk_crc32(&data) != chunk.crc32 {
      return Err(DeployErr::ChunkMismatch(
        format!("digest mismatch for chunk `{rel_path}`").into(),
      ));
    }
    Ok(data)
  }

  async fn load_manifest_version(
    &self,
    tenant_id: u64,
    name: &str,
    etag: &[u8; 32],
  ) -> DeployResult<BundleManifest> {
    if *etag == [0_u8; 32] {
      return Err(DeployErr::InvalidManifest(Box::from("empty manifest etag")));
    }
    let etag_s = encode_etag(etag);
    let manifest_key = parse_key(&format!("worker/{tenant_id}/{name}/@{etag_s}/manifest"))?;
    let raw = self
      .obj
      .get(&manifest_key)
      .await
      .map_err(|e| DeployErr::Obj(e.to_string().into()))?;
    let mut manifest = BundleManifest::decode_frame(&raw.data)?;
    if manifest.tenant_id != tenant_id || manifest.name != name {
      return Err(DeployErr::InvalidManifest(
        format!("manifest identity mismatch for `{name}@{etag_s}`").into(),
      ));
    }
    if manifest.etag != *etag {
      return Err(DeployErr::InvalidManifest(Box::from(
        "manifest etag mismatch",
      )));
    }
    if manifest.compat_date.trim().is_empty() {
      manifest.compat_date = String::from(DEFAULT_COMPAT_DATE);
    }
    manifest.validate()?;
    Ok(manifest)
  }

  async fn put_immutable(&self, key: &ObjKey, data: &[u8]) -> DeployResult<()> {
    match self.obj.put(key, data, PutCond::if_absent()).await {
      Ok(_) => Ok(()),
      Err(ObjErr::AlreadyExists) => {
        let existing = self
          .obj
          .get(key)
          .await
          .map_err(|e| DeployErr::Obj(e.to_string().into()))?;
        if existing.data == data {
          Ok(())
        } else {
          Err(DeployErr::ChunkMismatch(
            format!("immutable object conflict at `{key}`").into(),
          ))
        }
      }
      Err(err) => Err(DeployErr::Obj(err.to_string().into())),
    }
  }

  async fn swap_pointer(
    &self,
    tenant_id: u64,
    name: &str,
    etag: [u8; 32],
    entry: &str,
    expected_rev: Option<u64>,
  ) -> DeployResult<bool> {
    let pointer_key = parse_key(&format!("worker/{tenant_id}/{name}/current"))?;
    let scope = format!("worker/{tenant_id}/{name}/current");
    let mut floor_rev = 0_u64;
    for _ in 0..16 {
      let rev = match self.obj.get(&pointer_key).await {
        Ok(raw) => CurrentPointer::decode_frame(&raw.data)?.rev,
        Err(ObjErr::NotFound) => 0,
        Err(err) => return Err(DeployErr::Obj(err.to_string().into())),
      };
      if let Some(target_rev) = expected_rev
        && rev >= target_rev
      {
        return Ok(false);
      }
      let next_rev = match expected_rev {
        Some(target_rev) => target_rev.max(rev.saturating_add(1)).max(floor_rev),
        None => rev.saturating_add(1).max(floor_rev),
      };
      let epoch = Epoch(next_rev);
      match self.obj.fence_epoch(&scope, epoch).await {
        Ok(_) => {}
        Err(ObjErr::StaleEpoch { expected, .. }) => {
          floor_rev = floor_rev.max(expected.0);
          continue;
        }
        Err(err) => return Err(DeployErr::Obj(err.to_string().into())),
      }
      let pointer = CurrentPointer {
        etag,
        entry: entry.to_owned(),
        rev: next_rev,
      };
      let pointer_bytes = pointer.encode_frame();
      match self
        .obj
        .put(
          &pointer_key,
          &pointer_bytes,
          PutCond::fence(scope.clone(), epoch),
        )
        .await
      {
        Ok(_) => return Ok(true),
        Err(ObjErr::StaleEpoch { expected, .. }) => {
          floor_rev = floor_rev.max(expected.0);
        }
        Err(err) => return Err(DeployErr::Obj(err.to_string().into())),
      }
    }
    Err(DeployErr::Obj(Box::from(
      "pointer swap contention exhausted",
    )))
  }

  fn job_key(&self, tenant_id: u64, name: &str, etag: &str) -> DeployResult<ObjKey> {
    parse_key(&format!("worker/{tenant_id}/{name}/jobs/{etag}"))
  }

  async fn reconcile_crons(&self, manifest: &BundleManifest, now_sec: i64) -> DeployResult<()> {
    let prefix = format!("worker:{}:", manifest.name);
    let tenant_id = TenantId::new(manifest.tenant_id)
      .ok_or_else(|| DeployErr::InvalidManifest(Box::from("tenant_id must be non-zero")))?;
    let mut target_li = Vec::with_capacity(manifest.cron_li.len());
    let mut target_id_set = HashSet::with_capacity(manifest.cron_li.len());
    let etag_s = manifest.etag_str();
    for (idx, expr_str) in manifest.cron_li.iter().enumerate() {
      let expr = CronExpr::parse(expr_str).map_err(|e| DeployErr::Cron(e.to_string().into()))?;
      let next_fire_sec = expr
        .next_fire_sec(now_sec, 0)
        .map_err(|e| DeployErr::Cron(e.to_string().into()))?;
      let job_id = JobId::new(stable_job_id(manifest.tenant_id, &manifest.name, idx))
        .ok_or_else(|| DeployErr::Cron(Box::from("invalid generated job_id")))?;
      let target = format!("{}/__scheduled@{etag_s}", manifest.name);
      target_id_set.insert(job_id);
      target_li.push(CronJobMeta {
        job_id,
        tenant_id,
        username: Box::from(""),
        name: format!("{prefix}{idx}").into_boxed_str(),
        expr: expr_str.clone().into_boxed_str(),
        tz_offset_sec: 0,
        action: CronAction::WorkerFn {
          target: target.into_boxed_str(),
          payload: Vec::new(),
        },
        enabled: true,
        next_fire_sec,
      });
    }
    for meta in target_li {
      self
        .cron
        .upsert_job(meta)
        .await
        .map_err(|e| DeployErr::Cron(e.to_string().into()))?;
    }
    let existing = self
      .cron
      .list_job(tenant_id)
      .await
      .map_err(|e| DeployErr::Cron(e.to_string().into()))?;
    for job in existing {
      if job.name.starts_with(&prefix) && !target_id_set.contains(&job.job_id) {
        let _ = self
          .cron
          .remove_job(tenant_id, job.job_id)
          .await
          .map_err(|e| DeployErr::Cron(e.to_string().into()))?;
      }
    }
    Ok(())
  }

  /// Loads one bundle alongside its declared `secret_key_li` metadata (`SO1_05`).
  pub async fn load_bundle_with_secret_keys(
    &self,
    path: &FnPath,
  ) -> WorkerResult<(WorkerBundle, Vec<String>)> {
    let version = path
      .version
      .as_deref()
      .ok_or_else(|| WorkerErr::InvalidPath(Box::from("bundle path missing immutable version")))?;
    let etag = decode_etag(version).map_err(|_| {
      WorkerErr::InvalidPath(format!("invalid immutable version `{version}`").into())
    })?;
    let manifest = self
      .load_manifest_version(path.tenant_id.get(), &path.module, &etag)
      .await
      .map_err(deploy_to_worker)?;
    let mut chunk_li = Vec::with_capacity(manifest.chunk_li.len());
    for chunk in &manifest.chunk_li {
      let data = self
        .load_chunk(path.tenant_id.get(), &path.module, &etag, &chunk.path)
        .await
        .map_err(deploy_to_worker)?;
      chunk_li.push(WorkerChunk {
        path: Box::from(chunk.path.as_str()),
        kind: chunk.kind.into(),
        data,
      });
    }
    if !chunk_li
      .iter()
      .any(|chunk| chunk.path.as_ref() == manifest.entry)
    {
      return Err(WorkerErr::Bundle(
        format!("entry `{}` missing from bundle chunks", manifest.entry).into(),
      ));
    }
    let tenant_id = TenantId::new(manifest.tenant_id)
      .ok_or_else(|| WorkerErr::InvalidPath(Box::from("zero tenant_id")))?;
    let secret_key_li = manifest.secret_key_li;
    let bundle = WorkerBundle {
      path: path.clone(),
      compat_date: Box::from(manifest.compat_date.as_str()),
      compat_flag_li: manifest
        .compat_flag_li
        .iter()
        .map(|flag| Box::from(flag.as_str()))
        .collect(),
      entry: Box::from(manifest.entry.as_str()),
      chunk_li,
      db_binding_li: manifest
        .binding_li
        .iter()
        .map(|bind| DbBindingSpec {
          binding: Box::from(bind.binding.as_str()),
          tenant_id,
          db_name: Box::from(bind.db_name.as_str()),
          read_only: bind.read_only,
        })
        .collect(),
      bucket_binding_li: manifest
        .bucket_li
        .iter()
        .map(|bucket| BucketBindingSpec {
          binding: Box::from(bucket.binding.as_str()),
          tenant_id,
          prefix: Box::from(bucket.prefix.as_str()),
          read_only: bucket.read_only,
          jurisdiction: Default::default(),
          location_hint: Default::default(),
          default_consistency: Default::default(),
        })
        .collect(),
      email_binding_li: manifest
        .email_li
        .iter()
        .map(|email| EmailBindingSpec {
          binding: Box::from(email.binding.as_str()),
          allow_domain_li: email
            .allow_domain_li
            .iter()
            .map(|dom| {
              Box::from(
                dom
                  .trim()
                  .trim_end_matches('.')
                  .to_ascii_lowercase()
                  .as_str(),
              )
            })
            .collect(),
          max_send_per_call: email.max_send_per_call,
        })
        .collect(),
      valkey_binding_li: manifest
        .valkey_binding_li
        .iter()
        .map(|vk| ValkeyBindingSpec {
          binding: Box::from(vk.binding.as_str()),
          tenant_id,
          db: vk.db,
          prefix: Box::from(vk.prefix.as_str()),
          read_only: vk.read_only,
          allow_script: vk.allow_script,
        })
        .collect(),
      env_var_li: manifest
        .env_var_li
        .iter()
        .map(|ev| (Box::from(ev.key.as_str()), Box::from(ev.value.as_str())))
        .collect(),
      quota: WorkerQuota::default(),
    };
    Ok((bundle, secret_key_li))
  }
}

impl<O: ObjStore, C: CronStore> BundleLoader for WorkerDeployer<O, C> {
  async fn load_bundle(&self, path: &FnPath) -> WorkerResult<WorkerBundle> {
    Ok(self.load_bundle_with_secret_keys(path).await?.0)
  }
}

fn deploy_to_worker(err: DeployErr) -> WorkerErr {
  match err {
    DeployErr::Obj(msg)
    | DeployErr::ChunkMismatch(msg)
    | DeployErr::Codec(msg)
    | DeployErr::InvalidManifest(msg) => WorkerErr::Bundle(msg),
    DeployErr::Cron(msg) => WorkerErr::InvalidState(msg),
  }
}

fn parse_key(raw: &str) -> DeployResult<ObjKey> {
  ObjKey::parse(raw).map_err(|e| DeployErr::InvalidManifest(e.to_string().into()))
}

fn stable_job_id(tenant_id: u64, name: &str, idx: usize) -> u64 {
  const DOMAIN: &[u8] = b"anydb.worker.cron.job_id.v1\0";
  let name_bytes = name.as_bytes();
  let mut buf = Vec::with_capacity(DOMAIN.len() + 8 + 4 + name_bytes.len() + 8);
  buf.extend_from_slice(DOMAIN);
  buf.extend_from_slice(&tenant_id.to_le_bytes());
  buf.extend_from_slice(&(name_bytes.len() as u32).to_le_bytes());
  buf.extend_from_slice(name_bytes);
  buf.extend_from_slice(&(idx as u64).to_le_bytes());
  (hash64(&buf) & ((1_u64 << 62) - 1)) | (1_u64 << 62)
}
