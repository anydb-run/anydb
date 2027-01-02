//! Persistent per-tenant worker cron JobId allocator and CAS-fenced `(idx -> JobId)` registry.

use anydb_spi_cron::{CronAction, CronJobMeta, CronStore};
use anydb_spi_obj::{DeleteCond, ObjErr, ObjKey, ObjStore, PutCond};
use anydb_spi_type::{JobId, TenantId};
use cron_tick::CronExpr;
use ihash::{HashSet, HashSetExt};

use crate::{
  deployer::CurrentPointer,
  manifest::{BundleManifest, DeployErr, DeployResult, decode_etag, decode_frame, encode_frame},
};

const CRON_SEQ_MAGIC_VER: [u8; 4] = *b"AWS\x01";
const CRON_MAP_MAGIC_VER: [u8; 4] = *b"AWC\x01";
const WORKER_JOB_ID_TAG: u64 = 1_u64 << 62;
const MAX_WORKER_JOB_SEQ: u64 = (1_u64 << 62) - 1;
const MAX_CAS_RETRIES: usize = 32;

#[derive(Debug, Clone, PartialEq, Eq, icode::Encode, icode::Decode)]
struct CronSeqState {
  next_seq: u64,
}

impl CronSeqState {
  fn encode_frame(&self) -> Vec<u8> {
    encode_frame(CRON_SEQ_MAGIC_VER, self)
  }

  fn decode_frame(raw: &[u8]) -> DeployResult<Self> {
    decode_frame(CRON_SEQ_MAGIC_VER, "cron sequence", raw)
  }
}

#[derive(Debug, Clone, PartialEq, Eq, icode::Encode, icode::Decode)]
struct WorkerCronMap {
  rev: u64,
  job_id_li: Vec<u64>,
}

impl WorkerCronMap {
  fn encode_frame(&self) -> Vec<u8> {
    encode_frame(CRON_MAP_MAGIC_VER, self)
  }

  fn decode_frame(raw: &[u8]) -> DeployResult<Self> {
    decode_frame(CRON_MAP_MAGIC_VER, "worker cron map", raw)
  }
}

fn parse_key(raw: &str) -> DeployResult<ObjKey> {
  ObjKey::parse(raw).map_err(|e| DeployErr::InvalidManifest(e.to_string().into()))
}

fn is_worker_scheduled_job(job: &CronJobMeta, worker_name: &str) -> bool {
  if (job.job_id.get() & WORKER_JOB_ID_TAG) == 0 {
    return false;
  }
  let CronAction::WorkerFn { target, .. } = &job.action else {
    return false;
  };
  let Some(after_name) = target.strip_prefix(worker_name) else {
    return false;
  };
  let Some(etag_s) = after_name.strip_prefix("/__scheduled@") else {
    return false;
  };
  decode_etag(etag_s).is_ok()
}

async fn current_pointer_matches<O: ObjStore>(
  obj: &O,
  tenant_id: u64,
  worker_name: &str,
  expected_etag: &[u8; 32],
) -> DeployResult<bool> {
  let ptr_key = parse_key(&format!("worker/{tenant_id}/{worker_name}/current"))?;
  match obj.get(&ptr_key).await {
    Ok(raw) => {
      let ptr = CurrentPointer::decode_frame(&raw.data)?;
      Ok(ptr.etag == *expected_etag)
    }
    Err(ObjErr::NotFound) => Ok(true),
    Err(err) => Err(DeployErr::Obj(err.to_string().into())),
  }
}

async fn load_cron_map<O: ObjStore>(
  obj: &O,
  map_key: &ObjKey,
) -> DeployResult<Option<(WorkerCronMap, u64)>> {
  match obj.get(map_key).await {
    Ok(raw) => Ok(Some((
      WorkerCronMap::decode_frame(&raw.data)?,
      raw.meta.version,
    ))),
    Err(ObjErr::NotFound) => Ok(None),
    Err(err) => Err(DeployErr::Obj(err.to_string().into())),
  }
}

async fn allocate_job_id<O: ObjStore>(
  obj: &O,
  tenant_id: u64,
  used_ids: &HashSet<u64>,
) -> DeployResult<u64> {
  let seq_key = parse_key(&format!("worker/{tenant_id}/cron_seq"))?;
  for _ in 0..MAX_CAS_RETRIES {
    let (mut seq, cond) = match obj.get(&seq_key).await {
      Ok(raw) => {
        let state = CronSeqState::decode_frame(&raw.data)?;
        (state.next_seq, PutCond::if_version(raw.meta.version))
      }
      Err(ObjErr::NotFound) => (0_u64, PutCond::if_absent()),
      Err(err) => return Err(DeployErr::Obj(err.to_string().into())),
    };
    let candidate = loop {
      seq = seq
        .checked_add(1)
        .filter(|next| *next <= MAX_WORKER_JOB_SEQ)
        .ok_or_else(|| DeployErr::Cron(Box::from("worker cron job_id space exhausted")))?;
      let raw_id = WORKER_JOB_ID_TAG | seq;
      if !used_ids.contains(&raw_id) {
        break raw_id;
      }
    };
    let payload = CronSeqState { next_seq: seq }.encode_frame();
    match obj.put(&seq_key, &payload, cond).await {
      Ok(_) => return Ok(candidate),
      Err(ObjErr::AlreadyExists | ObjErr::VersionConflict { .. }) => {}
      Err(err) => return Err(DeployErr::Obj(err.to_string().into())),
    }
  }
  Err(DeployErr::Obj(Box::from(
    "worker cron job_id allocation contention exhausted",
  )))
}

async fn claim_cron_map<O: ObjStore>(
  obj: &O,
  map_key: &ObjKey,
  tenant_id: u64,
  target_len: usize,
  used_ids: &mut HashSet<u64>,
) -> DeployResult<(Vec<u64>, u64, u64)> {
  for _ in 0..MAX_CAS_RETRIES {
    let existing = load_cron_map(obj, map_key).await?;
    let (mut job_id_li, prev_rev, cond) = match existing {
      Some((map, ver)) => (map.job_id_li, map.rev, PutCond::if_version(ver)),
      None => (Vec::new(), 0_u64, PutCond::if_absent()),
    };
    while job_id_li.len() < target_len {
      let id = allocate_job_id(obj, tenant_id, used_ids).await?;
      used_ids.insert(id);
      job_id_li.push(id);
    }
    let next_rev = prev_rev.saturating_add(1);
    let payload = WorkerCronMap {
      rev: next_rev,
      job_id_li: job_id_li.clone(),
    }
    .encode_frame();
    // Always advance the CAS version fence before upserting/removing jobs so
    // concurrent scale-up and scale-down reconcilers cannot share a version token.
    match obj.put(map_key, &payload, cond).await {
      Ok(meta) => return Ok((job_id_li, next_rev, meta.version)),
      Err(ObjErr::AlreadyExists | ObjErr::VersionConflict { .. }) => {}
      Err(err) => return Err(DeployErr::Obj(err.to_string().into())),
    }
  }
  Err(DeployErr::Obj(Box::from(
    "worker cron map update contention exhausted",
  )))
}

pub(crate) async fn reconcile_worker_crons<O: ObjStore, C: CronStore>(
  obj: &O,
  cron: &C,
  manifest: &BundleManifest,
  now_sec: i64,
) -> DeployResult<()> {
  let tenant_id = TenantId::new(manifest.tenant_id)
    .ok_or_else(|| DeployErr::InvalidManifest(Box::from("tenant_id must be non-zero")))?;
  let map_key = parse_key(&format!(
    "worker/{}/{}/cron_jobs",
    manifest.tenant_id, manifest.name
  ))?;

  let mut fire_secs = Vec::with_capacity(manifest.cron_li.len());
  for expr_str in &manifest.cron_li {
    let expr = CronExpr::parse(expr_str).map_err(|e| DeployErr::Cron(e.to_string().into()))?;
    let next_fire_sec = expr
      .next_fire_sec(now_sec, 0)
      .map_err(|e| DeployErr::Cron(e.to_string().into()))?;
    fire_secs.push(next_fire_sec);
  }

  let etag_s = manifest.etag_str();
  for _ in 0..MAX_CAS_RETRIES {
    if !current_pointer_matches(obj, manifest.tenant_id, &manifest.name, &manifest.etag).await? {
      return Ok(());
    }

    let existing = cron
      .list_job(tenant_id)
      .await
      .map_err(|e| DeployErr::Cron(e.to_string().into()))?;
    let has_worker_jobs = existing
      .iter()
      .any(|job| is_worker_scheduled_job(job, &manifest.name));
    if manifest.cron_li.is_empty()
      && !has_worker_jobs
      && load_cron_map(obj, &map_key).await?.is_none()
    {
      return Ok(());
    }

    let mut existing_ids = HashSet::with_capacity(existing.len());
    let mut used_ids = HashSet::with_capacity(existing.len());
    for job in &existing {
      existing_ids.insert(job.job_id);
      used_ids.insert(job.job_id.get());
    }

    let (job_id_li, claimed_rev, committed_ver) = claim_cron_map(
      obj,
      &map_key,
      manifest.tenant_id,
      manifest.cron_li.len(),
      &mut used_ids,
    )
    .await?;

    if !current_pointer_matches(obj, manifest.tenant_id, &manifest.name, &manifest.etag).await? {
      return Ok(());
    }

    let mut target_ids = HashSet::with_capacity(manifest.cron_li.len());
    for (idx, (expr_str, &next_fire_sec)) in manifest.cron_li.iter().zip(&fire_secs).enumerate() {
      let raw_id = job_id_li
        .get(idx)
        .copied()
        .ok_or_else(|| DeployErr::Cron(Box::from("missing allocated worker cron job_id")))?;
      let job_id =
        JobId::new(raw_id).ok_or_else(|| DeployErr::Cron(Box::from("invalid allocated job_id")))?;
      target_ids.insert(job_id);
      let target = format!("{}/__scheduled@{etag_s}", manifest.name);
      let meta = CronJobMeta {
        job_id,
        tenant_id,
        username: Box::from(""),
        name: format!("worker:{}:{idx}", manifest.name).into_boxed_str(),
        expr: expr_str.clone().into_boxed_str(),
        tz_offset_sec: 0,
        action: CronAction::WorkerFn {
          target: target.into_boxed_str(),
          payload: Vec::new(),
        },
        enabled: true,
        next_fire_sec,
      };
      cron
        .upsert_job(meta)
        .await
        .map_err(|e| DeployErr::Cron(e.to_string().into()))?;
    }

    let mut remove_ids = HashSet::new();
    for &obsolete_raw in &job_id_li[manifest.cron_li.len()..] {
      if let Some(job_id) = JobId::new(obsolete_raw)
        && existing_ids.contains(&job_id)
      {
        remove_ids.insert(job_id);
      }
    }
    for job in &existing {
      if is_worker_scheduled_job(job, &manifest.name) && !target_ids.contains(&job.job_id) {
        remove_ids.insert(job.job_id);
      }
    }
    for job_id in remove_ids {
      cron
        .remove_job(tenant_id, job_id)
        .await
        .map(|_| ())
        .map_err(|e| DeployErr::Cron(e.to_string().into()))?;
    }

    // Finalize under the claimed CAS version so any concurrent scale-up/scale-down
    // forces a re-reconciliation against the authoritative pointer instead of leaving orphans.
    if manifest.cron_li.is_empty() {
      match obj
        .delete(&map_key, DeleteCond::if_version(committed_ver))
        .await
      {
        Ok(true) => return Ok(()),
        Ok(false) | Err(ObjErr::NotFound) => continue,
        Err(err) => return Err(DeployErr::Obj(err.to_string().into())),
      }
    } else {
      let finalized = WorkerCronMap {
        rev: claimed_rev.saturating_add(1),
        job_id_li: job_id_li[..manifest.cron_li.len()].to_vec(),
      };
      match obj
        .put(
          &map_key,
          &finalized.encode_frame(),
          PutCond::if_version(committed_ver),
        )
        .await
      {
        Ok(_) => return Ok(()),
        Err(ObjErr::VersionConflict { .. } | ObjErr::AlreadyExists) => continue,
        Err(err) => return Err(DeployErr::Obj(err.to_string().into())),
      }
    }
  }

  Err(DeployErr::Obj(Box::from(
    "worker cron reconcile contention exhausted",
  )))
}
