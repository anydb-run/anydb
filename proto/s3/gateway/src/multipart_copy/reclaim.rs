//! Bounded write-intent reclamation and orphan blob sweep (`GV7_58`).

use core::cell::{Cell, RefCell};

use anydb_obj_s3::key::write_intent_range;
use anydb_spi_kv::{
  CdcSource, KeyRange, KeyVersion, KvErr, KvStore, WriteCond, WriteItem, WriteOp,
};
use anydb_spi_obj::{DeleteCond, ObjErr, ObjStore, ObjStreamStore};

use super::{
  WriteIntentRecord, WriteIntentState, WriteIntentTarget, inflight_blob_active, put_intent_version,
  write_intent_key, writer_known_local_or_dropped,
};
use crate::{
  auth::now_ms,
  error::{S3ErrCode, S3Error, S3Result},
  meta::{BLOB_KIND_PART, MultipartPartRecord, S3Store, decode_cfg_exact},
  pack_ops::decode_packed_intent_pair,
  usage_quota::{S3QuotaLeaseSpi, S3UsageSink},
};

const WRITE_INTENT_SCAN_BATCH: usize = 256;
const WRITE_INTENT_MAX_PAGES_PER_ROUND: usize = 32;
const WRITE_INTENT_ARMED_GRACE_MS: u64 = 120_000;

async fn delete_intent_version<B: KvStore>(kv: &B, key: &[u8], ver: KeyVersion) -> S3Result<bool> {
  let fence = kv.shard_fence(key)?;
  let item = WriteItem {
    key: key.to_vec(),
    op: WriteOp::Delete,
    cond: WriteCond::IfVersion(ver),
  };
  match kv.write_batch(&[fence], &[item], None).await {
    Ok(_) => Ok(true),
    Err(KvErr::VersionMismatch | KvErr::KeyNotFound) => Ok(false),
    Err(err) => Err(err.into()),
  }
}

fn write_intent_revocable(rec: &WriteIntentRecord, local_writer: u64) -> bool {
  if inflight_blob_active(rec.writer_id, rec.coord.ver) {
    return false;
  }
  rec.state == WriteIntentState::Uncertain
    || rec.writer_id == local_writer
    || writer_known_local_or_dropped(rec.writer_id)
    || now_ms().saturating_sub(rec.created_ms) >= WRITE_INTENT_ARMED_GRACE_MS
}

impl<
  B: KvStore + CdcSource + Clone + 'static,
  O: ObjStore + ObjStreamStore + Clone + 'static,
  S: S3UsageSink + 'static,
  L: S3QuotaLeaseSpi + 'static,
> S3Store<B, O, S, L>
{
  /// Whether a live KV row still names the intent's blob.
  async fn blob_referenced(&self, rec: &WriteIntentRecord) -> S3Result<bool> {
    if rec.ref_key.is_empty() {
      if rec.state == WriteIntentState::Revoked
        && rec.target == WriteIntentTarget::RetiredBlob
        && rec.paired_key.is_empty()
      {
        return Ok(false);
      }
      log::warn!(
        "s3 write intent missing ref_key (target={:?}, state={:?}, ver={})",
        rec.target,
        rec.state,
        rec.coord.ver
      );
      return Err(S3Error::new(
        S3ErrCode::InternalError,
        "write intent missing required ref_key",
      ));
    }
    let Some(raw) = self.plane.store().get(&rec.ref_key, None, None).await? else {
      return Ok(false);
    };
    if rec.coord.kind != BLOB_KIND_PART {
      return Ok(true);
    }
    match decode_cfg_exact::<MultipartPartRecord>(&raw) {
      Ok(part) => Ok(part.blob_coord == Some(rec.coord)),
      Err(_) => Ok(true),
    }
  }

  /// Reclaims eligible write intents; each intent advances at most one step per call.
  pub async fn sweep_write_intents(&self) -> S3Result<usize> {
    self.sweep_write_intents_with_stop(&|| false).await
  }

  /// Applies one bounded, cooperatively cancellable write-intent reclamation round.
  pub(crate) async fn sweep_write_intents_with_stop<SFn: Fn() -> bool>(
    &self,
    should_stop: &SFn,
  ) -> S3Result<usize> {
    let kv = self.plane.store();
    let (base, end) = write_intent_range();
    let mut start = match &self.sweep_cursors.borrow()[2] {
      Some(saved) if saved > &base && saved.as_slice() < end.as_slice() => saved.clone(),
      _ => base,
    };
    let mut rem_pages = WRITE_INTENT_MAX_PAGES_PER_ROUND;
    let swept = Cell::new(0usize);
    let first_err: RefCell<Option<S3Error>> = RefCell::new(None);
    while start < end {
      self.sweep_cursors.borrow_mut()[2] = Some(start.clone());
      if should_stop() || rem_pages == 0 {
        return Ok(swept.get());
      }
      let pairs = kv
        .scan(
          &KeyRange::forward(start, end.clone(), WRITE_INTENT_SCAN_BATCH),
          None,
          None,
        )
        .await?;
      rem_pages -= 1;
      if pairs.is_empty() {
        break;
      }
      let batch_len = pairs.len();
      let mut last_key = Vec::new();
      for pair in pairs {
        if should_stop() {
          self.sweep_cursors.borrow_mut()[2] = Some(pair.key);
          return Ok(swept.get());
        }
        last_key = pair.key;
        match self.reclaim_write_intent(&last_key).await {
          Ok(true) => swept.set(swept.get() + 1),
          Ok(false) => {}
          Err(err) => {
            log::warn!("s3 write intent reclamation failed: {}", err.message());
            let mut slot = first_err.borrow_mut();
            if slot.is_none() {
              *slot = Some(err);
            }
          }
        }
      }
      if batch_len < WRITE_INTENT_SCAN_BATCH {
        break;
      }
      last_key.push(0);
      start = last_key;
    }
    self.sweep_cursors.borrow_mut()[2] = None;
    let done = swept.get();
    if !should_stop()
      && let Some(err) = first_err.into_inner()
    {
      return Err(err);
    }
    Ok(done)
  }

  async fn paired_intent_pending(&self, rec: &WriteIntentRecord) -> S3Result<bool> {
    if !matches!(
      rec.target,
      WriteIntentTarget::RetiredBlob | WriteIntentTarget::ReplacedPart
    ) || rec.paired_key.is_empty()
    {
      return Ok(false);
    }
    let Some(raw) = self.plane.store().get(&rec.paired_key, None, None).await? else {
      return Ok(false);
    };
    Ok(
      decode_cfg_exact::<WriteIntentRecord>(&raw).map_or(true, |paired| {
        !matches!(paired.state, WriteIntentState::Revoked)
      }),
    )
  }

  async fn reclaim_write_intent(&self, key: &[u8]) -> S3Result<bool> {
    let kv = self.plane.store();
    let Some(cur) = kv.get_versioned(key, None, None).await? else {
      return Ok(false);
    };
    let Ok(rec) = decode_cfg_exact::<WriteIntentRecord>(&cur.val) else {
      log::warn!("s3 preserving corrupt write intent row");
      return Err(S3Error::new(
        S3ErrCode::InternalError,
        "corrupt write intent record",
      ));
    };
    if write_intent_key(&rec.coord) != key {
      log::warn!("s3 preserving miskeyed write intent row");
      return Err(S3Error::new(
        S3ErrCode::InternalError,
        "miskeyed write intent record",
      ));
    }
    if rec.state != WriteIntentState::Revoked && rec.ref_key.is_empty() {
      log::warn!("s3 preserving write intent missing ref_key");
      return Err(S3Error::new(
        S3ErrCode::InternalError,
        "write intent missing required ref_key",
      ));
    }
    match rec.state {
      WriteIntentState::Revoked => self.finish_revoked_intent(key, &rec, cur.version).await,
      WriteIntentState::Armed | WriteIntentState::Uncertain => {
        if !write_intent_revocable(&rec, self.writer_id) || self.paired_intent_pending(&rec).await?
        {
          return Ok(false);
        }
        if self.blob_referenced(&rec).await? {
          return delete_intent_version(kv, key, cur.version).await;
        }
        let mut next = rec;
        next.state = WriteIntentState::Revoked;
        put_intent_version(kv, key, &next, cur.version).await
      }
    }
  }

  async fn finish_revoked_intent(
    &self,
    key: &[u8],
    rec: &WriteIntentRecord,
    ver: KeyVersion,
  ) -> S3Result<bool> {
    let kv = self.plane.store();
    if self.blob_referenced(rec).await? {
      return delete_intent_version(kv, key, ver).await;
    }
    if rec.target == WriteIntentTarget::NewBlob
      && let Some((pack_id, len)) = decode_packed_intent_pair(&rec.paired_key)
    {
      if !self.release_aborted_packed_needle(pack_id, len).await {
        return Ok(false);
      }
      return delete_intent_version(kv, key, ver).await;
    }
    let ok = rec.coord.to_obj_key()?;
    if let Err(err) = self.obj.delete(&ok, DeleteCond::any()).await
      && !matches!(err, ObjErr::NotFound)
    {
      return Err(err.into());
    }
    delete_intent_version(kv, key, ver).await
  }
}
