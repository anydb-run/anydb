//! Resumable version-list lifecycle scan loops bounded per sweep round.

use anydb_spi_kv::{CdcSource, KeyRange, KvStore};
use anydb_spi_obj::{ObjStore, ObjStreamStore};

use super::{
  LIFECYCLE_SCAN_PAGE, UnversionedExpireReq, VersionedExpireReq,
  cursor::LifecycleScanCursor,
  exec::{DeleteNoncurrentReq, ExpireCurrentReq, ExpireSoleDmReq},
  is_current_expired, is_noncurrent_expired, wants_expired_dm_cleanup,
};
use crate::{
  bucket_cleanup::{consume_page_budget, has_page_budget},
  error::S3Result,
  meta::{
    S3Store, VersionListEntry, decode_cfg_exact, decode_version_list_parts,
    version_list_bucket_range,
  },
  usage_quota::{S3QuotaLeaseSpi, S3UsageSink},
};

struct ResumePoint {
  start: Vec<u8>,
  progress_key: Vec<u8>,
  prev_key: Option<String>,
  prev_hlc_ms: u64,
}

fn resume_point(bucket_id: u64, resume_key: Option<Vec<u8>>) -> ResumePoint {
  let (range_start, _) = version_list_bucket_range(bucket_id);
  let Some(raw) = resume_key.filter(|key| !key.is_empty()) else {
    return ResumePoint {
      start: range_start.clone(),
      progress_key: range_start,
      prev_key: None,
      prev_hlc_ms: 0,
    };
  };
  match decode_version_list_parts(&raw) {
    Some((_, key, hlc_ms, ..)) => {
      let progress_key = raw.clone();
      let mut start = raw;
      start.push(0);
      ResumePoint {
        start,
        progress_key,
        prev_key: Some(key),
        prev_hlc_ms: hlc_ms,
      }
    }
    None => ResumePoint {
      start: raw.clone(),
      progress_key: raw,
      prev_key: None,
      prev_hlc_ms: 0,
    },
  }
}

impl<
  B: KvStore + CdcSource + Clone + 'static,
  O: ObjStore + ObjStreamStore + Clone + 'static,
  S: S3UsageSink + 'static,
  L: S3QuotaLeaseSpi + 'static,
> S3Store<B, O, S, L>
{
  pub(super) async fn expire_unversioned_objects<SFn: Fn() -> bool>(
    &self,
    req: UnversionedExpireReq<'_, SFn>,
    resume_key: Option<Vec<u8>>,
    cursor: &mut LifecycleScanCursor,
  ) -> S3Result<usize> {
    let UnversionedExpireReq {
      bucket_id,
      owner,
      rules,
      eval_now_ms,
      should_stop,
      rem_pages,
    } = req;
    let kv = self.plane.store();
    let (_, end) = version_list_bucket_range(bucket_id);
    let resume = resume_point(bucket_id, resume_key);
    let mut start = resume.start;
    let mut progress_key = resume.progress_key;
    let mut prev_key = resume.prev_key;
    let mut expired = 0usize;
    let mut completed = false;
    loop {
      if start >= end {
        completed = true;
        break;
      }
      if should_stop() || !has_page_budget(rem_pages) {
        break;
      }
      let pairs = kv
        .scan(
          &KeyRange::forward(start.clone(), end.clone(), LIFECYCLE_SCAN_PAGE),
          None,
          None,
        )
        .await?;
      consume_page_budget(rem_pages);
      if pairs.is_empty() {
        completed = true;
        break;
      }
      let batch_len = pairs.len();
      let mut stopped = false;
      for pair in pairs {
        if should_stop() {
          stopped = true;
          break;
        }
        progress_key = pair.key.clone();
        let Some((row_bid, key, hlc_ms, _, seq)) = decode_version_list_parts(&pair.key) else {
          continue;
        };
        if row_bid != bucket_id || prev_key.as_deref() == Some(key.as_str()) {
          continue;
        }
        prev_key = Some(key.clone());
        let Ok(vlist) = decode_cfg_exact::<VersionListEntry>(&pair.val) else {
          continue;
        };
        if vlist.is_delete_marker() || !is_current_expired(rules, &key, hlc_ms, eval_now_ms) {
          continue;
        }
        if self
          .delete_expired_unversioned_key(bucket_id, owner, &key, seq, eval_now_ms)
          .await?
        {
          expired += 1;
        }
      }
      if stopped {
        break;
      }
      if batch_len < LIFECYCLE_SCAN_PAGE {
        completed = true;
        break;
      }
      let mut next_start = progress_key.clone();
      next_start.push(0);
      start = next_start;
    }
    if completed {
      cursor.finish_bucket(bucket_id);
    } else {
      cursor.pause_version(bucket_id, progress_key);
    }
    Ok(expired)
  }

  pub(super) async fn expire_versioned_entries<SFn: Fn() -> bool>(
    &self,
    req: VersionedExpireReq<'_, SFn>,
    resume_key: Option<Vec<u8>>,
    cursor: &mut LifecycleScanCursor,
  ) -> S3Result<usize> {
    let VersionedExpireReq {
      bucket_id,
      owner,
      versioning,
      rules,
      eval_now_ms,
      should_stop,
      rem_pages,
    } = req;
    let kv = self.plane.store();
    let (_, end) = version_list_bucket_range(bucket_id);
    let resume = resume_point(bucket_id, resume_key);
    let mut start = resume.start;
    let mut progress_key = resume.progress_key;
    let mut prev_key = resume.prev_key.unwrap_or_default();
    let mut newer_ts_ms = resume.prev_hlc_ms;
    let mut actions = 0usize;
    let mut completed = false;
    loop {
      if start >= end {
        completed = true;
        break;
      }
      if should_stop() || !has_page_budget(rem_pages) {
        break;
      }
      let pairs = kv
        .scan(
          &KeyRange::forward(start.clone(), end.clone(), LIFECYCLE_SCAN_PAGE),
          None,
          None,
        )
        .await?;
      consume_page_budget(rem_pages);
      if pairs.is_empty() {
        completed = true;
        break;
      }
      let batch_len = pairs.len();
      let mut stopped = false;
      for pair in pairs {
        if should_stop() {
          stopped = true;
          break;
        }
        progress_key = pair.key.clone();
        let Some((row_bid, key, hlc_ms, hlc_logical, seq)) = decode_version_list_parts(&pair.key)
        else {
          continue;
        };
        if row_bid != bucket_id {
          continue;
        }
        let Ok(vlist) = decode_cfg_exact::<VersionListEntry>(&pair.val) else {
          continue;
        };
        let is_latest = key != prev_key;
        let noncurrent_since = if is_latest { 0 } else { newer_ts_ms };
        prev_key = key.clone();
        newer_ts_ms = hlc_ms;

        if is_latest {
          if vlist.is_delete_marker() {
            if wants_expired_dm_cleanup(rules, &key)
              && self
                .expire_sole_delete_marker(ExpireSoleDmReq {
                  bucket_id,
                  key: &key,
                  hlc_ms,
                  hlc_logical,
                  seq,
                  is_null: vlist.is_null_version(),
                })
                .await?
            {
              actions += 1;
            }
          } else if is_current_expired(rules, &key, hlc_ms, eval_now_ms)
            && self
              .expire_current_with_delete_marker(ExpireCurrentReq {
                bucket_id,
                owner,
                versioning,
                key: &key,
                prev_hlc: hlc_ms,
                prev_logical: hlc_logical,
                expected_seq: seq,
                prev_is_null: vlist.is_null_version(),
                eval_now_ms,
              })
              .await?
          {
            actions += 1;
          }
        } else if is_noncurrent_expired(rules, &key, noncurrent_since, eval_now_ms)
          && self
            .delete_expired_noncurrent_version(DeleteNoncurrentReq {
              bucket_id,
              owner,
              key: &key,
              hlc_ms,
              hlc_logical,
              seq,
              is_null: vlist.is_null_version(),
              is_dm: vlist.is_delete_marker(),
              eval_now_ms,
            })
            .await?
        {
          actions += 1;
        }
      }
      if stopped {
        break;
      }
      if batch_len < LIFECYCLE_SCAN_PAGE {
        completed = true;
        break;
      }
      let mut next_start = progress_key.clone();
      next_start.push(0);
      start = next_start;
    }
    if completed {
      cursor.finish_bucket(bucket_id);
    } else {
      cursor.pause_version(bucket_id, progress_key);
    }
    Ok(actions)
  }
}
