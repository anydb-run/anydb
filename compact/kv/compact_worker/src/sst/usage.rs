//! Bottommost logical live-entry observer stripping MVCC trailers and historical versions.

use anydb_kv_compact_spi::CompactionsStore;
use anydb_kv_format::{EntryKind, FilterKeyDomain};
use anydb_spi_compact::{CompactResult, CompactionJob, SstId};
use anydb_spi_obj::{DEFAULT_CHUNK_BYTE, ObjStore};

use super::{
  CompactStreamCfg, MergeStream, PartBuildOpts, PartPrepare, StreamCtx, StreamCursor,
  resolve_input_sst_sizes, sst_obj_key,
};
use crate::{
  runner_exec::{ClockOverride, ObjRef, WorkerRetryingObj},
  tier::{TierSstReport, is_mvcc_delete_val, parse_mvcc_key_parts, parse_mvcc_live_val},
  usage_acc::{BottommostSpaceAcc, SpaceKeyClassifier, SpaceUsageDelta},
};

#[derive(Default)]
pub(crate) struct LiveUsageObserver {
  last_user_key: Vec<u8>,
  has_last: bool,
}

impl LiveUsageObserver {
  pub(crate) fn observe_entry<F: FnMut(&[u8], &[u8])>(
    &mut self,
    domain: FilterKeyDomain,
    key: &[u8],
    kind: EntryKind,
    val: &[u8],
    cb: &mut F,
  ) {
    if kind != EntryKind::Put {
      return;
    }
    if domain != FilterKeyDomain::UserKeyPrefix {
      cb(key, val);
      return;
    }
    if let Some((user_prefix, ..)) = parse_mvcc_key_parts(key) {
      let already_seen = self.has_last && self.last_user_key.as_slice() == user_prefix;
      if !already_seen {
        self.last_user_key.clear();
        self.last_user_key.extend_from_slice(user_prefix);
        self.has_last = true;
      }
      if already_seen || is_mvcc_delete_val(val) == Some(true) {
        return;
      }
      if let Some(logical_val) = parse_mvcc_live_val(val) {
        cb(user_prefix, logical_val);
      }
      return;
    }
    let already_seen = self.has_last && self.last_user_key.as_slice() == key;
    if !already_seen {
      self.last_user_key.clear();
      self.last_user_key.extend_from_slice(key);
      self.has_last = true;
      cb(key, val);
    }
  }
}

pub(crate) async fn observe_output_sst_usage<O: ObjStore, F: FnMut(&[u8], &[u8])>(
  store: &CompactionsStore<O>,
  sst_li: &[SstId],
  mut cb: F,
) -> CompactResult<()> {
  let obj = WorkerRetryingObj::new(ObjRef(store.inner()));
  let scope = store.scope();
  let mut observer = LiveUsageObserver::default();
  for &sst_id in sst_li {
    let obj_key = sst_obj_key(scope, sst_id)?;
    let (mut cursor, _) = StreamCursor::open(&obj, obj_key, None, None, None).await?;
    let domain = cursor.key_domain();
    while let (Some(entry), _) = cursor.next_entry(&obj).await? {
      observer.observe_entry(domain, &entry.key, entry.kind, &entry.val, &mut cb);
    }
  }
  Ok(())
}

/// Executes a streaming merge with explicit [`CompactStreamCfg`] and single-pass `O(1)`
/// bottommost [`BottommostSpaceAcc`] reporting.
pub async fn stream_compact_with_tier_and_usage<O, C, F>(
  store: &CompactionsStore<O>,
  job: &CompactionJob,
  cfg: CompactStreamCfg<'_>,
  classifier: &C,
  mut space_sink: F,
) -> CompactResult<Option<(Vec<u8>, TierSstReport)>>
where
  O: ObjStore,
  C: SpaceKeyClassifier,
  F: FnMut(SpaceUsageDelta),
{
  let ext = store.load_job_ext(job.id).await?;
  let can_drop_tombstones = ext.as_ref().is_some_and(|e| e.can_drop_tombstones);
  let input_level_li = ext
    .as_ref()
    .map_or(&[][..], |e| e.input_level_li.as_slice());
  let is_bottommost = job.target_level >= cfg.bottommost_level && can_drop_tombstones;
  let mvcc_safe_point_ts = ext
    .as_ref()
    .and_then(|meta| meta.mvcc_safe_point(store.epoch()));
  let input_size_li =
    resolve_input_sst_sizes(store.inner(), store.scope(), &job.input_sst_li).await?;
  let ctx = StreamCtx {
    job,
    worker_id: cfg.worker_id,
    bottommost_level: cfg.bottommost_level,
    can_drop_tombstones,
    mvcc_safe_point_ts,
    input_level_li,
    input_size_li: &input_size_li,
    heartbeat_ms: 0,
    clock_override: ClockOverride::default(),
    released: None,
    retry_cas: false,
    heartbeat_outputs: &[],
  };
  let Some(mut stream) = MergeStream::open(store, &ctx, cfg.key_range, None).await? else {
    return Ok(None);
  };
  let mut acc = BottommostSpaceAcc::new(classifier, &mut space_sink);
  let mut observe = |key: &[u8], val: &[u8]| acc.observe_live(key, val);
  let opts = PartBuildOpts {
    tier_spec: None,
    tier_cfg: cfg.tier_cfg,
    max_output_bytes: 0,
    hard_max_bytes: None,
  };
  let prep = stream
    .prepare_next_part(
      store,
      &ctx,
      opts,
      is_bottommost.then_some(&mut observe),
      DEFAULT_CHUNK_BYTE,
    )
    .await?;
  let mut state = match prep {
    PartPrepare::Aborted | PartPrepare::EmptyDone => {
      acc.finish();
      return Ok(None);
    }
    PartPrepare::Ready(s) => *s,
  };
  let mut bytes = Vec::new();
  while let Some(chunk) = state
    .next_chunk(
      &mut stream,
      store,
      &ctx,
      opts,
      is_bottommost.then_some(&mut observe),
    )
    .await?
  {
    bytes.extend_from_slice(&chunk);
  }
  acc.finish();
  Ok(Some((bytes, state.report)))
}
