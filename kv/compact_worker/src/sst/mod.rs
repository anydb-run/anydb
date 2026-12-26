//! Unified `anydb_kv_format` SST streaming reader and k-way merge stream.

mod cursor;

use core::{
  cell::Cell,
  cmp::{Ordering, Reverse},
};
use std::collections::BinaryHeap;

use anydb_kv_compact_spi::{CompactionRange, CompactionsStore, JobTierSpec, map_obj_err};
use anydb_kv_format::{BlockEntry, EntryKind, FilterKeyDomain, SstBuilder};
use anydb_spi_compact::{CompactErr, CompactProgress, CompactResult, CompactionJob, SstId};
use anydb_spi_obj::{ObjKey, ObjStore};
use anydb_spi_type::tso_to_hlc_u64;
use cursor::StreamCursor;
pub(crate) use cursor::resolve_input_sst_sizes;

use crate::{
  runner_exec::{ObjRef, WorkerRetryingObj, heartbeat_cas, job_mono_ms, job_wall_ms},
  tier::{TierCompactCfg, TierSstReport, build_sst_builder_with_domain},
  usage_acc::{BottommostSpaceAcc, SpaceKeyClassifier, SpaceUsageDelta},
};

const MVCC_TS_TRAILER_LEN: usize = 12;

/// Builds the canonical object storage key for one SST ID under `scope`.
///
/// Aligns numeric or `shard/`/`shard:` scoped shards with `kv/lsm`'s canonical
/// `shard/<shard>/sst/<id:020>` layout.
pub fn sst_obj_key(scope: &str, id: SstId) -> CompactResult<ObjKey> {
  let seg = scope
    .strip_prefix("shard/")
    .or_else(|| scope.strip_prefix("shard:"))
    .map_or(scope, |s| s);
  ObjKey::parse(&format!("shard/{seg}/sst/{:020}", id.0)).map_err(map_obj_err)
}

type MvccKeyParts<'a> = (&'a [u8], u64, u32);

fn parse_mvcc_key_parts(key: &[u8]) -> Option<MvccKeyParts<'_>> {
  if key.len() < 2 + MVCC_TS_TRAILER_LEN || (key[0] == 0x00 && matches!(key[1], 0x01 | 0x02)) {
    return None;
  }
  let user_prefix = &key[..key.len() - MVCC_TS_TRAILER_LEN];
  let mut idx = 0_usize;
  while idx < user_prefix.len() {
    if user_prefix[idx] == 0x00 {
      match user_prefix.get(idx + 1).copied()? {
        0x00 if idx + 2 == user_prefix.len() => {
          let trailer = &key[user_prefix.len()..];
          let (ms_arr, log_arr) = (
            <[u8; 8]>::try_from(trailer.get(..8)?).ok()?,
            <[u8; 4]>::try_from(trailer.get(8..12)?).ok()?,
          );
          return Some((
            user_prefix,
            !u64::from_be_bytes(ms_arr),
            !u32::from_be_bytes(log_arr),
          ));
        }
        0xFF => idx += 2,
        _ => return None,
      }
    } else {
      idx += 1;
    }
  }
  None
}

fn is_mvcc_delete_val(val: &[u8]) -> Option<bool> {
  match val.split_first()? {
    (&0, []) => Some(true),
    (&2, [_]) => Some(true),
    (&1, _) => Some(false),
    (&3, [_, ..]) => Some(false),
    _ => None,
  }
}

#[derive(Default)]
struct MvccFoldState {
  safe_point: Option<(u64, u32)>,
  cur_user_prefix: Vec<u8>,
  seen_floor_anchor: bool,
}

impl MvccFoldState {
  fn new(safe_point_ts: Option<u64>) -> Self {
    let safe_point = safe_point_ts.map(|ts| {
      let hlc = tso_to_hlc_u64(ts);
      (hlc.physical_ms, hlc.logical)
    });
    Self {
      safe_point,
      cur_user_prefix: Vec::new(),
      seen_floor_anchor: false,
    }
  }

  fn should_drop(&mut self, key: &[u8], kind: EntryKind, val: &[u8]) -> bool {
    let Some((sp_ms, sp_log)) = self.safe_point else {
      return false;
    };
    if kind != EntryKind::Put {
      return false;
    }
    let Some((user_prefix, ts_ms, ts_log)) = parse_mvcc_key_parts(key) else {
      self.cur_user_prefix.clear();
      self.seen_floor_anchor = false;
      return false;
    };
    let Some(is_del) = is_mvcc_delete_val(val) else {
      return false;
    };
    if self.cur_user_prefix.as_slice() != user_prefix {
      self.cur_user_prefix.clear();
      self.cur_user_prefix.extend_from_slice(user_prefix);
      self.seen_floor_anchor = false;
    }
    match (ts_ms, ts_log).cmp(&(sp_ms, sp_log)) {
      Ordering::Greater => false,
      Ordering::Equal => {
        self.seen_floor_anchor = true;
        false
      }
      Ordering::Less => {
        if self.seen_floor_anchor {
          return true;
        }
        self.seen_floor_anchor = true;
        is_del
      }
    }
  }
}

/// Options controlling one output SST build pass in [`MergeStream::next_part`].
pub(crate) struct PartBuildOpts<'a> {
  pub(crate) tier_spec: Option<&'a JobTierSpec>,
  pub(crate) tier_cfg: Option<&'a TierCompactCfg>,
  pub(crate) max_output_bytes: u64,
}

/// Configuration for [`stream_compact_with_tier_and_usage`].
#[derive(Debug, Clone, Copy)]
pub struct CompactStreamCfg<'a> {
  /// Stable worker identifier recorded on heartbeats if enabled.
  pub worker_id: &'a str,
  /// Bottommost LSM level at or above which tombstones are dropped and space stock accounted.
  pub bottommost_level: u8,
  /// Optional tiered compression/block/filter configuration.
  pub tier_cfg: Option<&'a TierCompactCfg>,
  /// Optional half-open key range filter.
  pub key_range: Option<&'a CompactionRange>,
}

/// Four-byte format magic shared with `anydb_kv_format` (`ASST`).
pub const SST_MAGIC: [u8; 4] = anydb_kv_format::SST_MAGIC;
/// Supported SST binary format version shared with `anydb_kv_format`.
pub const SST_VER: u16 = anydb_kv_format::FORMAT_VER;

fn map_fmt_err(err: anydb_kv_format::FormatErr) -> CompactErr {
  CompactErr::Internal(err.to_string().into())
}

#[derive(Eq, PartialEq)]
struct MergeHeapItem {
  entry: BlockEntry,
  rank: usize,
}

impl Ord for MergeHeapItem {
  fn cmp(&self, other: &Self) -> Ordering {
    other
      .entry
      .key
      .cmp(&self.entry.key)
      .then_with(|| self.rank.cmp(&other.rank))
  }
}

impl PartialOrd for MergeHeapItem {
  fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
    Some(self.cmp(other))
  }
}

/// Outcome of streaming one output SST partition from [`MergeStream::next_part`].
pub(crate) enum PartOutcome {
  /// Execution was interrupted by worker release/drain.
  Aborted,
  /// Remaining stream produced no live entries (`EOF`).
  EmptyDone,
  /// Built one finished SST partition (`done == true` when input stream reached EOF).
  Part {
    bytes: Vec<u8>,
    last_key: Vec<u8>,
    report: TierSstReport,
    done: bool,
  },
}

pub(crate) struct StreamCtx<'a> {
  pub(crate) job: &'a CompactionJob,
  pub(crate) worker_id: &'a str,
  pub(crate) bottommost_level: u8,
  pub(crate) can_drop_tombstones: bool,
  pub(crate) mvcc_safe_point_ts: Option<u64>,
  pub(crate) input_level_li: &'a [(u8, SstId)],
  pub(crate) input_size_li: &'a [(SstId, u64)],
  pub(crate) heartbeat_ms: u64,
  pub(crate) clock_override: Option<u64>,
  pub(crate) released: Option<&'a Cell<bool>>,
  pub(crate) retry_cas: bool,
  pub(crate) heartbeat_outputs: &'a [SstId],
}

/// Stateful k-way streaming SST merger supporting bounded key ranges, resume cursors,
/// incremental part splitting, tiered builders, and bottommost space accounting.
pub(crate) struct MergeStream {
  cursors: Vec<StreamCursor>,
  heap: BinaryHeap<MergeHeapItem>,
  total_input_bytes: u64,
  bytes_done: u64,
  last_key: Option<Vec<u8>>,
  last_hb_mono_ms: u64,
  range: CompactionRange,
  resume_after: Option<Vec<u8>>,
  drop_tombstone: bool,
  inherited_key_domain: FilterKeyDomain,
  mvcc_fold: MvccFoldState,
}

impl MergeStream {
  pub(crate) async fn open<O: ObjStore>(
    store: &CompactionsStore<O>,
    ctx: &StreamCtx<'_>,
    range: Option<&CompactionRange>,
    resume_after: Option<&[u8]>,
  ) -> CompactResult<Option<Self>> {
    if ctx.job.input_sst_li.is_empty() {
      return Err(CompactErr::InvalidInput(
        "input_sst_li must not be empty".into(),
      ));
    }
    let obj = WorkerRetryingObj::new(ObjRef(store.inner()));
    let scope = store.scope();
    let mut level_map = ihash::HashMap::default();
    level_map.reserve(ctx.input_level_li.len());
    for &(lvl, sid) in ctx.input_level_li {
      if level_map.insert(sid, lvl).is_some() {
        let msg = format!("duplicate sst_id {} in input_level_li", sid.0);
        return Err(CompactErr::InvalidInput(msg.into()));
      }
    }

    let mut ordered_inputs = Vec::with_capacity(ctx.job.input_sst_li.len());
    let mut seen_inputs = ihash::HashSet::default();
    seen_inputs.reserve(ctx.job.input_sst_li.len());
    for (orig_idx, &id) in ctx.job.input_sst_li.iter().enumerate() {
      if !seen_inputs.insert(id) {
        let msg = format!("duplicate sst_id {} in input_sst_li", id.0);
        return Err(CompactErr::InvalidInput(msg.into()));
      }
      let lvl = if ctx.job.input_sst_li.len() == 1 && ctx.input_level_li.is_empty() {
        0
      } else if let Some(&lvl) = level_map.get(&id) {
        lvl
      } else {
        let msg = format!("missing authoritative level for input SST {}", id.0);
        return Err(CompactErr::InvalidInput(msg.into()));
      };
      ordered_inputs.push((orig_idx, lvl, id));
    }
    if !ctx.input_level_li.is_empty() && level_map.len() != ctx.job.input_sst_li.len() {
      return Err(CompactErr::InvalidInput(
        "input_level_li contains unknown sst_id".into(),
      ));
    }
    // Canonical precedence from oldest (rank 0) to newest (highest rank): (level DESC, sst_id ASC).
    ordered_inputs.sort_by_key(|a| (Reverse(a.1), a.2, a.0));

    let mut cursors = Vec::with_capacity(ordered_inputs.len());
    let mut total_input_bytes = 0_u64;

    for &(_, _, sst_id) in &ordered_inputs {
      if ctx.released.is_some_and(Cell::get) {
        return Ok(None);
      }
      let key = sst_obj_key(scope, sst_id)?;
      let size_hint = ctx
        .input_size_li
        .iter()
        .find(|&&(id, _)| id == sst_id)
        .map(|&(_, sz)| sz);
      let (cursor, size) = StreamCursor::open(&obj, key, size_hint, range, resume_after).await?;
      total_input_bytes = total_input_bytes.saturating_add(size);
      cursors.push(cursor);
    }

    let mut heap = BinaryHeap::with_capacity(cursors.len());
    let mut bytes_done = 0_u64;
    for (rank, cursor) in cursors.iter_mut().enumerate() {
      if ctx.released.is_some_and(Cell::get) {
        return Ok(None);
      }
      let (first, read_b) = cursor.next_entry(&obj).await?;
      bytes_done = bytes_done.saturating_add(read_b);
      if let Some(entry) = first {
        heap.push(MergeHeapItem { entry, rank });
      }
    }

    let mut all_prefix_domain = !cursors.is_empty();
    for cursor in &mut cursors {
      if all_prefix_domain
        && cursor.ensure_key_domain(&obj).await? != FilterKeyDomain::UserKeyPrefix
      {
        all_prefix_domain = false;
      }
    }
    let inherited_key_domain = if all_prefix_domain {
      FilterKeyDomain::UserKeyPrefix
    } else {
      FilterKeyDomain::FullKey
    };

    let drop_tombstone = ctx.job.target_level >= ctx.bottommost_level && ctx.can_drop_tombstones;
    let mvcc_safe_point_ts = if drop_tombstone {
      ctx.mvcc_safe_point_ts
    } else {
      None
    };
    Ok(Some(Self {
      cursors,
      heap,
      total_input_bytes,
      bytes_done,
      last_key: resume_after.map(<[u8]>::to_vec),
      last_hb_mono_ms: job_mono_ms(ctx.clock_override)?,
      range: range.cloned().unwrap_or_else(CompactionRange::full),
      resume_after: resume_after.map(<[u8]>::to_vec),
      drop_tombstone,
      inherited_key_domain,
      mvcc_fold: MvccFoldState::new(mvcc_safe_point_ts),
    }))
  }

  pub(crate) async fn next_part_inner<O: ObjStore, F: FnMut(&[u8], &[u8])>(
    &mut self,
    store: &CompactionsStore<O>,
    ctx: &StreamCtx<'_>,
    build_opts: PartBuildOpts<'_>,
    mut on_live: Option<&mut F>,
  ) -> CompactResult<PartOutcome> {
    let (mut builder, compression, filter_policy, block_size_byte) = build_sst_builder_with_domain(
      ctx.job.target_level,
      build_opts.tier_spec,
      build_opts.tier_cfg,
      self.inherited_key_domain,
    )?;
    let mut report = TierSstReport {
      target_level: ctx.job.target_level,
      block_size_byte,
      compression,
      filter_policy,
      raw_kv_bytes: 0,
      encoded_bytes: 0,
      block_cnt: 0,
      entry_cnt: 0,
      scratch_bytes: 0,
    };
    let mut last_written_key: Option<Vec<u8>> = None;
    let obj = WorkerRetryingObj::new(ObjRef(store.inner()));

    while let Some(top) = self.heap.pop() {
      if ctx.released.is_some_and(Cell::get) {
        return Ok(PartOutcome::Aborted);
      }
      let rank = top.rank;
      let entry = top.entry;
      let above_resume = self
        .resume_after
        .as_deref()
        .is_none_or(|r| entry.key.as_slice() > r);
      let in_range = self.range.contains_key(&entry.key);
      let is_new_key = self.last_key.as_deref() != Some(entry.key.as_slice());

      if above_resume && in_range && is_new_key {
        self.last_key = Some(entry.key.clone());
        let drop_entry = self.drop_tombstone
          && (entry.kind == EntryKind::Delete
            || self
              .mvcc_fold
              .should_drop(&entry.key, entry.kind, &entry.val));
        if !drop_entry {
          if let Some(cb) = on_live.as_deref_mut()
            && entry.kind == EntryKind::Put
          {
            cb(&entry.key, &entry.val);
          }
          builder
            .push(&entry.key, entry.kind, &entry.val)
            .map_err(map_fmt_err)?;
          report.entry_cnt += 1;
          report.raw_kv_bytes = report
            .raw_kv_bytes
            .saturating_add(entry.key.len() as u64)
            .saturating_add(entry.val.len() as u64);
          last_written_key = Some(entry.key);
        }
      } else if is_new_key
        && self
          .range
          .end_key
          .as_deref()
          .is_some_and(|e| entry.key.as_slice() >= e)
      {
        self.heap.clear();
        break;
      }

      let (next, read_b) = self.cursors[rank].next_entry(&obj).await?;
      if read_b > 0 {
        self.bytes_done = self.bytes_done.saturating_add(read_b);
        if ctx.heartbeat_ms > 0 {
          let mono_ms = job_mono_ms(ctx.clock_override)?;
          if mono_ms.saturating_sub(self.last_hb_mono_ms) >= ctx.heartbeat_ms {
            let progress = CompactProgress {
              job_id: ctx.job.id,
              processed_byte: self.bytes_done.min(self.total_input_bytes),
              total_byte: self.total_input_bytes.max(self.bytes_done),
              output_sst_li: ctx.heartbeat_outputs.to_vec(),
              updated_ms: job_wall_ms(ctx.clock_override)?,
            };
            heartbeat_cas(store, ctx.job, ctx.worker_id, progress, ctx.retry_cas).await?;
            self.last_hb_mono_ms = mono_ms;
          }
        }
      }
      if let Some(next_entry) = next
        && self
          .range
          .end_key
          .as_deref()
          .is_none_or(|e| next_entry.key.as_slice() < e)
      {
        self.heap.push(MergeHeapItem {
          entry: next_entry,
          rank,
        });
      }
      if build_opts.max_output_bytes > 0
        && report.raw_kv_bytes >= build_opts.max_output_bytes
        && !self.heap.is_empty()
      {
        return finish_sst_part(builder, report, last_written_key, false);
      }
    }
    if report.entry_cnt == 0 {
      return Ok(PartOutcome::EmptyDone);
    }
    finish_sst_part(builder, report, last_written_key, true)
  }
}

fn finish_sst_part(
  builder: SstBuilder,
  mut report: TierSstReport,
  last_written_key: Option<Vec<u8>>,
  done: bool,
) -> CompactResult<PartOutcome> {
  let Some(last_key) = last_written_key else {
    return Ok(PartOutcome::EmptyDone);
  };
  report.scratch_bytes = builder.scratch_bytes();
  let built = builder.finish().map_err(map_fmt_err)?;
  report.encoded_bytes = built.bytes.len() as u64;
  report.block_cnt = built.block_cnt;
  Ok(PartOutcome::Part {
    bytes: built.bytes,
    last_key,
    report,
    done,
  })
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
  let mvcc_safe_point_ts = if is_bottommost {
    store.load_mvcc_safe_point().await?
  } else {
    None
  };
  let retry_obj = WorkerRetryingObj::new(ObjRef(store.inner()));
  let input_size_li = resolve_input_sst_sizes(&retry_obj, store.scope(), &job.input_sst_li).await?;
  let ctx = StreamCtx {
    job,
    worker_id: cfg.worker_id,
    bottommost_level: cfg.bottommost_level,
    can_drop_tombstones,
    mvcc_safe_point_ts,
    input_level_li,
    input_size_li: &input_size_li,
    heartbeat_ms: 0,
    clock_override: Some(job.heartbeat_ms),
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
  };
  let out = stream
    .next_part_inner(store, &ctx, opts, is_bottommost.then_some(&mut observe))
    .await?;
  acc.finish();
  match out {
    PartOutcome::Aborted | PartOutcome::EmptyDone => Ok(None),
    PartOutcome::Part { bytes, report, .. } => Ok(Some((bytes, report))),
  }
}
