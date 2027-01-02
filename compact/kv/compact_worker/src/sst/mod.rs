//! Unified `anydb_kv_format` SST streaming reader and k-way merge stream.

use ihash::{HashMap, HashSet};
mod cursor;
mod usage;

use core::{
  cell::Cell,
  cmp::{Ordering, Reverse},
  time::Duration,
};

use anydb_kv_compact_spi::{CompactionRange, CompactionsStore, JobTierSpec, map_obj_err};
use anydb_kv_format::{BlockEntry, ChunkQueue, EntryKind, FilterKeyDomain, SstStreamBuilder};
use anydb_spi_compact::{CompactErr, CompactProgress, CompactResult, CompactionJob, SstId};
use anydb_spi_obj::{DEFAULT_CHUNK_BYTE, ObjErr, ObjKey, ObjStore};
use anydb_spi_type::tso_to_hlc_u64;
use cursor::StreamCursor;
pub(crate) use cursor::resolve_input_sst_sizes;
use hio_exec::sleep;
use loser_tree::LoserTree;
use usage::LiveUsageObserver;
pub(crate) use usage::observe_output_sst_usage;

use crate::{
  runner_exec::{
    ClockOverride, ObjRef, WorkerRetryingObj, heartbeat_cas, job_mono_ms, job_wall_ms,
  },
  tier::{
    TierCompactCfg, TierSstReport, build_sst_builder, is_mvcc_delete_val, parse_mvcc_key_parts,
    record_output_entry,
  },
  usage_acc::{BottommostSpaceAcc, SpaceKeyClassifier, SpaceUsageDelta},
};

/// Builds the canonical object storage key for one SST ID under `scope`.
///
/// Aligns numeric or `shard/`/`shard:` scoped shards with `kv/lsm`'s canonical
/// `shard/<shard>/sst/<id:020>` layout.
pub fn sst_obj_key(scope: &str, id: SstId) -> CompactResult<ObjKey> {
  ObjKey::parse(&anydb_kv_format::sst_obj_key(scope, id.0)).map_err(map_obj_err)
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

  fn eval_fold<'a>(
    &self,
    key: &'a [u8],
    kind: EntryKind,
    val: &[u8],
  ) -> Option<(&'a [u8], bool, bool)> {
    let (sp_ms, sp_log) = self.safe_point?;
    if kind != EntryKind::Put {
      return None;
    }
    let (user_prefix, ts_ms, ts_log) = parse_mvcc_key_parts(key)?;
    let is_del = is_mvcc_delete_val(val)?;
    let seen = self.cur_user_prefix.as_slice() == user_prefix && self.seen_floor_anchor;
    let (next_seen, drop) = match (ts_ms, ts_log).cmp(&(sp_ms, sp_log)) {
      Ordering::Greater => (seen, false),
      Ordering::Equal => (true, false),
      Ordering::Less => (true, seen || is_del),
    };
    Some((user_prefix, next_seen, drop))
  }

  fn peek_should_drop(&self, key: &[u8], kind: EntryKind, val: &[u8]) -> bool {
    self
      .eval_fold(key, kind, val)
      .is_some_and(|(_, _, drop)| drop)
  }

  fn should_drop(&mut self, key: &[u8], kind: EntryKind, val: &[u8]) -> bool {
    if self.safe_point.is_none() || kind != EntryKind::Put {
      return false;
    }
    let Some((user_prefix, next_seen, drop)) = self.eval_fold(key, kind, val) else {
      if parse_mvcc_key_parts(key).is_none() {
        self.cur_user_prefix.clear();
        self.seen_floor_anchor = false;
      }
      return false;
    };
    if self.cur_user_prefix.as_slice() != user_prefix {
      self.cur_user_prefix.clear();
      self.cur_user_prefix.extend_from_slice(user_prefix);
    }
    self.seen_floor_anchor = next_seen;
    drop
  }
}

/// Options controlling one output SST build pass in [`MergeStream::next_part`].
#[derive(Clone, Copy)]
pub(crate) struct PartBuildOpts<'a> {
  pub(crate) tier_spec: Option<&'a JobTierSpec>,
  pub(crate) tier_cfg: Option<&'a TierCompactCfg>,
  pub(crate) max_output_bytes: u64,
  pub(crate) hard_max_bytes: Option<u64>,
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

fn map_fmt_err(err: anydb_kv_format::FormatErr) -> CompactErr {
  CompactErr::Internal(err.to_string().into())
}

#[inline]
fn invalid_input(msg: impl Into<Box<str>>) -> CompactErr {
  CompactErr::InvalidInput(msg.into())
}

fn cmp_block_entry_full(a: &BlockEntry, b: &BlockEntry) -> Ordering {
  a.key.cmp(&b.key)
}

fn cmp_block_entry_prefix(a: &BlockEntry, b: &BlockEntry) -> Ordering {
  FilterKeyDomain::UserKeyPrefix.cmp_keys(&a.key, &b.key)
}

/// Outcome of preparing the next streaming SST partition before opening an upload stream.
pub(crate) enum PartPrepare {
  /// Execution was interrupted by worker release/drain.
  Aborted,
  /// Remaining stream produced no live entries (`EOF`).
  EmptyDone,
  /// At least one live entry was buffered; drive [`PartStreamState::next_chunk`] into `put_stream`.
  Ready(Box<PartStreamState>),
}

/// Incremental chunk producer for a single output SST partition backed by [`SstStreamBuilder`].
pub(crate) struct PartStreamState {
  builder: Option<SstStreamBuilder>,
  chunks: ChunkQueue,
  pub(crate) report: TierSstReport,
  pub(crate) last_written_key: Option<Vec<u8>>,
  last_pushed_key: Option<Vec<u8>>,
  pub(crate) done: bool,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum EntryAction {
  StopRangeEnd,
  SkipIgnored,
  DropNewKey,
  PushLive,
}

#[inline]
fn should_split_before_push(
  projected: u64,
  build_opts: PartBuildOpts<'_>,
  same_user_key: bool,
) -> bool {
  if build_opts.hard_max_bytes.is_some_and(|cap| projected > cap) {
    return true;
  }
  build_opts.max_output_bytes > 0 && projected > build_opts.max_output_bytes && !same_user_key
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
  pub(crate) clock_override: ClockOverride,
  pub(crate) released: Option<&'a Cell<bool>>,
  pub(crate) retry_cas: bool,
  pub(crate) heartbeat_outputs: &'a [SstId],
}

type BlockEntryCmp = fn(&BlockEntry, &BlockEntry) -> Ordering;

/// Stateful k-way streaming SST merger supporting bounded key ranges, resume cursors,
/// incremental part splitting, tiered builders, and bottommost space accounting.
pub(crate) struct MergeStream {
  cursors: Vec<StreamCursor>,
  tree: LoserTree<BlockEntry, BlockEntryCmp>,
  total_input_bytes: u64,
  bytes_done: u64,
  last_key: Option<Vec<u8>>,
  last_hb_mono_ms: u64,
  range: CompactionRange,
  resume_after: Option<Vec<u8>>,
  drop_tombstone: bool,
  inherited_key_domain: FilterKeyDomain,
  mvcc_fold: MvccFoldState,
  usage_observer: LiveUsageObserver,
}

impl MergeStream {
  pub(crate) async fn open<O: ObjStore>(
    store: &CompactionsStore<O>,
    ctx: &StreamCtx<'_>,
    range: Option<&CompactionRange>,
    resume_after: Option<&[u8]>,
  ) -> CompactResult<Option<Self>> {
    if ctx.job.input_sst_li.is_empty() {
      return Err(invalid_input("input_sst_li must not be empty"));
    }
    let (obj, scope) = (WorkerRetryingObj::new(ObjRef(store.inner())), store.scope());
    let mut level_map = HashMap::default();
    level_map.reserve(ctx.input_level_li.len());
    for &(lvl, sid) in ctx.input_level_li {
      if level_map.insert(sid, lvl).is_some() {
        return Err(invalid_input(format!(
          "duplicate sst_id {} in input_level_li",
          sid.0
        )));
      }
    }
    let mut ordered_inputs = Vec::with_capacity(ctx.job.input_sst_li.len());
    let mut seen_inputs = HashSet::default();
    seen_inputs.reserve(ctx.job.input_sst_li.len());
    for (orig_idx, &id) in ctx.job.input_sst_li.iter().enumerate() {
      if !seen_inputs.insert(id) {
        return Err(invalid_input(format!(
          "duplicate sst_id {} in input_sst_li",
          id.0
        )));
      }
      let lvl = if ctx.job.input_sst_li.len() == 1 && ctx.input_level_li.is_empty() {
        0
      } else if let Some(&lvl) = level_map.get(&id) {
        lvl
      } else {
        return Err(invalid_input(format!(
          "missing authoritative level for input SST {}",
          id.0
        )));
      };
      ordered_inputs.push((orig_idx, lvl, id));
    }
    if !ctx.input_level_li.is_empty() && level_map.len() != ctx.job.input_sst_li.len() {
      return Err(invalid_input("input_level_li contains unknown sst_id"));
    }
    // Precedence from newest (stream 0) to oldest (last stream): (level ASC, sst_id DESC).
    ordered_inputs.sort_by_key(|a| (a.1, Reverse(a.2), Reverse(a.0)));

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

    let mut init_items: Vec<Option<BlockEntry>> = Vec::with_capacity(cursors.len());
    let mut bytes_done = 0_u64;
    for cursor in &mut cursors {
      if ctx.released.is_some_and(Cell::get) {
        return Ok(None);
      }
      let (first, read_b) = cursor.next_entry(&obj).await?;
      bytes_done = bytes_done.saturating_add(read_b);
      init_items.push(first);
    }

    let mut input_domain = None;
    for cursor in &cursors {
      let domain = cursor.key_domain();
      if input_domain
        .replace(domain)
        .is_some_and(|seen| seen != domain)
      {
        return Err(invalid_input("mixed input SST key domains"));
      }
    }
    let inherited_key_domain = input_domain.ok_or_else(|| invalid_input("missing input SSTs"))?;
    if let Some(range) = range {
      range.validate_subcompaction_boundary(inherited_key_domain)?;
    }
    let cmp_fn: fn(&BlockEntry, &BlockEntry) -> Ordering = match inherited_key_domain {
      FilterKeyDomain::FullKey => cmp_block_entry_full,
      FilterKeyDomain::UserKeyPrefix => cmp_block_entry_prefix,
    };
    let tree = LoserTree::new(init_items, cmp_fn);
    let drop_tombstone = ctx.job.target_level >= ctx.bottommost_level
      && ctx.can_drop_tombstones
      && (inherited_key_domain == FilterKeyDomain::FullKey || ctx.mvcc_safe_point_ts.is_some());
    // A plain Put may have the same bytes as a version or a logical tombstone.
    let mvcc_safe_point_ts = (drop_tombstone
      && inherited_key_domain == FilterKeyDomain::UserKeyPrefix)
      .then_some(ctx.mvcc_safe_point_ts)
      .flatten();
    Ok(Some(Self {
      cursors,
      tree,
      total_input_bytes,
      bytes_done,
      last_key: resume_after.map(<[u8]>::to_vec),
      last_hb_mono_ms: if ctx.heartbeat_ms > 0 {
        job_mono_ms(ctx.clock_override)?
      } else {
        0
      },
      range: range.cloned().unwrap_or_else(CompactionRange::full),
      resume_after: resume_after.map(<[u8]>::to_vec),
      drop_tombstone,
      inherited_key_domain,
      mvcc_fold: MvccFoldState::new(mvcc_safe_point_ts),
      usage_observer: LiveUsageObserver::default(),
    }))
  }

  pub(crate) async fn prepare_next_part<O: ObjStore, F: FnMut(&[u8], &[u8])>(
    &mut self,
    store: &CompactionsStore<O>,
    ctx: &StreamCtx<'_>,
    build_opts: PartBuildOpts<'_>,
    mut on_live: Option<&mut F>,
    chunk_byte: usize,
  ) -> CompactResult<PartPrepare> {
    let (mut builder, compression, filter_policy, block_size_byte) = build_sst_builder(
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
      tombstone_cnt: 0,
      mvcc_tombstone_cnt: 0,
      scratch_bytes: 0,
    };
    let mut chunks = ChunkQueue::new(chunk_byte);
    let obj = WorkerRetryingObj::new(ObjRef(store.inner()));

    while let Some((rank, winner)) = self.tree.peek_winner() {
      if ctx.released.is_some_and(Cell::get) {
        return Ok(PartPrepare::Aborted);
      }
      if let Some(cap) = build_opts.hard_max_bytes
        && self.classify_entry(winner) == EntryAction::PushLive
      {
        let projected =
          builder.projected_sst_bytes(winner.key.len(), winner.kind, winner.val.len());
        if projected > cap {
          return Err(map_obj_err(ObjErr::PayloadTooLarge {
            limit: usize::try_from(cap).unwrap_or(usize::MAX),
            actual: usize::try_from(projected).unwrap_or(usize::MAX),
          }));
        }
      }
      let Some(entry) = self.pop_winner_entry(&obj, store, ctx, rank).await? else {
        break;
      };
      if let Some((first_key, true)) = self.feed_merged_entry(
        &mut builder,
        &mut chunks,
        &mut report,
        entry,
        on_live.as_deref_mut(),
      )? {
        let done = self.tree.is_empty();
        return Ok(PartPrepare::Ready(Box::new(PartStreamState {
          builder: Some(builder),
          chunks,
          report,
          last_written_key: Some(first_key.clone()),
          last_pushed_key: Some(first_key),
          done,
        })));
      }
    }
    Ok(PartPrepare::EmptyDone)
  }

  async fn record_read_progress<O: ObjStore>(
    &mut self,
    store: &CompactionsStore<O>,
    ctx: &StreamCtx<'_>,
    read_b: u64,
  ) -> CompactResult<()> {
    self.bytes_done = self.bytes_done.saturating_add(read_b);
    if ctx.heartbeat_ms > 0 {
      let now = job_mono_ms(ctx.clock_override)?;
      if now.saturating_sub(self.last_hb_mono_ms) >= ctx.heartbeat_ms {
        self.heartbeat(store, ctx, now, None).await?;
      }
    }
    Ok(())
  }

  async fn heartbeat<O: ObjStore>(
    &mut self,
    store: &CompactionsStore<O>,
    ctx: &StreamCtx<'_>,
    now: u64,
    uploading: Option<SstId>,
  ) -> CompactResult<()> {
    // Heartbeats replace the GC protection list, including the reserved upload.
    let progress = CompactProgress {
      job_id: ctx.job.id,
      processed_byte: self.bytes_done.min(self.total_input_bytes),
      total_byte: self.total_input_bytes.max(self.bytes_done),
      output_sst_li: ctx
        .heartbeat_outputs
        .iter()
        .copied()
        .chain(uploading)
        .collect(),
      updated_ms: job_wall_ms(ctx.clock_override)?,
    };
    heartbeat_cas(store, ctx.job, ctx.worker_id, progress, ctx.retry_cas).await?;
    self.last_hb_mono_ms = now;
    Ok(())
  }

  /// Poll independently of PUT so a queued heartbeat never blocks the next chunk.
  pub(crate) async fn renew_during_upload<O: ObjStore>(
    &mut self,
    store: &CompactionsStore<O>,
    ctx: &StreamCtx<'_>,
    uploading: SstId,
  ) -> CompactErr {
    loop {
      let now = match job_mono_ms(ctx.clock_override) {
        Ok(now) => now,
        Err(err) => return err,
      };
      let elapsed = now.saturating_sub(self.last_hb_mono_ms);
      if elapsed < ctx.heartbeat_ms {
        sleep(Duration::from_millis(ctx.heartbeat_ms - elapsed)).await;
      } else if let Err(err) = self.heartbeat(store, ctx, now, Some(uploading)).await {
        return err;
      }
    }
  }

  async fn pop_winner_entry<O: ObjStore>(
    &mut self,
    obj: &WorkerRetryingObj<ObjRef<'_, O>>,
    store: &CompactionsStore<O>,
    ctx: &StreamCtx<'_>,
    rank: usize,
  ) -> CompactResult<Option<BlockEntry>> {
    let domain = self.inherited_key_domain;
    let (next, read_b) = self.cursors[rank].next_entry(obj).await?;
    let bounded_next = next.filter(|next_entry| {
      self
        .range
        .end_key
        .as_deref()
        .is_none_or(|e| domain.cmp_keys(&next_entry.key, e) == Ordering::Less)
    });
    let Some((_, entry)) = self.tree.replace_winner(bounded_next) else {
      return Ok(None);
    };
    if read_b > 0 {
      self.record_read_progress(store, ctx, read_b).await?;
    }
    Ok(Some(entry))
  }

  fn classify_entry(&self, entry: &BlockEntry) -> EntryAction {
    let domain = self.inherited_key_domain;
    let is_new_key = self.last_key.as_deref() != Some(entry.key.as_slice());
    let lt_end = self
      .range
      .end_key
      .as_deref()
      .is_none_or(|e| domain.cmp_keys(&entry.key, e) == Ordering::Less);
    if is_new_key && !lt_end {
      return EntryAction::StopRangeEnd;
    }
    let above_resume = self
      .resume_after
      .as_deref()
      .is_none_or(|r| domain.cmp_keys(&entry.key, r) == Ordering::Greater);
    let ge_start = self
      .range
      .start_key
      .as_deref()
      .is_none_or(|s| domain.cmp_keys(&entry.key, s) != Ordering::Less);
    if !(above_resume && ge_start && lt_end && is_new_key) {
      return EntryAction::SkipIgnored;
    }
    let drop_entry = self.drop_tombstone
      && (entry.kind == EntryKind::Delete
        || self
          .mvcc_fold
          .peek_should_drop(&entry.key, entry.kind, &entry.val));
    if drop_entry {
      EntryAction::DropNewKey
    } else {
      EntryAction::PushLive
    }
  }

  fn feed_merged_entry<F: FnMut(&[u8], &[u8])>(
    &mut self,
    builder: &mut SstStreamBuilder,
    chunks: &mut ChunkQueue,
    report: &mut TierSstReport,
    entry: BlockEntry,
    on_live: Option<&mut F>,
  ) -> CompactResult<Option<(Vec<u8>, bool)>> {
    let action = self.classify_entry(&entry);
    match action {
      EntryAction::StopRangeEnd => {
        while self.tree.pop_winner().is_some() {}
        Ok(None)
      }
      EntryAction::SkipIgnored => Ok(None),
      EntryAction::DropNewKey | EntryAction::PushLive => {
        self.last_key = Some(entry.key.clone());
        if self.drop_tombstone
          && !(action == EntryAction::DropNewKey && entry.kind == EntryKind::Delete)
        {
          let _ = self
            .mvcc_fold
            .should_drop(&entry.key, entry.kind, &entry.val);
        }
        if action == EntryAction::DropNewKey {
          return Ok(Some((entry.key, false)));
        }
        if let Some(cb) = on_live {
          self.usage_observer.observe_entry(
            self.inherited_key_domain,
            &entry.key,
            entry.kind,
            &entry.val,
            cb,
          );
        }
        if let Some(b) = builder
          .push(&entry.key, entry.kind, &entry.val)
          .map_err(map_fmt_err)?
        {
          chunks.push_piece(b);
        }
        record_output_entry(
          report,
          self.inherited_key_domain,
          &entry.key,
          entry.kind,
          &entry.val,
        );
        Ok(Some((entry.key, true)))
      }
    }
  }
}

impl PartStreamState {
  fn finish_builder(&mut self, done: bool) -> CompactResult<()> {
    let Some(builder) = self.builder.take() else {
      return Ok(());
    };
    self.done = done;
    self.report.scratch_bytes = builder.scratch_bytes();
    let tail = builder.finish().map_err(map_fmt_err)?;
    self.report.block_cnt = tail.block_cnt;
    for part in tail.last_block.into_iter().chain(tail.index_partitions) {
      self.chunks.push_piece(part);
    }
    self.chunks.push_piece(tail.filter_bytes);
    self.chunks.push_piece(tail.index_bytes);
    self.chunks.push_piece(tail.footer_bytes.to_vec());
    self.report.encoded_bytes = self
      .chunks
      .total_bytes()
      .saturating_add(self.chunks.pending_bytes() as u64);
    Ok(())
  }

  fn should_split_at(
    &self,
    winner: &BlockEntry,
    domain: FilterKeyDomain,
    build_opts: PartBuildOpts<'_>,
  ) -> bool {
    let Some(builder) = self.builder.as_ref() else {
      return false;
    };
    let projected = builder.projected_sst_bytes(winner.key.len(), winner.kind, winner.val.len());
    let same_user_key = domain == FilterKeyDomain::UserKeyPrefix
      && self
        .last_pushed_key
        .as_deref()
        .is_some_and(|last| domain.split_key(last) == domain.split_key(&winner.key));
    should_split_before_push(projected, build_opts, same_user_key)
  }

  pub(crate) async fn next_chunk<O: ObjStore, F: FnMut(&[u8], &[u8])>(
    &mut self,
    stream: &mut MergeStream,
    store: &CompactionsStore<O>,
    ctx: &StreamCtx<'_>,
    build_opts: PartBuildOpts<'_>,
    mut on_live: Option<&mut F>,
  ) -> CompactResult<Option<Vec<u8>>> {
    let obj = WorkerRetryingObj::new(ObjRef(store.inner()));
    let domain = stream.inherited_key_domain;
    while self.chunks.pending_bytes() < self.chunks.chunk_byte() && self.builder.is_some() {
      let Some((rank, winner)) = stream.tree.peek_winner() else {
        self.finish_builder(true)?;
        break;
      };
      match stream.classify_entry(winner) {
        EntryAction::StopRangeEnd => {
          while stream.tree.pop_winner().is_some() {}
          self.finish_builder(true)?;
          break;
        }
        EntryAction::SkipIgnored | EntryAction::DropNewKey => {}
        EntryAction::PushLive if self.should_split_at(winner, domain, build_opts) => {
          self.finish_builder(false)?;
          break;
        }
        EntryAction::PushLive => {}
      }
      if ctx.released.is_some_and(Cell::get) {
        return Err(CompactErr::Unavailable(Box::from(
          "compaction job released",
        )));
      }
      let Some(entry) = stream.pop_winner_entry(&obj, store, ctx, rank).await? else {
        self.finish_builder(true)?;
        break;
      };
      let builder = self
        .builder
        .as_mut()
        .ok_or_else(|| CompactErr::Internal(Box::from("missing SstStreamBuilder")))?;
      if let Some((consumed_key, was_pushed)) = stream.feed_merged_entry(
        builder,
        &mut self.chunks,
        &mut self.report,
        entry,
        on_live.as_deref_mut(),
      )? {
        if was_pushed {
          self.last_pushed_key = Some(consumed_key.clone());
        }
        self.last_written_key = Some(consumed_key);
      }
    }
    Ok(self.chunks.pop_chunk())
  }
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
