//! Unified `anydb_kv_format` SST path resolution, encoding, decoding, and streaming k-way merge.

use core::{cell::Cell, cmp::Ordering};
use std::collections::{BinaryHeap, VecDeque};

use anydb_kv_compact_spi::{CompactionRange, CompactionsStore, JobTierSpec, map_obj_err};
use anydb_kv_format::{
  BlockEntry, BlockHandle, DEFAULT_BLOCK_SIZE, DataBlock, EntryKind, FOOTER_LEN, SstBuilder,
  SstFooter, SstIndexRef,
};
use anydb_spi_compact::{
  CompactErr, CompactProgress, CompactResult, CompactScheduler, CompactionJob, SstId,
};
use anydb_spi_obj::{ObjKey, ObjStore, RangeSpec};
use hio::time::try_now_ms;

use crate::{
  tier::{TierCompactCfg, TierSstReport, build_sst_builder},
  usage_acc::{BottommostSpaceAcc, SpaceEntryKind, SpaceKey, SpaceKeyClassifier, SpaceUsageDelta},
};

pub(crate) type NoSpaceAcc<'a> = BottommostSpaceAcc<'a, NullSpaceClassifier, fn(SpaceUsageDelta)>;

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

const SMALL_SST_GET_BYTES: u64 = 64 * 1024;
const TAIL_WINDOW_BYTES: u64 = 64 * 1024;

/// One versioned key-value record exposed for compatibility callers and test fixtures.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SstEntry {
  /// User key bytes sorted ascending inside an SST.
  pub key: Vec<u8>,
  /// Monotonic write sequence number used to resolve overwrites when encoding batch fixtures.
  pub seq: u64,
  /// Value bytes, or `None` for a deletion tombstone.
  pub value: Option<Vec<u8>>,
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

/// No-op key classifier used when space stock piggyback accounting is disabled.
#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct NullSpaceClassifier;

impl SpaceKeyClassifier for NullSpaceClassifier {
  #[inline]
  fn classify(&self, _key: &[u8], _val: &[u8]) -> Option<(SpaceKey, SpaceEntryKind)> {
    None
  }
}

fn map_fmt_err(err: anydb_kv_format::FormatErr) -> CompactErr {
  CompactErr::Internal(err.to_string().into())
}

/// Builds the canonical object storage key for one SST ID under `scope`.
///
/// Aligns numeric or `shard/`/`shard:` scoped shards with `kv/lsm`'s canonical
/// `shard/<shard>/sst/<id:020>` layout.
pub fn sst_obj_key(scope: &str, id: SstId) -> CompactResult<ObjKey> {
  let seg = scope
    .strip_prefix("shard/")
    .or_else(|| scope.strip_prefix("shard:"))
    .unwrap_or(scope);
  let raw = format!("shard/{seg}/sst/{:020}", id.0);
  ObjKey::parse(&raw).map_err(map_obj_err)
}

/// Encodes entries sorted by `(key ASC, seq DESC)` into an `anydb_kv_format` SST payload.
pub fn encode_sst(entry_li: &[SstEntry]) -> CompactResult<Vec<u8>> {
  if entry_li.is_empty() {
    return Err(CompactErr::CorruptFormat);
  }
  let mut sorted: Vec<&SstEntry> = entry_li.iter().collect();
  sorted.sort_by(|a, b| a.key.cmp(&b.key).then_with(|| b.seq.cmp(&a.seq)));

  let mut builder = SstBuilder::new(DEFAULT_BLOCK_SIZE).with_small_sst_omit_filter(true);
  let mut last_key: Option<&[u8]> = None;
  for entry in sorted {
    if last_key == Some(entry.key.as_slice()) {
      continue;
    }
    last_key = Some(entry.key.as_slice());
    match &entry.value {
      None => builder
        .push(&entry.key, EntryKind::Delete, &[])
        .map_err(|_| CompactErr::CorruptFormat)?,
      Some(val) => builder
        .push(&entry.key, EntryKind::Put, val)
        .map_err(|_| CompactErr::CorruptFormat)?,
    }
  }
  let built = builder.finish().map_err(|_| CompactErr::CorruptFormat)?;
  Ok(built.bytes)
}

/// Decodes and validates an `anydb_kv_format` SST payload into sorted [`SstEntry`] records.
pub fn decode_sst(raw: &[u8]) -> CompactResult<Vec<SstEntry>> {
  if raw.len() < FOOTER_LEN {
    return Err(CompactErr::CorruptFormat);
  }
  let footer =
    SstFooter::decode(&raw[raw.len() - FOOTER_LEN..]).map_err(|_| CompactErr::CorruptFormat)?;
  let idx_start = usize::try_from(footer.index_off).map_err(|_| CompactErr::CorruptFormat)?;
  let idx_end = idx_start
    .checked_add(footer.index_len as usize)
    .ok_or(CompactErr::CorruptFormat)?;
  let index_bytes = raw
    .get(idx_start..idx_end)
    .ok_or(CompactErr::CorruptFormat)?;
  let index = SstIndexRef::decode_checked(index_bytes).map_err(|_| CompactErr::CorruptFormat)?;

  let cap = usize::try_from(footer.entry_cnt).unwrap_or(0);
  let mut out = Vec::with_capacity(cap);
  for i in 0..index.len() {
    let Some(entry) = index.get(i) else {
      break;
    };
    let blk_start = usize::try_from(entry.handle.off).map_err(|_| CompactErr::CorruptFormat)?;
    let blk_end = blk_start
      .checked_add(entry.handle.len as usize)
      .ok_or(CompactErr::CorruptFormat)?;
    let blk_raw = raw
      .get(blk_start..blk_end)
      .ok_or(CompactErr::CorruptFormat)?;
    let block = DataBlock::decode(blk_raw).map_err(|_| CompactErr::CorruptFormat)?;
    let items = block.entry_li().map_err(|_| CompactErr::CorruptFormat)?;
    for item in items {
      let value = match item.kind {
        EntryKind::Put => Some(item.val),
        EntryKind::Delete => None,
      };
      out.push(SstEntry {
        key: item.key,
        seq: 0,
        value,
      });
    }
  }
  Ok(out)
}

#[derive(Eq, PartialEq)]
struct SliceHeapItem {
  key: Vec<u8>,
  seq: u64,
  src_idx: usize,
  entry_idx: usize,
}

impl Ord for SliceHeapItem {
  fn cmp(&self, other: &Self) -> Ordering {
    other
      .key
      .cmp(&self.key)
      .then_with(|| self.seq.cmp(&other.seq))
      .then_with(|| self.src_idx.cmp(&other.src_idx))
  }
}

impl PartialOrd for SliceHeapItem {
  fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
    Some(self.cmp(other))
  }
}

/// Merges multiple decoded SST entry lists via min-heap (`O(N log k)`), keeping the newest version.
pub fn merge_sst_li(sst_li: &[Vec<SstEntry>], drop_tombstone: bool) -> Vec<SstEntry> {
  let mut heap = BinaryHeap::with_capacity(sst_li.len());
  for (src_idx, entries) in sst_li.iter().enumerate() {
    if let Some(first) = entries.first() {
      heap.push(SliceHeapItem {
        key: first.key.clone(),
        seq: first.seq,
        src_idx,
        entry_idx: 0,
      });
    }
  }

  let mut out = Vec::new();
  let mut last_key: Option<Vec<u8>> = None;
  while let Some(top) = heap.pop() {
    let entry = &sst_li[top.src_idx][top.entry_idx];
    let next_idx = top.entry_idx + 1;
    if let Some(next) = sst_li[top.src_idx].get(next_idx) {
      heap.push(SliceHeapItem {
        key: next.key.clone(),
        seq: next.seq,
        src_idx: top.src_idx,
        entry_idx: next_idx,
      });
    }
    if last_key.as_deref() == Some(entry.key.as_slice()) {
      continue;
    }
    last_key = Some(entry.key.clone());
    if drop_tombstone && entry.value.is_none() {
      continue;
    }
    out.push(entry.clone());
  }
  out
}

struct StreamCursor {
  obj_key: ObjKey,
  sst_id: u64,
  full_buf: Option<Vec<u8>>,
  blocks: Vec<BlockHandle>,
  next_block_idx: usize,
  cur_entries: VecDeque<BlockEntry>,
}

impl StreamCursor {
  async fn open<O: ObjStore>(
    obj: &O,
    obj_key: ObjKey,
    sst_id: u64,
    range: Option<&CompactionRange>,
    resume_after: Option<&[u8]>,
  ) -> CompactResult<(Self, u64)> {
    let meta = obj.head(&obj_key).await.map_err(map_obj_err)?;
    let size = meta.size_byte;
    if size < FOOTER_LEN as u64 {
      return Err(CompactErr::CorruptFormat);
    }

    let (full_buf, tail_off, tail_bytes) = if size <= SMALL_SST_GET_BYTES {
      let data = obj.get(&obj_key).await.map_err(map_obj_err)?;
      if data.data.len() < FOOTER_LEN {
        return Err(CompactErr::CorruptFormat);
      }
      (Some(data.data), 0_u64, Vec::new())
    } else {
      let tail_off = size.saturating_sub(TAIL_WINDOW_BYTES);
      let tail_len = u32::try_from(size - tail_off).map_err(|_| CompactErr::CorruptFormat)?;
      let tail_bytes = obj
        .range_read(
          &obj_key,
          RangeSpec {
            off: tail_off,
            len: tail_len,
          },
        )
        .await
        .map_err(map_obj_err)?;
      if tail_bytes.len() != tail_len as usize {
        return Err(CompactErr::CorruptFormat);
      }
      (None, tail_off, tail_bytes)
    };

    let footer = match &full_buf {
      Some(buf) => SstFooter::decode(&buf[buf.len() - FOOTER_LEN..]),
      None => SstFooter::decode(&tail_bytes[tail_bytes.len() - FOOTER_LEN..]),
    }
    .map_err(|_| CompactErr::CorruptFormat)?;

    let idx_off = footer.index_off;
    let idx_len = footer.index_len;
    let idx_end = idx_off
      .checked_add(u64::from(idx_len))
      .ok_or(CompactErr::CorruptFormat)?;

    let owned_idx;
    let index_slice: &[u8] = match &full_buf {
      Some(buf) => {
        let s = usize::try_from(idx_off).map_err(|_| CompactErr::CorruptFormat)?;
        let e = s
          .checked_add(idx_len as usize)
          .ok_or(CompactErr::CorruptFormat)?;
        buf.get(s..e).ok_or(CompactErr::CorruptFormat)?
      }
      None if idx_off >= tail_off && idx_end <= size => {
        let s = (idx_off - tail_off) as usize;
        let e = s + idx_len as usize;
        tail_bytes.get(s..e).ok_or(CompactErr::CorruptFormat)?
      }
      None => {
        owned_idx = obj
          .range_read(
            &obj_key,
            RangeSpec {
              off: idx_off,
              len: idx_len,
            },
          )
          .await
          .map_err(map_obj_err)?;
        &owned_idx
      }
    };

    let index = SstIndexRef::decode_checked(index_slice).map_err(|_| CompactErr::CorruptFormat)?;
    let start_bound = range.and_then(|r| r.start_key.as_deref());
    let end_bound = range.and_then(|r| r.end_key.as_deref());
    let mut blocks = Vec::with_capacity(index.len());
    for i in 0..index.len() {
      let Some(entry) = index.get(i) else {
        continue;
      };
      if resume_after.is_some_and(|r| entry.last_key <= r) {
        continue;
      }
      if start_bound.is_some_and(|s| entry.last_key < s) {
        continue;
      }
      if end_bound.is_some_and(|e| entry.first_key >= e) {
        break;
      }
      blocks.push(entry.handle);
    }

    Ok((
      Self {
        obj_key,
        sst_id,
        full_buf,
        blocks,
        next_block_idx: 0,
        cur_entries: VecDeque::new(),
      },
      size,
    ))
  }

  async fn next_entry<O: ObjStore>(&mut self, obj: &O) -> CompactResult<(Option<BlockEntry>, u64)> {
    loop {
      if let Some(entry) = self.cur_entries.pop_front() {
        return Ok((Some(entry), 0));
      }
      let Some(handle) = self.blocks.get(self.next_block_idx).copied() else {
        return Ok((None, 0));
      };
      self.next_block_idx += 1;

      let decoded = match &self.full_buf {
        Some(buf) => {
          let s = usize::try_from(handle.off).map_err(|_| CompactErr::CorruptFormat)?;
          let e = s
            .checked_add(handle.len as usize)
            .ok_or(CompactErr::CorruptFormat)?;
          let raw = buf.get(s..e).ok_or(CompactErr::CorruptFormat)?;
          DataBlock::decode(raw).map_err(|_| CompactErr::CorruptFormat)?
        }
        None => {
          let raw = obj
            .range_read(
              &self.obj_key,
              RangeSpec {
                off: handle.off,
                len: handle.len,
              },
            )
            .await
            .map_err(map_obj_err)?;
          DataBlock::decode(&raw).map_err(|_| CompactErr::CorruptFormat)?
        }
      };
      let items = decoded.entry_li().map_err(|_| CompactErr::CorruptFormat)?;
      self.cur_entries.extend(items);
      if !self.cur_entries.is_empty() {
        return Ok((self.cur_entries.pop_front(), u64::from(handle.len)));
      }
    }
  }
}

#[derive(Eq, PartialEq)]
struct MergeHeapItem {
  entry: BlockEntry,
  sst_id: u64,
  rank: usize,
}

impl Ord for MergeHeapItem {
  fn cmp(&self, other: &Self) -> Ordering {
    other
      .entry
      .key
      .cmp(&self.entry.key)
      .then_with(|| self.sst_id.cmp(&other.sst_id))
      .then_with(|| self.rank.cmp(&other.rank))
  }
}

impl PartialOrd for MergeHeapItem {
  fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
    Some(self.cmp(other))
  }
}

pub(crate) struct StreamCtx<'a> {
  pub(crate) job: &'a CompactionJob,
  pub(crate) worker_id: &'a str,
  pub(crate) bottommost_level: u8,
  pub(crate) heartbeat_ms: u64,
  pub(crate) clock_override: Option<u64>,
  pub(crate) released: Option<&'a Cell<bool>>,
  pub(crate) retry_cas: bool,
  pub(crate) heartbeat_outputs: &'a [SstId],
}

fn cur_ts(clock_override: Option<u64>) -> CompactResult<u64> {
  match clock_override {
    Some(ms) => Ok(ms),
    None => try_now_ms()
      .map_err(|_| CompactErr::Internal("hio runtime monotonic clock unavailable".into())),
  }
}

/// Stateful k-way streaming SST merger supporting bounded key ranges, resume cursors,
/// incremental part splitting, tiered builders, and bottommost space accounting.
pub(crate) struct MergeStream {
  cursors: Vec<StreamCursor>,
  heap: BinaryHeap<MergeHeapItem>,
  total_input_bytes: u64,
  bytes_done: u64,
  last_key: Option<Vec<u8>>,
  last_hb_ms: u64,
  range: CompactionRange,
  resume_after: Option<Vec<u8>>,
  drop_tombstone: bool,
}

impl MergeStream {
  pub(crate) async fn open<O: ObjStore>(
    store: &CompactionsStore<O>,
    ctx: &StreamCtx<'_>,
    range: Option<&CompactionRange>,
    resume_after: Option<&[u8]>,
  ) -> CompactResult<Option<Self>> {
    let obj = store.inner();
    let scope = store.scope();
    let mut cursors = Vec::with_capacity(ctx.job.input_sst_li.len());
    let mut total_input_bytes = 0_u64;

    for &sst_id in &ctx.job.input_sst_li {
      if ctx.released.is_some_and(Cell::get) {
        return Ok(None);
      }
      let key = sst_obj_key(scope, sst_id)?;
      let (cursor, size) = StreamCursor::open(obj, key, sst_id.0, range, resume_after).await?;
      total_input_bytes = total_input_bytes.saturating_add(size);
      cursors.push(cursor);
    }

    let mut heap = BinaryHeap::with_capacity(cursors.len());
    let mut bytes_done = 0_u64;
    for (rank, cursor) in cursors.iter_mut().enumerate() {
      if ctx.released.is_some_and(Cell::get) {
        return Ok(None);
      }
      let (first, read_b) = cursor.next_entry(obj).await?;
      bytes_done = bytes_done.saturating_add(read_b);
      if let Some(entry) = first {
        heap.push(MergeHeapItem {
          entry,
          sst_id: cursor.sst_id,
          rank,
        });
      }
    }

    Ok(Some(Self {
      cursors,
      heap,
      total_input_bytes,
      bytes_done,
      last_key: resume_after.map(<[u8]>::to_vec),
      last_hb_ms: cur_ts(ctx.clock_override)?,
      range: range.cloned().unwrap_or_else(CompactionRange::full),
      resume_after: resume_after.map(<[u8]>::to_vec),
      drop_tombstone: ctx.job.target_level >= ctx.bottommost_level,
    }))
  }

  pub(crate) async fn next_part<O: ObjStore, C: SpaceKeyClassifier, F: FnMut(SpaceUsageDelta)>(
    &mut self,
    store: &CompactionsStore<O>,
    ctx: &StreamCtx<'_>,
    build_opts: PartBuildOpts<'_>,
    mut space_acc: Option<&mut BottommostSpaceAcc<'_, C, F>>,
  ) -> CompactResult<PartOutcome> {
    let (mut builder, compression, filter_policy, block_size_byte) = build_sst_builder(
      ctx.job.target_level,
      build_opts.tier_spec,
      build_opts.tier_cfg,
    )?;
    let mut written_entries = 0_usize;
    let mut raw_kv_bytes = 0_u64;
    let mut last_written_key: Option<Vec<u8>> = None;
    let obj = store.inner();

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
        if !(self.drop_tombstone && entry.kind == EntryKind::Delete) {
          if let Some(acc) = space_acc.as_deref_mut()
            && entry.kind == EntryKind::Put
          {
            acc.observe_live(&entry.key, &entry.val);
          }
          builder
            .push(&entry.key, entry.kind, &entry.val)
            .map_err(map_fmt_err)?;
          written_entries += 1;
          raw_kv_bytes = raw_kv_bytes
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

      let (next, read_b) = self.cursors[rank].next_entry(obj).await?;
      if read_b > 0 {
        self.bytes_done = self.bytes_done.saturating_add(read_b);
        if ctx.heartbeat_ms > 0 {
          let now_ms = cur_ts(ctx.clock_override)?;
          if now_ms.saturating_sub(self.last_hb_ms) >= ctx.heartbeat_ms {
            let progress = CompactProgress {
              job_id: ctx.job.id,
              processed_byte: self.bytes_done.min(self.total_input_bytes),
              total_byte: self.total_input_bytes.max(self.bytes_done),
              output_sst_li: ctx.heartbeat_outputs.to_vec(),
              updated_ms: now_ms,
            };
            heartbeat_once(store, ctx, progress).await?;
            self.last_hb_ms = now_ms;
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
          sst_id: self.cursors[rank].sst_id,
          rank,
        });
      }

      if build_opts.max_output_bytes > 0
        && raw_kv_bytes >= build_opts.max_output_bytes
        && !self.heap.is_empty()
      {
        let scratch_bytes = builder.scratch_bytes();
        let built = builder.finish().map_err(map_fmt_err)?;
        let report = TierSstReport {
          target_level: ctx.job.target_level,
          block_size_byte,
          compression,
          filter_policy,
          raw_kv_bytes,
          encoded_bytes: built.bytes.len() as u64,
          block_cnt: built.block_cnt,
          entry_cnt: written_entries,
          scratch_bytes,
        };
        return Ok(PartOutcome::Part {
          bytes: built.bytes,
          last_key: last_written_key.unwrap_or(built.max_key),
          report,
          done: false,
        });
      }
    }

    if written_entries == 0 {
      return Ok(PartOutcome::EmptyDone);
    }
    let scratch_bytes = builder.scratch_bytes();
    let built = builder.finish().map_err(map_fmt_err)?;
    let report = TierSstReport {
      target_level: ctx.job.target_level,
      block_size_byte,
      compression,
      filter_policy,
      raw_kv_bytes,
      encoded_bytes: built.bytes.len() as u64,
      block_cnt: built.block_cnt,
      entry_cnt: written_entries,
      scratch_bytes,
    };
    Ok(PartOutcome::Part {
      bytes: built.bytes,
      last_key: last_written_key.unwrap_or(built.max_key),
      report,
      done: true,
    })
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
  let ctx = StreamCtx {
    job,
    worker_id: cfg.worker_id,
    bottommost_level: cfg.bottommost_level,
    heartbeat_ms: 0,
    clock_override: Some(job.heartbeat_ms),
    released: None,
    retry_cas: false,
    heartbeat_outputs: &[],
  };
  let Some(mut stream) = MergeStream::open(store, &ctx, cfg.key_range, None).await? else {
    return Ok(None);
  };
  let is_bottommost = job.target_level >= cfg.bottommost_level;
  let mut acc = BottommostSpaceAcc::new(classifier, &mut space_sink);
  let out = stream
    .next_part(
      store,
      &ctx,
      PartBuildOpts {
        tier_spec: None,
        tier_cfg: cfg.tier_cfg,
        max_output_bytes: 0,
      },
      if is_bottommost { Some(&mut acc) } else { None },
    )
    .await?;
  acc.finish();
  match out {
    PartOutcome::Aborted | PartOutcome::EmptyDone => Ok(None),
    PartOutcome::Part { bytes, report, .. } => Ok(Some((bytes, report))),
  }
}

async fn heartbeat_once<O: ObjStore>(
  store: &CompactionsStore<O>,
  ctx: &StreamCtx<'_>,
  progress: CompactProgress,
) -> CompactResult<()> {
  let limit = if ctx.retry_cas { 16 } else { 1 };
  for _ in 0..limit {
    match store
      .heartbeat_job(ctx.job.id, ctx.worker_id, ctx.job.epoch, progress.clone())
      .await
    {
      Ok(_) => return Ok(()),
      Err(CompactErr::CasConflict) if ctx.retry_cas => {}
      Err(err) => return Err(err),
    }
  }
  Err(CompactErr::CasConflict)
}
