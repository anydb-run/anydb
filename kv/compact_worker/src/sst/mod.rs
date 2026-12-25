//! Unified `anydb_kv_format` SST streaming reader and k-way merge stream.

use core::{
  cell::Cell,
  cmp::{Ordering, Reverse},
};
use std::collections::BinaryHeap;

use anydb_kv_compact_spi::{CompactionRange, CompactionsStore, JobTierSpec, map_obj_err};
use anydb_kv_format::{
  BlockEntry, BlockHandle, DataBlock, DataBlockScanState, EntryKind, FILTER_HEADER_LEN,
  FILTER_MAGIC, FOOTER_LEN, FilterKeyDomain, SST_TAIL_PREFETCH_BYTES, SstFooter, SstIndexRef,
  slice_in_window,
};
use anydb_spi_compact::{CompactErr, CompactProgress, CompactResult, CompactionJob, SstId};
use anydb_spi_obj::{ObjKey, ObjStore, RangeSpec};

use crate::{
  runner_exec::{heartbeat_cas, job_mono_ms, job_wall_ms},
  tier::{TierCompactCfg, TierSstReport, build_sst_builder_with_domain},
  usage_acc::{BottommostSpaceAcc, SpaceKeyClassifier, SpaceUsageDelta},
};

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

const SMALL_SST_GET_BYTES: u64 = SST_TAIL_PREFETCH_BYTES as u64;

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

fn map_fmt_err(err: anydb_kv_format::FormatErr) -> CompactErr {
  CompactErr::Internal(err.to_string().into())
}

struct StreamCursor {
  obj_key: ObjKey,
  full_buf: Option<Vec<u8>>,
  blocks: Vec<BlockHandle>,
  next_block_idx: usize,
  cur_block: Option<DataBlock>,
  scan_state: DataBlockScanState,
  last_block_key: Vec<u8>,
  has_cur_key: bool,
  key_domain: FilterKeyDomain,
}

fn collect_range_blocks(
  index: &SstIndexRef<'_>,
  resume_after: Option<&[u8]>,
  start_bound: Option<&[u8]>,
  end_bound: Option<&[u8]>,
  prev_ge_end: &mut bool,
  out: &mut Vec<BlockHandle>,
) -> CompactResult<()> {
  let seek_target = match (resume_after, start_bound) {
    (Some(r), Some(s)) => Some(if r >= s { r } else { s }),
    (Some(r), None) => Some(r),
    (None, Some(s)) => Some(s),
    (None, None) => None,
  };
  let mut cursor = match seek_target {
    Some(target) => index.seek(target),
    None => index.cursor(),
  };
  while cursor.valid() {
    if *prev_ge_end {
      break;
    }
    let (sep_key, handle) = cursor.entry().map_err(|_| CompactErr::CorruptFormat)?;
    let skip_resume = resume_after.is_some_and(|r| sep_key <= r);
    let skip_start = start_bound.is_some_and(|s| sep_key < s);
    if !skip_resume && !skip_start {
      out.push(handle);
    }
    if end_bound.is_some_and(|e| sep_key >= e) {
      *prev_ge_end = true;
    }
    if !cursor.advance() {
      break;
    }
  }
  Ok(())
}

async fn load_sst_slice<O: ObjStore>(
  obj: &O,
  obj_key: &ObjKey,
  full_buf: Option<&[u8]>,
  tail_off: u64,
  tail_bytes: &[u8],
  handle: BlockHandle,
) -> CompactResult<Vec<u8>> {
  if let Some(buf) = full_buf {
    let s = usize::try_from(handle.off).map_err(|_| CompactErr::CorruptFormat)?;
    let e = s
      .checked_add(handle.len as usize)
      .ok_or(CompactErr::CorruptFormat)?;
    return buf
      .get(s..e)
      .map(<[u8]>::to_vec)
      .ok_or(CompactErr::CorruptFormat);
  }
  if let Some(slice) = slice_in_window(tail_bytes, tail_off, handle.off, handle.len) {
    return Ok(slice.to_vec());
  }
  let read = obj
    .range_read(
      obj_key,
      RangeSpec {
        off: handle.off,
        len: handle.len,
      },
    )
    .await
    .map_err(map_obj_err)?;
  if read.len() != handle.len as usize {
    return Err(CompactErr::CorruptFormat);
  }
  Ok(read)
}

impl StreamCursor {
  async fn open<O: ObjStore>(
    obj: &O,
    obj_key: ObjKey,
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
      let tail_off = size.saturating_sub(SST_TAIL_PREFETCH_BYTES as u64);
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

    let key_domain = if footer.filter_len >= FILTER_HEADER_LEN as u32 {
      let hdr_bytes = load_sst_slice(
        obj,
        &obj_key,
        full_buf.as_deref(),
        tail_off,
        &tail_bytes,
        BlockHandle {
          off: footer.filter_off,
          len: FILTER_HEADER_LEN as u32,
        },
      )
      .await?;
      if hdr_bytes[..4] != FILTER_MAGIC {
        return Err(CompactErr::CorruptFormat);
      }
      FilterKeyDomain::from_tag(hdr_bytes[7]).map_err(|_| CompactErr::CorruptFormat)?
    } else {
      FilterKeyDomain::FullKey
    };

    if footer.index_len == 0 {
      return Err(CompactErr::CorruptFormat);
    }
    let index_bytes = load_sst_slice(
      obj,
      &obj_key,
      full_buf.as_deref(),
      tail_off,
      &tail_bytes,
      BlockHandle {
        off: footer.index_off,
        len: footer.index_len,
      },
    )
    .await?;

    let index = SstIndexRef::decode_checked(&index_bytes).map_err(|_| CompactErr::CorruptFormat)?;
    let start_bound = range.and_then(|r| r.start_key.as_deref());
    let end_bound = range.and_then(|r| r.end_key.as_deref());
    let mut blocks = Vec::new();
    let mut prev_ge_end = false;

    if index.is_partitioned() {
      let mut part_handles = Vec::new();
      let mut top_ge_end = false;
      collect_range_blocks(
        &index,
        resume_after,
        start_bound,
        end_bound,
        &mut top_ge_end,
        &mut part_handles,
      )?;
      for part_handle in part_handles {
        let part_raw = load_sst_slice(
          obj,
          &obj_key,
          full_buf.as_deref(),
          tail_off,
          &tail_bytes,
          part_handle,
        )
        .await?;
        let part_idx =
          SstIndexRef::decode_checked(&part_raw).map_err(|_| CompactErr::CorruptFormat)?;
        collect_range_blocks(
          &part_idx,
          resume_after,
          start_bound,
          end_bound,
          &mut prev_ge_end,
          &mut blocks,
        )?;
        if prev_ge_end {
          break;
        }
      }
    } else {
      collect_range_blocks(
        &index,
        resume_after,
        start_bound,
        end_bound,
        &mut prev_ge_end,
        &mut blocks,
      )?;
    }

    Ok((
      Self {
        obj_key,
        full_buf,
        blocks,
        next_block_idx: 0,
        cur_block: None,
        scan_state: DataBlockScanState::default(),
        last_block_key: Vec::new(),
        has_cur_key: false,
        key_domain,
      },
      size,
    ))
  }

  async fn next_entry<O: ObjStore>(&mut self, obj: &O) -> CompactResult<(Option<BlockEntry>, u64)> {
    let mut read_bytes = 0_u64;
    loop {
      if let Some(block) = &self.cur_block {
        if let Some((key, kind, val)) = block
          .next_from(&mut self.scan_state)
          .map_err(|_| CompactErr::CorruptFormat)?
        {
          if self.has_cur_key && key <= self.last_block_key.as_slice() {
            return Err(CompactErr::CorruptFormat);
          }
          let entry = BlockEntry {
            key: key.to_vec(),
            kind,
            val: val.to_vec(),
          };
          self.last_block_key.clear();
          self.last_block_key.extend_from_slice(&entry.key);
          self.has_cur_key = true;
          return Ok((Some(entry), read_bytes));
        }
        self.cur_block = None;
      }

      let Some(handle) = self.blocks.get(self.next_block_idx).copied() else {
        return Ok((None, read_bytes));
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
          if raw.len() != handle.len as usize {
            return Err(CompactErr::CorruptFormat);
          }
          DataBlock::decode(&raw).map_err(|_| CompactErr::CorruptFormat)?
        }
      };
      decoded
        .start_scan(&mut self.scan_state)
        .map_err(|_| CompactErr::CorruptFormat)?;
      read_bytes = read_bytes.saturating_add(u64::from(handle.len));
      self.cur_block = Some(decoded);
    }
  }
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

pub(crate) struct StreamCtx<'a> {
  pub(crate) job: &'a CompactionJob,
  pub(crate) worker_id: &'a str,
  pub(crate) bottommost_level: u8,
  pub(crate) can_drop_tombstones: bool,
  pub(crate) input_level_li: &'a [(u8, SstId)],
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
    let obj = store.inner();
    let scope = store.scope();
    let mut level_map = ihash::HashMap::default();
    level_map.reserve(ctx.input_level_li.len());
    for &(lvl, sid) in ctx.input_level_li {
      if level_map.insert(sid, lvl).is_some() {
        return Err(CompactErr::InvalidInput(
          format!("duplicate sst_id {} in input_level_li", sid.0).into(),
        ));
      }
    }

    let mut ordered_inputs: Vec<(usize, u8, SstId)> =
      Vec::with_capacity(ctx.job.input_sst_li.len());
    let mut seen_inputs = ihash::HashSet::default();
    seen_inputs.reserve(ctx.job.input_sst_li.len());
    for (orig_idx, &id) in ctx.job.input_sst_li.iter().enumerate() {
      if !seen_inputs.insert(id) {
        return Err(CompactErr::InvalidInput(
          format!("duplicate sst_id {} in input_sst_li", id.0).into(),
        ));
      }
      let lvl = if ctx.job.input_sst_li.len() == 1 && ctx.input_level_li.is_empty() {
        0
      } else if let Some(&lvl) = level_map.get(&id) {
        lvl
      } else {
        return Err(CompactErr::InvalidInput(
          format!("missing authoritative level for input SST {}", id.0).into(),
        ));
      };
      ordered_inputs.push((orig_idx, lvl, id));
    }
    if !ctx.input_level_li.is_empty() && level_map.len() != ctx.job.input_sst_li.len() {
      return Err(CompactErr::InvalidInput(
        "input_level_li contains unknown sst_id not in input_sst_li".into(),
      ));
    }
    // Canonical precedence from oldest (rank 0) to newest (highest rank): (level DESC, sst_id ASC).
    ordered_inputs.sort_by(|a, b| {
      Reverse(a.1)
        .cmp(&Reverse(b.1))
        .then_with(|| a.2.cmp(&b.2))
        .then_with(|| a.0.cmp(&b.0))
    });

    let mut cursors = Vec::with_capacity(ordered_inputs.len());
    let mut total_input_bytes = 0_u64;

    for &(_, _, sst_id) in &ordered_inputs {
      if ctx.released.is_some_and(Cell::get) {
        return Ok(None);
      }
      let key = sst_obj_key(scope, sst_id)?;
      let (cursor, size) = StreamCursor::open(obj, key, range, resume_after).await?;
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
        heap.push(MergeHeapItem { entry, rank });
      }
    }

    let inherited_key_domain = if !cursors.is_empty()
      && cursors
        .iter()
        .all(|c| c.key_domain == FilterKeyDomain::UserKeyPrefix)
    {
      FilterKeyDomain::UserKeyPrefix
    } else {
      FilterKeyDomain::FullKey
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
      drop_tombstone: ctx.job.target_level >= ctx.bottommost_level && ctx.can_drop_tombstones,
      inherited_key_domain,
    }))
  }

  pub(crate) async fn next_part<O: ObjStore>(
    &mut self,
    store: &CompactionsStore<O>,
    ctx: &StreamCtx<'_>,
    build_opts: PartBuildOpts<'_>,
  ) -> CompactResult<PartOutcome> {
    self
      .next_part_inner(store, ctx, build_opts, None::<&mut fn(&[u8], &[u8])>)
      .await
  }

  async fn next_part_inner<O: ObjStore, F: FnMut(&[u8], &[u8])>(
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
          if let Some(cb) = on_live.as_deref_mut()
            && entry.kind == EntryKind::Put
          {
            cb(&entry.key, &entry.val);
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
          let mono_ms = job_mono_ms(ctx.clock_override)?;
          if mono_ms.saturating_sub(self.last_hb_mono_ms) >= ctx.heartbeat_ms {
            let wall_ms = job_wall_ms(ctx.clock_override)?;
            let progress = CompactProgress {
              job_id: ctx.job.id,
              processed_byte: self.bytes_done.min(self.total_input_bytes),
              total_byte: self.total_input_bytes.max(self.bytes_done),
              output_sst_li: ctx.heartbeat_outputs.to_vec(),
              updated_ms: wall_ms,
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
  let ext = store.load_job_ext(job.id).await?;
  let can_drop_tombstones = ext.as_ref().is_some_and(|e| e.can_drop_tombstones);
  let input_level_li = ext
    .as_ref()
    .map_or(&[][..], |e| e.input_level_li.as_slice());
  let ctx = StreamCtx {
    job,
    worker_id: cfg.worker_id,
    bottommost_level: cfg.bottommost_level,
    can_drop_tombstones,
    input_level_li,
    heartbeat_ms: 0,
    clock_override: Some(job.heartbeat_ms),
    released: None,
    retry_cas: false,
    heartbeat_outputs: &[],
  };
  let Some(mut stream) = MergeStream::open(store, &ctx, cfg.key_range, None).await? else {
    return Ok(None);
  };
  let is_bottommost = job.target_level >= cfg.bottommost_level && can_drop_tombstones;
  let mut acc = BottommostSpaceAcc::new(classifier, &mut space_sink);
  let out = if is_bottommost {
    let mut observe = |key: &[u8], val: &[u8]| acc.observe_live(key, val);
    stream
      .next_part_inner(
        store,
        &ctx,
        PartBuildOpts {
          tier_spec: None,
          tier_cfg: cfg.tier_cfg,
          max_output_bytes: 0,
        },
        Some(&mut observe),
      )
      .await?
  } else {
    stream
      .next_part(
        store,
        &ctx,
        PartBuildOpts {
          tier_spec: None,
          tier_cfg: cfg.tier_cfg,
          max_output_bytes: 0,
        },
      )
      .await?
  };
  acc.finish();
  match out {
    PartOutcome::Aborted | PartOutcome::EmptyDone => Ok(None),
    PartOutcome::Part { bytes, report, .. } => Ok(Some((bytes, report))),
  }
}
