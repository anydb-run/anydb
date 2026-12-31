// External hash-partitioned spill path for `WindowExec`.

use crate::{
  chunk::DataChunk as WindowSpillChunk,
  runtime_filter::salted_partition,
  spill::{HioSpillDevice, RunFilterKind, SpillManager, SpillRunReader, context_spill},
};

/// Partition fanout of one external window hash-partition pass.
const WINDOW_PART_CNT: u16 = 16;

/// Rows accumulated per hash partition before sealing one spill run.
const WINDOW_SPILL_BATCH_ROW_CNT: usize = 256;

/// Maximum recursive hash-partition depth before reporting `WorkMemExceeded`.
const WINDOW_MAX_SPILL_DEPTH: u8 = 4;

/// Computes a depth-seeded hash partition in `0..WINDOW_PART_CNT`.
#[inline]
fn window_partition(key: &[u8], depth: u8) -> usize {
  salted_partition(key, depth, WINDOW_PART_CNT)
}

/// Returns the shared non-empty `PARTITION BY` column list when every window
/// spec can be evaluated independently per partition key.
fn shared_partition_col_li(spec_li: &[WindowSpec]) -> Option<&[usize]> {
  let first = spec_li.first()?;
  if first.partition_col_li.is_empty() {
    return None;
  }
  if spec_li
    .iter()
    .skip(1)
    .all(|spec| spec.partition_col_li == first.partition_col_li)
  {
    Some(&first.partition_col_li)
  } else {
    None
  }
}

/// One pending recursive partition frame for external window evaluation.
struct WindowSpillFrame {
  depth: u8,
  spill: SpillManager<HioSpillDevice>,
  part_cursor: u16,
}

/// Active external spill state owned by [`WindowExec`].
struct WindowSpillState {
  input_ty: Vec<SqlType>,
  part_col_li: Vec<usize>,
  frame_li: Vec<WindowSpillFrame>,
  out: Option<WindowOut>,
}

impl WindowSpillState {
  fn drop_all_runs(&mut self) {
    for frame in &mut self.frame_li {
      frame.spill.clear();
    }
    self.frame_li.clear();
    self.out = None;
  }
}

/// Buffers columnar batches per hash partition and seals compact runs via `SpillManager`.
struct WindowPartWriter {
  part_col_li: Vec<usize>,
  key_buf: PartitionKey,
  chunk_li: Vec<Option<WindowSpillChunk>>,
  buf_byte: usize,
  budget: usize,
  depth: u8,
}

impl WindowPartWriter {
  fn new(part_col_li: Vec<usize>, depth: u8, budget: usize) -> Self {
    let chunk_li = (0..usize::from(WINDOW_PART_CNT)).map(|_| None).collect();
    Self {
      part_col_li,
      key_buf: PartitionKey::new(),
      chunk_li,
      buf_byte: 0,
      budget,
      depth,
    }
  }

  async fn push_chunk<D: SqlDialect, P: SysViewHostSpi, B: KvStore>(
    &mut self,
    manager: &mut SpillManager<HioSpillDevice>,
    chunk: &WindowSpillChunk,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<()> {
    if chunk.is_empty() {
      return Ok(());
    }
    let part_cnt = usize::from(WINDOW_PART_CNT);
    let mut part_idx_li: Vec<Vec<usize>> = (0..part_cnt).map(|_| Vec::new()).collect();
    {
      let mut col_buf: Vec<Datum<'_>> = Vec::with_capacity(chunk.col_len());
      for row_idx in 0..chunk.row_len() {
        ctx.tick(row_idx)?;
        chunk.datum_li_into(row_idx, &mut col_buf)?;
        encode_eq_key_col_li(&col_buf, &self.part_col_li, &mut self.key_buf)?;
        let part = window_partition(self.key_buf.as_slice(), self.depth);
        if let Some(slot) = part_idx_li.get_mut(part) {
          slot.push(row_idx);
        }
      }
    }
    for (part, idx_li) in part_idx_li.into_iter().enumerate() {
      if idx_li.is_empty() {
        continue;
      }
      let slice = chunk.select(&idx_li)?;
      let slice_byte = slice.byte_len();
      if self.buf_byte.saturating_add(slice_byte) > self.budget {
        self.flush_all(manager, ctx).await?;
      }
      let full = {
        let Some(slot) = self.chunk_li.get_mut(part) else {
          continue;
        };
        let before = slot.as_ref().map_or(0, WindowSpillChunk::byte_len);
        match slot.as_mut() {
          Some(existing) => existing.append(&slice)?,
          None => *slot = Some(slice),
        }
        let after = slot.as_ref().map_or(0, WindowSpillChunk::byte_len);
        self.buf_byte = self.buf_byte.saturating_sub(before).saturating_add(after);
        slot
          .as_ref()
          .is_some_and(|c| c.row_len() >= WINDOW_SPILL_BATCH_ROW_CNT)
          || self.buf_byte > self.budget
      };
      if full && let Ok(part_u16) = u16::try_from(part) {
        self.flush_part(manager, part_u16, ctx).await?;
      }
    }
    Ok(())
  }

  async fn flush_part<D: SqlDialect, P: SysViewHostSpi, B: KvStore>(
    &mut self,
    manager: &mut SpillManager<HioSpillDevice>,
    part: u16,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<()> {
    let Some(slot) = self.chunk_li.get_mut(usize::from(part)) else {
      return Ok(());
    };
    let Some(chunk) = slot.take() else {
      return Ok(());
    };
    self.buf_byte = self.buf_byte.saturating_sub(chunk.byte_len());
    if chunk.is_empty() {
      return Ok(());
    }
    manager
      .write_run(part, &chunk, RunFilterKind::None, ctx)
      .await?;
    Ok(())
  }

  async fn finish<D: SqlDialect, P: SysViewHostSpi, B: KvStore>(
    &mut self,
    manager: &mut SpillManager<HioSpillDevice>,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<()> {
    self.flush_all(manager, ctx).await?;
    Ok(())
  }

  async fn flush_all<D: SqlDialect, P: SysViewHostSpi, B: KvStore>(
    &mut self,
    manager: &mut SpillManager<HioSpillDevice>,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<()> {
    for part in 0..WINDOW_PART_CNT {
      self.flush_part(manager, part, ctx).await?;
    }
    Ok(())
  }
}

/// Retained bytes of buffered seed chunks.
fn window_chunk_li_byte(chunk_li: &[WindowSpillChunk]) -> usize {
  chunk_li.iter().fold(0usize, |used, chunk| {
    used
      .saturating_add(chunk.byte_len())
      .saturating_add(size_of::<WindowSpillChunk>())
  })
}

/// Conservative working memory needed to evaluate one bucket of `row_cnt` rows.
fn window_eval_reserve_byte(row_cnt: usize, spec_cnt: usize) -> usize {
  let per_row = size_of::<OwnedDatum>()
    .saturating_add(size_of::<(u32, u32)>())
    .saturating_add(7 * size_of::<usize>());
  let fixed = 192usize.saturating_add(spec_cnt.max(1).saturating_mul(32));
  row_cnt.saturating_mul(per_row).saturating_add(fixed)
}

/// Checks whether a spilled partition holds at least two distinct partition keys
/// without retaining more than one encoded key in memory.
async fn has_multiple_part_keys<D: SqlDialect, P: SysViewHostSpi, B: KvStore>(
  first_key: &mut Option<PartitionKey>,
  part_col_li: &[usize],
  reader_li: &mut [SpillRunReader<HioSpillDevice>],
  ctx: &mut ExecContext<D, P, B>,
) -> Result<bool> {
  let mut key_buf = PartitionKey::new();
  for reader in reader_li {
    while let Some(chunk) = reader.next_chunk(ctx).await? {
      ctx.checkpoint().await?;
      let mut col_buf: Vec<Datum<'_>> = Vec::with_capacity(chunk.col_len());
      for row_idx in 0..chunk.row_len() {
        ctx.tick(row_idx)?;
        chunk.datum_li_into(row_idx, &mut col_buf)?;
        encode_eq_key_col_li(&col_buf, part_col_li, &mut key_buf)?;
        match first_key.as_ref() {
          Some(first) if first.as_slice() != key_buf.as_slice() => return Ok(true),
          Some(_) => {}
          None => *first_key = Some(key_buf.clone()),
        }
      }
    }
  }
  Ok(false)
}

impl<B: KvStore> WindowExec<B> {
  fn can_spill<D: SqlDialect, P: SysViewHostSpi>(&self, ctx: &ExecContext<D, P, B>) -> bool {
    self.spill.is_some() || ctx.spill_dir.is_some()
  }

  async fn start_spill<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    input_ty: Vec<SqlType>,
    part_col_li: Vec<usize>,
    chunk_li: Vec<DataChunk>,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<()> {
    let mut manager = match self.spill.take() {
      Some(manager) => manager,
      None => context_spill(ctx)?,
    };
    let budget = effective_work_mem(self.work_mem, ctx);
    let retained_byte = window_chunk_li_byte(&chunk_li);
    let writer_budget = budget.saturating_sub(retained_byte).max(1);
    let mut writer = WindowPartWriter::new(part_col_li.clone(), 0, writer_budget);
    for chunk in chunk_li {
      writer.push_chunk(&mut manager, &chunk, ctx).await?;
    }
    while let Some(chunk) = Box::pin(self.input.next_chunk(ctx)).await? {
      ctx.checkpoint().await?;
      writer.push_chunk(&mut manager, &chunk, ctx).await?;
    }
    writer.finish(&mut manager, ctx).await?;
    self.spill_state = Some(Box::new(WindowSpillState {
      input_ty,
      part_col_li,
      frame_li: vec![WindowSpillFrame {
        depth: 0,
        spill: manager,
        part_cursor: 0,
      }],
      out: None,
    }));
    self.spilling = true;
    self.initialized = true;
    Ok(())
  }

  /// Repartitions an overflowing hash bucket into `WINDOW_PART_CNT` sub-buckets.
  async fn repartition_top_part<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    part: u16,
    depth: u8,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<()> {
    if depth >= WINDOW_MAX_SPILL_DEPTH {
      return Err(Error::WorkMemExceeded);
    }
    let next_depth = depth.saturating_add(1);
    let Some(state) = self.spill_state.as_mut() else {
      return Err(Error::WorkMemExceeded);
    };
    let Some(frame) = state.frame_li.last_mut() else {
      return Err(Error::WorkMemExceeded);
    };
    let Some(mut child_spill) = frame.spill.fresh() else {
      return Err(Error::WorkMemExceeded);
    };
    let mut reader_li = frame
      .spill
      .part_reader_li(part, &state.input_ty, None, ctx)
      .await?;
    let budget = effective_work_mem(self.work_mem, ctx);
    let mut writer = WindowPartWriter::new(state.part_col_li.clone(), next_depth, budget);
    for reader in &mut reader_li {
      while let Some(chunk) = reader.next_chunk(ctx).await? {
        ctx.checkpoint().await?;
        writer.push_chunk(&mut child_spill, &chunk, ctx).await?;
      }
    }
    drop(reader_li);
    writer.finish(&mut child_spill, ctx).await?;
    frame.spill.drop_part(part);
    state.frame_li.push(WindowSpillFrame {
      depth: next_depth,
      spill: child_spill,
      part_cursor: 0,
    });
    Ok(())
  }

  /// Evaluates one spilled hash bucket at a time, streaming output chunks.
  async fn next_spill_chunk<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<Option<DataChunk>> {
    let budget = effective_work_mem(self.work_mem, ctx);
    loop {
      ctx.checkpoint().await?;
      if let Some(state) = self.spill_state.as_mut()
        && let Some(out) = state.out.as_mut()
      {
        if let Some(page) = out.next_page(&self.out_ty)? {
          return Ok(Some(page));
        }
        state.out = None;
      }
      let next_part = {
        let Some(state) = self.spill_state.as_mut() else {
          return Ok(None);
        };
        let Some(frame) = state.frame_li.last_mut() else {
          return Ok(None);
        };
        if frame.part_cursor >= WINDOW_PART_CNT {
          if let Some(mut done_frame) = state.frame_li.pop() {
            done_frame.spill.clear();
          }
          continue;
        }
        let part = frame.part_cursor;
        let depth = frame.depth;
        frame.part_cursor = part.saturating_add(1);
        if frame.spill.part_row_cnt(part) == 0 {
          continue;
        }
        (part, depth)
      };
      let (part, depth) = next_part;
      let mut bucket_chunk_li = Vec::new();
      let mut bucket_byte = 0usize;
      let mut bucket_row_cnt = 0usize;
      let mut overflow = false;
      let mut multi_key = false;
      {
        let Some(state) = self.spill_state.as_mut() else {
          return Ok(None);
        };
        let Some(frame) = state.frame_li.last_mut() else {
          return Ok(None);
        };
        let mut reader_li = frame
          .spill
          .part_reader_li(part, &state.input_ty, None, ctx)
          .await?;
        let mut mem_guard = ctx.reserve_mem(0)?;
        let mut first_key: Option<PartitionKey> = None;
        let mut key_buf = PartitionKey::new();
        let mut reader_idx = 0usize;
        'load: while let Some(reader) = reader_li.get_mut(reader_idx) {
          while let Some(chunk) = reader.next_chunk(ctx).await? {
            ctx.checkpoint().await?;
            if !multi_key {
              let mut col_buf: Vec<Datum<'_>> = Vec::with_capacity(chunk.col_len());
              for row_idx in 0..chunk.row_len() {
                ctx.tick(row_idx)?;
                chunk.datum_li_into(row_idx, &mut col_buf)?;
                encode_eq_key_col_li(&col_buf, &state.part_col_li, &mut key_buf)?;
                match first_key.as_ref() {
                  Some(first) if first.as_slice() != key_buf.as_slice() => {
                    multi_key = true;
                    break;
                  }
                  Some(_) => {}
                  None => first_key = Some(key_buf.clone()),
                }
              }
            }
            let chunk_byte = chunk.byte_len().saturating_add(size_of::<DataChunk>());
            let next_row_cnt = bucket_row_cnt.saturating_add(chunk.row_len());
            let next_byte = bucket_byte
              .saturating_add(chunk_byte)
              .saturating_add(window_eval_reserve_byte(next_row_cnt, self.spec_li.len()));
            if next_byte > budget || mem_guard.grow(chunk_byte).is_err() {
              overflow = true;
              break 'load;
            }
            bucket_byte = bucket_byte.saturating_add(chunk_byte);
            bucket_row_cnt = next_row_cnt;
            bucket_chunk_li.push(chunk);
          }
          reader_idx = reader_idx.saturating_add(1);
        }
        if overflow && !multi_key && depth < WINDOW_MAX_SPILL_DEPTH {
          multi_key = has_multiple_part_keys(
            &mut first_key,
            &state.part_col_li,
            reader_li.get_mut(reader_idx..).unwrap_or(&mut []),
            ctx,
          )
          .await?;
        }
        drop(reader_li);
        drop(mem_guard);
      }
      if overflow {
        drop(bucket_chunk_li);
        if multi_key && depth < WINDOW_MAX_SPILL_DEPTH {
          self.repartition_top_part(part, depth, ctx).await?;
          continue;
        }
        return Err(Error::WorkMemExceeded);
      }
      let batch = WindowBatch::from_chunks(bucket_chunk_li)?;
      let out = match self.eval_batch(batch, ctx).await {
        Ok(out) => out,
        Err(Error::WorkMemExceeded) if multi_key && depth < WINDOW_MAX_SPILL_DEPTH => {
          self.repartition_top_part(part, depth, ctx).await?;
          continue;
        }
        Err(err) => return Err(err),
      };
      if let Some(state) = self.spill_state.as_mut()
        && let Some(frame) = state.frame_li.last_mut()
      {
        frame.spill.drop_part(part);
        state.out = Some(out);
      }
    }
  }
}
