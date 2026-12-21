// External hash-partitioned spill path for `WindowExec`.

use crate::{
  chunk::DataChunk as WindowSpillChunk,
  operator::encode_row_key_into,
  spill::{RunFilterKind, SpillBackend, SpillManager, SpillRunReader, context_spill},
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
  let h = ihash::hash64(key);
  if depth == 0 {
    return (h % u64::from(WINDOW_PART_CNT)) as usize;
  }
  let z = h
    .rotate_left((u32::from(depth).wrapping_mul(17)) & 63)
    .wrapping_add(u64::from(depth).wrapping_mul(0x9e37_79b9_7f4a_7c15));
  let mixed = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
  ((mixed ^ (mixed >> 27)) % u64::from(WINDOW_PART_CNT)) as usize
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
  spill: SpillManager<SpillBackend>,
  part_cursor: u16,
}

/// Active external spill state owned by [`WindowExec`].
struct WindowSpillState {
  input_ty: Vec<SqlType>,
  part_col_li: Vec<usize>,
  frame_li: Vec<WindowSpillFrame>,
  out_li: Vec<DataRow>,
  out_cursor: usize,
}

impl WindowSpillState {
  fn drop_all_runs(&mut self) {
    for frame in &mut self.frame_li {
      frame.spill.clear();
    }
    self.frame_li.clear();
    self.out_li.clear();
    self.out_cursor = 0;
  }
}

/// Buffers rows per hash partition and seals compact runs via `SpillManager`.
struct WindowPartWriter {
  input_ty: Vec<SqlType>,
  part_col_li: Vec<usize>,
  key_buf: Vec<u8>,
  buf_li: Vec<Vec<DataRow>>,
  buf_byte_li: Vec<usize>,
  buf_byte: usize,
  budget: usize,
  depth: u8,
}

impl WindowPartWriter {
  fn new(input_ty: Vec<SqlType>, part_col_li: Vec<usize>, depth: u8, budget: usize) -> Self {
    let buf_li = (0..usize::from(WINDOW_PART_CNT))
      .map(|_| Vec::new())
      .collect();
    Self {
      input_ty,
      part_col_li,
      key_buf: Vec::new(),
      buf_li,
      buf_byte_li: vec![0; usize::from(WINDOW_PART_CNT)],
      buf_byte: 0,
      budget,
      depth,
    }
  }

  async fn push_row<D: SqlDialect, P: SysViewHostSpi, B: KvClient>(
    &mut self,
    manager: &mut SpillManager<SpillBackend>,
    row: DataRow,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<()> {
    let row_byte = row_work_mem_byte(&row);
    encode_row_key_into(&row, &self.part_col_li, &mut self.key_buf)?;
    let part = window_partition(&self.key_buf, self.depth);
    if row_byte > self.budget {
      if let Ok(part_u16) = u16::try_from(part) {
        let chunk = WindowSpillChunk::from_owned_row_li(self.input_ty.clone(), vec![row])?;
        manager
          .write_run(part_u16, &chunk, RunFilterKind::None, ctx)
          .await?;
      }
      return Ok(());
    }
    if self.buf_byte.saturating_add(row_byte) > self.budget {
      self.flush_all(manager, ctx).await?;
    }
    let mut part_byte = self.buf_byte_li.get(part).copied().unwrap_or(0);
    let full = {
      let Some(buf) = self.buf_li.get_mut(part) else {
        return Ok(());
      };
      buf.push(row);
      part_byte = part_byte.saturating_add(row_byte);
      self.buf_byte = self.buf_byte.saturating_add(row_byte);
      buf.len() >= WINDOW_SPILL_BATCH_ROW_CNT || part_byte > self.budget
    };
    if let Some(slot) = self.buf_byte_li.get_mut(part) {
      *slot = part_byte;
    }
    if full && let Ok(part_u16) = u16::try_from(part) {
      self.flush_part(manager, part_u16, ctx).await?;
    }
    Ok(())
  }

  async fn flush_part<D: SqlDialect, P: SysViewHostSpi, B: KvClient>(
    &mut self,
    manager: &mut SpillManager<SpillBackend>,
    part: u16,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<()> {
    let Some(buf) = self.buf_li.get_mut(usize::from(part)) else {
      return Ok(());
    };
    if buf.is_empty() {
      return Ok(());
    }
    let row_li = take(buf);
    let part_byte = self
      .buf_byte_li
      .get_mut(usize::from(part))
      .map(take)
      .unwrap_or(0);
    self.buf_byte = self.buf_byte.saturating_sub(part_byte);
    let chunk = WindowSpillChunk::from_owned_row_li(self.input_ty.clone(), row_li)?;
    manager
      .write_run(part, &chunk, RunFilterKind::None, ctx)
      .await?;
    Ok(())
  }

  async fn finish<D: SqlDialect, P: SysViewHostSpi, B: KvClient>(
    &mut self,
    manager: &mut SpillManager<SpillBackend>,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<()> {
    self.flush_all(manager, ctx).await?;
    Ok(())
  }

  async fn flush_all<D: SqlDialect, P: SysViewHostSpi, B: KvClient>(
    &mut self,
    manager: &mut SpillManager<SpillBackend>,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<()> {
    for part in 0..WINDOW_PART_CNT {
      self.flush_part(manager, part, ctx).await?;
    }
    Ok(())
  }
}

/// Retained bytes of one buffered spill seed row list.
fn window_row_li_byte(row_li: &[DataRow], capacity: usize) -> usize {
  row_li.iter().fold(
    capacity.saturating_mul(size_of::<DataRow>()),
    |used, row| used.saturating_add(row_work_mem_byte(row)),
  )
}

/// Retained bytes of a partially read input chunk.
fn window_tail_byte(tail: Option<&(WindowSpillChunk, usize)>) -> usize {
  tail.map_or(0, |(chunk, _)| {
    chunk
      .byte_len()
      .saturating_add(size_of::<WindowSpillChunk>())
  })
}

/// Conservative working memory needed to evaluate one bucket of `row_cnt` rows.
fn window_eval_reserve_byte(row_cnt: usize, spec_cnt: usize) -> usize {
  let per_row = size_of::<OwnedDatum>()
    .saturating_add(size_of::<DataRow>())
    .saturating_add(7 * size_of::<usize>());
  let fixed = 192usize.saturating_add(spec_cnt.max(1).saturating_mul(32));
  row_cnt.saturating_mul(per_row).saturating_add(fixed)
}

/// Checks whether a spilled partition holds at least two distinct partition keys
/// without retaining more than one encoded key in memory.
async fn has_multiple_part_keys<D: SqlDialect, P: SysViewHostSpi, B: KvClient>(
  first_key: &mut Option<Vec<u8>>,
  part_col_li: &[usize],
  reader_li: &mut [SpillRunReader<SpillBackend>],
  ctx: &mut ExecContext<D, P, B>,
) -> Result<bool> {
  let mut key_buf = Vec::new();
  for reader in reader_li {
    while let Some(row) = reader.next_row(ctx).await? {
      ctx.checkpoint().await?;
      encode_row_key_into(&row, part_col_li, &mut key_buf)?;
      match first_key.as_ref() {
        Some(first) if first.as_slice() != key_buf.as_slice() => return Ok(true),
        Some(_) => {}
        None => *first_key = Some(key_buf.clone()),
      }
    }
  }
  Ok(false)
}

impl<B: KvClient> WindowExec<B> {
  fn can_spill<D: SqlDialect, P: SysViewHostSpi>(&self, ctx: &ExecContext<D, P, B>) -> bool {
    self.spill.is_some() || ctx.spill_dir.is_some()
  }

  async fn start_spill<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    input_ty: Vec<SqlType>,
    part_col_li: Vec<usize>,
    row_li: Vec<DataRow>,
    tail: Option<(DataChunk, usize)>,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<()> {
    let mut manager = match self.spill.take() {
      Some(manager) => manager,
      None => context_spill(ctx)?,
    };
    let budget = effective_work_mem(self.work_mem, ctx);
    let retained_byte = window_row_li_byte(&row_li, row_li.capacity())
      .saturating_add(window_tail_byte(tail.as_ref()));
    let writer_budget = budget.saturating_sub(retained_byte).max(1);
    let mut writer = WindowPartWriter::new(input_ty.clone(), part_col_li.clone(), 0, writer_budget);
    for (index, row) in row_li.into_iter().enumerate() {
      ctx.tick(index)?;
      writer.push_row(&mut manager, row, ctx).await?;
    }
    if let Some((chunk, cursor)) = tail {
      for row_idx in cursor..chunk.row_len() {
        ctx.tick(row_idx)?;
        if let Some(row) = chunk.row(row_idx) {
          writer.push_row(&mut manager, row, ctx).await?;
        }
      }
    }
    while let Some(chunk) = Box::pin(self.input.next_chunk(ctx)).await? {
      ctx.checkpoint().await?;
      for row_idx in 0..chunk.row_len() {
        ctx.tick(row_idx)?;
        if let Some(row) = chunk.row(row_idx) {
          writer.push_row(&mut manager, row, ctx).await?;
        }
      }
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
      out_li: Vec::new(),
      out_cursor: 0,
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
    let mut writer = WindowPartWriter::new(
      state.input_ty.clone(),
      state.part_col_li.clone(),
      next_depth,
      budget,
    );
    for reader in &mut reader_li {
      while let Some(row) = reader.next_row(ctx).await? {
        ctx.checkpoint().await?;
        writer.push_row(&mut child_spill, row, ctx).await?;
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
        && let Some(row_li) = take_row_slice(&mut state.out_li, &mut state.out_cursor)
      {
        return Ok(Some(DataChunk::from_row_iter(self.out_ty.clone(), row_li)?));
      }
      let next_part = {
        let Some(state) = self.spill_state.as_mut() else {
          return Ok(None);
        };
        state.out_li.clear();
        state.out_cursor = 0;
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
      let mut bucket_row_li = Vec::new();
      let mut bucket_byte = 0usize;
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
        let mut first_key: Option<Vec<u8>> = None;
        let mut key_buf = Vec::new();
        let mut reader_idx = 0usize;
        'load: while let Some(reader) = reader_li.get_mut(reader_idx) {
          while let Some(row) = reader.next_row(ctx).await? {
            ctx.checkpoint().await?;
            if !multi_key {
              encode_row_key_into(&row, &state.part_col_li, &mut key_buf)?;
              match first_key.as_ref() {
                Some(first) if first.as_slice() != key_buf.as_slice() => multi_key = true,
                Some(_) => {}
                None => first_key = Some(key_buf.clone()),
              }
            }
            let row_byte = row_work_mem_byte(&row);
            let next_cap = if bucket_row_li.len() == bucket_row_li.capacity() {
              bucket_row_li.capacity().saturating_mul(2).max(4)
            } else {
              bucket_row_li.capacity()
            };
            let next_row_cnt = bucket_row_li.len().saturating_add(1);
            let next_byte = bucket_byte
              .saturating_add(row_byte)
              .saturating_add(window_vec_byte(next_cap, size_of::<DataRow>()))
              .saturating_add(window_eval_reserve_byte(next_row_cnt, self.spec_li.len()));
            if next_byte > budget || mem_guard.grow(row_byte).is_err() {
              overflow = true;
              break 'load;
            }
            bucket_byte = bucket_byte.saturating_add(row_byte);
            bucket_row_li.push(row);
          }
          reader_idx = reader_idx.saturating_add(1);
        }
        if overflow && !multi_key && depth < WINDOW_MAX_SPILL_DEPTH {
          // Confirm whether a second partition key remains unread before failing.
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
        drop(bucket_row_li);
        if multi_key && depth < WINDOW_MAX_SPILL_DEPTH {
          self.repartition_top_part(part, depth, ctx).await?;
          continue;
        }
        // Single partition exceeds `work_mem` and cannot be split further.
        return Err(Error::WorkMemExceeded);
      }
      let out = match self.eval_batch(bucket_row_li, bucket_byte, ctx).await {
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
        state.out_li = out;
        state.out_cursor = 0;
      }
    }
  }
}
