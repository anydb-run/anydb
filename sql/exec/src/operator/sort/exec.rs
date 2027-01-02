// External merge sort and bounded top-N execution.

/// Maximum number of sorted runs merged concurrently in one pass.
pub const MAX_MERGE_FANIN: usize = 64;

/// External merge sort.
///
/// Sorted runs are written once memory crosses the effective `work_mem`, then
/// consumed directly through one streaming reader per run. The final K-way
/// merge is a bounded loser tree, so neither the merge input nor the output is
/// materialized.
pub struct SortedExec<B: KvStore> {
  out_ty: Vec<SqlType>,
  input: Box<PhysExec<B>>,
  key_li: Vec<SortKeySpec>,
  spill: Option<SpillManager<HioSpillDevice>>,
  work_mem: usize,
  initialized: bool,
  mem_chunk_li: Vec<DataChunk>,
  mem_entry_li: Vec<SortEntry>,
  mem_cursor: usize,
  mem_guard: Option<MemReservation>,
  merge: Option<Box<RunMerge>>,
  merge_emitted: usize,
  /// Optional top-N bound; `None` keeps every row.
  limit: Option<usize>,
}

impl<B: KvStore> SortedExec<B> {
  /// Creates the operator.
  pub fn new(input: Box<PhysExec<B>>, out_ty: Vec<SqlType>, key_li: Vec<SortKeySpec>) -> Self {
    Self {
      out_ty,
      input,
      key_li,
      spill: None,
      work_mem: 8 * 1024 * 1024,
      initialized: false,
      mem_chunk_li: Vec::new(),
      mem_entry_li: Vec::new(),
      mem_cursor: 0,
      mem_guard: None,
      merge: None,
      merge_emitted: 0,
      limit: None,
    }
  }

  /// Resolves server-default null placement from the dialect policy.
  #[must_use]
  pub fn with_dialect<D: SqlDialect>(mut self) -> Self {
    for key in &mut self.key_li {
      *key = key.resolved::<D>();
    }
    self
  }

  /// Keeps only the first `limit` rows after sorting, using a bounded heap.
  pub const fn with_limit(mut self, limit: usize) -> Self {
    self.limit = Some(limit);
    self
  }

  /// Replaces the memory budget of the external sort.
  pub const fn with_work_mem(mut self, work_mem: usize) -> Self {
    self.work_mem = work_mem;
    self
  }

  /// Uses a disk-backed spill device instead of the in-memory default.
  pub fn with_spill(mut self, spill: SpillManager<HioSpillDevice>) -> Self {
    self.spill = Some(spill);
    self
  }

  async fn spill_top_to_runs<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    top: &mut Vec<TopItem>,
    manager: &mut SpillManager<HioSpillDevice>,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<()> {
    let mut entry_li: Vec<SortEntry> = top
      .drain(..)
      .map(|item| SortEntry {
        handle: item.handle,
        prefix: item.prefix,
        key: item.key,
      })
      .collect();
    sort_entry_li(&mut entry_li, &self.key_li, ctx, None, true)?;
    for slice in entry_li.chunks(SPILL_BLOCK_ROW_CNT) {
      let out_chunk = gather_chunk(&self.out_ty, &self.mem_chunk_li, slice, ctx)?;
      manager
        .write_run(0, &out_chunk, RunFilterKind::None, ctx)
        .await?;
    }
    self.mem_chunk_li.clear();
    Ok(())
  }

  async fn initialize<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<()> {
    let work_mem = self.work_mem.min(ctx.work_mem).max(1);
    let can_spill = self.spill.is_some() || ctx.spill_dir.is_some();
    let mut mem_guard = ctx.reserve_mem(0)?;
    let mut manager = self.spill.take();
    let mut seed_chunk_li: Vec<DataChunk> = Vec::new();
    if let Some(limit) = self.limit {
      // A query may ask for an enormous LIMIT; preallocating that many heap
      // slots overflows the allocator, while the heap still grows on demand.
      let mut top: Vec<TopItem> = Vec::with_capacity(limit.min(TOP_PREALLOC_MAX).saturating_add(1));
      let mut top_byte = 0usize;
      let mut resident_byte = 0usize;
      let mut spilled_top = false;
      while let Some(chunk) = next_boxed(&mut self.input, ctx).await? {
        ctx.checkpoint().await?;
        if chunk.is_empty() {
          continue;
        }
        let chunk_idx =
          u32::try_from(self.mem_chunk_li.len()).map_err(|_| Error::WorkMemExceeded)?;
        let incoming_byte = chunk.byte_len();
        let chunk_row_len = chunk.row_len();
        self.mem_chunk_li.push(chunk);
        resident_byte = resident_byte.saturating_add(incoming_byte);
        let mut retained = false;
        let mut spilled_at_row: Option<usize> = None;
        for row in 0..chunk_row_len {
          ctx.tick(row)?;
          let (key, prefix) = {
            let chunk_ref = self.mem_chunk_li.last().ok_or(Error::RowWidth)?;
            sort_key_of(chunk_ref, row, &self.key_li)?
          };
          let byte = key.work_mem_byte().saturating_add(size_of::<RowHandle>());
          let handle = RowHandle {
            chunk: chunk_idx,
            row: u32::try_from(row).map_err(|_| Error::WorkMemExceeded)?,
          };
          if top.len() < limit {
            top_heap_push(
              &mut top,
              TopItem {
                handle,
                prefix,
                key,
                byte,
              },
              &self.key_li,
            );
            top_byte = top_byte.saturating_add(byte);
            retained = true;
          } else if let Some(greatest) = top.first()
            && cmp_sort_key(&key, &greatest.key, &self.key_li, prefix, greatest.prefix)
              == Ordering::Less
          {
            let evicted_byte = greatest.byte;
            top_heap_replace_root(
              &mut top,
              TopItem {
                handle,
                prefix,
                key,
                byte,
              },
              &self.key_li,
            );
            top_byte = top_byte.saturating_sub(evicted_byte).saturating_add(byte);
            retained = true;
          }
          let heap_need = top_byte.saturating_add(sort_index_byte(top.len()));
          if heap_need > work_mem || sync_sort_reservation(&mut mem_guard, heap_need).is_err() {
            if !can_spill {
              return Err(Error::WorkMemExceeded);
            }
            spilled_at_row = Some(row.saturating_add(1));
            break;
          }
        }
        if let Some(next_row) = spilled_at_row {
          if next_row < chunk_row_len
            && let Some(chunk_ref) = self.mem_chunk_li.last()
          {
            let tail_idx_li: Vec<usize> = (next_row..chunk_row_len).collect();
            seed_chunk_li.push(chunk_ref.select(&tail_idx_li)?);
          }
          let mgr = match manager.as_mut() {
            Some(mgr) => mgr,
            None => manager.insert(context_spill(ctx)?),
          };
          self.spill_top_to_runs(&mut top, mgr, ctx).await?;
          sync_sort_reservation(&mut mem_guard, 0)?;
          spilled_top = true;
          break;
        }
        // A batch whose rows all lost to the heap is dropped right away, so
        // only batches still referenced by a live handle stay resident.
        if !retained {
          self.mem_chunk_li.pop();
          resident_byte = resident_byte.saturating_sub(incoming_byte);
        }
        // Every resident batch counts against `work_mem` and the query tracker.
        // Crossing either budget compacts retained rows into dense chunks first,
        // falling back to external merge sort if a spill device is available.
        let total_need = top_byte
          .saturating_add(sort_index_byte(top.len()))
          .saturating_add(resident_byte);
        if total_need > work_mem || sync_sort_reservation(&mut mem_guard, total_need).is_err() {
          compact_top_heap(&mut top, &mut self.mem_chunk_li, &self.out_ty, ctx)?;
          resident_byte = chunk_li_byte(&self.mem_chunk_li);
          let compacted_need = top_byte
            .saturating_add(sort_index_byte(top.len()))
            .saturating_add(resident_byte);
          if compacted_need > work_mem
            || sync_sort_reservation(&mut mem_guard, compacted_need).is_err()
          {
            if !can_spill {
              return Err(Error::WorkMemExceeded);
            }
            let mgr = match manager.as_mut() {
              Some(mgr) => mgr,
              None => manager.insert(context_spill(ctx)?),
            };
            self.spill_top_to_runs(&mut top, mgr, ctx).await?;
            sync_sort_reservation(&mut mem_guard, 0)?;
            spilled_top = true;
            break;
          }
        }
      }
      if !spilled_top {
        self.spill = manager;
        let mut entry_li: Vec<SortEntry> = top
          .drain(..)
          .map(|item| SortEntry {
            handle: item.handle,
            prefix: item.prefix,
            key: item.key,
          })
          .collect();
        sort_entry_li(
          &mut entry_li,
          &self.key_li,
          ctx,
          Some((top_byte.saturating_add(resident_byte), work_mem)),
          false,
        )?;
        self.mem_entry_li = entry_li;
        self.mem_guard = if self.mem_entry_li.is_empty() {
          None
        } else {
          Some(mem_guard)
        };
        self.initialized = true;
        return Ok(());
      }
    }
    let run_budget = work_mem;
    // The spill device is opened lazily: a data set that fits in `work_mem`
    // must sort entirely in memory even when no spill directory is configured.
    let mut chunk_li: Vec<DataChunk> = Vec::new();
    let mut entry_li: Vec<SortEntry> = Vec::new();
    let mut pending_byte = 0usize;
    let mut seed_iter = seed_chunk_li.into_iter();
    loop {
      let chunk = match seed_iter.next() {
        Some(chunk) => chunk,
        None => match next_boxed(&mut self.input, ctx).await? {
          Some(chunk) => chunk,
          None => break,
        },
      };
      ctx.checkpoint().await?;
      let chunk_idx = u32::try_from(chunk_li.len()).map_err(|_| Error::WorkMemExceeded)?;
      for row in 0..chunk.row_len() {
        ctx.tick(row)?;
        let (key, prefix) = sort_key_of(&chunk, row, &self.key_li)?;
        pending_byte =
          pending_byte.saturating_add(key.work_mem_byte().saturating_add(size_of::<SortEntry>()));
        entry_li.push(SortEntry {
          handle: RowHandle {
            chunk: chunk_idx,
            row: u32::try_from(row).map_err(|_| Error::WorkMemExceeded)?,
          },
          prefix,
          key,
        });
      }
      // The retained batch owns the row payloads, so its full lane bytes must
      // count against the run budget instead of only the extracted sort keys.
      pending_byte = pending_byte.saturating_add(chunk.byte_len());
      chunk_li.push(chunk);
      if pending_byte > run_budget || sync_sort_reservation(&mut mem_guard, pending_byte).is_err() {
        if manager.is_none() {
          manager = Some(context_spill(ctx)?);
        }
        let manager = manager.as_mut().ok_or(Error::WorkMemExceeded)?;
        sort_entry_li(
          &mut entry_li,
          &self.key_li,
          ctx,
          Some((pending_byte, run_budget)),
          true,
        )?;
        let out_chunk = gather_chunk(&self.out_ty, &chunk_li, &entry_li, ctx)?;
        manager
          .write_run(0, &out_chunk, RunFilterKind::None, ctx)
          .await?;
        chunk_li.clear();
        entry_li.clear();
        pending_byte = 0;
        sync_sort_reservation(&mut mem_guard, 0)?;
      }
    }
    sort_entry_li(
      &mut entry_li,
      &self.key_li,
      ctx,
      Some((pending_byte, run_budget)),
      true,
    )?;
    let Some(mut manager) = manager else {
      self.mem_chunk_li = chunk_li;
      self.mem_entry_li = entry_li;
      self.mem_guard = if self.mem_entry_li.is_empty() {
        None
      } else {
        Some(mem_guard)
      };
      self.initialized = true;
      return Ok(());
    };
    if manager.run_cnt() == 0 {
      self.spill = Some(manager);
      self.mem_chunk_li = chunk_li;
      self.mem_entry_li = entry_li;
      self.mem_guard = if self.mem_entry_li.is_empty() {
        None
      } else {
        Some(mem_guard)
      };
      self.initialized = true;
      return Ok(());
    }
    if !entry_li.is_empty() {
      let out_chunk = gather_chunk(&self.out_ty, &chunk_li, &entry_li, ctx)?;
      manager
        .write_run(0, &out_chunk, RunFilterKind::None, ctx)
        .await?;
    }
    drop(chunk_li);
    drop(entry_li);
    drop(mem_guard);
    self.start_merge(manager, ctx).await?;
    self.initialized = true;
    Ok(())
  }

  /// Opens streaming readers for the final pass, performing multi-level merges
  /// whenever the run count exceeds [`MAX_MERGE_FANIN`].
  async fn start_merge<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    mut manager: SpillManager<HioSpillDevice>,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<()> {
    let mut id_li: Vec<u64> = manager.run_li().iter().map(|run| run.id).collect();
    let key_li: Rc<[SortKeySpec]> = Rc::from(self.key_li.as_slice());
    while id_li.len() > MAX_MERGE_FANIN {
      let mut next_id_li = Vec::with_capacity(id_li.len().div_ceil(MAX_MERGE_FANIN));
      for batch in id_li.chunks(MAX_MERGE_FANIN) {
        if batch.len() == 1 {
          next_id_li.push(batch[0]);
          continue;
        }
        let merged_id = self
          .merge_run_batch(&mut manager, batch, Rc::clone(&key_li), ctx)
          .await?;
        for &old_id in batch {
          manager.drop_run(old_id);
        }
        next_id_li.push(merged_id);
      }
      id_li = next_id_li;
    }
    self.merge = Some(Box::new(
      RunMerge::open(&manager, &id_li, &self.out_ty, key_li, ctx).await?,
    ));
    self.spill = Some(manager);
    Ok(())
  }

  /// Encodes and appends one sorted row block to the pending run buffers.
  fn push_sort_block(
    out_ty: &[SqlType],
    block_row_li: &mut Vec<DataRow>,
    builder: &mut SpillRunBuilder,
  ) -> Result<()> {
    if block_row_li.is_empty() {
      return Ok(());
    }
    let chunk = DataChunk::from_owned_row_li(out_ty.to_vec(), take(block_row_li))?;
    let payload = encode_chunk_range(out_ty, &chunk, 0, chunk.row_len())?;
    let frame = pack_spill_frame(&payload)?;
    builder.push_frame(&frame)
  }

  /// Merges at most [`MAX_MERGE_FANIN`] runs into one compressed intermediate run.
  async fn merge_run_batch<D: SqlDialect, P: SysViewHostSpi>(
    &self,
    manager: &mut SpillManager<HioSpillDevice>,
    batch: &[u64],
    key_li: Rc<[SortKeySpec]>,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<u64> {
    let mut total_row_cnt = 0usize;
    for &id in batch {
      total_row_cnt = total_row_cnt.saturating_add(
        manager
          .run_row_cnt(id)
          .ok_or(Error::CorruptSpill("spill run is missing"))?,
      );
    }
    let block_cnt = total_row_cnt.div_ceil(SPILL_BLOCK_ROW_CNT.max(1));
    let mut builder = SpillRunBuilder::new(total_row_cnt, block_cnt, None, 0)?;
    let mut merge = RunMerge::open(manager, batch, &self.out_ty, key_li, ctx).await?;
    let mut block_row_li: Vec<DataRow> = Vec::with_capacity(SPILL_BLOCK_ROW_CNT);
    let mut merged_row_cnt = 0usize;
    while let Some(row) = merge.next(ctx).await? {
      ctx.tick(merged_row_cnt)?;
      merged_row_cnt += 1;
      block_row_li.push(row);
      if block_row_li.len() >= SPILL_BLOCK_ROW_CNT {
        Self::push_sort_block(&self.out_ty, &mut block_row_li, &mut builder)?;
      }
    }
    Self::push_sort_block(&self.out_ty, &mut block_row_li, &mut builder)?;
    drop(merge);
    if merged_row_cnt != total_row_cnt {
      return Err(Error::CorruptSpill("merged run row count changed"));
    }
    let out = builder.finish()?;
    manager.write_prebuilt_run(0, total_row_cnt, out, ctx).await
  }

  /// Restarts the input scan and clears the sorted runs and spilled data.
  pub fn reset(&mut self) -> Result<()> {
    self.input.reset()?;
    self.initialized = false;
    self.mem_chunk_li.clear();
    self.mem_entry_li.clear();
    self.mem_cursor = 0;
    self.mem_guard = None;
    self.merge = None;
    self.merge_emitted = 0;
    // A reused correlated subquery must not merge runs left by the previous
    // evaluation against the newly produced ones.
    if let Some(spill) = self.spill.as_mut() {
      spill.clear();
    }
    Ok(())
  }

  pub(crate) async fn next_chunk<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<Option<DataChunk>> {
    if !self.initialized {
      self.initialize(ctx).await?;
    }
    ctx.checkpoint().await?;
    if self.mem_cursor < self.mem_entry_li.len() {
      let end = self
        .mem_cursor
        .saturating_add(DEFAULT_CHUNK_ROW_CNT)
        .min(self.mem_entry_li.len());
      let chunk = gather_chunk(
        &self.out_ty,
        &self.mem_chunk_li,
        &self.mem_entry_li[self.mem_cursor..end],
        ctx,
      )?;
      self.mem_cursor = end;
      if self.mem_cursor >= self.mem_entry_li.len() {
        // The memory-sorted rows are fully consumed; release the retained
        // batches and handles instead of holding them until the next reset.
        self.mem_chunk_li.clear();
        self.mem_entry_li.clear();
        self.mem_cursor = 0;
        self.mem_guard = None;
      }
      return Ok(Some(chunk));
    }
    if self.limit.is_some_and(|limit| self.merge_emitted >= limit) {
      self.merge = None;
      return Ok(None);
    }
    let Some(merge) = &mut self.merge else {
      return Ok(None);
    };
    let max_rows = self.limit.map_or(DEFAULT_CHUNK_ROW_CNT, |limit| {
      limit
        .saturating_sub(self.merge_emitted)
        .min(DEFAULT_CHUNK_ROW_CNT)
    });
    let mut row_li = Vec::with_capacity(max_rows);
    while row_li.len() < max_rows {
      ctx.tick(row_li.len())?;
      let Some(row) = merge.next(ctx).await? else {
        self.merge = None;
        break;
      };
      row_li.push(row);
    }
    if row_li.is_empty() {
      return Ok(None);
    }
    self.merge_emitted = self.merge_emitted.saturating_add(row_li.len());
    if self.limit.is_some_and(|limit| self.merge_emitted >= limit) {
      self.merge = None;
    }
    Ok(Some(DataChunk::from_owned_row_li(
      self.out_ty.clone(),
      row_li,
    )?))
  }
}

impl<B: KvStore> ExecutorMeta for SortedExec<B> {
  fn name(&self) -> &'static str {
    "Sort"
  }
  fn out_ty(&self) -> &[SqlType] {
    &self.out_ty
  }
}
