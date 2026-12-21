#[derive(Debug, Clone, Default)]
pub(crate) struct GroupState {
  state_li: Vec<AggState>,
  distinct_li: Vec<Option<DistinctSet>>,
}

pub(crate) fn new_group_state(agg_li: &[AggSpec]) -> GroupState {
  GroupState {
    state_li: agg_li.iter().map(|agg| AggState::new(agg.func)).collect(),
    distinct_li: agg_li
      .iter()
      .map(|agg| agg.distinct.then(DistinctSet::default))
      .collect(),
  }
}

pub(crate) fn finalize_group_agg<D: SqlDialect, P: SysViewHostSpi, B: KvClient>(
  agg_li: &[AggSpec],
  agg_ty_li: &[SqlType],
  state: &GroupState,
  out: &mut Vec<OwnedDatum>,
  ctx: &ExecContext<D, P, B>,
) -> Result<()> {
  for (agg_index, agg) in agg_li.iter().enumerate() {
    let ty = agg_ty_li
      .get(agg_index)
      .copied()
      .unwrap_or(SqlType::Numeric);
    out.push(finalize_group_value(agg, agg_index, state, ty, ctx)?);
  }
  Ok(())
}

/// Finalizes one aggregate slot of a group without materializing its row.
fn finalize_group_value<D: SqlDialect, P: SysViewHostSpi, B: KvClient>(
  agg: &AggSpec,
  agg_index: usize,
  state: &GroupState,
  ty: SqlType,
  ctx: &ExecContext<D, P, B>,
) -> Result<OwnedDatum> {
  // A `FILTER` that dropped every row never evaluates the direct fraction;
  // validate an independent fraction here so an out-of-range argument still
  // fails without disturbing a correlated column fraction.
  if matches!(agg.func, AggFunc::PercentileCont | AggFunc::PercentileDisc)
    && state
      .state_li
      .get(agg_index)
      .is_some_and(AggState::percentile_sample_absent)
  {
    check_filtered_percentile(agg, ctx)?;
  }
  state
    .state_li
    .get(agg_index)
    .map_or(Ok(OwnedDatum::Null), |slot| {
      slot.finalize_typed(agg.func, ty, &agg.order_li, agg.within_group_dir, ctx)
    })
}

/// Constant inputs shared by every fold of one grouping set.
pub(crate) struct GroupFoldCfg<'a> {
  pub(crate) agg_li: &'a [AggSpec],
  pub(crate) set: &'a [usize],
  pub(crate) key_buf: SmallVec<[u8; 32]>,
  pub(crate) distinct_buf: SmallVec<[u8; 32]>,
  /// Scratch for one multi-column key payload, reused across every row.
  pub(crate) raw_buf: SmallVec<[u8; 64]>,
}

/// One selected row of a column batch.
pub(crate) struct ChunkRow<'a> {
  chunk: &'a DataChunk,
  row: usize,
}

/// Folds one selected row of a column batch into a group table.
///
/// `col_buf` is owned by the caller and reused across every row of a batch, so
/// folding a chunk allocates no per-row column buffer.
pub(crate) fn fold_group_state<'a, D: SqlDialect, P: SysViewHostSpi, B: KvClient>(
  cfg: &mut GroupFoldCfg<'_>,
  table: &mut GroupTable,
  chunk_row: ChunkRow<'a>,
  col_buf: &mut Vec<Datum<'a>>,
  ctx: &ExecContext<D, P, B>,
) -> Result<()> {
  chunk_row.chunk.datum_li_into(chunk_row.row, col_buf)?;
  fold_group_col_li(cfg, table, col_buf, ctx)
}

/// Folds one owning row, used by the row-based spill reader.
fn fold_group_row<D: SqlDialect, P: SysViewHostSpi, B: KvClient>(
  cfg: &mut GroupFoldCfg<'_>,
  table: &mut GroupTable,
  row: &DataRow,
  ctx: &ExecContext<D, P, B>,
) -> Result<()> {
  let col_li: SmallVec<[Datum<'_>; 32]> = row.iter().map(OwnedDatum::as_datum).collect();
  fold_group_col_li(cfg, table, &col_li, ctx)
}

/// Folds one row read as borrowed column lanes.
pub(crate) fn fold_group_col_li<D: SqlDialect, P: SysViewHostSpi, B: KvClient>(
  cfg: &mut GroupFoldCfg<'_>,
  table: &mut GroupTable,
  col_li: &[Datum<'_>],
  ctx: &ExecContext<D, P, B>,
) -> Result<()> {
  // A global aggregate owns exactly one group, so the fold never hashes an
  // empty key or probes the group table.
  let index = if cfg.set.is_empty() {
    if table.group_li.is_empty() {
      table.push_group(Vec::new(), new_group_state(cfg.agg_li));
    }
    0
  } else {
    encode_group_key_into_small(col_li, cfg.set, &mut cfg.key_buf, &mut cfg.raw_buf)?;
    match table.map.get(cfg.key_buf.as_slice()) {
      Some(&index) => index,
      None => {
        let index = table.group_li.len();
        table.map.insert(cfg.key_buf.clone(), index);
        let value = group_value_of_col_li(col_li, cfg.set)?;
        table.push_group(value, new_group_state(cfg.agg_li));
        index
      }
    }
  };
  if let Some((_, state)) = table.group_li.get_mut(index) {
    let before = state.byte();
    feed_group_row_opt(cfg.agg_li, col_li, state, &mut cfg.distinct_buf, ctx)?;
    let after = state.byte();
    table.byte = table.byte.saturating_sub(before).saturating_add(after);
  }
  Ok(())
}

use crate::{eq_key::encode_eq_key_col_li, parallel::build_desc};

/// Encodes the group-table key straight from borrowed column lanes.
///
/// A single integer or text key is written directly into the shared key buffer,
/// so the common hash-aggregate shape allocates nothing per row; every other
/// shape keeps the length-prefixed canonical encoding.
fn encode_group_key_into_small(
  col_li: &[Datum<'_>],
  key_col_li: &[usize],
  out: &mut SmallVec<[u8; 32]>,
  _raw: &mut SmallVec<[u8; 64]>,
) -> Result<()> {
  if let [col] = key_col_li {
    let value = col_li.get(*col).copied().ok_or(Error::RowWidth)?;
    out.clear();
    if encode_single_key(value, out) {
      return Ok(());
    }
  }
  encode_eq_key_col_li(col_li, key_col_li, out)
}

/// Encodes the spill-partition key, which must match the row-key form.
fn encode_col_key_into_small(
  col_li: &[Datum<'_>],
  key_col_li: &[usize],
  out: &mut SmallVec<[u8; 32]>,
  _raw: &mut SmallVec<[u8; 64]>,
) -> Result<()> {
  encode_eq_key_col_li(col_li, key_col_li, out)
}

/// Writes one single-column group key, returning `false` for unsupported types.
fn encode_single_key(value: Datum<'_>, out: &mut SmallVec<[u8; 32]>) -> bool {
  match value {
    Datum::Null => out.push(0),
    Datum::Int1(item) => integer_key(i64::from(item), out),
    Datum::Int2(item) => integer_key(i64::from(item), out),
    Datum::Int4(item) => integer_key(i64::from(item), out),
    Datum::Int8(item) => integer_key(item, out),
    Datum::Uint1(item) => integer_key(i64::from(item), out),
    Datum::Uint2(item) => integer_key(i64::from(item), out),
    Datum::Uint4(item) => integer_key(i64::from(item), out),
    Datum::Uint8(item) => match i64::try_from(item) {
      Ok(item) => integer_key(item, out),
      Err(_) => return false,
    },
    Datum::Text(text) => {
      out.push(2);
      out.extend_from_slice(text.as_bytes());
    }
    _ => return false,
  }
  true
}

/// Writes a tagged little-endian integer key.
fn integer_key(value: i64, out: &mut SmallVec<[u8; 32]>) {
  out.push(1);
  out.extend_from_slice(&value.to_le_bytes());
}

/// Copies the grouped key values out of their lanes.
fn group_value_of_col_li(col_li: &[Datum<'_>], set: &[usize]) -> Result<Vec<OwnedDatum>> {
  let mut out = Vec::with_capacity(set.len());
  for col in set {
    out.push(
      col_li
        .get(*col)
        .copied()
        .map(Datum::into_owned)
        .ok_or(Error::Invalid("group column index is out of range"))?,
    );
  }
  Ok(out)
}

/// Salted hash partition used by recursive sub-partition spill.
///
/// Re-mixes the base hash with `salt` via `splitmix64` so keys colliding in
/// the low partition bits actually spread across sub-partitions at each depth.
fn group_part_salted(
  value: &[OwnedDatum],
  dense: &[usize],
  salt: u64,
  out: &mut SmallVec<[u8; 32]>,
) -> Result<u16> {
  out.clear();
  encode_row_key_into_small(value, dense, out)?;
  let h = ihash::hash64(out.as_slice());
  let mixed = if salt == 0 {
    h
  } else {
    splitmix64(h.wrapping_add(salt))
  };
  Ok((mixed % u64::from(AGG_PART_CNT)) as u16)
}

/// Salted partition of one full input row under its grouping set.
fn group_part_set_salted(
  row: &[OwnedDatum],
  set: &[usize],
  salt: u64,
  out: &mut SmallVec<[u8; 32]>,
) -> Result<u16> {
  out.clear();
  encode_row_key_into_small(row, set, out)?;
  let h = ihash::hash64(out.as_slice());
  let mixed = if salt == 0 {
    h
  } else {
    splitmix64(h.wrapping_add(salt))
  };
  Ok((mixed % u64::from(AGG_PART_CNT)) as u16)
}

/// Input batches retained for multiple grouping sets.
enum InputRows {
  /// Column batches small enough to stay in memory.
  Memory(Vec<DataChunk>),
  /// Batches written to one spill partition and re-read per grouping set.
  Spill(SpillManager<SpillBackend>),
}

/// Output state of one aggregation pass.
enum AggOut {
  /// Nothing left to emit.
  Empty,
  /// Resident group table, drained page by page.
  Memory {
    /// Active grouping set.
    set: Vec<usize>,
    /// Finalized group state in insertion order.
    group_li: GroupValueLi,
    /// First live group.
    cursor: usize,
  },
  /// Grace-spilled output, loaded one partition at a time.
  Spilled(SpillOut),
  /// Coordinator partial groups spilled as partitioned encoded batches.
  GroupSpilled(GroupSpillOut),
}

/// Hash aggregation with grouping sets, exact `DISTINCT` and Grace spilling.
pub struct AggregateExec<B: KvClient = TiKvClient> {
  out_ty: Vec<SqlType>,
  input: Box<PhysExec<B>>,
  group_col_li: Vec<usize>,
  grouping_set_li: Vec<Vec<usize>>,
  agg_li: Vec<AggSpec>,
  spill: Option<SpillManager<SpillBackend>>,
  work_mem: usize,
  streamed: bool,
  stream_state: Option<StreamAggState>,
  initialized: bool,
  output: AggOut,
  multi_row: Option<InputRows>,
  multi_set_index: usize,
}

impl<B: KvClient> AggregateExec<B> {
  /// Creates the operator.
  pub fn new(
    input: Box<PhysExec<B>>,
    group_col_li: Vec<usize>,
    grouping_set_li: Vec<Vec<usize>>,
    agg_li: Vec<AggSpec>,
    out_ty: Vec<SqlType>,
  ) -> Self {
    Self {
      out_ty,
      input,
      group_col_li,
      grouping_set_li,
      agg_li,
      spill: None,
      work_mem: 64 * 1024 * 1024,
      streamed: false,
      stream_state: None,
      initialized: false,
      output: AggOut::Empty,
      multi_row: None,
      multi_set_index: 0,
    }
  }

  /// Enables `O(1)` streaming aggregation when the input is proven to emit
  /// equal grouping keys contiguously.
  pub const fn with_streamed(mut self, streamed: bool) -> Self {
    self.streamed = streamed;
    self
  }

  /// Whether this operator executes in streaming aggregation mode.
  #[inline]
  pub const fn is_streamed(&self) -> bool {
    self.streamed
  }

  /// Uses a caller-provided device for spilled group input.
  pub fn with_spill(mut self, spill: SpillManager<SpillBackend>) -> Self {
    self.spill = Some(spill);
    self
  }

  /// Replaces the memory budget of the hash table.
  pub const fn with_work_mem(mut self, work_mem: usize) -> Self {
    self.work_mem = work_mem;
    self
  }

  /// Whether grouping outputs each group column directly without NULL
  /// padding, so a filter on a grouping key can be pushed below the aggregate.
  ///
  /// An empty grouping-set list uses all grouping columns. A single set is
  /// accepted only when it covers every grouping column; multiple sets or a
  /// partial set may emit NULL grouping keys and are rejected.
  pub(crate) fn probe_rf_passthrough(&self) -> bool {
    match self.grouping_set_li.as_slice() {
      [] => true,
      [set] => self.group_col_li.iter().all(|col| set.contains(col)),
      _ => false,
    }
  }

  /// Maps one aggregate output column onto its input grouping column.
  ///
  /// Returns `None` for aggregate value columns and whenever grouping-set
  /// semantics make the group key unavailable for pushdown.
  #[inline]
  pub(crate) fn probe_rf_group_input_col(&self, out_col: usize) -> Option<usize> {
    if !self.probe_rf_passthrough() {
      return None;
    }
    self.group_col_li.get(out_col).copied()
  }

  /// Borrows the aggregate input operator.
  #[inline]
  pub(crate) fn input(&self) -> &PhysExec<B> {
    &self.input
  }

  /// Mutably borrows the aggregate input operator.
  #[inline]
  pub(crate) fn input_mut(&mut self) -> &mut PhysExec<B> {
    &mut self.input
  }

  /// Takes the configured device or builds one from the context spill directory.
  fn take_spill<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &ExecContext<D, P, B>,
  ) -> Result<SpillManager<SpillBackend>> {
    if let Some(spill) = self.spill.take() {
      return Ok(spill);
    }
    let Some(dir) = ctx.spill_dir.clone() else {
      return Err(Error::WorkMemExceeded);
    };
    Ok(SpillManager::from_context(
      SpillBackend::Hio(HioSpillDevice::new(dir)),
      ctx,
    ))
  }

  async fn initialize<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<()> {
    self.initialized = true;
    let sets = self.grouping_set_li.clone();
    if sets.len() <= 1 {
      let set = sets
        .first()
        .cloned()
        .unwrap_or_else(|| self.group_col_li.clone());
      let (mut group_li, manager, group_spill) = self.fold_stream(ctx, &set).await?;
      if group_li.is_empty() && set.is_empty() {
        let mut state = self.new_state();
        init_empty_percentile(&self.agg_li, &mut state, ctx)?;
        group_li.push((Vec::new(), state));
      }
      self.output = if let Some(group_spill) = group_spill {
        AggOut::GroupSpilled(group_spill)
      } else if let Some(manager) = manager {
        AggOut::Spilled(SpillOut {
          manager,
          seed_li: group_li,
          set,
          input_ty: self.input.out_ty().to_vec(),
          part: 0,
          part_end: AGG_PART_CNT,
          group_li: Vec::new(),
          cursor: 0,
          child: None,
          salt: 0,
          depth: 0,
        })
      } else {
        AggOut::Memory {
          set,
          group_li,
          cursor: 0,
        }
      };
      return Ok(());
    }
    // Every set needs the whole input, so retain it once, bounded by memory or
    // a spill directory instead of an unbounded `collect`.
    self.multi_row = Some(self.load_input_rows(ctx).await?);
    self.multi_set_index = 0;
    self.output = self.start_multi_set(ctx).await?;
    Ok(())
  }

  /// Folds the input stream into one group table, spilling when it exceeds
  /// `work_mem`.
  async fn fold_stream<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P, B>,
    set: &[usize],
  ) -> Result<(
    GroupValueLi,
    Option<SpillManager<SpillBackend>>,
    Option<GroupSpillOut>,
  )> {
    let work_mem = effective_work_mem(self.work_mem, ctx);
    let mut table = GroupTable::new();
    let mut manager: Option<SpillManager<SpillBackend>> = None;
    let mut spiller: Option<AggPartitionSpiller> = None;
    let mut group_spill: Option<GroupSpillOut> = None;
    let agg_li = self.agg_li.clone();
    let mut fold_cfg = GroupFoldCfg {
      agg_li: &agg_li,
      set,
      key_buf: SmallVec::new(),
      distinct_buf: SmallVec::new(),
      raw_buf: SmallVec::new(),
    };
    let mut parallel_run: Option<ParallelAggRun> = None;
    let mut parallel_tried = false;
    while let Some(mut chunk) = next_boxed(&mut self.input, ctx).await? {
      ctx.checkpoint().await?;
      if let (Some(manager), Some(spiller)) = (manager.as_mut(), spiller.as_mut()) {
        spiller.push_chunk(manager, set, &chunk, ctx).await?;
        continue;
      }
      if parallel_run.is_none()
        && !parallel_tried
        && !set.is_empty()
        && chunk.row_len() >= PARALLEL_MIN_ROWS
        && let Some(client) = ctx.parallel.clone()
      {
        parallel_tried = true;
        let core_cnt = client.worker_cnt().max(1);
        let budget = work_mem / core_cnt;
        let time_zone = ctx
          .effect()
          .or_else(|| ctx.sys_host.as_ref().and_then(|host| host.effect()))
          .and_then(|effect| effect.borrow().time_zone_name().map(str::to_owned));
        if let Some(desc) = build_desc(&agg_li, set, ctx.now_micro, budget.max(1), time_zone)
          && let Some(mut run) = ParallelAggRun::start(client, desc, ctx.spill_dir.clone()).await
        {
          match run.send_chunk(ctx, &chunk).await? {
            ChunkStatus::Sent => {
              parallel_run = Some(run);
              continue;
            }
            ChunkStatus::Overflow => {
              run
                .finish(ctx, &mut table, work_mem, &mut group_spill)
                .await?;
              parallel_tried = true;
              continue;
            }
          }
        }
      }
      if let Some(run) = parallel_run.as_mut() {
        match run.send_chunk(ctx, &chunk).await? {
          ChunkStatus::Sent => continue,
          ChunkStatus::Overflow => {
            if let Some(mut finished) = parallel_run.take() {
              finished
                .finish(ctx, &mut table, work_mem, &mut group_spill)
                .await?;
            }
            continue;
          }
        }
      }
      let row_cnt = chunk.row_len();
      let mut spill_from = None;
      {
        let mut col_buf: Vec<Datum<'_>> = Vec::with_capacity(chunk.col_len());
        for index in 0..row_cnt {
          ctx.tick(index)?;
          fold_group_state(
            &mut fold_cfg,
            &mut table,
            ChunkRow {
              chunk: &chunk,
              row: index,
            },
            &mut col_buf,
            ctx,
          )?;
          if table.byte() > work_mem || ctx.mem_pressure().should_spill() {
            spill_from = Some(index.saturating_add(1));
            break;
          }
        }
      }
      if let Some(start) = spill_from {
        chunk.split_off_front(start)?.ok_or(Error::RowWidth)?;
        let mut next = self.take_spill(ctx)?;
        let mut next_spiller = AggPartitionSpiller::new(work_mem, table.byte());
        if !chunk.is_empty() {
          next_spiller.push_chunk(&mut next, set, &chunk, ctx).await?;
        }
        spiller = Some(next_spiller);
        manager = Some(next);
      }
    }
    if let Some(mut run) = parallel_run.take() {
      run
        .finish(ctx, &mut table, work_mem, &mut group_spill)
        .await?;
    }
    if let (Some(manager), Some(spiller)) = (manager.as_mut(), spiller.take()) {
      spiller.finish(manager, ctx).await?;
    }
    if let Some(out) = group_spill.as_mut() {
      if !table.group_li.is_empty() {
        let groups = take(&mut table.group_li);
        table.map.clear();
        table.byte = 0;
        out.append(groups, ctx).await?;
      }
      return Ok((Vec::new(), manager, group_spill));
    }
    Ok((table.group_li, manager, group_spill))
  }

  /// Retains the whole input once for multiple grouping sets.
  async fn load_input_rows<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<InputRows> {
    let work_mem = effective_work_mem(self.work_mem, ctx);
    let mut buffer: Vec<DataChunk> = Vec::new();
    let mut buffer_byte = 0usize;
    let mut manager: Option<SpillManager<SpillBackend>> = None;
    while let Some(chunk) = next_boxed(&mut self.input, ctx).await? {
      ctx.checkpoint().await?;
      if let Some(manager) = manager.as_mut() {
        write_raw_chunk(manager, &chunk, ctx).await?;
        continue;
      }
      buffer_byte = buffer_byte.saturating_add(chunk.byte_len());
      buffer.push(chunk);
      if buffer_byte > work_mem {
        let mut next = self.take_spill(ctx)?;
        for chunk in &buffer {
          write_raw_chunk(&mut next, chunk, ctx).await?;
        }
        buffer.clear();
        buffer_byte = 0;
        manager = Some(next);
      }
    }
    Ok(match manager {
      Some(manager) => InputRows::Spill(manager),
      None => InputRows::Memory(buffer),
    })
  }

  /// Starts the next grouping set of a multi-set query.
  async fn start_multi_set<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<AggOut> {
    let Some(set) = self.grouping_set_li.get(self.multi_set_index).cloned() else {
      self.multi_row = None;
      return Ok(AggOut::Empty);
    };
    self.multi_set_index = self.multi_set_index.saturating_add(1);
    let Some(input) = self.multi_row.take() else {
      return Ok(AggOut::Empty);
    };
    let work_mem = effective_work_mem(self.work_mem, ctx);
    let mut table = GroupTable::new();
    let mut fold_cfg = GroupFoldCfg {
      agg_li: &self.agg_li,
      set: &set,
      key_buf: SmallVec::new(),
      distinct_buf: SmallVec::new(),
      raw_buf: SmallVec::new(),
    };
    match input {
      InputRows::Memory(chunk_li) => {
        for (chunk_index, chunk) in chunk_li.iter().enumerate() {
          ctx.tick(chunk_index)?;
          let mut col_buf: Vec<Datum<'_>> = Vec::with_capacity(chunk.col_len());
          for row in 0..chunk.row_len() {
            ctx.tick(row)?;
            fold_group_state(
              &mut fold_cfg,
              &mut table,
              ChunkRow { chunk, row },
              &mut col_buf,
              ctx,
            )?;
            ensure_work_mem(table.byte(), work_mem)?;
          }
        }
        self.multi_row = Some(InputRows::Memory(chunk_li));
      }
      InputRows::Spill(mut manager) => {
        let input_ty = self.input.out_ty().to_vec();
        let mut reader_li = manager.part_reader_li(0, &input_ty, None, ctx).await?;
        for reader in &mut reader_li {
          while let Some(row) = reader.next_row(ctx).await? {
            ctx.checkpoint().await?;
            fold_group_row(&mut fold_cfg, &mut table, &row, ctx)?;
            ensure_work_mem(table.byte(), work_mem)?;
          }
        }
        drop(reader_li);
        self.multi_row = Some(InputRows::Spill(manager));
      }
    }
    if table.group_li.is_empty() && set.is_empty() {
      let mut state = new_group_state(&self.agg_li);
      init_empty_percentile(&self.agg_li, &mut state, ctx)?;
      table.push_group(Vec::new(), state);
    }
    Ok(AggOut::Memory {
      set,
      group_li: table.group_li,
      cursor: 0,
    })
  }

  fn new_state(&self) -> GroupState {
    new_group_state(&self.agg_li)
  }

  /// Appends one finalized group directly into the output lanes.
  fn push_group_output<D: SqlDialect, P: SysViewHostSpi>(
    &self,
    set: &[usize],
    group_value: &[OwnedDatum],
    state: &GroupState,
    out: &mut DataChunk,
    ctx: &ExecContext<D, P, B>,
  ) -> Result<()> {
    for (out_col, col) in self.group_col_li.iter().enumerate() {
      let value = if set.contains(col) {
        let position = set.iter().position(|item| item == col).unwrap_or(0);
        group_value
          .get(position)
          .map_or(Datum::Null, OwnedDatum::as_datum)
      } else {
        Datum::Null
      };
      out.push_cell(out_col, value)?;
    }
    let agg_ty_slice = self.out_ty.get(self.group_col_li.len()..).unwrap_or(&[]);
    for (agg_index, agg) in self.agg_li.iter().enumerate() {
      let ty = agg_ty_slice
        .get(agg_index)
        .copied()
        .unwrap_or(SqlType::Numeric);
      let value = finalize_group_value(agg, agg_index, state, ty, ctx)?;
      out.push_cell(
        self.group_col_li.len().saturating_add(agg_index),
        value.as_datum(),
      )?;
    }
    Ok(())
  }

  /// Restarts the input scan and clears the group state.
  pub fn reset(&mut self) -> Result<()> {
    self.input.reset()?;
    self.stream_state = None;
    self.initialized = false;
    self.output = AggOut::Empty;
    self.multi_row = None;
    self.multi_set_index = 0;
    Ok(())
  }

  pub(crate) async fn next_chunk<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<Option<DataChunk>> {
    if self.streamed && self.grouping_set_li.len() <= 1 {
      return self.next_stream_chunk(ctx).await;
    }
    if !self.initialized {
      self.initialize(ctx).await?;
    }
    loop {
      ctx.checkpoint().await?;
      match replace(&mut self.output, AggOut::Empty) {
        AggOut::Empty => return Ok(None),
        AggOut::Memory {
          set,
          mut group_li,
          cursor,
        } => {
          if cursor >= group_li.len() {
            let next = self.start_multi_set(ctx).await?;
            self.output = next;
            continue;
          }
          let end = cursor
            .saturating_add(DEFAULT_CHUNK_ROW_CNT)
            .min(group_li.len());
          let row_cnt = end.saturating_sub(cursor);
          let mut chunk = DataChunk::with_lane_capacity(self.out_ty.clone(), row_cnt);
          for (index, slot) in group_li[cursor..end].iter_mut().enumerate() {
            ctx.tick(index)?;
            let value = take(&mut slot.0);
            let state = take(&mut slot.1);
            self.push_group_output(&set, &value, &state, &mut chunk, ctx)?;
          }
          chunk.finish_row_cnt(row_cnt);
          self.output = AggOut::Memory {
            set,
            group_li,
            cursor: end,
          };
          return Ok(Some(chunk));
        }
        AggOut::Spilled(mut out) => match self.spill_next(&mut out, ctx).await? {
          Some(chunk) => {
            self.output = AggOut::Spilled(out);
            return Ok(Some(chunk));
          }
          None => return Ok(None),
        },
        AggOut::GroupSpilled(mut out) => match self.group_spill_next(&mut out, ctx).await? {
          Some(chunk) => {
            self.output = AggOut::GroupSpilled(out);
            return Ok(Some(chunk));
          }
          None => return Ok(None),
        },
      }
    }
  }
}

/// Writes one already-columnar batch into partition zero of a spill manager.
async fn write_raw_chunk<D: SqlDialect, P: SysViewHostSpi, B: KvClient>(
  manager: &mut SpillManager<SpillBackend>,
  chunk: &DataChunk,
  ctx: &mut ExecContext<D, P, B>,
) -> Result<()> {
  if chunk.is_empty() {
    return Ok(());
  }
  manager
    .write_run(0, chunk, RunFilterKind::None, ctx)
    .await?;
  Ok(())
}

impl<B: KvClient> ExecutorMeta for AggregateExec<B> {
  fn name(&self) -> &'static str {
    if self.streamed {
      "StreamAgg"
    } else {
      "Aggregate"
    }
  }
  fn out_ty(&self) -> &[SqlType] {
    &self.out_ty
  }
}
