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
      slot.finalize_typed(agg.func, ty, &agg.order_li, agg.within_group_dir)
    })
}

/// One finalized group value together with its aggregate state.
type GroupValueLi = Vec<(Vec<OwnedDatum>, GroupState)>;

/// Constant inputs shared by every fold of one grouping set.
struct GroupFoldCfg<'a> {
  agg_li: &'a [AggSpec],
  set: &'a [usize],
  key_buf: SmallVec<[u8; 32]>,
  distinct_buf: SmallVec<[u8; 32]>,
  /// Scratch for one multi-column key payload, reused across every row.
  raw_buf: SmallVec<[u8; 64]>,
}

/// One selected row of a column batch.
struct ChunkRow<'a> {
  chunk: &'a DataChunk,
  row: usize,
}

/// Folds one selected row of a column batch into a group table.
///
/// `col_buf` is owned by the caller and reused across every row of a batch, so
/// folding a chunk allocates no per-row column buffer.
fn fold_group_state<'a, D: SqlDialect, P: SysViewHostSpi, B: KvClient>(
  cfg: &mut GroupFoldCfg<'_>,
  group_map: &mut HashMap<SmallVec<[u8; 32]>, usize>,
  group_li: &mut GroupValueLi,
  chunk_row: ChunkRow<'a>,
  col_buf: &mut Vec<Datum<'a>>,
  ctx: &ExecContext<D, P, B>,
) -> Result<()> {
  chunk_row.chunk.datum_li_into(chunk_row.row, col_buf)?;
  fold_group_col_li(cfg, group_map, group_li, col_buf, ctx)
}

/// Folds one owning row, used by the row-based spill reader.
fn fold_group_row<D: SqlDialect, P: SysViewHostSpi, B: KvClient>(
  cfg: &mut GroupFoldCfg<'_>,
  group_map: &mut HashMap<SmallVec<[u8; 32]>, usize>,
  group_li: &mut GroupValueLi,
  row: &DataRow,
  ctx: &ExecContext<D, P, B>,
) -> Result<()> {
  let col_li: SmallVec<[Datum<'_>; 32]> = row.iter().map(OwnedDatum::as_datum).collect();
  fold_group_col_li(cfg, group_map, group_li, &col_li, ctx)
}

/// Folds one row read as borrowed column lanes.
fn fold_group_col_li<D: SqlDialect, P: SysViewHostSpi, B: KvClient>(
  cfg: &mut GroupFoldCfg<'_>,
  group_map: &mut HashMap<SmallVec<[u8; 32]>, usize>,
  group_li: &mut GroupValueLi,
  col_li: &[Datum<'_>],
  ctx: &ExecContext<D, P, B>,
) -> Result<()> {
  encode_group_key_into_small(col_li, cfg.set, &mut cfg.key_buf, &mut cfg.raw_buf)?;
  let index = match group_map.get(cfg.key_buf.as_slice()) {
    Some(&index) => index,
    None => {
      let index = group_li.len();
      group_map.insert(cfg.key_buf.clone(), index);
      group_li.push((group_value_of_col_li(col_li, cfg.set)?, new_group_state(cfg.agg_li)));
      index
    }
  };
  if let Some((_, state)) = group_li.get_mut(index) {
    feed_group_row_opt(cfg.agg_li, col_li, state, &mut cfg.distinct_buf, ctx)?;
  }
  Ok(())
}

/// Encodes the group-table key straight from borrowed column lanes.
///
/// A single integer or text key is written directly into the shared key buffer,
/// so the common hash-aggregate shape allocates nothing per row; every other
/// shape keeps the length-prefixed canonical encoding.
fn encode_group_key_into_small(
  col_li: &[Datum<'_>],
  key_col_li: &[usize],
  out: &mut SmallVec<[u8; 32]>,
  raw: &mut SmallVec<[u8; 64]>,
) -> Result<()> {
  out.clear();
  if let [col] = key_col_li {
    let value = col_li.get(*col).copied().ok_or(Error::RowWidth)?;
    if encode_single_key(value, out) {
      return Ok(());
    }
  }
  encode_canonical_key_into(col_li, key_col_li, out, raw)
}

/// Encodes the spill-partition key, which must match the row-key form.
fn encode_col_key_into_small(
  col_li: &[Datum<'_>],
  key_col_li: &[usize],
  out: &mut SmallVec<[u8; 32]>,
  raw: &mut SmallVec<[u8; 64]>,
) -> Result<()> {
  out.clear();
  encode_canonical_key_into(col_li, key_col_li, out, raw)
}

/// Appends every length-prefixed canonical key segment.
fn encode_canonical_key_into(
  col_li: &[Datum<'_>],
  key_col_li: &[usize],
  out: &mut SmallVec<[u8; 32]>,
  raw: &mut SmallVec<[u8; 64]>,
) -> Result<()> {
  for col in key_col_li {
    let value = col_li.get(*col).copied().ok_or(Error::RowWidth)?;
    raw.clear();
    if canonical_encode_datum_into(value, SqlType::Unknown, raw).is_none() {
      // SQL `NULL` contributes no payload; the trailing flag records it.
      raw.clear();
    }
    out.extend_from_slice(&(raw.len() as u32).to_le_bytes());
    out.extend_from_slice(raw);
    out.push(u8::from(value.is_null()));
  }
  Ok(())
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


/// Heap bytes retained by one datum beyond its inline slot.
fn datum_heap_byte(value: &OwnedDatum) -> usize {
  match value {
    OwnedDatum::Text(text) => text.len(),
    OwnedDatum::Bytea(raw) => raw.len(),
    OwnedDatum::Jsonb(doc) => doc.as_bytes().len(),
    OwnedDatum::Array(array) => array.as_bytes().len(),
    OwnedDatum::Vector(items) => items.len().saturating_mul(4),
    OwnedDatum::Numeric(SqlDecimal::Big(_)) => 64,
    _ => 0,
  }
}


impl GroupState {
  /// Bytes retained by every aggregate state and distinct set.
  fn byte(&self) -> usize {
    let state_byte: usize = self.state_li.iter().map(state_slot_byte).sum();
    let distinct_byte: usize = self
      .distinct_li
      .iter()
      .flatten()
      .map(DistinctSet::byte)
      .sum();
    state_byte.saturating_add(distinct_byte)
  }
}

/// Heap bytes retained by one aggregate state slot.
fn state_slot_byte(state: &AggState) -> usize {
  match state {
    AggState::Count(_) => size_of::<u64>(),
    AggState::Sum { dec, .. } | AggState::Avg { dec, .. } => {
      size_of::<i128>()
        .saturating_add(size_of::<f64>() * 2)
        .saturating_add(dec.as_ref().map_or(0, |_| 64))
        .saturating_add(16)
    }
    AggState::Min(value) | AggState::Max(value) => value
      .as_ref()
      .map_or(size_of::<OwnedDatum>(), |value| {
        size_of::<OwnedDatum>().saturating_add(datum_heap_byte(value))
      }),
    AggState::BoolAnd { .. } | AggState::BoolOr { .. } => size_of::<u64>() * 2,
    AggState::BitAnd(_) | AggState::BitOr(_) => size_of::<i128>(),
    AggState::StringAgg { item_li } => item_li
      .iter()
      .map(|(text, keys, delim)| {
        text.len()
          .saturating_add(key_li_byte(keys))
          .saturating_add(delim.as_ref().map_or(0, String::len))
          .saturating_add(size_of::<OrderedText>())
      })
      .sum(),
    AggState::ArrayAgg { item_li } | AggState::JsonbAgg { item_li } => item_li
      .iter()
      .map(|(value, keys)| {
        datum_heap_byte(value)
          .saturating_add(key_li_byte(keys))
          .saturating_add(size_of::<OrderedDatum>())
      })
      .sum(),
    AggState::JsonbObjectAgg { pair_li } => pair_li
      .iter()
      .map(|((key, value), keys)| {
        key.len()
          .saturating_add(datum_heap_byte(value))
          .saturating_add(key_li_byte(keys))
          .saturating_add(size_of::<OrderedPair>())
      })
      .sum(),
    AggState::Var(_) => 64,
    AggState::Percentile { item_li, .. } => item_li
      .iter()
      .map(|value| size_of::<OwnedDatum>().saturating_add(datum_heap_byte(value)))
      .sum(),
  }
}

/// Heap bytes of one aggregate-local sort key.
fn key_li_byte(keys: &[OwnedDatum]) -> usize {
  keys
    .iter()
    .map(|key| size_of::<OwnedDatum>().saturating_add(datum_heap_byte(key)))
    .sum()
}

/// Bytes retained by one group table, including keys and aggregate state.
fn group_table_byte(group_li: &GroupValueLi) -> usize {
  group_li
    .iter()
    .map(|(value, state)| {
      key_li_byte(value)
        .saturating_add(state.byte())
        .saturating_add(32)
    })
    .sum()
}

/// Salted hash partition used by recursive sub-partition spill.
fn group_part_salted(
  value: &[OwnedDatum],
  dense: &[usize],
  salt: u64,
  out: &mut SmallVec<[u8; 32]>,
) -> Result<u16> {
  out.clear();
  encode_row_key_into_small(value, dense, out)?;
  Ok(((ihash::hash64(out.as_slice()) ^ salt) % u64::from(AGG_PART_CNT)) as u16)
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
  Ok(((ihash::hash64(out.as_slice()) ^ salt) % u64::from(AGG_PART_CNT)) as u16)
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
      initialized: false,
      output: AggOut::Empty,
      multi_row: None,
      multi_set_index: 0,
    }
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
      let (mut group_li, manager) = self.fold_stream(ctx, &set).await?;
      if group_li.is_empty() && set.is_empty() {
        let mut state = self.new_state();
        init_empty_percentile(&self.agg_li, &mut state, ctx)?;
        group_li.push((Vec::new(), state));
      }
      self.output = match manager {
        Some(manager) => AggOut::Spilled(SpillOut {
          manager,
          seed_li: group_li,
          set,
          input_ty: self.input.out_ty().to_vec(),
          part: 0,
          part_end: AGG_PART_CNT,
          loaded: false,
          group_li: Vec::new(),
          cursor: 0,
          child: None,
          salt: 0,
          depth: 0,
        }),
        None => AggOut::Memory {
          set,
          group_li,
          cursor: 0,
        },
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
  ) -> Result<(GroupValueLi, Option<SpillManager<SpillBackend>>)> {
    let work_mem = self.work_mem.min(ctx.work_mem).max(1);
    let mut group_map: HashMap<SmallVec<[u8; 32]>, usize> = HashMap::default();
    let mut group_li: GroupValueLi = Vec::new();
    let mut manager: Option<SpillManager<SpillBackend>> = None;
    let agg_li = self.agg_li.clone();
    let mut fold_cfg = GroupFoldCfg {
      agg_li: &agg_li,
      set,
      key_buf: SmallVec::new(),
      distinct_buf: SmallVec::new(),
      raw_buf: SmallVec::new(),
    };
    while let Some(mut chunk) = next_boxed(&mut self.input, ctx).await? {
      ctx.checkpoint().await?;
      if let Some(manager) = manager.as_mut() {
        partition_group_chunk(manager, set, &chunk, ctx).await?;
        continue;
      }
      let row_cnt = chunk.row_len();
      let mut spill_from = None;
      {
        let mut col_buf: Vec<Datum<'_>> = Vec::with_capacity(chunk.col_len());
        for index in 0..row_cnt {
          fold_group_state(
            &mut fold_cfg,
            &mut group_map,
            &mut group_li,
            ChunkRow {
              chunk: &chunk,
              row: index,
            },
            &mut col_buf,
            ctx,
          )?;
          if group_table_byte(&group_li) > work_mem {
            spill_from = Some(index.saturating_add(1));
            break;
          }
        }
      }
      if let Some(start) = spill_from {
        chunk.split_off_front(start)?.ok_or(Error::RowWidth)?;
        let mut next = self.take_spill(ctx)?;
        if !chunk.is_empty() {
          partition_group_chunk(&mut next, set, &chunk, ctx).await?;
        }
        manager = Some(next);
      }
    }
    Ok((group_li, manager))
  }

  /// Retains the whole input once for multiple grouping sets.
  async fn load_input_rows<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<InputRows> {
    let work_mem = self.work_mem.min(ctx.work_mem).max(1);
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
    let work_mem = self.work_mem.min(ctx.work_mem).max(1);
    let mut group_map: HashMap<SmallVec<[u8; 32]>, usize> = HashMap::default();
    let mut group_li: GroupValueLi = Vec::new();
    let mut fold_cfg = GroupFoldCfg {
      agg_li: &self.agg_li,
      set: &set,
      key_buf: SmallVec::new(),
      distinct_buf: SmallVec::new(),
      raw_buf: SmallVec::new(),
    };
    match input {
      InputRows::Memory(chunk_li) => {
        for chunk in &chunk_li {
          let mut col_buf: Vec<Datum<'_>> = Vec::with_capacity(chunk.col_len());
          for row in 0..chunk.row_len() {
            fold_group_state(
              &mut fold_cfg,
              &mut group_map,
              &mut group_li,
              ChunkRow { chunk, row },
              &mut col_buf,
              ctx,
            )?;
            ensure_work_mem(group_table_byte(&group_li), work_mem)?;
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
            fold_group_row(
              &mut fold_cfg,
              &mut group_map,
              &mut group_li,
              &row,
              ctx,
            )?;
            ensure_work_mem(group_table_byte(&group_li), work_mem)?;
          }
        }
        drop(reader_li);
        self.multi_row = Some(InputRows::Spill(manager));
      }
    }
    if group_li.is_empty() && set.is_empty() {
      let mut state = new_group_state(&self.agg_li);
      init_empty_percentile(&self.agg_li, &mut state, ctx)?;
      group_li.push((Vec::new(), state));
    }
    Ok(AggOut::Memory {
      set,
      group_li,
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
        group_value.get(position).map_or(Datum::Null, OwnedDatum::as_datum)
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
      out.push_cell(self.group_col_li.len().saturating_add(agg_index), value.as_datum())?;
    }
    Ok(())
  }

  /// Restarts the input scan and clears the group state.
  pub fn reset(&mut self) -> Result<()> {
    self.input.reset()?;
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
          for slot in &mut group_li[cursor..end] {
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
    "Aggregate"
  }
  fn out_ty(&self) -> &[SqlType] {
    &self.out_ty
  }
}
