#[derive(Debug, Clone, Default)]
enum DistinctKind {
  #[default]
  Empty,
  Int(HashSet<i64>),
  Text(HashSet<LocalHipStr<'static>>),
  General(HashSet<SmallVec<[u8; 32]>>),
}

/// Type-specialized distinct-value filter for aggregate inputs.
#[derive(Debug, Clone, Default)]
pub(crate) struct DistinctSet {
  has_null: bool,
  kind: DistinctKind,
}

impl DistinctSet {
  fn insert(&mut self, value: &OwnedDatum, key_buf: &mut SmallVec<[u8; 32]>) -> Result<bool> {
    if value.is_null() {
      if self.has_null {
        return Ok(false);
      }
      self.has_null = true;
      return Ok(true);
    }
    if matches!(self.kind, DistinctKind::Empty) {
      self.kind = if exact_i64(value).is_some() {
        DistinctKind::Int(HashSet::default())
      } else if matches!(value, OwnedDatum::Text(_)) {
        DistinctKind::Text(HashSet::default())
      } else {
        DistinctKind::General(HashSet::default())
      };
    }
    match &mut self.kind {
      DistinctKind::Int(set) => {
        if let Some(int_val) = exact_i64(value) {
          return Ok(set.insert(int_val));
        }
      }
      DistinctKind::Text(set) => {
        if let OwnedDatum::Text(text) = value {
          if set.contains(text.as_str()) {
            return Ok(false);
          }
          return Ok(set.insert(text.clone()));
        }
      }
      DistinctKind::General(set) => {
        encode_row_key_into_small(from_ref(value), &[0], key_buf)?;
        if set.contains(key_buf.as_slice()) {
          return Ok(false);
        }
        return Ok(set.insert(key_buf.clone()));
      }
      DistinctKind::Empty => {}
    }
    self.upgrade_to_general(key_buf)?;
    if let DistinctKind::General(set) = &mut self.kind {
      encode_row_key_into_small(from_ref(value), &[0], key_buf)?;
      if set.contains(key_buf.as_slice()) {
        return Ok(false);
      }
      return Ok(set.insert(key_buf.clone()));
    }
    Ok(false)
  }

  /// Inserts one `(key, value)` pair, used by `jsonb_object_agg(DISTINCT ...)`.
  fn insert_pair(
    &mut self,
    key: &OwnedDatum,
    value: &OwnedDatum,
    key_buf: &mut SmallVec<[u8; 32]>,
  ) -> Result<bool> {
    if matches!(self.kind, DistinctKind::Empty) {
      self.kind = DistinctKind::General(HashSet::default());
    }
    if let DistinctKind::General(set) = &mut self.kind {
      encode_row_key_into_small(&[key.clone(), value.clone()], &[0, 1], key_buf)?;
      if set.contains(key_buf.as_slice()) {
        return Ok(false);
      }
      return Ok(set.insert(key_buf.clone()));
    }
    self.upgrade_to_general(key_buf)?;
    if let DistinctKind::General(set) = &mut self.kind {
      encode_row_key_into_small(&[key.clone(), value.clone()], &[0, 1], key_buf)?;
      if set.contains(key_buf.as_slice()) {
        return Ok(false);
      }
      return Ok(set.insert(key_buf.clone()));
    }
    Ok(false)
  }

  fn upgrade_to_general(&mut self, key_buf: &mut SmallVec<[u8; 32]>) -> Result<()> {
    let prev = take(&mut self.kind);
    let mut general = HashSet::default();
    match prev {
      DistinctKind::Int(set) => {
        general.reserve(set.len());
        for val in set {
          let datum = OwnedDatum::Int8(val);
          encode_row_key_into_small(from_ref(&datum), &[0], key_buf)?;
          general.insert(key_buf.clone());
        }
      }
      DistinctKind::Text(set) => {
        general.reserve(set.len());
        for text in set {
          let datum = OwnedDatum::Text(text);
          encode_row_key_into_small(from_ref(&datum), &[0], key_buf)?;
          general.insert(key_buf.clone());
        }
      }
      DistinctKind::General(set) => {
        self.kind = DistinctKind::General(set);
        return Ok(());
      }
      DistinctKind::Empty => {}
    }
    self.kind = DistinctKind::General(general);
    Ok(())
  }
}

#[inline]
fn exact_i64(value: &OwnedDatum) -> Option<i64> {
  match value {
    OwnedDatum::Int1(v) => Some(i64::from(*v)),
    OwnedDatum::Int2(v) => Some(i64::from(*v)),
    OwnedDatum::Int4(v) => Some(i64::from(*v)),
    OwnedDatum::Int8(v) => Some(*v),
    _ => None,
  }
}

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

pub(crate) fn finalize_group_agg(
  agg_li: &[AggSpec],
  agg_ty_li: &[SqlType],
  state: &GroupState,
  out: &mut Vec<OwnedDatum>,
) -> Result<()> {
  for (agg_index, agg) in agg_li.iter().enumerate() {
    let ty = agg_ty_li
      .get(agg_index)
      .copied()
      .unwrap_or(SqlType::Numeric);
    let value = state
      .state_li
      .get(agg_index)
      .map_or(Ok(OwnedDatum::Null), |slot| {
        slot.finalize_typed(agg.func, ty, &agg.order_li)
      })?;
    out.push(value);
  }
  Ok(())
}

/// One finalized group value together with its aggregate state.
type GroupValueLi = Vec<(Vec<OwnedDatum>, GroupState)>;

/// Constant inputs shared by every fold of one grouping set.
struct GroupFoldCfg<'a> {
  agg_li: &'a [AggSpec],
  set: &'a [usize],
  has_bound: bool,
  key_buf: SmallVec<[u8; 32]>,
}

/// Folds one input row into a group table that outlives a single spill chunk.
fn fold_group_state<D: SqlDialect, P: SysViewHostSpi>(
  cfg: &mut GroupFoldCfg<'_>,
  group_map: &mut HashMap<SmallVec<[u8; 32]>, usize>,
  group_li: &mut GroupValueLi,
  row: &DataRow,
  distinct_key_buf: &mut SmallVec<[u8; 32]>,
  ctx: &ExecContext<D, P>,
) -> Result<()> {
  encode_row_key_into_small(row, cfg.set, &mut cfg.key_buf)?;
  let index = match group_map.get(cfg.key_buf.as_slice()) {
    Some(&index) => index,
    None => {
      let index = group_li.len();
      group_map.insert(cfg.key_buf.clone(), index);
      group_li.push((group_value_li(row, cfg.set)?, new_group_state(cfg.agg_li)));
      index
    }
  };
  if let Some((_, state)) = group_li.get_mut(index) {
    feed_group_row_opt(
      cfg.agg_li,
      row,
      state,
      distinct_key_buf,
      cfg.has_bound,
      ctx,
    )?;
  }
  Ok(())
}


/// Heap bytes retained by one datum beyond its inline slot.
fn datum_heap_byte(value: &OwnedDatum) -> usize {
  match value {
    OwnedDatum::Text(text) => text.len(),
    OwnedDatum::Bytea(raw) => raw.len(),
    OwnedDatum::Jsonb(raw) => raw.len(),
    OwnedDatum::Array(array) => array.as_bytes().len(),
    OwnedDatum::Vector(items) => items.len().saturating_mul(4),
    OwnedDatum::Numeric(SqlDecimal::Big(_)) => 64,
    _ => 0,
  }
}

impl DistinctSet {
  /// Bytes retained by the distinct set, including heap keys.
  fn byte(&self) -> usize {
    let entry = match &self.kind {
      DistinctKind::Empty => 0,
      DistinctKind::Int(set) => set.len().saturating_mul(size_of::<i64>() + 8),
      DistinctKind::Text(set) => set
        .iter()
        .map(|text| size_of::<LocalHipStr<'static>>().saturating_add(text.len() + 8))
        .sum(),
      DistinctKind::General(set) => set
        .iter()
        .map(|key| key.len().saturating_add(size_of::<SmallVec<[u8; 32]>>() + 8))
        .sum(),
    };
    entry.saturating_add(usize::from(self.has_null))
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

/// Input rows retained for multiple grouping sets.
enum InputRows {
  /// Rows small enough to stay in memory.
  Memory(Vec<DataRow>),
  /// Rows written to one spill partition and re-read per grouping set.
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
pub struct AggregateExec {
  out_ty: Vec<SqlType>,
  input: Box<PhysExec>,
  group_col_li: Vec<usize>,
  grouping_set_li: Vec<Vec<usize>>,
  agg_li: Vec<AggSpec>,
  spill: Option<SpillManager<SpillBackend>>,
  /// Factory for recursive sub-partition managers when the outer device
  /// cannot be cloned (in-memory tests).
  spill_factory: Option<SpillFactory>,
  work_mem: usize,
  initialized: bool,
  output: AggOut,
  multi_row: Option<InputRows>,
  multi_set_index: usize,
}

impl AggregateExec {
  /// Creates the operator.
  pub fn new(
    input: Box<PhysExec>,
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
      spill_factory: None,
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

  /// Uses a factory for recursive overflow sub-partitions.
  ///
  /// In-memory test devices cannot be cloned, so the caller supplies a fresh
  /// manager per recursive stage. An operator without a factory falls back to
  /// the statement spill directory.
  pub fn with_spill_factory(
    mut self,
    factory: SpillFactory,
  ) -> Self {
    self.spill_factory = Some(factory);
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
    ctx: &ExecContext<D, P>,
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
    ctx: &mut ExecContext<D, P>,
  ) -> Result<()> {
    self.initialized = true;
    let sets = self.grouping_set_li.clone();
    if sets.len() <= 1 {
      let set = sets
        .first()
        .cloned()
        .unwrap_or_else(|| self.group_col_li.clone());
      let mut distinct_buf = SmallVec::<[u8; 32]>::new();
      let has_bound = any_bound_expr(&self.agg_li);
      let (mut group_li, manager) = self.fold_stream(ctx, &set, &mut distinct_buf, has_bound).await?;
      if group_li.is_empty() && set.is_empty() {
        group_li.push((Vec::new(), self.new_state()));
      }
      self.output = match manager {
        Some(manager) => AggOut::Spilled(SpillOut {
          manager,
          seed_li: group_li,
          set,
          input_ty: self.input.out_ty().to_vec(),
          has_bound,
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
    ctx: &mut ExecContext<D, P>,
    set: &[usize],
    distinct_buf: &mut SmallVec<[u8; 32]>,
    has_bound: bool,
  ) -> Result<(GroupValueLi, Option<SpillManager<SpillBackend>>)> {
    let work_mem = self.work_mem.min(ctx.work_mem).max(1);
    let mut group_map: HashMap<SmallVec<[u8; 32]>, usize> = HashMap::default();
    let mut group_li: GroupValueLi = Vec::new();
    let mut manager: Option<SpillManager<SpillBackend>> = None;
    let agg_li = self.agg_li.clone();
    let mut fold_cfg = GroupFoldCfg {
      agg_li: &agg_li,
      set,
      has_bound,
      key_buf: SmallVec::new(),
    };
    while let Some(mut chunk) = next_boxed(&mut self.input, ctx).await? {
      ctx.checkpoint().await?;
      if let Some(manager) = manager.as_mut() {
        partition_group_chunk(manager, set, &chunk, ctx).await?;
        continue;
      }
      let row_cnt = chunk.row_len();
      let mut spill_from = None;
      for index in 0..row_cnt {
        let row = chunk.row(index).ok_or(Error::RowWidth)?;
        fold_group_state(
          &mut fold_cfg,
          &mut group_map,
          &mut group_li,
          &row,
          distinct_buf,
          ctx,
        )?;
        if group_table_byte(&group_li) > work_mem {
          spill_from = Some(index.saturating_add(1));
          break;
        }
      }
      if let Some(start) = spill_from {
        let _ = chunk.split_off_front(start)?;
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
    ctx: &mut ExecContext<D, P>,
  ) -> Result<InputRows> {
    let work_mem = self.work_mem.min(ctx.work_mem).max(1);
    let input_ty = self.input.out_ty().to_vec();
    let mut buffer: Vec<DataRow> = Vec::new();
    let mut buffer_byte = 0usize;
    let mut manager: Option<SpillManager<SpillBackend>> = None;
    while let Some(chunk) = next_boxed(&mut self.input, ctx).await? {
      ctx.checkpoint().await?;
      if let Some(manager) = manager.as_mut() {
        write_raw_chunk(manager, &chunk, ctx).await?;
        continue;
      }
      for index in 0..chunk.row_len() {
        let row = chunk.row(index).ok_or(Error::RowWidth)?;
        buffer_byte = buffer_byte.saturating_add(estimate_group_row_byte(&row, &[]));
        buffer.push(row);
      }
      if buffer_byte > work_mem {
        let mut next = self.take_spill(ctx)?;
        write_raw_run(&mut next, take(&mut buffer), &input_ty, ctx).await?;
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
    ctx: &mut ExecContext<D, P>,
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
    let has_bound = any_bound_expr(&self.agg_li);
    let mut distinct_buf = SmallVec::<[u8; 32]>::new();
    let mut group_map: HashMap<SmallVec<[u8; 32]>, usize> = HashMap::default();
    let mut group_li: GroupValueLi = Vec::new();
    let mut fold_cfg = GroupFoldCfg {
      agg_li: &self.agg_li,
      set: &set,
      has_bound,
      key_buf: SmallVec::new(),
    };
    match input {
      InputRows::Memory(row_li) => {
        for row in &row_li {
          fold_group_state(
            &mut fold_cfg,
            &mut group_map,
            &mut group_li,
            row,
            &mut distinct_buf,
            ctx,
          )?;
          ensure_work_mem(group_table_byte(&group_li), work_mem)?;
        }
        self.multi_row = Some(InputRows::Memory(row_li));
      }
      InputRows::Spill(mut manager) => {
        let input_ty = self.input.out_ty().to_vec();
        let mut reader_li = manager.part_reader_li(0, &input_ty, None, ctx).await?;
        for reader in &mut reader_li {
          while let Some(row) = reader.next_row(ctx).await? {
            ctx.checkpoint().await?;
            fold_group_state(
              &mut fold_cfg,
              &mut group_map,
              &mut group_li,
              &row,
              &mut distinct_buf,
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
      group_li.push((Vec::new(), new_group_state(&self.agg_li)));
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

  fn build_group_output(
    &self,
    set: &[usize],
    group_value: Vec<OwnedDatum>,
    state: &GroupState,
  ) -> Result<DataRow> {
    let mut row = Vec::with_capacity(self.out_ty.len());
    for col in &self.group_col_li {
      if set.contains(col) {
        let position = set.iter().position(|item| item == col).unwrap_or(0);
        row.push(
          group_value
            .get(position)
            .cloned()
            .unwrap_or(OwnedDatum::Null),
        );
      } else {
        row.push(OwnedDatum::Null);
      }
    }
    let agg_ty_slice = self.out_ty.get(self.group_col_li.len()..).unwrap_or(&[]);
    finalize_group_agg(&self.agg_li, agg_ty_slice, state, &mut row)?;
    Ok(row)
  }

  pub(crate) async fn next_chunk<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P>,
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
          let mut col_li: Vec<Vec<OwnedDatum>> = (0..self.out_ty.len())
            .map(|_| Vec::with_capacity(end.saturating_sub(cursor)))
            .collect();
          for slot in &mut group_li[cursor..end] {
            let value = take(&mut slot.0);
            let state = take(&mut slot.1);
            let row = self.build_group_output(&set, value, &state)?;
            for (col, value) in col_li.iter_mut().zip(row) {
              col.push(value);
            }
          }
          self.output = AggOut::Memory {
            set,
            group_li,
            cursor: end,
          };
          return Ok(Some(DataChunk::from_column(self.out_ty.clone(), col_li)?));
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
async fn write_raw_chunk<D: SqlDialect, P: SysViewHostSpi>(
  manager: &mut SpillManager<SpillBackend>,
  chunk: &DataChunk,
  ctx: &mut ExecContext<D, P>,
) -> Result<()> {
  if chunk.is_empty() {
    return Ok(());
  }
  manager
    .write_run(0, chunk, RunFilterKind::None, ctx)
    .await?;
  Ok(())
}

/// Writes raw input rows into partition zero of a spill manager.
async fn write_raw_run<D: SqlDialect, P: SysViewHostSpi>(
  manager: &mut SpillManager<SpillBackend>,
  row_li: Vec<DataRow>,
  input_ty: &[SqlType],
  ctx: &mut ExecContext<D, P>,
) -> Result<()> {
  if row_li.is_empty() {
    return Ok(());
  }
  let chunk = DataChunk::from_row_li(input_ty.to_vec(), row_li)?;
  manager
    .write_run(0, &chunk, RunFilterKind::None, ctx)
    .await?;
  Ok(())
}

impl ExecutorMeta for AggregateExec {
  fn name(&self) -> &'static str {
    "Aggregate"
  }
  fn out_ty(&self) -> &[SqlType] {
    &self.out_ty
  }
}
