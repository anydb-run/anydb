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
  out_ty: &'a [SqlType],
  set: &'a [usize],
  work_mem: usize,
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
      ensure_work_mem(
        group_li
          .len()
          .saturating_mul(cfg.out_ty.len().max(1))
          .saturating_mul(size_of::<OwnedDatum>()),
        cfg.work_mem,
      )?;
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

/// Hash aggregation with grouping sets, exact `DISTINCT` and Grace spilling.
pub struct AggregateExec {
  out_ty: Vec<SqlType>,
  input: Box<PhysExec>,
  group_col_li: Vec<usize>,
  grouping_set_li: Vec<Vec<usize>>,
  agg_li: Vec<AggSpec>,
  spill: Option<SpillManager<SpillBackend>>,
  work_mem: usize,
  initialized: bool,
  output_li: Vec<DataRow>,
  cursor: usize,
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
      work_mem: 64 * 1024 * 1024,
      initialized: false,
      output_li: Vec::new(),
      cursor: 0,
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

  async fn initialize<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P>,
  ) -> Result<()> {
    let mut distinct_key_buf = SmallVec::<[u8; 32]>::new();
    let has_bound = any_bound_expr(&self.agg_li);
    let mut out = Vec::new();
    if self.grouping_set_li.len() <= 1 {
      let set = self
        .grouping_set_li
        .first()
        .cloned()
        .unwrap_or_else(|| self.group_col_li.clone());
      if set.is_empty() {
        let mut global = self.new_state();
        while let Some(chunk) = next_boxed(&mut self.input, ctx).await? {
          ctx.checkpoint().await?;
          for row in chunk.into_row_li() {
            feed_group_row_opt(
              &self.agg_li,
              &row,
              &mut global,
              &mut distinct_key_buf,
              has_bound,
              ctx,
            )?;
          }
        }
        out.push(self.build_group_output(&[], Vec::new(), &global)?);
      } else {
        let group_li = self
          .collect_group_rows(ctx, &set, &mut distinct_key_buf, has_bound)
          .await?;
        out.reserve(group_li.len());
        for (group_value, state) in group_li {
          out.push(self.build_group_output(&set, group_value, &state)?);
        }
      }
      self.output_li = out;
      self.initialized = true;
      return Ok(());
    }

    // A grouping-set query needs every input row for each set, so the input is
    // materialized once under an explicit memory check.
    let row_li = collect_all_async(&mut self.input, ctx).await?;
    ensure_work_mem(
      row_li
        .len()
        .saturating_mul(self.out_ty.len().max(1))
        .saturating_mul(size_of::<OwnedDatum>()),
      ctx.work_mem,
    )?;
    let set_li = self.grouping_set_li.clone();
    let mut key_buf = SmallVec::<[u8; 32]>::new();
    for set in &set_li {
      ctx.checkpoint().await?;
      let mut group_map: HashMap<SmallVec<[u8; 32]>, usize> = HashMap::default();
      let mut group_li: GroupValueLi = Vec::new();
      for row in &row_li {
        encode_row_key_into_small(row, set, &mut key_buf)?;
        let index = match group_map.get(key_buf.as_slice()) {
          Some(&index) => index,
          None => {
            let index = group_li.len();
            group_map.insert(key_buf.clone(), index);
            group_li.push((group_value_li(row, set)?, self.new_state()));
            ensure_work_mem(
              group_li
                .len()
                .saturating_mul(self.out_ty.len().max(1))
                .saturating_mul(size_of::<OwnedDatum>()),
              ctx.work_mem,
            )?;
            index
          }
        };
        if let Some((_, state)) = group_li.get_mut(index) {
          feed_group_row_opt(
            &self.agg_li,
            row,
            state,
            &mut distinct_key_buf,
            has_bound,
            ctx,
          )?;
        }
      }
      if group_li.is_empty() && set.is_empty() {
        group_li.push((Vec::new(), self.new_state()));
      }
      for (group_value, state) in group_li {
        out.push(self.build_group_output(set, group_value, &state)?);
      }
    }
    self.output_li = out;
    self.initialized = true;
    Ok(())
  }

  /// Aggregates one grouping set, spilling raw input rows by group hash when
  /// the in-memory group table would cross `work_mem`.
  async fn collect_group_rows<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P>,
    set: &[usize],
    distinct_key_buf: &mut SmallVec<[u8; 32]>,
    has_bound: bool,
  ) -> Result<GroupValueLi> {
    let work_mem = self.work_mem.min(ctx.work_mem).max(1);
    let input_ty = self.input.out_ty().to_vec();
    let mut buffer: Vec<DataRow> = Vec::new();
    let mut buffer_byte = 0usize;
    let mut manager: Option<SpillManager<SpillBackend>> = None;
    while let Some(chunk) = next_boxed(&mut self.input, ctx).await? {
      ctx.checkpoint().await?;
      let row_li = chunk.into_row_li();
      if let Some(manager) = manager.as_mut() {
        partition_group_row_li(manager, set, row_li, &input_ty, ctx).await?;
        continue;
      }
      for row in row_li {
        buffer_byte = buffer_byte.saturating_add(estimate_group_row_byte(&row, set));
        buffer.push(row);
      }
      if buffer_byte > work_mem {
        // A session that never configured a spill device must fail instead of
        // silently moving the partition into a second unbounded memory table.
        let Some(mut next_manager) = self.spill.take() else {
          return Err(Error::WorkMemExceeded);
        };
        partition_group_row_li(&mut next_manager, set, take(&mut buffer), &input_ty, ctx).await?;
        buffer_byte = 0;
        manager = Some(next_manager);
      }
    }
    let mut fold_cfg = GroupFoldCfg {
      agg_li: &self.agg_li,
      out_ty: &self.out_ty,
      set,
      work_mem,
      has_bound,
      key_buf: SmallVec::new(),
    };
    if let Some(mut manager) = manager {
      let mut out = Vec::new();
      // Every run of one partition is streamed through a single group table,
      // so the same grouping key is merged across chunks instead of being
      // emitted once per chunk. Only one partition is resident at a time.
      for part in 0..AGG_PART_CNT {
        let mut group_map: HashMap<SmallVec<[u8; 32]>, usize> = HashMap::default();
        let mut group_li: GroupValueLi = Vec::new();
        let mut reader_li = manager.part_reader_li(part, &input_ty, None, ctx).await?;
        for reader in &mut reader_li {
          while let Some(row) = reader.next_row(ctx).await? {
            ctx.checkpoint().await?;
            fold_group_state(
              &mut fold_cfg,
              &mut group_map,
              &mut group_li,
              &row,
              distinct_key_buf,
              ctx,
            )?;
          }
        }
        drop(reader_li);
        out.extend(group_li);
      }
      manager.clear();
      return Ok(out);
    }
    self.aggregate_row_slice(&mut fold_cfg, &buffer, distinct_key_buf, ctx)
  }

  /// Folds one row slice into a fresh group table.
  fn aggregate_row_slice<D: SqlDialect, P: SysViewHostSpi>(
    &self,
    fold_cfg: &mut GroupFoldCfg<'_>,
    row_li: &[DataRow],
    distinct_key_buf: &mut SmallVec<[u8; 32]>,
    ctx: &ExecContext<D, P>,
  ) -> Result<GroupValueLi> {
    let mut group_map: HashMap<SmallVec<[u8; 32]>, usize> = HashMap::default();
    let mut group_li: GroupValueLi = Vec::new();
    for row in row_li {
      fold_group_state(
        fold_cfg,
        &mut group_map,
        &mut group_li,
        row,
        distinct_key_buf,
        ctx,
      )?;
    }
    Ok(group_li)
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

  fn new_state(&self) -> GroupState {
    new_group_state(&self.agg_li)
  }

  pub(crate) async fn next_chunk<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P>,
  ) -> Result<Option<DataChunk>> {
    if !self.initialized {
      self.initialize(ctx).await?;
    }
    ctx.checkpoint().await?;
    let Some(row_li) = take_row_slice(&mut self.output_li, &mut self.cursor) else {
      return Ok(None);
    };
    Ok(Some(DataChunk::from_row_li(self.out_ty.clone(), row_li)?))
  }
}

/// Rough memory weight of one row retained for group-key discovery.
impl ExecutorMeta for AggregateExec {
  fn name(&self) -> &'static str {
    "Aggregate"
  }
  fn out_ty(&self) -> &[SqlType] {
    &self.out_ty
  }
}

