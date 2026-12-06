impl KeySink for SmallVec<[u8; 32]> {
  #[inline]
  fn clear_buf(&mut self) {
    self.clear();
  }
  #[inline]
  fn push_byte(&mut self, b: u8) {
    self.push(b);
  }
  #[inline]
  fn extend_slice(&mut self, slice: &[u8]) {
    self.extend_from_slice(slice);
  }
}

#[inline]
fn append_canonical_key<S: KeySink>(value: &OwnedDatum, out: &mut S) {
  let raw = canonical_encode(value, SqlType::Unknown).unwrap_or_default();
  out.extend_slice(&(raw.len() as u32).to_le_bytes());
  out.extend_slice(&raw);
  out.push_byte(u8::from(value.is_null()));
}

fn encode_row_key_into_sink<S: KeySink>(
  row: &[OwnedDatum],
  key_col_li: &[usize],
  out: &mut S,
) -> Result<()> {
  out.clear_buf();
  for col in key_col_li {
    let value = row.get(*col).unwrap_or(&OwnedDatum::Null);
    append_canonical_key(value, out);
  }
  Ok(())
}

/// Encodes selected key columns into `out` (cleared first), reusing caller capacity.
pub(crate) fn encode_row_key_into(
  row: &[OwnedDatum],
  key_col_li: &[usize],
  out: &mut Vec<u8>,
) -> Result<()> {
  encode_row_key_into_sink(row, key_col_li, out)
}

/// Encodes selected key columns into an inline small byte buffer without heap allocation for <= 32B keys.
pub(crate) fn encode_row_key_into_small(
  row: &[OwnedDatum],
  key_col_li: &[usize],
  out: &mut SmallVec<[u8; 32]>,
) -> Result<()> {
  encode_row_key_into_sink(row, key_col_li, out)
}

/// Encodes selected key columns into an exact hash key.
pub fn row_key(row: &[OwnedDatum], key_col_li: &[usize]) -> Result<Vec<u8>> {
  let mut out = Vec::with_capacity(key_col_li.len() * 16);
  encode_row_key_into(row, key_col_li, &mut out)?;
  Ok(out)
}

/// One sort key.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SortKeySpec {
  /// Column slot.
  pub col: usize,
  /// Direction.
  pub dir: SortDir,
  /// Null placement.
  pub null_order: NullOrder,
}

impl SortKeySpec {
  /// Resolves a server-default null placement from the dialect policy.
  #[must_use]
  pub fn resolved<D: SqlDialect>(mut self) -> Self {
    if self.null_order == NullOrder::Default {
      self.null_order = default_null_order::<D>(self.dir);
    }
    self
  }

  /// Builds an ascending `NULLS LAST` key.
  pub const fn asc(col: usize) -> Self {
    Self {
      col,
      dir: SortDir::Asc,
      null_order: NullOrder::Last,
    }
  }

  /// Builds a descending `NULLS LAST` key.
  pub const fn desc(col: usize) -> Self {
    Self {
      col,
      dir: SortDir::Desc,
      null_order: NullOrder::Last,
    }
  }
}

/// Server-default null placement for one direction.
pub const fn default_null_order<D: SqlDialect>(dir: SortDir) -> NullOrder {
  let order = match dir {
    SortDir::Desc => D::DESC_DEFAULT_NULL,
    SortDir::Asc | SortDir::Default => D::ASC_DEFAULT_NULL,
  };
  match order {
    DefaultNullOrder::First => NullOrder::First,
    DefaultNullOrder::Last => NullOrder::Last,
  }
}

/// Compares two rows under `key_li`.
///
/// PostgreSQL places `NULL` last for ascending order and first for descending
/// order unless `NULLS FIRST`/`NULLS LAST` overrides it.
pub fn cmp_row(left: &[OwnedDatum], right: &[OwnedDatum], key_li: &[SortKeySpec]) -> Ordering {
  for key in key_li {
    let left_value = left.get(key.col).unwrap_or(&OwnedDatum::Null);
    let right_value = right.get(key.col).unwrap_or(&OwnedDatum::Null);
    let order = match (left_value.is_null(), right_value.is_null()) {
      (true, true) => Ordering::Equal,
      (true, false) => match key.null_order {
        NullOrder::First => Ordering::Less,
        NullOrder::Last => Ordering::Greater,
        NullOrder::Default => match key.dir {
          SortDir::Desc => Ordering::Less,
          SortDir::Asc | SortDir::Default => Ordering::Greater,
        },
      },
      (false, true) => match key.null_order {
        NullOrder::First => Ordering::Greater,
        NullOrder::Last => Ordering::Less,
        NullOrder::Default => match key.dir {
          SortDir::Desc => Ordering::Greater,
          SortDir::Asc | SortDir::Default => Ordering::Less,
        },
      },
      (false, false) => {
        let order = cmp_datum(left_value, right_value);
        if key.dir == SortDir::Desc {
          order.reverse()
        } else {
          order
        }
      }
    };
    if order != Ordering::Equal {
      return order;
    }
  }
  Ordering::Equal
}

/// One streaming sort cursor over a materialized run.
struct SortCursor {
  row_li: Vec<DataRow>,
  pos: usize,
}

/// One min-heap element: the current row of one sort cursor.
struct HeapItem {
  row: DataRow,
  cursor: usize,
  key_li: Rc<[SortKeySpec]>,
}

impl Ord for HeapItem {
  fn cmp(&self, other: &Self) -> Ordering {
    cmp_row(&other.row, &self.row, &self.key_li).then_with(|| other.cursor.cmp(&self.cursor))
  }
}

impl PartialOrd for HeapItem {
  fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
    Some(self.cmp(other))
  }
}

impl Eq for HeapItem {}

impl PartialEq for HeapItem {
  fn eq(&self, other: &Self) -> bool {
    self.cmp(other) == Ordering::Equal
  }
}

/// One row retained by a bounded top-N heap; the greatest row is evicted.
struct TopItem {
  row: DataRow,
  key_li: Rc<[SortKeySpec]>,
}

impl Ord for TopItem {
  fn cmp(&self, other: &Self) -> Ordering {
    cmp_row(&self.row, &other.row, &self.key_li)
  }
}

impl PartialOrd for TopItem {
  fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
    Some(self.cmp(other))
  }
}

impl Eq for TopItem {}

impl PartialEq for TopItem {
  fn eq(&self, other: &Self) -> bool {
    self.cmp(other) == Ordering::Equal
  }
}

/// External merge sort.
///
/// Sorted runs are written once memory crosses the effective `work_mem`, then
/// merged pairwise (bounded fan-in) until at most two runs remain. The final
/// runs are consumed through a min-heap, so the sorted result is emitted batch
/// by batch instead of being materialized.
pub struct SortedExec {
  out_ty: Vec<SqlType>,
  input: Box<PhysExec>,
  key_li: Vec<SortKeySpec>,
  spill: Option<SpillManager<SpillBackend>>,
  work_mem: usize,
  initialized: bool,
  mem_row_li: Vec<DataRow>,
  mem_cursor: usize,
  cursor_li: Vec<SortCursor>,
  heap: BinaryHeap<HeapItem>,
  /// Optional top-N bound; `None` keeps every row.
  limit: Option<usize>,
}

impl SortedExec {
  /// Creates the operator.
  pub fn new(input: Box<PhysExec>, out_ty: Vec<SqlType>, key_li: Vec<SortKeySpec>) -> Self {
    Self {
      out_ty,
      input,
      key_li,
      spill: None,
      work_mem: 8 * 1024 * 1024,
      initialized: false,
      mem_row_li: Vec::new(),
      mem_cursor: 0,
      cursor_li: Vec::new(),
      heap: BinaryHeap::new(),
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
  pub fn with_spill(mut self, spill: SpillManager<SpillBackend>) -> Self {
    self.spill = Some(spill);
    self
  }

  /// Digest filter of one sorted run.
  ///
  /// The memcomparable digest is only monotone for ascending keys, so a sort
  /// with any descending key drops the filter instead of risking a false
  /// negative.
  fn run_filter(&self) -> RunFilterKind {
    if self.key_li.is_empty()
      || self
        .key_li
        .iter()
        .any(|key| key.dir != SortDir::Asc || key.null_order != NullOrder::First)
    {
      RunFilterKind::None
    } else {
      RunFilterKind::Sorted {
        key_col_li: self.key_li.iter().map(|key| key.col).collect(),
      }
    }
  }

  async fn initialize<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P>,
  ) -> Result<()> {
    if let Some(limit) = self.limit {
      let key_li: Rc<[SortKeySpec]> = Rc::from(self.key_li.as_slice());
      // A query may ask for an enormous LIMIT; preallocating that many heap
      // slots overflows the allocator, while the heap still grows on demand.
      let mut top: BinaryHeap<TopItem> =
        BinaryHeap::with_capacity(limit.min(TOP_PREALLOC_MAX).saturating_add(1));
      while let Some(chunk) = next_boxed(&mut self.input, ctx).await? {
        ctx.checkpoint().await?;
        for row in chunk.into_row_li() {
          if top.len() < limit {
            top.push(TopItem {
              row,
              key_li: Rc::clone(&key_li),
            });
          } else if let Some(greatest) = top.peek()
            && cmp_row(&row, &greatest.row, &key_li) == Ordering::Less
          {
            top.pop();
            top.push(TopItem {
              row,
              key_li: Rc::clone(&key_li),
            });
          }
        }
      }
      let mut row_li: Vec<DataRow> = top.drain().map(|item| item.row).collect();
      sort_row_li(&mut row_li, &self.key_li);
      self.mem_row_li = row_li;
      self.initialized = true;
      return Ok(());
    }
    let work_mem = self.work_mem.min(ctx.work_mem).max(1);
    let run_budget = (work_mem / MERGE_FAN_IN).max(1);
    let mut manager = self
      .spill
      .take()
      .unwrap_or_else(|| SpillManager::new(SpillBackend::Mem(MemSpillDevice::new()), work_mem));
    let mut pending: Vec<DataRow> = Vec::new();
    let mut pending_byte = 0usize;
    while let Some(chunk) = next_boxed(&mut self.input, ctx).await? {
      ctx.checkpoint().await?;
      for row in chunk.into_row_li() {
        pending_byte += estimate_row_byte(&row);
        pending.push(row);
        if pending_byte > run_budget {
          sort_row_li(&mut pending, &self.key_li);
          self
            .flush_run(&mut manager, take(&mut pending), ctx)
            .await?;
          pending_byte = 0;
        }
      }
    }
    sort_row_li(&mut pending, &self.key_li);
    if manager.run_cnt() == 0 {
      self.mem_row_li = pending;
      self.initialized = true;
      return Ok(());
    }
    if !pending.is_empty() {
      self.flush_run(&mut manager, pending, ctx).await?;
    }
    self.reduce_run(&mut manager, ctx).await?;
    self.load_heap(&mut manager, ctx).await?;
    manager.clear();
    self.initialized = true;
    Ok(())
  }

  async fn flush_run<D: SqlDialect, P: SysViewHostSpi>(
    &self,
    manager: &mut SpillManager<SpillBackend>,
    row_li: Vec<DataRow>,
    ctx: &mut ExecContext<D, P>,
  ) -> Result<()> {
    let chunk = DataChunk::from_row_li(self.out_ty.clone(), row_li)?;
    manager.write_run(0, &chunk, self.run_filter(), ctx).await?;
    Ok(())
  }

  /// Merges runs pairwise until at most [`MERGE_FAN_IN`] remain.
  async fn reduce_run<D: SqlDialect, P: SysViewHostSpi>(
    &self,
    manager: &mut SpillManager<SpillBackend>,
    ctx: &mut ExecContext<D, P>,
  ) -> Result<()> {
    while manager.run_cnt() > MERGE_FAN_IN {
      let id_li: Vec<u64> = manager.run_li().iter().map(|run| run.id).collect();
      let mut next_id_li = Vec::new();
      for group in id_li.chunks(MERGE_FAN_IN) {
        if group.len() == 1 {
          if let Some(id) = group.first() {
            next_id_li.push(*id);
          }
          continue;
        }
        let mut source_li = Vec::new();
        for id in group {
          if let Some(chunk) = manager.read_run(*id, &self.out_ty, None, ctx).await? {
            source_li.push(chunk.into_row_li());
          }
        }
        let merged = merge_sorted_row_li(source_li, &self.key_li);
        let new_id = {
          let chunk = DataChunk::from_row_li(self.out_ty.clone(), merged)?;
          manager.write_run(0, &chunk, self.run_filter(), ctx).await?
        };
        for id in group {
          manager.drop_run(*id);
        }
        next_id_li.push(new_id);
      }
      if next_id_li.len() >= id_li.len() {
        return Err(Error::WorkMemExceeded);
      }
    }
    Ok(())
  }

  async fn load_heap<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    manager: &mut SpillManager<SpillBackend>,
    ctx: &mut ExecContext<D, P>,
  ) -> Result<()> {
    let id_li: Vec<u64> = manager.run_li().iter().map(|run| run.id).collect();
    let key_li: Rc<[SortKeySpec]> = Rc::from(self.key_li.as_slice());
    for id in id_li {
      let Some(chunk) = manager.read_run(id, &self.out_ty, None, ctx).await? else {
        continue;
      };
      let row_li = chunk.into_row_li();
      let cursor = self.cursor_li.len();
      if let Some(first) = row_li.first().cloned() {
        self.heap.push(HeapItem {
          row: first,
          cursor,
          key_li: Rc::clone(&key_li),
        });
      }
      self.cursor_li.push(SortCursor { row_li, pos: 0 });
    }
    Ok(())
  }

  pub(crate) async fn next_chunk<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P>,
  ) -> Result<Option<DataChunk>> {
    if !self.initialized {
      self.initialize(ctx).await?;
    }
    ctx.checkpoint().await?;
    if !self.mem_row_li.is_empty() {
      if self.mem_cursor >= self.mem_row_li.len() {
        return Ok(None);
      }
      let end = (self.mem_cursor + DEFAULT_CHUNK_ROW_CNT).min(self.mem_row_li.len());
      let mut row_li = Vec::with_capacity(end - self.mem_cursor);
      for row in &mut self.mem_row_li[self.mem_cursor..end] {
        row_li.push(take(row));
      }
      self.mem_cursor = end;
      return Ok(Some(DataChunk::from_row_li(self.out_ty.clone(), row_li)?));
    }
    let mut row_li = Vec::with_capacity(DEFAULT_CHUNK_ROW_CNT);
    while row_li.len() < DEFAULT_CHUNK_ROW_CNT {
      let Some(item) = self.heap.pop() else {
        break;
      };
      row_li.push(item.row);
      if let Some(cursor) = self.cursor_li.get_mut(item.cursor) {
        cursor.pos = cursor.pos.saturating_add(1);
        if let Some(row) = cursor.row_li.get_mut(cursor.pos).map(take) {
          self.heap.push(HeapItem {
            row,
            cursor: item.cursor,
            key_li: item.key_li,
          });
        }
      }
    }
    if row_li.is_empty() {
      return Ok(None);
    }
    Ok(Some(DataChunk::from_row_li(self.out_ty.clone(), row_li)?))
  }
}

impl ExecutorMeta for SortedExec {
  fn name(&self) -> &'static str {
    "Sort"
  }
  fn out_ty(&self) -> &[SqlType] {
    &self.out_ty
  }
}

fn estimate_row_byte(row: &[OwnedDatum]) -> usize {
  let base = row.len().saturating_mul(size_of::<OwnedDatum>()) + 24;
  let heap: usize = row
    .iter()
    .map(|value| match value {
      OwnedDatum::Text(v) => v.len(),
      OwnedDatum::Bytea(v) => v.len(),
      OwnedDatum::Jsonb(v) => v.len(),
      OwnedDatum::Array(v) => v.as_bytes().len(),
      OwnedDatum::Vector(v) => v.len().saturating_mul(4),
      OwnedDatum::Numeric(SqlDecimal::Big(_)) => 64,
      _ => 0,
    })
    .sum();
  base.saturating_add(heap)
}

fn sort_row_li(row_li: &mut [DataRow], key_li: &[SortKeySpec]) {
  row_li.sort_by(|left, right| cmp_row(left, right, key_li));
}

/// K-way merge of already sorted sequences.
fn merge_sorted_row_li(mut source_li: Vec<Vec<DataRow>>, key_li: &[SortKeySpec]) -> Vec<DataRow> {
  let mut cursor_li = vec![0usize; source_li.len()];
  let mut out = Vec::new();
  loop {
    let mut best: Option<usize> = None;
    for (index, source) in source_li.iter().enumerate() {
      let cursor = cursor_li.get(index).copied().unwrap_or(0);
      let Some(row) = source.get(cursor) else {
        continue;
      };
      match best {
        Some(current) => {
          let current_row = source_li
            .get(current)
            .and_then(|source| source.get(cursor_li.get(current).copied().unwrap_or(0)));
          if let Some(current_row) = current_row
            && cmp_row(row, current_row, key_li) == Ordering::Less
          {
            best = Some(index);
          }
        }
        None => best = Some(index),
      }
    }
    let Some(best) = best else {
      break;
    };
    let cursor = cursor_li.get_mut(best).map_or(0, |cursor| {
      let current = *cursor;
      *cursor += 1;
      current
    });
    if let Some(row) = source_li
      .get_mut(best)
      .and_then(|source| source.get_mut(cursor))
    {
      out.push(take(row));
    }
  }
  out
}

/// Join kind of the executor.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum JoinKind {
  /// Inner join.
  Inner,
  /// Left outer join.
  Left,
  /// Right outer join.
  Right,
  /// Full outer join.
  Full,
  /// Semi join.
  Semi,
  /// Anti join (`NOT EXISTS` semantics: unmatched left rows pass even if build has `NULL`).
  Anti,
  /// Anti join with `NOT IN` three-valued semantics.
  AntiNullAware,
  /// Cross product.
  Cross,
}

/// Empty sentinel inside intrusive hash-join chains.
const EMPTY_CHAIN: u32 = u32::MAX;

/// Hash join with build/probe swap, runtime filter and exact bucket probing.
///
/// Build rows stay resident while they fit in `work_mem`. Beyond that the
/// operator switches to Grace hash partitioning: both sides are partitioned
/// on the canonical join hash, each partition is probed independently, and a
/// partition whose build side still exceeds `work_mem` falls back to a block
/// nested loop instead of recursively spilling without bound.
pub struct HashJoinExec {
  out_ty: Vec<SqlType>,
  build: Box<PhysExec>,
  probe: Box<PhysExec>,
  build_key_li: Vec<ScalarExpr>,
  probe_key_li: Vec<ScalarExpr>,
  kind: JoinKind,
  build_width: usize,
  probe_width: usize,
  key_ty_li: Vec<SqlType>,
  residual: Option<Predicate>,
  collation_is_binary: bool,
  work_mem: usize,
  build_row_li: Vec<DataRow>,
  bucket_head: HashMap<u64, (u32, u32)>,
  bucket_next: Vec<u32>,
  filter: Option<RuntimeFilter>,
  matched: Vec<bool>,
  initialized: bool,
  emitted_unmatched: bool,
  build_has_null: bool,
  grace_output: Vec<DataRow>,
  grace_cursor: usize,
  grace: bool,
  grace_build: Option<SpillManager<SpillBackend>>,
  grace_probe_spill: Option<SpillManager<SpillBackend>>,
  grace_part: u16,
  spill: Option<SpillManager<SpillBackend>>,
  probe_spill: Option<SpillManager<SpillBackend>>,
}
