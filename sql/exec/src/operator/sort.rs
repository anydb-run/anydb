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

/// One min-heap element: the current row of one spilled run reader.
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

/// One selected row of a retained column batch.
#[derive(Debug, Clone, Copy)]
struct RowHandle {
  chunk: u32,
  row: u32,
}

/// One row retained in memory together with its extracted sort key.
struct SortEntry {
  handle: RowHandle,
  key: DataRow,
}

/// One row retained by a bounded top-N heap; the greatest row is evicted.
struct TopItem {
  handle: RowHandle,
  key: DataRow,
  key_li: Rc<[SortKeySpec]>,
  byte: usize,
}

impl Ord for TopItem {
  fn cmp(&self, other: &Self) -> Ordering {
    cmp_row(&self.key, &other.key, &self.key_li)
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
/// consumed directly through one streaming reader per run. The final K-way
/// merge is a bounded min-heap, so neither the merge input nor the output is
/// materialized.
pub struct SortedExec<B: KvClient = TiKvClient> {
  out_ty: Vec<SqlType>,
  input: Box<PhysExec<B>>,
  key_li: Vec<SortKeySpec>,
  spill: Option<SpillManager<SpillBackend>>,
  work_mem: usize,
  initialized: bool,
  mem_chunk_li: Vec<DataChunk>,
  mem_entry_li: Vec<SortEntry>,
  mem_cursor: usize,
  reader_li: Vec<SpillRunReader<SpillBackend>>,
  heap: BinaryHeap<HeapItem>,
  /// Optional top-N bound; `None` keeps every row.
  limit: Option<usize>,
}

impl<B: KvClient> SortedExec<B> {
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
      reader_li: Vec::new(),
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
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<()> {
    let work_mem = self.work_mem.min(ctx.work_mem).max(1);
    if let Some(limit) = self.limit {
      let key_li: Rc<[SortKeySpec]> = Rc::from(self.key_li.as_slice());
      // A query may ask for an enormous LIMIT; preallocating that many heap
      // slots overflows the allocator, while the heap still grows on demand.
      let mut top: BinaryHeap<TopItem> =
        BinaryHeap::with_capacity(limit.min(TOP_PREALLOC_MAX).saturating_add(1));
      let mut top_byte = 0usize;
      let mut resident_byte = 0usize;
      while let Some(chunk) = next_boxed(&mut self.input, ctx).await? {
        ctx.checkpoint().await?;
        let chunk_idx =
          u32::try_from(self.mem_chunk_li.len()).map_err(|_| Error::WorkMemExceeded)?;
        let incoming_byte = chunk.byte_len();
        let mut retained = false;
        for row in 0..chunk.row_len() {
          let key = key_row_of(&chunk, row, &self.key_li)?;
          let byte = estimate_row_byte(&key).saturating_add(size_of::<RowHandle>());
          let handle = RowHandle {
            chunk: chunk_idx,
            row: u32::try_from(row).map_err(|_| Error::WorkMemExceeded)?,
          };
          if top.len() < limit {
            top.push(TopItem {
              handle,
              key,
              key_li: Rc::clone(&key_li),
              byte,
            });
            top_byte = top_byte.saturating_add(byte);
            retained = true;
          } else if let Some(greatest) = top.peek()
            && cmp_row(&key, &greatest.key, &key_li) == Ordering::Less
          {
            if let Some(evicted) = top.pop() {
              top_byte = top_byte.saturating_sub(evicted.byte);
            }
            top.push(TopItem {
              handle,
              key,
              key_li: Rc::clone(&key_li),
              byte,
            });
            top_byte = top_byte.saturating_add(byte);
            retained = true;
          }
          ensure_work_mem(top_byte, work_mem)?;
        }
        // A batch whose rows all lost to the heap is dropped right away, so
        // only batches still referenced by a live handle stay resident.
        if retained {
          self.mem_chunk_li.push(chunk);
          resident_byte = resident_byte.saturating_add(incoming_byte);
        }
        // Every resident batch counts against `work_mem`. Crossing the budget
        // compacts the retained rows first and only then rejects the query.
        if top_byte.saturating_add(resident_byte) > work_mem {
          compact_top_heap(&mut top, &mut self.mem_chunk_li)?;
          resident_byte = chunk_li_byte(&self.mem_chunk_li);
        }
        ensure_work_mem(top_byte.saturating_add(resident_byte), work_mem)?;
      }
      let mut entry_li: Vec<SortEntry> = top
        .drain()
        .map(|item| SortEntry {
          handle: item.handle,
          key: item.key,
        })
        .collect();
      sort_entry_li(&mut entry_li, &self.key_li);
      self.mem_entry_li = entry_li;
      self.initialized = true;
      return Ok(());
    }
    let run_budget = work_mem;
    // The spill device is opened lazily: a data set that fits in `work_mem`
    // must sort entirely in memory even when no spill directory is configured.
    let mut manager = self.spill.take();
    let mut chunk_li: Vec<DataChunk> = Vec::new();
    let mut entry_li: Vec<SortEntry> = Vec::new();
    let mut pending_byte = 0usize;
    while let Some(chunk) = next_boxed(&mut self.input, ctx).await? {
      ctx.checkpoint().await?;
      let chunk_idx = u32::try_from(chunk_li.len()).map_err(|_| Error::WorkMemExceeded)?;
      for row in 0..chunk.row_len() {
        let key = key_row_of(&chunk, row, &self.key_li)?;
        pending_byte = pending_byte.saturating_add(
          estimate_row_byte(&key).saturating_add(size_of::<SortEntry>()),
        );
        entry_li.push(SortEntry {
          handle: RowHandle {
            chunk: chunk_idx,
            row: u32::try_from(row).map_err(|_| Error::WorkMemExceeded)?,
          },
          key,
        });
      }
      // The retained batch owns the row payloads, so its full lane bytes must
      // count against the run budget instead of only the extracted sort keys.
      pending_byte = pending_byte.saturating_add(chunk.byte_len());
      chunk_li.push(chunk);
      if pending_byte > run_budget {
        if manager.is_none() {
          manager = Some(context_spill(ctx)?);
        }
        let manager = manager.as_mut().ok_or(Error::WorkMemExceeded)?;
        sort_entry_li(&mut entry_li, &self.key_li);
        let out_chunk = gather_chunk(&self.out_ty, &chunk_li, &entry_li)?;
        manager
          .write_run(0, &out_chunk, self.run_filter(), ctx)
          .await?;
        chunk_li.clear();
        entry_li.clear();
        pending_byte = 0;
      }
    }
    sort_entry_li(&mut entry_li, &self.key_li);
    let Some(mut manager) = manager else {
      self.mem_chunk_li = chunk_li;
      self.mem_entry_li = entry_li;
      self.initialized = true;
      return Ok(());
    };
    if manager.run_cnt() == 0 {
      self.mem_chunk_li = chunk_li;
      self.mem_entry_li = entry_li;
      self.initialized = true;
      return Ok(());
    }
    if !entry_li.is_empty() {
      let out_chunk = gather_chunk(&self.out_ty, &chunk_li, &entry_li)?;
      manager
        .write_run(0, &out_chunk, self.run_filter(), ctx)
        .await?;
    }
    self.start_merge(manager, ctx).await?;
    self.initialized = true;
    Ok(())
  }

  /// Opens one streaming reader per run and seeds the K-way merge heap.
  async fn start_merge<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    manager: SpillManager<SpillBackend>,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<()> {
    let id_li: Vec<u64> = manager.run_li().iter().map(|run| run.id).collect();
    let key_li: Rc<[SortKeySpec]> = Rc::from(self.key_li.as_slice());
    for id in id_li {
      let Some(mut reader) =
        SpillRunReader::open(&manager, id, &self.out_ty, None, ctx).await?
      else {
        continue;
      };
      let cursor = self.reader_li.len();
      if let Some(row) = reader.next_row(ctx).await? {
        self.heap.push(HeapItem {
          row,
          cursor,
          key_li: Rc::clone(&key_li),
        });
      }
      self.reader_li.push(reader);
    }
    self.spill = Some(manager);
    Ok(())
  }

  /// Restarts the input scan and clears the sorted runs.
  pub fn reset(&mut self) -> Result<()> {
    self.input.reset()?;
    self.initialized = false;
    self.mem_chunk_li.clear();
    self.mem_entry_li.clear();
    self.mem_cursor = 0;
    self.reader_li.clear();
    self.heap.clear();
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
      )?;
      self.mem_cursor = end;
      if self.mem_cursor >= self.mem_entry_li.len() {
        // The memory-sorted rows are fully consumed; release the retained
        // batches and handles instead of holding them until the next reset.
        self.mem_chunk_li.clear();
        self.mem_entry_li.clear();
        self.mem_cursor = 0;
      }
      return Ok(Some(chunk));
    }
    let mut row_li = Vec::with_capacity(DEFAULT_CHUNK_ROW_CNT);
    while row_li.len() < DEFAULT_CHUNK_ROW_CNT {
      let Some(item) = self.heap.pop() else {
        break;
      };
      let cursor = item.cursor;
      row_li.push(item.row);
      if let Some(reader) = self.reader_li.get_mut(cursor)
        && let Some(row) = reader.next_row(ctx).await?
      {
        self.heap.push(HeapItem {
          row,
          cursor,
          key_li: item.key_li,
        });
      }
    }
    if row_li.is_empty() {
      return Ok(None);
    }
    Ok(Some(DataChunk::from_owned_row_li(
      self.out_ty.clone(),
      row_li,
    )?))
  }
}

impl<B: KvClient> ExecutorMeta for SortedExec<B> {
  fn name(&self) -> &'static str {
    "Sort"
  }
  fn out_ty(&self) -> &[SqlType] {
    &self.out_ty
  }
}

/// Heap bytes retained by one datum beyond its inline slot.
fn datum_heap_byte(value: &OwnedDatum) -> usize {
  match value {
    OwnedDatum::Text(v) => v.len(),
    OwnedDatum::Bytea(v) => v.len(),
    OwnedDatum::Jsonb(v) => v.as_bytes().len(),
    OwnedDatum::Array(v) => v.as_bytes().len(),
    OwnedDatum::Vector(v) => v.len().saturating_mul(4),
    OwnedDatum::Numeric(SqlDecimal::Big(_)) => 64,
    _ => 0,
  }
}

fn estimate_row_byte(row: &[OwnedDatum]) -> usize {
  let base = row.len().saturating_mul(size_of::<OwnedDatum>()) + 24;
  let heap: usize = row.iter().map(datum_heap_byte).sum();
  base.saturating_add(heap)
}

fn sort_entry_li(entry_li: &mut [SortEntry], key_li: &[SortKeySpec]) {
  entry_li.sort_by(|left, right| cmp_row(&left.key, &right.key, key_li));
}

/// Extracts the sort key of one selected row into a key-aligned value list.
///
/// The returned row places every key at its column slot, so the existing
/// [`cmp_row`] comparator applies without cloning the remaining columns.
fn key_row_of(
  chunk: &DataChunk,
  row: usize,
  key_li: &[SortKeySpec],
) -> Result<DataRow> {
  let width = key_li
    .iter()
    .map(|key| key.col)
    .max()
    .map_or(0, |col| col.saturating_add(1));
  let mut out = vec![OwnedDatum::Null; width];
  for key in key_li {
    if let Some(value) = chunk.owned(row, key.col)
      && let Some(slot) = out.get_mut(key.col)
    {
      *slot = value;
    }
  }
  Ok(out)
}

/// Gathers the retained rows at `entry_li` into output lanes.
fn gather_chunk(
  out_ty: &[SqlType],
  chunk_li: &[DataChunk],
  entry_li: &[SortEntry],
) -> Result<DataChunk> {
  let mut out = DataChunk::with_lane_capacity(out_ty.to_vec(), entry_li.len());
  for entry in entry_li {
    let chunk = chunk_li
      .get(entry.handle.chunk as usize)
      .ok_or(Error::RowWidth)?;
    let row = entry.handle.row as usize;
    for col in 0..out_ty.len() {
      let value = chunk.datum(row, col).ok_or(Error::RowWidth)?;
      out.push_cell(col, value)?;
    }
  }
  out.finish_row_cnt(entry_li.len());
  Ok(out)
}

/// Total bytes retained by one batch list.
fn chunk_li_byte(chunk_li: &[DataChunk]) -> usize {
  chunk_li
    .iter()
    .map(DataChunk::byte_len)
    .fold(0usize, usize::saturating_add)
}

/// Drops the rows no live top-N handle references and remaps every handle.
///
/// The heap is drained once, the surviving rows of each retained batch are
/// gathered into a dense batch, and the handles are rewritten before the heap
/// is rebuilt, so a batch that outlived most of its rows no longer pins the
/// dead payloads against `work_mem`.
fn compact_top_heap(
  top: &mut BinaryHeap<TopItem>,
  chunk_li: &mut Vec<DataChunk>,
) -> Result<()> {
  let mut item_li: Vec<TopItem> = top.drain().collect();
  let mut row_li_of_chunk: Vec<Vec<usize>> = vec![Vec::new(); chunk_li.len()];
  for item in &item_li {
    if let Some(row_li) = row_li_of_chunk.get_mut(item.handle.chunk as usize) {
      row_li.push(item.handle.row as usize);
    }
  }
  let mut remap: Vec<Option<u32>> = vec![None; chunk_li.len()];
  let mut compact_li: Vec<DataChunk> = Vec::with_capacity(chunk_li.len());
  for (old, row_li) in row_li_of_chunk.iter_mut().enumerate() {
    if row_li.is_empty() {
      continue;
    }
    row_li.sort_unstable();
    row_li.dedup();
    let chunk = chunk_li.get(old).ok_or(Error::RowWidth)?;
    compact_li.push(chunk.select(row_li)?);
    let index =
      u32::try_from(compact_li.len().saturating_sub(1)).map_err(|_| Error::WorkMemExceeded)?;
    if let Some(slot) = remap.get_mut(old) {
      *slot = Some(index);
    }
  }
  for item in &mut item_li {
    let old = item.handle.chunk as usize;
    let chunk = remap.get(old).copied().flatten().ok_or(Error::RowWidth)?;
    let row_li = row_li_of_chunk.get(old).ok_or(Error::RowWidth)?;
    let row = row_li
      .binary_search(&(item.handle.row as usize))
      .map_err(|_| Error::RowWidth)?;
    item.handle = RowHandle {
      chunk,
      row: u32::try_from(row).map_err(|_| Error::WorkMemExceeded)?,
    };
  }
  *chunk_li = compact_li;
  for item in item_li {
    top.push(item);
  }
  Ok(())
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
pub struct HashJoinExec<B: KvClient = TiKvClient> {
  out_ty: Vec<SqlType>,
  build: Box<PhysExec<B>>,
  probe: Box<PhysExec<B>>,
  build_key_li: Vec<ScalarExpr>,
  probe_key_li: Vec<ScalarExpr>,
  kind: JoinKind,
  build_width: usize,
  probe_width: usize,
  key_ty_li: Vec<SqlType>,
  residual: Option<Box<Predicate>>,
  collation_is_binary: bool,
  work_mem: usize,
  build_chunk_li: Vec<DataChunk>,
  build_handle_li: Vec<RowHandle>,
  bucket_head: HashMap<u64, (u32, u32)>,
  bucket_next: Vec<u32>,
  filter: Option<Box<RuntimeFilter>>,
  matched: Vec<bool>,
  initialized: bool,
  emitted_unmatched: bool,
  build_has_null: bool,
  /// Build rows whose key contains SQL `NULL`.
  null_build_idx_li: Vec<u32>,
  /// Boxed Grace spilling state keeps the enum variant small.
  grace_state: Box<GraceState>,
  spill: Option<SpillManager<SpillBackend>>,
  probe_spill: Option<SpillManager<SpillBackend>>,
}


/// Bounded state of a Grace hash join partition.
///
/// Kept behind one box so the `PhysExec` enum and its pull future stay small
/// even though a spilled join tracks many cursors and block buffers.
#[derive(Default)]
struct GraceState {
  /// Resident build rows of the active Grace partition.
  grace_build_row_li: Vec<DataRow>,
  grace_bucket_head: HashMap<u64, (u32, u32)>,
  grace_bucket_next: Vec<u32>,
  grace_matched: Vec<bool>,
  grace_fits: bool,
  grace_probe_reader_li: Vec<SpillRunReader<SpillBackend>>,
  grace_probe_cursor: usize,
  grace_emit_build_idx: usize,
  grace_part_active: bool,
  grace_active_part: u16,
  /// Bounded probe block of a partition whose build side exceeds `work_mem`.
  grace_probe_block_li: Vec<DataRow>,
  grace_probe_hit: Vec<bool>,
  grace_probe_row_cursor: usize,
  grace_probe_done: bool,
  /// Bounded build block rescanned for every probe block.
  grace_build_block_li: Vec<DataRow>,
  grace_build_block_start: usize,
  grace_build_row_cursor: usize,
  grace_build_reader_li: Vec<SpillRunReader<SpillBackend>>,
  grace_build_reader_cursor: usize,
  grace_build_row_cnt: usize,
  grace_build_hit: Vec<u64>,
  grace_emit_started: bool,
  grace_out_li: Vec<DataRow>,
  grace_out_cursor: usize,
  grace: bool,
  grace_build: Option<SpillManager<SpillBackend>>,
  grace_probe_spill: Option<SpillManager<SpillBackend>>,
  grace_part: u16,
}

/// One bounded step of a Grace partition whose build side does not fit.
enum GraceBlockStep {
  /// A batch ready to emit.
  Chunk(DataChunk),
  /// More work remains in the active partition.
  Continue,
  /// The active partition is exhausted.
  PartDone,
}
