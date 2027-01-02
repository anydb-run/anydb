// K-way run merge, entry sorting, gathering, and bounded top-N heap helpers.
use loser_tree::LoserTree;

struct MergeRow {
  row: DataRow,
  key_li: Rc<[SortKeySpec]>,
}

fn cmp_merge_row(left: &MergeRow, right: &MergeRow) -> Ordering {
  cmp_row(&left.row, &right.row, &left.key_li)
}

type MergeCmp = fn(&MergeRow, &MergeRow) -> Ordering;

struct RunMerge {
  reader_li: Vec<SpillRunReader<HioSpillDevice>>,
  key_li: Rc<[SortKeySpec]>,
  tree: LoserTree<MergeRow, MergeCmp>,
}

impl RunMerge {
  async fn open<D: SqlDialect, P: SysViewHostSpi, B: KvStore>(
    manager: &SpillManager<HioSpillDevice>,
    id_li: &[u64],
    out_ty: &[SqlType],
    key_li: Rc<[SortKeySpec]>,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<Self> {
    let mut reader_li = Vec::with_capacity(id_li.len());
    let mut head_li = Vec::with_capacity(id_li.len());
    for &id in id_li {
      if let Some(mut reader) = SpillRunReader::open(manager, id, out_ty, None, ctx).await? {
        head_li.push(reader.next_row(ctx).await?.map(|row| MergeRow {
          row,
          key_li: Rc::clone(&key_li),
        }));
        reader_li.push(reader);
      }
    }
    Ok(Self {
      reader_li,
      key_li,
      tree: LoserTree::new(head_li, cmp_merge_row),
    })
  }

  async fn next<D: SqlDialect, P: SysViewHostSpi, B: KvStore>(
    &mut self,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<Option<DataRow>> {
    let Some((idx, _)) = self.tree.peek_winner() else {
      return Ok(None);
    };
    let next = self.reader_li[idx]
      .next_row(ctx)
      .await?
      .map(|row| MergeRow {
        row,
        key_li: Rc::clone(&self.key_li),
      });
    Ok(self.tree.replace_winner(next).map(|(_, item)| item.row))
  }
}

fn sort_entry_li<D: SqlDialect, P: SysViewHostSpi, B: KvStore>(
  entry_li: &mut [SortEntry],
  key_li: &[SortKeySpec],
  ctx: &ExecContext<D, P, B>,
  memory: Option<(usize, usize)>,
  allow_in_place: bool,
) -> Result<()> {
  let outcome = try_sort_by(
    entry_li,
    |left, right| cmp_sort_key(&left.key, &right.key, key_li, left.prefix, right.prefix),
    || ctx.checkpoint_sync(),
    memory,
  );
  match outcome {
    Err(Error::WorkMemExceeded) if allow_in_place => try_sort_by_in_place(
      entry_li,
      |left, right| cmp_sort_key(&left.key, &right.key, key_li, left.prefix, right.prefix),
      || ctx.checkpoint_sync(),
    ),
    other => other,
  }
}

/// Gathers the retained rows at `entry_li` into output lanes.
fn gather_chunk<D: SqlDialect, P: SysViewHostSpi, B: KvStore>(
  out_ty: &[SqlType],
  chunk_li: &[DataChunk],
  entry_li: &[SortEntry],
  ctx: &ExecContext<D, P, B>,
) -> Result<DataChunk> {
  let mut out = DataChunk::with_lane_capacity(out_ty.to_vec(), entry_li.len());
  for (index, entry) in entry_li.iter().enumerate() {
    ctx.tick(index)?;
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
#[inline]
fn top_item_gt(left: &TopItem, right: &TopItem, key_li: &[SortKeySpec]) -> bool {
  cmp_sort_key(&left.key, &right.key, key_li, left.prefix, right.prefix) == Ordering::Greater
}

fn top_heap_sift_up(heap: &mut [TopItem], mut idx: usize, key_li: &[SortKeySpec]) {
  while idx > 0 {
    let parent = (idx - 1) / 2;
    if top_item_gt(&heap[idx], &heap[parent], key_li) {
      heap.swap(idx, parent);
      idx = parent;
    } else {
      break;
    }
  }
}

fn top_heap_sift_down(heap: &mut [TopItem], mut idx: usize, key_li: &[SortKeySpec]) {
  let len = heap.len();
  loop {
    let left = idx * 2 + 1;
    if left >= len {
      break;
    }
    let right = left + 1;
    let best = if right < len && top_item_gt(&heap[right], &heap[left], key_li) {
      right
    } else {
      left
    };
    if top_item_gt(&heap[best], &heap[idx], key_li) {
      heap.swap(idx, best);
      idx = best;
    } else {
      break;
    }
  }
}

fn top_heap_push(heap: &mut Vec<TopItem>, item: TopItem, key_li: &[SortKeySpec]) {
  heap.push(item);
  let last = heap.len().saturating_sub(1);
  top_heap_sift_up(heap, last, key_li);
}

fn top_heap_replace_root(heap: &mut [TopItem], item: TopItem, key_li: &[SortKeySpec]) {
  if let Some(root) = heap.first_mut() {
    *root = item;
    top_heap_sift_down(heap, 0, key_li);
  }
}

fn sync_sort_reservation(guard: &mut MemReservation, target: usize) -> Result<()> {
  let current = guard.bytes();
  if target > current {
    guard
      .grow(target - current)
      .map_err(|_| Error::WorkMemExceeded)?;
  } else if target < current {
    guard.shrink(current - target);
  }
  Ok(())
}

fn compact_top_heap<D: SqlDialect, P: SysViewHostSpi, B: KvStore>(
  top: &mut [TopItem],
  chunk_li: &mut Vec<DataChunk>,
  out_ty: &[SqlType],
  ctx: &ExecContext<D, P, B>,
) -> Result<()> {
  let mut live_li: Vec<(u32, u32, usize)> = Vec::with_capacity(top.len());
  for (top_idx, item) in top.iter().enumerate() {
    ctx.tick(top_idx)?;
    live_li.push((item.handle.chunk, item.handle.row, top_idx));
  }
  try_sort_by_fallback(
    &mut live_li,
    |left, right| (left.0, left.1).cmp(&(right.0, right.1)),
    || ctx.checkpoint_sync(),
    Some((0, ctx.work_mem)),
  )?;
  let mut compact_li: Vec<DataChunk> =
    Vec::with_capacity(live_li.len().div_ceil(DEFAULT_CHUNK_ROW_CNT));
  for batch_slice in live_li.chunks(DEFAULT_CHUNK_ROW_CNT) {
    let mut batch = DataChunk::with_lane_capacity(out_ty.to_vec(), batch_slice.len());
    let new_chunk_idx = u32::try_from(compact_li.len()).map_err(|_| Error::WorkMemExceeded)?;
    for (new_row_idx, &(old_chunk, old_row, top_idx)) in batch_slice.iter().enumerate() {
      ctx.tick(new_row_idx)?;
      let src = chunk_li.get(old_chunk as usize).ok_or(Error::RowWidth)?;
      for col in 0..out_ty.len() {
        let value = src.datum(old_row as usize, col).ok_or(Error::RowWidth)?;
        batch.push_cell(col, value)?;
      }
      let new_row = u32::try_from(new_row_idx).map_err(|_| Error::WorkMemExceeded)?;
      if let Some(slot) = top.get_mut(top_idx) {
        slot.handle = RowHandle {
          chunk: new_chunk_idx,
          row: new_row,
        };
      }
    }
    batch.finish_row_cnt(batch_slice.len());
    compact_li.push(batch);
  }
  *chunk_li = compact_li;
  Ok(())
}
