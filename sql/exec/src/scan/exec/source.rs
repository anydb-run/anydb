// Static scan source dispatch.

#[cfg(debug_assertions)]
use core::future::Future;

use crate::parallel::{ScanRange, shard_scan_ranges};

impl<B: KvClient> TiKvDagExec<B> {
  /// Splits sorted disjoint key ranges into balanced contiguous worker shards.
  pub fn shard_range_li(range_li: &[ScanRange], shard_cnt: usize) -> Vec<Vec<ScanRange>> {
    shard_scan_ranges(range_li, shard_cnt)
  }

  /// Splits this scan's configured key ranges into balanced worker shards.
  pub fn range_shard_li(&self, shard_cnt: usize) -> Vec<Vec<ScanRange>> {
    shard_scan_ranges(&self.range_li, shard_cnt)
  }
}

/// One static scan source.
pub enum ScanExec<B: KvClient = TiKvClient> {
  /// TiKV coprocessor DAG pull.
  Dag(TiKvDagExec<B>),
  /// Transactional table scan backed by `TableStore` (observes local overlay).
  Table(TableScanExec<B>),
  /// Direct point or batch point lookup.
  Point(PointGetExec<B>),
  /// Two-stage index lookup.
  IndexLookUp(IndexLookUpExec<B>),
  /// Disjunctive multi-index union scan followed by handle dedup and lookup.
  IndexMerge(IndexMergeExec<B>),
  /// `TABLESAMPLE` over one table or selected regions.
  Sample(TableSampleExec<B>),
  /// Virtual `pg_catalog` / billing relation.
  Virtual(SysScanExec),
  /// Bounded chunk source rendered by a protocol dictionary.
  Chunk(ChunkRowsExec),
  /// In-place compiled sub-plan backing a stored view.
  Nested(NestedExec<B>),
}

impl<B: KvClient> ScanExec<B> {
  /// Pulls one batch.
  pub async fn next_chunk<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<Option<DataChunk>> {
    #[cfg(debug_assertions)]
    {
      match self {
        Self::Dag(exec) => box_dag(exec, ctx).await,
        Self::Table(exec) => box_table(exec, ctx).await,
        Self::Point(exec) => box_point(exec, ctx).await,
        Self::IndexLookUp(exec) => box_index_lookup(exec, ctx).await,
        Self::IndexMerge(exec) => box_index_merge(exec, ctx).await,
        Self::Sample(exec) => box_sample(exec, ctx).await,
        Self::Virtual(exec) => box_virtual(exec, ctx).await,
        Self::Chunk(exec) => box_chunk(exec, ctx).await,
        Self::Nested(exec) => box_nested(exec, ctx).await,
      }
    }
    #[cfg(not(debug_assertions))]
    match self {
      Self::Dag(exec) => exec.next_chunk(ctx).await,
      Self::Table(exec) => exec.next_chunk(ctx).await,
      Self::Point(exec) => exec.next_chunk(ctx).await,
      Self::IndexLookUp(exec) => exec.next_chunk(ctx).await,
      Self::IndexMerge(exec) => exec.next_chunk(ctx).await,
      Self::Sample(exec) => exec.next_chunk(ctx).await,
      Self::Virtual(exec) => exec.next_chunk(ctx).await,
      Self::Chunk(exec) => exec.next_chunk(ctx).await,
      // A stored view embeds another `PhysExec`, so the pull future can refer
      // back to itself. Boxing this one recursion edge keeps the release
      // coroutine layout finite; nested views are cold and pay one allocation
      // per chunk instead of the whole plan.
      Self::Nested(exec) => Box::pin(exec.next_chunk(ctx)).await,
    }
  }

  /// Restarts the scan from its first range.
  pub fn reset(&mut self) -> Result<()> {
    match self {
      Self::Dag(exec) => exec.reset(),
      Self::Table(exec) => exec.reset(),
      Self::Point(exec) => exec.reset(),
      Self::IndexLookUp(exec) => exec.reset(),
      Self::IndexMerge(exec) => exec.reset(),
      Self::Sample(exec) => exec.reset(),
      Self::Virtual(exec) => exec.reset(),
      Self::Chunk(exec) => exec.reset(),
      Self::Nested(exec) => exec.reset()?,
    }
    Ok(())
  }
}

/// Boxes one scan pull so the enum dispatch keeps a small debug stack frame.
///
/// The debug-profile future of a table or DAG scan spans several hundred
/// kilobytes; constructing it directly inside `ScanExec::next_chunk` reserves
/// that much stack per poll. The helper builds and boxes the future on its own
/// transient frame, so the dispatch state machine only stores a pointer.
#[inline(never)]
#[cfg(debug_assertions)]
fn box_dag<'a, D: SqlDialect, P: SysViewHostSpi, B: KvClient>(
  exec: &'a mut TiKvDagExec<B>,
  ctx: &'a mut ExecContext<D, P, B>,
) -> impl Future<Output = Result<Option<DataChunk>>> + 'a {
  cold_stack(exec.next_chunk(ctx))
}

#[inline(never)]
#[cfg(debug_assertions)]
fn box_table<'a, D: SqlDialect, P: SysViewHostSpi, B: KvClient>(
  exec: &'a mut TableScanExec<B>,
  ctx: &'a mut ExecContext<D, P, B>,
) -> impl Future<Output = Result<Option<DataChunk>>> + 'a {
  cold_stack(exec.next_chunk(ctx))
}

#[inline(never)]
#[cfg(debug_assertions)]
fn box_point<'a, D: SqlDialect, P: SysViewHostSpi, B: KvClient>(
  exec: &'a mut PointGetExec<B>,
  ctx: &'a mut ExecContext<D, P, B>,
) -> impl Future<Output = Result<Option<DataChunk>>> + 'a {
  cold_stack(exec.next_chunk(ctx))
}

#[inline(never)]
#[cfg(debug_assertions)]
fn box_index_lookup<'a, D: SqlDialect, P: SysViewHostSpi, B: KvClient>(
  exec: &'a mut IndexLookUpExec<B>,
  ctx: &'a mut ExecContext<D, P, B>,
) -> impl Future<Output = Result<Option<DataChunk>>> + 'a {
  cold_stack(exec.next_chunk(ctx))
}

#[inline(never)]
#[cfg(debug_assertions)]
fn box_index_merge<'a, D: SqlDialect, P: SysViewHostSpi, B: KvClient>(
  exec: &'a mut IndexMergeExec<B>,
  ctx: &'a mut ExecContext<D, P, B>,
) -> impl Future<Output = Result<Option<DataChunk>>> + 'a {
  cold_stack(exec.next_chunk(ctx))
}

#[inline(never)]
#[cfg(debug_assertions)]
fn box_sample<'a, D: SqlDialect, P: SysViewHostSpi, B: KvClient>(
  exec: &'a mut TableSampleExec<B>,
  ctx: &'a mut ExecContext<D, P, B>,
) -> impl Future<Output = Result<Option<DataChunk>>> + 'a {
  cold_stack(exec.next_chunk(ctx))
}

#[inline(never)]
#[cfg(debug_assertions)]
fn box_virtual<'a, D: SqlDialect, P: SysViewHostSpi, B: KvClient>(
  exec: &'a mut SysScanExec,
  ctx: &'a mut ExecContext<D, P, B>,
) -> impl Future<Output = Result<Option<DataChunk>>> + 'a {
  cold_stack(exec.next_chunk(ctx))
}
