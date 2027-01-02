// Shared join kind and hash join operator state.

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
  /// Semi join with the original left side as build (smaller) and right side as probe.
  RightSemi,
  /// Anti join with the original left side as build (smaller) and right side as probe.
  RightAnti,
  /// Cross product.
  Cross,
}

impl JoinKind {
  /// Whether build rows need a match bitmap for trailing output.
  #[inline]
  pub(crate) const fn tracks_build_matches(self) -> bool {
    matches!(
      self,
      Self::Right | Self::Full | Self::RightSemi | Self::RightAnti
    )
  }

  /// Whether the join emits only build-side rows.
  #[inline]
  pub(crate) const fn emits_build_only(self) -> bool {
    matches!(self, Self::RightSemi | Self::RightAnti)
  }
}

/// Resume position within one probe chunk across bounded output batches.
#[derive(Debug, Clone, Copy)]
struct ProbeCursor {
  probe_row: usize,
  /// Exhausted when starting a new probe row; otherwise the next chain node
  /// to inspect for `probe_row`.
  cursor: ChainCursor,
  /// Whether `probe_row` already matched at least one build row in the chain.
  found: bool,
}

impl ProbeCursor {
  const START: Self = Self {
    probe_row: 0,
    cursor: ChainCursor::empty(),
    found: false,
  };

  #[inline]
  const fn at_row(probe_row: usize, row_cnt: usize) -> Option<Self> {
    if probe_row < row_cnt {
      Some(Self {
        probe_row,
        cursor: ChainCursor::empty(),
        found: false,
      })
    } else {
      None
    }
  }
}

/// Output batch and optional mid-chunk resume cursor from probing one batch.
type ProbeBatch = (Option<DataChunk>, Option<ProbeCursor>);

/// Resume cursor of one Grace probe row paused inside a duplicate chain.
struct GraceProbePending {
  probe_row: DataRow,
  cursor: ChainCursor,
  found: bool,
}

/// Resume cursor kept only when one probe batch produces more than
/// [`DEFAULT_CHUNK_ROW_CNT`] output rows (e.g. heavy duplicate fan-out).
struct PendingProbe {
  chunk: DataChunk,
  hash_li: Vec<Option<u64>>,
  cursor: ProbeCursor,
  /// Whether the paused probe uses the synchronous pure-column fast path.
  col_fast_path: bool,
  /// Whether the runtime filter has already been applied to `hash_li`.
  rf_applied: bool,
}

/// Hash join with build/probe swap, runtime filter and exact bucket probing.
///
/// Build rows stay resident while they fit in `work_mem`. Beyond that the
/// operator switches to Grace hash partitioning: both sides are partitioned
/// on the canonical join hash, each partition is probed independently, and a
/// partition whose build side still exceeds `work_mem` falls back to a block
/// nested loop instead of recursively spilling without bound.
pub struct HashJoinExec<B: ExecBackend> {
  out_ty: Vec<SqlType>,
  build: Option<Box<B::Child>>,
  probe: Option<Box<B::Child>>,
  build_key_li: Vec<ScalarExpr>,
  probe_key_li: Vec<ScalarExpr>,
  kind: JoinKind,
  build_width: usize,
  probe_width: usize,
  /// Original build columns kept in memory, in stored lane order.
  build_keep_col_li: Vec<usize>,
  /// Maps one original build column to its stored lane, or `None` when the
  /// join output no longer needs its value.
  build_col_map: Vec<Option<usize>>,
  /// Schema of the projected build chunks.
  build_proj_ty: Vec<SqlType>,
  /// Build columns demanded by the parent operator.
  build_out_col_li: Option<Vec<usize>>,
  /// Whether the build projection was computed.
  build_proj_ready: bool,
  key_ty_li: Vec<SqlType>,
  residual: Option<Box<Predicate>>,
  /// Expression columns read by `residual`, computed once after it is attached.
  residual_col_li: Option<Vec<usize>>,
  /// Reusable scratch buffers for batched residual probe evaluation.
  residual_scratch: Option<Box<ResidualProbeScratch>>,
  collation_is_binary: bool,
  work_mem: usize,
  build_chunk_li: Vec<DataChunk>,
  /// Cached per-row key hashes aligned with `build_chunk_li` until build completes or spills.
  build_hash_li: Vec<Vec<Option<u64>>>,
  /// Retained heap bytes of cached `build_hash_li` inner vectors.
  build_hash_byte: usize,
  /// Retained bytes of resident build chunk payloads.
  build_byte: usize,
  build_handle_li: Vec<RowHandle>,
  bucket: FlatMultiMap,
  /// Contiguous integer build keys aligned with `build_handle_li`.
  flat_build_keys: FlatBuildKeys,
  /// Hash integer keys exactly when build and probe share an integer domain.
  exact_int_hash: bool,
  filter: Option<Box<RuntimeFilter>>,
  matched: Vec<u64>,
  initialized: bool,
  emitted_unmatched: bool,
  /// Scan cursor of the bounded unmatched-build tail batches.
  unmatched_emit_idx: usize,
  /// Monotonic chain walk counter shared across probe rows.
  chain_tick: usize,
  build_has_null: bool,
  /// Build rows whose key contains SQL `NULL`.
  null_build_idx_li: Vec<u32>,
  /// Resume state for a probe batch whose output exceeded one micro-batch.
  pending_probe: Option<Box<PendingProbe>>,
  /// Resume state of a Grace duplicate chain paused at a batch boundary.
  grace_probe_pending: Option<Box<GraceProbePending>>,
  /// Boxed Grace spilling state keeps the enum variant small.
  grace_state: Box<GraceState>,
  spill: Option<SpillManager<HioSpillDevice>>,
  probe_spill: Option<SpillManager<HioSpillDevice>>,
  parallel: Box<ParallelState>,
}
