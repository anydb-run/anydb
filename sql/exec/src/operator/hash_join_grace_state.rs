// Grace hash join partition state owned by the join operator.

/// Maximum salted repartition recursion depth before falling back to bounded blocks.
const MAX_GRACE_SPLIT_DEPTH: u8 = 4;

/// Active recursive Grace spill level pushed onto `GraceState::grace_frame_li`.
struct GraceSpillFrame {
  build_spill: SpillManager<HioSpillDevice>,
  probe_spill: Option<SpillManager<HioSpillDevice>>,
  part_cursor: u16,
  end_part: u16,
  depth: u8,
  remote_idx_li: Option<Vec<Vec<u32>>>,
}

/// Bounded state of a Grace hash join partition.
///
/// Kept behind one box so the `PhysExec` enum and its pull future stay small
/// even though a spilled join tracks many cursors and block buffers.
#[derive(Default)]
struct GraceState {
  /// Resident build rows of the active Grace partition.
  grace_build_row_li: Vec<DataRow>,
  grace_bucket: FlatMultiMap,
  grace_matched: Vec<u64>,
  grace_fits: bool,
  grace_probe_reader: Option<SpillPartReader<HioSpillDevice>>,
  grace_emit_build_idx: usize,
  grace_part_active: bool,
  grace_active_part: u16,
  /// Whether the active partition belongs to a recursive child frame.
  grace_active_in_child: bool,
  /// Bounded probe block of a partition whose build side exceeds `work_mem`.
  grace_probe_block_li: Vec<DataRow>,
  grace_probe_hit: Vec<u64>,
  grace_probe_row_cursor: usize,
  /// Next probe-block row to emit as unmatched output.
  grace_probe_emit_cursor: usize,
  grace_probe_done: bool,
  /// Bounded build block rescanned for every probe block.
  grace_build_block_li: Vec<DataRow>,
  grace_build_block_start: usize,
  grace_build_row_cursor: usize,
  grace_build_reader: Option<SpillPartReader<HioSpillDevice>>,
  grace_build_row_cnt: usize,
  /// Global broadcast build row index of each active partition row.
  grace_build_global_idx_li: Vec<u32>,
  grace_build_hit: Vec<u64>,
  grace_emit_started: bool,
  grace_out_li: Vec<DataRow>,
  /// Heap bytes retained by the pending output batch.
  grace_out_byte: usize,
  /// Overwide row waiting to be delivered as a standalone batch once the
  /// currently pending batch has been flushed.
  grace_out_hold: Option<DataRow>,
  grace: bool,
  grace_build: Option<SpillManager<HioSpillDevice>>,
  grace_probe_spill: Option<SpillManager<HioSpillDevice>>,
  grace_part: u16,
  grace_frame_li: Vec<GraceSpillFrame>,
  grace_row_scratch: Vec<Vec<usize>>,
  grace_build_any_row: bool,
  grace_probe_has_null: bool,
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
