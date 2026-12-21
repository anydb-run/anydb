// Grace hash join partition state owned by the join operator.

/// Bounded state of a Grace hash join partition.
///
/// Kept behind one box so the `PhysExec` enum and its pull future stay small
/// even though a spilled join tracks many cursors and block buffers.
#[derive(Default)]
struct GraceState {
  /// Resident build rows of the active Grace partition.
  grace_build_row_li: Vec<DataRow>,
  grace_bucket: FlatHashTable,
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
  /// Global broadcast build row index of each active partition row.
  grace_build_global_idx_li: Vec<u32>,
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
