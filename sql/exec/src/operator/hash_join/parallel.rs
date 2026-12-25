// Parallel hash join coordinator orchestration and worker-side streaming entry points.

use crate::parallel::{
  JoinShuffleMode, ParallelJob, ParallelJoinDesc, ParallelJoinRun, ParallelReply, SendChunk,
  SendScalar, build_predicate, build_scalar, shard_row_li,
};

/// Schema and key specification shared by local and remote join construction.
pub(crate) struct JoinSpec {
  pub(crate) build_ty: Vec<SqlType>,
  pub(crate) probe_ty: Vec<SqlType>,
  pub(crate) build_key_li: Vec<ScalarExpr>,
  pub(crate) probe_key_li: Vec<ScalarExpr>,
  pub(crate) kind: JoinKind,
  pub(crate) out_ty: Vec<SqlType>,
}

/// Configuration rebuilt on a worker core for one remote hash join.
#[doc(hidden)]
pub struct RemoteJoinConfig {
  pub build_ty: Vec<SqlType>,
  pub probe_ty: Vec<SqlType>,
  pub build_key_li: Vec<ScalarExpr>,
  pub probe_key_li: Vec<ScalarExpr>,
  pub kind: JoinKind,
  pub out_ty: Vec<SqlType>,
  pub residual: Option<Predicate>,
  pub collation_is_binary: bool,
  pub budget: usize,
  pub build_out_col_li: Option<Vec<usize>>,
  pub suppress_unmatched_build: bool,
}

/// Borrowed build batch paired with its global row offset and optional precomputed hashes.
struct BuildRecordInput<'a> {
  chunk: &'a DataChunk,
  base: u32,
  pre_hash_li: Option<Vec<Option<u64>>>,
}

/// Pending coordinator replies for one join request phase.
struct PeerWait {
  /// Workers that received this request.
  sent: Vec<bool>,
  /// Workers that already sent their final reply.
  done: Vec<bool>,
  /// Number of workers whose final reply is still pending.
  remain: usize,
}

impl PeerWait {
  /// Tracks replies from every listed peer.
  fn new(peer_cnt: usize) -> Self {
    Self {
      sent: vec![true; peer_cnt],
      done: vec![false; peer_cnt],
      remain: peer_cnt,
    }
  }

  /// Marks one peer complete and returns whether it was newly completed.
  fn complete(&mut self, slot: usize) -> bool {
    if self.done.get(slot).copied().unwrap_or(true) {
      return false;
    }
    if let Some(flag) = self.done.get_mut(slot) {
      *flag = true;
    }
    self.remain = self.remain.saturating_sub(1);
    true
  }
}

#[derive(Default)]
struct ParallelState {
  build_ty: Vec<SqlType>,
  probe_ty: Vec<SqlType>,
  run: Option<ParallelJoinRun>,
  mode: Option<JoinShuffleMode>,
  out_li: VecDeque<DataChunk>,
  probe_done: bool,
  attempted: bool,
  remote_build_spill: Option<SpillManager<SpillBackend>>,
  remote_build_buf_li: Vec<Option<DataChunk>>,
  remote_probe_spill: Option<SpillManager<SpillBackend>>,
  remote_probe_buf_li: Vec<Option<DataChunk>>,
  suppress_unmatched_build: bool,
  /// Per-partition global build row indexes for broadcast RIGHT/FULL matches.
  remote_grace_idx_li: Vec<Vec<u32>>,
  /// Whether worker Grace matches must be folded into the global bitmap.
  remote_record_matched: bool,
  /// Number of broadcast build rows assigned global indexes on this worker.
  remote_build_row_cnt: u32,
  /// Whether the worker started sealing its trailing probe output.
  remote_finish_started: bool,
  /// Per-peer in-flight probe requests awaiting their final reply.
  probe_inflight_li: Vec<usize>,
  /// Total in-flight probe requests across every peer.
  probe_inflight_total: usize,
  /// Whether the coordinator's probe input has reached EOF.
  probe_input_eof: bool,
  /// Replies awaited after sealing the probe side.
  finish_wait: Option<PeerWait>,
  /// Reusable row-index partitions for parallel hash shuffle.
  scratch_rows: Vec<Vec<usize>>,
  /// Reusable hash partitions for parallel hash shuffle.
  scratch_hashes: Vec<Vec<Option<u64>>>,
  /// Pre-read build batches preserved when parallel startup falls back.
  fallback_build_li: Vec<DataChunk>,
  /// Whether the build child already reached EOF during parallel probing.
  fallback_build_done: bool,
  /// Pre-read probe batch preserved when parallel startup falls back.
  fallback_probe: Option<DataChunk>,
  /// Whether the probe child already reached EOF during parallel probing.
  fallback_probe_done: bool,
}

impl<B: ExecBackend> HashJoinExec<B> {
  /// Shared constructor for local operators and input-less worker operators.
  fn new_with(
    build: Option<Box<B::Child>>,
    probe: Option<Box<B::Child>>,
    spec: JoinSpec,
  ) -> Self {
    let JoinSpec {
      build_ty,
      probe_ty,
      build_key_li,
      probe_key_li,
      kind,
      out_ty,
    } = spec;
    let build_width = build_ty.len();
    let probe_width = probe_ty.len();
    let build_proj_ty = build_ty.clone();
    let build_col_map = (0..build_width).map(Some).collect();
    let key_ty_li = key_type_li(&build_key_li, &build_ty);
    let probe_ty_li = key_type_li(&probe_key_li, &probe_ty);
    let exact_int_hash = !key_ty_li.is_empty()
      && key_ty_li.len() == probe_ty_li.len()
      && key_ty_li
        .iter()
        .zip(&probe_ty_li)
        .all(|(build_ty, probe_ty)| is_integer_type(*build_ty) && is_integer_type(*probe_ty));
    let mut parallel = Box::new(ParallelState::default());
    parallel.build_ty = build_ty;
    parallel.probe_ty = probe_ty;
    Self {
      out_ty,
      build,
      probe,
      build_key_li,
      probe_key_li,
      kind,
      build_width,
      probe_width,
      build_keep_col_li: (0..build_width).collect(),
      build_col_map,
      build_proj_ty,
      build_out_col_li: None,
      build_proj_ready: false,
      key_ty_li,
      residual: None,
      residual_col_li: None,
      collation_is_binary: true,
      work_mem: 64 * 1024 * 1024,
      build_chunk_li: Vec::new(),
      build_byte: 0,
      build_handle_li: Vec::new(),
      bucket: FlatHashTable::new(0),
      flat_build_keys: FlatBuildKeys::None,
      exact_int_hash,
      filter: None,
      matched: Vec::new(),
      initialized: false,
      emitted_unmatched: false,
      unmatched_emit_idx: 0,
      chain_tick: 0,
      build_has_null: false,
      null_build_idx_li: Vec::new(),
      pending_probe: None,
      grace_probe_pending: None,
      grace_state: Box::new(GraceState::default()),
      spill: None,
      probe_spill: None,
      parallel,
    }
  }

  fn build_ty_li(&self) -> Vec<SqlType> {
    self
      .build
      .as_deref()
      .map(|build| B::child_schema(build).to_vec())
      .unwrap_or_else(|| self.parallel.build_ty.clone())
  }

  fn probe_ty_li(&self) -> Vec<SqlType> {
    self
      .probe
      .as_deref()
      .map(|probe| B::child_schema(probe).to_vec())
      .unwrap_or_else(|| self.parallel.probe_ty.clone())
  }

  /// Builds a worker-side join operator whose inputs are fed over the bus.
  #[doc(hidden)]
  pub fn remote_new(config: RemoteJoinConfig) -> Self {
    let mut exec = Self::new_with(
      None,
      None,
      JoinSpec {
        build_ty: config.build_ty,
        probe_ty: config.probe_ty,
        build_key_li: config.build_key_li,
        probe_key_li: config.probe_key_li,
        kind: config.kind,
        out_ty: config.out_ty,
      },
    );
    exec.work_mem = config.budget.max(1);
    exec.residual = config.residual.map(Box::new);
    exec.prepare_residual_cols();
    exec.collation_is_binary = config.collation_is_binary;
    exec.build_out_col_li = config.build_out_col_li;
    exec.parallel.suppress_unmatched_build = config.suppress_unmatched_build;
    exec
  }

  /// Prepares remote projection and Grace partition buffers before any batch.
  #[doc(hidden)]
  pub fn remote_begin(&mut self) -> Result<()> {
    if !self.build_proj_ready {
      self.prepare_build_proj()?;
    }
    self.parallel.remote_build_buf_li = (0..=usize::from(GRACE_NULL_PART))
      .map(|_| None)
      .collect();
    self.parallel.remote_probe_buf_li = (0..=usize::from(GRACE_NULL_PART))
      .map(|_| None)
      .collect();
    self.parallel.remote_record_matched =
      self.parallel.suppress_unmatched_build && self.kind.tracks_build_matches();
    self.parallel.remote_grace_idx_li = if self.parallel.remote_record_matched {
      (0..=usize::from(GRACE_NULL_PART))
        .map(|_| Vec::new())
        .collect()
    } else {
      Vec::new()
    };
    self.parallel.remote_build_row_cnt = 0;
    self.parallel.remote_finish_started = false;
    Ok(())
  }

  /// Attaches worker-owned build and probe Grace spill managers.
  pub(crate) fn remote_set_spill(
    &mut self,
    spill: SpillManager<SpillBackend>,
    probe_spill: SpillManager<SpillBackend>,
  ) {
    self.spill = Some(spill);
    self.probe_spill = Some(probe_spill);
  }

  /// Releases worker join state without dropping the dummy input executors.
  pub(crate) fn remote_release(&mut self) {
    self.build_chunk_li.clear();
    self.build_handle_li.clear();
    self.bucket.release();
    self.flat_build_keys.clear();
    self.matched.clear();
    self.null_build_idx_li.clear();
    self.pending_probe = None;
    self.grace_probe_pending = None;
    *self.grace_state = GraceState::default();
    self.spill = None;
    self.probe_spill = None;
    self.filter = None;
    *self.parallel = ParallelState::default();
    self.build_key_li.clear();
    self.probe_key_li.clear();
    self.residual = None;
    self.residual_col_li = None;
    self.out_ty.clear();
    self.build_proj_ty.clear();
    self.key_ty_li.clear();
    self.build_keep_col_li.clear();
    self.build_col_map.clear();
    self.build_out_col_li = None;
  }

  /// Absorbs one build batch into the remote build table or Grace spill.
  #[doc(hidden)]
  pub async fn remote_build_chunk<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    chunk: DataChunk,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<()> {
    self.remote_build_chunk_with_hash(chunk, None, ctx).await
  }

  /// Absorbs one build batch, reusing precomputed key hashes when available.
  pub(crate) async fn remote_build_chunk_with_hash<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    chunk: DataChunk,
    pre_hash_li: Option<Vec<Option<u64>>>,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<()> {
    if pre_hash_li
      .as_ref()
      .is_some_and(|hashes| hashes.len() != chunk.row_len())
    {
      return Err(Error::RowWidth);
    }
    let chunk = self.project_build_chunk(chunk)?;
    let budget = self.work_mem.max(1);
    if self.parallel.remote_build_spill.is_none() {
      let projected = self.projected_absorb_peak_byte(&chunk);
      if projected <= budget && !ctx.mem_pressure().should_spill() {
        return self.absorb_build_with_hash(chunk, pre_hash_li, ctx).await;
      }
      let mut manager = match self.spill.take() {
        Some(manager) => manager,
        None => context_spill(ctx)?,
      };
      manager = manager.with_collation_is_binary(self.collation_is_binary);
      let accumulated_li = take(&mut self.build_chunk_li);
      self.bucket.release();
      self.flat_build_keys.clear();
      self.build_byte = 0;
      self.null_build_idx_li = Vec::new();
      self.build_handle_li = Vec::new();
      let record = self.parallel.remote_record_matched;
      if !record {
        self.matched = Vec::new();
      }
      let mut base = 0_u32;
      let mut buf_li = take(&mut self.parallel.remote_build_buf_li);
      for accumulated in accumulated_li {
        let row_cnt = accumulated.row_len();
        let chunk_base = base;
        if record {
          base = self.extend_remote_matched(base, row_cnt)?;
        } else {
          base = base
            .checked_add(u32::try_from(row_cnt).map_err(|_| Error::WorkMemExceeded)?)
            .ok_or(Error::WorkMemExceeded)?;
        }
        self
          .partition_build_recorded(
            &mut manager,
            &mut buf_li,
            BuildRecordInput {
              chunk: &accumulated,
              base: chunk_base,
              pre_hash_li: None,
            },
            ctx,
          )
          .await?;
      }
      let row_cnt = chunk.row_len();
      let chunk_base = base;
      if record {
        base = self.extend_remote_matched(base, row_cnt)?;
      } else {
        base = base
          .checked_add(u32::try_from(row_cnt).map_err(|_| Error::WorkMemExceeded)?)
          .ok_or(Error::WorkMemExceeded)?;
      }
      self
        .partition_build_recorded(
          &mut manager,
          &mut buf_li,
          BuildRecordInput {
            chunk: &chunk,
            base: chunk_base,
            pre_hash_li,
          },
          ctx,
        )
        .await?;
      self.parallel.remote_build_row_cnt = base;
      self.parallel.remote_build_buf_li = buf_li;
      self.parallel.remote_build_spill = Some(manager);
      return Ok(());
    }
    let Some(mut manager) = self.parallel.remote_build_spill.take() else {
      return Ok(());
    };
    let record = self.parallel.remote_record_matched;
    let row_cnt = chunk.row_len();
    let base = if record {
      let base = self.parallel.remote_build_row_cnt;
      let next = self.extend_remote_matched(base, row_cnt)?;
      self.parallel.remote_build_row_cnt = next;
      base
    } else {
      self.parallel.remote_build_row_cnt
    };
    let mut buf_li = take(&mut self.parallel.remote_build_buf_li);
    let result = self
      .partition_build_recorded(
        &mut manager,
        &mut buf_li,
        BuildRecordInput {
          chunk: &chunk,
          base,
          pre_hash_li,
        },
        ctx,
      )
      .await;
    self.parallel.remote_build_buf_li = buf_li;
    self.parallel.remote_build_spill = Some(manager);
    result
  }

  /// Extends the global broadcast match bitmap up to `base + row_cnt`.
  fn extend_remote_matched(&mut self, base: u32, row_cnt: usize) -> Result<u32> {
    let end = base
      .checked_add(u32::try_from(row_cnt).map_err(|_| Error::WorkMemExceeded)?)
      .ok_or(Error::WorkMemExceeded)?;
    let len = usize::try_from(end).map_err(|_| Error::WorkMemExceeded)?;
    bitmap_grow_zero(&mut self.matched, len);
    Ok(end)
  }

  /// Partitions one build batch while recording global row indexes per part.
  async fn partition_build_recorded<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    manager: &mut SpillManager<SpillBackend>,
    part_buf_li: &mut [Option<DataChunk>],
    input: BuildRecordInput<'_>,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<()> {
    let BuildRecordInput {
      chunk,
      base,
      pre_hash_li,
    } = input;
    let flush_byte = (self.work_mem / usize::from(GRACE_PART_CNT)).max(1);
    let hash_li = match pre_hash_li {
      Some(hash_li) => hash_li,
      None => self.hash_batch(chunk, &self.build_key_li, ctx).await?,
    };
    let mut part_li = take(&mut self.grace_state.grace_row_scratch);
    let result: Result<()> = async {
      grace_rows_into(&hash_li, &mut part_li, ctx)?;
      self.build_has_null |= !part_li[usize::from(GRACE_NULL_PART)].is_empty();
      let record = self.parallel.remote_record_matched;
      for (part, row_li) in part_li.iter().enumerate() {
        if row_li.is_empty() {
          continue;
        }
        let part_idx = part as u16;
        let part_chunk = chunk.select(row_li)?;
        if record && let Some(idx_li) = self.parallel.remote_grace_idx_li.get_mut(part) {
          for &row in row_li {
            let offset = u32::try_from(row).map_err(|_| Error::WorkMemExceeded)?;
            let global = base.checked_add(offset).ok_or(Error::WorkMemExceeded)?;
            idx_li.push(global);
          }
        }
        stage_grace_part(
          manager,
          part_buf_li,
          part_idx,
          part_chunk,
          flush_byte,
          ctx,
        )
        .await?;
      }
      Ok(())
    }
    .await;
    self.grace_state.grace_row_scratch = part_li;
    result
  }

  /// Seals the remote build side and materializes the probe runtime filter.
  #[doc(hidden)]
  pub async fn remote_build_finish<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<()> {
    let Some(mut build_spill) = self.parallel.remote_build_spill.take() else {
      self.prepare_flat_keys();
      self.filter = self.build_runtime_filter(self.work_mem.max(1), ctx).await?;
      self.initialized = true;
      return Ok(());
    };
    let mut buf_li = take(&mut self.parallel.remote_build_buf_li);
    let result = flush_grace_part_li(&mut build_spill, &mut buf_li, ctx).await;
    self.parallel.remote_build_buf_li = buf_li;
    result?;
    self.grace_state.grace_build_any_row =
      (0..=GRACE_NULL_PART).any(|part| build_spill.part_row_cnt(part) > 0);
    self.grace_state.grace = true;
    self.grace_state.grace_build = Some(build_spill);
    self.initialized = true;
    Ok(())
  }

  /// Probes one remote batch, partitioning Grace or staging one resident batch.
  #[doc(hidden)]
  pub async fn remote_probe_begin<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    chunk: DataChunk,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<()> {
    self.remote_probe_begin_with_hash(chunk, None, ctx).await
  }

  /// Probes one remote batch, reusing precomputed key hashes when available.
  pub(crate) async fn remote_probe_begin_with_hash<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    chunk: DataChunk,
    pre_hash_li: Option<Vec<Option<u64>>>,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<()> {
    if pre_hash_li
      .as_ref()
      .is_some_and(|hashes| hashes.len() != chunk.row_len())
    {
      return Err(Error::RowWidth);
    }
    self.pending_probe = None;
    if self.grace_state.grace {
      let mut manager = match self.parallel.remote_probe_spill.take() {
        Some(manager) => manager,
        None => match self.probe_spill.take() {
          Some(manager) => manager,
          None => context_spill(ctx)?,
        },
      };
      let hash_li = match pre_hash_li {
        Some(hash_li) => hash_li,
        None => self.hash_batch(&chunk, &self.probe_key_li, ctx).await?,
      };
      let flush_byte = (self.work_mem / usize::from(GRACE_PART_CNT)).max(1);
      let mut buf_li = take(&mut self.parallel.remote_probe_buf_li);
      let mut part_li = take(&mut self.grace_state.grace_row_scratch);
      let result: Result<()> = async {
        grace_rows_into(&hash_li, &mut part_li, ctx)?;
        for (part, row_li) in part_li.iter().enumerate() {
          if row_li.is_empty() {
            continue;
          }
          let part = part as u16;
          let part_chunk = chunk.select(row_li)?;
          stage_grace_part(&mut manager, &mut buf_li, part, part_chunk, flush_byte, ctx)
            .await?;
        }
        Ok(())
      }
      .await;
      self.grace_state.grace_row_scratch = part_li;
      self.parallel.remote_probe_buf_li = buf_li;
      self.parallel.remote_probe_spill = Some(manager);
      result?;
      return Ok(());
    }
    if chunk.row_len() == 0 {
      return Ok(());
    }
    let col_fast_path = self.kind != JoinKind::AntiNullAware
      && self
        .residual
        .as_deref()
        .is_none_or(predicate_batch_ready)
      && key_li_is_col(&self.probe_key_li)
      && key_li_is_col(&self.build_key_li)
      && self.probe_key_li.len() == self.build_key_li.len();
    let (hash_li, rf_applied) = if let Some(hash_li) = pre_hash_li {
      (hash_li, false)
    } else if col_fast_path {
      self.hash_batch_col_filtered(&chunk, &self.probe_key_li)?
    } else {
      (self.hash_batch(&chunk, &self.probe_key_li, ctx).await?, false)
    };
    self.pending_probe = Some(Box::new(PendingProbe {
      chunk,
      hash_li,
      cursor: ProbeCursor::START,
      col_fast_path,
      rf_applied,
    }));
    Ok(())
  }

  /// Produces the next bounded output batch from the staged probe chunk.
  #[doc(hidden)]
  pub async fn remote_probe_next<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<Option<DataChunk>> {
    loop {
      let Some(mut pending) = self.pending_probe.take() else {
        return Ok(None);
      };
      ctx.checkpoint().await?;
      let (out, resume) = if pending.col_fast_path {
        self.probe_chunk_col_sync(
          &pending.chunk,
          &pending.hash_li,
          pending.cursor,
          pending.rf_applied,
          ctx,
        )?
      } else {
        self
          .probe_chunk_general(&pending.chunk, &pending.hash_li, pending.cursor, ctx)
          .await?
      };
      match (out, resume) {
        (Some(out), Some(cursor)) => {
          pending.cursor = cursor;
          self.pending_probe = Some(pending);
          return Ok(Some(out));
        }
        (Some(out), None) => return Ok(Some(out)),
        (None, Some(cursor)) => {
          pending.cursor = cursor;
          self.pending_probe = Some(pending);
        }
        (None, None) => {}
      }
    }
  }

  /// Seals the remote probe side before streaming trailing output batches.
  #[doc(hidden)]
  pub async fn remote_probe_finish_start<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<()> {
    if self.parallel.remote_finish_started {
      return Ok(());
    }
    self.parallel.remote_finish_started = true;
    self.pending_probe = None;
    if self.grace_state.grace {
      let mut probe_spill = match self.parallel.remote_probe_spill.take() {
        Some(manager) => manager,
        None => match self.probe_spill.take() {
          Some(manager) => manager,
          None => context_spill(ctx)?,
        },
      };
      if !self.parallel.remote_probe_buf_li.is_empty() {
        let mut buf_li = take(&mut self.parallel.remote_probe_buf_li);
        let result = flush_grace_part_li(&mut probe_spill, &mut buf_li, ctx).await;
        self.parallel.remote_probe_buf_li = buf_li;
        result?;
      }
      self.grace_state.grace_probe_has_null = probe_spill.part_row_cnt(GRACE_NULL_PART) > 0;
      self.grace_state.grace_probe_spill = Some(probe_spill);
    }
    Ok(())
  }

  /// Streams the next trailing output batch after the probe side is sealed.
  #[doc(hidden)]
  pub async fn remote_probe_finish_next<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<Option<DataChunk>> {
    if self.grace_state.grace {
      return self.grace_next(ctx).await;
    }
    if self.kind.tracks_build_matches() && !self.parallel.suppress_unmatched_build {
      return self.next_unmatched_build(ctx);
    }
    self.emitted_unmatched = true;
    Ok(None)
  }

  /// Marks the global broadcast build row behind one active Grace row.
  fn grace_mark_remote_matched(&mut self, local_index: usize) {
    if !self.parallel.remote_record_matched {
      return;
    }
    if let Some(&global) = self
      .grace_state
      .grace_build_global_idx_li
      .get(local_index)
    {
      bitmap_set(&mut self.matched, global as usize);
    }
  }

  /// Packs resident and Grace build match flags into a little-endian bitset.
  #[doc(hidden)]
  pub fn remote_matched_bits(&self) -> Vec<u8> {
    let mut bits = Vec::with_capacity(self.matched.len().saturating_mul(8));
    for &word in &self.matched {
      bits.extend_from_slice(&word.to_le_bytes());
    }
    bits
  }
}

impl<B: KvStore> HashJoinExec<B> {
  fn probe_inject(&mut self, pred_li: &[ProbeFilterPred]) -> bool {
    let Some(probe) = self.probe.as_mut() else {
      return false;
    };
    inject_into_probe_scan(probe, pred_li)
  }
}

include!("parallel_coord.rs");

