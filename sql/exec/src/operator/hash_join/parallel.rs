// Parallel hash join coordinator orchestration and worker-side streaming entry points.

use crate::parallel::{
  JoinShuffleMode, ParallelJob, ParallelJoinDesc, ParallelJoinRun, ParallelReply, SendScalar,
  WireChunk, build_predicate, build_scalar, shard_row_li,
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
pub(crate) struct RemoteJoinConfig {
  pub(crate) build_ty: Vec<SqlType>,
  pub(crate) probe_ty: Vec<SqlType>,
  pub(crate) build_key_li: Vec<ScalarExpr>,
  pub(crate) probe_key_li: Vec<ScalarExpr>,
  pub(crate) kind: JoinKind,
  pub(crate) out_ty: Vec<SqlType>,
  pub(crate) residual: Option<Predicate>,
  pub(crate) collation_is_binary: bool,
  pub(crate) budget: usize,
  pub(crate) build_out_col_li: Option<Vec<usize>>,
  pub(crate) suppress_unmatched_build: bool,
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
  /// Replies awaited for the current probe chunk.
  probe_wait: Option<PeerWait>,
  /// Replies awaited after sealing the probe side.
  finish_wait: Option<PeerWait>,
}

impl<B: KvClient> HashJoinExec<B> {
  /// Shared constructor for local operators and input-less worker operators.
  fn new_with(
    build: Option<Box<PhysExec<B>>>,
    probe: Option<Box<PhysExec<B>>>,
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
      collation_is_binary: true,
      work_mem: 64 * 1024 * 1024,
      build_chunk_li: Vec::new(),
      build_byte: 0,
      build_handle_li: Vec::new(),
      bucket: FlatHashTable::new(0),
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
      .map(|build| build.schema().to_vec())
      .unwrap_or_else(|| self.parallel.build_ty.clone())
  }

  fn probe_ty_li(&self) -> Vec<SqlType> {
    self
      .probe
      .as_deref()
      .map(|probe| probe.schema().to_vec())
      .unwrap_or_else(|| self.parallel.probe_ty.clone())
  }

  fn probe_inject(&mut self, pred_li: &[ProbeFilterPred]) -> bool {
    let Some(probe) = self.probe.as_mut() else {
      return false;
    };
    inject_into_probe_dag(probe, pred_li)
  }

  /// Builds a worker-side join operator whose inputs are fed over the bus.
  pub(crate) fn remote_new(config: RemoteJoinConfig) -> Self {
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
    exec.collation_is_binary = config.collation_is_binary;
    exec.build_out_col_li = config.build_out_col_li;
    exec.parallel.suppress_unmatched_build = config.suppress_unmatched_build;
    exec
  }

  /// Prepares remote projection and Grace partition buffers before any batch.
  pub(crate) fn remote_begin(&mut self) -> Result<()> {
    if !self.build_proj_ready {
      self.prepare_build_proj()?;
    }
    self.parallel.remote_build_buf_li = (0..=usize::from(GRACE_NULL_PART))
      .map(|_| None)
      .collect();
    self.parallel.remote_probe_buf_li = (0..=usize::from(GRACE_NULL_PART))
      .map(|_| None)
      .collect();
    self.parallel.remote_record_matched = self.parallel.suppress_unmatched_build
      && matches!(self.kind, JoinKind::Right | JoinKind::Full);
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
    self.out_ty.clear();
    self.build_proj_ty.clear();
    self.key_ty_li.clear();
    self.build_keep_col_li.clear();
    self.build_col_map.clear();
    self.build_out_col_li = None;
  }

  /// Absorbs one build batch into the remote build table or Grace spill.
  pub(crate) async fn remote_build_chunk<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    chunk: DataChunk,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<()> {
    let chunk = self.project_build_chunk(chunk)?;
    let budget = self.work_mem.max(1);
    if self.parallel.remote_build_spill.is_none() {
      let projected = self.projected_absorb_peak_byte(&chunk);
      if projected <= budget && !ctx.mem_pressure().should_spill() {
        return self.absorb_build(chunk, ctx).await;
      }
      let mut manager = match self.spill.take() {
        Some(manager) => manager,
        None => context_spill(ctx)?,
      };
      manager = manager.with_collation_is_binary(self.collation_is_binary);
      let accumulated_li = take(&mut self.build_chunk_li);
      self.bucket.release();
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
            &accumulated,
            chunk_base,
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
        .partition_build_recorded(&mut manager, &mut buf_li, &chunk, chunk_base, ctx)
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
      .partition_build_recorded(&mut manager, &mut buf_li, &chunk, base, ctx)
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
    if self.matched.len() < len {
      self.matched.resize(len, false);
    }
    Ok(end)
  }

  /// Partitions one build batch while recording global row indexes per part.
  async fn partition_build_recorded<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    manager: &mut SpillManager<SpillBackend>,
    part_buf_li: &mut [Option<DataChunk>],
    chunk: &DataChunk,
    base: u32,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<()> {
    let mut part_li: Vec<Vec<usize>> = vec![Vec::new(); usize::from(GRACE_PART_CNT) + 1];
    let flush_byte = (self.work_mem / usize::from(GRACE_PART_CNT)).max(1);
    let hash_li = self.hash_batch(chunk, &self.build_key_li, ctx).await?;
    for (index, hash) in hash_li.iter().enumerate() {
      ctx.tick(index)?;
      let part = match hash {
        Some(hash) => (hash % u64::from(GRACE_PART_CNT)) as u16,
        None => {
          self.build_has_null = true;
          GRACE_NULL_PART
        }
      };
      if let Some(slot) = part_li.get_mut(usize::from(part)) {
        slot.push(index);
      }
    }
    let record = self.parallel.remote_record_matched;
    for (part, row_li) in part_li.iter().enumerate() {
      if row_li.is_empty() {
        continue;
      }
      let Ok(part_idx) = u16::try_from(part) else {
        continue;
      };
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

  /// Seals the remote build side and materializes the probe runtime filter.
  pub(crate) async fn remote_build_finish<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<()> {
    let Some(mut build_spill) = self.parallel.remote_build_spill.take() else {
      self.filter = self.build_runtime_filter(self.work_mem.max(1), ctx).await?;
      self.initialized = true;
      return Ok(());
    };
    let mut buf_li = take(&mut self.parallel.remote_build_buf_li);
    let result = flush_grace_part_li(&mut build_spill, &mut buf_li, ctx).await;
    self.parallel.remote_build_buf_li = buf_li;
    result?;
    self.grace_state.grace = true;
    self.grace_state.grace_build = Some(build_spill);
    self.initialized = true;
    Ok(())
  }

  /// Probes one remote batch, partitioning Grace or staging one resident batch.
  pub(crate) async fn remote_probe_begin<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    chunk: DataChunk,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<()> {
    self.pending_probe = None;
    if self.grace_state.grace {
      let mut manager = match self.parallel.remote_probe_spill.take() {
        Some(manager) => manager,
        None => match self.probe_spill.take() {
          Some(manager) => manager,
          None => context_spill(ctx)?,
        },
      };
      let mut part_li: Vec<Vec<usize>> =
        vec![Vec::new(); usize::from(GRACE_PART_CNT) + 1];
      let hash_li = self.hash_batch(&chunk, &self.probe_key_li, ctx).await?;
      for (index, hash) in hash_li.iter().enumerate() {
        ctx.tick(index)?;
        let part = match hash {
          Some(hash) => (hash % u64::from(GRACE_PART_CNT)) as u16,
          None => GRACE_NULL_PART,
        };
        if let Some(slot) = part_li.get_mut(usize::from(part)) {
          slot.push(index);
        }
      }
      let flush_byte = (self.work_mem / usize::from(GRACE_PART_CNT)).max(1);
      let mut buf_li = take(&mut self.parallel.remote_probe_buf_li);
      for (part, row_li) in part_li.iter().enumerate() {
        if row_li.is_empty() {
          continue;
        }
        let Ok(part) = u16::try_from(part) else {
          continue;
        };
        let part_chunk = chunk.select(row_li)?;
        stage_grace_part(&mut manager, &mut buf_li, part, part_chunk, flush_byte, ctx)
          .await?;
      }
      self.parallel.remote_probe_buf_li = buf_li;
      self.parallel.remote_probe_spill = Some(manager);
      return Ok(());
    }
    if chunk.row_len() == 0 {
      return Ok(());
    }
    let col_fast_path = self.residual.is_none()
      && self.kind != JoinKind::AntiNullAware
      && key_li_is_col(&self.probe_key_li)
      && key_li_is_col(&self.build_key_li)
      && self.probe_key_li.len() == self.build_key_li.len();
    let (hash_li, rf_applied) = if col_fast_path {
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
  pub(crate) async fn remote_probe_next<D: SqlDialect, P: SysViewHostSpi>(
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
  pub(crate) async fn remote_probe_finish_start<D: SqlDialect, P: SysViewHostSpi>(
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
      self.grace_state.grace_probe_spill = Some(probe_spill);
    }
    Ok(())
  }

  /// Streams the next trailing output batch after the probe side is sealed.
  pub(crate) async fn remote_probe_finish_next<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<Option<DataChunk>> {
    if self.grace_state.grace {
      return self.grace_next(ctx).await;
    }
    if matches!(self.kind, JoinKind::Right | JoinKind::Full)
      && !self.parallel.suppress_unmatched_build
    {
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
      && let Some(slot) = self.matched.get_mut(global as usize)
    {
      *slot = true;
    }
  }

  /// Packs resident and Grace build match flags into a little-endian bitset.
  pub(crate) fn remote_matched_bits(&self) -> Vec<u8> {
    let mut bits = vec![0_u8; self.matched.len().div_ceil(8)];
    for (index, matched) in self.matched.iter().enumerate() {
      if *matched
        && let Some(byte) = bits.get_mut(index / 8)
      {
        *byte |= 1_u8 << (index % 8);
      }
    }
    bits
  }
}

include!("parallel_coord.rs");

#[cfg(test)]
mod parallel_grace_tests {
  use super::*;
  use crate::{chunk::DataChunk, context::ExecContext, expr::ScalarExpr};
  use anydb_base::{OwnedDatum, SqlType, TimeoutBudget};
  use anydb_kv_mock::MockTiKvClient;
  use anydb_sql_dialect::{NoSysView, PgDialect};
  use std::{
    env, error::Error as StdError, fs, process,
    result::Result as StdResult,
    time::{SystemTime, UNIX_EPOCH},
  };

  type TestCtx = ExecContext<PgDialect, NoSysView, MockTiKvClient>;

  fn test_row(key: i64, value: i64) -> Vec<OwnedDatum> {
    vec![OwnedDatum::Int8(key), OwnedDatum::Int8(value)]
  }

  #[test]
  fn broadcast_full_grace_marks_global_matched_bits() -> StdResult<(), Box<dyn StdError>> {
    let rt = hio::Runtime::new()?;
    rt.block_on(async {
      let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or_default();
      let dir = env::temp_dir().join(format!(
        "anydb-parallel-grace-{}-{nanos}",
        process::id()
      ));
      fs::create_dir_all(&dir)?;
      let mut ctx = TestCtx::new_in(TimeoutBudget::empty()).with_spill_dir(dir.clone());
      let config = RemoteJoinConfig {
        build_ty: vec![SqlType::Int8, SqlType::Int8],
        probe_ty: vec![SqlType::Int8, SqlType::Int8],
        build_key_li: vec![ScalarExpr::Col(0)],
        probe_key_li: vec![ScalarExpr::Col(0)],
        kind: JoinKind::Full,
        out_ty: vec![SqlType::Int8; 4],
        residual: None,
        collation_is_binary: true,
        budget: 1,
        build_out_col_li: None,
        suppress_unmatched_build: true,
      };
      let mut join = HashJoinExec::<MockTiKvClient>::remote_new(config);
      join.remote_begin()?;
      let build = DataChunk::from_owned_row_li(
        vec![SqlType::Int8, SqlType::Int8],
        vec![test_row(1, 10), test_row(2, 20)],
      )?;
      join.remote_build_chunk(build, &mut ctx).await?;
      join.remote_build_finish(&mut ctx).await?;
      assert!(join.grace_state.grace);
      let probe = DataChunk::from_owned_row_li(
        vec![SqlType::Int8, SqlType::Int8],
        vec![test_row(1, 100)],
      )?;
      join.remote_probe_begin(probe, &mut ctx).await?;
      while join.remote_probe_next(&mut ctx).await?.is_some() {}
      join.remote_probe_finish_start(&mut ctx).await?;
      while join.remote_probe_finish_next(&mut ctx).await?.is_some() {}
      let bits = join.remote_matched_bits();
      assert_eq!(bits.first().copied().unwrap_or(0) & 0b11, 0b01);
      let _ = fs::remove_dir_all(dir);
      Ok(())
    })
  }
}
