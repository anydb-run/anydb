use crate::parallel::PARALLEL_MIN_ROWS;

/// Maximum in-flight probe batches queued per peer before draining replies.
const PROBE_PIPELINE_DEPTH: usize = 3;

impl<B: KvClient> HashJoinExec<B> {
  async fn parallel_dispatch<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<Option<Option<DataChunk>>> {
    if self.parallel.run.is_some() {
      return Ok(Some(self.parallel_next(ctx).await?));
    }
    if self.parallel.probe_done && self.parallel.mode.is_some() {
      return Ok(Some(self.parallel_next(ctx).await?));
    }
    if self.initialized || self.parallel.attempted {
      return Ok(None);
    }
    if ctx.parallel.is_none() {
      return Ok(None);
    }
    self.parallel.attempted = true;
    if self.try_start_parallel(ctx).await? {
      return Ok(Some(self.parallel_next(ctx).await?));
    }
    Ok(None)
  }

  fn parallel_cleanup(&mut self) {
    self.parallel.run = None;
    self.parallel.mode = None;
    self.parallel.out_li.clear();
    self.parallel.probe_done = false;
    self.parallel.probe_inflight_li.clear();
    self.parallel.probe_inflight_total = 0;
    self.parallel.probe_input_eof = false;
    self.parallel.finish_wait = None;
  }

  async fn parallel_next<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<Option<DataChunk>> {
    let result = self.parallel_next_inner(ctx).await;
    if result.is_err() {
      self.parallel_cleanup();
    }
    result
  }

  async fn parallel_next_inner<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<Option<DataChunk>> {
    loop {
      if let Some(chunk) = self.parallel.out_li.pop_front() {
        return Ok(Some(chunk));
      }
      if let Some(wait) = self.parallel.finish_wait.as_ref() {
        if wait.remain > 0 {
          self.parallel_step_finish_wait(ctx).await?;
          continue;
        }
        self.parallel.finish_wait = None;
        if let Some(run) = self.parallel.run.as_mut() {
          run.finish();
        }
        self.parallel.probe_done = true;
        self.initialized = true;
        continue;
      }
      if self.parallel.probe_done {
        if matches!(self.parallel.mode, Some(JoinShuffleMode::Broadcast))
          && self.kind.tracks_build_matches()
          && !self.emitted_unmatched
          && let Some(chunk) = self.next_unmatched_build(ctx)?
        {
          return Ok(Some(chunk));
        }
        return Ok(None);
      }
      self.parallel_drain_ready_probe_replies()?;
      if let Some(chunk) = self.parallel.out_li.pop_front() {
        return Ok(Some(chunk));
      }
      let max_peer_inflight = self
        .parallel
        .probe_inflight_li
        .iter()
        .copied()
        .max()
        .unwrap_or(0);
      if !self.parallel.probe_input_eof && max_peer_inflight < PROBE_PIPELINE_DEPTH {
        let next_chunk = {
          let Some(probe) = self.probe.as_mut() else {
            self.parallel.probe_input_eof = true;
            continue;
          };
          next_boxed(probe, ctx).await?
        };
        match next_chunk {
          Some(chunk) => {
            ctx.checkpoint().await?;
            let chunk = self.parallel_coalesce_probe(chunk, ctx).await?;
            self.parallel_send_probe(chunk, ctx).await?;
          }
          None => {
            self.parallel.probe_input_eof = true;
          }
        }
        continue;
      }
      if self.parallel.probe_inflight_total > 0 {
        let reply = self.parallel_recv(ctx).await?;
        self.parallel_apply_probe_reply(reply)?;
        continue;
      }
      self.parallel_finish_probe_start(ctx).await?;
    }
  }

  async fn try_start_parallel<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<bool> {
    let Some(client) = ctx.parallel.clone() else {
      return Ok(false);
    };
    if !client.is_available()
      || matches!(self.kind, JoinKind::Cross)
      || self.build_key_li.is_empty()
      || self.build_key_li.len() != self.probe_key_li.len()
    {
      return Ok(false);
    }
    self.work_mem = self
      .work_mem
      .min(ctx.work_mem)
      .min(ctx.spill_budget())
      .max(1);
    let budget = (self.work_mem / client.worker_cnt().max(1)).max(1);
    let Some(build_key_li) = self
      .build_key_li
      .iter()
      .map(|key| build_scalar(key, 0))
      .collect::<Option<Vec<SendScalar>>>()
    else {
      return Ok(false);
    };
    let Some(probe_key_li) = self
      .probe_key_li
      .iter()
      .map(|key| build_scalar(key, 0))
      .collect::<Option<Vec<SendScalar>>>()
    else {
      return Ok(false);
    };
    let residual = match self.residual.as_deref() {
      Some(pred) => match build_predicate(pred, 0) {
        Some(pred) => Some(pred),
        None => return Ok(false),
      },
      None => None,
    };
    let threshold = (budget / 4).max(1);
    let mut pending_li = Vec::new();
    let mut estimated_byte = 0_usize;
    let mut build_exhausted = false;
    loop {
      let next_chunk = {
        let Some(build) = self.build.as_mut() else {
          self.reset()?;
          return Ok(false);
        };
        next_boxed(build, ctx).await?
      };
      let Some(chunk) = next_chunk else {
        build_exhausted = true;
        break;
      };
      ctx.checkpoint().await?;
      estimated_byte = estimated_byte
        .saturating_add(chunk_retained_byte(&chunk))
        .saturating_add(chunk.row_len().saturating_mul(64));
      pending_li.push(chunk);
      if estimated_byte > threshold {
        break;
      }
    }
    let mode = if build_exhausted {
      JoinShuffleMode::Broadcast
    } else {
      JoinShuffleMode::Partition
    };
    if mode == JoinShuffleMode::Partition
      && (self.kind == JoinKind::AntiNullAware || ctx.spill_dir.is_none())
    {
      self.reset()?;
      return Ok(false);
    }
    let build_row = pending_li
      .iter()
      .fold(0usize, |sum, chunk| sum.saturating_add(chunk.row_len()));
    if mode == JoinShuffleMode::Broadcast {
      let saved = take(&mut self.build_chunk_li);
      self.build_chunk_li = take(&mut pending_li);
      self.push_probe_runtime_filter();
      pending_li = take(&mut self.build_chunk_li);
      self.build_chunk_li = saved;
    }
    let first_chunk = {
      let Some(probe) = self.probe.as_mut() else {
        self.reset()?;
        return Ok(false);
      };
      next_boxed(probe, ctx).await?
    };
    let Some(chunk) = first_chunk else {
      self.reset()?;
      return Ok(false);
    };
    if chunk.row_len() < PARALLEL_MIN_ROWS && build_row < PARALLEL_MIN_ROWS {
      self.reset()?;
      return Ok(false);
    }
    ctx.checkpoint().await?;
    let first_probe = chunk;
    let time_zone = ctx
      .effect()
      .or_else(|| ctx.sys_host.as_ref().and_then(|host| host.effect()))
      .and_then(|effect| effect.borrow().time_zone_name().map(str::to_owned));
    let desc = ParallelJoinDesc {
      build_ty: self.build_ty_li(),
      probe_ty: self.probe_ty_li(),
      build_key_li,
      probe_key_li,
      kind: self.kind,
      out_ty: self.out_ty.clone(),
      residual,
      collation_is_binary: self.collation_is_binary,
      budget,
      build_out_col_li: self.build_out_col_li.clone(),
      emit_unmatched_build: matches!(mode, JoinShuffleMode::Partition),
      mode,
      now_micro: ctx.now_micro,
      time_zone,
    };
    let Some(mut run) =
      ParallelJoinRun::start(client, desc, ctx.spill_dir.clone()).await
    else {
      self.reset()?;
      return Ok(false);
    };
    if mode == JoinShuffleMode::Broadcast {
      if self.kind.tracks_build_matches() && !self.build_proj_ready {
        self.prepare_build_proj()?;
      }
      for chunk in pending_li {
        if chunk.row_len() == 0 {
          continue;
        }
        self
          .parallel_broadcast_build_chunk(&mut run, chunk, ctx)
          .await?;
      }
    } else {
      for chunk in pending_li {
        self
          .parallel_partition_build_chunk(&mut run, chunk, ctx)
          .await?;
      }
      loop {
        let next_chunk = {
          let Some(build) = self.build.as_mut() else {
            self.reset()?;
            return Ok(false);
          };
          next_boxed(build, ctx).await?
        };
        let Some(chunk) = next_chunk else {
          break;
        };
        ctx.checkpoint().await?;
        self
          .parallel_partition_build_chunk(&mut run, chunk, ctx)
          .await?;
      }
    }
    self.parallel_build_barrier(&mut run, ctx).await?;
    let peer_cnt = run.peer_li().len();
    self.parallel.mode = Some(mode);
    self.parallel.probe_inflight_li = vec![0; peer_cnt];
    self.parallel.probe_inflight_total = 0;
    self.parallel.probe_input_eof = false;
    self.parallel.run = Some(run);
    let first_probe = self.parallel_coalesce_probe(first_probe, ctx).await?;
    self.parallel_send_probe(first_probe, ctx).await?;
    Ok(true)
  }

  async fn parallel_broadcast_build_chunk<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    run: &mut ParallelJoinRun,
    chunk: DataChunk,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<()> {
    let keep_local = self.kind.tracks_build_matches();
    let (mut send, local_chunk) = if keep_local {
      (Some(SendChunk::from_chunk_ref(&chunk)?), Some(chunk))
    } else {
      (Some(SendChunk::from_chunk(chunk)?), None)
    };
    let job_id = run.job_id();
    let peer_li = run.peer_li().to_vec();
    let last_idx = peer_li.len().saturating_sub(1);
    for (idx, peer) in peer_li.into_iter().enumerate() {
      let chunk_msg = if idx == last_idx {
        send
          .take()
          .ok_or(Error::Invalid("broadcast build chunk missing"))?
      } else {
        send
          .as_ref()
          .ok_or(Error::Invalid("broadcast build chunk missing"))?
          .clone()
      };
      let job = ParallelJob::JoinBuild {
        job_id,
        chunk: chunk_msg,
        hash_li: None,
      };
      run.send(ctx, peer, job).await?;
    }
    if let Some(chunk) = local_chunk {
      let projected = self.project_build_chunk(chunk)?;
      self.absorb_build(projected, ctx).await?;
    }
    Ok(())
  }

  async fn parallel_partition_build_chunk<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    run: &mut ParallelJoinRun,
    chunk: DataChunk,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<()> {
    if chunk.row_len() == 0 {
      return Ok(());
    }
    let peer_cnt = run.peer_li().len();
    let hash_li = self.hash_batch(&chunk, &self.build_key_li, ctx).await?;
    let mut row_li = vec![Vec::new(); peer_cnt];
    let mut part_hash_li: Vec<Vec<Option<u64>>> = vec![Vec::new(); peer_cnt];
    for (row, hash) in hash_li.iter().enumerate() {
      let target = match hash {
        Some(hash) => (hash % peer_cnt as u64) as usize,
        None => 0,
      };
      if let Some(rows) = row_li.get_mut(target) {
        rows.push(row);
      }
      if let Some(hashes) = part_hash_li.get_mut(target) {
        hashes.push(*hash);
      }
    }
    let job_id = run.job_id();
    let peer_li = run.peer_li().to_vec();
    for (target, (rows, hashes)) in row_li.into_iter().zip(part_hash_li).enumerate() {
      if rows.is_empty() {
        continue;
      }
      let Some(&peer) = peer_li.get(target) else {
        continue;
      };
      let sub = chunk.select(&rows)?;
      let send = SendChunk::from_chunk(sub)?;
      run
        .send(
          ctx,
          peer,
          ParallelJob::JoinBuild {
            job_id,
            chunk: send,
            hash_li: Some(hashes),
          },
        )
        .await?;
    }
    Ok(())
  }

  async fn parallel_build_barrier<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    run: &mut ParallelJoinRun,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<()> {
    let job_id = run.job_id();
    let peer_li = run.peer_li().to_vec();
    for &peer in &peer_li {
      run
        .send(ctx, peer, ParallelJob::JoinBuildDone { job_id })
        .await?;
    }
    let mut done = vec![false; peer_li.len()];
    let mut remain = peer_li.len();
    while remain > 0 {
      match run.recv(ctx).await? {
        ParallelReply::JoinBuildDone {
          job_id: reply_job,
          worker,
        } if reply_job == job_id => {
          let Some(slot) = peer_li.iter().position(|&peer| peer == worker) else {
            return Err(Error::Invalid("parallel join reply from unknown worker"));
          };
          if !done.get(slot).copied().unwrap_or(false) {
            if let Some(flag) = done.get_mut(slot) {
              *flag = true;
            }
            remain = remain.saturating_sub(1);
          }
        }
        _ => {
          return Err(Error::Invalid("unexpected parallel join build reply"));
        }
      }
    }
    Ok(())
  }

  async fn parallel_coalesce_probe<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    mut chunk: DataChunk,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<DataChunk> {
    while chunk.row_len() < DEFAULT_CHUNK_ROW_CNT {
      let next_chunk = {
        let Some(probe) = self.probe.as_mut() else {
          self.parallel.probe_input_eof = true;
          break;
        };
        next_boxed(probe, ctx).await?
      };
      match next_chunk {
        Some(more) => {
          ctx.checkpoint().await?;
          if !more.is_empty() {
            chunk.append(&more)?;
          }
        }
        None => {
          self.parallel.probe_input_eof = true;
          break;
        }
      }
    }
    Ok(chunk)
  }

  async fn parallel_send_probe<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    chunk: DataChunk,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<()> {
    if chunk.is_empty() {
      return Ok(());
    }
    let Some(run) = self.parallel.run.take() else {
      return Err(Error::Invalid("parallel join run is inactive"));
    };
    let peer_li = run.peer_li().to_vec();
    let peer_cnt = peer_li.len();
    let job_id = run.job_id();
    if self.parallel.probe_inflight_li.len() != peer_cnt {
      self.parallel.probe_inflight_li.resize(peer_cnt, 0);
    }
    let (rows_li, hash_part_li) = if self.parallel.mode == Some(JoinShuffleMode::Broadcast) {
      let mut row_li = vec![Vec::new(); peer_cnt];
      shard_row_li(chunk.row_len(), peer_cnt, &mut row_li);
      (row_li, None)
    } else {
      let hash_li = self.hash_batch(&chunk, &self.probe_key_li, ctx).await?;
      let mut row_li = vec![Vec::new(); peer_cnt];
      let mut part_hash_li: Vec<Vec<Option<u64>>> = vec![Vec::new(); peer_cnt];
      for (row, hash) in hash_li.iter().enumerate() {
        let target = match hash {
          Some(hash) => (hash % peer_cnt as u64) as usize,
          None => 0,
        };
        if let Some(rows) = row_li.get_mut(target) {
          rows.push(row);
        }
        if let Some(hashes) = part_hash_li.get_mut(target) {
          hashes.push(*hash);
        }
      }
      (row_li, Some(part_hash_li))
    };
    let mut hash_part_iter = hash_part_li.into_iter().flatten();
    for (slot, rows) in rows_li.into_iter().enumerate() {
      let hashes = hash_part_iter.next();
      if rows.is_empty() {
        continue;
      }
      let Some(&peer) = peer_li.get(slot) else {
        continue;
      };
      let sub = chunk.select(&rows)?;
      let send = SendChunk::from_chunk(sub)?;
      run
        .send(
          ctx,
          peer,
          ParallelJob::JoinProbe {
            job_id,
            chunk: send,
            hash_li: hashes,
          },
        )
        .await?;
      if let Some(cnt) = self.parallel.probe_inflight_li.get_mut(slot) {
        *cnt = cnt.saturating_add(1);
      }
      self.parallel.probe_inflight_total = self.parallel.probe_inflight_total.saturating_add(1);
    }
    self.parallel.run = Some(run);
    Ok(())
  }

  async fn parallel_finish_probe_start<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<()> {
    let Some(run) = self.parallel.run.as_ref() else {
      self.parallel.probe_done = true;
      self.initialized = true;
      return Ok(());
    };
    let job_id = run.job_id();
    let peer_li = run.peer_li().to_vec();
    let Some(run) = self.parallel.run.take() else {
      return Ok(());
    };
    for &peer in &peer_li {
      run
        .send(ctx, peer, ParallelJob::JoinProbeDone { job_id })
        .await?;
    }
    self.parallel.run = Some(run);
    self.parallel.finish_wait = Some(PeerWait::new(peer_li.len()));
    Ok(())
  }

  fn parallel_drain_ready_probe_replies(&mut self) -> Result<()> {
    while self.parallel.probe_inflight_total > 0 {
      let Some(run) = self.parallel.run.as_mut() else {
        return Err(Error::Invalid("parallel join run is inactive"));
      };
      let Some(reply) = run.try_recv()? else {
        break;
      };
      self.parallel_apply_probe_reply(reply)?;
    }
    Ok(())
  }

  fn parallel_apply_probe_reply(&mut self, reply: ParallelReply) -> Result<()> {
    let Some(run) = self.parallel.run.as_ref() else {
      return Err(Error::Invalid("parallel join run is inactive"));
    };
    let job_id = run.job_id();
    let peer_li = run.peer_li().to_vec();
    match reply {
      ParallelReply::JoinOut {
        job_id: reply_job,
        worker,
        chunk,
        last,
      } if reply_job == job_id => {
        let Some(slot) = peer_li.iter().position(|&peer| peer == worker) else {
          return Err(Error::Invalid("parallel join reply from unknown worker"));
        };
        let inflight = self
          .parallel
          .probe_inflight_li
          .get(slot)
          .copied()
          .unwrap_or(0);
        if inflight == 0 {
          return Err(Error::Invalid("parallel join probe reply from idle worker"));
        }
        if let Some(send) = chunk {
          self.parallel.out_li.push_back(send.into_chunk()?);
        }
        if last {
          if let Some(cnt) = self.parallel.probe_inflight_li.get_mut(slot) {
            *cnt = cnt.saturating_sub(1);
          }
          self.parallel.probe_inflight_total = self.parallel.probe_inflight_total.saturating_sub(1);
        }
        Ok(())
      }
      _ => Err(Error::Invalid("unexpected parallel join probe reply")),
    }
  }

  async fn parallel_step_finish_wait<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<()> {
    let Some(mut wait) = self.parallel.finish_wait.take() else {
      return Ok(());
    };
    let reply = self.parallel_recv(ctx).await?;
    let result = self.parallel_apply_finish_reply(&mut wait, reply);
    self.parallel.finish_wait = Some(wait);
    result
  }

  async fn parallel_recv<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<ParallelReply> {
    let Some(mut run) = self.parallel.run.take() else {
      return Err(Error::Invalid("parallel join run is inactive"));
    };
    let reply = run.recv(ctx).await;
    match reply {
      Ok(reply) => {
        self.parallel.run = Some(run);
        Ok(reply)
      }
      Err(err) => Err(err),
    }
  }

  fn parallel_apply_finish_reply(
    &mut self,
    wait: &mut PeerWait,
    reply: ParallelReply,
  ) -> Result<()> {
    let Some(run) = self.parallel.run.as_ref() else {
      return Err(Error::Invalid("parallel join run is inactive"));
    };
    let job_id = run.job_id();
    let peer_li = run.peer_li().to_vec();
    match reply {
      ParallelReply::JoinOut {
        job_id: reply_job,
        worker,
        chunk,
        last,
      } if reply_job == job_id => {
        let Some(slot) = peer_li.iter().position(|&peer| peer == worker) else {
          return Err(Error::Invalid("parallel join reply from unknown worker"));
        };
        if !wait.sent.get(slot).copied().unwrap_or(false) {
          return Err(Error::Invalid("parallel join finish reply from idle worker"));
        }
        if let Some(send) = chunk {
          self.parallel.out_li.push_back(send.into_chunk()?);
        }
        if last {
          wait.complete(slot);
        }
        Ok(())
      }
      ParallelReply::JoinMatched {
        job_id: reply_job,
        bits,
      } if reply_job == job_id => {
        self.parallel_or_matched(&bits);
        Ok(())
      }
      _ => Err(Error::Invalid("unexpected parallel join finish reply")),
    }
  }

  fn parallel_or_matched(&mut self, bits: &[u8]) {
    for (index, slot) in self.matched.iter_mut().enumerate() {
      if bits
        .get(index / 8)
        .is_some_and(|byte| byte & (1_u8 << (index % 8)) != 0)
      {
        *slot = true;
      }
    }
  }
}
