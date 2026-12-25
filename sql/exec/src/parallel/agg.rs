//! Worker service and coordinator run for cross-core hash aggregation.

use core::mem::take;
use std::{path::PathBuf, rc::Rc};

use crate::{
  aggregate::{
    GroupSpillOut, GroupTable, GroupValueLi, merge_group_li, partition_chunk_rows_sharded,
  },
  chunk::DataChunk,
  context::{ExecBackend, ExecContext},
  error::{Error, Result},
  eval::SysViewHostSpi,
  parallel::{
    bus::{
      JoinReplyRx, PARALLEL_PIPELINE_DEPTH, ParallelClient, ParallelJob, ParallelReply,
      join_reply_tx, recv_reply_checked, start_peer_jobs, try_recv_reply_checked,
    },
    plan::ParallelAggDesc,
    wire::{SendChunk, decode_groups},
  },
  spill::{HioSpillDevice, SpillBackend, SpillManager},
};

/// Minimum batch row count before a hash aggregate goes parallel.
pub const PARALLEL_MIN_ROWS: usize = 256;

/// Result of handing one input batch to the parallel aggregate peers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ChunkStatus {
  /// The batch was partitioned and folded by all peers.
  Sent,
  /// A peer reached its memory share and the coordinator must finish local.
  Overflow,
}

/// One active parallel aggregate run owned by a coordinator core.
pub(crate) struct ParallelAggRun {
  job_id: u64,
  phase2_job_id: Option<u64>,
  client: Rc<ParallelClient>,
  desc: ParallelAggDesc,
  reply_rx: JoinReplyRx,
  peer_li: Vec<usize>,
  partition_li: Vec<Vec<usize>>,
  spill_dir: Option<PathBuf>,
  inflight: usize,
  overflow: bool,
  finished: bool,
}

impl ParallelAggRun {
  /// Starts a parallel aggregate job on every peer core.
  pub(crate) async fn start(
    client: Rc<ParallelClient>,
    desc: ParallelAggDesc,
    spill_dir: Option<PathBuf>,
  ) -> Option<Self> {
    let (job_id, reply_rx, peer_li) = start_peer_jobs(&client, |job_id, reply| ParallelJob::Init {
      job_id,
      desc: desc.clone(),
      spill_dir: spill_dir.clone(),
      reply,
    })
    .await?;
    Some(Self {
      job_id,
      phase2_job_id: None,
      client,
      desc,
      reply_rx,
      partition_li: vec![Vec::new(); peer_li.len()],
      peer_li,
      spill_dir,
      inflight: 0,
      overflow: false,
      finished: false,
    })
  }

  fn apply_chunk_reply(&mut self, reply: ParallelReply) -> Result<()> {
    match reply {
      ParallelReply::ChunkDone {
        job_id,
        overflow: hit,
      } if job_id == self.job_id => {
        self.inflight = self.inflight.saturating_sub(1);
        self.overflow |= hit;
        Ok(())
      }
      _ => {
        self.client.cancel(self.job_id);
        Err(Error::Invalid("unexpected parallel aggregate reply"))
      }
    }
  }

  fn drain_ready_chunk_replies(&mut self) -> Result<()> {
    while self.inflight > 0 {
      let Some(reply) = try_recv_reply_checked(
        &self.client,
        self.job_id,
        &mut self.reply_rx,
        "parallel aggregate reply channel closed",
        "parallel aggregate task failed",
      )?
      else {
        break;
      };
      self.apply_chunk_reply(reply)?;
    }
    Ok(())
  }

  async fn recv_one_chunk_reply<D, P, B>(&mut self, ctx: &mut ExecContext<D, P, B>) -> Result<()>
  where
    D: anydb_sql_dialect::SqlDialect,
    P: SysViewHostSpi,
    B: ExecBackend,
  {
    let reply = recv_reply_checked(
      &self.client,
      self.job_id,
      &mut self.reply_rx,
      ctx,
      "parallel aggregate reply channel closed",
      "parallel aggregate task failed",
    )
    .await?;
    self.apply_chunk_reply(reply)
  }

  /// Partitions one input batch and pipelines it across peers up to the
  /// bounded in-flight depth without a per-batch global barrier.
  pub(crate) async fn send_chunk<D, P, B>(
    &mut self,
    ctx: &mut ExecContext<D, P, B>,
    chunk: &DataChunk,
  ) -> Result<ChunkStatus>
  where
    D: anydb_sql_dialect::SqlDialect,
    P: SysViewHostSpi,
    B: ExecBackend,
  {
    self.drain_ready_chunk_replies()?;
    if self.overflow {
      return Ok(ChunkStatus::Overflow);
    }
    let peer_cnt = self.peer_li.len();
    let max_inflight = peer_cnt.saturating_mul(PARALLEL_PIPELINE_DEPTH);
    while self.inflight >= max_inflight && self.inflight > 0 {
      self.recv_one_chunk_reply(ctx).await?;
      if self.overflow {
        return Ok(ChunkStatus::Overflow);
      }
    }
    if self.partition_li.len() != peer_cnt {
      self.partition_li.resize_with(peer_cnt, Vec::new);
    }
    partition_chunk_rows_sharded(chunk, peer_cnt, &mut self.partition_li)?;
    for slot in 0..peer_cnt {
      let rows = &self.partition_li[slot];
      if rows.is_empty() {
        continue;
      }
      let sub_chunk = chunk.select(rows)?;
      let send_chunk = SendChunk::from_chunk(sub_chunk)?;
      let peer = self.peer_li[slot];
      let job = ParallelJob::Chunk {
        job_id: self.job_id,
        chunk: send_chunk,
      };
      let sent_ok = ctx.race_abort(self.client.send(peer, job)).await?;
      if !sent_ok {
        self.client.cancel(self.job_id);
        return Err(Error::Invalid("parallel aggregate worker unavailable"));
      }
      self.inflight = self.inflight.saturating_add(1);
    }
    self.drain_ready_chunk_replies()?;
    Ok(if self.overflow {
      ChunkStatus::Overflow
    } else {
      ChunkStatus::Sent
    })
  }

  /// Finishes every peer and merges their localized groups into `table`.
  pub(crate) async fn finish<D, P, B>(
    &mut self,
    ctx: &mut ExecContext<D, P, B>,
    table: &mut GroupTable,
    work_mem: usize,
    group_spill: &mut Option<GroupSpillOut>,
  ) -> Result<()>
  where
    D: anydb_sql_dialect::SqlDialect,
    P: SysViewHostSpi,
    B: ExecBackend,
  {
    if self.finished {
      return Ok(());
    }
    while self.inflight > 0 {
      self.recv_one_chunk_reply(ctx).await?;
    }
    let peer_cnt = self.peer_li.len();
    let two_phase = !self.overflow && peer_cnt > 1;
    let phase1_part_cnt = if two_phase { peer_cnt } else { 0 };
    for &peer in &self.peer_li {
      let job = ParallelJob::Finish {
        job_id: self.job_id,
        part_cnt: phase1_part_cnt,
      };
      let sent_ok = ctx.race_abort(self.client.send(peer, job)).await?;
      if !sent_ok {
        self.cancel_jobs();
        return Err(Error::Invalid("parallel aggregate worker unavailable"));
      }
    }
    let phase2_id = if two_phase {
      let next_id = self.client.next_job_id();
      self.phase2_job_id = Some(next_id);
      for &peer in &self.peer_li {
        let reply = join_reply_tx(&mut self.reply_rx);
        let job = ParallelJob::Init {
          job_id: next_id,
          desc: self.desc.clone(),
          spill_dir: self.spill_dir.clone(),
          reply,
        };
        let sent_ok = ctx.race_abort(self.client.send(peer, job)).await?;
        if !sent_ok {
          self.cancel_jobs();
          return Err(Error::Invalid("parallel aggregate worker unavailable"));
        }
      }
      Some(next_id)
    } else {
      None
    };
    let mut received = vec![false; peer_cnt];
    while received.iter().any(|done| !done) {
      let reply = recv_reply_checked(
        &self.client,
        self.job_id,
        &mut self.reply_rx,
        ctx,
        "parallel aggregate reply channel closed",
        "parallel aggregate task failed",
      )
      .await?;
      match reply {
        ParallelReply::Done {
          job_id,
          worker,
          target,
          group_bytes,
          last,
        } if job_id == self.job_id => {
          let Some(slot) = self.peer_li.iter().position(|&peer| peer == worker) else {
            self.cancel_jobs();
            return Err(Error::Invalid(
              "parallel aggregate reply from unknown worker",
            ));
          };
          if received[slot] && last {
            self.cancel_jobs();
            return Err(Error::Invalid("duplicate parallel aggregate reply"));
          }
          if !group_bytes.is_empty() {
            if let Some(p2_id) = phase2_id {
              let Some(target) = target else {
                self.cancel_jobs();
                return Err(Error::Invalid(
                  "parallel aggregate missing partition target",
                ));
              };
              let Some(&peer) = self.peer_li.get(target) else {
                self.cancel_jobs();
                return Err(Error::Invalid("parallel aggregate peer is missing"));
              };
              let sent_ok = ctx
                .race_abort(self.client.send(
                  peer,
                  ParallelJob::Partial {
                    job_id: p2_id,
                    group_bytes,
                  },
                ))
                .await?;
              if !sent_ok {
                self.cancel_jobs();
                return Err(Error::Invalid("parallel aggregate worker unavailable"));
              }
            } else {
              let group_li = decode_groups(&group_bytes)?;
              self
                .merge_groups_checked(ctx, table, work_mem, group_spill, group_li)
                .await?;
            }
          }
          if last {
            received[slot] = true;
          }
        }
        _ => {
          self.cancel_jobs();
          return Err(Error::Invalid("unexpected parallel aggregate reply"));
        }
      }
    }
    if let Some(p2_id) = phase2_id {
      for &peer in &self.peer_li {
        let job = ParallelJob::Finish {
          job_id: p2_id,
          part_cnt: 0,
        };
        let sent_ok = ctx.race_abort(self.client.send(peer, job)).await?;
        if !sent_ok {
          self.cancel_jobs();
          return Err(Error::Invalid("parallel aggregate worker unavailable"));
        }
      }
      let mut final_done = vec![false; peer_cnt];
      while final_done.iter().any(|done| !done) {
        let reply = recv_reply_checked(
          &self.client,
          p2_id,
          &mut self.reply_rx,
          ctx,
          "parallel aggregate reply channel closed",
          "parallel aggregate task failed",
        )
        .await?;
        match reply {
          ParallelReply::Done {
            job_id,
            worker,
            target: _,
            group_bytes,
            last,
          } if job_id == p2_id => {
            let Some(slot) = self.peer_li.iter().position(|&peer| peer == worker) else {
              self.cancel_jobs();
              return Err(Error::Invalid(
                "parallel aggregate reply from unknown worker",
              ));
            };
            if final_done[slot] && last {
              self.cancel_jobs();
              return Err(Error::Invalid("duplicate parallel aggregate reply"));
            }
            if !group_bytes.is_empty() {
              let group_li = decode_groups(&group_bytes)?;
              self
                .merge_groups_checked(ctx, table, work_mem, group_spill, group_li)
                .await?;
            }
            if last {
              final_done[slot] = true;
            }
          }
          _ => {
            self.cancel_jobs();
            return Err(Error::Invalid("unexpected parallel aggregate reply"));
          }
        }
      }
    }
    self.finished = true;
    Ok(())
  }
  /// Merges one coordinator partial-group batch and spills it if over budget.
  async fn merge_groups_checked<D, P, B>(
    &mut self,
    ctx: &mut ExecContext<D, P, B>,
    table: &mut GroupTable,
    work_mem: usize,
    group_spill: &mut Option<GroupSpillOut>,
    group_li: GroupValueLi,
  ) -> Result<()>
  where
    D: anydb_sql_dialect::SqlDialect,
    P: SysViewHostSpi,
    B: ExecBackend,
  {
    merge_group_li(table, group_li)?;
    if table.group_li.is_empty() || (table.byte() <= work_mem && !ctx.mem_pressure().should_spill())
    {
      return Ok(());
    }
    if group_spill.is_none() {
      let Some(dir) = self.spill_dir.clone() else {
        self.cancel_jobs();
        return Err(Error::WorkMemExceeded);
      };
      let budget = work_mem.max(1);
      let manager = SpillManager::new(SpillBackend::Hio(HioSpillDevice::new(dir)), budget);
      *group_spill = Some(GroupSpillOut::new(manager, self.desc.set.clone(), budget));
    }
    let Some(out) = group_spill.as_mut() else {
      self.cancel_jobs();
      return Err(Error::CorruptSpill("parallel group spill is unavailable"));
    };
    let groups = take(&mut table.group_li);
    table.map.clear();
    table.byte = 0;
    out.append(groups, ctx).await
  }

  fn cancel_jobs(&self) {
    self.client.cancel(self.job_id);
    if let Some(p2_id) = self.phase2_job_id {
      self.client.cancel(p2_id);
    }
  }
}

impl Drop for ParallelAggRun {
  fn drop(&mut self) {
    if !self.finished {
      self.cancel_jobs();
    }
  }
}
