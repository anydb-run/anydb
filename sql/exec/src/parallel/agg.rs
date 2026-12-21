//! Worker service and coordinator run for cross-core hash aggregation.

use core::mem::take;
use std::{cell::RefCell, path::PathBuf, rc::Rc};

use anydb_base::{OwnedDatum, SqlType, TimeoutBudget};
use anydb_expr::EvalEffect;
use anydb_kv::{KvClient, TiKvClient};
use anydb_sql_dialect::{NoSysView, PgDialect};
use hio::{
  Either,
  mesh::{InboxRx, InboxTx, inbox_channel},
};
use ihash::HashMap;

use crate::{
  aggregate::{
    AggSpec, GroupSpillOut, GroupTable, GroupValueLi, fold_chunk_for_parallel, group_byte,
    merge_group_li, partition_chunk_rows_sharded, partition_groups,
  },
  chunk::DataChunk,
  context::ExecContext,
  error::{Error, Result},
  eval::SysViewHostSpi,
  parallel::{
    bus::{ParallelClient, ParallelError, ParallelJob, ParallelReply, ParallelWorker},
    hash_join::{JoinJobMap, handle_join_job},
    plan::{ParallelAggDesc, map_error},
    wire::{WireChunk, decode_groups, encode_groups},
  },
  spill::{HioSpillDevice, RunFilterKind, SpillBackend, SpillManager},
};

/// Check cancellation every this many rows inside one peer batch.
const CANCEL_CHECK_INTERVAL: usize = 64;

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
  client: Rc<ParallelClient>,
  desc: ParallelAggDesc,
  reply_tx: InboxTx<ParallelReply>,
  reply_rx: InboxRx<ParallelReply>,
  peer_li: Vec<usize>,
  partition_li: Vec<Vec<usize>>,
  spill_dir: Option<PathBuf>,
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
    if !client.is_available() {
      return None;
    }
    let job_id = client.next_job_id();
    let (reply_tx, reply_rx) = inbox_channel::<ParallelReply>();
    let peer_li: Vec<usize> = (0..client.worker_cnt())
      .filter(|&worker| worker != client.worker_idx())
      .collect();
    if peer_li.is_empty() {
      return None;
    }
    for &peer in &peer_li {
      let job = ParallelJob::Init {
        job_id,
        desc: desc.clone(),
        spill_dir: spill_dir.clone(),
        reply: reply_tx.clone(),
      };
      if !client.send(peer, job).await {
        client.cancel(job_id);
        return None;
      }
    }
    Some(Self {
      job_id,
      client,
      desc,
      reply_tx,
      reply_rx,
      partition_li: vec![Vec::new(); peer_li.len()],
      peer_li,
      spill_dir,
      overflow: false,
      finished: false,
    })
  }

  /// Partitions one input batch, sends it to peers, and awaits every reply.
  pub(crate) async fn send_chunk<D, P, B>(
    &mut self,
    ctx: &mut ExecContext<D, P, B>,
    chunk: &DataChunk,
  ) -> Result<ChunkStatus>
  where
    D: anydb_sql_dialect::SqlDialect,
    P: SysViewHostSpi,
    B: KvClient,
  {
    let peer_cnt = self.peer_li.len();
    if self.partition_li.len() != peer_cnt {
      self.partition_li.resize_with(peer_cnt, Vec::new);
    }
    partition_chunk_rows_sharded(chunk, peer_cnt, &mut self.partition_li)?;
    let mut sent = 0usize;
    for slot in 0..peer_cnt {
      let rows = &self.partition_li[slot];
      if rows.is_empty() {
        continue;
      }
      let sub_chunk = chunk.select(rows)?;
      let wire_chunk = WireChunk::encode(&sub_chunk)?;
      let peer = self.peer_li[slot];
      let job = ParallelJob::Chunk {
        job_id: self.job_id,
        chunk: wire_chunk,
      };
      let sent_ok = ctx.race_abort(self.client.send(peer, job)).await?;
      if !sent_ok {
        self.client.cancel(self.job_id);
        return Err(Error::Invalid("parallel aggregate worker unavailable"));
      }
      sent = sent.saturating_add(1);
    }
    let mut overflow = false;
    for _ in 0..sent {
      let Some(reply) = ctx.race_abort(self.reply_rx.recv()).await? else {
        self.client.cancel(self.job_id);
        return Err(Error::Invalid("parallel aggregate reply channel closed"));
      };
      match reply {
        ParallelReply::ChunkDone {
          job_id,
          overflow: hit,
        } if job_id == self.job_id => {
          self.overflow |= hit;
          overflow |= hit;
        }
        ParallelReply::Error { kind, .. } => {
          self.client.cancel(self.job_id);
          return Err(parallel_error(kind));
        }
        _ => {
          self.client.cancel(self.job_id);
          return Err(Error::Invalid("unexpected parallel aggregate reply"));
        }
      }
    }
    Ok(if overflow {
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
    B: KvClient,
  {
    if self.finished {
      return Ok(());
    }
    let peer_cnt = self.peer_li.len();
    let two_phase = !self.overflow;
    for &peer in &self.peer_li {
      let job = ParallelJob::Finish {
        job_id: self.job_id,
      };
      let sent_ok = ctx.race_abort(self.client.send(peer, job)).await?;
      if !sent_ok {
        self.client.cancel(self.job_id);
        return Err(Error::Invalid("parallel aggregate worker unavailable"));
      }
    }
    if two_phase {
      for &peer in &self.peer_li {
        let job = ParallelJob::Init {
          job_id: self.job_id,
          desc: self.desc.clone(),
          spill_dir: self.spill_dir.clone(),
          reply: self.reply_tx.clone(),
        };
        let sent_ok = ctx.race_abort(self.client.send(peer, job)).await?;
        if !sent_ok {
          self.client.cancel(self.job_id);
          return Err(Error::Invalid("parallel aggregate worker unavailable"));
        }
      }
    }
    let mut received = vec![false; peer_cnt];
    let mut final_part_li: Vec<GroupValueLi> = if two_phase {
      vec![Vec::new(); peer_cnt]
    } else {
      Vec::new()
    };
    while received.iter().any(|done| !done) {
      let Some(reply) = ctx.race_abort(self.reply_rx.recv()).await? else {
        self.client.cancel(self.job_id);
        return Err(Error::Invalid("parallel aggregate reply channel closed"));
      };
      match reply {
        ParallelReply::Done {
          job_id,
          worker,
          group_bytes,
          last,
        } if job_id == self.job_id => {
          let Some(slot) = self.peer_li.iter().position(|&peer| peer == worker) else {
            self.client.cancel(self.job_id);
            return Err(Error::Invalid(
              "parallel aggregate reply from unknown worker",
            ));
          };
          if received[slot] && last {
            self.client.cancel(self.job_id);
            return Err(Error::Invalid("duplicate parallel aggregate reply"));
          }
          if !group_bytes.is_empty() {
            let group_li = decode_groups(&group_bytes)?;
            if two_phase {
              partition_groups(group_li, peer_cnt, &mut final_part_li)?;
              for target in 0..peer_cnt {
                let Some(groups) = final_part_li.get_mut(target) else {
                  continue;
                };
                if groups.is_empty() {
                  continue;
                }
                let group_bytes = encode_groups(groups)?;
                groups.clear();
                let Some(&peer) = self.peer_li.get(target) else {
                  self.client.cancel(self.job_id);
                  return Err(Error::Invalid("parallel aggregate peer is missing"));
                };
                let sent_ok = ctx
                  .race_abort(self.client.send(
                    peer,
                    ParallelJob::Partial {
                      job_id: self.job_id,
                      group_bytes,
                    },
                  ))
                  .await?;
                if !sent_ok {
                  self.client.cancel(self.job_id);
                  return Err(Error::Invalid("parallel aggregate worker unavailable"));
                }
              }
            } else {
              self
                .merge_groups_checked(ctx, table, work_mem, group_spill, group_li)
                .await?;
            }
          }
          if last {
            received[slot] = true;
          }
        }
        ParallelReply::Error { kind, .. } => {
          self.client.cancel(self.job_id);
          return Err(parallel_error(kind));
        }
        _ => {
          self.client.cancel(self.job_id);
          return Err(Error::Invalid("unexpected parallel aggregate reply"));
        }
      }
    }
    if two_phase {
      for &peer in &self.peer_li {
        let job = ParallelJob::Finish {
          job_id: self.job_id,
        };
        let sent_ok = ctx.race_abort(self.client.send(peer, job)).await?;
        if !sent_ok {
          self.client.cancel(self.job_id);
          return Err(Error::Invalid("parallel aggregate worker unavailable"));
        }
      }
      let mut final_done = vec![false; peer_cnt];
      while final_done.iter().any(|done| !done) {
        let Some(reply) = ctx.race_abort(self.reply_rx.recv()).await? else {
          self.client.cancel(self.job_id);
          return Err(Error::Invalid("parallel aggregate reply channel closed"));
        };
        match reply {
          ParallelReply::Done {
            job_id,
            worker,
            group_bytes,
            last,
          } if job_id == self.job_id => {
            let Some(slot) = self.peer_li.iter().position(|&peer| peer == worker) else {
              self.client.cancel(self.job_id);
              return Err(Error::Invalid(
                "parallel aggregate reply from unknown worker",
              ));
            };
            if final_done[slot] && last {
              self.client.cancel(self.job_id);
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
          ParallelReply::Error { kind, .. } => {
            self.client.cancel(self.job_id);
            return Err(parallel_error(kind));
          }
          _ => {
            self.client.cancel(self.job_id);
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
    B: KvClient,
  {
    merge_group_li(table, group_li)?;
    if table.group_li.is_empty()
      || (table.byte() <= work_mem && !ctx.mem_pressure().should_spill())
    {
      return Ok(());
    }
    if group_spill.is_none() {
      let Some(dir) = self.spill_dir.clone() else {
        self.client.cancel(self.job_id);
        return Err(Error::WorkMemExceeded);
      };
      let budget = work_mem.max(1);
      let manager = SpillManager::new(SpillBackend::Hio(HioSpillDevice::new(dir)), budget);
      *group_spill = Some(GroupSpillOut::new(manager, self.desc.set.clone(), budget));
    }
    let Some(out) = group_spill.as_mut() else {
      self.client.cancel(self.job_id);
      return Err(Error::CorruptSpill("parallel group spill is unavailable"));
    };
    let groups = take(&mut table.group_li);
    table.map.clear();
    table.byte = 0;
    out.append(groups, ctx).await
  }
}

impl Drop for ParallelAggRun {
  fn drop(&mut self) {
    if !self.finished {
      self.client.cancel(self.job_id);
    }
  }
}

/// One job state owned by a SQL worker core.
struct WorkerAggJob {
  agg_li: Vec<AggSpec>,
  set: Vec<usize>,
  table: GroupTable,
  budget: usize,
  overflow: bool,
  spill_dir: Option<PathBuf>,
  spill: Option<SpillManager<SpillBackend>>,
  now_micro: i64,
  effect: Option<Rc<RefCell<EvalEffect>>>,
  reply: InboxTx<ParallelReply>,
}

/// Runs the worker service of one SQL core until its queues close.
pub(crate) async fn run_worker(mut worker: ParallelWorker) {
  let mut jobs: HashMap<u64, WorkerAggJob> = HashMap::default();
  let mut join_jobs: JoinJobMap = HashMap::default();
  let mut ctx = ExecContext::<PgDialect, NoSysView, TiKvClient>::new_in(TimeoutBudget::empty());
  loop {
    let event = {
      let ParallelWorker { rx, cancel_rx, .. } = &mut worker;
      hio::select(rx.recv(), cancel_rx.recv()).await
    };
    match event {
      Either::Left(Ok(job)) => match job {
        ParallelJob::JoinInit { .. }
        | ParallelJob::JoinBuild { .. }
        | ParallelJob::JoinBuildDone { .. }
        | ParallelJob::JoinProbe { .. }
        | ParallelJob::JoinProbeDone { .. } => {
          Box::pin(handle_join_job(
            worker.worker_idx,
            &mut join_jobs,
            &mut ctx,
            job,
          ))
          .await;
        }
        job => {
          handle_job(&mut worker, &mut jobs, &mut ctx, job).await;
        }
      },
      Either::Left(Err(_)) => break,
      Either::Right(Some(job_id)) => {
        jobs.remove(&job_id);
        join_jobs.remove(&job_id);
      }
      Either::Right(None) => break,
    }
  }
}

/// Handles one incoming request on a worker core.
async fn handle_job(
  worker: &mut ParallelWorker,
  jobs: &mut HashMap<u64, WorkerAggJob>,
  ctx: &mut ExecContext<PgDialect, NoSysView, TiKvClient>,
  job: ParallelJob,
) {
  match job {
    ParallelJob::Init {
      job_id,
      desc,
      spill_dir,
      reply,
    } => {
      if reply.is_closed() {
        return;
      }
      let (agg_li, set, budget, now_micro, time_zone) = match desc.into_local() {
        Ok(local) => local,
        Err(err) => {
          let _ = reply.send(ParallelReply::Error {
            kind: map_error(err),
          });
          return;
        }
      };
      let effect = time_zone.map(|name| {
        let mut effect = EvalEffect::default();
        effect.set_time_zone_name(&name);
        Rc::new(RefCell::new(effect))
      });
      jobs.insert(
        job_id,
        WorkerAggJob {
          agg_li,
          set,
          table: GroupTable::new(),
          budget,
          overflow: false,
          spill_dir,
          spill: None,
          now_micro,
          effect,
          reply,
        },
      );
    }
    ParallelJob::Chunk { job_id, chunk } => {
      let chunk = match chunk.decode() {
        Ok(chunk) => chunk,
        Err(err) => {
          if let Some(job) = jobs.remove(&job_id) {
            let _ = job.reply.send(ParallelReply::Error {
              kind: map_error(err),
            });
          }
          return;
        }
      };
      let Some(job) = jobs.get(&job_id) else {
        return;
      };
      if job.reply.is_closed() {
        jobs.remove(&job_id);
        return;
      }
      let mut cancel_li: Vec<u64> = Vec::new();
      let result = {
        let Some(job) = jobs.get_mut(&job_id) else {
          return;
        };
        ctx.now_micro = job.now_micro;
        ctx.effect = job.effect.clone();
        let WorkerAggJob {
          agg_li, set, table, ..
        } = job;
        fold_chunk_for_parallel(agg_li, set, table, &chunk, ctx, |row| {
          if row % CANCEL_CHECK_INTERVAL == 0 {
            while let Some(cancel_id) = worker.cancel_rx.try_pop() {
              if cancel_id == job_id {
                return Err(Error::Canceled);
              }
              cancel_li.push(cancel_id);
            }
          }
          Ok(())
        })
      };
      for cancel_id in cancel_li {
        if cancel_id != job_id {
          jobs.remove(&cancel_id);
        }
      }
      if let Err(err) = result {
        if matches!(err, Error::Canceled) {
          jobs.remove(&job_id);
          return;
        }
        if let Some(job) = jobs.remove(&job_id) {
          let _ = job.reply.send(ParallelReply::Error {
            kind: map_error(err),
          });
        }
        return;
      }
      let Some(job) = jobs.get_mut(&job_id) else {
        return;
      };
      if let Err(err) = maybe_spill_table(job, ctx).await {
        if let Some(job) = jobs.remove(&job_id) {
          let _ = job.reply.send(ParallelReply::Error {
            kind: map_error(err),
          });
        }
        return;
      }
      let reply = ParallelReply::ChunkDone {
        job_id,
        overflow: job.overflow,
      };
      if job.reply.send(reply).is_err() {
        jobs.remove(&job_id);
      }
    }
    ParallelJob::Partial {
      job_id,
      group_bytes,
    } => {
      let Some(job) = jobs.get_mut(&job_id) else {
        return;
      };
      let group_li = match decode_groups(&group_bytes) {
        Ok(group_li) => group_li,
        Err(err) => {
          if let Some(job) = jobs.remove(&job_id) {
            let _ = job.reply.send(ParallelReply::Error {
              kind: map_error(err),
            });
          }
          return;
        }
      };
      if let Err(err) = merge_group_li(&mut job.table, group_li) {
        if let Some(job) = jobs.remove(&job_id) {
          let _ = job.reply.send(ParallelReply::Error {
            kind: map_error(err),
          });
        }
        return;
      }
      if let Err(err) = maybe_spill_table(job, ctx).await
        && let Some(job) = jobs.remove(&job_id)
      {
        let _ = job.reply.send(ParallelReply::Error {
          kind: map_error(err),
        });
      }
    }
    ParallelJob::Finish { job_id } => {
      let Some(mut job) = jobs.remove(&job_id) else {
        return;
      };
      if let Err(err) = send_job_groups(job_id, worker.worker_idx, &mut job, ctx).await {
        let _ = job.reply.send(ParallelReply::Error {
          kind: map_error(err),
        });
      }
    }
    _ => {}
  }
}

/// Spills the resident partial table into bounded encoded group batches.
async fn maybe_spill_table(
  job: &mut WorkerAggJob,
  ctx: &mut ExecContext<PgDialect, NoSysView, TiKvClient>,
) -> Result<()> {
  if job.table.byte() <= job.budget || job.table.group_li.is_empty() {
    return Ok(());
  }
  let Some(dir) = job.spill_dir.clone() else {
    job.overflow = true;
    return Ok(());
  };
  let budget = job.budget.max(1);
  if job.spill.is_none() {
    job.spill = Some(SpillManager::new(
      SpillBackend::Hio(HioSpillDevice::new(dir)),
      budget,
    ));
  }
  let limit_byte = (budget / 4).max(1);
  let group_li = take(&mut job.table.group_li);
  job.table.map.clear();
  job.table.byte = 0;
  let Some(manager) = job.spill.as_mut() else {
    return Err(Error::CorruptSpill("parallel spill manager is unavailable"));
  };
  let mut batch = Vec::new();
  let mut used_byte = 0_usize;
  for entry in group_li {
    used_byte = used_byte.saturating_add(group_byte(&entry.0, &entry.1));
    batch.push(entry);
    if used_byte >= limit_byte {
      flush_group_batch(manager, &mut batch, ctx).await?;
      used_byte = 0;
    }
  }
  if !batch.is_empty() {
    flush_group_batch(manager, &mut batch, ctx).await?;
  }
  Ok(())
}

/// Seals one encoded partial-group batch as a single-row spill run.
async fn flush_group_batch(
  manager: &mut SpillManager<SpillBackend>,
  batch: &mut GroupValueLi,
  ctx: &mut ExecContext<PgDialect, NoSysView, TiKvClient>,
) -> Result<()> {
  let raw = encode_groups(batch)?;
  batch.clear();
  let chunk = DataChunk::from_row_iter(
    vec![SqlType::Bytea],
    vec![vec![OwnedDatum::Bytea(raw.into())]],
  )?;
  manager
    .write_run(0, &chunk, RunFilterKind::None, ctx)
    .await?;
  Ok(())
}

/// Streams resident and spilled partial groups back to the coordinator.
async fn send_job_groups(
  job_id: u64,
  worker_idx: usize,
  job: &mut WorkerAggJob,
  ctx: &mut ExecContext<PgDialect, NoSysView, TiKvClient>,
) -> Result<()> {
  let has_spill = job.spill.is_some();
  let limit_byte = (job.budget.max(1) / 4).max(1);
  job.table.map.clear();
  job.table.byte = 0;
  let group_li = take(&mut job.table.group_li);
  let mut batch: GroupValueLi = Vec::new();
  let mut used_byte = 0_usize;
  for entry in group_li {
    used_byte = used_byte.saturating_add(group_byte(&entry.0, &entry.1));
    batch.push(entry);
    if used_byte >= limit_byte {
      let raw = encode_groups(&batch)?;
      batch.clear();
      used_byte = 0;
      if job
        .reply
        .send(ParallelReply::Done {
          job_id,
          worker: worker_idx,
          group_bytes: raw,
          last: false,
        })
        .is_err()
      {
        return Ok(());
      }
    }
  }
  if !batch.is_empty() {
    let raw = encode_groups(&batch)?;
    if job
      .reply
      .send(ParallelReply::Done {
        job_id,
        worker: worker_idx,
        group_bytes: raw,
        last: false,
      })
      .is_err()
    {
      return Ok(());
    }
  }
  if !has_spill {
    let _ = job.reply.send(ParallelReply::Done {
      job_id,
      worker: worker_idx,
      group_bytes: Vec::new(),
      last: true,
    });
    return Ok(());
  }
  let Some(mut manager) = job.spill.take() else {
    return Ok(());
  };
  let col_ty = vec![SqlType::Bytea];
  let mut reader_li = manager.part_reader_li(0, &col_ty, None, ctx).await?;
  for reader in &mut reader_li {
    while let Some(row) = reader.next_row(ctx).await? {
      let Some(OwnedDatum::Bytea(raw)) = row.into_iter().next() else {
        continue;
      };
      if job
        .reply
        .send(ParallelReply::Done {
          job_id,
          worker: worker_idx,
          group_bytes: raw.as_slice().to_vec(),
          last: false,
        })
        .is_err()
      {
        return Ok(());
      }
    }
  }
  drop(reader_li);
  let _ = job.reply.send(ParallelReply::Done {
    job_id,
    worker: worker_idx,
    group_bytes: Vec::new(),
    last: true,
  });
  Ok(())
}

/// Converts a compact worker error into a coordinator error.
pub(crate) fn parallel_error(kind: ParallelError) -> Error {
  match kind {
    ParallelError::Canceled => Error::Canceled,
    ParallelError::WorkMemExceeded => Error::WorkMemExceeded,
    ParallelError::RowWidth => Error::RowWidth,
    ParallelError::Invalid => Error::Invalid("parallel aggregate task failed"),
  }
}
