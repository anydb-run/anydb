//! Worker service and coordinator run for cross-core hash aggregation.

use core::mem::take;
use std::{cell::RefCell, path::PathBuf, rc::Rc};

use anydb_base::{OwnedDatum, SqlType, TimeoutBudget};
use anydb_expr::EvalEffect;
use anydb_kv_spi::KvStore;
use anydb_sql_dialect::{NoSysView, PgDialect};
use hio_chan::{AsyncRx, RecvErr, spsc};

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
    ParallelNoKv,
    bus::{
      JoinReplyRx, JoinReplyTx, ParallelClient, ParallelError, ParallelJob, ParallelReply,
      join_reply_channel, join_reply_tx,
    },
    plan::{ParallelAggDesc, map_error},
    wire::{SendChunk, decode_groups, encode_groups},
  },
  spill::{HioSpillDevice, RunFilterKind, SpillBackend, SpillManager},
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
  client: Rc<ParallelClient>,
  desc: ParallelAggDesc,
  reply_rx: JoinReplyRx,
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
    let mut reply_rx = join_reply_channel();
    let peer_li: Vec<usize> = (0..client.worker_cnt())
      .filter(|&worker| worker != client.worker_idx())
      .collect();
    if peer_li.is_empty() {
      return None;
    }
    for &peer in &peer_li {
      let reply = join_reply_tx(&mut reply_rx);
      let job = ParallelJob::Init {
        job_id,
        desc: desc.clone(),
        spill_dir: spill_dir.clone(),
        reply,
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
    B: KvStore,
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
      sent = sent.saturating_add(1);
    }
    let mut overflow = false;
    for _ in 0..sent {
      let reply = match ctx.race_abort(self.reply_rx.recv_async()).await? {
        Ok(reply) => reply,
        Err(RecvErr) => {
          self.client.cancel(self.job_id);
          return Err(Error::Invalid("parallel aggregate reply channel closed"));
        }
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
    B: KvStore,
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
        let reply = join_reply_tx(&mut self.reply_rx);
        let job = ParallelJob::Init {
          job_id: self.job_id,
          desc: self.desc.clone(),
          spill_dir: self.spill_dir.clone(),
          reply,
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
      let reply = match ctx.race_abort(self.reply_rx.recv_async()).await? {
        Ok(reply) => reply,
        Err(RecvErr) => {
          self.client.cancel(self.job_id);
          return Err(Error::Invalid("parallel aggregate reply channel closed"));
        }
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
        let reply = match ctx.race_abort(self.reply_rx.recv_async()).await? {
          Ok(reply) => reply,
          Err(RecvErr) => {
            self.client.cancel(self.job_id);
            return Err(Error::Invalid("parallel aggregate reply channel closed"));
          }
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
    B: KvStore,
  {
    merge_group_li(table, group_li)?;
    if table.group_li.is_empty() || (table.byte() <= work_mem && !ctx.mem_pressure().should_spill())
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
  reply: JoinReplyTx,
}

/// Same-core job mailbox receiver owned by one spawned job task.
type LocalJobRx = AsyncRx<spsc::Seg<ParallelJob>>;

/// Runs one aggregate job task on the worker core.
pub(crate) async fn run_agg_job(worker_idx: usize, mut rx: LocalJobRx, init: ParallelJob) {
  let mut ctx = ExecContext::<PgDialect, NoSysView, ParallelNoKv>::new_in(TimeoutBudget::empty());
  let mut job: Option<WorkerAggJob> = None;
  let mut next = Some(init);
  loop {
    let message = match next.take() {
      Some(message) => message,
      None => match rx.recv().await {
        Ok(message) => message,
        Err(_) => break,
      },
    };
    match message {
      ParallelJob::Init {
        job_id: _,
        desc,
        spill_dir,
        reply,
      } => {
        if reply.is_closed() {
          continue;
        }
        let (agg_li, set, budget, now_micro, time_zone) = match desc.into_local() {
          Ok(local) => local,
          Err(err) => {
            let mut reply = reply;
            let _ = reply
              .send(ParallelReply::Error {
                kind: map_error(err),
              })
              .await;
            continue;
          }
        };
        let effect = time_zone.map(|name| {
          let mut effect = EvalEffect::default();
          effect.set_time_zone_name(&name);
          Rc::new(RefCell::new(effect))
        });
        job = Some(WorkerAggJob {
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
        });
      }
      ParallelJob::Chunk { job_id, chunk } => {
        let chunk = match chunk.into_chunk() {
          Ok(chunk) => chunk,
          Err(err) => {
            if let Some(mut job) = job.take() {
              let _ = job
                .reply
                .send(ParallelReply::Error {
                  kind: map_error(err),
                })
                .await;
            }
            continue;
          }
        };
        let Some(current) = job.as_mut() else {
          continue;
        };
        if current.reply.is_closed() {
          job = None;
          continue;
        }
        let result = {
          let WorkerAggJob {
            agg_li,
            set,
            table,
            now_micro,
            effect,
            ..
          } = current;
          ctx.now_micro = *now_micro;
          ctx.effect = effect.clone();
          fold_chunk_for_parallel(agg_li, set, table, &chunk, &ctx, |_| Ok(()))
        };
        if let Err(err) = result {
          if matches!(err, Error::Canceled) {
            job = None;
            continue;
          }
          if let Some(mut job) = job.take() {
            let _ = job
              .reply
              .send(ParallelReply::Error {
                kind: map_error(err),
              })
              .await;
          }
          continue;
        }
        let Some(current) = job.as_mut() else {
          continue;
        };
        if let Err(err) = maybe_spill_table(current, &mut ctx).await {
          if let Some(mut job) = job.take() {
            let _ = job
              .reply
              .send(ParallelReply::Error {
                kind: map_error(err),
              })
              .await;
          }
          continue;
        }
        let reply = ParallelReply::ChunkDone {
          job_id,
          overflow: current.overflow,
        };
        if current.reply.send(reply).await.is_err() {
          job = None;
        }
      }
      ParallelJob::Partial {
        job_id: _,
        group_bytes,
      } => {
        let Some(current) = job.as_mut() else {
          continue;
        };
        let group_li = match decode_groups(&group_bytes) {
          Ok(group_li) => group_li,
          Err(err) => {
            if let Some(mut job) = job.take() {
              let _ = job
                .reply
                .send(ParallelReply::Error {
                  kind: map_error(err),
                })
                .await;
            }
            continue;
          }
        };
        if let Err(err) = merge_group_li(&mut current.table, group_li) {
          if let Some(mut job) = job.take() {
            let _ = job
              .reply
              .send(ParallelReply::Error {
                kind: map_error(err),
              })
              .await;
          }
          continue;
        }
        if let Err(err) = maybe_spill_table(current, &mut ctx).await
          && let Some(mut job) = job.take()
        {
          let _ = job
            .reply
            .send(ParallelReply::Error {
              kind: map_error(err),
            })
            .await;
        }
      }
      ParallelJob::Finish { job_id } => {
        let Some(mut current) = job.take() else {
          continue;
        };
        if let Err(err) = send_job_groups(job_id, worker_idx, &mut current, &mut ctx).await {
          let _ = current
            .reply
            .send(ParallelReply::Error {
              kind: map_error(err),
            })
            .await;
        }
      }
      _ => {}
    }
  }
}

/// Spills the resident partial table into bounded encoded group batches.
async fn maybe_spill_table(
  job: &mut WorkerAggJob,
  ctx: &mut ExecContext<PgDialect, NoSysView, ParallelNoKv>,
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
  ctx: &mut ExecContext<PgDialect, NoSysView, ParallelNoKv>,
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
  ctx: &mut ExecContext<PgDialect, NoSysView, ParallelNoKv>,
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
        .await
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
      .await
      .is_err()
    {
      return Ok(());
    }
  }
  if !has_spill {
    let _ = job
      .reply
      .send(ParallelReply::Done {
        job_id,
        worker: worker_idx,
        group_bytes: Vec::new(),
        last: true,
      })
      .await;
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
        .await
        .is_err()
      {
        return Ok(());
      }
    }
  }
  drop(reader_li);
  let _ = job
    .reply
    .send(ParallelReply::Done {
      job_id,
      worker: worker_idx,
      group_bytes: Vec::new(),
      last: true,
    })
    .await;
  Ok(())
}

/// Converts a compact worker error into a coordinator error.
pub(crate) use crate::parallel::bus::run_worker;

pub(crate) fn parallel_error(kind: ParallelError) -> Error {
  match kind {
    ParallelError::Canceled => Error::Canceled,
    ParallelError::WorkMemExceeded => Error::WorkMemExceeded,
    ParallelError::RowWidth => Error::RowWidth,
    ParallelError::Invalid => Error::Invalid("parallel aggregate task failed"),
  }
}
