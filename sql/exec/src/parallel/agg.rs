//! Worker service and coordinator run for cross-core hash aggregation.

use std::{
  cell::RefCell,
  rc::Rc,
};

use anydb_base::TimeoutBudget;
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
    AggSpec, GroupTable, fold_chunk_for_parallel, merge_group_li, partition_chunk_rows,
  },
  chunk::DataChunk,
  context::ExecContext,
  error::{Error, Result},
  eval::SysViewHostSpi,
  parallel::{
    bus::{
      ParallelClient, ParallelError, ParallelJob, ParallelReply, ParallelWorker,
    },
    plan::{build_desc, map_error},
    wire::{WireChunk, decode_groups, encode_groups},
  },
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
  reply_rx: InboxRx<ParallelReply>,
  peer_li: Vec<usize>,
  set: Vec<usize>,
  partition_li: Vec<Vec<usize>>,
  finished: bool,
}

impl ParallelAggRun {
  /// Starts a parallel aggregate job on every peer core.
  pub(crate) async fn start(
    client: Rc<ParallelClient>,
    agg_li: &[AggSpec],
    set: &[usize],
    budget: usize,
    now_micro: i64,
    time_zone: Option<String>,
  ) -> Option<Self> {
    if !client.is_available() {
      return None;
    }
    let desc = build_desc(agg_li, set, now_micro, budget, time_zone)?;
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
        reply: reply_tx.clone(),
      };
      if !client.send(peer, job).await {
        client.cancel(job_id);
        return None;
      }
    }
    drop(reply_tx);
    Some(Self {
      job_id,
      client,
      reply_rx,
      partition_li: vec![Vec::new(); peer_li.len()],
      peer_li,
      set: set.to_vec(),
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
    partition_chunk_rows(chunk, &self.set, peer_cnt, &mut self.partition_li)?;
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
    let mut received = vec![false; peer_cnt];
    for _ in 0..peer_cnt {
      let Some(reply) = ctx.race_abort(self.reply_rx.recv()).await? else {
        self.client.cancel(self.job_id);
        return Err(Error::Invalid("parallel aggregate reply channel closed"));
      };
      match reply {
        ParallelReply::Done {
          job_id,
          worker,
          group_bytes,
        } if job_id == self.job_id => {
          let Some(slot) = self.peer_li.iter().position(|&peer| peer == worker) else {
            self.client.cancel(self.job_id);
            return Err(Error::Invalid("parallel aggregate reply from unknown worker"));
          };
          if received[slot] {
            self.client.cancel(self.job_id);
            return Err(Error::Invalid("duplicate parallel aggregate reply"));
          }
          received[slot] = true;
          let group_li = decode_groups(&group_bytes)?;
          merge_group_li(table, group_li)?;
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
    if received.iter().any(|done| !done) {
      self.client.cancel(self.job_id);
      return Err(Error::Invalid("missing parallel aggregate reply"));
    }
    self.finished = true;
    Ok(())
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
  now_micro: i64,
  effect: Option<Rc<RefCell<EvalEffect>>>,
  reply: InboxTx<ParallelReply>,
}

/// Runs the worker service of one SQL core until its queues close.
pub(crate) async fn run_worker(mut worker: ParallelWorker) {
  let mut jobs: HashMap<u64, WorkerAggJob> = HashMap::default();
  let mut ctx =
    ExecContext::<PgDialect, NoSysView, TiKvClient>::new_in(TimeoutBudget::empty());
  loop {
    let event = {
      let ParallelWorker {
        rx, cancel_rx, ..
      } = &mut worker;
      hio::select(rx.recv(), cancel_rx.recv()).await
    };
    match event {
      Either::Left(Ok(job)) => {
        handle_job(&mut worker, &mut jobs, &mut ctx, job);
      }
      Either::Left(Err(_)) => break,
      Either::Right(Some(job_id)) => {
        jobs.remove(&job_id);
      }
      Either::Right(None) => break,
    }
  }
}

/// Handles one incoming request on a worker core.
fn handle_job(
  worker: &mut ParallelWorker,
  jobs: &mut HashMap<u64, WorkerAggJob>,
  ctx: &mut ExecContext<PgDialect, NoSysView, TiKvClient>,
  job: ParallelJob,
) {
  match job {
    ParallelJob::Init {
      job_id,
      desc,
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
          agg_li,
          set,
          table,
          ..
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
      if job.table.byte() > job.budget {
        job.overflow = true;
      }
      let reply = ParallelReply::ChunkDone {
        job_id,
        overflow: job.overflow,
      };
      if job.reply.send(reply).is_err() {
        jobs.remove(&job_id);
      }
    }
    ParallelJob::Finish { job_id } => {
      let Some(job) = jobs.remove(&job_id) else {
        return;
      };
      match encode_groups(&job.table.group_li) {
        Ok(group_bytes) => {
          let _ = job.reply.send(ParallelReply::Done {
            job_id,
            worker: worker.worker_idx,
            group_bytes,
          });
        }
        Err(err) => {
          let _ = job.reply.send(ParallelReply::Error {
            kind: map_error(err),
          });
        }
      }
    }
  }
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
