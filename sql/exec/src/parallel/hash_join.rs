//! Cross-core parallel hash join descriptors, worker service and coordinator run.

use core::cell::RefCell;
use std::{path::PathBuf, rc::Rc};

use anydb_base::SqlType;
use anydb_expr::EvalEffect;
use anydb_kv::{KvClient, TiKvClient};
use anydb_sql_dialect::{NoSysView, PgDialect, SqlDialect};
use ihash::HashMap;

use crate::{
  chunk::DataChunk,
  context::ExecContext,
  error::{Error, Result},
  eval::SysViewHostSpi,
  operator::{HashJoinExec, JoinKind, RemoteJoinConfig},
  parallel::{
    bus::{
      JoinReplyRx, JoinReplyTx, ParallelClient, ParallelError, ParallelJob, ParallelReply,
      join_reply_channel,
    },
    plan::{SendPredicate, SendScalar, map_error},
    wire::WireChunk,
  },
  spill::{HioSpillDevice, SpillBackend, SpillManager},
};

/// Data movement strategy selected for one parallel hash join.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum JoinShuffleMode {
  /// Small build side is broadcast and probe rows are sharded by range.
  Broadcast,
  /// Build and probe rows are hash partitioned across workers.
  Partition,
}

/// One join invocation described without core-local handles.
#[derive(Debug, Clone)]
pub(crate) struct ParallelJoinDesc {
  /// Build input schema before projection.
  pub(crate) build_ty: Vec<SqlType>,
  /// Probe input schema.
  pub(crate) probe_ty: Vec<SqlType>,
  /// Build join-key expressions.
  pub(crate) build_key_li: Vec<SendScalar>,
  /// Probe join-key expressions.
  pub(crate) probe_key_li: Vec<SendScalar>,
  /// Join kind.
  pub(crate) kind: JoinKind,
  /// Declared output schema.
  pub(crate) out_ty: Vec<SqlType>,
  /// Optional non-equi residual predicate.
  pub(crate) residual: Option<SendPredicate>,
  /// Whether join-key collation is binary.
  pub(crate) collation_is_binary: bool,
  /// Per-worker build memory budget.
  pub(crate) budget: usize,
  /// Build output columns kept by the parent operator.
  pub(crate) build_out_col_li: Option<Vec<usize>>,
  /// Whether the worker must emit unmatched build rows locally.
  pub(crate) emit_unmatched_build: bool,
  /// Data movement strategy.
  pub(crate) mode: JoinShuffleMode,
  /// Statement wall-clock timestamp.
  pub(crate) now_micro: i64,
  /// Session time zone spelling.
  pub(crate) time_zone: Option<String>,
}

/// Rebuilt core-local join configuration and execution settings.
type LocalJoinInit = (RemoteJoinConfig, JoinShuffleMode, i64, Option<String>);

impl ParallelJoinDesc {
  /// Rebuilds core-local join configuration on a peer core.
  fn into_local(self) -> Result<LocalJoinInit> {
    let build_key_li = self
      .build_key_li
      .into_iter()
      .map(SendScalar::into_local)
      .collect::<Result<Vec<_>>>()?;
    let probe_key_li = self
      .probe_key_li
      .into_iter()
      .map(SendScalar::into_local)
      .collect::<Result<Vec<_>>>()?;
    let residual = self
      .residual
      .map(SendPredicate::into_local)
      .transpose()?;
    let config = RemoteJoinConfig {
      build_ty: self.build_ty,
      probe_ty: self.probe_ty,
      build_key_li,
      probe_key_li,
      kind: self.kind,
      out_ty: self.out_ty,
      residual,
      collation_is_binary: self.collation_is_binary,
      budget: self.budget,
      build_out_col_li: self.build_out_col_li,
      suppress_unmatched_build: !self.emit_unmatched_build,
    };
    Ok((config, self.mode, self.now_micro, self.time_zone))
  }
}

/// Coordinator-side handle for one parallel hash join job.
pub(crate) struct ParallelJoinRun {
  job_id: u64,
  client: Rc<ParallelClient>,
  reply_rx: JoinReplyRx,
  peer_li: Vec<usize>,
  finished: bool,
}

impl ParallelJoinRun {
  /// Starts one parallel join job on every peer core.
  pub(crate) async fn start(
    client: Rc<ParallelClient>,
    desc: ParallelJoinDesc,
    spill_dir: Option<PathBuf>,
  ) -> Option<Self> {
    if !client.is_available() {
      return None;
    }
    let job_id = client.next_job_id();
    let (reply_tx, reply_rx) = join_reply_channel();
    let peer_li: Vec<usize> = (0..client.worker_cnt())
      .filter(|&worker| worker != client.worker_idx())
      .collect();
    if peer_li.is_empty() {
      return None;
    }
    for &peer in &peer_li {
      let job = ParallelJob::JoinInit {
        job_id,
        desc: Box::new(desc.clone()),
        spill_dir: spill_dir.clone(),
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
      peer_li,
      finished: false,
    })
  }

  /// Job identifier shared by every request of this run.
  pub(crate) const fn job_id(&self) -> u64 {
    self.job_id
  }

  /// Peer worker indices participating in this run.
  pub(crate) fn peer_li(&self) -> &[usize] {
    &self.peer_li
  }

  /// Sends one request to a peer, honouring bounded queue capacity and abort.
  pub(crate) async fn send<D: SqlDialect, P: SysViewHostSpi, B: KvClient>(
    &self,
    ctx: &mut ExecContext<D, P, B>,
    peer: usize,
    job: ParallelJob,
  ) -> Result<()> {
    let sent_ok = ctx.race_abort(self.client.send(peer, job)).await?;
    if !sent_ok {
      self.client.cancel(self.job_id);
      return Err(Error::Invalid("parallel join worker unavailable"));
    }
    Ok(())
  }

  /// Waits for one reply, mapping worker failures and cancellation.
  pub(crate) async fn recv<D: SqlDialect, P: SysViewHostSpi, B: KvClient>(
    &mut self,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<ParallelReply> {
    let reply = match ctx.race_abort(self.reply_rx.recv()).await? {
      Ok(reply) => reply,
      Err(_) => {
        self.client.cancel(self.job_id);
        return Err(Error::Invalid("parallel join reply channel closed"));
      }
    };
    if let ParallelReply::Error { kind } = reply {
      self.client.cancel(self.job_id);
      return Err(join_parallel_error(kind));
    }
    Ok(reply)
  }

  /// Marks the job complete so dropping the handle does not cancel workers.
  pub(crate) fn finish(&mut self) {
    self.finished = true;
  }
}

impl Drop for ParallelJoinRun {
  fn drop(&mut self) {
    if !self.finished {
      self.client.cancel(self.job_id);
    }
  }
}

/// Maps a worker failure kind to a coordinator error.
fn join_parallel_error(kind: ParallelError) -> Error {
  match kind {
    ParallelError::Canceled => Error::Canceled,
    ParallelError::WorkMemExceeded => Error::WorkMemExceeded,
    ParallelError::RowWidth => Error::RowWidth,
    ParallelError::Invalid => Error::Invalid("parallel join task failed"),
  }
}

/// One join job owned by a SQL worker core.
pub(crate) struct WorkerJoinJob {
  join: HashJoinExec<TiKvClient>,
  now_micro: i64,
  effect: Option<Rc<RefCell<EvalEffect>>>,
  send_matched: bool,
  reply: JoinReplyTx,
}

impl Drop for WorkerJoinJob {
  fn drop(&mut self) {
    self.join.remote_release();
  }
}

/// Map of active join jobs owned by one worker core.
pub(crate) type JoinJobMap = HashMap<u64, WorkerJoinJob>;

/// Sends one worker reply with bounded backpressure.
async fn send_join_reply(reply: &JoinReplyTx, message: ParallelReply) -> Result<()> {
  reply.send(message).await.map_err(|_| Error::Canceled)
}

/// Reports a worker failure when the coordinator is still listening.
async fn send_join_error(reply: &JoinReplyTx, kind: ParallelError) {
  let _ = reply.send(ParallelReply::Error { kind }).await;
}

/// Streams all output batches of one probe chunk with bounded backpressure.
async fn drive_probe_chunk<D: SqlDialect, P: SysViewHostSpi>(
  job: &mut WorkerJoinJob,
  worker_idx: usize,
  job_id: u64,
  chunk: DataChunk,
  ctx: &mut ExecContext<D, P, TiKvClient>,
) -> Result<()> {
  job.join.remote_probe_begin(chunk, ctx).await?;
  loop {
    if job.reply.is_closed() {
      return Err(Error::Canceled);
    }
    let Some(out) = job.join.remote_probe_next(ctx).await? else {
      break;
    };
    let wire = WireChunk::encode(&out)?;
    send_join_reply(
      &job.reply,
      ParallelReply::JoinOut {
        job_id,
        worker: worker_idx,
        chunk: Some(wire),
        last: false,
      },
    )
    .await?;
  }
  send_join_reply(
    &job.reply,
    ParallelReply::JoinOut {
      job_id,
      worker: worker_idx,
      chunk: None,
      last: true,
    },
  )
  .await
}

/// Streams the sealed probe tail and broadcast match bitmap.
async fn drive_probe_finish<D: SqlDialect, P: SysViewHostSpi>(
  job: &mut WorkerJoinJob,
  worker_idx: usize,
  job_id: u64,
  ctx: &mut ExecContext<D, P, TiKvClient>,
) -> Result<()> {
  job.join.remote_probe_finish_start(ctx).await?;
  if job.send_matched {
    let bits = job.join.remote_matched_bits();
    send_join_reply(
      &job.reply,
      ParallelReply::JoinMatched { job_id, bits },
    )
    .await?;
  }
  loop {
    if job.reply.is_closed() {
      return Err(Error::Canceled);
    }
    let Some(out) = job.join.remote_probe_finish_next(ctx).await? else {
      break;
    };
    let wire = WireChunk::encode(&out)?;
    send_join_reply(
      &job.reply,
      ParallelReply::JoinOut {
        job_id,
        worker: worker_idx,
        chunk: Some(wire),
        last: false,
      },
    )
    .await?;
  }
  send_join_reply(
    &job.reply,
    ParallelReply::JoinOut {
      job_id,
      worker: worker_idx,
      chunk: None,
      last: true,
    },
  )
  .await
}

/// Handles one join protocol message on a worker core.
pub(crate) async fn handle_join_job(
  worker_idx: usize,
  jobs: &mut HashMap<u64, WorkerJoinJob>,
  ctx: &mut ExecContext<PgDialect, NoSysView, TiKvClient>,
  job: ParallelJob,
) {
  match job {
    ParallelJob::JoinInit {
      job_id,
      desc,
      spill_dir,
      reply,
    } => {
      if reply.is_closed() {
        return;
      }
      let (config, mode, now_micro, time_zone) = match (*desc).into_local() {
        Ok(local) => local,
        Err(err) => {
          send_join_error(&reply, map_error(err)).await;
          return;
        }
      };
      let budget = config.budget.max(1);
      let kind = config.kind;
      let send_matched = matches!(mode, JoinShuffleMode::Broadcast)
        && matches!(kind, JoinKind::Right | JoinKind::Full);
      let mut join = HashJoinExec::<TiKvClient>::remote_new(config);
      if let Some(dir) = spill_dir {
        let build = SpillManager::new(
          SpillBackend::Hio(HioSpillDevice::new(dir.clone())),
          budget,
        );
        let probe = SpillManager::new(SpillBackend::Hio(HioSpillDevice::new(dir)), budget);
        join.remote_set_spill(build, probe);
      }
      if let Err(err) = join.remote_begin() {
        join.remote_release();
        send_join_error(&reply, map_error(err)).await;
        return;
      }
      let effect = time_zone.map(|name| {
        let mut effect = EvalEffect::default();
        effect.set_time_zone_name(&name);
        Rc::new(RefCell::new(effect))
      });
      jobs.insert(
        job_id,
        WorkerJoinJob {
          join,
          now_micro,
          effect,
          send_matched,
          reply,
        },
      );
    }
    ParallelJob::JoinBuild { job_id, chunk } => {
      let Some(job) = jobs.get_mut(&job_id) else {
        return;
      };
      if job.reply.is_closed() {
        jobs.remove(&job_id);
        return;
      }
      let chunk = match chunk.decode() {
        Ok(chunk) => chunk,
        Err(err) => {
          if let Some(job) = jobs.remove(&job_id) {
            send_join_error(&job.reply, map_error(err)).await;
          }
          return;
        }
      };
      ctx.now_micro = job.now_micro;
      ctx.effect = job.effect.clone();
      if let Err(err) = job.join.remote_build_chunk(chunk, ctx).await
        && let Some(job) = jobs.remove(&job_id)
      {
        send_join_error(&job.reply, map_error(err)).await;
      }
    }
    ParallelJob::JoinBuildDone { job_id } => {
      let Some(job) = jobs.get_mut(&job_id) else {
        return;
      };
      if job.reply.is_closed() {
        jobs.remove(&job_id);
        return;
      }
      ctx.now_micro = job.now_micro;
      ctx.effect = job.effect.clone();
      match job.join.remote_build_finish(ctx).await {
        Ok(()) => {
          if send_join_reply(
            &job.reply,
            ParallelReply::JoinBuildDone {
              job_id,
              worker: worker_idx,
            },
          )
          .await
          .is_err()
          {
            jobs.remove(&job_id);
          }
        }
        Err(err) => {
          if let Some(job) = jobs.remove(&job_id) {
            send_join_error(&job.reply, map_error(err)).await;
          }
        }
      }
    }
    ParallelJob::JoinProbe { job_id, chunk } => {
      let Some(job) = jobs.get_mut(&job_id) else {
        return;
      };
      if job.reply.is_closed() {
        jobs.remove(&job_id);
        return;
      }
      let chunk = match chunk.decode() {
        Ok(chunk) => chunk,
        Err(err) => {
          if let Some(job) = jobs.remove(&job_id) {
            send_join_error(&job.reply, map_error(err)).await;
          }
          return;
        }
      };
      ctx.now_micro = job.now_micro;
      ctx.effect = job.effect.clone();
      let result = drive_probe_chunk(job, worker_idx, job_id, chunk, ctx).await;
      if let Err(err) = result
        && let Some(job) = jobs.remove(&job_id)
      {
        send_join_error(&job.reply, map_error(err)).await;
      }
    }
    ParallelJob::JoinProbeDone { job_id } => {
      let Some(mut job) = jobs.remove(&job_id) else {
        return;
      };
      ctx.now_micro = job.now_micro;
      ctx.effect = job.effect.clone();
      let result = drive_probe_finish(&mut job, worker_idx, job_id, ctx).await;
      if let Err(err) = result {
        send_join_error(&job.reply, map_error(err)).await;
      }
    }
    _ => {}
  }
}
