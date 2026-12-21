//! Cross-core parallel hash join descriptors, worker service and coordinator run.

use core::cell::RefCell;
use std::{path::PathBuf, rc::Rc};

use anydb_base::{SqlType, TimeoutBudget};
use anydb_expr::EvalEffect;
use anydb_kv::{KvClient, TiKvClient};
use anydb_sql_dialect::{NoSysView, PgDialect, SqlDialect};
use hio::chan::{AsyncRx, RecvErr, TryRecvErr, spsc};

use crate::{
  chunk::DataChunk,
  context::ExecContext,
  error::{Error, Result},
  eval::SysViewHostSpi,
  operator::{HashJoinExec, JoinKind, RemoteJoinConfig},
  parallel::{
    bus::{
      JoinReplyRx, JoinReplyTx, ParallelClient, ParallelError, ParallelJob, ParallelReply,
      join_reply_channel, join_reply_tx,
    },
    plan::{SendPredicate, SendScalar, map_error},
    wire::SendChunk,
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
    let mut reply_rx = join_reply_channel();
    let peer_li: Vec<usize> = (0..client.worker_cnt())
      .filter(|&worker| worker != client.worker_idx())
      .collect();
    if peer_li.is_empty() {
      return None;
    }
    for &peer in &peer_li {
      let reply = join_reply_tx(&mut reply_rx);
      let job = ParallelJob::JoinInit {
        job_id,
        desc: Box::new(desc.clone()),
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
    let reply = match ctx.race_abort(self.reply_rx.recv_async()).await? {
      Ok(reply) => reply,
      Err(RecvErr) => {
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

  /// Polls one ready reply without blocking, mapping worker failures and cancellation.
  pub(crate) fn try_recv(&mut self) -> Result<Option<ParallelReply>> {
    let reply = match self.reply_rx.try_recv() {
      Ok(reply) => reply,
      Err(TryRecvErr::Empty) => return Ok(None),
      Err(TryRecvErr::Closed) => {
        self.client.cancel(self.job_id);
        return Err(Error::Invalid("parallel join reply channel closed"));
      }
    };
    if let ParallelReply::Error { kind } = reply {
      self.client.cancel(self.job_id);
      return Err(join_parallel_error(kind));
    }
    Ok(Some(reply))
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

/// Sends one worker reply with bounded backpressure.
async fn send_join_reply(reply: &mut JoinReplyTx, message: ParallelReply) -> Result<()> {
  reply.send(message).await.map_err(|_| Error::Canceled)
}

/// Reports a worker failure when the coordinator is still listening.
async fn send_join_error(reply: &mut JoinReplyTx, kind: ParallelError) {
  let _ = reply.send(ParallelReply::Error { kind }).await;
}

/// Streams all output batches of one probe chunk with bounded backpressure.
async fn drive_probe_chunk<D: SqlDialect, P: SysViewHostSpi>(
  job: &mut WorkerJoinJob,
  worker_idx: usize,
  job_id: u64,
  chunk: DataChunk,
  hash_li: Option<Vec<Option<u64>>>,
  ctx: &mut ExecContext<D, P, TiKvClient>,
) -> Result<()> {
  job
    .join
    .remote_probe_begin_with_hash(chunk, hash_li, ctx)
    .await?;
  loop {
    if job.reply.is_closed() {
      return Err(Error::Canceled);
    }
    let Some(out) = job.join.remote_probe_next(ctx).await? else {
      break;
    };
    let send = SendChunk::from_chunk(out)?;
    send_join_reply(
      &mut job.reply,
      ParallelReply::JoinOut {
        job_id,
        worker: worker_idx,
        chunk: Some(send),
        last: false,
      },
    )
    .await?;
  }
  send_join_reply(
    &mut job.reply,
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
  loop {
    if job.reply.is_closed() {
      return Err(Error::Canceled);
    }
    let Some(out) = job.join.remote_probe_finish_next(ctx).await? else {
      break;
    };
    let send = SendChunk::from_chunk(out)?;
    send_join_reply(
      &mut job.reply,
      ParallelReply::JoinOut {
        job_id,
        worker: worker_idx,
        chunk: Some(send),
        last: false,
      },
    )
    .await?;
  }
  if job.send_matched {
    let bits = job.join.remote_matched_bits();
    send_join_reply(
      &mut job.reply,
      ParallelReply::JoinMatched { job_id, bits },
    )
    .await?;
  }
  send_join_reply(
    &mut job.reply,
    ParallelReply::JoinOut {
      job_id,
      worker: worker_idx,
      chunk: None,
      last: true,
    },
  )
  .await
}

/// Runs one parallel hash join job task on the worker core.
pub(crate) async fn run_join_job(
  worker_idx: usize,
  mut rx: AsyncRx<spsc::Seg<ParallelJob>>,
  init: ParallelJob,
) {
  let mut ctx = ExecContext::<PgDialect, NoSysView, TiKvClient>::new_in(TimeoutBudget::empty());
  let mut job: Option<WorkerJoinJob> = None;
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
      ParallelJob::JoinInit {
        job_id: _,
        desc,
        spill_dir,
        mut reply,
      } => {
        if reply.is_closed() {
          continue;
        }
        let (config, mode, now_micro, time_zone) = match (*desc).into_local() {
          Ok(local) => local,
          Err(err) => {
            send_join_error(&mut reply, map_error(err)).await;
            continue;
          }
        };
        let budget = config.budget.max(1);
        let kind = config.kind;
        let send_matched = matches!(mode, JoinShuffleMode::Broadcast)
          && kind.tracks_build_matches();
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
          send_join_error(&mut reply, map_error(err)).await;
          continue;
        }
        let effect = time_zone.map(|name| {
          let mut effect = EvalEffect::default();
          effect.set_time_zone_name(&name);
          Rc::new(RefCell::new(effect))
        });
        job = Some(WorkerJoinJob {
          join,
          now_micro,
          effect,
          send_matched,
          reply,
        });
      }
      ParallelJob::JoinBuild {
        job_id: _,
        chunk,
        hash_li,
      } => {
        let Some(current) = job.as_mut() else {
          continue;
        };
        if current.reply.is_closed() {
          job = None;
          continue;
        }
        let chunk = match chunk.into_chunk() {
          Ok(chunk) => chunk,
          Err(err) => {
            if let Some(mut current) = job.take() {
              send_join_error(&mut current.reply, map_error(err)).await;
            }
            continue;
          }
        };
        ctx.now_micro = current.now_micro;
        ctx.effect = current.effect.clone();
        if let Err(err) = current
          .join
          .remote_build_chunk_with_hash(chunk, hash_li, &mut ctx)
          .await
          && let Some(mut current) = job.take()
        {
          send_join_error(&mut current.reply, map_error(err)).await;
        }
      }
      ParallelJob::JoinBuildDone { job_id } => {
        let Some(current) = job.as_mut() else {
          continue;
        };
        if current.reply.is_closed() {
          job = None;
          continue;
        }
        ctx.now_micro = current.now_micro;
        ctx.effect = current.effect.clone();
        match current.join.remote_build_finish(&mut ctx).await {
          Ok(()) => {
            if send_join_reply(
              &mut current.reply,
              ParallelReply::JoinBuildDone {
                job_id,
                worker: worker_idx,
              },
            )
            .await
            .is_err()
            {
              job = None;
            }
          }
          Err(err) => {
            if let Some(mut current) = job.take() {
              send_join_error(&mut current.reply, map_error(err)).await;
            }
          }
        }
      }
      ParallelJob::JoinProbe {
        job_id,
        chunk,
        hash_li,
      } => {
        let Some(current) = job.as_mut() else {
          continue;
        };
        if current.reply.is_closed() {
          job = None;
          continue;
        }
        let chunk = match chunk.into_chunk() {
          Ok(chunk) => chunk,
          Err(err) => {
            if let Some(mut current) = job.take() {
              send_join_error(&mut current.reply, map_error(err)).await;
            }
            continue;
          }
        };
        ctx.now_micro = current.now_micro;
        ctx.effect = current.effect.clone();
        let result = drive_probe_chunk(current, worker_idx, job_id, chunk, hash_li, &mut ctx).await;
        if let Err(err) = result
          && let Some(mut current) = job.take()
        {
          send_join_error(&mut current.reply, map_error(err)).await;
        }
      }
      ParallelJob::JoinProbeDone { job_id } => {
        let Some(mut current) = job.take() else {
          continue;
        };
        ctx.now_micro = current.now_micro;
        ctx.effect = current.effect.clone();
        let result = drive_probe_finish(&mut current, worker_idx, job_id, &mut ctx).await;
        if let Err(err) = result {
          send_join_error(&mut current.reply, map_error(err)).await;
        }
      }
      _ => {}
    }
  }
}
