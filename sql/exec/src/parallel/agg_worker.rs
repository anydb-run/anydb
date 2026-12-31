//! Worker-side service loop for cross-core parallel hash aggregation.

use core::mem::take;
use std::{cell::RefCell, path::PathBuf, rc::Rc};

use anydb_base::{OwnedDatum, TimeoutBudget};
use anydb_expr::EvalEffect;
use anydb_spi_type::SqlType;
use anydb_sql_dialect::{NoSysView, PgDialect};

use crate::{
  aggregate::{
    AggSpec, GroupTable, GroupValueLi, fold_chunk_for_parallel, group_byte, merge_group_li,
    partition_groups,
  },
  chunk::DataChunk,
  context::{ComputeOnly, ExecContext},
  error::{Error, Result},
  parallel::{
    bus::{JoinReplyTx, ParallelJob, ParallelReply},
    plan::map_error,
    wire::{decode_groups, encode_groups},
    worker::LocalJobRx,
  },
  spill::{HioSpillDevice, RunFilterKind, SpillDiscardTracker, SpillManager},
};

/// One job state owned by a SQL worker core.
struct WorkerAggJob {
  agg_li: Vec<AggSpec>,
  set: Vec<usize>,
  table: GroupTable,
  budget: usize,
  overflow: bool,
  spill_dir: Option<PathBuf>,
  spill: Option<SpillManager<HioSpillDevice>>,
  spill_tracker: SpillDiscardTracker,
  now_micro: i64,
  effect: Option<Rc<RefCell<EvalEffect>>>,
  reply: JoinReplyTx,
}

/// Runs one aggregate job task on the worker core.
pub(crate) async fn run_agg_job(
  worker_idx: usize,
  mut rx: LocalJobRx,
  init: ParallelJob,
  spill_tracker: SpillDiscardTracker,
) {
  let mut ctx = ExecContext::<PgDialect, NoSysView, ComputeOnly>::new_in(TimeoutBudget::empty());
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
          break;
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
            break;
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
          spill_tracker: spill_tracker.clone(),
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
            break;
          }
        };
        let Some(current) = job.as_mut() else {
          continue;
        };
        if current.reply.is_closed() {
          break;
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
            break;
          }
          if let Some(mut job) = job.take() {
            let _ = job
              .reply
              .send(ParallelReply::Error {
                kind: map_error(err),
              })
              .await;
          }
          break;
        }
        let Some(current) = job.as_mut() else {
          break;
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
          break;
        }
        let reply = ParallelReply::ChunkDone {
          job_id,
          overflow: current.overflow,
        };
        if current.reply.send(reply).await.is_err() {
          break;
        }
      }
      ParallelJob::Partial {
        job_id: _,
        group_bytes,
      } => {
        let Some(current) = job.as_mut() else {
          continue;
        };
        if current.reply.is_closed() {
          break;
        }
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
            break;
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
          break;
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
          break;
        }
      }
      ParallelJob::Finish { job_id, part_cnt } => {
        let Some(mut current) = job.take() else {
          break;
        };
        if let Err(err) =
          send_job_groups(job_id, worker_idx, part_cnt, &mut current, &mut ctx).await
        {
          let _ = current
            .reply
            .send(ParallelReply::Error {
              kind: map_error(err),
            })
            .await;
        }
        break;
      }
      _ => {}
    }
  }
}

/// Spills the resident partial table into bounded encoded group batches.
async fn maybe_spill_table(
  job: &mut WorkerAggJob,
  ctx: &mut ExecContext<PgDialect, NoSysView, ComputeOnly>,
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
      HioSpillDevice::new(dir).with_discard_tracker(job.spill_tracker.clone()),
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
  manager: &mut SpillManager<HioSpillDevice>,
  batch: &mut GroupValueLi,
  ctx: &mut ExecContext<PgDialect, NoSysView, ComputeOnly>,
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

/// Streams encoded group batches for one optional target slot.
async fn send_encoded_batches(
  job_id: u64,
  worker_idx: usize,
  target: Option<usize>,
  group_li: GroupValueLi,
  limit_byte: usize,
  reply: &mut JoinReplyTx,
) -> Result<bool> {
  let mut batch: GroupValueLi = Vec::new();
  let mut used_byte = 0_usize;
  for entry in group_li {
    used_byte = used_byte.saturating_add(group_byte(&entry.0, &entry.1));
    batch.push(entry);
    if used_byte >= limit_byte {
      let raw = encode_groups(&batch)?;
      batch.clear();
      used_byte = 0;
      if reply
        .send(ParallelReply::Done {
          job_id,
          worker: worker_idx,
          target,
          group_bytes: raw,
          last: false,
        })
        .await
        .is_err()
      {
        return Ok(false);
      }
    }
  }
  if !batch.is_empty() {
    let raw = encode_groups(&batch)?;
    if reply
      .send(ParallelReply::Done {
        job_id,
        worker: worker_idx,
        target,
        group_bytes: raw,
        last: false,
      })
      .await
      .is_err()
    {
      return Ok(false);
    }
  }
  Ok(true)
}

/// Streams resident and spilled partial groups back to the coordinator.
async fn send_job_groups(
  job_id: u64,
  worker_idx: usize,
  part_cnt: usize,
  job: &mut WorkerAggJob,
  ctx: &mut ExecContext<PgDialect, NoSysView, ComputeOnly>,
) -> Result<()> {
  let has_spill = job.spill.is_some();
  let limit_byte = (job.budget.max(1) / 4).max(1);
  job.table.map.clear();
  job.table.byte = 0;
  let group_li = take(&mut job.table.group_li);
  let mut part_li: Vec<GroupValueLi> = if part_cnt > 1 {
    vec![Vec::new(); part_cnt]
  } else {
    Vec::new()
  };
  if part_cnt > 1 {
    partition_groups(group_li, part_cnt, &mut part_li)?;
    for (target, groups) in part_li.iter_mut().enumerate() {
      if groups.is_empty() {
        continue;
      }
      if !send_encoded_batches(
        job_id,
        worker_idx,
        Some(target),
        take(groups),
        limit_byte,
        &mut job.reply,
      )
      .await?
      {
        return Ok(());
      }
    }
  } else if !send_encoded_batches(
    job_id,
    worker_idx,
    None,
    group_li,
    limit_byte,
    &mut job.reply,
  )
  .await?
  {
    return Ok(());
  }
  if !has_spill {
    let _ = job
      .reply
      .send(ParallelReply::Done {
        job_id,
        worker: worker_idx,
        target: None,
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
      if part_cnt > 1 {
        let group_li = decode_groups(raw.as_slice())?;
        partition_groups(group_li, part_cnt, &mut part_li)?;
        for (target, groups) in part_li.iter_mut().enumerate() {
          if groups.is_empty() {
            continue;
          }
          if !send_encoded_batches(
            job_id,
            worker_idx,
            Some(target),
            take(groups),
            limit_byte,
            &mut job.reply,
          )
          .await?
          {
            return Ok(());
          }
        }
      } else if job
        .reply
        .send(ParallelReply::Done {
          job_id,
          worker: worker_idx,
          target: None,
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
  manager.clear();
  manager.drain_discards().await;
  let _ = job
    .reply
    .send(ParallelReply::Done {
      job_id,
      worker: worker_idx,
      target: None,
      group_bytes: Vec::new(),
      last: true,
    })
    .await;
  Ok(())
}
