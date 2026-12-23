//! Single-core `!Send` per-drive read timeout and hedged quorum reconstruction helpers.

use core::{
  future::{Future, poll_fn},
  pin::Pin,
  task::Poll,
  time::Duration,
};
use std::{collections::VecDeque, time::Instant};

use anydb_spi_obj::{ObjErr, ObjResult};
use hio_exec::{Sleep, sleep, timeout, try_now_ns};

pub(crate) type BoxShardFut<'a> = Pin<Box<dyn Future<Output = ObjResult<Vec<u8>>> + 'a>>;

pub(crate) struct HedgeDriveTask<'a> {
  pub(crate) shard_idx: usize,
  pub(crate) endpoint: Box<str>,
  pub(crate) make_fut: Box<dyn FnOnce() -> BoxShardFut<'a> + 'a>,
}

#[derive(Clone, Copy)]
pub(crate) struct HedgeOpts {
  pub(crate) quorum: usize,
  pub(crate) total_slots: usize,
  pub(crate) read_timeout: Duration,
  pub(crate) hedge_delay: Duration,
  pub(crate) slow_threshold: Duration,
}

struct ActiveDrive<'a> {
  shard_idx: usize,
  endpoint: Box<str>,
  started: Instant,
  fut: BoxShardFut<'a>,
}

pub(crate) async fn read_with_timeout<T, F>(timeout_dur: Duration, fut: F) -> ObjResult<T>
where
  F: Future<Output = ObjResult<T>>,
{
  if try_now_ns().is_ok() && !timeout_dur.is_zero() {
    match timeout(timeout_dur, fut).await {
      Ok(res) => res,
      Err(_) => Err(ObjErr::Backend("drive read timeout".into())),
    }
  } else {
    fut.await
  }
}

fn launch_task<'a>(task: HedgeDriveTask<'a>, read_timeout: Duration) -> ActiveDrive<'a> {
  let make_fut = task.make_fut;
  let started = Instant::now();
  let fut: BoxShardFut<'a> = Box::pin(async move {
    let inner = make_fut();
    read_with_timeout(read_timeout, inner).await
  });
  ActiveDrive {
    shard_idx: task.shard_idx,
    endpoint: task.endpoint,
    started,
    fut,
  }
}

pub(crate) async fn read_quorum_hedged<'a>(
  opts: HedgeOpts,
  tasks: Vec<HedgeDriveTask<'a>>,
  mut on_ok: impl FnMut(&str, Instant),
  mut on_slow: impl FnMut(&str),
  mut on_err: impl FnMut(&str),
) -> Vec<Option<Vec<u8>>> {
  let mut results = vec![None; opts.total_slots];
  if opts.quorum == 0 || tasks.is_empty() {
    return results;
  }

  let mut pending = VecDeque::from(tasks);
  let mut active: Vec<ActiveDrive<'a>> = Vec::with_capacity(pending.len());
  let initial_n = opts.quorum.min(pending.len());
  for _ in 0..initial_n {
    if let Some(task) = pending.pop_front() {
      active.push(launch_task(task, opts.read_timeout));
    }
  }

  let timer_ready = try_now_ns().is_ok();
  let mut hedge_sleep: Option<Pin<Box<Sleep>>> = if !pending.is_empty() && timer_ready {
    if opts.hedge_delay.is_zero() {
      while let Some(task) = pending.pop_front() {
        active.push(launch_task(task, opts.read_timeout));
      }
      None
    } else {
      Some(Box::pin(sleep(opts.hedge_delay)))
    }
  } else {
    None
  };

  let mut ok_cnt = 0_usize;
  poll_fn(|cx| {
    loop {
      let mut launched = false;
      let mut idx = 0_usize;
      while idx < active.len() {
        let res_opt = match active[idx].fut.as_mut().poll(cx) {
          Poll::Ready(res) => Some(res),
          Poll::Pending => None,
        };
        let Some(res) = res_opt else {
          idx += 1;
          continue;
        };
        let done = active.swap_remove(idx);
        match res {
          Ok(buf) => {
            on_ok(&done.endpoint, done.started);
            if results[done.shard_idx].is_none() {
              results[done.shard_idx] = Some(buf);
              ok_cnt += 1;
            }
          }
          Err(_) => {
            if done.started.elapsed() >= opts.slow_threshold {
              on_slow(&done.endpoint);
            } else {
              on_err(&done.endpoint);
            }
            if ok_cnt < opts.quorum
              && let Some(next) = pending.pop_front()
            {
              active.push(launch_task(next, opts.read_timeout));
              launched = true;
            }
          }
        }
      }

      if ok_cnt >= opts.quorum {
        let now = Instant::now();
        for lagging in active.drain(..) {
          if now.saturating_duration_since(lagging.started) >= opts.slow_threshold {
            on_slow(&lagging.endpoint);
          }
        }
        return Poll::Ready(());
      }

      if active.is_empty() && pending.is_empty() {
        return Poll::Ready(());
      }

      if let Some(ref mut hs) = hedge_sleep
        && hs.as_mut().poll(cx).is_ready()
      {
        hedge_sleep = None;
        while let Some(next) = pending.pop_front() {
          active.push(launch_task(next, opts.read_timeout));
          launched = true;
        }
      }

      if !launched {
        return Poll::Pending;
      }
    }
  })
  .await;

  results
}
