//! Node-level cross-core TSO aggregation over lock-free SPSC rings.
//!
//! Every SQL worker core keeps its local [`TsoBatcher`](super::TsoBatcher)
//! and forwards only its aggregated `(count, reply)` batch to the Infra core.
//! The Infra core owns the single persistent PD TSO stream and merges all
//! worker batches into one ordered allocation without ever sharing `!Send`
//! state across cores.

use core::time::Duration;
use std::{
  cell::RefCell,
  collections::VecDeque,
  rc::Rc,
  time::Instant,
};

use hio::{
  Either,
  chan::{
    AsyncTx, Mux,
    oneshot::{self, OneshotRx, OneshotTx},
    spsc,
  },
  select,
  sync::{AbortToken, Mutex},
  time::timeout_at,
  try_spawn_local,
};

use crate::pd::{PdClient, TsoAlloc, TsoSource};
use crate::error::{KvError, KvResult};

/// Depth of each worker-to-Infra TSO aggregation ring.
pub(crate) const TSO_MESH_RING_CAP: usize = 256;
/// Maximum time the Infra core waits for sibling cores to join one merge.
pub(crate) const TSO_MESH_COALESCE_US: u64 = 200;
/// Upper bound of one merged PD TSO batch count.
const TSO_MESH_MAX_BATCH: u64 = 0xffff_ffff;

/// One aggregated worker batch sent to the Infra core.
struct TsoMeshMsg {
  count: u32,
  reply: OneshotTx<KvResult<TsoAlloc>>,
}

/// Installer moving one worker core's TSO sender endpoint onto its thread.
pub type TsoMeshInstaller = Box<dyn FnOnce() + Send>;
/// Service starter closure run on the Infra core with its PD client.
type TsoMeshStarter = Box<dyn FnOnce(Rc<PdClient>, AbortToken) + Send>;
/// Pair of Infra service starter and SQL worker installers.
type TsoMeshEndpoints = (TsoMeshStarter, Vec<TsoMeshInstaller>);

thread_local! {
  /// Node TSO mesh endpoint installed on the current SQL worker core.
  static CURRENT_TSO_MESH: RefCell<Option<TsoMeshSource>> = const { RefCell::new(None) };
}

/// Returns the installed node TSO endpoint of the current worker core.
pub(crate) fn current_tso_mesh() -> Option<TsoMeshSource> {
  CURRENT_TSO_MESH.with(|slot| slot.borrow().clone())
}

/// Clears the current core's node TSO endpoint.
pub(crate) fn clear_tso_mesh() {
  CURRENT_TSO_MESH.with(|slot| {
    *slot.borrow_mut() = None;
  });
}

fn install_tso_mesh(source: TsoMeshSource) {
  clear_tso_mesh();
  CURRENT_TSO_MESH.with(|slot| {
    *slot.borrow_mut() = Some(source);
  });
}

/// Worker-core endpoint of the node TSO mesh.
#[derive(Clone)]
pub(crate) struct TsoMeshSource {
  tx: Rc<Mutex<AsyncTx<spsc::Ring<TsoMeshMsg>>>>,
}

impl TsoMeshSource {
  fn new(tx: AsyncTx<spsc::Ring<TsoMeshMsg>>) -> Self {
    Self {
      tx: Rc::new(Mutex::new(tx)),
    }
  }

  async fn enqueue(&self, count: u32) -> KvResult<OneshotRx<KvResult<TsoAlloc>>> {
    if count == 0 {
      return Err(KvError::RegionError("pd tso batch count is zero"));
    }
    let (reply, reply_rx) = oneshot::channel();
    let mut tx = self.tx.lock().await;
    tx
      .send(TsoMeshMsg { count, reply })
      .await
      .map_err(|_| KvError::RegionError("tso mesh closed"))?;
    Ok(reply_rx)
  }
}

impl TsoSource for TsoMeshSource {
  async fn tso_batch(&self, count: u32) -> KvResult<TsoAlloc> {
    let mut rx = self.enqueue(count).await?;
    (&mut rx)
      .await
      .map_err(|_| KvError::RegionError("tso mesh reply closed"))?
  }

  fn try_enqueue_tso_batch_oneshot(&self, count: u32) -> Option<OneshotRx<KvResult<TsoAlloc>>> {
    if count == 0 {
      return None;
    }
    let tx = self.tx.try_lock().ok()?;
    let (reply, reply_rx) = oneshot::channel();
    match tx.try_send(TsoMeshMsg { count, reply }) {
      Ok(()) => Some(reply_rx),
      Err(_) => None,
    }
  }
}

/// Infra-core service receiving every worker TSO batch over a single `Mux`.
pub(crate) struct TsoMeshService {
  mux: Mux<spsc::Ring<TsoMeshMsg>>,
  coalesce: Duration,
}

impl TsoMeshService {
  fn new(mux: Mux<spsc::Ring<TsoMeshMsg>>, worker_cnt: usize) -> Self {
    let coalesce = if worker_cnt > 1 {
      Duration::from_micros(TSO_MESH_COALESCE_US)
    } else {
      Duration::ZERO
    };
    Self { mux, coalesce }
  }

  #[cfg(test)]
  pub(crate) fn with_coalesce(mut self, coalesce: Duration) -> Self {
    self.coalesce = coalesce;
    self
  }

  /// Merges queued worker batches into ordered PD allocations until aborted.
  pub(crate) async fn run<S: TsoSource + 'static>(mut self, source: S, abort: AbortToken) {
    loop {
      let mut pending = Vec::new();
      match select(self.mux.recv_async(), abort.aborted()).await {
        Either::Left(Ok(msg)) => pending.push(msg),
        Either::Left(Err(_)) | Either::Right(()) => break,
      }
      while let Ok(msg) = self.mux.try_recv() {
        pending.push(msg);
      }
      if !self.coalesce.is_zero() && !abort.is_aborted() {
        let deadline = Instant::now() + self.coalesce;
        loop {
          match timeout_at(deadline, self.mux.recv_async()).await {
            Ok(Ok(msg)) => {
              pending.push(msg);
              while let Ok(more) = self.mux.try_recv() {
                pending.push(more);
              }
            }
            Ok(Err(_)) | Err(_) => break,
          }
          if abort.is_aborted() {
            break;
          }
        }
      }
      if abort.is_aborted() {
        break;
      }
      pending.retain(|msg| !msg.reply.is_closed());
      if pending.is_empty() {
        continue;
      }
      let mut queue: VecDeque<TsoMeshMsg> = pending.into();
      while !queue.is_empty() {
        let mut chunk = Vec::new();
        let mut total = 0_u64;
        while let Some(front) = queue.front() {
          let count = u64::from(front.count);
          if count == 0 {
            if let Some(msg) = queue.pop_front() {
              let _ = msg
                .reply
                .send(Err(KvError::RegionError("pd tso batch count is zero")));
            }
            continue;
          }
          if !chunk.is_empty() && total.saturating_add(count) > TSO_MESH_MAX_BATCH {
            break;
          }
          let Some(msg) = queue.pop_front() else {
            break;
          };
          total = total.saturating_add(count);
          chunk.push(msg);
        }
        if chunk.is_empty() {
          continue;
        }
        let count = match u32::try_from(total) {
          Ok(count) => count,
          Err(_) => {
            for msg in chunk {
              let _ = msg
                .reply
                .send(Err(KvError::RegionError("pd tso batch count overflow")));
            }
            continue;
          }
        };
        let alloc = match source.tso_batch(count).await {
          Ok(alloc) => alloc,
          Err(error) => {
            for msg in chunk {
              let _ = msg.reply.send(Err(error.duplicate()));
            }
            continue;
          }
        };
        let step = match 1_u64.checked_shl(alloc.suffix_bit) {
          Some(step) => step,
          None => {
            for msg in chunk {
              let _ = msg
                .reply
                .send(Err(KvError::RegionError("pd tso suffix overflow")));
            }
            continue;
          }
        };
        let mut prefix = 0_u64;
        for msg in chunk {
          prefix = prefix.saturating_add(u64::from(msg.count));
          let remaining = total.saturating_sub(prefix);
          let logical_end = remaining
            .checked_mul(step)
            .and_then(|delta| alloc.logical_end.checked_sub(delta));
          let result = match logical_end {
            Some(logical_end) => Ok(TsoAlloc {
              physical: alloc.physical,
              logical_end,
              suffix_bit: alloc.suffix_bit,
            }),
            None => Err(KvError::RegionError("pd tso logical underflow")),
          };
          let _ = msg.reply.send(result);
        }
      }
    }
    // Wake any sender still blocked on a full ring.
    while self.mux.try_recv().is_ok() {}
  }
}

/// Builds a node TSO mesh over `worker_cnt` SQL worker cores.
pub(crate) fn build_tso_mesh(
  worker_cnt: usize,
  ring_cap: usize,
) -> KvResult<(TsoMeshService, Vec<TsoMeshInstaller>)> {
  if worker_cnt == 0 {
    return Err(KvError::RegionError("tso mesh needs at least one worker"));
  }
  let cap = ring_cap.max(1);
  let mut mux = Mux::<spsc::Ring<TsoMeshMsg>>::new();
  let mut installers = Vec::with_capacity(worker_cnt);
  for _ in 0..worker_cnt {
    let tx = mux.bounded_async_tx(cap);
    installers.push(Box::new(move || {
      install_tso_mesh(TsoMeshSource::new(tx));
    }) as TsoMeshInstaller);
  }
  Ok((TsoMeshService::new(mux, worker_cnt), installers))
}

/// Builds a service starter closure and worker installers for the public
/// transport integration without exposing `!Send` mesh types.
pub(crate) fn build_tso_mesh_endpoints(
  worker_cnt: usize,
  ring_cap: usize,
) -> KvResult<TsoMeshEndpoints> {
  let (service, installers) = build_tso_mesh(worker_cnt, ring_cap)?;
  let starter = Box::new(move |pd: Rc<PdClient>, abort: AbortToken| {
    if let Ok(handle) = try_spawn_local(async move {
      service.run(pd, abort).await;
    }) {
      handle.detach();
    }
  });
  Ok((starter, installers))
}

/// Builds worker handles plus the service for internal single-runtime tests.
#[cfg(test)]
pub(crate) fn build_tso_mesh_test(
  worker_cnt: usize,
  ring_cap: usize,
  coalesce: Duration,
) -> KvResult<(TsoMeshService, Vec<TsoMeshSource>)> {
  if worker_cnt == 0 {
    return Err(KvError::RegionError("tso mesh needs at least one worker"));
  }
  let mut mux = Mux::<spsc::Ring<TsoMeshMsg>>::new();
  let mut sources = Vec::with_capacity(worker_cnt);
  for _ in 0..worker_cnt {
    sources.push(TsoMeshSource::new(mux.bounded_async_tx(ring_cap.max(1))));
  }
  Ok((
    TsoMeshService::new(mux, worker_cnt).with_coalesce(coalesce),
    sources,
  ))
}

#[cfg(test)]
mod tests {
  use super::*;
  use crate::{
    error::KvError,
    pd::{TsoAlloc, TsoBatcher, TsoCfg, TsoSource},
  };
  use hio::{Runtime, sync::AbortSource, try_spawn_local, yield_now};
  use std::cell::Cell;

  struct Counters {
    next: Cell<u64>,
    calls: Cell<u32>,
    total_count: Cell<u32>,
    active: Cell<u32>,
    max_active: Cell<u32>,
  }

  #[derive(Clone)]
  struct CountingTso {
    counters: Rc<Counters>,
  }

  impl TsoSource for CountingTso {
    async fn tso_batch(&self, count: u32) -> KvResult<TsoAlloc> {
      let counters = &self.counters;
      let active = counters.active.get().saturating_add(1);
      counters.active.set(active);
      if active > counters.max_active.get() {
        counters.max_active.set(active);
      }
      counters.calls.set(counters.calls.get().saturating_add(1));
      counters
        .total_count
        .set(counters.total_count.get().saturating_add(count));
      hio::yield_now().await;
      let next = counters.next.get().saturating_add(u64::from(count));
      counters.next.set(next);
      counters.active.set(counters.active.get().saturating_sub(1));
      Ok(TsoAlloc {
        physical: 100,
        logical_end: next,
        suffix_bit: 0,
      })
    }
  }

  fn counting() -> (CountingTso, Rc<Counters>) {
    let counters = Rc::new(Counters {
      next: Cell::new(0_u64),
      calls: Cell::new(0_u32),
      total_count: Cell::new(0_u32),
      active: Cell::new(0_u32),
      max_active: Cell::new(0_u32),
    });
    (
      CountingTso {
        counters: Rc::clone(&counters),
      },
      counters,
    )
  }

  #[test]
  fn tso_mesh_merges_four_cores_into_ordered_batches() -> KvResult<()> {
    let rt = Runtime::new().map_err(|_| KvError::RegionError("runtime"))?;
    rt.block_on(async {
      let (backend, counters) = counting();
      let (service, sources) = build_tso_mesh_test(4, 64, Duration::from_millis(5))?;
      let abort = AbortSource::new();
      let tok = abort.token();
      let service_task = try_spawn_local(service.run(backend, tok))
        .map_err(|_| KvError::RegionError("spawn service"))?;
      let mut task_li = Vec::new();
      let ts_li = Rc::new(RefCell::new(Vec::new()));
      for source in sources {
        let batcher = TsoBatcher::with_cfg(source, TsoCfg::default());
        for _ in 0..250 {
          let batcher = batcher.clone();
          let out = Rc::clone(&ts_li);
          task_li.push(
            try_spawn_local(async move {
              let ts = batcher.tso().await?;
              out.borrow_mut().push(ts);
              Ok::<(), KvError>(())
            })
            .map_err(|_| KvError::RegionError("spawn worker"))?,
          );
        }
      }
      for task in task_li {
        task.await.map_err(|_| KvError::RegionError("join"))??;
      }
      let all = ts_li.borrow().clone();
      assert_eq!(all.len(), 1000);
      let mut sorted = all.clone();
      sorted.sort_unstable();
      sorted.dedup();
      assert_eq!(sorted.len(), 1000, "timestamps must be unique");
      assert_eq!(counters.total_count.get(), 1000);
      assert!(counters.calls.get() <= 4, "worker batches must be merged");
      assert_eq!(counters.max_active.get(), 1, "one ordered source batch at a time");
      abort.abort();
      service_task.cancel();
      Ok(())
    })
  }

  #[test]
  fn tso_mesh_backpressure_and_cancel_are_bounded() -> KvResult<()> {
    let rt = Runtime::new().map_err(|_| KvError::RegionError("runtime"))?;
    rt.block_on(async {
      let (backend, counters) = counting();
      let (service, mut sources) = build_tso_mesh_test(2, 2, Duration::ZERO)?;
      let source = sources.remove(0);
      // Queue a cancelled batch plus one live batch before the service starts,
      // then a third sender blocks on the full two-slot ring.
      let cancelled = source.enqueue(5).await?;
      drop(cancelled);
      let mut first = source.enqueue(1).await?;
      let pending_source = source.clone();
      let pending = try_spawn_local(async move { pending_source.enqueue(2).await })
        .map_err(|_| KvError::RegionError("spawn pending"))?;
      yield_now().await;
      let abort = AbortSource::new();
      let tok = abort.token();
      let service_task = try_spawn_local(service.run(backend, tok))
        .map_err(|_| KvError::RegionError("spawn service"))?;
      let first_result = (&mut first).await.map_err(|_| KvError::RegionError("first reply"))??;
      assert_eq!(first_result.logical_end, 1);
      let mut second_rx = pending.await.map_err(|_| KvError::RegionError("join"))??;
      let second = (&mut second_rx).await.map_err(|_| KvError::RegionError("second reply"))??;
      assert_eq!(second.logical_end, 3);
      assert_eq!(
        counters.total_count.get(),
        3,
        "cancelled batch must be filtered before dispatch"
      );
      abort.abort();
      service_task.cancel();
      Ok(())
    })
  }
}
