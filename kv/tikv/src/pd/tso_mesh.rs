//! Node-level cross-core TSO aggregation over lock-free SPSC rings.
//!
//! Every SQL worker core keeps its local [`TsoBatcher`](super::TsoBatcher)
//! and forwards only its aggregated `(count, reply)` batch to the Infra core.
//! The Infra core owns the single persistent PD TSO stream and merges all
//! worker batches into one ordered allocation without ever sharing `!Send`
//! state across cores.

use core::time::Duration;
use std::{any::Any, cell::RefCell, collections::VecDeque, rc::Rc};

use hio::{
  Either,
  chan::{
    AsyncTx, Mux, TryRecvErr,
    oneshot::{self, OneshotRx, OneshotTx},
    spsc,
  },
  select,
  sync::{AbortToken, Mutex, TryRecvError, mpsc},
  try_spawn_local,
};

use crate::{
  error::{KvError, KvResult},
  pd::{PdClient, TsoAlloc, TsoSource},
};

/// Depth of each worker-to-Infra TSO aggregation ring.
pub(crate) const TSO_MESH_RING_CAP: usize = 256;
/// Upper bound of one merged PD TSO batch count.
const TSO_MESH_MAX_BATCH: u64 = 0xffff_ffff;
/// Default in-flight source pipeline depth for non-PD test sources.
const TSO_MESH_DEFAULT_DEPTH: usize = 2;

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
#[doc(hidden)]
pub struct TsoMeshSource {
  tx: Rc<Mutex<AsyncTx<spsc::Ring<TsoMeshMsg>>>>,
}

impl TsoMeshSource {
  fn new(tx: AsyncTx<spsc::Ring<TsoMeshMsg>>) -> Self {
    Self {
      tx: Rc::new(Mutex::new(tx)),
    }
  }

  #[doc(hidden)]
  pub async fn enqueue(&self, count: u32) -> KvResult<OneshotRx<KvResult<TsoAlloc>>> {
    if count == 0 {
      return Err(KvError::RegionError("pd tso batch count is zero"));
    }
    let (reply, reply_rx) = oneshot::channel();
    let mut tx = self.tx.lock().await;
    tx.send(TsoMeshMsg { count, reply })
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
#[doc(hidden)]
pub struct TsoMeshService {
  mux: Mux<spsc::Ring<TsoMeshMsg>>,
  pending_cap: usize,
}

impl TsoMeshService {
  fn new(mux: Mux<spsc::Ring<TsoMeshMsg>>, worker_cnt: usize, ring_cap: usize) -> Self {
    let pending_cap = worker_cnt.saturating_mul(ring_cap.max(1)).max(1);
    Self { mux, pending_cap }
  }

  #[doc(hidden)]
  pub fn with_coalesce(self, _coalesce: Duration) -> Self {
    self
  }

  /// Merges queued worker batches into ordered PD allocations until aborted.
  #[doc(hidden)]
  pub async fn run<S: TsoSource + 'static>(mut self, source: S, abort: AbortToken) {
    let depth = source_inflight_depth(&source).max(1);
    let source = Rc::new(source);
    let pending_cap = self.pending_cap.max(1);
    let mut pending = VecDeque::new();
    let mut inflight: VecDeque<SourceBatch> = VecDeque::new();
    loop {
      if abort.is_aborted() {
        break;
      }
      while let Some(result) = inflight.front_mut().and_then(|front| front.rx.try_recv()) {
        let Some(done) = inflight.pop_front() else {
          break;
        };
        complete_chunk(done.chunk, done.total, result);
      }
      while inflight.len() < depth && !pending.is_empty() {
        let Some(MergedBatch {
          chunk,
          total,
          count,
        }) = take_chunk(&mut pending)
        else {
          break;
        };
        let batch = start_source_batch(&source, count, chunk, total).await;
        inflight.push_back(batch);
      }
      if inflight.is_empty() {
        match select(self.mux.recv_async(), abort.aborted()).await {
          Either::Left(Ok(msg)) => {
            pending.push_back(msg);
            drain_mux(&mut self.mux, &mut pending, pending_cap);
          }
          Either::Left(Err(_)) | Either::Right(()) => break,
        }
        continue;
      }
      if pending.len() < pending_cap {
        let Some(front) = inflight.front_mut() else {
          continue;
        };
        let outcome = select(
          self.mux.recv_async(),
          select(abort.aborted(), front.rx.recv()),
        )
        .await;
        match outcome {
          Either::Left(Ok(msg)) => {
            pending.push_back(msg);
            drain_mux(&mut self.mux, &mut pending, pending_cap);
          }
          Either::Left(Err(_)) | Either::Right(Either::Left(())) => break,
          Either::Right(Either::Right(result)) => {
            let Some(done) = inflight.pop_front() else {
              continue;
            };
            complete_chunk(done.chunk, done.total, result.unwrap_or_else(source_closed));
          }
        }
      } else {
        let Some(front) = inflight.front_mut() else {
          continue;
        };
        match select(abort.aborted(), front.rx.recv()).await {
          Either::Left(()) => break,
          Either::Right(result) => {
            let Some(done) = inflight.pop_front() else {
              continue;
            };
            complete_chunk(done.chunk, done.total, result.unwrap_or_else(source_closed));
          }
        }
      }
    }
    // Wake any sender still blocked on a full ring.
    while self.mux.try_recv().is_ok() {}
  }
}

/// Result receiver of one pipelined source batch.
enum SourceResultRx {
  Mpsc(mpsc::Receiver<KvResult<TsoAlloc>>),
  Oneshot(OneshotRx<KvResult<TsoAlloc>>),
}

impl SourceResultRx {
  fn try_recv(&mut self) -> Option<KvResult<TsoAlloc>> {
    match self {
      Self::Mpsc(rx) => match rx.try_recv() {
        Ok(result) => Some(result),
        Err(TryRecvError::Empty) => None,
        Err(TryRecvError::Closed) => Some(Err(KvError::RegionError("tso mesh source closed"))),
      },
      Self::Oneshot(rx) => match rx.try_recv() {
        Ok(result) => Some(result),
        Err(TryRecvErr::Empty) => None,
        Err(TryRecvErr::Closed) => Some(Err(KvError::RegionError("tso mesh source closed"))),
      },
    }
  }

  async fn recv(&mut self) -> Option<KvResult<TsoAlloc>> {
    match self {
      Self::Mpsc(rx) => rx.recv().await,
      Self::Oneshot(rx) => (&mut *rx).await.ok(),
    }
  }
}

/// One merged batch currently in flight to the PD TSO source.
struct SourceBatch {
  chunk: Vec<TsoMeshMsg>,
  total: u64,
  rx: SourceResultRx,
}

/// Picks the source pipeline depth, allowing a configured PD pipeline to set it.
fn source_inflight_depth<S: TsoSource + 'static>(source: &S) -> usize {
  let any = source as &dyn Any;
  if let Some(pd) = any.downcast_ref::<Rc<PdClient>>() {
    return pd.tso_cfg().inflight_depth.max(1);
  }
  if let Some(pd) = any.downcast_ref::<PdClient>() {
    return pd.tso_cfg().inflight_depth.max(1);
  }
  TSO_MESH_DEFAULT_DEPTH
}

/// Error reported when a source channel closes before answering.
fn source_closed() -> KvResult<TsoAlloc> {
  Err(KvError::RegionError("tso mesh source closed"))
}

/// Drains ready worker batches up to the bounded pending capacity.
fn drain_mux(
  mux: &mut Mux<spsc::Ring<TsoMeshMsg>>,
  pending: &mut VecDeque<TsoMeshMsg>,
  cap: usize,
) {
  while pending.len() < cap {
    match mux.try_recv() {
      Ok(msg) => pending.push_back(msg),
      Err(_) => break,
    }
  }
}

/// One merged worker batch ready for a PD allocation.
struct MergedBatch {
  chunk: Vec<TsoMeshMsg>,
  total: u64,
  count: u32,
}

/// Removes cancelled batches and returns the next bounded merged chunk.
fn take_chunk(pending: &mut VecDeque<TsoMeshMsg>) -> Option<MergedBatch> {
  loop {
    let mut chunk = Vec::new();
    let mut total = 0_u64;
    while let Some(front) = pending.front() {
      if front.reply.is_closed() {
        pending.pop_front();
        continue;
      }
      let count = u64::from(front.count);
      if count == 0 {
        if let Some(msg) = pending.pop_front() {
          let _ = msg
            .reply
            .send(Err(KvError::RegionError("pd tso batch count is zero")));
        }
        continue;
      }
      if !chunk.is_empty() && total.saturating_add(count) > TSO_MESH_MAX_BATCH {
        break;
      }
      let Some(msg) = pending.pop_front() else {
        break;
      };
      total = total.saturating_add(count);
      chunk.push(msg);
    }
    if chunk.is_empty() {
      if pending.is_empty() {
        return None;
      }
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
    return Some(MergedBatch {
      chunk,
      total,
      count,
    });
  }
}

/// Enqueues or spawns one source batch without waiting for its completion.
async fn start_source_batch<S: TsoSource + 'static>(
  source: &Rc<S>,
  count: u32,
  chunk: Vec<TsoMeshMsg>,
  total: u64,
) -> SourceBatch {
  if let Some(rx) = source.try_enqueue_tso_batch_oneshot(count) {
    return SourceBatch {
      chunk,
      total,
      rx: SourceResultRx::Oneshot(rx),
    };
  }
  if let Some(enqueued) = source.try_enqueue_tso_batch(count) {
    let rx = match enqueued {
      Ok(rx) => SourceResultRx::Mpsc(rx),
      Err(error) => {
        let (tx, rx) = mpsc::channel(1);
        let _ = tx.try_send(Err(error));
        SourceResultRx::Mpsc(rx)
      }
    };
    return SourceBatch { chunk, total, rx };
  }
  let (tx, rx) = mpsc::channel(1);
  let task_source = Rc::clone(source);
  match try_spawn_local(async move {
    let result = task_source.tso_batch(count).await;
    let _ = tx.try_send(result);
  }) {
    Ok(handle) => {
      handle.detach();
      SourceBatch {
        chunk,
        total,
        rx: SourceResultRx::Mpsc(rx),
      }
    }
    Err(_) => {
      // Without a local executor run the request inline instead of dropping
      // the caller batch or leaving it pending forever.
      let result = source.tso_batch(count).await;
      let (fallback_tx, fallback_rx) = mpsc::channel(1);
      let _ = fallback_tx.try_send(result);
      SourceBatch {
        chunk,
        total,
        rx: SourceResultRx::Mpsc(fallback_rx),
      }
    }
  }
}

/// Splits one source allocation to its ordered worker batches.
fn complete_chunk(chunk: Vec<TsoMeshMsg>, total: u64, result: KvResult<TsoAlloc>) {
  let alloc = match result {
    Ok(alloc) => alloc,
    Err(error) => {
      for msg in chunk {
        let _ = msg.reply.send(Err(error.duplicate()));
      }
      return;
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
      return;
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
  Ok((TsoMeshService::new(mux, worker_cnt, cap), installers))
}

/// Builds a service starter closure and worker installers for the public
/// transport integration without exposing `!Send` mesh types.
pub(crate) fn build_tso_mesh_endpoints(
  worker_cnt: usize,
  ring_cap: usize,
) -> KvResult<TsoMeshEndpoints> {
  let (service, installers) = build_tso_mesh(worker_cnt, ring_cap)?;
  let starter = Box::new(move |pd: Rc<PdClient>, abort: AbortToken| {
    match try_spawn_local(async move {
      service.run(pd, abort).await;
    }) {
      Ok(handle) => handle.detach(),
      Err(_) => {
        // Without a local executor the service future drops here, closing the
        // worker rings so timestamp callers fail fast instead of blocking.
      }
    }
  });
  Ok((starter, installers))
}

/// Builds worker handles plus the service for internal single-runtime tests.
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
  let cap = ring_cap.max(1);
  for _ in 0..worker_cnt {
    sources.push(TsoMeshSource::new(mux.bounded_async_tx(cap)));
  }
  Ok((
    TsoMeshService::new(mux, worker_cnt, cap).with_coalesce(coalesce),
    sources,
  ))
}
