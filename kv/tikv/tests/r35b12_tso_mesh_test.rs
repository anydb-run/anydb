//! TSO mesh batching, backpressure and cancellation tests migrated from inline module.

use std::{cell::{Cell, RefCell}, rc::Rc, time::Duration};

use anydb_kv::{KvError, KvResult, TiKvTransport, TsoAlloc, TsoBatcher, TsoCfg, TsoSource};
use hio::{Runtime, sync::AbortSource, try_spawn_local, yield_now};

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
    let (service, sources) =
      TiKvTransport::build_tso_mesh_for_test(4, 64, Duration::from_millis(5))?;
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
    assert!(
      counters.calls.get() <= 16,
      "worker batches must still be merged: calls={}",
      counters.calls.get()
    );
    assert!(
      counters.max_active.get() <= 2,
      "source pipeline depth must stay bounded: max_active={}",
      counters.max_active.get()
    );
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
    let (service, mut sources) = TiKvTransport::build_tso_mesh_for_test(2, 2, Duration::ZERO)?;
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
    let first_result = (&mut first)
      .await
      .map_err(|_| KvError::RegionError("first reply"))??;
    assert_eq!(first_result.logical_end, 1);
    let mut second_rx = pending.await.map_err(|_| KvError::RegionError("join"))??;
    let second = (&mut second_rx)
      .await
      .map_err(|_| KvError::RegionError("second reply"))??;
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
