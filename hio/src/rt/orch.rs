//! Symmetric multi-core orchestration shared by the host and mock runtimes.

use std::{
  future::Future,
  io,
  rc::Rc,
  sync::mpsc::{SyncSender, sync_channel},
  thread::{Builder, scope},
};

use hio_exec::{CoreState, set_current_core_id};
#[cfg(feature = "mock")]
use hio_mock::{MockDriver, MockPlatform};
use hio_trait::{Cap, Clock, CoreId, CpuInfo, IoDriver, Placement, Platform, Topology};

#[cfg(feature = "mock")]
use super::builder::MockRuntimeBuilder;
#[cfg(feature = "mock")]
use super::runtime::MockRuntime;
use super::{
  PlatDriver, PlatPlatform, PlatTopo,
  builder::RuntimeBuilder,
  driver::no_numa_local_env,
  runtime::{CoreRuntime, Runtime},
};

/// Context passed to each worker closure inside [`run_each`].
pub struct CoreCtx<D: IoDriver = PlatDriver> {
  /// Dense zero-based worker index in `0..core_cnt`.
  pub core_idx: usize,
  /// Hardware topology descriptor of the pinned logical CPU.
  pub cpu: CpuInfo,
  pub(super) driver: Rc<D>,
  pub(super) core_state: CoreState,
}

impl<D: IoDriver> CoreCtx<D> {
  /// Driver owned by this core's runtime.
  #[inline]
  pub fn driver(&self) -> &Rc<D> {
    &self.driver
  }

  /// Three-state sleep-edge gate of this core's executor.
  ///
  /// Clone it into a mesh wake matrix so a producer on another core can claim a
  /// wakeup without a redundant syscall.
  #[inline]
  pub fn core_state(&self) -> &CoreState {
    &self.core_state
  }

  /// Fresh wake handle of this core's event loop.
  #[inline]
  pub fn local_wake(&self) -> D::Wake {
    self.driver.local_wake()
  }

  /// Effective capabilities of this core's driver, as [`IoDriver::cap`] reports
  /// them.
  ///
  /// A real platform driver answers with the value its runtime probe settled on
  /// after construction, while the mock and any driver whose capability was
  /// injected answer with that injected value; neither is the compile-time
  /// [`IoDriver::CAP`] promise of the type.
  #[inline]
  pub fn cap(&self) -> Cap {
    self.driver.cap()
  }
}

/// A single-core runtime that can drive one future and expose its driver.
///
/// Every flavour stores one [`CoreRuntime`], so the accessors are shared and a
/// runtime only overrides [`Self::run`] when it has to install a thread-local
/// context first.
pub(super) trait CoreRun<D: IoDriver, C: Clock + 'static> {
  /// Executor and pinning result this runtime wraps.
  fn core_runtime(&self) -> &CoreRuntime<D, C>;

  /// Driver owned by this runtime.
  #[inline]
  fn core_driver(&self) -> &Rc<D> {
    self.core_runtime().driver()
  }

  /// Three-state sleep-edge gate owned by this runtime's executor.
  #[inline]
  fn core_state(&self) -> &CoreState {
    self.core_runtime().core_state()
  }

  /// Drives `fut` to completion on the runtime thread.
  #[inline]
  fn run<F: Future>(&self, fut: F) -> F::Output {
    self.core_runtime().run(fut)
  }
}

/// Message of the shared "placement matched no CPU" failure.
const TXT_NO_CPU: &str = "no eligible CPUs for the requested core placement";

/// Builds the failure a topology probe returns when the placement cannot name
/// a single CPU. Shared by `run_each` and `Sharded::start` so both report the
/// same kind and message.
pub(crate) fn no_cpu_err() -> io::Error {
  io::Error::new(io::ErrorKind::InvalidInput, TXT_NO_CPU)
}

/// Notifies the coordinator if a worker thread unwinds before reporting startup.
struct ReadyGuard {
  tx: SyncSender<io::Result<()>>,
  sent: bool,
}

impl ReadyGuard {
  fn new(tx: SyncSender<io::Result<()>>) -> Self {
    Self { tx, sent: false }
  }

  fn finish(mut self, res: io::Result<()>) {
    self.sent = true;
    let _ = self.tx.send(res);
  }
}

impl Drop for ReadyGuard {
  fn drop(&mut self) {
    if !self.sent {
      let _ = self.tx.send(Err(io::Error::other(
        "hio worker thread panicked during startup",
      )));
    }
  }
}

/// Runs `build` + `f` over an already resolved `cpu_li`, gating worker entry
/// until every core has completed runtime construction and CPU pin verification.
#[expect(
  clippy::disallowed_methods,
  reason = "the runtime orchestrator owns the pinned core threads, so it is the one place allowed to create them"
)]
fn run_each_in_resolved<D, T, R, C, B, F, Fut, Out>(
  topo: &T,
  cpu_li: &[CpuInfo],
  build: B,
  f: F,
) -> io::Result<Vec<Out>>
where
  D: IoDriver,
  T: Topology + Sync,
  R: CoreRun<D, C>,
  C: Clock + 'static,
  B: Fn(&T, usize, &CpuInfo) -> io::Result<R> + Sync,
  F: Fn(CoreCtx<D>) -> Fut + Sync,
  Fut: Future<Output = Out>,
  Out: Send,
{
  if cpu_li.is_empty() {
    return Err(no_cpu_err());
  }

  let f_ref = &f;
  let build_ref = &build;
  scope(|s| {
    let mut handle_li = Vec::with_capacity(cpu_li.len());
    let mut ready_rx_li = Vec::with_capacity(cpu_li.len());
    let mut go_tx_li = Vec::with_capacity(cpu_li.len());
    let mut spawn_err: Option<io::Error> = None;

    for (core_idx, &cpu) in cpu_li.iter().enumerate() {
      let (ready_tx, ready_rx) = sync_channel::<io::Result<()>>(1);
      let (go_tx, go_rx) = sync_channel::<bool>(1);
      let handle = Builder::new()
        .name(format!("hio-core-{core_idx}"))
        .stack_size(hio_exec::worker_stack_byte())
        .spawn_scoped(s, move || -> io::Result<Out> {
          struct CoreIdGuard;
          impl Drop for CoreIdGuard {
            fn drop(&mut self) {
              set_current_core_id(None);
            }
          }
          set_current_core_id(Some(CoreId(u16::try_from(core_idx).unwrap_or(u16::MAX))));
          let _core_id_guard = CoreIdGuard;
          let guard = ReadyGuard::new(ready_tx);
          let rt = match build_ref(topo, core_idx, &cpu) {
            Ok(rt) => {
              guard.finish(Ok(()));
              rt
            }
            Err(err) => {
              let kind = err.kind();
              let msg = err.to_string();
              guard.finish(Err(io::Error::new(kind, msg)));
              return Err(err);
            }
          };
          match go_rx.recv() {
            Ok(true) => {
              let ctx = CoreCtx {
                core_idx,
                cpu,
                driver: Rc::clone(rt.core_driver()),
                core_state: rt.core_state().clone(),
              };
              Ok(rt.run(f_ref(ctx)))
            }
            Ok(false) | Err(_) => Err(io::Error::other(
              "aborted due to sibling core startup failure",
            )),
          }
        });
      match handle {
        Ok(jh) => {
          handle_li.push(jh);
          ready_rx_li.push(ready_rx);
          go_tx_li.push(go_tx);
        }
        Err(err) => {
          if spawn_err.is_none() {
            spawn_err = Some(err);
          }
          break;
        }
      }
    }

    let mut startup_err = spawn_err;
    for ready_rx in ready_rx_li {
      match ready_rx.recv() {
        Ok(Ok(())) => {}
        Ok(Err(err)) => {
          if startup_err.is_none() {
            startup_err = Some(err);
          }
        }
        Err(_) => {
          if startup_err.is_none() {
            startup_err = Some(io::Error::other(
              "hio worker thread panicked during startup",
            ));
          }
        }
      }
    }

    let allow_run = startup_err.is_none();
    for go_tx in go_tx_li {
      let _ = go_tx.send(allow_run);
    }

    let mut out = Vec::with_capacity(handle_li.len());
    for jh in handle_li {
      match jh.join() {
        Ok(res) => out.push(res),
        Err(_) => out.push(Err(io::Error::other("hio worker thread panicked"))),
      }
    }

    if let Some(err) = startup_err {
      return Err(err);
    }
    let mut final_out = Vec::with_capacity(out.len());
    for res in out {
      final_out.push(res?);
    }
    Ok(final_out)
  })
}

/// Shared symmetric orchestration over one platform's topology.
///
/// The caller probes the topology once; the same snapshot selects the cores and
/// shapes every worker's driver, so a build never re-probes hardware.
fn run_each_in<P, R, C, B, F, Fut, T>(
  topo: &P::Topo,
  core_cnt: usize,
  place: Placement,
  build: B,
  f: F,
) -> io::Result<Vec<T>>
where
  P: Platform,
  P::Topo: Sync,
  R: CoreRun<P::Driver, C>,
  C: Clock + 'static,
  B: Fn(&P::Topo, usize, &CpuInfo) -> io::Result<R> + Sync,
  F: Fn(CoreCtx<P::Driver>) -> Fut + Sync,
  Fut: Future<Output = T>,
  T: Send,
{
  let cpu_li = topo
    .resolve_core_li(core_cnt, &place)
    .map_err(io::Error::from)?;
  run_each_in_resolved::<P::Driver, P::Topo, R, C, B, F, Fut, T>(topo, &cpu_li, build, f)
}

/// Spawns pinned worker threads for an already resolved `cpu_li` on `topo`.
///
/// Callers that compute a single ordered CPU plan before allocating channels
/// or mailboxes pass that exact slice here so worker threads, core indices, and
/// cross-core routing match one-to-one.
pub fn run_each_resolved<C, F, Fut, T>(
  topo: &PlatTopo,
  cpu_li: &[CpuInfo],
  configure: C,
  f: F,
) -> io::Result<Vec<T>>
where
  C: Fn(usize, &CpuInfo, RuntimeBuilder) -> RuntimeBuilder + Sync,
  F: Fn(CoreCtx) -> Fut + Sync,
  Fut: Future<Output = T>,
  T: Send,
{
  let numa_local = !no_numa_local_env();
  run_each_in_resolved::<PlatDriver, PlatTopo, Runtime, _, _, _, _, _>(
    topo,
    cpu_li,
    |topo, core_idx, cpu| {
      let builder = RuntimeBuilder::new().pin_cpu(cpu.id).numa_local(numa_local);
      configure(core_idx, cpu, builder).build_with_topo(topo)
    },
    f,
  )
}

/// Spawns `core_cnt` unpinned worker threads running `f` on each core's runtime.
///
/// Intended for tools and tests that need multi-core reactors without
/// requesting hard OS CPU pinning.
pub fn run_each_unpinned_with<C, F, Fut, T>(
  core_cnt: usize,
  configure: C,
  f: F,
) -> io::Result<Vec<T>>
where
  C: Fn(usize, &CpuInfo, RuntimeBuilder) -> RuntimeBuilder + Sync,
  F: Fn(CoreCtx) -> Fut + Sync,
  Fut: Future<Output = T>,
  T: Send,
{
  if core_cnt == 0 {
    return Err(no_cpu_err());
  }
  let topo = PlatPlatform::probe_topo()?;
  let allowed = topo.allowed_cpu_li();
  let Some(&base_cpu) = allowed.first() else {
    return Err(no_cpu_err());
  };
  let cpu_li: Vec<CpuInfo> = (0..core_cnt)
    .map(|idx| allowed.get(idx).copied().unwrap_or(base_cpu))
    .collect();
  run_each_in_resolved::<PlatDriver, PlatTopo, Runtime, _, _, _, _, _>(
    &topo,
    &cpu_li,
    |topo, core_idx, cpu| {
      let builder = RuntimeBuilder::new();
      configure(core_idx, cpu, builder).build_with_topo(topo)
    },
    f,
  )
}

/// Spawns `core_cnt` pinned worker threads, running `f` symmetrically on each core's runtime.
pub fn run_each<F, Fut, T>(core_cnt: usize, place: Placement, f: F) -> io::Result<Vec<T>>
where
  F: Fn(CoreCtx) -> Fut + Sync,
  Fut: Future<Output = T>,
  T: Send,
{
  let topo = PlatPlatform::probe_topo()?;
  run_each_with_topo(&topo, core_cnt, place, f)
}

/// Spawns `core_cnt` pinned worker threads, letting `configure` tune each core's
/// [`RuntimeBuilder`] from its zero-based `core_idx` and [`CpuInfo`] before running `f`.
pub fn run_each_with<C, F, Fut, T>(
  core_cnt: usize,
  place: Placement,
  configure: C,
  f: F,
) -> io::Result<Vec<T>>
where
  C: Fn(usize, &CpuInfo, RuntimeBuilder) -> RuntimeBuilder + Sync,
  F: Fn(CoreCtx) -> Fut + Sync,
  Fut: Future<Output = T>,
  T: Send,
{
  let topo = PlatPlatform::probe_topo()?;
  let numa_local = !no_numa_local_env();
  run_each_in::<PlatPlatform, Runtime, _, _, _, _, _>(
    &topo,
    core_cnt,
    place,
    |topo, core_idx, cpu| {
      let builder = RuntimeBuilder::new().pin_cpu(cpu.id).numa_local(numa_local);
      configure(core_idx, cpu, builder).build_with_topo(topo)
    },
    f,
  )
}

/// Runs [`run_each`] over an already probed topology.
pub(crate) fn run_each_with_topo<F, Fut, T>(
  topo: &PlatTopo,
  core_cnt: usize,
  place: Placement,
  f: F,
) -> io::Result<Vec<T>>
where
  F: Fn(CoreCtx) -> Fut + Sync,
  Fut: Future<Output = T>,
  T: Send,
{
  let numa_local = !no_numa_local_env();
  run_each_in::<PlatPlatform, Runtime, _, _, _, _, _>(
    topo,
    core_cnt,
    place,
    |topo, _core_idx, cpu| {
      RuntimeBuilder::new()
        .pin_cpu(cpu.id)
        .numa_local(numa_local)
        .build_with_topo(topo)
    },
    f,
  )
}

#[cfg(feature = "mock")]
/// Symmetric multi-core orchestration over a caller-supplied [`Topology`].
pub fn run_each_mock_with_topo<Top, C, F, Fut, Out>(
  topo: &Top,
  core_cnt: usize,
  place: Placement,
  configure: C,
  f: F,
) -> io::Result<Vec<Out>>
where
  Top: Topology + Sync,
  C: Fn(usize, &CpuInfo, MockRuntimeBuilder) -> MockRuntimeBuilder + Sync,
  F: Fn(CoreCtx<MockDriver>) -> Fut + Sync,
  Fut: Future<Output = Out>,
  Out: Send,
{
  let cpu_li = topo
    .resolve_core_li(core_cnt, &place)
    .map_err(io::Error::from)?;
  run_each_in_resolved::<MockDriver, Top, MockRuntime, _, _, _, _, _>(
    topo,
    &cpu_li,
    |topo, core_idx, cpu| {
      let builder = MockRuntimeBuilder::new().pin_cpu(cpu.id);
      configure(core_idx, cpu, builder).build_with_topo(topo)
    },
    f,
  )
}

#[cfg(feature = "mock")]
/// Symmetric multi-core orchestration over the deterministic mock topology.
///
/// Mirrors [`run_each`] without touching the operating-system scheduler, so the
/// same symmetric shape runs under Miri.
pub fn run_each_mock<F, Fut, T>(core_cnt: usize, place: Placement, f: F) -> io::Result<Vec<T>>
where
  F: Fn(CoreCtx<MockDriver>) -> Fut + Sync,
  Fut: Future<Output = T>,
  T: Send,
{
  let topo = MockPlatform::probe_topo()?;
  run_each_in::<MockPlatform, MockRuntime, _, _, _, _, _>(
    &topo,
    core_cnt,
    place,
    |topo, _core_idx, cpu| {
      MockRuntimeBuilder::new()
        .pin_cpu(cpu.id)
        .build_with_topo(topo)
    },
    f,
  )
}
