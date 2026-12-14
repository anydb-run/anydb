//! Cross-core Valkey wake mesh rendezvous shared by both topology launchers.
//!
//! The pinned PostgreSQL topology and the standalone module topology build the
//! same rendezvous rings through [`server::mesh`]; these tests prove the ring
//! exchange completes for every core, that the placement filter reproduces the
//! launcher's core selection, and that the single event-loop assembly hands
//! its module listeners a `None` mesh slot (there is no sibling core to fan
//! out to) with every other context field wired.

#![cfg(all(feature = "pg", feature = "valkey"))]

use anydb_srv::error as anydb_srv_error;
use hio::topo::allowed_cpu_li;
mod support;

use std::{cell::RefCell, error, rc::Rc, time::Duration};

use anydb_net::Shutdown;
use anydb_srv::{
  config,
  server::{ListenerHandle, ModuleCoreCtx, ModuleListener, mesh, serve_instance},
};
use clap_args::clap::Command;
use hio::{
  Runtime, spawn_local,
  time::{sleep, timeout},
  r#trait::IoDriver as _,
};

type TestResult = Result<(), Box<dyn error::Error>>;
type TestError = Box<dyn error::Error>;

/// Deadline for the whole three-core rendezvous.
const RENDEZVOUS_TIMEOUT: Duration = Duration::from_secs(5);

/// Every core of one rendezvous ring set collects all of its sibling peers.
///
/// Each core publishes its producer handle into the rings of its siblings and
/// waits for exactly `core_cnt - 1` handles on its own ring, so a completed
/// rendezvous proves the full fan-out exchange for the whole topology. Both
/// the pinned PostgreSQL launcher and the standalone module launcher call this
/// same helper.
#[test]
fn rendezvous_completes_for_every_core() -> TestResult {
  let runtime = Runtime::new()?;
  runtime.block_on(async {
    let core_cnt = 3_usize;
    let ring_li = mesh::ring_li(core_cnt);
    let stop = Shutdown::new();
    let mut outcome_li = Vec::new();
    for core_idx in 0..core_cnt {
      let ring_li = ring_li.clone();
      let stop = stop.clone();
      outcome_li.push(spawn_local(async move {
        let wake = hio::try_current_driver()
          .map(|driver| driver.local_wake())
          .ok_or_else(|| {
            Box::<dyn error::Error>::from("rendezvous core has no active hio driver")
          })?;
        let mesh = timeout(
          RENDEZVOUS_TIMEOUT,
          mesh::resolve_wake_mesh(wake, core_idx, core_cnt, &ring_li, &stop),
        )
        .await
        .map_err(|_| Box::<dyn error::Error>::from("rendezvous timed out"))?
        .map_err(Box::<dyn error::Error>::from)?;
        let _ = mesh;
        Ok::<(), Box<dyn error::Error>>(())
      }));
    }
    for outcome in outcome_li {
      outcome.await.map_err(Box::<dyn error::Error>::from)??;
    }
    Ok::<(), TestError>(())
  })?;
  Ok(())
}

/// The placement filter reproduces the pinned launcher core selection.
#[test]
fn placed_core_cnt_bounds_the_requested_topology() -> Result<(), Box<dyn error::Error>> {
  // Without a pin list the selection is the requested count clamped by the
  // machine's allowed CPU set.
  let allowed = allowed_cpu_li()?.len().max(1);
  assert_eq!(mesh::placed_core_cnt(4_096, &[])?, allowed.min(4_096));
  // The PostgreSQL launcher requests `worker_cnt + 1` cores and derives the
  // SQL ring count from the placed total, so one core always remains.
  assert!(mesh::placed_core_cnt(3, &[])?.saturating_sub(1) >= 1);
  Ok(())
}

/// Module listener capturing the context the assembly delivers.
#[derive(Default)]
struct CaptureListener {
  seen: RefCell<Vec<CapturedCtx>>,
}

/// One observed worker-core context.
struct CapturedCtx {
  node_id: u32,
  core_id: u32,
  wake_mesh_present: bool,
}

impl ModuleListener for CaptureListener {
  async fn spawn_li(&self, ctx: ModuleCoreCtx<'_>) -> anydb_srv_error::Result<Vec<ListenerHandle>> {
    self.seen.borrow_mut().push(CapturedCtx {
      node_id: ctx.node_id,
      core_id: ctx.core_id,
      wake_mesh_present: ctx.wake_mesh.is_some(),
    });
    Ok(Vec::new())
  }
}

/// Forwards to the shared capture listener; `serve_instance` clones its module.
#[derive(Clone)]
struct ForwardListener(Rc<CaptureListener>);

impl ModuleListener for ForwardListener {
  async fn spawn_li(&self, ctx: ModuleCoreCtx<'_>) -> anydb_srv_error::Result<Vec<ListenerHandle>> {
    self.0.spawn_li(ctx).await
  }
}

/// The single event-loop assembly delivers the mesh slot as `None`.
///
/// Every worker of `serve_instance` shares one event loop, so no sibling core
/// exists to fan a wake out to; the topology launcher is the component that
/// fills the slot, as the rendezvous test above proves for both launchers.
#[test]
fn single_loop_assembly_delivers_context_without_mesh() -> TestResult {
  let runtime = Runtime::new()?;
  runtime.block_on(async {
    let matches = config::configure_cmd(Command::new("anydbd")).try_get_matches_from([
      "anydbd",
      "--pg-plain-listen",
      "127.0.0.1:0",
      "--admin-listen",
      "127.0.0.1:0",
    ])?;
    let cfg = config::build_cfg(&matches, config::FileCfg::default())?;
    let (instance, cluster) = support::new_instance(cfg.engine.clone()).await?;
    let opener_cluster = cluster;
    let stop = Shutdown::new();
    let trigger = stop.clone();
    let capture = Rc::new(CaptureListener::default());
    let module = ForwardListener(Rc::clone(&capture));
    let serve = spawn_local(async move {
      let _ = serve_instance(
        cfg,
        instance,
        trigger,
        move |engine: Rc<support::MockEngine>| Ok(support::opener(engine, opener_cluster.clone())),
        support::hook,
        module,
      )
      .await;
    });
    sleep(Duration::from_millis(120)).await;
    stop.trigger();
    let _ = serve.await;
    let seen = capture.seen.borrow();
    assert!(
      !seen.is_empty(),
      "the assembly must visit the module listener"
    );
    for ctx in seen.iter() {
      assert!(
        !ctx.wake_mesh_present,
        "a single event loop has no sibling wake mesh"
      );
      assert_eq!(ctx.core_id, 0);
      assert_ne!(ctx.node_id, 0);
    }
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
