//! `hio_exec` adapter: the userspace scheduler driven on a virtual clock.

use std::{
  future::Future,
  pin::pin,
  rc::Rc,
  task::{Context, Poll, Waker},
  time::Duration,
};

use hio::{PlatDriver, ProfilePreset, Runtime, RuntimeBuilder};
use hio_exec::{COOP_BUDGET, CoreContext};

use crate::{
  PresetTag, ProfileMeta,
  base::{Drive, JoinDrop},
};

/// Socket busy-poll budget of the explicit NAPI comparison row, in microseconds.
const NAPI_BUSY_POLL_US: u32 = 50;

/// Reason reported when the built runtime did not end up with NAPI enabled.
const NAPI_REJECTED: &str = "NAPI unavailable or rejected";

/// One `hio_exec` core context with no operating-system driver attached.
pub struct HioCore {
  ctx: hio_exec::CoreContext,
}

impl HioCore {
  /// Creates a context whose clock starts at zero.
  pub fn new() -> Self {
    Self {
      ctx: CoreContext::new(),
    }
  }
}

impl Default for HioCore {
  fn default() -> Self {
    Self::new()
  }
}

impl Drive for HioCore {
  const NAME: &'static str = "hio";
  const VIRTUAL_SLEEP: bool = true;

  fn drive<F: Future + 'static>(&mut self, fut: F) -> F::Output {
    let _guard = self.ctx.enter();
    let mut join = pin!(hio_exec::spawn_local(fut));
    let waker = Waker::noop();
    let mut cx = Context::from_waker(waker);
    loop {
      if let Poll::Ready(out) = join.as_mut().poll(&mut cx) {
        // The suite never cancels a body and the profile aborts on panic, so
        // the error half of the join is unreachable.
        return out.unwrap();
      }
      let stat = self.ctx.drive_budget(COOP_BUDGET as usize);
      if stat.polled == 0 {
        // Nothing is ready: either a timer holds every task, or the body is
        // done. Sleeping tasks stay active, so the wheel deadline, not the
        // active count, decides whether the clock moves.
        match self.ctx.next_deadline_ns() {
          Some(deadline) => {
            self.ctx.advance_time(deadline);
          }
          None if !self.ctx.has_active() => {}
          // A registered body only waits on its own tasks and sleeps.
          None => unreachable!("bench body waits on nothing"),
        }
      }
    }
  }

  fn sleep(ns: u64) -> impl Future<Output = ()> {
    hio_exec::sleep(Duration::from_nanos(ns))
  }

  fn spawn(fut: impl Future<Output = ()> + 'static) -> impl Future<Output = ()> + 'static {
    JoinDrop {
      join: hio_exec::spawn_local(fut),
    }
  }

  fn yield_once() -> impl Future<Output = ()> {
    hio_exec::yield_now()
  }
}

/// Real OS driver-backed single-core `hio::Runtime` adapter for network and filesystem scenes.
pub struct HioRt {
  /// Runtime the case drives.
  rt: Runtime,
  /// Preset the runtime requested; reported beside the effective values.
  preset: PresetTag,
}

impl HioRt {
  /// Builds one runtime owning the platform driver (`io_uring` / `kqueue` / `IoRing`+`IOCP`).
  pub fn new() -> Self {
    Self {
      rt: Runtime::new().expect("hio Runtime"),
      preset: PresetTag::Balanced,
    }
  }

  /// Builds one runtime with an explicit tuning preset.
  pub fn with_preset(preset: ProfilePreset) -> Self {
    let rt = RuntimeBuilder::new()
      .preset(preset)
      .build()
      .expect("hio Runtime preset");
    Self {
      rt,
      preset: PresetTag::from(preset),
    }
  }

  /// Builds one runtime with NAPI busy polling explicitly requested.
  ///
  /// NAPI is opt-in and Linux-only. The builder exposes no NAPI switch, so the
  /// topology-derived profile is read from one probe runtime, turned on through
  /// [`hio::HardwareProfile::with_napi`] and used to build the final runtime. The
  /// driver registers NAPI during that build, so only the new runtime's
  /// effective profile tells whether the kernel accepted it; a rejection
  /// returns the reason instead of panicking, letting the registry record a
  /// skipped comparison row.
  ///
  /// Both runtimes are built once while the registry is assembled, never
  /// inside a timed batch.
  pub fn with_napi() -> Result<Self, &'static str> {
    if !cfg!(target_os = "linux") {
      return Err("NAPI requires Linux");
    }
    let probe = RuntimeBuilder::new()
      .build()
      .map_err(|_| "NAPI capability probe failed")?;
    let profile = probe.profile().with_napi(true, NAPI_BUSY_POLL_US);
    drop(probe);
    let rt = RuntimeBuilder::new()
      .profile(profile)
      .build()
      .map_err(|_| "NAPI runtime build failed")?;
    if !rt.profile().napi {
      return Err(NAPI_REJECTED);
    }
    Ok(Self {
      rt,
      preset: PresetTag::Balanced,
    })
  }

  /// Borrows the underlying platform driver handle.
  #[inline]
  pub fn driver(&self) -> &Rc<PlatDriver> {
    self.rt.driver()
  }

  /// Drives `fut` to completion on this core's real OS loop.
  #[inline]
  pub fn drive<F: Future>(&self, fut: F) -> F::Output {
    self.rt.block_on(fut)
  }

  /// Effective hardware profile and capabilities this runtime reported.
  #[inline]
  pub fn profile_meta(&self) -> ProfileMeta {
    ProfileMeta::capture(self.preset, self.rt.profile(), self.rt.cap())
  }
}

impl Default for HioRt {
  fn default() -> Self {
    Self::new()
  }
}
