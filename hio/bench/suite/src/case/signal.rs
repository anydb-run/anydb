//! Process signal delivery: `hio_signal` against `tokio::signal`.
//!
//! One round sends a signal to the current process and awaits its delivery.
//! The measured span is therefore the kernel delivery plus the runtime wake
//! path, which is exactly what a service pays before it can act on a reload or
//! shutdown request. The two rows use distinct user signals, so the process
//! handlers never overwrite each other when both libraries run in one process.

use std::{hint::black_box, rc::Rc};

use hio::{
  Runtime,
  signal::{Signal, SignalKind, SignalSet},
};
use tokio::{
  runtime::{Builder, Runtime as TokioRuntime},
  signal::unix::{SignalKind as TokioSignalKind, signal as tokio_signal},
};

use crate::{
  PresetTag, ProfileMeta, Registry, RowMeta,
  base::{SyncCase, Work},
  lib_meta::os_reactor,
  rt::hio_reactor,
};

/// Signal the `hio_signal` row sends.
const HIO_SIG: libc::c_int = libc::SIGUSR1;
/// Signal the `tokio` row sends, distinct so both handlers stay installed.
const TOKIO_SIG: libc::c_int = libc::SIGUSR2;

/// Delivers one signal to the current process.
fn send_signal(sig: libc::c_int) {
  // SAFETY: `kill` with the own pid and a valid signal number has no memory
  // contract, and a failure is a broken test host rather than a data race.
  let rc = unsafe { libc::kill(libc::getpid(), sig) };
  assert_eq!(rc, 0, "kill({sig}) failed");
}

/// `hio_signal` persistent watch on a `hio::Runtime`.
struct HioSignal {
  /// Runtime that drives the watch and its wake path.
  rt: Runtime,
}

impl HioSignal {
  /// Builds the runtime and opens nothing; `run` owns the watch for one batch.
  fn new() -> Self {
    Self {
      rt: Runtime::new().expect("hio signal runtime"),
    }
  }
}

impl SyncCase for HioSignal {
  const NAME: &'static str = "hio";

  fn run(&mut self, iter: u64) -> u64 {
    let driver = Rc::clone(self.rt.driver());
    self.rt.block_on(async move {
      let mut watch = Signal::open_supported(driver, SignalSet::from_kind(SignalKind::User1))
        .expect("hio signal watch");
      for _ in 0..iter {
        send_signal(HIO_SIG);
        black_box(watch.recv().await.expect("hio signal delivery"));
      }
      watch.close().expect("hio signal close");
    });
    iter
  }

  fn profile_meta(&self) -> Option<ProfileMeta> {
    Some(ProfileMeta::capture(
      PresetTag::default(),
      self.rt.profile(),
      self.rt.cap(),
    ))
  }
}

/// `tokio::signal` watch on a current-thread runtime.
struct TokioSignal {
  /// Runtime that drives the tokio signal driver.
  rt: TokioRuntime,
}

impl TokioSignal {
  /// Builds one current-thread runtime with every driver enabled.
  fn new() -> Self {
    Self {
      rt: Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("tokio signal runtime"),
    }
  }
}

impl SyncCase for TokioSignal {
  const NAME: &'static str = "tokio";

  fn run(&mut self, iter: u64) -> u64 {
    self.rt.block_on(async {
      // Bind the raw number so the stream follows [`TOKIO_SIG`] (`SIGUSR2`)
      // instead of a named kind that could drift from the constant.
      let mut sig =
        tokio_signal(TokioSignalKind::from_raw(TOKIO_SIG)).expect("tokio signal stream");
      for _ in 0..iter {
        send_signal(TOKIO_SIG);
        let _: () = sig.recv().await.expect("tokio signal delivery");
      }
    });
    iter
  }
}

/// Registers the signal delivery scene.
pub(crate) fn reg(reg: &mut Registry) {
  reg.set_meta(RowMeta::new(
    "hio_signal 0.1",
    "bench-signal",
    1,
    hio_reactor(),
    false,
  ));
  reg.sync("signal/recv_one", Work::Op, Vec::new(), HioSignal::new);
  reg.set_meta(RowMeta::new(
    "tokio 1.54",
    "bench-signal",
    1,
    os_reactor(),
    false,
  ));
  reg.sync("signal/recv_one", Work::Op, Vec::new(), TokioSignal::new);
  reg.set_meta(RowMeta::default());
}
