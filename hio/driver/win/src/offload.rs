//! Windows bindings over [`hio_fsblock::OffloadPool`].
//!
//! All bounded `SpscSeg` queueing, close-reservation permits, orphan cleanup
//! and bounded worker teardown live in [`hio_fsblock::OffloadPool`]; this
//! module only injects Windows worker EcoQoS and the `Send` wrapper for raw
//! `HANDLE` values kept open by the job payload.

#[cfg(feature = "fs")]
use std::os::windows::io::{AsRawHandle, OwnedHandle};
use std::rc::{Rc, Weak};

#[cfg(all(feature = "fs", feature = "test-support"))]
pub(crate) use hio_fsblock::OFFLOAD_INFLIGHT_MAX as INFLIGHT_MAX;
use hio_fsblock::OffloadPool;
#[cfg(feature = "test-support")]
use hio_fsblock::OffloadQuota;
use hio_trait::{AuxDrain, IoResult};
#[cfg(feature = "fs")]
use windows_sys::Win32::Foundation::HANDLE;

use crate::{iocp::WinDriver, topo::apply_worker_qos, wake::WinWake};

/// Loop-side offload worker instance for [`WinDriver`].
pub(crate) type Offload = OffloadPool<WinWake>;

/// Raw handle value sent to the worker beside a job.
#[cfg(feature = "fs")]
pub(crate) struct OffloadHandle(HANDLE);

// SAFETY: the value only reaches the offload worker, and every job that carries
// it also travels with a payload holding the owning handle open until the job
// completes, its orphan drops, or a detached teardown leaks that payload.
#[cfg(feature = "fs")]
unsafe impl Send for OffloadHandle {}

#[cfg(feature = "fs")]
impl OffloadHandle {
  /// Raw handle value of `handle`'s owner.
  #[inline]
  pub(crate) fn new(handle: &Rc<OwnedHandle>) -> Self {
    Self(handle.as_raw_handle())
  }

  /// Wraps a raw handle whose owner keeps it open through the job.
  #[cfg(feature = "tcp")]
  #[inline]
  pub(crate) fn from_raw(handle: HANDLE) -> Self {
    Self(handle)
  }

  /// Raw handle value handed to the worker.
  #[inline]
  pub(crate) fn raw(self) -> HANDLE {
    self.0
  }
}

fn win_worker_qos() {
  // The worker asks the process policy at spawn time: a loop that trades
  // execution speed for power, or a process that opted into EcoQoS, gets a
  // worker off the performance cores.
  // reason: EcoQoS is a best-effort kernel hint; unsupported OS versions stay on default QoS.
  let _ = apply_worker_qos();
}

impl WinDriver {
  /// Offload worker of this loop, when one was ever created.
  pub(crate) fn find_offload(&self) -> Option<Rc<Offload>> {
    self.inner().borrow().offload.clone()
  }

  /// Offload worker of this loop, created on first use.
  pub(crate) fn offload(&self) -> IoResult<Rc<Offload>> {
    if let Some(offload) = self.find_offload() {
      return Ok(offload);
    }
    let wake = self.local_wake();
    let offload = Offload::new(wake, "hio-win-fs", win_worker_qos);
    self.register_aux_drain(Rc::downgrade(&offload) as Weak<dyn AuxDrain>);
    self.inner().borrow_mut().offload = Some(offload.clone());
    Ok(offload)
  }

  /// Queues one probe job on the offload worker and cancels its future at once,
  /// so a test can hold the worker on a gate while the loop drops under it.
  #[cfg(feature = "test-support")]
  pub fn fs_offload_probe_job<O: 'static, T: Send + 'static>(
    &self,
    owner: O,
    f: impl FnOnce() -> IoResult<T> + Send + 'static,
  ) -> IoResult<()> {
    self.offload()?.probe_job(OffloadQuota::Job, owner, f)
  }
}
