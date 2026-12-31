//! Channel/pair helpers and `IoDriver`/`Clock`/`Drop` impls for [`MockDriver`].

use std::{cell::RefCell, rc::Rc, time::Duration};

use hio_slab::SlotKey;
use hio_trait::{Cap, Clock, IoDriver, IoResult};

use super::{MOCK_CAP, MockDriver, MockInner, MockWake, OpData, wake_all};
use crate::{
  chaos::enobufs,
  ext::{ExtChaosCfg, ExtChaosStat},
  net::{MockBufPool, MockManagedBuf, MockSock},
  wake::unregister,
};

impl MockDriver {
  /// Creates two connected loopback stream endpoints.
  pub fn tcp_pair(&self) -> IoResult<(MockSock, MockSock)> {
    let (first, second) = self.inner.borrow_mut().net.tcp_pair()?;
    Ok((
      MockSock::new(first, Rc::clone(&self.inner)),
      MockSock::new(second, Rc::clone(&self.inner)),
    ))
  }

  /// Creates two connected UDS stream endpoints.
  pub fn uds_pair(&self) -> IoResult<(MockSock, MockSock)> {
    let (first, second) = self.inner.borrow_mut().net.uds_pair();
    Ok((
      MockSock::new(first, Rc::clone(&self.inner)),
      MockSock::new(second, Rc::clone(&self.inner)),
    ))
  }

  /// Shared interior cell accessor for extended mock driver modules.
  #[inline]
  pub(crate) fn inner(&self) -> &Rc<RefCell<MockInner>> {
    &self.inner
  }

  /// Configures extended fault-injection rates (`WatchDriver`, `FsExtDriver`, `UdsHandlePassDriver`).
  pub fn set_ext_chaos(&self, cfg: ExtChaosCfg) {
    self.inner.borrow_mut().ext_cfg = cfg;
  }

  /// Returns extended chaos telemetry counters.
  pub fn ext_stat(&self) -> ExtChaosStat {
    self.inner.borrow().ext_stat
  }

  /// Runs `f` with exclusive access to the inner state.
  #[inline]
  pub(crate) fn with_inner_mut<R>(&self, f: impl FnOnce(&mut MockInner) -> R) -> R {
    f(&mut self.inner.borrow_mut())
  }

  /// Submits one operation and returns its slot key.
  #[inline]
  pub(crate) fn submit_op(&self, data: OpData, ptr: *mut u8, len: usize) -> SlotKey {
    self.inner.borrow_mut().submit(data, ptr, len)
  }

  /// Rents one managed buffer, applying the injected exhaustion fault.
  pub(super) fn alloc_managed(&self, pool: &MockBufPool) -> IoResult<MockManagedBuf> {
    let fail = {
      let mut inner = self.inner.borrow_mut();
      let pct = inner.chaos.cfg.enobufs_pct;
      inner.chaos.roll_pct(pct)
    };
    if fail {
      self.inner.borrow_mut().chaos.stat.enobufs_cnt += 1;
      return Err(enobufs());
    }
    match pool.alloc() {
      Ok(buf) => Ok(buf),
      Err(err) => {
        self.inner.borrow_mut().chaos.stat.enobufs_cnt += 1;
        Err(err)
      }
    }
  }
}

impl Clock for MockDriver {
  #[inline]
  fn now_ns(&self) -> u64 {
    self.now_ns()
  }
}

impl Drop for MockDriver {
  fn drop(&mut self) {
    let driver_id = self.inner.borrow().driver_id;
    unregister(driver_id);
  }
}

impl IoDriver for MockDriver {
  type Wake = MockWake;

  const CAP: Cap = MOCK_CAP;

  #[inline]
  fn cap(&self) -> Cap {
    self.cap.get()
  }

  fn flush_submit(&self) -> IoResult<usize> {
    Ok(self.with_inner_mut(MockInner::flush))
  }

  /// Submits what is queued, then runs one deterministic loop step.
  ///
  /// The mock never parks. It advances the virtual clock by one tick, delivers
  /// every completion that is due and returns the count, so `timeout` has no
  /// effect. All fabric state lives on the owning thread, so no external source
  /// can complete an operation between steps; a remote wake only unparks the
  /// owner, which would need a real park to observe. Real blocking would also
  /// make the run non-deterministic and break Miri. Callers that need a bounded
  /// wait must poll the completed future and drive another step, exactly like
  /// [`MockDriver::tick`] does; the mock therefore does not reproduce the
  /// blocking semantics of a kernel wait.
  fn submit_wait(&self, _timeout: Option<Duration>) -> IoResult<usize> {
    let (done_cnt, waker_li) = self.inner.borrow_mut().tick();
    wake_all(waker_li);
    Ok(done_cnt)
  }

  fn reclaim_idle(&self) {
    self.inner.borrow_mut().reclaim_now();
  }

  fn local_wake(&self) -> Self::Wake {
    let inner = self.inner.borrow();
    MockWake::new(inner.driver_id, inner.owner_thread.clone())
  }
}
