//! Single-core byte budget enforcing bounded memory across concurrent snapshot streams.

use std::{cell::RefCell, pin::pin, rc::Rc};

use hio_sync::Notify;

use crate::error::{DriverErr, DriverResult};

struct SnapBudgetInner {
  max_bytes: usize,
  in_use: usize,
  committed_bytes: usize,
  waiting_admissions: usize,
  peak_bytes: usize,
  closed: bool,
}

/// Single-core byte budget enforcing bounded memory across concurrent snapshot streams.
#[derive(Clone)]
pub struct SnapBudget {
  inner: Rc<RefCell<SnapBudgetInner>>,
  chunk_notify: Rc<Notify>,
  admission_notify: Rc<Notify>,
}

impl SnapBudget {
  /// Creates a snapshot queue budget capped at `max_bytes` (clamped to at least 1 byte).
  pub fn new(max_bytes: usize) -> Self {
    Self {
      inner: Rc::new(RefCell::new(SnapBudgetInner {
        max_bytes: max_bytes.max(1),
        in_use: 0,
        committed_bytes: 0,
        waiting_admissions: 0,
        peak_bytes: 0,
        closed: false,
      })),
      chunk_notify: Rc::new(Notify::new()),
      admission_notify: Rc::new(Notify::new()),
    }
  }

  /// Configured maximum simultaneous in-flight snapshot bytes.
  pub fn max_bytes(&self) -> usize {
    self.inner.borrow().max_bytes
  }

  /// Currently reserved snapshot bytes.
  pub fn in_use(&self) -> usize {
    self.inner.borrow().in_use
  }

  /// Peak simultaneously reserved snapshot bytes observed since creation.
  pub fn peak_bytes(&self) -> usize {
    self.inner.borrow().peak_bytes
  }

  /// Closes the budget and wakes all waiting tasks.
  pub fn close(&self) {
    self.inner.borrow_mut().closed = true;
    self.chunk_notify.notify_waiter_li();
    self.admission_notify.notify_waiter_li();
  }

  async fn acquire_chunk_inner(
    &self,
    bytes: usize,
    has_admission: bool,
  ) -> DriverResult<SnapBudgetGuard> {
    if bytes == 0 {
      return Ok(SnapBudgetGuard {
        budget: self.clone(),
        held: 0,
      });
    }
    if bytes > self.max_bytes() {
      return Err(DriverErr::SnapshotBudgetExceeded);
    }
    loop {
      let wake_admission = {
        let mut st = self.inner.borrow_mut();
        if st.closed {
          return Err(DriverErr::Closed);
        }
        let blocked_by_admission = !has_admission
          && st.waiting_admissions > 0
          && (st.in_use == 0
            || st.in_use.max(st.committed_bytes).saturating_add(bytes) > st.max_bytes);
        if !blocked_by_admission && st.in_use.saturating_add(bytes) <= st.max_bytes {
          st.in_use = st.in_use.saturating_add(bytes);
          if st.in_use > st.peak_bytes {
            st.peak_bytes = st.in_use;
          }
          return Ok(SnapBudgetGuard {
            budget: self.clone(),
            held: bytes,
          });
        }
        !has_admission && st.waiting_admissions > 0 && st.in_use == 0
      };
      let mut fut = pin!(self.chunk_notify.notified());
      fut.as_mut().enable();
      if wake_admission {
        self.admission_notify.notify_waiter_li();
      }
      fut.await;
    }
  }

  /// Reserves `bytes` from the budget for an unadmitted chunk, yielding priority to queued
  /// stream admissions when headroom is contended.
  pub async fn acquire(&self, bytes: usize) -> DriverResult<SnapBudgetGuard> {
    self.acquire_chunk_inner(bytes, false).await
  }

  /// Reserves `bytes` for a chunk belonging to a stream already holding [`SnapAdmissionGuard`].
  pub async fn acquire_admitted(&self, bytes: usize) -> DriverResult<SnapBudgetGuard> {
    self.acquire_chunk_inner(bytes, true).await
  }

  /// Reserves stream-level admission headroom so concurrent multi-chunk in-memory pulls
  /// cannot deadlock waiting on partially filled queue capacity.
  pub async fn acquire_stream_admission(&self, bytes: usize) -> DriverResult<SnapAdmissionGuard> {
    if bytes == 0 {
      return Ok(SnapAdmissionGuard {
        budget: self.clone(),
        reserved: 0,
      });
    }
    if bytes > self.max_bytes() {
      return Err(DriverErr::SnapshotBudgetExceeded);
    }
    struct WaitingAdmissionGuard<'a>(&'a RefCell<SnapBudgetInner>, &'a Notify, bool);
    impl Drop for WaitingAdmissionGuard<'_> {
      fn drop(&mut self) {
        if self.2 {
          let became_zero = {
            let mut st = self.0.borrow_mut();
            st.waiting_admissions = st.waiting_admissions.saturating_sub(1);
            st.waiting_admissions == 0
          };
          if became_zero {
            self.1.notify_waiter_li();
          }
        }
      }
    }
    let mut waiting = WaitingAdmissionGuard(&self.inner, &self.chunk_notify, false);
    loop {
      {
        let mut st = waiting.0.borrow_mut();
        if st.closed {
          return Err(DriverErr::Closed);
        }
        let effective = st.committed_bytes.max(st.in_use);
        if effective.saturating_add(bytes) <= st.max_bytes {
          st.committed_bytes = st.committed_bytes.saturating_add(bytes);
          return Ok(SnapAdmissionGuard {
            budget: self.clone(),
            reserved: bytes,
          });
        }
        if !waiting.2 {
          st.waiting_admissions = st.waiting_admissions.saturating_add(1);
          waiting.2 = true;
        }
      }
      let mut fut = pin!(self.admission_notify.notified());
      fut.as_mut().enable();
      fut.await;
    }
  }

  fn release_admission(&self, bytes: usize) {
    if bytes == 0 {
      return;
    }
    {
      let mut st = self.inner.borrow_mut();
      st.committed_bytes = st.committed_bytes.saturating_sub(bytes);
    }
    self.admission_notify.notify_waiter_li();
    self.chunk_notify.notify_waiter_li();
  }

  fn release(&self, bytes: usize) {
    if bytes == 0 {
      return;
    }
    let has_waiting = {
      let mut st = self.inner.borrow_mut();
      st.in_use = st.in_use.saturating_sub(bytes);
      st.waiting_admissions > 0
    };
    if has_waiting {
      self.admission_notify.notify_waiter_li();
    }
    self.chunk_notify.notify_waiter_li();
  }
}

/// RAII guard releasing stream-level admission headroom on drop.
pub struct SnapAdmissionGuard {
  budget: SnapBudget,
  reserved: usize,
}

impl Drop for SnapAdmissionGuard {
  fn drop(&mut self) {
    if self.reserved > 0 {
      let n = self.reserved;
      self.reserved = 0;
      self.budget.release_admission(n);
    }
  }
}

/// RAII guard releasing reserved in-flight snapshot chunk bytes on drop.
pub struct SnapBudgetGuard {
  budget: SnapBudget,
  held: usize,
}

impl SnapBudgetGuard {
  /// Returns an empty guard holding zero bytes.
  pub fn empty(budget: &SnapBudget) -> Self {
    Self {
      budget: budget.clone(),
      held: 0,
    }
  }

  /// Transfers `other`'s reserved bytes into this guard.
  pub fn merge(&mut self, mut other: Self) {
    self.held = self.held.saturating_add(other.held);
    other.held = 0;
  }

  /// Releases up to `bytes` of the currently held reservation.
  pub fn release_partial(&mut self, bytes: usize) {
    let drop_n = bytes.min(self.held);
    if drop_n > 0 {
      self.held -= drop_n;
      self.budget.release(drop_n);
    }
  }
}

impl Drop for SnapBudgetGuard {
  fn drop(&mut self) {
    if self.held > 0 {
      let n = self.held;
      self.held = 0;
      self.budget.release(n);
    }
  }
}
