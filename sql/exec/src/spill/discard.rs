// Asynchronous discard tracking and open-file cancellation guards for spill devices.

struct SpillDiscardInner {
  pending: Cell<usize>,
  err_cnt: Cell<u64>,
  done: Notify,
}

/// Tracks in-flight async file-unlink tasks spawned by [`HioSpillDevice::discard`].
#[derive(Clone)]
pub struct SpillDiscardTracker {
  inner: Rc<SpillDiscardInner>,
}

impl SpillDiscardTracker {
  pub(crate) fn new() -> Self {
    Self {
      inner: Rc::new(SpillDiscardInner {
        pending: Cell::new(0),
        err_cnt: Cell::new(0),
        done: Notify::new(),
      }),
    }
  }

  /// Number of in-flight asynchronous close/unlink discard tasks.
  #[inline]
  pub fn pending_cnt(&self) -> usize {
    self.inner.pending.get()
  }

  /// Number of asynchronous close or unlink errors observed by this tracker.
  #[inline]
  pub fn err_cnt(&self) -> u64 {
    self.inner.err_cnt.get()
  }

  fn record_err(&self) {
    self
      .inner
      .err_cnt
      .set(self.inner.err_cnt.get().saturating_add(1));
  }

  fn enter(&self) -> SpillDiscardGuard {
    self
      .inner
      .pending
      .set(self.inner.pending.get().saturating_add(1));
    SpillDiscardGuard {
      inner: Rc::clone(&self.inner),
    }
  }

  /// Waits until every in-flight asynchronous discard task completes.
  pub async fn wait_empty(&self) {
    while self.inner.pending.get() > 0 {
      let mut fut = pin!(self.inner.done.notified());
      if fut.as_mut().enable() {
        continue;
      }
      if self.inner.pending.get() == 0 {
        break;
      }
      fut.await;
    }
  }
}

struct SpillDiscardGuard {
  inner: Rc<SpillDiscardInner>,
}

impl Drop for SpillDiscardGuard {
  fn drop(&mut self) {
    let next = self.inner.pending.get().saturating_sub(1);
    self.inner.pending.set(next);
    if next == 0 {
      self.inner.done.notify_waiter_li();
    }
  }
}

struct BorrowedFileGuard<'a> {
  device: &'a HioSpillDevice,
  id: u64,
  file: Option<Rc<dyn ActiveFile>>,
}

impl BorrowedFileGuard<'_> {
  async fn finish(mut self) -> Result<()> {
    if let Some(file) = self.file.take() {
      let is_cached = self
        .device
        .file_map
        .borrow()
        .get(&self.id)
        .is_some_and(|cached| Rc::ptr_eq(cached, &file));
      if !is_cached && Rc::strong_count(&file) == 1 {
        file.close().await?;
        self
          .device
          .close_cnt
          .set(self.device.close_cnt.get().saturating_add(1));
      }
    }
    Ok(())
  }
}

impl Drop for BorrowedFileGuard<'_> {
  fn drop(&mut self) {
    if let Some(file) = self.file.take() {
      let is_cached = self
        .device
        .file_map
        .borrow()
        .get(&self.id)
        .is_some_and(|cached| Rc::ptr_eq(cached, &file));
      if !is_cached && Rc::strong_count(&file) == 1 {
        let tracker = self.device.discard_tracker.clone();
        let guard = tracker.enter();
        if let Err(err) = try_spawn_local(async move {
          let _guard = guard;
          if let Err(close_err) = file.close().await {
            tracker.record_err();
            warn!("spill file close failed after cancelled read: {close_err}");
          }
        }) {
          warn!("spill cancelled read close spawn failed: {err}");
        }
      }
    }
  }
}

struct WriteOpenFileGuard {
  file: Option<Rc<dyn ActiveFile>>,
  tracker: SpillDiscardTracker,
}

impl Drop for WriteOpenFileGuard {
  fn drop(&mut self) {
    if let Some(file) = self.file.take()
      && Rc::strong_count(&file) == 1
    {
      let tracker = self.tracker.clone();
      let guard = tracker.enter();
      if let Err(err) = try_spawn_local(async move {
        let _guard = guard;
        if let Err(close_err) = file.close().await {
          tracker.record_err();
          warn!("spill file close failed after cancelled write: {close_err}");
        }
      }) {
        warn!("spill cancelled write close spawn failed: {err}");
      }
    }
  }
}
