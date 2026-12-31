//! Persistent signal stream and one-shot waits over a signal driver.

use std::rc::Rc;

use hio_trait::{IoError, SignalDriver, SignalKind, SignalSet};

use crate::error::SignalError;

/// Event of the unified service control flow.
///
/// [`Reload`](Self::Reload) asks the service to reload its configuration while
/// keeping its state; [`Shutdown`](Self::Shutdown) asks it to stop and carries
/// the kind that requested the stop.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ControlEvent {
  /// The reload signal arrived.
  Reload,
  /// One of the shutdown signals arrived.
  Shutdown(SignalKind),
}

/// Persistent watch over a fixed set of process signals.
///
/// The requested kinds stay armed until the handle is closed, so a delivery
/// that arrives between two [`Self::recv`] awaits is queued instead of lost.
pub struct Signal<D: SignalDriver> {
  /// Backend that owns the watch.
  driver: Rc<D>,
  /// Backend watch handle, taken when the watch is released.
  sig: Option<D::Signal>,
  /// Kinds armed at open time.
  set: SignalSet,
}

impl<D: SignalDriver> Signal<D> {
  /// Opens a watch over exactly `set`, rejecting unsupported kinds.
  ///
  /// Returns [`SignalError::EmptySet`] when `set` selects no kind and
  /// [`SignalError::Unsupported`] when any selected kind is not delivered by
  /// the backend.
  pub fn open(driver: Rc<D>, set: SignalSet) -> Result<Self, SignalError> {
    strict_subset(driver.as_ref(), set)?;
    let sig = driver.signal_open(set)?;
    Ok(Self {
      driver,
      sig: Some(sig),
      set,
    })
  }

  /// Opens a watch over the kinds of `set` the backend delivers.
  ///
  /// Returns [`SignalError::EmptySet`] when `set` selects no kind and
  /// [`SignalError::Unsupported`] when the intersection with
  /// [`hio_trait::Cap::signal`] is empty.
  pub fn open_supported(driver: Rc<D>, set: SignalSet) -> Result<Self, SignalError> {
    let set = supported_subset(driver.as_ref(), set)?;
    let sig = driver.signal_open(set)?;
    Ok(Self {
      driver,
      sig: Some(sig),
      set,
    })
  }

  /// Opens the interrupt signal only.
  pub fn ctrl_c(driver: Rc<D>) -> Result<Self, SignalError> {
    Self::open_supported(driver, SignalSet::INTERRUPT)
  }

  /// Opens the kinds of [`SignalSet::TERM`] the backend delivers.
  pub fn shutdown(driver: Rc<D>) -> Result<Self, SignalError> {
    Self::open_supported(driver, SignalSet::TERM)
  }

  /// Opens the kinds of [`SignalSet::SHUTDOWN`] the backend delivers.
  pub fn shutdown_all(driver: Rc<D>) -> Result<Self, SignalError> {
    Self::open_supported(driver, SignalSet::SHUTDOWN)
  }

  /// Opens the kinds of [`SignalSet::RELOAD`] the backend delivers.
  ///
  /// Returns [`SignalError::Unsupported`] on a backend without a reload
  /// signal, such as Windows.
  pub fn reload(driver: Rc<D>) -> Result<Self, SignalError> {
    Self::open_supported(driver, SignalSet::RELOAD)
  }

  /// Kinds armed by this watch.
  #[inline]
  pub fn set(&self) -> SignalSet {
    self.set
  }

  /// Awaits the next delivery.
  ///
  /// Takes `&mut self` because the driver registers a single waker per watch:
  /// two concurrent awaits would overwrite each other's waker and strand one
  /// future forever, so the borrow checker forbids the second one.
  ///
  /// ```compile_fail,E0499
  /// use std::rc::Rc;
  ///
  /// use hio_signal::Signal;
  /// use hio_trait::{DriverCfg, SignalKind, SignalSet};
  ///
  /// let (driver, _wake) = hio_mock::MockDriver::new(&DriverCfg::new()).unwrap();
  /// let mut sig = Signal::open_supported(
  ///   Rc::clone(&driver),
  ///   SignalSet::from_kind(SignalKind::User1),
  /// )
  /// .unwrap();
  /// // The second await cannot borrow `sig` again while the first is live.
  /// let _ = hio_exec::join(sig.recv(), sig.recv());
  /// ```
  pub async fn recv(&mut self) -> Result<SignalKind, SignalError> {
    // The handle is only taken by `close` and `Drop`, both of which consume or
    // end the value, so a live watch always holds one.
    let Some(sig) = self.sig.as_ref() else {
      return Err(SignalError::from(IoError::closed()));
    };
    self
      .driver
      .signal_next(sig)
      .await
      .map_err(SignalError::from)
  }

  /// Releases the watch.
  pub fn close(mut self) -> Result<(), SignalError> {
    close_signal(self.driver.as_ref(), self.sig.take())
  }
}

impl<D: SignalDriver> Drop for Signal<D> {
  fn drop(&mut self) {
    // A dropped watch must still release the backend arming slot; otherwise a
    // cancelled or forgotten control flow would leave the driver's signal armed
    // forever and wedge every later watch on that driver.
    let _ = close_signal(self.driver.as_ref(), self.sig.take());
  }
}

/// Releases a backend watch handle when one is still held.
fn close_signal<D: SignalDriver>(driver: &D, sig: Option<D::Signal>) -> Result<(), SignalError> {
  match sig {
    Some(sig) => driver.signal_close(sig).map_err(SignalError::from),
    None => Ok(()),
  }
}

/// Awaits the next interrupt signal.
pub async fn ctrl_c<D: SignalDriver>(driver: &D) -> Result<SignalKind, SignalError> {
  wait(driver, SignalKind::Interrupt).await
}

/// Awaits the next delivery of `kind`.
pub async fn wait<D: SignalDriver>(
  driver: &D,
  kind: SignalKind,
) -> Result<SignalKind, SignalError> {
  wait_any(driver, SignalSet::from_kind(kind)).await
}

/// Awaits the next delivery of any kind in `set`.
///
/// The watch exists only for this await and is released before it returns.
pub async fn wait_any<D: SignalDriver>(
  driver: &D,
  set: SignalSet,
) -> Result<SignalKind, SignalError> {
  strict_subset(driver, set)?;
  wait_subset(driver, set).await
}

/// Awaits the next kind of [`SignalSet::TERM`] the backend delivers.
pub async fn shutdown<D: SignalDriver>(driver: &D) -> Result<SignalKind, SignalError> {
  let set = supported_subset(driver, SignalSet::TERM)?;
  wait_subset(driver, set).await
}

/// Awaits the next kind of [`SignalSet::SHUTDOWN`] the backend delivers.
pub async fn shutdown_all<D: SignalDriver>(driver: &D) -> Result<SignalKind, SignalError> {
  let set = supported_subset(driver, SignalSet::SHUTDOWN)?;
  wait_subset(driver, set).await
}

/// Awaits the next reload signal of [`SignalSet::RELOAD`] the backend delivers.
///
/// The watch exists only for this await and is released before it returns.
pub async fn reload<D: SignalDriver>(driver: &D) -> Result<(), SignalError> {
  let set = supported_subset(driver, SignalSet::RELOAD)?;
  wait_subset(driver, set).await.map(|_| ())
}

/// Opens `set` for exactly one delivery and releases the watch before returning.
async fn wait_subset<D: SignalDriver>(
  driver: &D,
  set: SignalSet,
) -> Result<SignalKind, SignalError> {
  let mut guard = OneShotWatch {
    driver,
    sig: Some(driver.signal_open(set)?),
  };
  // The handle was just stored above and is only taken by `close`, which runs
  // after this await, so the slot is always present here.
  let Some(sig) = guard.sig.as_ref() else {
    return Err(SignalError::from(IoError::closed()));
  };
  let next = driver.signal_next(sig).await;
  // Close first but report the delivery error first: a close failure must not
  // hide why the signal itself was not delivered.
  let close_res = guard.close();
  let kind = next?;
  close_res?;
  Ok(kind)
}

/// Releases a one-shot watch on every exit path, including cancellation.
///
/// An awaiting `wait_subset` holds an armed backend watch. If the future is
/// dropped before the delivery arrives, plain field drop would never call
/// `signal_close`, leaving the driver's arming slot occupied forever. The guard
/// therefore closes the watch from `Drop`.
struct OneShotWatch<'a, D: SignalDriver> {
  /// Backend that owns the watch.
  driver: &'a D,
  /// Watch handle, taken when it is released.
  sig: Option<D::Signal>,
}

impl<D: SignalDriver> OneShotWatch<'_, D> {
  /// Releases the watch, reporting a backend failure.
  fn close(&mut self) -> Result<(), SignalError> {
    close_signal(self.driver, self.sig.take())
  }
}

impl<D: SignalDriver> Drop for OneShotWatch<'_, D> {
  fn drop(&mut self) {
    // A failed close still leaves nothing to retry, so the error is dropped.
    let _ = self.close();
  }
}

/// Rejects an empty `set` or one selecting a kind the backend does not deliver.
fn strict_subset<D: SignalDriver>(driver: &D, set: SignalSet) -> Result<(), SignalError> {
  if supported_subset(driver, set)? != set {
    return Err(SignalError::Unsupported);
  }
  Ok(())
}

/// Intersects `set` with the kinds the backend reports and rejects an empty result.
fn supported_subset<D: SignalDriver>(driver: &D, set: SignalSet) -> Result<SignalSet, SignalError> {
  if set.is_empty() {
    return Err(SignalError::EmptySet);
  }
  let set = set.intersect(driver.cap().signal);
  if set.is_empty() {
    return Err(SignalError::Unsupported);
  }
  Ok(set)
}

/// Unified nginx-style service control flow over one signal watch.
///
/// A control handle receives the reload and shutdown signals together, so a
/// service loop resolves both through one [`Self::recv`] await. The default
/// sets ([`SignalSet::RELOAD`] and [`SignalSet::SHUTDOWN`]) are disjoint. With
/// [`Self::with_set`] a kind selected by both sets resolves to
/// [`ControlEvent::Reload`]; keep custom sets disjoint when a shutdown kind
/// must never be downgraded to a reload.
///
/// [`Self::recv`] takes `&mut self`, so the borrow checker rejects a second
/// concurrent await that would otherwise replace the single driver waker.
pub struct Control<D: SignalDriver> {
  /// Watch covering the union of both sets.
  sig: Signal<D>,
  /// Kinds that resolve to [`ControlEvent::Reload`].
  active_reload: SignalSet,
}

impl<D: SignalDriver> Control<D> {
  /// Opens the default control flow: [`SignalSet::SHUTDOWN`] stops the service
  /// and [`SignalSet::RELOAD`] reloads it.
  pub fn open(driver: Rc<D>) -> Result<Self, SignalError> {
    Self::with_set(driver, SignalSet::SHUTDOWN, SignalSet::RELOAD)
  }

  /// Opens a control flow with custom `shutdown` and `reload` selections.
  ///
  /// Returns [`SignalError::EmptySet`] when the union selects no kind and
  /// [`SignalError::Unsupported`] when the backend delivers none of it. A kind
  /// selected by both sets resolves to [`ControlEvent::Reload`].
  pub fn with_set(
    driver: Rc<D>,
    shutdown: SignalSet,
    reload: SignalSet,
  ) -> Result<Self, SignalError> {
    let sig = Signal::open_supported(driver, shutdown.union(reload))?;
    let active_reload = reload.intersect(sig.set());
    Ok(Self { sig, active_reload })
  }

  /// Kinds armed by this control flow.
  #[inline]
  pub fn set(&self) -> SignalSet {
    self.sig.set()
  }

  /// Awaits the next reload or shutdown event.
  pub async fn recv(&mut self) -> Result<ControlEvent, SignalError> {
    let kind = self.sig.recv().await?;
    Ok(if self.active_reload.contains(kind) {
      ControlEvent::Reload
    } else {
      ControlEvent::Shutdown(kind)
    })
  }

  /// Releases the watch.
  pub fn close(self) -> Result<(), SignalError> {
    self.sig.close()
  }
}
