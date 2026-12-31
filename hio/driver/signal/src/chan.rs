//! Bridges [`crate::Signal`] and [`crate::Control`] onto [`hio_chan`] queues and close handles.

use std::rc::Rc;

use hio_chan::{AsyncRx, FlavorMp, MAsyncRx, MAsyncTx, mpmc, mpsc};
use hio_trait::{SignalDriver, SignalKind, SignalSet};

use crate::{
  error::SignalError,
  flag::{SignalWatch, spawn_watch},
  signal::{Control, ControlEvent, Signal},
};

/// Forwards every item `next` yields into `tx` until the channel closes.
///
/// A full bounded queue suspends the bridge instead of ending it, so the
/// producer applies backpressure and no later signal is dropped. The loop stops
/// only when every paired receiver drops or the source reports its own end.
async fn forward<F, Q>(mut next: F, tx: MAsyncTx<Q>)
where
  F: AsyncFnMut() -> Option<Q::Item>,
  Q: FlavorMp,
{
  loop {
    if tx.is_closed() {
      break;
    }
    let Some(item) = next().await else {
      break;
    };
    if tx.send(item).await.is_err() {
      break;
    }
  }
}

/// Opens `set` synchronously and forwards deliveries into `tx` until closed.
///
/// The watch stops on the next delivery after all receivers paired with `tx`
/// drop (or immediately via [`SignalWatch::cancel`]/[`SignalWatch::abort`]), or
/// when the underlying driver shuts down. When no executor context is entered,
/// the newly armed watch is released immediately before returning
/// [`SignalError::NoRuntime`].
pub fn watch_to_chan<D, Q>(
  driver: Rc<D>,
  set: SignalSet,
  tx: MAsyncTx<Q>,
) -> Result<SignalWatch, SignalError>
where
  D: SignalDriver,
  Q: FlavorMp<Item = SignalKind> + 'static,
{
  let mut sig = Signal::open_supported(driver, set)?;
  spawn_watch(forward(async move || sig.recv().await.ok(), tx))
}

/// Watch paired with a stream of delivered signal kinds.
pub type SignalKindChan = (SignalWatch, AsyncRx<mpsc::Seg<SignalKind>>);

/// Watch paired with a stream of service control events.
pub type ControlChan = (SignalWatch, AsyncRx<mpsc::Seg<ControlEvent>>);

/// Arms `set` synchronously and returns a watch plus an unbounded [`AsyncRx`] stream.
///
/// Dropping the returned [`AsyncRx`] stops the forwarding task on the next
/// signal delivery or when [`SignalWatch::cancel`]/[`SignalWatch::abort`] is called.
pub fn watch_chan<D: SignalDriver>(
  driver: Rc<D>,
  set: SignalSet,
) -> Result<SignalKindChan, SignalError> {
  let (tx, rx) = mpsc::unbounded_async();
  let watch = watch_to_chan(driver, set, tx)?;
  Ok((watch, rx))
}

/// Arms `set` synchronously and closes the paired broadcast handle on first delivery.
///
/// A delivered signal performs the close broadcast explicitly; a backend error
/// ends the task instead, and dropping the close handle broadcasts the same
/// close. Either way waiters stop, so a broken backend fails the shutdown
/// instead of hiding it.
fn watch_close_set<D: SignalDriver>(
  driver: Rc<D>,
  set: SignalSet,
) -> Result<(SignalWatch, MAsyncRx<mpmc::Null>), SignalError> {
  let mut sig = Signal::open_supported(driver, set)?;
  let (close_tx, close_rx) = mpmc::null_async();
  let watch = spawn_watch(async move {
    if sig.recv().await.is_ok() {
      close_tx.close();
    }
  })?;
  Ok((watch, close_rx))
}

/// Arms [`SignalSet::TERM`] synchronously and broadcasts close across `MAsyncRx` waiters.
///
/// Multiple worker tasks or threads may clone the returned [`MAsyncRx`] and
/// await shutdown concurrently with zero polling loops. A delivered signal, a
/// backend error and a cancelled watch all broadcast close, so a waiter that
/// observes the close runs its shutdown path.
pub fn watch_shutdown_close<D: SignalDriver>(
  driver: Rc<D>,
) -> Result<(SignalWatch, MAsyncRx<mpmc::Null>), SignalError> {
  watch_close_set(driver, SignalSet::TERM)
}

/// Arms [`SignalSet::SHUTDOWN`] synchronously and broadcasts close across `MAsyncRx` waiters.
///
/// A delivered signal or a backend error broadcasts close to waiting receivers;
/// so does cancelling or aborting the returned [`SignalWatch`].
pub fn watch_shutdown_all_close<D: SignalDriver>(
  driver: Rc<D>,
) -> Result<(SignalWatch, MAsyncRx<mpmc::Null>), SignalError> {
  watch_close_set(driver, SignalSet::SHUTDOWN)
}

/// Arms [`Control`] synchronously and forwards service [`ControlEvent`] items into an [`AsyncRx`].
///
/// Dropping the returned [`AsyncRx`] stops the forwarding task on the next
/// signal delivery or when [`SignalWatch::cancel`]/[`SignalWatch::abort`] is called.
pub fn watch_control_chan<D: SignalDriver>(driver: Rc<D>) -> Result<ControlChan, SignalError> {
  let mut ctrl = Control::open(driver)?;
  let (tx, rx) = mpsc::unbounded_async();
  let watch = spawn_watch(forward(async move || ctrl.recv().await.ok(), tx))?;
  Ok((watch, rx))
}
