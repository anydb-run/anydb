//! Channel adapter traits and their per-library implementations.

#[cfg(feature = "bench-tokio")]
use ::tokio::sync::mpsc::{Receiver as TokioRx, Sender as TokioTx, channel as tokio_channel};

use super::*;

/// `hio_chan` spsc async ring.
#[cfg(feature = "bench-hiochan")]
pub(crate) struct HioSpsc;

#[cfg(feature = "bench-hiochan")]
impl RtLib for HioSpsc {
  const NAME: &'static str = "hio-chan";
  type Tx<T: Send + 'static> = HioAsyncTx<hio_spsc::Ring<T>>;
  type Rx<T: Send + 'static> = HioAsyncRx<hio_spsc::Ring<T>>;
  fn pair<T: Send + Unpin + 'static>(cap: usize) -> (Self::Tx<T>, Self::Rx<T>) {
    hio_spsc::bounded_async(cap)
  }
  rt_ops!();
}

/// `hio_chan` spsc async ring forced onto the symmetric SC protocol.
///
/// `bounded_async` picks the asymmetric pair where the platform can publish a
/// wait check without a hardware fence; `build_sc(_, true, true)` keeps both
/// ends on a per-message `mfence`. Only the park-dense `_sc` rows use it.
#[cfg(feature = "bench-hiochan")]
pub(crate) struct HioSpscSc;

#[cfg(feature = "bench-hiochan")]
impl RtLib for HioSpscSc {
  const NAME: &'static str = "hio-chan-sc";
  type Tx<T: Send + 'static> = HioAsyncTx<hio_spsc::Ring<T>>;
  type Rx<T: Send + 'static> = HioAsyncRx<hio_spsc::Ring<T>>;
  fn pair<T: Send + Unpin + 'static>(cap: usize) -> (Self::Tx<T>, Self::Rx<T>) {
    hio_spsc::build_sc(hio_chan::FlavorNew::new(cap), true, true)
  }
  rt_ops!();
}

/// `hio_chan` mpsc async ring.
#[cfg(feature = "bench-hiochan")]
pub(crate) struct HioMpsc;

#[cfg(feature = "bench-hiochan")]
impl RtLib for HioMpsc {
  const NAME: &'static str = "hio-chan";
  type Tx<T: Send + 'static> = HioMAsyncTx<hio_mpsc::Ring<T>>;
  type Rx<T: Send + 'static> = HioAsyncRx<hio_mpsc::Ring<T>>;
  fn pair<T: Send + Unpin + 'static>(cap: usize) -> (Self::Tx<T>, Self::Rx<T>) {
    hio_mpsc::bounded_async(cap)
  }
  rt_ops!();
}

/// `hio_chan` spsc async ring forced onto the asymmetric wake pair.
///
/// The capacity rule picks this pair only above `ASYNC_SC_MAX_BOUND`, so the
/// park-dense rows need an explicit override to price it at capacity 1.
#[cfg(feature = "bench-hiochan")]
pub(crate) struct HioSpscAsym;

#[cfg(feature = "bench-hiochan")]
impl RtLib for HioSpscAsym {
  const NAME: &'static str = "hio-chan-asym";
  type Tx<T: Send + 'static> = HioAsyncTx<hio_spsc::Ring<T>>;
  type Rx<T: Send + 'static> = HioAsyncRx<hio_spsc::Ring<T>>;
  fn pair<T: Send + Unpin + 'static>(cap: usize) -> (Self::Tx<T>, Self::Rx<T>) {
    hio_spsc::build_sc(hio_chan::FlavorNew::new(cap), false, false)
  }
  rt_ops!();
}

/// `hio_chan` mpsc async ring forced onto the symmetric SC protocol.
#[cfg(feature = "bench-hiochan")]
pub(crate) struct HioMpscSc;

#[cfg(feature = "bench-hiochan")]
impl RtLib for HioMpscSc {
  const NAME: &'static str = "hio-chan-sc";
  type Tx<T: Send + 'static> = HioMAsyncTx<hio_mpsc::Ring<T>>;
  type Rx<T: Send + 'static> = HioAsyncRx<hio_mpsc::Ring<T>>;
  fn pair<T: Send + Unpin + 'static>(cap: usize) -> (Self::Tx<T>, Self::Rx<T>) {
    hio_mpsc::build_sc(hio_chan::FlavorNew::new(cap), true, true)
  }
  rt_ops!();
}

/// `hio_chan` mpsc async ring forced onto the asymmetric wake pair.
#[cfg(feature = "bench-hiochan")]
pub(crate) struct HioMpscAsym;

#[cfg(feature = "bench-hiochan")]
impl RtLib for HioMpscAsym {
  const NAME: &'static str = "hio-chan-asym";
  type Tx<T: Send + 'static> = HioMAsyncTx<hio_mpsc::Ring<T>>;
  type Rx<T: Send + 'static> = HioAsyncRx<hio_mpsc::Ring<T>>;
  fn pair<T: Send + Unpin + 'static>(cap: usize) -> (Self::Tx<T>, Self::Rx<T>) {
    hio_mpsc::build_sc(hio_chan::FlavorNew::new(cap), false, false)
  }
  rt_ops!();
}

#[cfg(feature = "bench-hiochan")]
impl RtLibMp for HioMpscAsym {
  rt_tx_clone!();
}

#[cfg(feature = "bench-hiochan")]
impl RtLibMp for HioMpscSc {
  rt_tx_clone!();
}

#[cfg(feature = "bench-hiochan")]
impl RtLibMp for HioMpsc {
  rt_tx_clone!();
}

/// `hio_chan` spsc async ring with same-thread (`!Send`) endpoints.
///
/// The payload, bound and topology match [`HioSpsc`]; only the endpoint flavour
/// differs, so the local rows show what skipping the cross-core wake fence buys
/// on the single-core `hio_exec` driver (`spawn_local`, never a worker pool).
#[cfg(feature = "bench-hiochan")]
pub(crate) struct HioSpscLocal;

#[cfg(feature = "bench-hiochan")]
impl RtLib for HioSpscLocal {
  const NAME: &'static str = "hio-chan";
  type Tx<T: Send + 'static> = LocalTx<hio_spsc::Ring<T>>;
  type Rx<T: Send + 'static> = LocalRx<hio_spsc::Ring<T>>;
  fn pair<T: Send + Unpin + 'static>(cap: usize) -> (Self::Tx<T>, Self::Rx<T>) {
    hio_spsc::bounded_local_async(cap)
  }
  rt_ops!();
}

/// `hio_chan` mpsc async ring with same-thread (`!Send`) endpoints.
#[cfg(feature = "bench-hiochan")]
pub(crate) struct HioMpscLocal;

#[cfg(feature = "bench-hiochan")]
impl RtLib for HioMpscLocal {
  const NAME: &'static str = "hio-chan";
  type Tx<T: Send + 'static> = LocalTx<hio_mpsc::Ring<T>>;
  type Rx<T: Send + 'static> = LocalRx<hio_mpsc::Ring<T>>;
  fn pair<T: Send + Unpin + 'static>(cap: usize) -> (Self::Tx<T>, Self::Rx<T>) {
    hio_mpsc::bounded_local_async(cap)
  }
  rt_ops!();
}

#[cfg(feature = "bench-hiochan")]
impl RtLibMp for HioMpscLocal {
  rt_tx_clone!();
}

/// `hio_chan` mpmc async ring.
#[cfg(feature = "bench-hiochan")]
pub(crate) struct HioMpmc;

#[cfg(feature = "bench-hiochan")]
impl RtLib for HioMpmc {
  const NAME: &'static str = "hio-chan";
  type Tx<T: Send + 'static> = HioMAsyncTx<hio_mpmc::Ring<T>>;
  type Rx<T: Send + 'static> = HioMAsyncRx<hio_mpmc::Ring<T>>;
  fn pair<T: Send + Unpin + 'static>(cap: usize) -> (Self::Tx<T>, Self::Rx<T>) {
    hio_mpmc::bounded_async(cap)
  }
  rt_ops!();
}

#[cfg(feature = "bench-hiochan")]
impl RtLibMp for HioMpmc {
  rt_tx_clone!();
}

#[cfg(feature = "bench-hiochan")]
impl RtLibMc for HioMpmc {
  rt_rx_clone!();
}

/// `tokio::sync::mpsc` on the current-thread runtime.
#[cfg(feature = "bench-tokio")]
pub(crate) struct TokioChan;

#[cfg(feature = "bench-tokio")]
impl RtLib for TokioChan {
  const NAME: &'static str = "tokio";
  type Tx<T: Send + 'static> = TokioTx<T>;
  type Rx<T: Send + 'static> = TokioRx<T>;
  fn pair<T: Send + Unpin + 'static>(cap: usize) -> (Self::Tx<T>, Self::Rx<T>) {
    tokio_channel(cap)
  }
  #[inline]
  async fn send<T: Send + Unpin + 'static>(tx: &mut Self::Tx<T>, item: T) {
    tx.send(item).await.unwrap();
  }
  #[inline]
  async fn recv<T: Send + Unpin + 'static>(rx: &mut Self::Rx<T>) -> Option<T> {
    rx.recv().await
  }
}

#[cfg(feature = "bench-tokio")]
impl RtLibMp for TokioChan {
  rt_tx_clone!();
}

/// `async-channel` bounded flavour.
#[cfg(all(feature = "bench-chan", feature = "bench-tokio"))]
pub(crate) struct AsyncChannelChan;

#[cfg(all(feature = "bench-chan", feature = "bench-tokio"))]
impl RtLib for AsyncChannelChan {
  const NAME: &'static str = "async-channel";
  type Tx<T: Send + 'static> = async_channel::Sender<T>;
  type Rx<T: Send + 'static> = async_channel::Receiver<T>;
  fn pair<T: Send + Unpin + 'static>(cap: usize) -> (Self::Tx<T>, Self::Rx<T>) {
    async_channel::bounded(cap)
  }
  rt_ops!();
}

#[cfg(all(feature = "bench-chan", feature = "bench-tokio"))]
impl RtLibMp for AsyncChannelChan {
  rt_tx_clone!();
}

#[cfg(all(feature = "bench-chan", feature = "bench-tokio"))]
impl RtLibMc for AsyncChannelChan {
  rt_rx_clone!();
}

/// `crossfire` bounded async spsc flavour.
#[cfg(all(feature = "bench-chan", feature = "bench-tokio"))]
pub(crate) struct CfSpscChan;

#[cfg(all(feature = "bench-chan", feature = "bench-tokio"))]
impl RtLib for CfSpscChan {
  const NAME: &'static str = "crossfire";
  type Tx<T: Send + 'static> = CfAsyncTx<cf_spsc_rt::Array<T>>;
  type Rx<T: Send + 'static> = CfAsyncRx<cf_spsc_rt::Array<T>>;
  fn pair<T: Send + Unpin + 'static>(cap: usize) -> (Self::Tx<T>, Self::Rx<T>) {
    cf_spsc_rt::bounded_async(cap)
  }
  rt_pin_ops!();
}

/// `crossfire` bounded async mpsc flavour.
#[cfg(all(feature = "bench-chan", feature = "bench-tokio"))]
pub(crate) struct CfMpscChan;

#[cfg(all(feature = "bench-chan", feature = "bench-tokio"))]
impl RtLib for CfMpscChan {
  const NAME: &'static str = "crossfire";
  type Tx<T: Send + 'static> = CfMAsyncTx<cf_mpsc_rt::Array<T>>;
  type Rx<T: Send + 'static> = CfAsyncRx<cf_mpsc_rt::Array<T>>;
  fn pair<T: Send + Unpin + 'static>(cap: usize) -> (Self::Tx<T>, Self::Rx<T>) {
    cf_mpsc_rt::bounded_async(cap)
  }
  rt_pin_ops!();
}

#[cfg(all(feature = "bench-chan", feature = "bench-tokio"))]
impl RtLibMp for CfMpscChan {
  #[inline]
  fn tx_clone<T: Send + Unpin + 'static>(tx: &Self::Tx<T>) -> Self::Tx<T> {
    (*tx).clone()
  }
}

/// `flume` bounded async flavour.
#[cfg(all(feature = "bench-chan", feature = "bench-tokio"))]
pub(crate) struct FlumeChan;

#[cfg(all(feature = "bench-chan", feature = "bench-tokio"))]
impl RtLib for FlumeChan {
  const NAME: &'static str = "flume";
  type Tx<T: Send + 'static> = flume::Sender<T>;
  type Rx<T: Send + 'static> = flume::Receiver<T>;
  fn pair<T: Send + Unpin + 'static>(cap: usize) -> (Self::Tx<T>, Self::Rx<T>) {
    flume::bounded(cap)
  }
  #[inline]
  async fn send<T: Send + Unpin + 'static>(tx: &mut Self::Tx<T>, item: T) {
    tx.send_async(item).await.unwrap();
  }
  #[inline]
  async fn recv<T: Send + Unpin + 'static>(rx: &mut Self::Rx<T>) -> Option<T> {
    rx.recv_async().await.ok()
  }
}

#[cfg(all(feature = "bench-chan", feature = "bench-tokio"))]
impl RtLibMp for FlumeChan {
  rt_tx_clone!();
}

/// `kanal` bounded async flavour.
#[cfg(all(feature = "bench-chan", feature = "bench-tokio"))]
pub(crate) struct KanalChan;

#[cfg(all(feature = "bench-chan", feature = "bench-tokio"))]
impl RtLib for KanalChan {
  const NAME: &'static str = "kanal";
  type Tx<T: Send + 'static> = KanalTx<T>;
  type Rx<T: Send + 'static> = KanalRx<T>;
  fn pair<T: Send + Unpin + 'static>(cap: usize) -> (Self::Tx<T>, Self::Rx<T>) {
    kanal_bounded_async(cap)
  }
  rt_pin_ops!();
}

#[cfg(all(feature = "bench-chan", feature = "bench-tokio"))]
impl RtLibMp for KanalChan {
  rt_tx_clone!();
}

#[cfg(all(feature = "bench-chan", feature = "bench-tokio"))]
impl RtLibMc for KanalChan {
  rt_rx_clone!();
}
