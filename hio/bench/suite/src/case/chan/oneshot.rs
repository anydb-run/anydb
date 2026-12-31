//! Oneshot round trip scenes: every batch creates one channel per round and
//! awaits the reply on the same tokio current-thread runtime, isolating the
//! channel handoff cost from scheduler differences.
//!
//! One macro emits every case, so the round-trip loop and its checksum stay
//! identical across libraries and only the channel construction differs.

use std::hint::black_box;
#[cfg(feature = "bench-chan")]
use std::pin::pin;

#[cfg(feature = "bench-chan")]
use crossfire::oneshot as cf_oneshot;
#[cfg(feature = "bench-hiochan")]
use hio_chan::oneshot as q_oneshot;
#[cfg(feature = "bench-tokio")]
use tokio::sync::oneshot as tk_oneshot;

#[cfg(any(
  feature = "bench-chan",
  feature = "bench-hiochan",
  feature = "bench-tokio"
))]
use super::block::stamped_sum;
#[cfg(feature = "bench-chan")]
use crate::lib_meta::META_CROSSFIRE_CHAN;
#[cfg(all(feature = "bench-hiochan", feature = "bench-tokio"))]
use crate::lib_meta::META_HIO_CHAN_RT;
#[cfg(feature = "bench-tokio")]
use crate::lib_meta::META_TOKIO_CHAN;
#[cfg(all(feature = "bench-chan", feature = "bench-tokio"))]
use crate::lib_meta::{META_FLUME_CHAN, META_KANAL};
#[cfg(feature = "bench-tokio")]
use crate::rt::tokio_rt::TokioCt;
use crate::{
  Registry, RowMeta,
  base::{Drive, SyncCase, Work},
};

/// Asserts one round-trip batch summed to the shared sequence closed form.
#[cfg(any(
  feature = "bench-chan",
  feature = "bench-hiochan",
  feature = "bench-tokio"
))]
fn sum_check(checksum: u64, iter: u64) {
  assert_eq!(checksum, stamped_sum(1, iter), "oneshot checksum drift");
}

/// Emits one oneshot round-trip case on the tokio current-thread runtime.
///
/// `$mk` builds one channel. `$send` and `$recv` are expressions over the
/// caller-named `$tx` / `$seq` and `$rx`, so the channel types stay inferred
/// from the construction instead of being annotated twice.
macro_rules! oneshot_case {
  (
    $(#[$attr:meta])* $ty:ident, $name:literal, $mk:expr,
    $tx:ident, $seq:ident, $send:expr,
    $rx:ident, $recv:expr
  ) => {
    $(#[$attr])*
    struct $ty(TokioCt);

    impl SyncCase for $ty {
      const NAME: &'static str = $name;
      fn run(&mut self, iter: u64) -> u64 {
        self.0.drive(async move {
          let mut checksum = 0_u64;
          for i in 0..iter {
            let (tx, rx) = $mk();
            let send = TokioCt::spawn(async move {
              let $tx = tx;
              let $seq = i;
              $send
            });
            let $rx = rx;
            checksum = checksum.wrapping_add($recv);
            send.await;
          }
          sum_check(checksum, iter);
          black_box(checksum);
          iter
        })
      }
    }
  };
}

#[cfg(feature = "bench-tokio")]
oneshot_case!(
  /// `tokio::sync::oneshot` round trip on one current-thread runtime.
  TokioOneshot,
  "tokio",
  tk_oneshot::channel,
  tx,
  i,
  tx.send(i).unwrap(),
  rx,
  rx.await.unwrap()
);

#[cfg(feature = "bench-chan")]
oneshot_case!(
  /// `crossfire` oneshot round trip on one current-thread runtime.
  CrossfireOneshot,
  "crossfire",
  cf_oneshot::oneshot,
  tx,
  i,
  tx.send(i),
  rx,
  rx.await.unwrap()
);

#[cfg(all(feature = "bench-chan", feature = "bench-tokio"))]
oneshot_case!(
  /// `flume` bounded(1) round trip on one current-thread runtime.
  FlumeOneshot,
  "flume",
  || flume::bounded::<u64>(1),
  tx,
  i,
  tx.send_async(i).await.unwrap(),
  rx,
  rx.recv_async().await.unwrap()
);

#[cfg(all(feature = "bench-chan", feature = "bench-tokio"))]
oneshot_case!(
  /// `kanal` bounded_async(1) round trip on one current-thread runtime.
  KanalOneshot,
  "kanal",
  || kanal::bounded_async(1),
  tx,
  i,
  pin!(tx.send(i)).await.unwrap(),
  rx,
  pin!(rx.recv()).await.unwrap()
);

#[cfg(feature = "bench-hiochan")]
oneshot_case!(
  /// `hio_chan` oneshot round trip on one current-thread runtime.
  HioOneshot,
  "hio-chan",
  q_oneshot::channel,
  tx,
  i,
  tx.send(i).unwrap(),
  rx,
  rx.await.unwrap()
);

/// Scene id shared by every oneshot round trip.
const SCENE: &str = "chan/oneshot_rt";

/// Registers the oneshot round trip scene.
pub(crate) fn reg(reg: &mut Registry) {
  #[cfg(feature = "bench-tokio")]
  {
    reg.set_meta(META_TOKIO_CHAN);
    reg.sync(SCENE, Work::Msg, vec![], || TokioOneshot(TokioCt::real()));
  }
  #[cfg(feature = "bench-chan")]
  {
    reg.set_meta(META_CROSSFIRE_CHAN);
    reg.sync(SCENE, Work::Msg, vec![], || {
      CrossfireOneshot(TokioCt::real())
    });
  }
  #[cfg(all(feature = "bench-chan", feature = "bench-tokio"))]
  {
    reg.set_meta(META_FLUME_CHAN);
    reg.sync(SCENE, Work::Msg, vec![], || FlumeOneshot(TokioCt::real()));
    reg.set_meta(META_KANAL);
    reg.sync(SCENE, Work::Msg, vec![], || KanalOneshot(TokioCt::real()));
  }
  #[cfg(all(feature = "bench-hiochan", feature = "bench-tokio"))]
  {
    reg.set_meta(META_HIO_CHAN_RT);
    reg.sync(SCENE, Work::Msg, vec![], || HioOneshot(TokioCt::real()));
  }
  reg.set_meta(RowMeta::default());
}
