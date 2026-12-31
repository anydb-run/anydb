//! Multiplex and oneshot cases of `hio_chan`.

use super::*;

/// `hio_chan` weighted multiplex with four asynchronous producer rings.
#[cfg(feature = "bench-hiochan")]
pub(super) struct HioMultiplexCase(pub(super) HioCore);

#[cfg(feature = "bench-hiochan")]
impl SyncCase for HioMultiplexCase {
  const NAME: &'static str = "hio-chan";
  fn run(&mut self, iter: u64) -> u64 {
    self.0.drive(async move {
      let mut mux = HioMultiplex::<hio_mpsc::Ring<u64>>::new();
      let mut tx_li = Vec::with_capacity(CH_CNT);
      for _ in 0..CH_CNT {
        tx_li.push(mux.bounded_tx(BOUND));
      }
      let share = (iter / CH_CNT as u64).max(1);
      let total = share * CH_CNT as u64;
      let mut handle_li = Vec::with_capacity(CH_CNT);
      for (worker, tx) in tx_li.into_iter().enumerate() {
        handle_li.push(HioCore::spawn(async move {
          for i in 0..share {
            let mut item = stamp(worker, i);
            // The multiplex producer half is the blocking endpoint; a full
            // ring yields instead of parking the single-threaded executor.
            loop {
              match tx.try_send(item) {
                Ok(()) => break,
                Err(TrySendErr::Full(back)) => {
                  item = back;
                  hio_exec::yield_now().await;
                }
                Err(TrySendErr::Closed(_)) => return,
              }
            }
          }
        }));
      }
      let mut sum = 0_u64;
      for _ in 0..total {
        sum = sum.wrapping_add(mux.recv_async().await.expect("rt multiplex closed"));
      }
      for handle in handle_li {
        handle.await;
      }
      assert_eq!(
        sum,
        stamped_sum(CH_CNT, share),
        "rt multiplex checksum drift"
      );
      black_box(sum);
      total
    })
  }
}

/// `hio_chan` oneshot round trip on the `hio_exec` scheduler.
#[cfg(feature = "bench-hiochan")]
pub(super) struct HioOneshotCase(pub(super) HioCore);

#[cfg(feature = "bench-hiochan")]
impl SyncCase for HioOneshotCase {
  const NAME: &'static str = "hio-chan";
  fn run(&mut self, iter: u64) -> u64 {
    self.0.drive(async move {
      let mut sum = 0_u64;
      for i in 0..iter {
        let (tx, rx) = hio_oneshot::channel();
        let send = HioCore::spawn(async move {
          tx.send(i).unwrap();
        });
        sum = sum.wrapping_add(rx.await.unwrap());
        send.await;
      }
      assert_eq!(sum, stamped_sum(1, iter), "rt oneshot checksum drift");
      black_box(sum);
      iter
    })
  }
}

/// Emits one round-robin selector case over four async mpsc rings.
macro_rules! sel_case {
  ($(#[$attr:meta])* $ty:ident, $mk:expr, $closed:literal, $drift:literal) => {
    $(#[$attr])*
    pub(super) struct $ty(pub(super) HioCore);

    impl SyncCase for $ty {
      const NAME: &'static str = "hio-chan";
      fn run(&mut self, iter: u64) -> u64 {
        self.0.drive(async move {
          let mut tx_li = Vec::with_capacity(CH_CNT);
          let mut rx_li = Vec::with_capacity(CH_CNT);
          for _ in 0..CH_CNT {
            let (tx, rx) = hio_mpsc::bounded_async::<u64>(BOUND);
            tx_li.push(tx);
            rx_li.push(rx);
          }
          let mut sel = $mk;
          for (idx, rx) in rx_li.iter().enumerate() {
            assert_eq!(sel.add(rx).expect("fresh slot"), idx, "rt select slot order");
          }
          let share = (iter / CH_CNT as u64).max(1);
          let total = share * CH_CNT as u64;
          let mut handle_li = Vec::with_capacity(CH_CNT);
          for (worker, tx) in tx_li.into_iter().enumerate() {
            handle_li.push(HioCore::spawn(async move {
              for i in 0..share {
                tx.send(stamp(worker, i)).await.unwrap();
              }
            }));
          }
          let mut sum = 0_u64;
          for _ in 0..total {
            let tok = sel.select_async().await.expect($closed);
            let slot = tok.slot_idx();
            sum = sum.wrapping_add(tok.recv(&rx_li[slot]));
          }
          for handle in handle_li {
            handle.await;
          }
          assert_eq!(sum, stamped_sum(CH_CNT, share), $drift);
          black_box(sum);
          total
        })
      }
    }
  };
}

sel_case!(
  /// `hio_chan` heterogeneous round-robin selector over four async mpsc rings.
  ///
  /// This is the [`Select`] baseline. [`HioTypedSelectCase`] runs the identical
  /// topology on [`TypedSelect`], its type-pinned shell, so the pair shows the
  /// shell adds no runtime work.
  HioSelectCase,
  Select::new(SelectMode::Rr),
  "rt select closed",
  "rt select checksum drift"
);

sel_case!(
  /// `hio_chan` type-pinned `TypedSelect` shell over four async mpsc rings.
  ///
  /// Same load protocol, capacity and fairness as `chan/rt_select4_rr`; only the
  /// selector type differs. The scene has no rival library row, so the report
  /// lists it in the detail tables but leaves it out of the speedup summary,
  /// which only pairs a hio row with a rival row.
  HioTypedSelectCase,
  TypedSelect::new(),
  "rt typed select closed",
  "rt typed select checksum drift"
);
