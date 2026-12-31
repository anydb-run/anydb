//! Generic spsc, mpsc, mpmc, fan-in and oneshot cases.

use super::*;

/// Single producer, single consumer exchange of `iter` items.
///
/// `CAP` is the channel capacity: the throughput rows use [`BOUND`], the
/// park-dense rows [`PARK_BOUND`], which forces a wait on every message.
pub(crate) struct SpscCase<D: Drive, L: RtLib, const CAP: usize = BOUND> {
  /// Runtime adapter the scenario runs on.
  pub(super) rt: D,
  /// Flavour marker.
  pub(super) _marker: PhantomData<L>,
}

impl<D: Drive, L: RtLib, const CAP: usize> SpscCase<D, L, CAP> {
  /// Builds one spsc case on `rt`.
  pub(crate) fn new(rt: D) -> Self {
    Self {
      rt,
      _marker: PhantomData,
    }
  }
}

impl<D: Drive, L: RtLib + 'static, const CAP: usize> SyncCase for SpscCase<D, L, CAP>
where
  L::Tx<u64>: 'static,
  L::Rx<u64>: 'static,
{
  const NAME: &'static str = L::NAME;
  fn run(&mut self, iter: u64) -> u64 {
    self.rt.drive(async move {
      let (mut tx, mut rx) = L::pair::<u64>(CAP);
      let producer = D::spawn(async move {
        for i in 0..iter {
          L::send(&mut tx, i).await;
        }
      });
      let mut sum = 0_u64;
      for _ in 0..iter {
        sum = sum.wrapping_add(L::recv(&mut rx).await.expect("rt spsc closed"));
      }
      producer.await;
      assert_eq!(sum, stamped_sum(1, iter), "rt spsc checksum drift");
      black_box(sum);
      iter
    })
  }
}

/// `PROD` producers, one consumer over cloneable producer halves.
///
/// `CAP` is the channel capacity: see [`SpscCase`].
pub(super) struct MpscCase<D: Drive, L: RtLibMp, const PROD: usize, const CAP: usize = BOUND> {
  /// Runtime adapter the scenario runs on.
  pub(super) rt: D,
  /// Flavour marker.
  pub(super) _marker: PhantomData<L>,
}

impl<D: Drive, L: RtLibMp + 'static, const PROD: usize, const CAP: usize> SyncCase
  for MpscCase<D, L, PROD, CAP>
where
  L::Tx<u64>: 'static,
  L::Rx<u64>: 'static,
{
  const NAME: &'static str = L::NAME;
  fn run(&mut self, iter: u64) -> u64 {
    self.rt.drive(async move {
      let (tx, mut rx) = L::pair::<u64>(CAP);
      let share = (iter / PROD as u64).max(1);
      let total = share * PROD as u64;
      let mut handle_li = Vec::with_capacity(PROD);
      for worker in 0..PROD {
        let mut tx = L::tx_clone(&tx);
        handle_li.push(D::spawn(async move {
          for i in 0..share {
            L::send(&mut tx, stamp(worker, i)).await;
          }
        }));
      }
      drop(tx);
      let mut sum = 0_u64;
      for _ in 0..total {
        sum = sum.wrapping_add(L::recv(&mut rx).await.expect("rt mpsc closed"));
      }
      for handle in handle_li {
        handle.await;
      }
      assert_eq!(sum, stamped_sum(PROD, share), "rt mpsc checksum drift");
      black_box(sum);
      total
    })
  }
}

/// `PROD` producers and `CONS` consumers over cloneable halves.
#[cfg(any(feature = "bench-chan", feature = "bench-hiochan"))]
pub(super) struct MpmcCase<D: Drive, L: RtLibMp + RtLibMc, const PROD: usize, const CONS: usize> {
  /// Runtime adapter the scenario runs on.
  pub(super) rt: D,
  /// Flavour marker.
  pub(super) _marker: PhantomData<L>,
}

#[cfg(any(feature = "bench-chan", feature = "bench-hiochan"))]
impl<D: Drive, L: RtLibMp + RtLibMc + 'static, const PROD: usize, const CONS: usize> SyncCase
  for MpmcCase<D, L, PROD, CONS>
where
  L::Tx<u64>: 'static,
  L::Rx<u64>: 'static,
{
  const NAME: &'static str = L::NAME;
  fn run(&mut self, iter: u64) -> u64 {
    self.rt.drive(async move {
      let (tx, rx) = L::pair::<u64>(BOUND);
      let share = (iter / PROD as u64).max(1);
      let total = share * PROD as u64;
      let mut prod_li = Vec::with_capacity(PROD);
      for worker in 0..PROD {
        let mut tx = L::tx_clone(&tx);
        prod_li.push(D::spawn(async move {
          for i in 0..share {
            L::send(&mut tx, stamp(worker, i)).await;
          }
        }));
      }
      // Every consumer records its partial sum; the tasks run on one core, so
      // the shared cell needs no lock.
      let sum_li = Rc::new(RefCell::new(vec![0_u64; CONS]));
      let mut cons_li = Vec::with_capacity(CONS);
      for idx in 0..CONS {
        let mut rx = L::rx_clone(&rx);
        let sum_li = Rc::clone(&sum_li);
        cons_li.push(D::spawn(async move {
          let mut local = 0_u64;
          while let Some(v) = L::recv(&mut rx).await {
            local = local.wrapping_add(v);
          }
          sum_li.borrow_mut()[idx] = local;
        }));
      }
      // Dropping the last producer half lets every consumer terminate.
      drop(tx);
      drop(rx);
      for handle in prod_li {
        handle.await;
      }
      for handle in cons_li {
        handle.await;
      }
      let checksum = sum_li
        .borrow()
        .iter()
        .fold(0_u64, |a, v| a.wrapping_add(*v));
      assert_eq!(checksum, stamped_sum(PROD, share), "rt mpmc checksum drift");
      black_box(checksum);
      total
    })
  }
}

/// Four independent channels drained by one parked, fair select.
///
/// The four receive futures stay alive across selections: only the future of
/// the channel that completed is dropped and recreated. That keeps the others
/// registered with their channel waiters, so no message can be consumed and
/// discarded by a cancelled future, and the task parks on all four wakers
/// instead of spinning on non-blocking polls.
///
/// Each future owns its receiver and hands it back on completion, so the loop
/// never holds several borrows of one endpoint collection at once.
#[cfg(all(feature = "bench-chan", feature = "bench-tokio"))]
type FanRecvFut<L> = Pin<Box<dyn Future<Output = (Option<u64>, <L as RtLib>::Rx<u64>)>>>;

#[cfg(all(feature = "bench-chan", feature = "bench-tokio"))]
pub(super) struct FanInCase<D: Drive, L: RtLib> {
  /// Runtime adapter the scenario runs on.
  pub(super) rt: D,
  /// Flavour marker.
  pub(super) _marker: PhantomData<L>,
}

#[cfg(all(feature = "bench-chan", feature = "bench-tokio"))]
impl<D: Drive, L: RtLib + 'static> SyncCase for FanInCase<D, L>
where
  L::Tx<u64>: 'static,
  L::Rx<u64>: 'static,
{
  const NAME: &'static str = L::NAME;
  fn run(&mut self, iter: u64) -> u64 {
    self.rt.drive(async move {
      let mut tx_li = Vec::with_capacity(CH_CNT);
      let mut rx_li = Vec::with_capacity(CH_CNT);
      for _ in 0..CH_CNT {
        let (tx, rx) = L::pair::<u64>(BOUND);
        tx_li.push(tx);
        rx_li.push(rx);
      }
      let share = (iter / CH_CNT as u64).max(1);
      let total = share * CH_CNT as u64;
      let mut handle_li = Vec::with_capacity(CH_CNT);
      for (worker, mut tx) in tx_li.into_iter().enumerate() {
        handle_li.push(D::spawn(async move {
          for i in 0..share {
            L::send(&mut tx, stamp(worker, i)).await;
          }
        }));
      }
      let mut sum = 0_u64;
      let mut got = 0_u64;
      let mut slot = 0_usize;
      let mut done_li = [false; CH_CNT];
      let mut fut_li: Vec<Option<FanRecvFut<L>>> = rx_li
        .into_iter()
        .map(|rx| Some(Box::pin(L::recv_owned(rx)) as FanRecvFut<L>))
        .collect();
      while got < total {
        let next = poll_fn(|cx| {
          for off in 0..CH_CNT {
            let idx = (slot + off) % CH_CNT;
            if done_li[idx] {
              continue;
            }
            if let Some(fut) = fut_li[idx].as_mut()
              && let Poll::Ready(val) = fut.as_mut().poll(cx)
            {
              return Poll::Ready(Some((idx, val)));
            }
          }
          Poll::Pending
        })
        .await;
        let Some((idx, (val, rx))) = next else { break };
        fut_li[idx] = None;
        match val {
          Some(v) => {
            sum = sum.wrapping_add(v);
            got += 1;
            fut_li[idx] = Some(Box::pin(L::recv_owned(rx)));
          }
          // A channel closes only after its producer finished; later rounds
          // leave its slot out instead of treating the close as a lost item.
          None => done_li[idx] = true,
        }
        slot = (idx + 1) % CH_CNT;
      }
      for handle in handle_li {
        handle.await;
      }
      assert_eq!(got, total, "rt fan-in lost messages");
      assert_eq!(sum, stamped_sum(CH_CNT, share), "rt fan-in checksum drift");
      black_box(sum);
      total
    })
  }
}

/// One fresh capacity-1 channel per round, mirroring a oneshot handoff.
#[cfg(all(feature = "bench-chan", feature = "bench-tokio"))]
pub(super) struct OneshotCase<D: Drive, L: RtLib> {
  /// Runtime adapter the scenario runs on.
  pub(super) rt: D,
  /// Flavour marker.
  pub(super) _marker: PhantomData<L>,
}

#[cfg(all(feature = "bench-chan", feature = "bench-tokio"))]
impl<D: Drive, L: RtLib + 'static> SyncCase for OneshotCase<D, L>
where
  L::Tx<u64>: 'static,
  L::Rx<u64>: 'static,
{
  const NAME: &'static str = L::NAME;
  fn run(&mut self, iter: u64) -> u64 {
    self.rt.drive(async move {
      let mut sum = 0_u64;
      for i in 0..iter {
        let (mut tx, mut rx) = L::pair::<u64>(1);
        let send = D::spawn(async move {
          L::send(&mut tx, i).await;
        });
        sum = sum.wrapping_add(L::recv(&mut rx).await.expect("rt oneshot closed"));
        send.await;
      }
      assert_eq!(sum, stamped_sum(1, iter), "rt oneshot checksum drift");
      black_box(sum);
      iter
    })
  }
}
