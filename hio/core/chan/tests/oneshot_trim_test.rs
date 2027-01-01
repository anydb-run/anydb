//! Integration tests for [`OneshotPool::cached_len`] and [`OneshotPool::trim_to`].

use core::num::NonZeroUsize;

use hio_chan::oneshot::OneshotPool;

#[test]
fn oneshot_pool_cached_len_and_trim_to() {
  let pool = OneshotPool::<usize>::new(NonZeroUsize::new(8).expect("nonzero"));
  assert_eq!(pool.cached_len(), 0);

  for i in 0..6 {
    let (tx, rx) = pool.channel();
    tx.send(i).expect("send");
    assert_eq!(rx.recv().expect("recv"), i);
  }
  assert_eq!(pool.cached_len(), 1);

  // Hold 6 channels open concurrently so releasing them populates 6 cached kernels.
  let pairs: Vec<_> = (0..6).map(|_| pool.channel()).collect();
  for (i, (tx, rx)) in pairs.into_iter().enumerate() {
    tx.send(i).expect("send");
    assert_eq!(rx.recv().expect("recv"), i);
  }
  assert_eq!(pool.cached_len(), 6);

  assert_eq!(pool.trim_to(2), 4);
  assert_eq!(pool.cached_len(), 2);

  assert_eq!(pool.trim_to(5), 0);
  assert_eq!(pool.cached_len(), 2);

  assert_eq!(pool.trim_to(0), 2);
  assert_eq!(pool.cached_len(), 0);

  // Pool remains reusable after draining to zero.
  let (tx, rx) = pool.channel();
  tx.send(42).expect("send");
  assert_eq!(rx.recv().expect("recv"), 42);
  assert_eq!(pool.cached_len(), 1);
}
