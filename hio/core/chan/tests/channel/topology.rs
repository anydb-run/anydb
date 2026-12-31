//! Orthogonal `spsc`/`mpsc`/`mpmc` topology constructors and Rust 2024 unified trait dispatch tests.

use hio_chan::{AsyncRxOp, AsyncTxOp, BlockRx, BlockTx, mpmc, mpsc, spsc};
use hio_test_support::block_on_once;

fn send_recv_block_generic<S: BlockTx<u32>, R: BlockRx<u32>>(tx: &S, rx: &R, v: u32) {
  tx.send(v).expect("generic send");
  assert_eq!(rx.recv().expect("generic recv"), v);
}

fn send_recv_async_generic<S: AsyncTxOp<u32>, R: AsyncRxOp<u32>>(tx: &mut S, rx: &mut R, v: u32) {
  block_on_once(tx.send(v)).expect("generic async send");
  assert_eq!(block_on_once(rx.recv()).expect("generic async recv"), v);
}

#[test]
fn topology_constructors_and_unified_traits() {
  let (stx, srx) = spsc::bounded_block(4);
  send_recv_block_generic(&stx, &srx, 1);

  let (stx1, srx1) = spsc::one_block();
  send_recv_block_generic(&stx1, &srx1, 2);

  let (stxu, srxu) = spsc::unbounded_block();
  send_recv_block_generic(&stxu, &srxu, 3);

  let (mut asx, mut asr) = spsc::bounded_async(4);
  send_recv_async_generic(&mut asx, &mut asr, 4);

  let (mut asx1, mut asr1) = spsc::one_async();
  send_recv_async_generic(&mut asx1, &mut asr1, 5);

  let (mut asxu, mut asru) = spsc::unbounded_async();
  send_recv_async_generic(&mut asxu, &mut asru, 6);

  let (mtx, mrx) = mpsc::bounded_block(4);
  send_recv_block_generic(&mtx, &mrx, 7);

  let (mtx1, mrx1) = mpsc::one_block();
  send_recv_block_generic(&mtx1, &mrx1, 8);

  let (mtxu, mrxu) = mpsc::unbounded_block();
  send_recv_block_generic(&mtxu, &mrxu, 9);

  let (mut amx, mut amr) = mpsc::bounded_async(4);
  send_recv_async_generic(&mut amx, &mut amr, 10);

  let (mmtx, mmrx) = mpmc::bounded_block(4);
  send_recv_block_generic(&mmtx, &mmrx, 11);

  let (mmtx1, mmrx1) = mpmc::one_block();
  send_recv_block_generic(&mmtx1, &mmrx1, 12);

  let (mmtxu, mmrxu) = mpmc::unbounded_block();
  send_recv_block_generic(&mmtxu, &mmrxu, 13);

  let (mut ammx, mut ammr) = mpmc::bounded_async(4);
  send_recv_async_generic(&mut ammx, &mut ammr, 14);

  // Generic `new::<Flavor, Tx, Rx>()` builders.
  type OnePair = (hio_chan::Tx<spsc::One<u32>>, hio_chan::Rx<spsc::One<u32>>);
  let (g_tx, g_rx): OnePair = spsc::new();
  send_recv_block_generic(&g_tx, &g_rx, 15);
}
