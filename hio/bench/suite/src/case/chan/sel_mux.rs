//! Four-channel `Select` and `Multiplex` scenes modelled on the crossfire
//! suite: four bounded senders feed one selector that drains calibration
//! sized batches, with the checksum asserting zero message loss.

use std::hint::black_box;

#[cfg(feature = "bench-chan")]
use crossfire::{
  MTx as CfMTx, mpsc as cf_mpsc,
  select::{Multiplex as CfMultiplex, Mux as CfMux, Select as CfSelect, SelectMode as CfMode},
};
#[cfg(feature = "bench-hiochan")]
use hio_chan::{
  Multiplex as HioMultiplex, Select as HioSelect, SelectMode as HioMode, mpsc as hio_mpsc,
};

use super::{
  block::{stamp, stamped_sum},
  pool::spawn,
};
#[cfg(feature = "bench-chan")]
use crate::lib_meta::META_CROSSFIRE_BLOCK;
#[cfg(feature = "bench-hiochan")]
use crate::lib_meta::META_HIO_CHAN_BLOCK;
use crate::{
  Registry, RowMeta,
  base::{SyncCase, Work},
};

/// Channel count of every select and multiplex scene.
#[cfg(any(feature = "bench-chan", feature = "bench-hiochan"))]
const CH_CNT: usize = 4;
/// Capacity of the underlying channels.
#[cfg(any(feature = "bench-chan", feature = "bench-hiochan"))]
const BOUND: usize = 100;
/// Scene ids shared by every implementation of the selection matrix.
#[cfg(any(feature = "bench-chan", feature = "bench-hiochan"))]
const SCENE_RR: &str = "chan/select4_rr";
#[cfg(any(feature = "bench-chan", feature = "bench-hiochan"))]
const SCENE_RAND: &str = "chan/select4_rand";
#[cfg(any(feature = "bench-chan", feature = "bench-hiochan"))]
const SCENE_BIAS: &str = "chan/select4_bias";
#[cfg(any(feature = "bench-chan", feature = "bench-hiochan"))]
const SCENE_MULTIPLEX: &str = "chan/multiplex4";

/// Spawns one sender thread per channel stamping `worker << 32 | seq`.
///
/// The send expression expands at the call site, so method resolution sees
/// the concrete sender type without extra type annotations.
#[cfg(any(feature = "bench-chan", feature = "bench-hiochan"))]
macro_rules! spawn_sender_li {
  ($tx_li:expr, $share:expr, |$tx:ident, $v:ident| $send:expr) => {{
    let share = $share;
    $tx_li
      .into_iter()
      .enumerate()
      .map(|(worker, $tx)| {
        spawn(move || {
          for i in 0..share {
            let $v = stamp(worker, i);
            $send;
          }
        })
      })
      .collect::<Vec<_>>()
  }};
}

/// `crossfire` selector over four bounded mpsc receivers.
#[cfg(feature = "bench-chan")]
struct CfSelectCase(CfMode);

#[cfg(feature = "bench-chan")]
impl SyncCase for CfSelectCase {
  const NAME: &'static str = "crossfire";
  fn run(&mut self, iter: u64) -> u64 {
    let mut rx_li = Vec::with_capacity(CH_CNT);
    let mut tx_li = Vec::with_capacity(CH_CNT);
    for _ in 0..CH_CNT {
      let (tx, rx) = cf_mpsc::bounded_blocking::<u64>(BOUND);
      tx_li.push(tx);
      rx_li.push(rx);
    }
    let mut sel = CfSelect::new_with(self.0);
    for rx in &rx_li {
      sel.add(rx);
    }
    let share = (iter / CH_CNT as u64).max(1);
    let total = share * CH_CNT as u64;
    let handle_li = spawn_sender_li!(tx_li, share, |tx, v| tx.send(v).unwrap());
    let mut checksum = 0_u64;
    let mut got = 0_u64;
    while got < total {
      match sel.select() {
        Ok(res) => {
          for rx in &rx_li {
            if res == *rx {
              match rx.read_select(res) {
                Ok(v) => {
                  checksum = checksum.wrapping_add(v);
                  got += 1;
                }
                // The channel closed after its sender finished: drop the slot.
                Err(_) => sel.remove(rx),
              }
              break;
            }
          }
        }
        Err(_) => break,
      }
    }
    for h in handle_li {
      h.recv();
    }
    assert_eq!(got, total, "select lost messages");
    assert_eq!(
      checksum,
      stamped_sum(CH_CNT, share),
      "select checksum drift"
    );
    black_box(checksum);
    total
  }
}

/// `hio_chan` selector over four bounded mpsc receivers.
#[cfg(feature = "bench-hiochan")]
struct HioSelectCase(HioMode);

#[cfg(feature = "bench-hiochan")]
impl SyncCase for HioSelectCase {
  const NAME: &'static str = "hio-chan";
  fn run(&mut self, iter: u64) -> u64 {
    let mut rx_li = Vec::with_capacity(CH_CNT);
    let mut tx_li = Vec::with_capacity(CH_CNT);
    for _ in 0..CH_CNT {
      let (tx, rx) = hio_mpsc::bounded_block::<u64>(BOUND);
      tx_li.push(tx);
      rx_li.push(rx);
    }
    let mut sel = HioSelect::new(self.0);
    for (idx, rx) in rx_li.iter().enumerate() {
      // Nothing is ever removed here, so the assigned slot must stay in step
      // with the receiver index used to drain the selected token.
      assert_eq!(sel.add(rx).expect("fresh slot"), idx, "select slot order");
    }
    let share = (iter / CH_CNT as u64).max(1);
    let total = share * CH_CNT as u64;
    let handle_li = spawn_sender_li!(tx_li, share, |tx, v| tx.send(v).unwrap());
    let mut checksum = 0_u64;
    let mut got = 0_u64;
    while got < total {
      // Channels close only after their sender exits, and the loop stops at
      // the message total before any close can drain the last slot, so the
      // selector either delivers a token or a lost-message bug aborts here.
      let tok = sel.select().unwrap();
      let slot = tok.slot_idx();
      checksum = checksum.wrapping_add(tok.recv(&rx_li[slot]));
      got += 1;
    }
    for h in handle_li {
      h.recv();
    }
    assert_eq!(got, total, "select lost messages");
    assert_eq!(
      checksum,
      stamped_sum(CH_CNT, share),
      "select checksum drift"
    );
    black_box(checksum);
    total
  }
}

/// `crossfire` multiplex stream over four bounded mpsc channels.
#[cfg(feature = "bench-chan")]
struct CfMultiplexCase;

#[cfg(feature = "bench-chan")]
impl SyncCase for CfMultiplexCase {
  const NAME: &'static str = "crossfire";
  fn run(&mut self, iter: u64) -> u64 {
    let mut mp = CfMultiplex::<cf_mpsc::Array<u64>>::new();
    let mut tx_li: Vec<CfMTx<CfMux<cf_mpsc::Array<u64>>>> = Vec::with_capacity(CH_CNT);
    for _ in 0..CH_CNT {
      tx_li.push(mp.bounded_tx(BOUND));
    }
    let share = (iter / CH_CNT as u64).max(1);
    let total = share * CH_CNT as u64;
    let handle_li = spawn_sender_li!(tx_li, share, |tx, v| tx.send(v).unwrap());
    let mut checksum = 0_u64;
    let mut got = 0_u64;
    while got < total {
      match mp.recv() {
        Ok(v) => {
          checksum = checksum.wrapping_add(v);
          got += 1;
        }
        Err(_) => break,
      }
    }
    for h in handle_li {
      h.recv();
    }
    assert_eq!(got, total, "multiplex lost messages");
    assert_eq!(
      checksum,
      stamped_sum(CH_CNT, share),
      "multiplex checksum drift"
    );
    black_box(checksum);
    total
  }
}

/// `hio_chan` weighted multiplex stream over four bounded mpsc channels.
#[cfg(feature = "bench-hiochan")]
struct HioMultiplexCase;

#[cfg(feature = "bench-hiochan")]
impl SyncCase for HioMultiplexCase {
  const NAME: &'static str = "hio-chan";
  fn run(&mut self, iter: u64) -> u64 {
    let mut mux = HioMultiplex::<hio_mpsc::Ring<u64>>::new();
    let mut tx_li = Vec::with_capacity(CH_CNT);
    for _ in 0..CH_CNT {
      tx_li.push(mux.bounded_tx(BOUND));
    }
    let share = (iter / CH_CNT as u64).max(1);
    let total = share * CH_CNT as u64;
    let handle_li = spawn_sender_li!(tx_li, share, |tx, v| tx.send(v).unwrap());
    let mut checksum = 0_u64;
    let mut got = 0_u64;
    while got < total {
      match mux.recv() {
        Ok(v) => {
          checksum = checksum.wrapping_add(v);
          got += 1;
        }
        Err(_) => break,
      }
    }
    for h in handle_li {
      h.recv();
    }
    assert_eq!(got, total, "multiplex lost messages");
    assert_eq!(
      checksum,
      stamped_sum(CH_CNT, share),
      "multiplex checksum drift"
    );
    black_box(checksum);
    total
  }
}

/// Registers the select and multiplex scenes.
pub(crate) fn reg(reg: &mut Registry) {
  #[cfg(feature = "bench-chan")]
  {
    reg.set_meta(META_CROSSFIRE_BLOCK);
    reg.sync(SCENE_RR, Work::Msg, vec![], || CfSelectCase(CfMode::RR));
    reg.sync(SCENE_RAND, Work::Msg, vec![], || CfSelectCase(CfMode::Rand));
    reg.sync(SCENE_BIAS, Work::Msg, vec![], || CfSelectCase(CfMode::Bias));
    reg.sync(SCENE_MULTIPLEX, Work::Msg, vec![], || CfMultiplexCase);
  }
  #[cfg(feature = "bench-hiochan")]
  {
    reg.set_meta(META_HIO_CHAN_BLOCK);
    reg.sync(SCENE_RR, Work::Msg, vec![], || HioSelectCase(HioMode::Rr));
    reg.sync(SCENE_RAND, Work::Msg, vec![], || {
      HioSelectCase(HioMode::Rand)
    });
    reg.sync(SCENE_BIAS, Work::Msg, vec![], || {
      HioSelectCase(HioMode::Bias)
    });
    reg.sync(SCENE_MULTIPLEX, Work::Msg, vec![], || HioMultiplexCase);
  }
  reg.set_meta(RowMeta::default());
}
