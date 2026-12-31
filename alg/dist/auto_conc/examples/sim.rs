//! Adaptive per-slot scheduling demo: acquire lease, report first-byte TTFT, handle 429 cooldown, and read snapshots
//!
//! cargo run -p auto_conc --example sim

use std::time::Duration;

use auto_conc::{Acquire, DEFAULT_MAX, Hub, Outcome, Prio, SlotSet};
use hio_trait::IoResult;

#[path = "../tests/common/mod.rs"]
mod common;

fn main() -> IoResult<()> {
  common::block_on(async {
    let hub = Hub::new(2, DEFAULT_MAX);
    let mut avoid = SlotSet::new(2);

    // Acquire first healthy slot with default New priority
    if let Acquire::Lease(mut lease) = hub.acquire(Prio::New, &avoid).await {
      let slot = lease.slot();
      // Feed TTFT right after the first response data chunk arrives
      lease.on_first_byte(Duration::from_millis(120));
      // Simulate upstream 429 on this slot and capture suggested cooldown
      let wait = lease.settle(Outcome::Congest {
        severity: 1.0,
        retry_after: Some(Duration::from_millis(50)),
        tok: 0,
      });
      avoid.set(slot);
      println!("slot {slot} backed off, cool={wait:?}");
    }

    // Retry avoids the cooled slot and picks the remaining slot immediately
    if let Acquire::Lease(mut lease) = hub.acquire(Prio::Retry, &avoid).await {
      let slot = lease.slot();
      lease.on_first_byte(Duration::from_millis(90));
      lease.settle(Outcome::Ok { tok: 420 });
      println!("retry succeeded on slot {slot}");
    }

    let snap = hub.snap();
    println!("peak={} cap={} tok={}", snap.peak, snap.cap, snap.tok);
  })
}
