//! WFQ group accounting: per-poll virtual-time charge and equal-share rotation.

#![cfg(feature = "std")]

use core::num::NonZeroU32;

use hio_exec::{
  __test_group::{__REBASE_THRESHOLD as REBASE_THRESHOLD, TestGroupTable as SchedGroupTable},
  DEFAULT_PREEMPT_SLICE_NS, SchedGroup,
};

const SLICE_NS: u64 = 500_000;
const FIXED_DT_NS: u64 = 1_000;
const ROUNDS: usize = 8;

#[test]
fn charge_clamps_wall_clock_delta_to_slice() {
  let mut tbl = SchedGroupTable::new();
  tbl.charge(1, 10_000_000, SLICE_NS, 0b0010);
  assert_eq!(tbl.vruntime_li()[1], SLICE_NS);
}

#[test]
fn charge_zero_slice_uses_default_cap() {
  let mut tbl = SchedGroupTable::new();
  tbl.charge(1, 10_000_000, 0, 0b0010);
  assert_eq!(tbl.vruntime_li()[1], DEFAULT_PREEMPT_SLICE_NS);
}

#[test]
fn charge_zero_slice_keeps_share_ratio() {
  let g1 = SchedGroup::from_raw(1).expect("group 1 is valid");
  for slice_ns in [0, DEFAULT_PREEMPT_SLICE_NS] {
    let mut tbl = SchedGroupTable::new();
    tbl.set_share(g1, NonZeroU32::new(2000).expect("share is non-zero"));
    tbl.charge(1, 1_000, slice_ns, 0b0110);
    tbl.charge(2, 1_000, slice_ns, 0b0110);
    assert_eq!(tbl.vruntime_li()[2], 1_000);
    assert_eq!(tbl.vruntime_li()[1], 500);
  }
}

#[test]
fn equal_share_wfq_rotates_every_group_evenly() {
  let mut tbl = SchedGroupTable::new();
  tbl.set_non_default_mask(0b1110);
  let mut picked_li = [0_u64; 4];
  for _ in 0..(4 * ROUNDS) {
    let gid = tbl.pick_wfq(true).expect("group 0 is always active");
    picked_li[gid] += 1;
    tbl.charge(gid, FIXED_DT_NS, FIXED_DT_NS, 0b1111);
  }
  for (gid, &cnt) in picked_li.iter().enumerate() {
    assert_eq!(
      cnt, ROUNDS as u64,
      "group {gid} must be picked exactly {ROUNDS} times"
    );
  }
}

#[test]
fn charge_only_debits_the_charged_group_below_threshold() {
  let mut tbl = SchedGroupTable::new();
  tbl.set_vruntime_li([4, 7, 11, 13, 0, 0, 0, 0]);
  tbl.charge(1, FIXED_DT_NS, FIXED_DT_NS, 0b1111);
  assert_eq!(tbl.vruntime_li(), &[4, 7 + FIXED_DT_NS, 11, 13, 0, 0, 0, 0]);
}

#[test]
fn charge_keeps_rebase_semantics_in_two_steps() {
  let mut tbl = SchedGroupTable::new();
  tbl.set_vruntime_li([3, REBASE_THRESHOLD - 500, 5, 0, 0, 0, 0, 0]);
  tbl.charge(1, FIXED_DT_NS, FIXED_DT_NS, 0b0111);
  assert_eq!(
    tbl.vruntime_li(),
    &[3, REBASE_THRESHOLD + 500, 5, 0, 0, 0, 0, 0]
  );

  let mut tbl = SchedGroupTable::new();
  let base = REBASE_THRESHOLD + 100;
  tbl.set_vruntime_li([base, base + 100, base + 200, base + 800, 0, 0, 0, 0]);
  tbl.charge(3, FIXED_DT_NS, FIXED_DT_NS, 0b1111);
  assert_eq!(
    tbl.vruntime_li(),
    &[0, 100, 200, 800 + FIXED_DT_NS, 0, 0, 0, 0]
  );
  assert!(
    tbl.vruntime_li()[..4].windows(2).all(|w| w[0] < w[1]),
    "rebase must keep the strict group order that `pick_wfq` walks"
  );
}

#[test]
fn charge_rebases_even_when_the_charged_group_drained() {
  let mut tbl = SchedGroupTable::new();
  tbl.set_vruntime_li([REBASE_THRESHOLD + 9, REBASE_THRESHOLD + 5, 0, 0, 0, 0, 0, 0]);
  tbl.charge(1, FIXED_DT_NS, FIXED_DT_NS, 0b0001);
  assert_eq!(tbl.vruntime_li(), &[0, 996, 0, 0, 0, 0, 0, 0]);
}
