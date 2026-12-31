//! Behaviour checks for bounded concurrent fanout (`run_bounded`, `P02`).

#![cfg(any(
  feature = "role-kv",
  feature = "role-sql",
  feature = "role-s3",
  feature = "role-compact",
  feature = "role-cron",
  feature = "role-worker",
  feature = "dns",
  feature = "mail_send"
))]

use core::time::Duration;
use std::{cell::Cell, rc::Rc};

use anydb_spi_kv::{KvErr, KvResult};
use anydb_srv::server::kv_remote::run_bounded;
use hio::time::sleep;

const ITEM_CNT: usize = 20;
const MAX_CONC: usize = 4;

#[hio::test]
async fn run_bounded_panicking_worker_never_returns_partial_results() {
  for panic_idx in [0_usize, 10, 19] {
    let item_li: Vec<usize> = (0..ITEM_CNT).collect();
    let res = run_bounded(item_li, MAX_CONC, move |idx| async move {
      if idx == panic_idx {
        panic!("bounded worker panics at index {idx}");
      }
      Ok(idx)
    })
    .await;
    let Err(err) = res else {
      panic!("panicking worker at index {panic_idx} must fail the whole batch");
    };
    let KvErr::Internal(msg) = err else {
      panic!("panicking worker at index {panic_idx} must surface an internal error");
    };
    assert!(
      msg.contains("bounded worker task failed"),
      "unexpected worker failure message: {msg}"
    );
  }
}

#[hio::test]
async fn run_bounded_out_of_order_failure_preserves_root_error_without_masking() {
  let started_cnt = Rc::new(Cell::new(0_usize));
  let item_li: Vec<usize> = (0..ITEM_CNT).collect();
  let res = run_bounded(item_li, MAX_CONC, {
    let started_cnt = Rc::clone(&started_cnt);
    move |idx| {
      let started_cnt = Rc::clone(&started_cnt);
      async move {
        started_cnt.set(started_cnt.get() + 1);
        if idx == 3 {
          return Err(KvErr::Unavailable(Box::from("shard down")));
        }
        // Item 0 finishes last so its slot stays empty when item 3 aborts the batch.
        let delay_ms: u64 = if idx == 0 { 5 } else { 1 };
        sleep(Duration::from_millis(delay_ms)).await;
        Ok(idx)
      }
    }
  })
  .await;
  let Err(err) = res else {
    panic!("out-of-order sibling failure must fail the batch");
  };
  assert_eq!(err, KvErr::Unavailable(Box::from("shard down")));
  assert!(
    started_cnt.get() < ITEM_CNT,
    "queued items must not start after abort: {}",
    started_cnt.get()
  );
}

#[hio::test]
async fn run_bounded_preserves_input_order_under_staggered_completion() {
  let item_li: Vec<usize> = (0..ITEM_CNT).collect();
  let out: KvResult<Vec<usize>> = run_bounded(item_li, MAX_CONC, move |idx| async move {
    let delay_ms = u64::try_from(ITEM_CNT - 1 - idx).unwrap_or(0);
    sleep(Duration::from_millis(delay_ms)).await;
    Ok(idx)
  })
  .await;
  let out = out.expect("staggered workers must all succeed");
  assert_eq!(out, (0..ITEM_CNT).collect::<Vec<_>>());
}
