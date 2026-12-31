use std::{cmp::Reverse, collections::BinaryHeap, hint::black_box, time::Instant};

use loser_tree::LoserTree;

fn make_runs(k: usize, n: usize) -> Vec<Vec<u64>> {
  (0..k)
    .map(|i| (0..n).map(|j| (j as u64) * (k as u64) + i as u64).collect())
    .collect()
}

fn main() {
  for k in [32usize, 64usize] {
    let n = 4_096usize;
    let runs = make_runs(k, n);

    let mut pos = vec![1usize; k];
    let heads = (0..k).map(|i| Some(runs[i][0])).collect();
    let mut tree = LoserTree::with_ord(heads);
    let mut sum_lt = 0u64;
    let t0 = Instant::now();
    while let Some((idx, _)) = tree.peek_winner() {
      let next = if pos[idx] < n {
        let v = runs[idx][pos[idx]];
        pos[idx] += 1;
        Some(v)
      } else {
        None
      };
      if let Some((_, v)) = tree.replace_winner(next) {
        sum_lt = sum_lt.wrapping_add(v);
      }
    }
    let lt_elapsed = t0.elapsed();

    let mut pos_h = vec![1usize; k];
    let mut heap = BinaryHeap::with_capacity(k);
    for (i, run) in runs.iter().enumerate() {
      heap.push(Reverse((run[0], i)));
    }
    let mut sum_bh = 0u64;
    let t1 = Instant::now();
    while let Some(Reverse((v, idx))) = heap.pop() {
      sum_bh = sum_bh.wrapping_add(v);
      if pos_h[idx] < n {
        heap.push(Reverse((runs[idx][pos_h[idx]], idx)));
        pos_h[idx] += 1;
      }
    }
    let bh_elapsed = t1.elapsed();

    assert_eq!(black_box(sum_lt), black_box(sum_bh));
    println!(
      "k={k} total={}: loser_tree={lt_elapsed:?} binary_heap={bh_elapsed:?}",
      k * n
    );
  }
}
