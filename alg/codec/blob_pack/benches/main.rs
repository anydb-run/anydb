use std::{hint::black_box, time::Instant};

use blob_pack::{PackBuilder, PackView};

fn main() {
  let mut builder = PackBuilder::new(1, 6).expect("builder");
  let payload = vec![0x5Au8; 1024];
  let count = 4_096u64;
  let mut id_li = Vec::with_capacity(count as usize);
  for i in 0..count {
    let id = i + 1;
    builder.push(id, &payload).expect("push");
    id_li.push(id);
  }
  let raw = builder.finish().expect("finish");
  let view = PackView::from_bytes(&raw).expect("view");
  let mut batch_out = vec![None; id_li.len()];

  let rounds = 25usize;
  let t0 = Instant::now();
  for _ in 0..rounds {
    for &id in &id_li {
      black_box(view.index().locate(black_box(id)));
    }
  }
  let locate_scalar = t0.elapsed();

  let t1 = Instant::now();
  for _ in 0..rounds {
    view
      .index()
      .locate_batch(black_box(&id_li), black_box(&mut batch_out));
  }
  let locate_batch = t1.elapsed();

  println!("entries={count} bytes={}", raw.len());
  println!(
    "locate({} queries): single={locate_scalar:?} batch_simd={locate_batch:?}",
    rounds * id_li.len()
  );
}
