//! Profiling loop: `cargo run --profile bench -p icode_bench --example prof -- <set> <enc|dec|borrow> [bitcode]`

use std::{env::args, hint::black_box};

use icode_bench::{
  data::{
    log::{BorrowLogs, Log, Logs},
    mesh::{Mesh, Triangle},
    minecraft::{BorrowPlayers, Player, Players},
    mk48::{Update, Updates},
  },
  generate_vec, rng,
};

const ITER: usize = 1 << 30;

macro_rules! run {
  ($op:expr, $data:expr, $ty:ty, $bty:ty) => {{
    let data: $ty = $data;
    if std::env::args().nth(3).is_some_and(|a| a == "bitcode") {
      let mut buf = bitcode::Buffer::new();
      let bytes = buf.encode(&data).to_vec();
      for _ in 0..ITER {
        match $op {
          "enc" => {
            black_box(buf.encode(black_box(&data)));
          }
          _ => {
            black_box(buf.decode::<$ty>(black_box(&bytes)).ok());
          }
        }
      }
    }
    let mut buf = icode::Buffer::new();
    let bytes = buf.encode(&data).to_vec();
    for _ in 0..ITER {
      match $op {
        "enc" => {
          black_box(buf.encode(black_box(&data)));
        }
        "dec" => {
          black_box(buf.decode::<$ty>(black_box(&bytes)).ok());
        }
        _ => {
          black_box(buf.decode::<$bty>(black_box(&bytes)).ok());
        }
      }
    }
  }};
}

fn main() {
  let a: Vec<String> = args().collect();
  let set = a.get(1).map_or("log", String::as_str);
  let op = a.get(2).map_or("enc", String::as_str);
  match set {
    "log" => run!(
      op,
      Logs {
        logs: generate_vec::<_, Log>(&mut rng(), 10_000..10_001)
      },
      Logs,
      BorrowLogs
    ),
    "mesh" => run!(
      op,
      Mesh {
        triangles: generate_vec::<_, Triangle>(&mut rng(), 125_000..125_001)
      },
      Mesh,
      Mesh
    ),
    "minecraft" => run!(
      op,
      Players {
        players: generate_vec::<_, Player>(&mut rng(), 500..501)
      },
      Players,
      BorrowPlayers
    ),
    _ => run!(
      op,
      Updates {
        updates: generate_vec::<_, Update>(&mut rng(), 1000..1001)
      },
      Updates,
      Updates
    ),
  }
}
