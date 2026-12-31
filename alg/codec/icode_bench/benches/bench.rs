//! icode vs bitcode on the rust_serialization_benchmark datasets.
//!
//! `cargo bench -p icode_bench -- [dataset]`

use std::{
  env::args,
  hint::black_box,
  io::Write,
  time::{Duration, Instant},
};

use icode_bench::{
  Generate,
  data::{
    log::{BorrowLogs, Log, Logs},
    mesh::{Mesh, Triangle},
    minecraft::{BorrowPlayers, Player, Players},
    mk48::{Update, Updates},
  },
  generate_vec, rng,
};
use libflate::zlib::Encoder;
use zstd::stream::encode_all;

const SAMPLE_N: usize = 25;
const SAMPLE_TIME: Duration = Duration::from_millis(40);

/// Median nanoseconds per call.
fn time(mut f: impl FnMut()) -> f64 {
  let t = Instant::now();
  let mut iters = 0u64;
  while t.elapsed() < SAMPLE_TIME {
    f();
    iters += 1;
  }
  let iters = iters.max(1);
  let mut li: Vec<f64> = (0..SAMPLE_N)
    .map(|_| {
      let t = Instant::now();
      for _ in 0..iters {
        f();
      }
      t.elapsed().as_nanos() as f64 / iters as f64
    })
    .collect();
  li.sort_by(f64::total_cmp);
  li[SAMPLE_N / 2]
}

fn zlib(b: &[u8]) -> usize {
  let mut e = Encoder::new(Vec::new()).unwrap_or_else(|_| unreachable!());
  e.write_all(b).unwrap_or_default();
  e.finish()
    .into_result()
    .map(|v| v.len())
    .unwrap_or_default()
}

fn zstd_len(b: &[u8]) -> usize {
  encode_all(b, 0).map(|v| v.len()).unwrap_or_default()
}

struct Row {
  name: &'static str,
  ser: f64,
  de: f64,
  borrow: Option<f64>,
  size: usize,
  zlib: usize,
  zstd: usize,
  zstd_ns: f64,
}

fn fmt_ns(ns: f64) -> String {
  if ns >= 1e6 {
    format!("{:.3} ms", ns / 1e6)
  } else {
    format!("{:.2} µs", ns / 1e3)
  }
}

fn row(name: &'static str, bytes: &[u8], ser: f64, de: f64, borrow: Option<f64>) -> Row {
  Row {
    name,
    ser,
    de,
    borrow,
    size: bytes.len(),
    zlib: zlib(bytes),
    zstd: zstd_len(bytes),
    zstd_ns: time(|| {
      black_box(zstd_len(black_box(bytes)));
    }),
  }
}

fn print(set: &str, li: &[Row]) {
  println!("\n## {set}\n");
  println!("| lib | serialize | deserialize | borrow | size | zlib | zstd | zstd time |");
  println!("|---|--:|--:|--:|--:|--:|--:|--:|");
  for r in li {
    println!(
      "| {} | {} | {} | {} | {} | {} | {} | {} |",
      r.name,
      fmt_ns(r.ser),
      fmt_ns(r.de),
      r.borrow.map_or("-".into(), fmt_ns),
      r.size,
      r.zlib,
      r.zstd,
      fmt_ns(r.zstd_ns)
    );
  }
  if let [b, i] = li {
    let pct = |a: f64, b: f64| format!("{:+.1}%", (a / b - 1.0) * 100.0);
    println!(
      "| icode vs bitcode | {} | {} | {} | {} | {} | {} | {} |",
      pct(i.ser, b.ser),
      pct(i.de, b.de),
      match (i.borrow, b.borrow) {
        (Some(x), Some(y)) => pct(x, y),
        _ => "-".into(),
      },
      pct(i.size as f64, b.size as f64),
      pct(i.zlib as f64, b.zlib as f64),
      pct(i.zstd as f64, b.zstd as f64),
      pct(i.zstd_ns, b.zstd_ns),
    );
  }
}

macro_rules! bench_set {
  ($set:expr, $data:expr, $ty:ty $(, $bty:ident)?) => {{
    let data: $ty = $data;
    let mut li = Vec::new();

    let mut buf = bitcode::Buffer::new();
    let bytes = buf.encode(&data).to_vec();
    assert!(buf.decode::<$ty>(&bytes).is_ok_and(|v| v == data));
    let ser = time(|| {
      black_box(buf.encode(black_box(&data)));
    });
    let de = time(|| {
      black_box(buf.decode::<$ty>(black_box(&bytes)).ok());
    });
    let borrow = None$(.or_else(|| {
      let bdata = $bty::from(&data);
      assert_eq!(bitcode::encode(&bdata), bytes);
      Some(time(|| {
        black_box(buf.decode::<$bty>(black_box(&bytes)).ok());
      }))
    }))?;
    li.push(row("bitcode 0.6.9", &bytes, ser, de, borrow));

    let mut buf = icode::Buffer::new();
    let bytes = buf.encode(&data).to_vec();
    assert!(buf.decode::<$ty>(&bytes).is_ok_and(|v| v == data), "icode roundtrip");
    let ser = time(|| {
      black_box(buf.encode(black_box(&data)));
    });
    let de = time(|| {
      black_box(buf.decode::<$ty>(black_box(&bytes)).ok());
    });
    let borrow = None$(.or_else(|| {
      let bdata = $bty::from(&data);
      assert_eq!(icode::encode(&bdata), bytes, "borrowed encodes like owned");
      assert!(buf.decode::<$bty>(&bytes).is_ok_and(|v| v == bdata));
      Some(time(|| {
        black_box(buf.decode::<$bty>(black_box(&bytes)).ok());
      }))
    }))?;
    li.push(row("icode", &bytes, ser, de, borrow));
    print($set, &li);
  }};
}

fn fnv64(b: &[u8]) -> u64 {
  let mut h = 0xCBF2_9CE4_8422_2325u64;
  for &x in b {
    h ^= u64::from(x);
    h = h.wrapping_mul(0x0100_0000_01B3);
  }
  h
}

fn main() {
  let parity = args().any(|a| a == "--parity");
  let filter: Vec<String> = args().skip(1).filter(|a| !a.starts_with('-')).collect();
  let on = |s: &str| filter.is_empty() || filter.iter().any(|f| s.contains(f.as_str()));

  if parity {
    let logs = Logs {
      logs: generate_vec::<_, Log>(&mut rng(), 10_000..10_001),
    };
    let mesh = Mesh {
      triangles: generate_vec::<_, Triangle>(&mut rng(), 125_000..125_001),
    };
    let mc = Players {
      players: generate_vec::<_, Player>(&mut rng(), 500..501),
    };
    let mk48 = Updates {
      updates: generate_vec::<_, Update>(&mut rng(), 1000..1001),
    };
    for (name, bytes) in [
      ("log", icode::encode(&logs)),
      ("mesh", icode::encode(&mesh)),
      ("minecraft_savedata", icode::encode(&mc)),
      ("mk48", icode::encode(&mk48)),
    ] {
      println!(
        "parity {name}: len={} fnv64={:016x}",
        bytes.len(),
        fnv64(&bytes)
      );
    }
    return;
  }

  if on("log") {
    bench_set!(
      "log",
      Logs {
        logs: generate_vec::<_, Log>(&mut rng(), 10_000..10_001),
      },
      Logs,
      BorrowLogs
    );
  }
  if on("mesh") {
    bench_set!(
      "mesh",
      Mesh {
        triangles: generate_vec::<_, Triangle>(&mut rng(), 125_000..125_001),
      },
      Mesh
    );
  }
  if on("minecraft") {
    bench_set!(
      "minecraft_savedata",
      Players {
        players: generate_vec::<_, Player>(&mut rng(), 500..501),
      },
      Players,
      BorrowPlayers
    );
  }
  if on("mk48") {
    bench_set!(
      "mk48",
      Updates {
        updates: generate_vec::<_, Update>(&mut rng(), 1000..1001),
      },
      Updates
    );
  }
  <() as Generate>::generate(&mut rng());
}
