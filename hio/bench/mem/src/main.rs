//! Isolated-process memory benchmark.
//!
//! `--role all` (default) compares idle-connection memory across runtimes.
//! `--role chan-resident` measures channel resident memory, spawning one
//! `--role chan-resident-child --target hio|cf|flood` process per arm so an
//! allocator free list from one arm cannot shrink another.
//!
//! Run it with `cargo run -p hio_bench_mem --profile bench`. The orchestrator
//! reaps its `server`/`client` children from `Pair::drop`, so the binary needs
//! unwinding; `[profile.bench]` pins `panic = "unwind"` while matching release
//! on `opt-level`, `lto` and `codegen-units`, keeping the RSS readings on the
//! release footing. Any abort profile is rejected at compile time below.

#![expect(
  clippy::disallowed_macros,
  reason = "benchmark binary reports results on stdout and communicates over child pipes"
)]

// `Pair::drop` reaps both bench children, and `panic = "abort"` skips `Drop`
// entirely: a server blocked in `accept` would outlive the orchestrator.
// Build this benchmark with `--profile bench`, which pins `panic = "unwind"`.
#[cfg(panic = "abort")]
compile_error!("hio_bench_mem requires panic=unwind: run with --profile bench");

mod alloc;
mod chan;
mod client;
mod proto;
mod rss;
mod server;

use std::env;

use crate::{
  chan::{run_chan_resident, run_chan_resident_child},
  client::{run_client, run_pair},
  proto::{DEFAULT_CONN, DEFAULT_PORT_CNT},
  server::{run_hio_idle_server, run_hio_readable_server, run_tokio_server},
};

fn main() {
  let mut role = String::from("all");
  let mut rt_li = vec![
    String::from("tokio-buf"),
    String::from("tokio-readable"),
    String::from("hio-readable"),
    String::from("hio-idle"),
  ];
  let mut ports_raw = String::new();
  let mut target = String::new();
  let mut conn_cnt = DEFAULT_CONN;
  let mut port_cnt = DEFAULT_PORT_CNT;

  let mut arg_li = env::args().skip(1);
  while let Some(arg) = arg_li.next() {
    match arg.as_str() {
      "--role" => role = arg_li.next().expect("--role value"),
      "--rt" => {
        let raw = arg_li.next().expect("--rt value");
        rt_li = raw
          .split(',')
          .filter(|item| !item.is_empty())
          .map(String::from)
          .collect();
      }
      "--ports" => ports_raw = arg_li.next().expect("--ports value"),
      "--conn" => {
        conn_cnt = arg_li
          .next()
          .expect("--conn value")
          .parse()
          .expect("positive integer --conn");
      }
      "--port-cnt" => {
        port_cnt = arg_li
          .next()
          .expect("--port-cnt value")
          .parse()
          .expect("positive integer --port-cnt");
      }
      "--target" => target = arg_li.next().expect("--target value"),
      other => panic!("unexpected argument: {other}"),
    }
  }

  if conn_cnt == 0 || port_cnt == 0 {
    panic!("--conn and --port-cnt must be positive");
  }
  rss::raise_nofile(conn_cnt);
  match role.as_str() {
    "server" => {
      let rt_name = rt_li.first().expect("server --rt");
      match rt_name.as_str() {
        "tokio-buf" => run_tokio_server("tokio-buf", true, conn_cnt, port_cnt),
        "tokio-readable" => run_tokio_server("tokio-readable", false, conn_cnt, port_cnt),
        "hio-readable" => run_hio_readable_server(conn_cnt, port_cnt),
        "hio-idle" => run_hio_idle_server(conn_cnt, port_cnt),
        other => panic!("unknown runtime: {other}"),
      }
    }
    "client" => run_client(&ports_raw, conn_cnt),
    "chan-resident" => {
      let exe = env::current_exe().expect("current_exe");
      run_chan_resident(&exe);
    }
    "chan-resident-child" => {
      assert!(!target.is_empty(), "chan-resident-child requires --target");
      run_chan_resident_child(&target);
    }
    "all" => {
      assert!(!rt_li.is_empty(), "--rt must specify at least one runtime");
      let exe = env::current_exe().expect("current_exe");
      let mut row_li = Vec::with_capacity(rt_li.len());
      for rt_name in &rt_li {
        row_li.push(run_pair(&exe, rt_name, conn_cnt, port_cnt));
      }
      let baseline_parity = &row_li[0].parity;
      for row in &row_li {
        assert_eq!(
          &row.parity, baseline_parity,
          "cross-runtime parity mismatch"
        );
      }
      println!(
        "| runtime | conn | idle_heap (KiB) | peak_heap (KiB) | per_conn_heap (B) | idle_rss (KiB) | per_conn_rss (B) | t4_reclaim (%) |"
      );
      println!("| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |");
      for row in &row_li {
        println!(
          "| {} | {} | {:.1} | {:.1} | {} | {:.1} | {} | {} |",
          row.rt,
          row.conn,
          row.idle_heap_kb,
          row.peak_heap_kb,
          row.per_conn_heap_b,
          row.idle_rss_kb,
          row.per_conn_rss_b,
          row.reclaim_pct
        );
      }
    }
    other => panic!("unknown --role: {other}"),
  }
}
