//! Throughput and memory benchmark comparing `mcut` against mainstream Rust tokenizers.
//!
//! Run: `cargo run --profile bench -p mcut_bench`

mod alloc;

use alloc::{CountAlloc, max_rss_kb, reset_peak, snapshot};
use std::{
  env::{
    args,
    consts::{ARCH, OS},
    current_exe,
  },
  fmt::Write as _,
  fs::{create_dir_all, rename, write},
  hint::black_box,
  path::Path,
  process::Command,
  time::{Duration, Instant},
};

use ihash::hash64;
use mcut::{Cut, CutMode, MCUT};
use mcut_bench::{
  BenchResult, CaseResult, EngineResult,
  corpus::SAMPLE_SENTENCE_LI,
  engine::{
    BenchEngine, CaseKind, CharabiaEngine, JiebaEngine, McutSm, McutStream, McutVec, McutZh,
    UnicodeSegEngine,
  },
  parse_worker_output,
};

#[global_allocator]
static GLOBAL: CountAlloc = CountAlloc;

const TARGET_BENCH_TIME: Duration = Duration::from_millis(350);

struct ParityItem {
  case: &'static str,
  token_count: usize,
  stream_hash: String,
  vec_hash: String,
  matched: bool,
}

fn main() -> BenchResult<()> {
  let arg_li: Vec<String> = args().skip(1).collect();
  match arg_li.first().map(String::as_str) {
    Some("--worker") => {
      let Some(name) = arg_li.get(1).map(String::as_str) else {
        return Err("missing worker engine name".into());
      };
      run_worker(name)?;
      Ok(())
    }
    Some("--sample") => {
      print_sample_li();
      Ok(())
    }
    Some("--json") => {
      let Some(out_path) = arg_li.get(1).map(String::as_str) else {
        return Err("missing json output path".into());
      };
      let res_li = collect_all()?;
      let parity_li = collect_parity_li()?;
      write_json(Path::new(out_path), &res_li, &parity_li)?;
      Ok(())
    }
    None => {
      let res_li = collect_all()?;
      print_report(&res_li);
      Ok(())
    }
    Some(other) => Err(format!("unknown argument: {other}").into()),
  }
}

fn run_worker(name: &str) -> BenchResult<()> {
  match name {
    McutStream::NAME => exec_worker::<McutStream>(),
    McutSm::NAME => exec_worker::<McutSm>(),
    McutVec::NAME => exec_worker::<McutVec>(),
    McutZh::NAME => exec_worker::<McutZh>(),
    JiebaEngine::NAME => exec_worker::<JiebaEngine>(),
    CharabiaEngine::NAME => exec_worker::<CharabiaEngine>(),
    UnicodeSegEngine::NAME => exec_worker::<UnicodeSegEngine>(),
    other => Err(format!("unknown worker: {other}").into()),
  }
}

fn exec_worker<E: BenchEngine>() -> BenchResult<()> {
  reset_peak();
  let before = snapshot();
  let t0 = Instant::now();
  let engine = E::init()?;
  let init_ms = t0.elapsed().as_secs_f64() * 1000.0;
  let after = snapshot();
  let rss_kb = max_rss_kb().map_err(|err| format!("{}: max RSS: {err}", E::NAME))?;

  let live_kb = after.live_byte.saturating_sub(before.live_byte) as f64 / 1024.0;
  let peak_kb = after.peak_byte.saturating_sub(before.live_byte) as f64 / 1024.0;
  let init_alloc_count = after.alloc_count.saturating_sub(before.alloc_count);

  println!(
    "INIT|{}|{init_ms:.3}|{live_kb:.1}|{peak_kb:.1}|{init_alloc_count}|{rss_kb}",
    E::NAME
  );

  for &case in E::CASE_LI {
    let Some(_) = engine.run_case(case) else {
      return Err(format!("missing case {} for {}", case.id(), E::NAME).into());
    };
    let res = measure_case(&engine, case);
    println!(
      "CASE|{}|{}|{:.2}|{}|{}",
      E::NAME,
      res.case,
      res.mb_per_sec,
      res.call_alloc_count,
      res.call_alloc_byte
    );
  }
  Ok(())
}

fn measure_case<E: BenchEngine>(engine: &E, case: CaseKind) -> CaseResult {
  for _ in 0..8 {
    let _ = black_box(engine.run_case(case));
  }

  let mut batch = 1usize;
  loop {
    let t0 = Instant::now();
    for _ in 0..batch {
      let _ = black_box(engine.run_case(case));
    }
    let dt = t0.elapsed();
    if dt >= Duration::from_millis(60) || batch >= 1_000_000 {
      let scale = (TARGET_BENCH_TIME.as_secs_f64() / dt.as_secs_f64().max(1e-9)).max(1.0);
      batch = ((batch as f64) * scale).ceil() as usize;
      break;
    }
    batch *= 4;
  }

  let s0 = snapshot();
  for _ in 0..10 {
    let _ = black_box(engine.run_case(case));
  }
  let s1 = snapshot();
  let call_alloc_count = s1.alloc_count.saturating_sub(s0.alloc_count) / 10;
  let call_alloc_byte = s1.alloc_byte.saturating_sub(s0.alloc_byte) / 10;

  let mut best_mb_s = 0.0f64;
  let total_byte = (case.input().len() * batch) as f64;
  for _ in 0..3 {
    let t0 = Instant::now();
    for _ in 0..batch {
      let _ = black_box(engine.run_case(case));
    }
    let sec = t0.elapsed().as_secs_f64().max(1e-9);
    let mb_s = (total_byte / (1024.0 * 1024.0)) / sec;
    if mb_s > best_mb_s {
      best_mb_s = mb_s;
    }
  }

  CaseResult {
    case: case.id(),
    mb_per_sec: best_mb_s,
    call_alloc_count,
    call_alloc_byte,
  }
}

fn collect_all() -> BenchResult<Vec<EngineResult>> {
  let exe = current_exe()?;
  let engine_li = [
    McutStream::SPEC,
    McutSm::SPEC,
    McutVec::SPEC,
    McutZh::SPEC,
    JiebaEngine::SPEC,
    CharabiaEngine::SPEC,
    UnicodeSegEngine::SPEC,
  ];

  let mut res_li = Vec::new();
  for (name, case_li) in engine_li {
    let out = Command::new(&exe).args(["--worker", name]).output()?;
    if !out.status.success() {
      return Err(
        format!(
          "worker {name} failed: {}",
          String::from_utf8_lossy(&out.stderr)
        )
        .into(),
      );
    }
    let text = String::from_utf8(out.stdout)?;
    res_li.push(parse_worker_output(name, case_li, &text)?);
  }
  Ok(res_li)
}

fn collect_parity_li() -> BenchResult<Vec<ParityItem>> {
  let mut out = Vec::with_capacity(CaseKind::ALL.len());
  for &case in CaseKind::ALL {
    let mode = if case == CaseKind::ZhSearch {
      CutMode::Search
    } else {
      CutMode::Precise
    };
    let text = case.input();
    let mut stream_byte = Vec::with_capacity(text.len());
    let mut stream_count = 0usize;
    MCUT.cut_each(text, mode, |tok| {
      stream_byte.extend_from_slice(&(tok.start as u32).to_le_bytes());
      stream_byte.extend_from_slice(&(tok.end as u32).to_le_bytes());
      stream_count += 1;
    });

    let vec_tok = MCUT.cut(text, mode);
    let mut vec_byte = Vec::with_capacity(text.len());
    for tok in &vec_tok {
      vec_byte.extend_from_slice(&(tok.start as u32).to_le_bytes());
      vec_byte.extend_from_slice(&(tok.end as u32).to_le_bytes());
    }

    let sh = hash64(&stream_byte);
    let vh = hash64(&vec_byte);
    let matched = sh == vh && stream_count == vec_tok.len();
    if !matched {
      return Err(format!("parity mismatch in {}", case.id()).into());
    }
    out.push(ParityItem {
      case: case.id(),
      token_count: stream_count,
      stream_hash: format!("{sh:016x}"),
      vec_hash: format!("{vh:016x}"),
      matched,
    });
  }
  Ok(out)
}

fn write_json(
  out_path: &Path,
  res_li: &[EngineResult],
  parity_li: &[ParityItem],
) -> BenchResult<()> {
  let mut json = String::with_capacity(4096);
  json.push_str("{\n  \"meta\": {\n");
  let _ = writeln!(json, "    \"os\": \"{OS}\",");
  let _ = writeln!(json, "    \"arch\": \"{ARCH}\",");
  let _ = writeln!(
    json,
    "    \"target_bench_ms\": {}",
    TARGET_BENCH_TIME.as_millis()
  );
  json.push_str("  },\n  \"case_li\": [");
  for (i, &c) in CaseKind::ALL.iter().enumerate() {
    if i > 0 {
      json.push_str(", ");
    }
    let _ = write!(
      json,
      "{{\"id\":\"{}\",\"byte\":{}}}",
      c.id(),
      c.input().len()
    );
  }
  json.push_str("],\n  \"parity_li\": [\n");
  for (i, p) in parity_li.iter().enumerate() {
    let comma = if i + 1 < parity_li.len() { "," } else { "" };
    let _ = writeln!(
      json,
      "    {{\"case\":\"{}\",\"token_count\":{},\"stream_hash\":\"{}\",\"vec_hash\":\"{}\",\"matched\":{}}}{}",
      p.case, p.token_count, p.stream_hash, p.vec_hash, p.matched, comma
    );
  }
  json.push_str("  ],\n  \"engine_li\": [\n");
  for (ei, r) in res_li.iter().enumerate() {
    let ecomma = if ei + 1 < res_li.len() { "," } else { "" };
    json.push_str("    {\n");
    let _ = writeln!(json, "      \"name\": \"{}\",", r.name);
    let _ = writeln!(json, "      \"init_ms\": {:.3},", r.init_ms);
    let _ = writeln!(json, "      \"live_kb\": {:.1},", r.live_kb);
    let _ = writeln!(json, "      \"peak_kb\": {:.1},", r.peak_kb);
    let _ = writeln!(json, "      \"init_alloc_count\": {},", r.init_alloc_count);
    let _ = writeln!(json, "      \"rss_kb\": {},", r.rss_kb);
    json.push_str("      \"case_li\": [\n");
    for (ci, c) in r.case_li.iter().enumerate() {
      let ccomma = if ci + 1 < r.case_li.len() { "," } else { "" };
      let _ = writeln!(
        json,
        "        {{\"case\":\"{}\",\"mb_per_sec\":{:.2},\"call_alloc_count\":{},\"call_alloc_byte\":{}}}{}",
        c.case, c.mb_per_sec, c.call_alloc_count, c.call_alloc_byte, ccomma
      );
    }
    json.push_str("      ]\n");
    let _ = writeln!(json, "    }}{ecomma}");
  }
  json.push_str("  ]\n}\n");

  if let Some(parent) = out_path.parent()
    && !parent.as_os_str().is_empty()
  {
    create_dir_all(parent)?;
  }
  let tmp = out_path.with_extension("json.tmp");
  write(&tmp, json.as_bytes())?;
  rename(&tmp, out_path)?;
  Ok(())
}

fn print_report(res_li: &[EngineResult]) {
  println!("=== Memory & Init Comparison ===");
  println!(
    "| {:<12} | {:>10} | {:>13} | {:>13} | {:>11} | {:>10} |",
    "Engine", "Init (ms)", "Heap Live (KB)", "Heap Peak (KB)", "Init Allocs", "Max RSS (KB)"
  );
  println!(
    "|{:-<14}|{:-<12}|{:-<15}|{:-<15}|{:-<13}|{:-<12}|",
    "", "", "", "", "", ""
  );
  for r in res_li {
    println!(
      "| {:<12} | {:>10.2} | {:>13.1} | {:>13.1} | {:>11} | {:>10} |",
      r.name, r.init_ms, r.live_kb, r.peak_kb, r.init_alloc_count, r.rss_kb
    );
  }

  println!("\n=== Throughput Comparison (MB/s, higher is better) ===");
  println!(
    "| {:<12} | {:>9} | {:>9} | {:>9} | {:>9} | {:>9} | {:>9} | {:>9} |",
    "Engine", "zh_short", "zh_doc", "zht_doc", "zh_search", "ja_doc", "th_doc", "mixed_doc"
  );
  println!(
    "|{:-<14}|{:-<11}|{:-<11}|{:-<11}|{:-<11}|{:-<11}|{:-<11}|{:-<11}|",
    "", "", "", "", "", "", "", ""
  );
  for r in res_li {
    let val = |k: &str| -> String {
      r.case_li
        .iter()
        .find(|c| c.case == k)
        .map_or_else(|| "-".to_owned(), |c| format!("{:.2}", c.mb_per_sec))
    };
    println!(
      "| {:<12} | {:>9} | {:>9} | {:>9} | {:>9} | {:>9} | {:>9} | {:>9} |",
      r.name,
      val("zh_short"),
      val("zh_doc"),
      val("zht_doc"),
      val("zh_search"),
      val("ja_doc"),
      val("th_doc"),
      val("mixed_doc")
    );
  }

  println!("\n=== Steady-State Heap Allocations on zh_doc (per call) ===");
  println!(
    "| {:<12} | {:>14} | {:>14} |",
    "Engine", "Allocs / call", "Bytes / call"
  );
  println!("|{:-<14}|{:-<16}|{:-<16}|", "", "", "");
  for r in res_li {
    if let Some(c) = r.case_li.iter().find(|c| c.case == "zh_doc") {
      println!(
        "| {:<12} | {:>14} | {:>14} |",
        r.name, c.call_alloc_count, c.call_alloc_byte
      );
    }
  }
}

fn print_sample_li() {
  println!("| 原文 | Precise 模式 | Search 模式 |");
  println!("|---|---|---|");
  for &s in SAMPLE_SENTENCE_LI {
    let precise: Vec<&str> = MCUT
      .cut(s, CutMode::Precise)
      .into_iter()
      .map(|t| t.text)
      .collect();
    let search: Vec<&str> = MCUT
      .cut(s, CutMode::Search)
      .into_iter()
      .map(|t| t.text)
      .collect();
    println!(
      "| {} | {} | {} |",
      s,
      precise.join(" / "),
      search.join(" / ")
    );
  }
}
