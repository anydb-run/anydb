//! Tokenizer engines and validation of the private benchmark worker protocol.

pub mod corpus;
pub mod engine;

use std::error::Error;

use engine::CaseKind;

pub type BenchResult<T> = Result<T, Box<dyn Error>>;

pub struct EngineResult {
  pub name: &'static str,
  pub init_ms: f64,
  pub live_kb: f64,
  pub peak_kb: f64,
  pub init_alloc_count: usize,
  pub rss_kb: usize,
  pub case_li: Vec<CaseResult>,
}

pub struct CaseResult {
  pub case: &'static str,
  pub mb_per_sec: f64,
  pub call_alloc_count: usize,
  pub call_alloc_byte: usize,
}

/// Reject incomplete, malformed and cross-engine records before publishing a report.
pub fn parse_worker_output(
  expected_name: &'static str,
  expected_case_li: &[CaseKind],
  text: &str,
) -> BenchResult<EngineResult> {
  let mut res = EngineResult {
    name: expected_name,
    init_ms: 0.0,
    live_kb: 0.0,
    peak_kb: 0.0,
    init_alloc_count: 0,
    rss_kb: 0,
    case_li: Vec::with_capacity(expected_case_li.len()),
  };

  let mut initialized = false;
  for line in text.lines() {
    let part_li: Vec<_> = line.split('|').collect();
    match part_li.as_slice() {
      ["INIT", name, init_ms, live_kb, peak_kb, alloc_cnt, rss_kb]
        if !initialized && *name == expected_name =>
      {
        res.init_ms = measurement(init_ms)?;
        res.live_kb = measurement(live_kb)?;
        res.peak_kb = measurement(peak_kb)?;
        res.init_alloc_count = alloc_cnt.parse()?;
        res.rss_kb = rss_kb.parse()?;
        initialized = true;
      }
      ["CASE", name, case_name, mb_s, call_cnt, call_byte]
        if initialized && *name == expected_name =>
      {
        let case = expected_case_li
          .iter()
          .map(|c| c.id())
          .find(|id| id == case_name)
          .ok_or_else(|| format!("unexpected case: {case_name}"))?;
        if res.case_li.iter().any(|r| r.case == case) {
          return Err(format!("duplicate case {case} for {expected_name}").into());
        }
        res.case_li.push(CaseResult {
          case,
          mb_per_sec: measurement(mb_s)?,
          call_alloc_count: call_cnt.parse()?,
          call_alloc_byte: call_byte.parse()?,
        });
      }
      _ => return Err(format!("invalid worker record for {expected_name}").into()),
    }
  }
  if res.case_li.is_empty() || res.case_li.len() != expected_case_li.len() {
    return Err(format!("missing benchmark cases for {expected_name}").into());
  }
  Ok(res)
}

fn measurement(raw: &str) -> BenchResult<f64> {
  let value = raw.parse::<f64>()?;
  if !value.is_finite() || value < 0.0 {
    return Err(format!("invalid benchmark measurement: {raw}").into());
  }
  Ok(value)
}
