//! Bounded and cancellable `LCS` string command execution.
use core::mem::size_of;

use anydb_spi_kv::{KvStore, KvTxn};
use anydb_valkey_lua::ScriptReply as Reply;
use anydb_valkey_proto::CmdArg;
use hio_sync::AbortToken;

use super::{Batch, Failure, Result, SYNTAX, count_reply, key, live_string, number};
use crate::Access;

// Cap both DP cell work and temporary buffer memory to prevent DoS allocations.
const MAX_LCS_CELLS: u64 = 16_777_216;
const MAX_LCS_MEM_BYTES: usize = 2 * 1024 * 1024;
// Check cooperative cancellation every 4096 DP cells or backtrack steps.
const ABORT_CHECK_MASK: u64 = 0xfff;

const LCS_LEN_AND_IDX: Failure =
  Failure::Command("ERR If you want both the length and indexes, please just use IDX.");
const LCS_CELL_BUDGET: Failure = Failure::Command("ERR LCS exceeds computation budget");
const LCS_MEM_BUDGET: Failure = Failure::Command("ERR LCS exceeds memory budget");
const LCS_ABORTED: Failure = Failure::Command("ERR LCS aborted");

struct LcsOpts {
  len: bool,
  idx: bool,
  with_match_len: bool,
  min_match_len: u64,
}

struct MatchRange {
  a_start: usize,
  a_end: usize,
  b_start: usize,
  b_end: usize,
}

/// Compact 1-bit-per-cell backtrack table preserving Valkey's tie-break rule.
///
/// Only mismatches consult the bit: `1` steps up (`i -= 1`, when
/// `dp[i - 1][j] > dp[i][j - 1]`), and `0` steps left (`j -= 1`, including ties).
struct DirTable {
  cols: usize,
  lcs_len: usize,
  bits: Vec<u8>,
}

impl DirTable {
  fn new(rows: usize, cols: usize) -> Result<Self> {
    let total_bits = rows.checked_mul(cols).ok_or(LCS_CELL_BUDGET)?;
    let byte_len = total_bits.div_ceil(8);
    Ok(Self {
      cols,
      lcs_len: 0,
      bits: vec![0_u8; byte_len],
    })
  }

  fn set_up(&mut self, row: usize, col: usize) {
    let idx = row * self.cols + col;
    if let Some(byte) = self.bits.get_mut(idx >> 3) {
      *byte |= 1_u8 << (idx & 7);
    }
  }

  fn go_up(&self, row: usize, col: usize) -> bool {
    let idx = row * self.cols + col;
    self
      .bits
      .get(idx >> 3)
      .is_some_and(|byte| (byte & (1_u8 << (idx & 7))) != 0)
  }
}

fn check_abort(abort: &AbortToken) -> Result<()> {
  abort.check().map_err(|_| LCS_ABORTED)
}

fn check_cell_budget(a_len: usize, b_len: usize) -> Result<u64> {
  let cells = (a_len as u64)
    .checked_mul(b_len as u64)
    .ok_or(LCS_CELL_BUDGET)?;
  if cells > MAX_LCS_CELLS {
    return Err(LCS_CELL_BUDGET);
  }
  Ok(cells)
}

fn check_row_mem(width: usize) -> Result<()> {
  let row_bytes = width
    .checked_add(1)
    .and_then(|n| n.checked_mul(size_of::<u32>()))
    .ok_or(LCS_MEM_BUDGET)?;
  if row_bytes > MAX_LCS_MEM_BYTES {
    return Err(LCS_MEM_BUDGET);
  }
  Ok(())
}

fn check_table_mem(rows: usize, cols: usize, cells: u64) -> Result<()> {
  let dir_bytes = usize::try_from(cells.div_ceil(8)).map_err(|_| LCS_MEM_BUDGET)?;
  let row_bytes = cols
    .checked_add(1)
    .and_then(|n| n.checked_mul(size_of::<u32>()))
    .ok_or(LCS_MEM_BUDGET)?;
  let total = dir_bytes.checked_add(row_bytes).ok_or(LCS_MEM_BUDGET)?;
  if total > MAX_LCS_MEM_BYTES {
    return Err(LCS_MEM_BUDGET);
  }
  if rows > u32::MAX as usize || cols > u32::MAX as usize {
    return Err(LCS_MEM_BUDGET);
  }
  Ok(())
}

fn parse_lcs_opts(args: &[CmdArg<'_>]) -> Result<LcsOpts> {
  let mut opts = LcsOpts {
    len: false,
    idx: false,
    with_match_len: false,
    min_match_len: 0,
  };
  let mut has_min_match_len = false;
  let mut iter = args.iter();
  while let Some(arg) = iter.next() {
    let raw = arg.as_bytes();
    if raw.eq_ignore_ascii_case(b"LEN") {
      opts.len = true;
    } else if raw.eq_ignore_ascii_case(b"IDX") {
      opts.idx = true;
    } else if raw.eq_ignore_ascii_case(b"WITHMATCHLEN") {
      opts.with_match_len = true;
    } else if raw.eq_ignore_ascii_case(b"MINMATCHLEN") {
      let val = iter.next().ok_or(SYNTAX)?;
      let parsed = number::<i64>(val.as_bytes())?;
      // Valkey clamps negative MINMATCHLEN values to zero.
      opts.min_match_len = parsed.max(0) as u64;
      has_min_match_len = true;
    } else {
      return Err(SYNTAX);
    }
  }
  if opts.len && opts.idx {
    return Err(LCS_LEN_AND_IDX);
  }
  if opts.len && (opts.with_match_len || has_min_match_len) {
    return Err(SYNTAX);
  }
  Ok(opts)
}

fn idx_reply(matches: Vec<Reply>, lcs_len: usize) -> Result<Reply> {
  Ok(Reply::Map(vec![
    (Reply::Bulk(b"matches".to_vec()), Reply::Array(matches)),
    (Reply::Bulk(b"len".to_vec()), count_reply(lcs_len)?),
  ]))
}

fn empty_reply(opts: &LcsOpts) -> Result<Reply> {
  if opts.len {
    Ok(Reply::Integer(0))
  } else if opts.idx {
    idx_reply(Vec::new(), 0)
  } else {
    Ok(Reply::Bulk(Vec::new()))
  }
}

/// Computes only the LCS length using a single rolling row sized to `min(|a|, |b|)`.
fn lcs_len_rolling(a: &[u8], b: &[u8], abort: &AbortToken) -> Result<usize> {
  check_cell_budget(a.len(), b.len())?;
  let (short, long) = if a.len() <= b.len() { (a, b) } else { (b, a) };
  check_row_mem(short.len())?;
  check_abort(abort)?;

  let mut row = vec![0_u32; short.len() + 1];
  let mut ops = 0_u64;
  for &li in long {
    let mut prev_diag = 0_u32;
    for (j, &sj) in short.iter().enumerate() {
      ops = ops.wrapping_add(1);
      if ops & ABORT_CHECK_MASK == 0 {
        check_abort(abort)?;
      }
      let up = row[j + 1];
      let left = row[j];
      let val = if li == sj {
        prev_diag + 1
      } else {
        up.max(left)
      };
      prev_diag = up;
      row[j + 1] = val;
    }
  }
  Ok(row[short.len()] as usize)
}

/// Builds the 1-bit backtrack direction table without swapping `a` and `b`.
fn build_dir_table(a: &[u8], b: &[u8], abort: &AbortToken) -> Result<DirTable> {
  let cells = check_cell_budget(a.len(), b.len())?;
  check_table_mem(a.len(), b.len(), cells)?;
  check_abort(abort)?;

  let mut table = DirTable::new(a.len(), b.len())?;
  let mut row = vec![0_u32; b.len() + 1];
  let mut ops = 0_u64;
  for (i, &ai) in a.iter().enumerate() {
    let mut prev_diag = 0_u32;
    for (j, &bj) in b.iter().enumerate() {
      ops = ops.wrapping_add(1);
      if ops & ABORT_CHECK_MASK == 0 {
        check_abort(abort)?;
      }
      let up = row[j + 1];
      let left = row[j];
      let val = if ai == bj {
        prev_diag + 1
      } else if up > left {
        table.set_up(i, j);
        up
      } else {
        left
      };
      prev_diag = up;
      row[j + 1] = val;
    }
  }
  table.lcs_len = row[b.len()] as usize;
  Ok(table)
}

fn push_range(out: &mut Vec<Reply>, range: &MatchRange, opts: &LcsOpts) -> Result<()> {
  let match_len = range.a_end - range.a_start + 1;
  if (match_len as u64) < opts.min_match_len {
    return Ok(());
  }
  let mut entry = Vec::with_capacity(if opts.with_match_len { 3 } else { 2 });
  entry.push(Reply::Array(vec![
    count_reply(range.a_start)?,
    count_reply(range.a_end)?,
  ]));
  entry.push(Reply::Array(vec![
    count_reply(range.b_start)?,
    count_reply(range.b_end)?,
  ]));
  if opts.with_match_len {
    entry.push(count_reply(match_len)?);
  }
  out.push(Reply::Array(entry));
  Ok(())
}

/// Reconstructs the LCS string or `IDX` match ranges from the end backward.
fn backtrack_lcs(
  a: &[u8],
  b: &[u8],
  table: &DirTable,
  opts: &LcsOpts,
  abort: &AbortToken,
) -> Result<Reply> {
  let mut out = if opts.idx {
    Vec::new()
  } else {
    vec![0_u8; table.lcs_len]
  };
  let mut matches = Vec::new();
  let mut current: Option<MatchRange> = None;
  let mut idx = table.lcs_len;
  let mut i = a.len();
  let mut j = b.len();
  let mut ops = 0_u64;

  while i > 0 && j > 0 {
    ops = ops.wrapping_add(1);
    if ops & ABORT_CHECK_MASK == 0 {
      check_abort(abort)?;
    }
    if a[i - 1] == b[j - 1] {
      if !opts.idx && idx > 0 {
        idx -= 1;
        out[idx] = a[i - 1];
      }
      if opts.idx {
        match &mut current {
          Some(range) if range.a_start == i && range.b_start == j => {
            range.a_start -= 1;
            range.b_start -= 1;
          }
          Some(range) => {
            push_range(&mut matches, range, opts)?;
            current = Some(MatchRange {
              a_start: i - 1,
              a_end: i - 1,
              b_start: j - 1,
              b_end: j - 1,
            });
          }
          None => {
            current = Some(MatchRange {
              a_start: i - 1,
              a_end: i - 1,
              b_start: j - 1,
              b_end: j - 1,
            });
          }
        }
      }
      i -= 1;
      j -= 1;
    } else {
      if let Some(range) = current.take() {
        push_range(&mut matches, &range, opts)?;
      }
      if table.go_up(i - 1, j - 1) {
        i -= 1;
      } else {
        j -= 1;
      }
    }
  }
  if let Some(range) = current.take() {
    push_range(&mut matches, &range, opts)?;
  }
  if opts.idx {
    idx_reply(matches, table.lcs_len)
  } else {
    Ok(Reply::Bulk(out))
  }
}

fn compute_lcs(a: &[u8], b: &[u8], opts: &LcsOpts, abort: &AbortToken) -> Result<Reply> {
  check_abort(abort)?;
  if a.is_empty() || b.is_empty() {
    return empty_reply(opts);
  }
  if opts.len {
    return count_reply(lcs_len_rolling(a, b, abort)?);
  }
  let table = build_dir_table(a, b, abort)?;
  backtrack_lcs(a, b, &table, opts, abort)
}

impl<'a, K: KvStore> Batch<'a, K> {
  /// Executes `LCS <key1> <key2> [LEN] [IDX] [MINMATCHLEN <len>] [WITHMATCHLEN]`.
  pub(super) async fn lcs(
    &mut self,
    access: &Access,
    args: &[CmdArg<'_>],
    abort: &AbortToken,
  ) -> Result<Reply> {
    if args.len() < 2 {
      return Err(SYNTAX);
    }
    let raw1 = args[0].as_bytes();
    let raw2 = args[1].as_bytes();
    access.check(raw1, false)?;
    access.check(raw2, false)?;
    let opts = parse_lcs_opts(&args[2..])?;

    let k1 = key(self.head, raw1);
    let k2 = key(self.head, raw2);
    let values = self
      .txn
      .batch_get(&[k1.as_slice(), k2.as_slice()], None)
      .await?;
    let a = live_string(values.first().and_then(Option::as_deref), self.now)?.unwrap_or(&[]);
    let b = live_string(values.get(1).and_then(Option::as_deref), self.now)?.unwrap_or(&[]);
    compute_lcs(a, b, &opts, abort)
  }
}
