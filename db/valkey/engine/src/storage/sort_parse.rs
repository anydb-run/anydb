//! Option parsing, bounds, and comparison helpers for `SORT` and `SORT_RO`.

use core::cmp::Ordering;

use anydb_valkey_proto::CmdArg;
use ihash::{HashSet, HashSetExt};

use super::{Failure, Result, SYNTAX, number};
use crate::Access;

pub(super) const LIMIT_EXCEEDED: Failure =
  Failure::Command("ERR SORT exceeds working memory limit");
/// Hard ceiling on source elements scanned or sorted by one invocation.
pub(super) const SORT_MAX_ITEMS: usize = 100_000;
/// Hard ceiling on output items produced after `GET` expansion.
pub(super) const SORT_MAX_OUTPUT_ITEMS: usize = 100_000;
/// Hard ceiling on combined working bytes (elements, weights, and output).
const SORT_MAX_WORK_BYTES: usize = 64 * 1024 * 1024;

/// Dispatched command variants for `SORT` and `SORT_RO`.
#[derive(Clone, Copy)]
pub(in crate::storage) enum SortCmd {
  Sort,
  SortRo,
}

#[derive(Clone, Copy)]
pub(super) struct SortLimit {
  pub(super) offset: i64,
  pub(super) count: i64,
}

#[derive(Clone, Copy)]
pub(super) struct PatternKey<'a> {
  pub(super) prefix: &'a [u8],
  pub(super) suffix: &'a [u8],
  pub(super) hash_field: Option<&'a [u8]>,
}

#[derive(Clone, Copy)]
pub(super) enum SortPattern<'a> {
  SelfElem,
  Constant,
  Key(PatternKey<'a>),
}

pub(super) struct SortPlan<'a> {
  pub(super) source: &'a [u8],
  pub(super) by: Option<SortPattern<'a>>,
  pub(super) dont_sort: bool,
  pub(super) limit: Option<SortLimit>,
  pub(super) gets: Vec<SortPattern<'a>>,
  pub(super) desc: bool,
  pub(super) alpha: bool,
  pub(super) store: Option<&'a [u8]>,
}

pub(super) enum SortWeight {
  None,
  Numeric(f64),
  ExternalAlpha(Option<Vec<u8>>),
}

pub(super) struct SortItem {
  pub(super) elem: Vec<u8>,
  pub(super) weight: SortWeight,
}

fn find_arrow(raw: &[u8]) -> Option<usize> {
  raw.windows(2).position(|pair| pair == b"->")
}

fn parse_pattern(raw: &[u8]) -> SortPattern<'_> {
  if raw == b"#" {
    return SortPattern::SelfElem;
  }
  let Some(star) = raw.iter().position(|&b| b == b'*') else {
    return SortPattern::Constant;
  };
  let after_star = &raw[star + 1..];
  if let Some(arrow) = find_arrow(after_star) {
    SortPattern::Key(PatternKey {
      prefix: &raw[..star],
      suffix: &after_star[..arrow],
      hash_field: Some(&after_star[arrow + 2..]),
    })
  } else {
    SortPattern::Key(PatternKey {
      prefix: &raw[..star],
      suffix: after_star,
      hash_field: None,
    })
  }
}

pub(super) fn parse_sort_plan<'a>(cmd: SortCmd, args: &'a [CmdArg<'_>]) -> Result<SortPlan<'a>> {
  let source = args.first().ok_or(SYNTAX)?.as_bytes();
  let mut by = None;
  let mut dont_sort = false;
  let mut limit = None;
  let mut gets = Vec::new();
  let mut desc = false;
  let mut alpha = false;
  let mut store = None;
  let mut idx = 1_usize;
  while let Some(arg) = args.get(idx) {
    let opt = arg.as_bytes();
    idx += 1;
    if opt.eq_ignore_ascii_case(b"BY") {
      let raw = args.get(idx).ok_or(SYNTAX)?.as_bytes();
      idx += 1;
      if raw.eq_ignore_ascii_case(b"nosort") {
        dont_sort = true;
        by = None;
      } else {
        let pat = parse_pattern(raw);
        // Any BY pattern without `*` (constant or `#`) preserves container order.
        dont_sort = !matches!(pat, SortPattern::Key(_));
        by = if dont_sort { None } else { Some(pat) };
      }
    } else if opt.eq_ignore_ascii_case(b"LIMIT") {
      let offset_raw = args.get(idx).ok_or(SYNTAX)?.as_bytes();
      let count_raw = args.get(idx + 1).ok_or(SYNTAX)?.as_bytes();
      idx += 2;
      limit = Some(SortLimit {
        offset: number::<i64>(offset_raw)?,
        count: number::<i64>(count_raw)?,
      });
    } else if opt.eq_ignore_ascii_case(b"GET") {
      let raw = args.get(idx).ok_or(SYNTAX)?.as_bytes();
      idx += 1;
      gets.push(parse_pattern(raw));
    } else if opt.eq_ignore_ascii_case(b"ASC") {
      desc = false;
    } else if opt.eq_ignore_ascii_case(b"DESC") {
      desc = true;
    } else if opt.eq_ignore_ascii_case(b"ALPHA") {
      alpha = true;
    } else if opt.eq_ignore_ascii_case(b"STORE") {
      if matches!(cmd, SortCmd::SortRo) {
        return Err(SYNTAX);
      }
      store = Some(args.get(idx).ok_or(SYNTAX)?.as_bytes());
      idx += 1;
    } else {
      return Err(SYNTAX);
    }
  }
  Ok(SortPlan {
    source,
    by,
    dont_sort,
    limit,
    gets,
    desc,
    alpha,
    store,
  })
}

pub(super) fn add_work_bytes(total: &mut usize, add: usize) -> Result<()> {
  let next = total.checked_add(add).ok_or(LIMIT_EXCEEDED)?;
  if next > SORT_MAX_WORK_BYTES {
    return Err(LIMIT_EXCEEDED);
  }
  *total = next;
  Ok(())
}

pub(super) fn expand_key(pat: PatternKey<'_>, elem: &[u8]) -> Result<Vec<u8>> {
  let total = pat
    .prefix
    .len()
    .checked_add(elem.len())
    .and_then(|n| n.checked_add(pat.suffix.len()))
    .ok_or(LIMIT_EXCEEDED)?;
  let mut out = Vec::with_capacity(total);
  out.extend_from_slice(pat.prefix);
  out.extend_from_slice(elem);
  out.extend_from_slice(pat.suffix);
  Ok(out)
}

pub(super) fn limit_window(len: usize, limit: Option<SortLimit>) -> (usize, usize) {
  let Some(limit) = limit else {
    return (0, len);
  };
  let start = if limit.offset <= 0 {
    0
  } else {
    usize::try_from(limit.offset).unwrap_or(len).min(len)
  };
  let avail = len.saturating_sub(start);
  let take = if limit.count < 0 {
    avail
  } else if limit.count == 0 {
    0
  } else {
    usize::try_from(limit.count).unwrap_or(avail).min(avail)
  };
  (start, start + take)
}

pub(super) fn check_items_limit(count: u64) -> Result<()> {
  if count > SORT_MAX_ITEMS as u64 {
    return Err(LIMIT_EXCEEDED);
  }
  Ok(())
}

pub(super) fn cmp_sort_items(a: &SortItem, b: &SortItem, alpha: bool, desc: bool) -> Ordering {
  let ord = match (&a.weight, &b.weight) {
    (SortWeight::Numeric(x), SortWeight::Numeric(y)) => x.total_cmp(y),
    (SortWeight::ExternalAlpha(x), SortWeight::ExternalAlpha(y)) => {
      let empty: &[u8] = b"";
      x.as_deref()
        .unwrap_or(empty)
        .cmp(y.as_deref().unwrap_or(empty))
    }
    _ if alpha => a.elem.cmp(&b.elem),
    _ => Ordering::Equal,
  };
  let ord = if ord == Ordering::Equal {
    a.elem.cmp(&b.elem)
  } else {
    ord
  };
  if desc { ord.reverse() } else { ord }
}

pub(super) fn check_get_access(
  access: &Access,
  gets: &[SortPattern<'_>],
  items: &[SortItem],
) -> Result<()> {
  for pat in gets {
    let SortPattern::Key(spec) = *pat else {
      continue;
    };
    let mut seen: HashSet<&[u8]> = HashSet::with_capacity(items.len());
    for item in items {
      let elem = item.elem.as_slice();
      if seen.insert(elem) {
        let raw_key = expand_key(spec, elem)?;
        access.check(&raw_key, false)?;
      }
    }
  }
  Ok(())
}
