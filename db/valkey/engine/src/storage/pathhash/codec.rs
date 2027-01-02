//! Unambiguous order-preserving path/field subkey codecs and argument parsers.

use anydb_valkey_proto::CmdArg;

use super::super::{
  Failure, Result, SYNTAX, collection_scan::decode_key_cursor, number, prefix_end,
};

const INVALID_CURSOR: Failure = Failure::Command("ERR invalid cursor");
const BAD_NUMFIELDS: Failure = Failure::Command("ERR numfields must be greater than zero");
const BAD_COUNT: Failure = Failure::Command("ERR COUNT must be greater than zero");
const BAD_MAXPATHLEN: Failure = Failure::Command("ERR MAXPATHLEN must be non-negative");
const CURSOR_TAG: &[u8] = b"p:";

/// Conditional write mode for `PHSET`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum SetCond {
  None,
  Fnx,
  Fxx,
}

/// Parsed `PHSET` arguments (excluding the leading key argument).
pub(super) struct PhsetArgs<'a, 'b> {
  pub(super) path: &'a [u8],
  pub(super) cond: SetCond,
  pub(super) pairs: &'a [CmdArg<'b>],
}

/// One `(path, FIELDS ...)` group in `PHMSET` or `PHMGET`.
pub(super) struct PathGroup<'a, 'b> {
  pub(super) path: &'a [u8],
  pub(super) items: &'a [CmdArg<'b>],
}

/// Value projection mode for `PHPREFIXES`.
pub(super) enum PrefixValues<'a, 'b> {
  None,
  WithValues,
  Fields(&'a [CmdArg<'b>]),
}

/// Parsed options for `PHPREFIXES`.
pub(super) struct PrefixesOpts<'a, 'b> {
  pub(super) query: &'a [u8],
  pub(super) lengths: bool,
  pub(super) values: PrefixValues<'a, 'b>,
  pub(super) count: Option<usize>,
  pub(super) max_path_len: Option<usize>,
  pub(super) exclude_self: bool,
}

/// Parsed options for `PHPATHSCAN`.
pub(super) struct PathScanOpts<'a> {
  pub(super) after_path: Option<&'a [u8]>,
  pub(super) prefix: &'a [u8],
  pub(super) count: usize,
}

/// Parsed options for `PHSCAN`.
pub(super) struct FieldScanOpts<'a> {
  pub(super) path: &'a [u8],
  pub(super) after: Option<&'a [u8]>,
  pub(super) pattern: Option<&'a [u8]>,
  pub(super) count: usize,
}

/// Escapes `0x00` as `0x00 0x01` without appending a terminator.
///
/// Matches every encoded path whose raw bytes begin with `prefix`, preserving
/// exact byte lexicographic order and preventing delimiter collisions.
pub(super) fn encode_path_prefix(path: &[u8], out: &mut Vec<u8>) {
  out.reserve(path.len());
  for &byte in path {
    if byte == 0 {
      out.extend_from_slice(&[0, 1]);
    } else {
      out.push(byte);
    }
  }
}

/// Escapes `path` and terminates it with `0x00 0x00`.
///
/// For any two byte slices `a` and `b`, `encode(a) < encode(b)` iff `a < b`,
/// and no encoded path is a prefix of another encoded path.
pub(super) fn encode_path_term(path: &[u8], out: &mut Vec<u8>) {
  encode_path_prefix(path, out);
  out.extend_from_slice(&[0, 0]);
}

/// Returns the subkey prefix matching all fields stored at exact `path`.
pub(super) fn path_prefix(base: &[u8], path: &[u8]) -> Vec<u8> {
  let mut out = Vec::with_capacity(base.len() + path.len() + 2);
  out.extend_from_slice(base);
  encode_path_term(path, &mut out);
  out
}

/// Returns `[start, end)` covering every field belonging to exact `path`.
pub(super) fn exact_path_bounds(base: &[u8], path: &[u8]) -> (Vec<u8>, Vec<u8>) {
  let start = path_prefix(base, path);
  let end = prefix_end(&start);
  (start, end)
}

fn subpath_prefix(base: &[u8], prefix: &[u8]) -> Vec<u8> {
  let mut out = Vec::with_capacity(base.len() + prefix.len());
  out.extend_from_slice(base);
  encode_path_prefix(prefix, &mut out);
  out
}

/// Returns `[start, end)` covering every field across paths starting with `prefix`.
pub(super) fn subpath_bounds(base: &[u8], prefix: &[u8]) -> (Vec<u8>, Vec<u8>) {
  let start = subpath_prefix(base, prefix);
  let end = prefix_end(&start);
  (start, end)
}

/// Builds the full storage subkey for `(path, field)` inside one instance.
pub(super) fn field_subkey(base: &[u8], path: &[u8], field: &[u8]) -> Vec<u8> {
  let mut out = Vec::with_capacity(base.len() + path.len() + 2 + field.len());
  out.extend_from_slice(base);
  encode_path_term(path, &mut out);
  out.extend_from_slice(field);
  out
}

/// Decodes `(path, field)` from a subkey suffix after the instance prefix.
pub(super) type PathAndField<'a> = (Vec<u8>, &'a [u8]);

pub(super) fn decode_path_and_field(suffix: &[u8]) -> Result<PathAndField<'_>> {
  let mut path = Vec::new();
  let mut idx = 0_usize;
  while idx < suffix.len() {
    let byte = suffix[idx];
    if byte != 0 {
      path.push(byte);
      idx += 1;
      continue;
    }
    let next = *suffix.get(idx + 1).ok_or(Failure::Storage)?;
    match next {
      0 => return Ok((path, &suffix[idx + 2..])),
      1 => {
        path.push(0);
        idx += 2;
      }
      _ => return Err(Failure::Storage),
    }
  }
  Err(Failure::Storage)
}

/// Returns the byte length of the longest common prefix of `left` and `right`.
pub(super) fn common_prefix_len(left: &[u8], right: &[u8]) -> usize {
  left.iter().zip(right).take_while(|(a, b)| a == b).count()
}

/// Encodes a non-terminal opaque `PHPATHSCAN` cursor after `last_path`.
pub(super) fn encode_path_cursor(last_path: &[u8]) -> Vec<u8> {
  let mut out = Vec::with_capacity(CURSOR_TAG.len() + last_path.len());
  out.extend_from_slice(CURSOR_TAG);
  out.extend_from_slice(last_path);
  out
}

/// Parses an opaque `PHPATHSCAN` cursor (`""` / `"0"` start from the beginning).
fn decode_path_cursor(raw: &[u8]) -> Result<Option<&[u8]>> {
  if raw.is_empty() || raw == b"0" {
    return Ok(None);
  }
  raw.strip_prefix(CURSOR_TAG).map(Some).ok_or(INVALID_CURSOR)
}

fn parse_positive_usize(raw: &[u8], err: Failure) -> Result<usize> {
  let value = number::<i64>(raw)?;
  if value <= 0 {
    return Err(err);
  }
  usize::try_from(value).map_err(|_| err)
}

fn parse_non_negative_usize(raw: &[u8], err: Failure) -> Result<usize> {
  let value = number::<i64>(raw)?;
  if value < 0 {
    return Err(err);
  }
  usize::try_from(value).map_err(|_| err)
}

fn parse_fields_clause<'a, 'b>(
  args: &'a [CmdArg<'b>],
  idx: &mut usize,
  stride: usize,
) -> Result<&'a [CmdArg<'b>]> {
  let kw = args.get(*idx).ok_or(SYNTAX)?.as_bytes();
  if !kw.eq_ignore_ascii_case(b"FIELDS") {
    return Err(SYNTAX);
  }
  let count_arg = args.get(*idx + 1).ok_or(SYNTAX)?.as_bytes();
  let numfields = parse_positive_usize(count_arg, BAD_NUMFIELDS)?;
  let item_len = numfields.checked_mul(stride).ok_or(SYNTAX)?;
  let start = *idx + 2;
  let end = start.checked_add(item_len).ok_or(SYNTAX)?;
  let items = args.get(start..end).ok_or(SYNTAX)?;
  *idx = end;
  Ok(items)
}

/// Parses `PHSET` arguments following the key.
pub(super) fn parse_phset<'a, 'b>(args: &'a [CmdArg<'b>]) -> Result<PhsetArgs<'a, 'b>> {
  let path = args.get(1).ok_or(SYNTAX)?.as_bytes();
  let mut idx = 2_usize;
  let cond = match args.get(idx).map(CmdArg::as_bytes) {
    Some(opt) if opt.eq_ignore_ascii_case(b"FNX") => {
      idx += 1;
      SetCond::Fnx
    }
    Some(opt) if opt.eq_ignore_ascii_case(b"FXX") => {
      idx += 1;
      SetCond::Fxx
    }
    _ => SetCond::None,
  };
  let pairs = parse_fields_clause(args, &mut idx, 2)?;
  if idx != args.len() {
    return Err(SYNTAX);
  }
  Ok(PhsetArgs { path, cond, pairs })
}

/// Parses repeated `(<path> FIELDS <numfields> ...)` groups for `PHMSET`/`PHMGET`.
pub(super) fn parse_path_groups<'a, 'b>(
  args: &'a [CmdArg<'b>],
  stride: usize,
) -> Result<(Vec<PathGroup<'a, 'b>>, usize)> {
  if args.len() < 2 {
    return Err(SYNTAX);
  }
  let mut idx = 1_usize;
  let mut groups = Vec::new();
  let mut total_items = 0_usize;
  while idx < args.len() {
    let path = args.get(idx).ok_or(SYNTAX)?.as_bytes();
    idx += 1;
    let items = parse_fields_clause(args, &mut idx, stride)?;
    total_items = total_items
      .checked_add(items.len() / stride)
      .ok_or(SYNTAX)?;
    groups.push(PathGroup { path, items });
  }
  if groups.is_empty() {
    return Err(SYNTAX);
  }
  Ok((groups, total_items))
}

/// Parses `PHPATHCOUNT` optional `PREFIX` clause.
pub(super) fn parse_pathcount_prefix<'a>(args: &'a [CmdArg<'_>]) -> Result<&'a [u8]> {
  match args {
    [_] => Ok(b""),
    [_, kw, prefix] if kw.as_bytes().eq_ignore_ascii_case(b"PREFIX") => Ok(prefix.as_bytes()),
    _ => Err(SYNTAX),
  }
}

/// Parses `PHPATHDEL` path and optional `WITHSUBPATHS` flag.
pub(super) fn parse_pathdel<'a>(args: &'a [CmdArg<'_>]) -> Result<(&'a [u8], bool)> {
  match args {
    [_, path] => Ok((path.as_bytes(), false)),
    [_, path, flag] if flag.as_bytes().eq_ignore_ascii_case(b"WITHSUBPATHS") => {
      Ok((path.as_bytes(), true))
    }
    _ => Err(SYNTAX),
  }
}

/// Parses `PHPATHSCAN` cursor and optional `PREFIX` / `COUNT` clauses.
pub(super) fn parse_pathscan<'a>(
  args: &'a [CmdArg<'_>],
  default_count: usize,
) -> Result<PathScanOpts<'a>> {
  let cursor_arg = args.get(1).ok_or(SYNTAX)?.as_bytes();
  let after_path = decode_path_cursor(cursor_arg)?;
  let mut prefix = None;
  let mut count = None;
  let mut idx = 2_usize;
  while idx < args.len() {
    let opt = args[idx].as_bytes();
    if prefix.is_none() && opt.eq_ignore_ascii_case(b"PREFIX") {
      prefix = Some(args.get(idx + 1).ok_or(SYNTAX)?.as_bytes());
      idx += 2;
    } else if count.is_none() && opt.eq_ignore_ascii_case(b"COUNT") {
      let raw = args.get(idx + 1).ok_or(SYNTAX)?.as_bytes();
      count = Some(parse_positive_usize(raw, BAD_COUNT)?);
      idx += 2;
    } else {
      return Err(SYNTAX);
    }
  }
  Ok(PathScanOpts {
    after_path,
    prefix: prefix.unwrap_or(b""),
    count: count.unwrap_or(default_count),
  })
}

/// Parses `PHSCAN` path, seekable cursor, and optional `MATCH` / `COUNT` clauses.
pub(super) fn parse_phscan<'a>(
  args: &'a [CmdArg<'_>],
  default_count: usize,
) -> Result<FieldScanOpts<'a>> {
  let path = args.get(1).ok_or(SYNTAX)?.as_bytes();
  let cursor_raw = args.get(2).ok_or(SYNTAX)?.as_bytes();
  let after = decode_key_cursor(cursor_raw)?;
  let mut pattern = None;
  let mut count = None;
  let mut idx = 3_usize;
  while idx < args.len() {
    let opt = args[idx].as_bytes();
    if pattern.is_none() && opt.eq_ignore_ascii_case(b"MATCH") {
      pattern = Some(args.get(idx + 1).ok_or(SYNTAX)?.as_bytes());
      idx += 2;
    } else if count.is_none() && opt.eq_ignore_ascii_case(b"COUNT") {
      let raw = args.get(idx + 1).ok_or(SYNTAX)?.as_bytes();
      count = Some(parse_positive_usize(raw, BAD_COUNT)?);
      idx += 2;
    } else {
      return Err(SYNTAX);
    }
  }
  Ok(FieldScanOpts {
    path,
    after,
    pattern,
    count: count.unwrap_or(default_count),
  })
}

/// Parses `PHPREFIXES` query and all optional modifiers in any order.
pub(super) fn parse_prefixes<'a, 'b>(args: &'a [CmdArg<'b>]) -> Result<PrefixesOpts<'a, 'b>> {
  let query = args.get(1).ok_or(SYNTAX)?.as_bytes();
  let mut lengths = false;
  let mut values = PrefixValues::None;
  let mut count = None;
  let mut max_path_len = None;
  let mut exclude_self = false;
  let mut idx = 2_usize;
  while idx < args.len() {
    let opt = args[idx].as_bytes();
    if !lengths && opt.eq_ignore_ascii_case(b"LENGTHS") {
      lengths = true;
      idx += 1;
    } else if matches!(values, PrefixValues::None) && opt.eq_ignore_ascii_case(b"WITHVALUES") {
      values = PrefixValues::WithValues;
      idx += 1;
    } else if matches!(values, PrefixValues::None) && opt.eq_ignore_ascii_case(b"FIELDS") {
      let fields = parse_fields_clause(args, &mut idx, 1)?;
      values = PrefixValues::Fields(fields);
    } else if count.is_none() && opt.eq_ignore_ascii_case(b"COUNT") {
      let raw = args.get(idx + 1).ok_or(SYNTAX)?.as_bytes();
      count = Some(parse_positive_usize(raw, BAD_COUNT)?);
      idx += 2;
    } else if max_path_len.is_none() && opt.eq_ignore_ascii_case(b"MAXPATHLEN") {
      let raw = args.get(idx + 1).ok_or(SYNTAX)?.as_bytes();
      max_path_len = Some(parse_non_negative_usize(raw, BAD_MAXPATHLEN)?);
      idx += 2;
    } else if !exclude_self && opt.eq_ignore_ascii_case(b"EXCLUDESELF") {
      exclude_self = true;
      idx += 1;
    } else {
      return Err(SYNTAX);
    }
  }
  Ok(PrefixesOpts {
    query,
    lengths,
    values,
    count,
    max_path_len,
    exclude_self,
  })
}
