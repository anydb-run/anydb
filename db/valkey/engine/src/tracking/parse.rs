//! Pure Valkey 9.2.2 argument parsing for `CLIENT TRACKING` and `CLIENT CACHING`.

use core::result::Result as CoreResult;

use anydb_valkey_proto::CmdArg;

use super::hub::TrackingError;
use crate::storage::number;

/// Argument passed to `CLIENT CACHING (YES | NO)`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CachingMode {
  Yes,
  No,
}

/// Validated options parsed from `CLIENT TRACKING (ON | OFF) [...]`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ParsedTracking {
  Off,
  On {
    redirect_id: Option<i64>,
    bcast: bool,
    optin: bool,
    optout: bool,
    noloop: bool,
    prefixes: Vec<Vec<u8>>,
  },
}

/// Returns `true` when two broadcast prefixes overlap (one is a prefix of the other).
#[inline]
#[must_use]
pub fn prefixes_overlap(left: &[u8], right: &[u8]) -> bool {
  left.starts_with(right) || right.starts_with(left)
}

/// Parses `CLIENT CACHING` arguments (excluding the `CACHING` subcommand token).
pub fn parse_caching(args: &[CmdArg<'_>]) -> CoreResult<CachingMode, TrackingError> {
  let [arg] = args else {
    return Err(TrackingError::Syntax);
  };
  let raw = arg.as_bytes();
  if raw.eq_ignore_ascii_case(b"YES") {
    Ok(CachingMode::Yes)
  } else if raw.eq_ignore_ascii_case(b"NO") {
    Ok(CachingMode::No)
  } else {
    Err(TrackingError::CachingArg)
  }
}

fn validate_tracking_options(
  bcast: bool,
  optin: bool,
  optout: bool,
  prefixes: &[Vec<u8>],
) -> CoreResult<(), TrackingError> {
  if optin && optout {
    return Err(TrackingError::OptinAndOptout);
  }
  if bcast && (optin || optout) {
    return Err(TrackingError::BcastIncompatible);
  }
  if !prefixes.is_empty() && !bcast {
    return Err(TrackingError::PrefixRequiresBcast);
  }
  Ok(())
}

fn validate_prefixes_disjoint(prefixes: &[Vec<u8>]) -> CoreResult<(), TrackingError> {
  if prefixes.len() <= 1 {
    return Ok(());
  }
  let mut ordered: Vec<(usize, &[u8])> = prefixes
    .iter()
    .enumerate()
    .map(|(idx, p)| (idx, p.as_slice()))
    .collect();
  ordered.sort_unstable_by(|a, b| a.1.cmp(b.1).then_with(|| a.0.cmp(&b.0)));
  for pair in ordered.windows(2) {
    let (prev_idx, prev) = pair[0];
    let (cur_idx, cur) = pair[1];
    if cur.starts_with(prev) {
      let (existing, incoming) = if prev_idx < cur_idx {
        (prev, cur)
      } else {
        (cur, prev)
      };
      return Err(TrackingError::PrefixOverlap {
        incoming: incoming.to_vec(),
        existing: existing.to_vec(),
      });
    }
  }
  Ok(())
}

/// Parses `CLIENT TRACKING` arguments (excluding the `TRACKING` subcommand token).
///
/// Matches Valkey 9.2.2 option rules:
/// - First token must be `ON` or `OFF` (`OFF` takes no extra options).
/// - `REDIRECT <id>` may appear at most once with a canonical integer.
/// - `PREFIX <prefix>` may repeat up to `max_prefixes` and prefixes must not overlap.
/// - `OPTIN` and `OPTOUT` are mutually exclusive and incompatible with `BCAST`.
/// - `PREFIX` requires `BCAST`.
pub fn parse_tracking(args: &[CmdArg<'_>]) -> CoreResult<ParsedTracking, TrackingError> {
  parse_tracking_with_limit(args, 64)
}

/// Parses `CLIENT TRACKING` while rejecting more than `max_prefixes` `PREFIX` clauses early.
pub fn parse_tracking_with_limit(
  args: &[CmdArg<'_>],
  max_prefixes: usize,
) -> CoreResult<ParsedTracking, TrackingError> {
  let Some((mode, rest)) = args.split_first() else {
    return Err(TrackingError::Syntax);
  };
  let enable = if mode.as_bytes().eq_ignore_ascii_case(b"ON") {
    true
  } else if mode.as_bytes().eq_ignore_ascii_case(b"OFF") {
    if !rest.is_empty() {
      return Err(TrackingError::Syntax);
    }
    false
  } else {
    return Err(TrackingError::Syntax);
  };
  if !enable {
    return Ok(ParsedTracking::Off);
  }

  let mut redirect_id: Option<i64> = None;
  let mut bcast = false;
  let mut optin = false;
  let mut optout = false;
  let mut noloop = false;
  let mut prefixes: Vec<Vec<u8>> = Vec::new();

  let mut idx = 0;
  while idx < rest.len() {
    let opt = rest[idx].as_bytes();
    if opt.eq_ignore_ascii_case(b"REDIRECT") {
      if redirect_id.is_some() {
        return Err(TrackingError::Syntax);
      }
      let id_arg = rest.get(idx + 1).ok_or(TrackingError::Syntax)?;
      let parsed = number::<i64>(id_arg.as_bytes()).map_err(|_| TrackingError::RedirectInt)?;
      redirect_id = Some(parsed);
      idx += 2;
    } else if opt.eq_ignore_ascii_case(b"BCAST") {
      bcast = true;
      idx += 1;
    } else if opt.eq_ignore_ascii_case(b"OPTIN") {
      optin = true;
      idx += 1;
    } else if opt.eq_ignore_ascii_case(b"OPTOUT") {
      optout = true;
      idx += 1;
    } else if opt.eq_ignore_ascii_case(b"NOLOOP") {
      noloop = true;
      idx += 1;
    } else if opt.eq_ignore_ascii_case(b"PREFIX") {
      let prefix_arg = rest.get(idx + 1).ok_or(TrackingError::Syntax)?;
      if prefixes.len() >= max_prefixes {
        return Err(TrackingError::LimitExceeded);
      }
      prefixes.push(prefix_arg.as_bytes().to_vec());
      idx += 2;
    } else {
      return Err(TrackingError::Syntax);
    }
  }

  validate_tracking_options(bcast, optin, optout, &prefixes)?;
  validate_prefixes_disjoint(&prefixes)?;

  Ok(ParsedTracking::On {
    redirect_id,
    bcast,
    optin,
    optout,
    noloop,
    prefixes,
  })
}
