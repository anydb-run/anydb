//! `gen_salt` and `crypt`: crypt(3) salt strings in the formats of
//! `crypt-gensalt.c`, with hashing delegated to `pwhash`.

use anydb_plugin_core::{
  SQLSTATE_EXTERNAL_ROUTINE_INVOCATION_EXCEPTION, SQLSTATE_INVALID_PARAMETER_VALUE, args, i32,
  plugin_err, text,
};
use anydb_spi_plugin::{PluginErr, PluginHost, PluginResult};
use anydb_spi_type::{Datum, OwnedDatum};
use itoa::Buffer as ItoaBuffer;
use pwhash::unix;

use super::{
  budget::{self, Budget, MIN_BF_ROUND, MIN_SHA_ROUND},
  rng::random_array,
};

/// crypt(3) base64 alphabet (`./0-9A-Za-z`).
const ITOA64: &[u8; 64] = b"./0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz";
/// bcrypt base64 alphabet (OpenBSD order).
const BCRYPT64: &[u8; 64] = b"./ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789";

/// Appends `value` as `cnt` crypt base64 digits, least significant first.
fn push_to64(out: &mut String, mut value: u32, cnt: usize) {
  for _ in 0..cnt {
    out.push(ITOA64[(value & 0x3f) as usize] as char);
    value >>= 6;
  }
}

/// Appends three bytes as four crypt base64 digits of their little-endian
/// 24-bit value.
fn push_le24(out: &mut String, byte_li: &[u8; 3]) {
  let value = u32::from(byte_li[0]) | (u32::from(byte_li[1]) << 8) | (u32::from(byte_li[2]) << 16);
  push_to64(out, value, 4);
}

/// Appends every byte as its low six bits, like the shacrypt generators.
fn push_low6(out: &mut String, byte_li: &[u8]) {
  for &byte in byte_li {
    out.push(ITOA64[usize::from(byte & 0x3f)] as char);
  }
}

/// Appends 16 salt bytes as the 22-digit bcrypt base64 of crypt_blowfish.
fn push_bcrypt64(out: &mut String, raw: &[u8; 16]) {
  let mut sextet = |sextet: u8| out.push(BCRYPT64[usize::from(sextet)] as char);
  for idx in (0..15).step_by(3) {
    let triple = &raw[idx..idx + 3];
    sextet(triple[0] >> 2);
    sextet(((triple[0] & 0x03) << 4) | (triple[1] >> 4));
    sextet(((triple[1] & 0x0f) << 2) | (triple[2] >> 6));
    sextet(triple[2] & 0x3f);
  }
  // The final byte only fills the first two sextets of the last group.
  sextet(raw[15] >> 2);
  sextet((raw[15] & 0x03) << 4);
}

/// Salt algorithms of `gen_list`.
#[derive(Clone, Copy)]
enum Salt {
  Des,
  Md5,
  Xdes,
  Bf,
  Sha256,
  Sha512,
}

impl Salt {
  /// Resolves an algorithm name case-insensitively.
  fn parse(name: &str) -> PluginResult<Self> {
    const NAME_LI: [(&str, Salt); 6] = [
      ("des", Salt::Des),
      ("md5", Salt::Md5),
      ("xdes", Salt::Xdes),
      ("bf", Salt::Bf),
      ("sha256crypt", Salt::Sha256),
      ("sha512crypt", Salt::Sha512),
    ];
    NAME_LI
      .iter()
      .find(|(candidate, _)| candidate.eq_ignore_ascii_case(name))
      .map(|(_, salt)| *salt)
      .ok_or_else(|| bad_salt("Unknown salt algorithm"))
  }
}

/// `px_gen_salt` failure, reported with the `gen_salt:` prefix.
fn bad_salt(msg: &str) -> PluginErr {
  plugin_err(SQLSTATE_INVALID_PARAMETER_VALUE, format!("gen_salt: {msg}"))
}

/// Cost parameter read from one `crypt(3)` salt string.
#[derive(Clone, Copy)]
enum SaltCost {
  /// bcrypt cost, running `2^cost` key setup rounds.
  Bf(u32),
  /// Round count of `sha256crypt`, `sha512crypt`, `$sha1$` or BSDI extended DES.
  Rounds(u32),
  /// Fixed-cost or malformed salt: `pwhash` decides the verdict itself.
  Fixed,
}

/// Decodes the four crypt-base64 digits carrying BSDI extended DES rounds.
fn decode_xdes_round(raw: &str) -> Option<u32> {
  let mut value = 0_u32;
  for (idx, byte) in raw.bytes().enumerate() {
    let digit = ITOA64.iter().position(|&candidate| candidate == byte)?;
    value |= (digit as u32) << (6 * idx);
  }
  Some(value)
}

/// Extracts the cost parameter exactly where `pwhash::unix::crypt` reads it.
///
/// A malformed salt reports [`SaltCost::Fixed`] so the caller lets `pwhash`
/// raise the format error instead of a budget verdict.
fn salt_cost(salt: &str) -> PluginResult<SaltCost> {
  if let Some(rest) = salt.strip_prefix('_') {
    return Ok(
      rest
        .get(..4)
        .and_then(decode_xdes_round)
        .map_or(SaltCost::Fixed, SaltCost::Rounds),
    );
  }
  let Some(rest) = salt.strip_prefix('$') else {
    return Ok(SaltCost::Fixed);
  };
  let (scheme, rest) = rest.split_once('$').unwrap_or((rest, ""));
  Ok(match scheme {
    "2a" | "2b" | "2y" => {
      let (cost, _) = rest.split_once('$').unwrap_or((rest, ""));
      if cost.len() != 2 {
        return Ok(SaltCost::Fixed);
      }
      cost.parse::<u32>().map_or(SaltCost::Fixed, SaltCost::Bf)
    }
    "5" | "6" => {
      let (first, _) = rest.split_once('$').unwrap_or((rest, ""));
      let Some(raw) = first.strip_prefix("rounds=") else {
        return Ok(SaltCost::Fixed);
      };
      parse_round_field(raw)?.map_or(SaltCost::Fixed, SaltCost::Rounds)
    }
    "sha1" => {
      let (rounds, _) = rest.split_once('$').unwrap_or((rest, ""));
      parse_round_field(rounds)?.map_or(SaltCost::Fixed, SaltCost::Rounds)
    }
    _ => SaltCost::Fixed,
  })
}

/// Parses a crypt round field, rejecting numeric values above `u32::MAX`
/// instead of letting `pwhash` reinterpret them with a wider integer type.
fn parse_round_field(raw: &str) -> PluginResult<Option<u32>> {
  let digits = raw.strip_prefix('+').unwrap_or(raw);
  if digits.is_empty() || !digits.bytes().all(|byte| byte.is_ascii_digit()) {
    return Ok(None);
  }
  match digits.parse::<u32>() {
    Ok(rounds) => Ok(Some(rounds)),
    Err(_) => Err(plugin_err(
      SQLSTATE_INVALID_PARAMETER_VALUE,
      format!("crypt rounds {raw} exceed the supported range"),
    )),
  }
}

/// Rejects a salt whose derivation cost exceeds the per-core budget.
fn check_salt_cost(salt: &str, budget: Budget) -> PluginResult<()> {
  match salt_cost(salt)? {
    SaltCost::Bf(cost) if cost > budget.max_bf_round => {
      Err(budget::over_budget("bcrypt", cost, budget.max_bf_round))
    }
    SaltCost::Rounds(rounds) if rounds > budget.max_sha_round => {
      Err(budget::over_budget("crypt", rounds, budget.max_sha_round))
    }
    _ => Ok(()),
  }
}

/// Generates a salt string; `rounds == 0` selects the algorithm default and
/// algorithms without rounds ignore it. Every round count also obeys the
/// per-core compute budget.
fn gen_salt(name: &str, rounds: i32, host: &dyn PluginHost) -> PluginResult<OwnedDatum> {
  let salt = Salt::parse(name)?;
  let budget = Budget::from_host(host);
  let mut out = String::with_capacity(34);
  match salt {
    Salt::Des => push_low6(&mut out, &random_array::<2>()?),
    Salt::Md5 => {
      let [a, b, c, d, e, f] = random_array()?;
      out.push_str("$1$");
      push_le24(&mut out, &[a, b, c]);
      push_le24(&mut out, &[d, e, f]);
      out.push('$');
    }
    Salt::Xdes => {
      // Even counts leak weak DES keys, so they are rejected.
      let max = budget.max_sha_round.min(0x00ff_ffff) as i32;
      let count = match rounds {
        0 => 725_u32,
        _ if rounds % 2 == 1 && (1..=max).contains(&rounds) => rounds as u32,
        _ => return Err(bad_salt("Incorrect number of rounds")),
      };
      out.push('_');
      push_to64(&mut out, count, 4);
      push_le24(&mut out, &random_array()?);
    }
    Salt::Bf => {
      let max = budget.max_bf_round as i32;
      let count = match rounds {
        0 => 6,
        _ if (MIN_BF_ROUND..=max).contains(&rounds) => rounds,
        _ => return Err(bad_salt("Incorrect number of rounds")),
      };
      out.push_str("$2a$");
      out.push((b'0' + (count / 10) as u8) as char);
      out.push((b'0' + (count % 10) as u8) as char);
      out.push('$');
      push_bcrypt64(&mut out, &random_array()?);
    }
    Salt::Sha256 | Salt::Sha512 => {
      let max = budget.max_sha_round as i32;
      let count = match rounds {
        0 => 5000,
        _ if (MIN_SHA_ROUND..=max).contains(&rounds) => rounds,
        _ => return Err(bad_salt("Incorrect number of rounds")),
      };
      out.push_str(if matches!(salt, Salt::Sha256) {
        "$5$"
      } else {
        "$6$"
      });
      out.push_str("rounds=");
      out.push_str(ItoaBuffer::new().format(count));
      out.push('$');
      push_low6(&mut out, &random_array::<16>()?);
      out.push('$');
    }
  }
  Ok(OwnedDatum::Text(out.into()))
}

/// `gen_salt(text)`.
pub(crate) fn fn_gen_salt(
  arg_li: &[Datum<'_>],
  host: &mut dyn PluginHost,
) -> PluginResult<OwnedDatum> {
  let [name] = args::<1>(arg_li)?;
  gen_salt(text(name)?, 0, host)
}

/// `gen_salt(text, int4)`.
pub(crate) fn fn_gen_salt_rounds(
  arg_li: &[Datum<'_>],
  host: &mut dyn PluginHost,
) -> PluginResult<OwnedDatum> {
  let [name, rounds] = args::<2>(arg_li)?;
  gen_salt(text(name)?, i32(rounds)?, host)
}

/// `crypt(text, text)`.
pub(crate) fn fn_crypt(
  arg_li: &[Datum<'_>],
  host: &mut dyn PluginHost,
) -> PluginResult<OwnedDatum> {
  let [password, salt] = args::<2>(arg_li)?;
  let salt = text(salt)?;
  check_salt_cost(salt, Budget::from_host(host))?;
  super::budget::record_crypt_derivation();
  let hashed = unix::crypt(text(password)?, salt).map_err(|_| {
    plugin_err(
      SQLSTATE_EXTERNAL_ROUTINE_INVOCATION_EXCEPTION,
      "crypt(3) returned NULL",
    )
  })?;
  Ok(OwnedDatum::Text(hashed.into()))
}
