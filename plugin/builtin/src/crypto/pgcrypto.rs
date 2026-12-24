//! PostgreSQL `pgcrypto` built-in extension.
//!
//! Digest/HMAC algorithms are registered polymorphically (`anynonarray`) so a
//! single descriptor accepts both `text` and `bytea`; each handler validates
//! the concrete datum at runtime.
//!
//! `pgp_sym_encrypt`/`pgp_sym_decrypt` use a compact proprietary container
//! rather than full RFC 4880 OpenPGP (armor, literal packets, session-key
//! packets and MDC are out of scope here). The wire format is:
//!
//! ```text
//! "PGTK" | version(1) | salt(16) | nonce(12) | chacha20(plaintext) | hmac-sha256(32)
//! ```
//!
//! Keys are derived with PBKDF2-HMAC-SHA256 from the passphrase and salt; the
//! trailing MAC covers every preceding byte and is verified in constant time.
//! The text and `_bytea` overloads share this container, differing only in
//! whether the decrypted payload must be valid UTF-8.

use core::str::from_utf8;

use std::borrow::Cow;

use anydb_plugin_core::{
  arity_err,
  ascii_lower,
  datum_i32,
  datum_str,
  plugin_err,
  sqlstate::SQLSTATE_INVALID_PARAMETER_VALUE,
};
use anydb_spi_plugin::{
  PgPlugin,
  PluginErr,
  PluginHost,
  PluginManifest,
  PluginScalarDispatch,
  PluginVolatility,
  PluginResult,
  ScalarPluginFnPtr,
  PluginFuncDef as SpiPluginFuncDef,
};
use anydb_spi_type::{Datum, OwnedDatum, SqlType, UuidBytes};
use pwhash::unix::crypt as crypt_password;
use uuid::Uuid;

use super::{
  hash::{fn_digest, fn_hmac},
  pgp::{fn_pgp_sym_decrypt, fn_pgp_sym_decrypt_bytea, fn_pgp_sym_encrypt},
  rng::{fill_random, random_vec},
};

/// Maximum synchronous CSPRNG burst accepted by `gen_random_bytes`.
const MAX_RANDOM_LEN: i32 = 1024;
/// bcrypt salt alphabet (OpenBSD base64 order).
const BCRYPT_ALPH: &[u8; 64] = b"./ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789";
/// crypt(3) salt alphabet (`./0-9A-Za-z`).
const CRYPT_ALPH: &[u8; 64] = b"./0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz";

/// Built-in PostgreSQL `pgcrypto` extension provider.
#[derive(Debug, Clone, Copy, Default)]
pub struct PgCryptoPlugin;

const PGCRYPTO_MANIFEST: PluginManifest = PluginManifest {
  name: Cow::Borrowed("pgcrypto"),
  default_version: Cow::Borrowed("1.3"),
  comment: Cow::Borrowed("cryptographic functions"),
  relocatable: true,
  superuser: false,
  schema: None,
  require_li: Cow::Borrowed(&[]),
  module_pathname: None,
  feature_name: Some("pgcrypto"),
};

const PGCRYPTO_FUNC_LI: &[SpiPluginFuncDef] = &[
  SpiPluginFuncDef::static_scalar("gen_random_uuid", &[], SqlType::Uuid)
    .with_volatility(PluginVolatility::Volatile),
  SpiPluginFuncDef::static_scalar("gen_random_bytes", &[SqlType::Int4], SqlType::Bytea)
    .with_volatility(PluginVolatility::Volatile),
  SpiPluginFuncDef::static_scalar("digest", &[SqlType::AnyNonArray, SqlType::Text], SqlType::Bytea),
  SpiPluginFuncDef::static_scalar(
    "hmac",
    &[SqlType::AnyNonArray, SqlType::AnyNonArray, SqlType::Text],
    SqlType::Bytea,
  ),
  SpiPluginFuncDef::static_scalar("gen_salt", &[SqlType::Text], SqlType::Text)
    .with_volatility(PluginVolatility::Volatile),
  SpiPluginFuncDef::static_scalar("gen_salt", &[SqlType::Text, SqlType::Int4], SqlType::Text)
    .with_volatility(PluginVolatility::Volatile),
  SpiPluginFuncDef::static_scalar("crypt", &[SqlType::Text, SqlType::Text], SqlType::Text),
  SpiPluginFuncDef::static_scalar(
    "pgp_sym_encrypt",
    &[SqlType::Text, SqlType::Text],
    SqlType::Bytea,
  )
  .with_volatility(PluginVolatility::Volatile),
  SpiPluginFuncDef::static_scalar(
    "pgp_sym_encrypt",
    &[SqlType::Text, SqlType::Text, SqlType::Text],
    SqlType::Bytea,
  )
  .with_volatility(PluginVolatility::Volatile),
  SpiPluginFuncDef::static_scalar(
    "pgp_sym_encrypt_bytea",
    &[SqlType::Bytea, SqlType::Text],
    SqlType::Bytea,
  )
  .with_volatility(PluginVolatility::Volatile),
  SpiPluginFuncDef::static_scalar(
    "pgp_sym_encrypt_bytea",
    &[SqlType::Bytea, SqlType::Text, SqlType::Text],
    SqlType::Bytea,
  )
  .with_volatility(PluginVolatility::Volatile),
  SpiPluginFuncDef::static_scalar(
    "pgp_sym_decrypt",
    &[SqlType::Bytea, SqlType::Text],
    SqlType::Text,
  ),
  SpiPluginFuncDef::static_scalar(
    "pgp_sym_decrypt",
    &[SqlType::Bytea, SqlType::Text, SqlType::Text],
    SqlType::Text,
  ),
  SpiPluginFuncDef::static_scalar(
    "pgp_sym_decrypt_bytea",
    &[SqlType::Bytea, SqlType::Text],
    SqlType::Bytea,
  ),
  SpiPluginFuncDef::static_scalar(
    "pgp_sym_decrypt_bytea",
    &[SqlType::Bytea, SqlType::Text, SqlType::Text],
    SqlType::Bytea,
  ),
];

const PGCRYPTO_PTR_LI: [ScalarPluginFnPtr; PGCRYPTO_FUNC_LI.len()] = [
  fn_gen_random_uuid,
  fn_gen_random_bytes,
  fn_digest,
  fn_hmac,
  fn_gen_salt,
  fn_gen_salt,
  fn_crypt,
  fn_pgp_sym_encrypt,
  fn_pgp_sym_encrypt,
  fn_pgp_sym_encrypt,
  fn_pgp_sym_encrypt,
  fn_pgp_sym_decrypt,
  fn_pgp_sym_decrypt,
  fn_pgp_sym_decrypt_bytea,
  fn_pgp_sym_decrypt_bytea,
];

impl PgPlugin for PgCryptoPlugin {
  fn manifest(&self) -> &PluginManifest {
    &PGCRYPTO_MANIFEST
  }

  fn func_li(&self) -> &[SpiPluginFuncDef] {
    PGCRYPTO_FUNC_LI
  }

  fn scalar_dispatch(&self, func_idx: usize) -> Option<PluginScalarDispatch> {
    PGCRYPTO_PTR_LI
      .get(func_idx)
      .copied()
      .map(PluginScalarDispatch::Ptr)
  }

  fn invoke_scalar(
    &self,
    name: &str,
    arg_li: &[Datum<'_>],
    host: &mut dyn PluginHost,
  ) -> PluginResult<OwnedDatum> {
    match ascii_lower(name).as_ref() {
      "gen_random_uuid" => fn_gen_random_uuid(arg_li, host),
      "gen_random_bytes" => fn_gen_random_bytes(arg_li, host),
      "digest" => fn_digest(arg_li, host),
      "hmac" => fn_hmac(arg_li, host),
      "gen_salt" => fn_gen_salt(arg_li, host),
      "crypt" => fn_crypt(arg_li, host),
      "pgp_sym_encrypt" | "pgp_sym_encrypt_bytea" => fn_pgp_sym_encrypt(arg_li, host),
      "pgp_sym_decrypt" => fn_pgp_sym_decrypt(arg_li, host),
      "pgp_sym_decrypt_bytea" => fn_pgp_sym_decrypt_bytea(arg_li, host),
      _ => Err(PluginErr::NotFound(name.into())),
    }
  }

  fn invoke_set(
    &self,
    name: &str,
    _arg_li: &[OwnedDatum],
    _host: &mut dyn PluginHost,
  ) -> PluginResult<Vec<Vec<OwnedDatum>>> {
    Err(PluginErr::NotFound(name.into()))
  }
}

fn fn_gen_random_uuid(arg_li: &[Datum<'_>], _host: &mut dyn PluginHost) -> PluginResult<OwnedDatum> {
  let [] = arg_li else {
    return Err(arity_err("gen_random_uuid", arg_li.len()));
  };
  Ok(OwnedDatum::Uuid(UuidBytes::new(*Uuid::new_v4().as_bytes())))
}

fn fn_gen_random_bytes(arg_li: &[Datum<'_>], _host: &mut dyn PluginHost) -> PluginResult<OwnedDatum> {
  let [cnt] = arg_li else {
    return Err(arity_err("gen_random_bytes", arg_li.len()));
  };
  let len = datum_i32(cnt)?;
  if !(1..=MAX_RANDOM_LEN).contains(&len) {
    return Err(plugin_err(
      SQLSTATE_INVALID_PARAMETER_VALUE,
      "gen_random_bytes count must be in 1..=1024",
    ));
  }
  let raw = random_vec(len as usize)?;
  Ok(OwnedDatum::Bytea(raw.into()))
}

fn push_u32(out: &mut String, mut value: u32) {
  if value == 0 {
    out.push('0');
    return;
  }
  let mut buf = [0_u8; 10];
  let mut idx = buf.len();
  while value > 0 {
    idx -= 1;
    buf[idx] = b'0' + (value % 10) as u8;
    value /= 10;
  }
  // ASCII digits are always valid UTF-8.
  if let Ok(text) = from_utf8(&buf[idx..]) {
    out.push_str(text);
  }
}

fn push_cost(out: &mut String, cost: u32) {
  out.push((b'0' + (cost / 10) as u8) as char);
  out.push((b'0' + (cost % 10) as u8) as char);
}

fn random_salt<const N: usize>(alphabet: &[u8; 64]) -> PluginResult<[u8; N]> {
  let source: [u8; N] = fill_random()?;
  let mut out = [0_u8; N];
  for (dst, src) in out.iter_mut().zip(source.iter()) {
    *dst = alphabet[(src & 0x3f) as usize];
  }
  Ok(out)
}

fn bcrypt_salt() -> PluginResult<[u8; 22]> {
  let raw: [u8; 16] = fill_random()?;
  let mut out = [0_u8; 22];
  let mut idx = 0;
  let mut pos = 0;
  while pos < raw.len() {
    let first = raw[pos];
    out[idx] = BCRYPT_ALPH[(first >> 2) as usize];
    idx += 1;
    let mut carry = (first & 0x03) << 4;
    if pos + 1 >= raw.len() {
      out[idx] = BCRYPT_ALPH[carry as usize];
      break;
    }
    carry |= raw[pos + 1] >> 4;
    out[idx] = BCRYPT_ALPH[carry as usize];
    idx += 1;
    let mut carry = (raw[pos + 1] & 0x0f) << 2;
    if pos + 2 >= raw.len() {
      out[idx] = BCRYPT_ALPH[carry as usize];
      break;
    }
    carry |= raw[pos + 2] >> 6;
    out[idx] = BCRYPT_ALPH[carry as usize];
    idx += 1;
    out[idx] = BCRYPT_ALPH[(raw[pos + 2] & 0x3f) as usize];
    idx += 1;
    pos += 3;
  }
  Ok(out)
}

fn encode_xdes_round_cnt(mut round_cnt: u32) -> [u8; 4] {
  let mut out = [0_u8; 4];
  for slot in &mut out {
    *slot = CRYPT_ALPH[(round_cnt & 0x3f) as usize];
    round_cnt >>= 6;
  }
  out
}

fn push_salt(out: &mut String, salt: &[u8]) {
  for &byte in salt {
    out.push(char::from(byte));
  }
}

fn fn_gen_salt(arg_li: &[Datum<'_>], _host: &mut dyn PluginHost) -> PluginResult<OwnedDatum> {
  let (kind, round_opt) = match arg_li {
    [kind] => (datum_str(kind)?, None),
    [kind, round_cnt] => (datum_str(kind)?, Some(datum_i32(round_cnt)?)),
    _ => return Err(arity_err("gen_salt", arg_li.len())),
  };
  let out = if kind.eq_ignore_ascii_case("bf") {
    let cost = round_opt.unwrap_or(6);
    if !(4..=31).contains(&cost) {
      return Err(plugin_err(
        SQLSTATE_INVALID_PARAMETER_VALUE,
        "bf rounds must be in 4..=31",
      ));
    }
    let mut out = String::with_capacity(29);
    out.push_str("$2b$");
    push_cost(&mut out, cost as u32);
    out.push('$');
    push_salt(&mut out, &bcrypt_salt()?);
    out
  } else if kind.eq_ignore_ascii_case("md5") {
    if round_opt.is_some_and(|round_cnt| round_cnt <= 0) {
      return Err(plugin_err(
        SQLSTATE_INVALID_PARAMETER_VALUE,
        "md5 rounds must be positive",
      ));
    }
    let salt: [u8; 8] = random_salt(CRYPT_ALPH)?;
    let mut out = String::with_capacity(12);
    out.push_str("$1$");
    push_salt(&mut out, &salt);
    out.push('$');
    out
  } else if kind.eq_ignore_ascii_case("sha256crypt") || kind.eq_ignore_ascii_case("sha512crypt") {
    let is_sha256 = kind.eq_ignore_ascii_case("sha256crypt");
    if let Some(round_cnt) = round_opt
      && !(1000..=999_999_999).contains(&round_cnt)
    {
      return Err(plugin_err(
        SQLSTATE_INVALID_PARAMETER_VALUE,
        "sha-crypt rounds must be in 1000..=999999999",
      ));
    }
    let salt: [u8; 16] = random_salt(CRYPT_ALPH)?;
    let mut out = String::with_capacity(7 + 16 + 16);
    out.push_str(if is_sha256 { "$5$" } else { "$6$" });
    if let Some(round_cnt) = round_opt {
      out.push_str("rounds=");
      push_u32(&mut out, round_cnt as u32);
      out.push('$');
    }
    push_salt(&mut out, &salt);
    out.push('$');
    out
  } else if kind.eq_ignore_ascii_case("des") {
    if round_opt.is_some_and(|round_cnt| round_cnt <= 0) {
      return Err(plugin_err(
        SQLSTATE_INVALID_PARAMETER_VALUE,
        "des rounds must be positive",
      ));
    }
    let salt: [u8; 2] = random_salt(CRYPT_ALPH)?;
    let mut out = String::with_capacity(2);
    push_salt(&mut out, &salt);
    out
  } else if kind.eq_ignore_ascii_case("xdes") {
    let round_cnt = round_opt.unwrap_or(7250);
    if !(1..=16_777_215).contains(&round_cnt) {
      return Err(plugin_err(
        SQLSTATE_INVALID_PARAMETER_VALUE,
        "xdes rounds must be in 1..=16777215",
      ));
    }
    let salt: [u8; 4] = random_salt(CRYPT_ALPH)?;
    let mut out = String::with_capacity(9);
    out.push('_');
    push_salt(&mut out, &encode_xdes_round_cnt(round_cnt as u32));
    push_salt(&mut out, &salt);
    out
  } else {
    return Err(plugin_err(
      SQLSTATE_INVALID_PARAMETER_VALUE,
      format!("Unknown salt algorithm: \"{kind}\""),
    ));
  };
  Ok(OwnedDatum::Text(out.into()))
}

fn is_crypt64(byte: u8) -> bool {
  byte.is_ascii_alphanumeric() || byte == b'.' || byte == b'/'
}

fn is_bcrypt64(byte: u8) -> bool {
  byte.is_ascii_alphanumeric() || byte == b'.' || byte == b'/'
}

fn validate_salt(salt: &str) -> PluginResult<()> {
  if salt.is_empty() {
    return Err(plugin_err(
      SQLSTATE_INVALID_PARAMETER_VALUE,
      "crypt salt must not be empty",
    ));
  }
  let raw = salt.as_bytes();
  let bcrypt_body = salt
    .strip_prefix("$2a$")
    .or_else(|| salt.strip_prefix("$2b$"))
    .or_else(|| salt.strip_prefix("$2y$"));
  if let Some(body) = bcrypt_body {
    if body.len() < 25 || !body.as_bytes()[..2].iter().all(u8::is_ascii_digit) {
      return Err(plugin_err(
        SQLSTATE_INVALID_PARAMETER_VALUE,
        "invalid bcrypt salt",
      ));
    }
    let salt_part = &body.as_bytes()[3..];
    if salt_part.len() < 22 || !salt_part[..22].iter().all(|byte| is_bcrypt64(*byte)) {
      return Err(plugin_err(
        SQLSTATE_INVALID_PARAMETER_VALUE,
        "invalid bcrypt salt",
      ));
    }
    return Ok(());
  }
  if let Some(body) = salt.strip_prefix("$1$") {
    let Some(end) = body.find('$') else {
      return Err(plugin_err(
        SQLSTATE_INVALID_PARAMETER_VALUE,
        "invalid md5-crypt salt",
      ));
    };
    let salt_part = &body[..end];
    if salt_part.is_empty()
      || salt_part.len() > 8
      || !salt_part.as_bytes().iter().all(|byte| is_crypt64(*byte))
    {
      return Err(plugin_err(
        SQLSTATE_INVALID_PARAMETER_VALUE,
        "invalid md5-crypt salt",
      ));
    }
    return Ok(());
  }
  let sha_body = salt
    .strip_prefix("$5$")
    .or_else(|| salt.strip_prefix("$6$"));
  if let Some(body) = sha_body {
    let rest = if let Some(after_prefix) = body.strip_prefix("rounds=") {
      let Some(end) = after_prefix.find('$') else {
        return Err(plugin_err(
          SQLSTATE_INVALID_PARAMETER_VALUE,
          "invalid sha-crypt salt",
        ));
      };
      if !after_prefix[..end]
        .bytes()
        .all(|byte| byte.is_ascii_digit())
      {
        return Err(plugin_err(
          SQLSTATE_INVALID_PARAMETER_VALUE,
          "invalid sha-crypt rounds",
        ));
      }
      &after_prefix[end + 1..]
    } else {
      body
    };
    let Some(end) = rest.find('$') else {
      return Err(plugin_err(
        SQLSTATE_INVALID_PARAMETER_VALUE,
        "invalid sha-crypt salt",
      ));
    };
    let salt_part = &rest[..end];
    if salt_part.is_empty()
      || salt_part.len() > 16
      || !salt_part.as_bytes().iter().all(|byte| is_crypt64(*byte))
    {
      return Err(plugin_err(
        SQLSTATE_INVALID_PARAMETER_VALUE,
        "invalid sha-crypt salt",
      ));
    }
    return Ok(());
  }
  if let Some(body) = salt.strip_prefix('_') {
    if body.len() < 8 || !body.as_bytes()[..8].iter().all(|byte| is_crypt64(*byte)) {
      return Err(plugin_err(
        SQLSTATE_INVALID_PARAMETER_VALUE,
        "invalid xdes salt",
      ));
    }
    return Ok(());
  }
  if raw.len() < 2 || !raw[..2].iter().all(|byte| is_crypt64(*byte)) {
    return Err(plugin_err(
      SQLSTATE_INVALID_PARAMETER_VALUE,
      "invalid des salt",
    ));
  }
  Ok(())
}

fn fn_crypt(arg_li: &[Datum<'_>], _host: &mut dyn PluginHost) -> PluginResult<OwnedDatum> {
  let [password, salt] = arg_li else {
    return Err(arity_err("crypt", arg_li.len()));
  };
  let password = datum_str(password)?;
  let salt = datum_str(salt)?;
  validate_salt(salt)?;
  let hashed = crypt_password(password, salt).map_err(|err| {
    plugin_err(
      SQLSTATE_INVALID_PARAMETER_VALUE,
      format!("crypt failed: {err}"),
    )
  })?;
  Ok(OwnedDatum::Text(hashed.into()))
}
