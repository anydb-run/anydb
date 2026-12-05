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

use anydb_base::{OwnedDatum, SQLSTATE_INVALID_PARAMETER_VALUE, SqlType};
use anydb_plugin_spi::{
  PgPlugin, PluginFuncDef, PluginHost, PluginManifest, PluginVolatility, Result, plugin_err,
};
use hmac::{Hmac, KeyInit, Mac};
use md5::{Digest as _, Md5};
use pbkdf2::pbkdf2_hmac;
use pwhash::unix::crypt as crypt_password;
use sha2::{Sha224, Sha256, Sha384, Sha512};
use uuid::Uuid;

use super::{
  datum::{arity_err, datum_i32, datum_raw, datum_str},
  sha1,
};

/// PBKDF2 iteration count for the symmetric PGP key derivation.
const PBKDF2_ITER_CNT: u32 = 10_000;
/// Proprietary container magic. See the module comment for the layout.
const PGP_MAGIC: &[u8; 4] = b"PGTK";
/// Container format version.
const PGP_VERSION: u8 = 2;
/// Fixed header bytes before the ciphertext: magic + version + salt + nonce.
const PGP_HEAD_LEN: usize = 4 + 1 + 16 + 12;
/// HMAC-SHA256 tag length.
const PGP_TAG_LEN: usize = 32;
/// Maximum synchronous CSPRNG burst accepted by `gen_random_bytes`.
const MAX_RANDOM_LEN: i32 = 1024;
/// bcrypt salt alphabet (OpenBSD base64 order).
const BCRYPT_ALPH: &[u8; 64] = b"./ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789";
/// crypt(3) salt alphabet (`./0-9A-Za-z`).
const CRYPT_ALPH: &[u8; 64] = b"./0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz";

/// Built-in PostgreSQL `pgcrypto` extension provider.
#[derive(Debug, Clone, Copy, Default)]
pub struct PgCryptoPlugin;

impl PgPlugin for PgCryptoPlugin {
  fn manifest(&self) -> PluginManifest {
    PluginManifest {
      name: String::from("pgcrypto"),
      default_version: String::from("1.3"),
      comment: String::from("cryptographic functions"),
      relocatable: true,
      superuser: false,
      schema: None,
      require_li: Vec::new(),
      module_pathname: None,
      feature_name: Some("pgcrypto"),
    }
  }

  fn func_li(&self) -> Vec<PluginFuncDef> {
    vec![
      PluginFuncDef::scalar_fn("gen_random_uuid", vec![], SqlType::Uuid, fn_gen_random_uuid)
        .with_volatility(PluginVolatility::Volatile),
      PluginFuncDef::scalar_fn(
        "gen_random_bytes",
        vec![SqlType::Int4],
        SqlType::Bytea,
        fn_gen_random_bytes,
      )
      .with_volatility(PluginVolatility::Volatile),
      PluginFuncDef::scalar_fn(
        "digest",
        vec![SqlType::AnyNonArray, SqlType::Text],
        SqlType::Bytea,
        fn_digest,
      ),
      PluginFuncDef::scalar_fn(
        "hmac",
        vec![SqlType::AnyNonArray, SqlType::AnyNonArray, SqlType::Text],
        SqlType::Bytea,
        fn_hmac,
      ),
      PluginFuncDef::scalar_fn("gen_salt", vec![SqlType::Text], SqlType::Text, fn_gen_salt)
        .with_volatility(PluginVolatility::Volatile),
      PluginFuncDef::scalar_fn(
        "gen_salt",
        vec![SqlType::Text, SqlType::Int4],
        SqlType::Text,
        fn_gen_salt,
      )
      .with_volatility(PluginVolatility::Volatile),
      PluginFuncDef::scalar_fn(
        "crypt",
        vec![SqlType::Text, SqlType::Text],
        SqlType::Text,
        fn_crypt,
      ),
      PluginFuncDef::scalar_fn(
        "pgp_sym_encrypt",
        vec![SqlType::Text, SqlType::Text],
        SqlType::Bytea,
        fn_pgp_sym_encrypt,
      )
      .with_volatility(PluginVolatility::Volatile),
      PluginFuncDef::scalar_fn(
        "pgp_sym_encrypt",
        vec![SqlType::Text, SqlType::Text, SqlType::Text],
        SqlType::Bytea,
        fn_pgp_sym_encrypt,
      )
      .with_volatility(PluginVolatility::Volatile),
      PluginFuncDef::scalar_fn(
        "pgp_sym_encrypt_bytea",
        vec![SqlType::Bytea, SqlType::Text],
        SqlType::Bytea,
        fn_pgp_sym_encrypt,
      )
      .with_volatility(PluginVolatility::Volatile),
      PluginFuncDef::scalar_fn(
        "pgp_sym_encrypt_bytea",
        vec![SqlType::Bytea, SqlType::Text, SqlType::Text],
        SqlType::Bytea,
        fn_pgp_sym_encrypt,
      )
      .with_volatility(PluginVolatility::Volatile),
      PluginFuncDef::scalar_fn(
        "pgp_sym_decrypt",
        vec![SqlType::Bytea, SqlType::Text],
        SqlType::Text,
        fn_pgp_sym_decrypt,
      ),
      PluginFuncDef::scalar_fn(
        "pgp_sym_decrypt",
        vec![SqlType::Bytea, SqlType::Text, SqlType::Text],
        SqlType::Text,
        fn_pgp_sym_decrypt,
      ),
      PluginFuncDef::scalar_fn(
        "pgp_sym_decrypt_bytea",
        vec![SqlType::Bytea, SqlType::Text],
        SqlType::Bytea,
        fn_pgp_sym_decrypt_bytea,
      ),
      PluginFuncDef::scalar_fn(
        "pgp_sym_decrypt_bytea",
        vec![SqlType::Bytea, SqlType::Text, SqlType::Text],
        SqlType::Bytea,
        fn_pgp_sym_decrypt_bytea,
      ),
    ]
  }
}

fn fill_random<const N: usize>() -> Result<[u8; N]> {
  let mut buf = [0_u8; N];
  getrandom::fill(&mut buf)
    .map_err(|_| plugin_err(SQLSTATE_INVALID_PARAMETER_VALUE, "random generation failed"))?;
  Ok(buf)
}

fn random_vec(len: usize) -> Result<Vec<u8>> {
  let mut buf = vec![0_u8; len];
  getrandom::fill(&mut buf)
    .map_err(|_| plugin_err(SQLSTATE_INVALID_PARAMETER_VALUE, "random generation failed"))?;
  Ok(buf)
}

fn fn_gen_random_uuid(arg_li: &[OwnedDatum], _host: &mut dyn PluginHost) -> Result<OwnedDatum> {
  let [] = arg_li else {
    return Err(arity_err("gen_random_uuid", arg_li.len()));
  };
  Ok(OwnedDatum::Uuid(Uuid::new_v4()))
}

fn fn_gen_random_bytes(arg_li: &[OwnedDatum], _host: &mut dyn PluginHost) -> Result<OwnedDatum> {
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

fn fn_digest(arg_li: &[OwnedDatum], _host: &mut dyn PluginHost) -> Result<OwnedDatum> {
  let [data, algo] = arg_li else {
    return Err(arity_err("digest", arg_li.len()));
  };
  let payload = datum_raw(data)?;
  let algo = datum_str(algo)?;
  let digest = if algo.eq_ignore_ascii_case("md5") {
    OwnedDatum::Bytea(Md5::digest(payload).as_slice().into())
  } else if algo.eq_ignore_ascii_case("sha1") {
    OwnedDatum::Bytea(sha1::digest(payload).as_slice().into())
  } else if algo.eq_ignore_ascii_case("sha224") {
    OwnedDatum::Bytea(Sha224::digest(payload).as_slice().into())
  } else if algo.eq_ignore_ascii_case("sha256") {
    OwnedDatum::Bytea(Sha256::digest(payload).as_slice().into())
  } else if algo.eq_ignore_ascii_case("sha384") {
    OwnedDatum::Bytea(Sha384::digest(payload).as_slice().into())
  } else if algo.eq_ignore_ascii_case("sha512") {
    OwnedDatum::Bytea(Sha512::digest(payload).as_slice().into())
  } else {
    return Err(plugin_err(
      SQLSTATE_INVALID_PARAMETER_VALUE,
      format!("Cannot use \"{algo}\": No such hash algorithm"),
    ));
  };
  Ok(digest)
}

fn hmac_datum<M: KeyInit + Mac>(key: &[u8], data: &[u8]) -> Result<OwnedDatum> {
  let mut mac = <M as KeyInit>::new_from_slice(key)
    .map_err(|_| plugin_err(SQLSTATE_INVALID_PARAMETER_VALUE, "invalid HMAC key"))?;
  mac.update(data);
  let tag = mac.finalize().into_bytes();
  Ok(OwnedDatum::Bytea(tag.as_slice().into()))
}

fn fn_hmac(arg_li: &[OwnedDatum], _host: &mut dyn PluginHost) -> Result<OwnedDatum> {
  let [data, key, algo] = arg_li else {
    return Err(arity_err("hmac", arg_li.len()));
  };
  let payload = datum_raw(data)?;
  let key = datum_raw(key)?;
  let algo = datum_str(algo)?;
  let out = if algo.eq_ignore_ascii_case("md5") {
    hmac_datum::<Hmac<Md5>>(key, payload)?
  } else if algo.eq_ignore_ascii_case("sha1") {
    OwnedDatum::Bytea(sha1::hmac(key, payload).as_slice().into())
  } else if algo.eq_ignore_ascii_case("sha224") {
    hmac_datum::<Hmac<Sha224>>(key, payload)?
  } else if algo.eq_ignore_ascii_case("sha256") {
    hmac_datum::<Hmac<Sha256>>(key, payload)?
  } else if algo.eq_ignore_ascii_case("sha384") {
    hmac_datum::<Hmac<Sha384>>(key, payload)?
  } else if algo.eq_ignore_ascii_case("sha512") {
    hmac_datum::<Hmac<Sha512>>(key, payload)?
  } else {
    return Err(plugin_err(
      SQLSTATE_INVALID_PARAMETER_VALUE,
      format!("Cannot use \"{algo}\": No such hash algorithm"),
    ));
  };
  Ok(out)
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

fn random_salt<const N: usize>(alphabet: &[u8; 64]) -> Result<[u8; N]> {
  let source: [u8; N] = fill_random()?;
  let mut out = [0_u8; N];
  for (dst, src) in out.iter_mut().zip(source.iter()) {
    *dst = alphabet[(src & 0x3f) as usize];
  }
  Ok(out)
}

fn bcrypt_salt() -> Result<[u8; 22]> {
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

fn fn_gen_salt(arg_li: &[OwnedDatum], _host: &mut dyn PluginHost) -> Result<OwnedDatum> {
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

fn validate_salt(salt: &str) -> Result<()> {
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

fn fn_crypt(arg_li: &[OwnedDatum], _host: &mut dyn PluginHost) -> Result<OwnedDatum> {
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

fn chacha20_xor(key: &[u8; 32], nonce: &[u8; 12], data: &[u8]) -> Vec<u8> {
  let mut out = data.to_vec();
  chacha20_xor_in_place(key, nonce, &mut out);
  out
}

/// RFC 8439 ChaCha20 stream XOR applied in place.
fn chacha20_xor_in_place(key: &[u8; 32], nonce: &[u8; 12], data: &mut [u8]) {
  let mut key_words = [0_u32; 8];
  for (dst, chunk) in key_words.iter_mut().zip(key.as_chunks::<4>().0) {
    *dst = u32::from_le_bytes(*chunk);
  }
  let mut nonce_words = [0_u32; 3];
  for (dst, chunk) in nonce_words.iter_mut().zip(nonce.as_chunks::<4>().0) {
    *dst = u32::from_le_bytes(*chunk);
  }

  for (block_idx, chunk) in data.chunks_mut(64).enumerate() {
    let mut state = [0_u32; 16];
    state[..4].copy_from_slice(&[0x6170_7865, 0x3320_646e, 0x7962_2d32, 0x6b20_6574]);
    state[4..12].copy_from_slice(&key_words);
    state[12] = block_idx as u32;
    state[13..16].copy_from_slice(&nonce_words);
    let initial = state;
    for _ in 0..10 {
      quarter(&mut state, 0, 4, 8, 12);
      quarter(&mut state, 1, 5, 9, 13);
      quarter(&mut state, 2, 6, 10, 14);
      quarter(&mut state, 3, 7, 11, 15);
      quarter(&mut state, 0, 5, 10, 15);
      quarter(&mut state, 1, 6, 11, 12);
      quarter(&mut state, 2, 7, 8, 13);
      quarter(&mut state, 3, 4, 9, 14);
    }
    for (word, init) in state.iter_mut().zip(initial.iter()) {
      *word = word.wrapping_add(*init);
    }
    let mut block = [0_u8; 64];
    for (dst, word) in block.as_chunks_mut::<4>().0.iter_mut().zip(state.iter()) {
      *dst = word.to_le_bytes();
    }
    for (byte, mask) in chunk.iter_mut().zip(block.iter()) {
      *byte ^= mask;
    }
  }
}

fn quarter(state: &mut [u32; 16], a: usize, b: usize, c: usize, d: usize) {
  state[a] = state[a].wrapping_add(state[b]);
  state[d] = (state[d] ^ state[a]).rotate_left(16);
  state[c] = state[c].wrapping_add(state[d]);
  state[b] = (state[b] ^ state[c]).rotate_left(12);
  state[a] = state[a].wrapping_add(state[b]);
  state[d] = (state[d] ^ state[a]).rotate_left(8);
  state[c] = state[c].wrapping_add(state[d]);
  state[b] = (state[b] ^ state[c]).rotate_left(7);
}

fn derive_pgp_key_pair(pass: &[u8], salt: &[u8]) -> ([u8; 32], [u8; 32]) {
  let mut derived = [0_u8; 64];
  pbkdf2_hmac::<Sha256>(pass, salt, PBKDF2_ITER_CNT, &mut derived);
  let mut enc_key = [0_u8; 32];
  let mut mac_key = [0_u8; 32];
  enc_key.copy_from_slice(&derived[..32]);
  mac_key.copy_from_slice(&derived[32..]);
  (enc_key, mac_key)
}

fn validate_pgp_option(option_text: &str) -> Result<()> {
  for part in option_text.split(',') {
    let part = part.trim();
    if part.is_empty() {
      continue;
    }
    let Some((key, value)) = part.split_once('=') else {
      return Err(plugin_err(
        SQLSTATE_INVALID_PARAMETER_VALUE,
        format!("invalid pgp option: {part}"),
      ));
    };
    let key = key.trim();
    let known = [
      "cipher-algo",
      "s2k-mode",
      "s2k-count",
      "s2k-digest-algo",
      "compress-algo",
      "disable-mdc",
      "armor",
      "session-key",
      "convert-crlf",
    ];
    if !known.iter().any(|name| key.eq_ignore_ascii_case(name)) {
      return Err(plugin_err(
        SQLSTATE_INVALID_PARAMETER_VALUE,
        format!("unrecognized pgp option: {key}"),
      ));
    }
    if key.eq_ignore_ascii_case("cipher-algo") {
      let value = value.trim();
      let supported = ["aes128", "aes192", "aes256", "bf"];
      if !supported
        .iter()
        .any(|name| value.eq_ignore_ascii_case(name))
      {
        return Err(plugin_err(
          SQLSTATE_INVALID_PARAMETER_VALUE,
          format!("unsupported cipher-algo: {value}"),
        ));
      }
    }
  }
  Ok(())
}

fn pgp_encrypt(arg_li: &[OwnedDatum]) -> Result<Vec<u8>> {
  let (plain, pass, option_text) = match arg_li {
    [plain, pass] => (plain, pass, None),
    [plain, pass, option_text] => (plain, pass, Some(option_text)),
    _ => return Err(arity_err("pgp_sym_encrypt", arg_li.len())),
  };
  let plain = datum_raw(plain)?;
  let pass = datum_raw(pass)?;
  if let Some(option_text) = option_text {
    validate_pgp_option(datum_str(option_text)?)?;
  }
  let header: [u8; 28] = fill_random()?;
  let salt: [u8; 16] = header[..16]
    .try_into()
    .map_err(|_| plugin_err(SQLSTATE_INVALID_PARAMETER_VALUE, "salt slice failure"))?;
  let nonce: [u8; 12] = header[16..]
    .try_into()
    .map_err(|_| plugin_err(SQLSTATE_INVALID_PARAMETER_VALUE, "nonce slice failure"))?;
  let (enc_key, mac_key) = derive_pgp_key_pair(pass, &salt);

  let mut payload = Vec::with_capacity(PGP_HEAD_LEN + plain.len() + PGP_TAG_LEN);
  payload.extend_from_slice(PGP_MAGIC);
  payload.push(PGP_VERSION);
  payload.extend_from_slice(&salt);
  payload.extend_from_slice(&nonce);
  let cipher_start = payload.len();
  payload.extend_from_slice(plain);
  chacha20_xor_in_place(&enc_key, &nonce, &mut payload[cipher_start..]);

  let mut mac = <Hmac<Sha256> as KeyInit>::new_from_slice(&mac_key)
    .map_err(|_| plugin_err(SQLSTATE_INVALID_PARAMETER_VALUE, "invalid HMAC key"))?;
  mac.update(&payload);
  payload.extend_from_slice(&mac.finalize().into_bytes());
  Ok(payload)
}

fn pgp_decrypt(arg_li: &[OwnedDatum]) -> Result<Vec<u8>> {
  let (blob, pass, option_text) = match arg_li {
    [blob, pass] => (blob, pass, None),
    [blob, pass, option_text] => (blob, pass, Some(option_text)),
    _ => return Err(arity_err("pgp_sym_decrypt", arg_li.len())),
  };
  let blob = datum_raw(blob)?;
  let pass = datum_raw(pass)?;
  if let Some(option_text) = option_text {
    validate_pgp_option(datum_str(option_text)?)?;
  }
  if blob.len() < PGP_HEAD_LEN + PGP_TAG_LEN || &blob[..4] != PGP_MAGIC || blob[4] != PGP_VERSION {
    return Err(plugin_err(
      SQLSTATE_INVALID_PARAMETER_VALUE,
      "Wrong key or corrupt data",
    ));
  }
  let salt: [u8; 16] = blob[5..21]
    .try_into()
    .map_err(|_| plugin_err(SQLSTATE_INVALID_PARAMETER_VALUE, "corrupt pgp header"))?;
  let nonce: [u8; 12] = blob[21..33]
    .try_into()
    .map_err(|_| plugin_err(SQLSTATE_INVALID_PARAMETER_VALUE, "corrupt pgp nonce"))?;
  let mac_off = blob.len() - PGP_TAG_LEN;
  let (enc_key, mac_key) = derive_pgp_key_pair(pass, &salt);

  let mut mac = <Hmac<Sha256> as KeyInit>::new_from_slice(&mac_key)
    .map_err(|_| plugin_err(SQLSTATE_INVALID_PARAMETER_VALUE, "invalid HMAC key"))?;
  mac.update(&blob[..mac_off]);
  mac.verify_slice(&blob[mac_off..]).map_err(|_| {
    plugin_err(
      SQLSTATE_INVALID_PARAMETER_VALUE,
      "Wrong key or corrupt data",
    )
  })?;

  Ok(chacha20_xor(&enc_key, &nonce, &blob[33..mac_off]))
}

fn fn_pgp_sym_encrypt(arg_li: &[OwnedDatum], _host: &mut dyn PluginHost) -> Result<OwnedDatum> {
  Ok(OwnedDatum::Bytea(pgp_encrypt(arg_li)?.into()))
}

fn fn_pgp_sym_decrypt(arg_li: &[OwnedDatum], _host: &mut dyn PluginHost) -> Result<OwnedDatum> {
  let plain = pgp_decrypt(arg_li)?;
  let text = String::from_utf8(plain).map_err(|_| {
    plugin_err(
      SQLSTATE_INVALID_PARAMETER_VALUE,
      "Wrong key or corrupt data",
    )
  })?;
  Ok(OwnedDatum::Text(text.into()))
}

fn fn_pgp_sym_decrypt_bytea(
  arg_li: &[OwnedDatum],
  _host: &mut dyn PluginHost,
) -> Result<OwnedDatum> {
  Ok(OwnedDatum::Bytea(pgp_decrypt(arg_li)?.into()))
}
