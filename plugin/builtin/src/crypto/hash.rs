//! `digest` and `hmac` over the pgcrypto algorithm set.
//!
//! Both ship as `(bytea, …)` and `(text, …)` overloads exactly like
//! `pgcrypto--1.3.sql`, so the binder casts arguments and no handler inspects
//! datum variants beyond its declared signature.

use anydb_plugin_core::{
  SQLSTATE_INVALID_PARAMETER_VALUE, args, bytea, hmac_md5, hmac_sha1, md5, plugin_err, sha1, text,
  wipe_bytes,
};
use anydb_spi_plugin::{PluginHost, PluginResult};
use anydb_spi_type::{Datum, OwnedDatum};
use sha2::{Digest, Sha224, Sha256, Sha384, Sha512};

/// Block length in bytes of SHA-224 and SHA-256.
const SHA2_BLOCK_LEN_64: usize = 64;
/// Block length in bytes of SHA-384 and SHA-512.
const SHA2_BLOCK_LEN_128: usize = 128;

/// Hash algorithms named by `digest()` and `hmac()`.
#[derive(Clone, Copy)]
enum Hash {
  Md5,
  Sha1,
  Sha224,
  Sha256,
  Sha384,
  Sha512,
}

impl Hash {
  /// Resolves an algorithm name case-insensitively, reporting the lower-cased
  /// name on failure like `pg_digest`.
  fn parse(name: &str) -> PluginResult<Self> {
    const NAME_LI: [(&str, Hash); 6] = [
      ("md5", Hash::Md5),
      ("sha1", Hash::Sha1),
      ("sha224", Hash::Sha224),
      ("sha256", Hash::Sha256),
      ("sha384", Hash::Sha384),
      ("sha512", Hash::Sha512),
    ];
    for (candidate, hash) in NAME_LI {
      if name.eq_ignore_ascii_case(candidate) {
        return Ok(hash);
      }
    }
    Err(plugin_err(
      SQLSTATE_INVALID_PARAMETER_VALUE,
      format!(
        "Cannot use \"{}\": No such hash algorithm",
        name.to_ascii_lowercase()
      ),
    ))
  }

  fn digest(self, data: &[u8]) -> Vec<u8> {
    match self {
      Self::Md5 => md5(data).to_vec(),
      Self::Sha1 => sha1(data).to_vec(),
      Self::Sha224 => Sha224::digest(data).to_vec(),
      Self::Sha256 => Sha256::digest(data).to_vec(),
      Self::Sha384 => Sha384::digest(data).to_vec(),
      Self::Sha512 => Sha512::digest(data).to_vec(),
    }
  }

  fn hmac(self, key: &[u8], data: &[u8]) -> Vec<u8> {
    match self {
      Self::Md5 => hmac_md5(key, data).to_vec(),
      Self::Sha1 => hmac_sha1(key, data).to_vec(),
      Self::Sha224 => hmac_block::<Sha224>(key, data, SHA2_BLOCK_LEN_64),
      Self::Sha256 => hmac_block::<Sha256>(key, data, SHA2_BLOCK_LEN_64),
      Self::Sha384 => hmac_block::<Sha384>(key, data, SHA2_BLOCK_LEN_128),
      Self::Sha512 => hmac_block::<Sha512>(key, data, SHA2_BLOCK_LEN_128),
    }
  }
}

/// RFC 2104 HMAC with a compile-time block length and an infallible key pad.
fn hmac_block<D: Digest>(key: &[u8], data: &[u8], block_len: usize) -> Vec<u8> {
  let mut block = [0_u8; SHA2_BLOCK_LEN_128];
  if key.len() > block_len {
    let mut digest = D::digest(key).to_vec();
    block[..digest.len()].copy_from_slice(&digest);
    wipe_bytes(&mut digest);
  } else {
    block[..key.len()].copy_from_slice(key);
  }
  let mut inner_pad = [0x36_u8; SHA2_BLOCK_LEN_128];
  let mut outer_pad = [0x5c_u8; SHA2_BLOCK_LEN_128];
  for ((inner, outer), &key_byte) in inner_pad[..block_len]
    .iter_mut()
    .zip(&mut outer_pad[..block_len])
    .zip(&block[..block_len])
  {
    *inner ^= key_byte;
    *outer ^= key_byte;
  }
  wipe_bytes(&mut block);

  let mut inner = D::new();
  inner.update(&inner_pad[..block_len]);
  inner.update(data);
  let mut inner_digest = inner.finalize().to_vec();
  wipe_bytes(&mut inner_pad);
  let mut outer = D::new();
  outer.update(&outer_pad[..block_len]);
  outer.update(&inner_digest);
  let out = outer.finalize().to_vec();
  wipe_bytes(&mut inner_digest);
  wipe_bytes(&mut outer_pad);
  out
}

pub(crate) fn fn_digest_bytea(arg_li: &[Datum<'_>]) -> PluginResult<OwnedDatum> {
  let [data, algo] = args::<2>(arg_li)?;
  let hash = Hash::parse(text(algo)?)?;
  Ok(OwnedDatum::Bytea(hash.digest(bytea(data)?).into()))
}

pub(crate) fn fn_digest_text(arg_li: &[Datum<'_>]) -> PluginResult<OwnedDatum> {
  let [data, algo] = args::<2>(arg_li)?;
  let hash = Hash::parse(text(algo)?)?;
  Ok(OwnedDatum::Bytea(
    hash.digest(text(data)?.as_bytes()).into(),
  ))
}

pub(crate) fn fn_hmac_bytea(
  arg_li: &[Datum<'_>],
  _host: &mut dyn PluginHost,
) -> PluginResult<OwnedDatum> {
  let [data, key, algo] = args::<3>(arg_li)?;
  let hash = Hash::parse(text(algo)?)?;
  Ok(OwnedDatum::Bytea(
    hash.hmac(bytea(key)?, bytea(data)?).into(),
  ))
}

pub(crate) fn fn_hmac_text(
  arg_li: &[Datum<'_>],
  _host: &mut dyn PluginHost,
) -> PluginResult<OwnedDatum> {
  let [data, key, algo] = args::<3>(arg_li)?;
  let hash = Hash::parse(text(algo)?)?;
  Ok(OwnedDatum::Bytea(
    hash
      .hmac(text(key)?.as_bytes(), text(data)?.as_bytes())
      .into(),
  ))
}
