//! `digest` and `hmac` hash-domain functions.

use anydb_plugin_core::{
  arity_err,
  crypto::{Md5, hmac_sha1, md5, sha1},
  datum_str,
  plugin_err,
  sqlstate::SQLSTATE_INVALID_PARAMETER_VALUE,
};
use anydb_spi_plugin::{PluginHost, PluginResult};
use anydb_spi_type::{Datum, OwnedDatum};
use hmac::{Hmac, KeyInit, Mac};
use sha2::{Digest as _, Sha224, Sha256, Sha384, Sha512};

use super::datum::datum_raw;

/// HMAC block width used by RFC 2104 constructions.
const HMAC_BLOCK_LEN: usize = 64;

pub(crate) fn fn_digest(arg_li: &[Datum<'_>], _host: &mut dyn PluginHost) -> PluginResult<OwnedDatum> {
  let [data, algo] = arg_li else {
    return Err(arity_err("digest", arg_li.len()));
  };
  let payload = datum_raw(data)?;
  let algo = datum_str(algo)?;
  let digest = if algo.eq_ignore_ascii_case("md5") {
    OwnedDatum::Bytea(md5(payload).as_slice().into())
  } else if algo.eq_ignore_ascii_case("sha1") {
    OwnedDatum::Bytea(sha1(payload).as_slice().into())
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

fn hmac_datum<M: KeyInit + Mac>(key: &[u8], data: &[u8]) -> PluginResult<OwnedDatum> {
  let mut mac = <M as KeyInit>::new_from_slice(key)
    .map_err(|_| plugin_err(SQLSTATE_INVALID_PARAMETER_VALUE, "invalid HMAC key"))?;
  mac.update(data);
  let tag = mac.finalize().into_bytes();
  Ok(OwnedDatum::Bytea(tag.as_slice().into()))
}

/// RFC 2104 HMAC over the shared MD5 accumulator.
///
/// The workspace `Hmac` wrappers only cover the RustCrypto digest types, so MD5
/// composes the same inner/outer padding on top of `anydb_plugin_core::crypto::Md5`.
fn hmac_md5(key: &[u8], data: &[u8]) -> [u8; 16] {
  let mut padded_key = [0_u8; HMAC_BLOCK_LEN];
  if key.len() > HMAC_BLOCK_LEN {
    padded_key[..16].copy_from_slice(&md5(key));
  } else {
    padded_key[..key.len()].copy_from_slice(key);
  }
  let mut inner_pad = [0x36_u8; HMAC_BLOCK_LEN];
  let mut outer_pad = [0x5c_u8; HMAC_BLOCK_LEN];
  for idx in 0..HMAC_BLOCK_LEN {
    inner_pad[idx] ^= padded_key[idx];
    outer_pad[idx] ^= padded_key[idx];
  }

  let mut inner = Md5::new();
  inner.update(&inner_pad);
  inner.update(data);
  let inner_digest = inner.finalize();

  let mut outer = Md5::new();
  outer.update(&outer_pad);
  outer.update(&inner_digest);
  outer.finalize()
}

pub(crate) fn fn_hmac(arg_li: &[Datum<'_>], _host: &mut dyn PluginHost) -> PluginResult<OwnedDatum> {
  let [data, key, algo] = arg_li else {
    return Err(arity_err("hmac", arg_li.len()));
  };
  let payload = datum_raw(data)?;
  let key = datum_raw(key)?;
  let algo = datum_str(algo)?;
  let out = if algo.eq_ignore_ascii_case("md5") {
    OwnedDatum::Bytea(hmac_md5(key, payload).as_slice().into())
  } else if algo.eq_ignore_ascii_case("sha1") {
    OwnedDatum::Bytea(hmac_sha1(key, payload).as_slice().into())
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
