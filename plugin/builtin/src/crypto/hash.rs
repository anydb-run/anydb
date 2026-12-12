//! `digest` and `hmac` hash-domain functions.

use anydb_base::{
  OwnedDatum, SQLSTATE_INVALID_PARAMETER_VALUE,
  crypto::{hmac_sha1, sha1},
};
use anydb_plugin_spi::{PluginHost, Result, arity_err, datum_str, plugin_err};
use hmac::{Hmac, KeyInit, Mac};
use md5::{Digest as _, Md5};
use sha2::{Sha224, Sha256, Sha384, Sha512};

use super::datum::datum_raw;

pub(crate) fn fn_digest(arg_li: &[OwnedDatum], _host: &mut dyn PluginHost) -> Result<OwnedDatum> {
  let [data, algo] = arg_li else {
    return Err(arity_err("digest", arg_li.len()));
  };
  let payload = datum_raw(data)?;
  let algo = datum_str(algo)?;
  let digest = if algo.eq_ignore_ascii_case("md5") {
    OwnedDatum::Bytea(Md5::digest(payload).as_slice().into())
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

fn hmac_datum<M: KeyInit + Mac>(key: &[u8], data: &[u8]) -> Result<OwnedDatum> {
  let mut mac = <M as KeyInit>::new_from_slice(key)
    .map_err(|_| plugin_err(SQLSTATE_INVALID_PARAMETER_VALUE, "invalid HMAC key"))?;
  mac.update(data);
  let tag = mac.finalize().into_bytes();
  Ok(OwnedDatum::Bytea(tag.as_slice().into()))
}

pub(crate) fn fn_hmac(arg_li: &[OwnedDatum], _host: &mut dyn PluginHost) -> Result<OwnedDatum> {
  let [data, key, algo] = arg_li else {
    return Err(arity_err("hmac", arg_li.len()));
  };
  let payload = datum_raw(data)?;
  let key = datum_raw(key)?;
  let algo = datum_str(algo)?;
  let out = if algo.eq_ignore_ascii_case("md5") {
    hmac_datum::<Hmac<Md5>>(key, payload)?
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
