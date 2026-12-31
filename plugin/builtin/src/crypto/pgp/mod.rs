//! OpenPGP symmetric encryption behind `pgp_sym_encrypt`/`pgp_sym_decrypt`,
//! `armor`, `dearmor`, `pgp_key_id` and `pgp_armor_headers`, following
//! RFC 4880 with the defaults and option grammar of `contrib/pgcrypto`.
//!
//! The wire format is the real OpenPGP one, so output interchanges with gpg:
//! a version-4 symmetric-key session packet (tag 3, S2K iterated and salted,
//! SHA-1 by default) followed by an integrity-protected data packet (tag 18:
//! CFB over a random prefix, a literal or compressed data packet and the
//! SHA-1 modification detection code).

mod armor;
mod codec;
mod options;
mod packet;

use anydb_plugin_core::{
  SQLSTATE_ARRAY_SUBSCRIPT_ERROR, SQLSTATE_CHARACTER_NOT_IN_REPERTOIRE,
  SQLSTATE_INVALID_PARAMETER_VALUE, SQLSTATE_NULL_VALUE_NOT_ALLOWED, SQLSTATE_QUERY_CANCELED,
  SQLSTATE_UNDEFINED_FUNCTION, Sha1, SqlArrayRef, args, bytea, ct_eq, plugin_err, text, text_array,
  wipe_bytes,
};
use anydb_spi_plugin::{PluginHost, PluginResult, PluginSetBuf};
use anydb_spi_type::{Datum, OwnedDatum};
use codec::{compress, decompress, literal_packet, push_un_crlf};
use options::Options;
use packet::{
  Cipher, Digest, PKT_COMPRESSED_DATA, PKT_LITERAL_DATA, PKT_MARKER, PKT_SYMENC_DATA,
  PKT_SYMENC_DATA_MDC, PKT_SYMENC_SESSKEY, PktBody, S2kSpec, read_packet,
};

use super::{
  cipher::{BlockCipher, Cfb},
  error::CryptoErr,
  rng::{random_array, random_vec},
};

/// Header of the modification detection code packet: tag 19 with a one-octet
/// length of 20, hashed and appended verbatim.
const MDC_HEAD: [u8; 2] = [0xd3, 0x14];

/// Cooperative cancellation check shared by S2K and inflation loops.
pub(super) fn check_abort(host: &mut dyn PluginHost) -> PluginResult<()> {
  if host.is_aborted() {
    return Err(plugin_err(
      SQLSTATE_QUERY_CANCELED,
      "canceling statement due to user request",
    ));
  }
  Ok(())
}

/// Splits the optional trailing argument of the two-or-three-argument
/// `pgp_sym_*` overloads.
fn with_opt<'a>(
  arg_li: &'a [Datum<'a>],
) -> PluginResult<(&'a Datum<'a>, &'a Datum<'a>, Option<&'a Datum<'a>>)> {
  match arg_li {
    [data, key] => Ok((data, key, None)),
    [data, key, opt] => Ok((data, key, Some(opt))),
    _ => Err(plugin_err(
      SQLSTATE_UNDEFINED_FUNCTION,
      format!("function expects 2 or 3 arguments, got {}", arg_li.len()),
    )),
  }
}

/// Encrypts `data` for `key` as a binary OpenPGP message.
fn pgp_encrypt(
  opt: &Options,
  text_mode: bool,
  data: &[u8],
  key: &[u8],
  host: &mut dyn PluginHost,
) -> PluginResult<Vec<u8>> {
  let s2k_algo = opt.s2k_cipher.unwrap_or(opt.cipher);
  let mut salt = [0_u8; 8];
  let mut coded = 0_u8;
  if opt.s2k_mode > 0 {
    salt = random_array()?;
    if opt.s2k_mode == 3 {
      coded = packet::decide_s2k_iter(opt.s2k_count, random_array::<1>()?[0]);
    }
  }
  let spec = S2kSpec {
    digest: opt.s2k_digest,
    mode: opt.s2k_mode,
    salt: &salt,
    coded,
  };
  let mut s2k_key = packet::s2k(&spec, key, s2k_algo.key_len(), host)?;

  let mut sesskey_pkt = Vec::with_capacity(46);
  sesskey_pkt.extend_from_slice(&[4, s2k_algo.code(), opt.s2k_mode, opt.s2k_digest.code()]);
  if opt.s2k_mode > 0 {
    sesskey_pkt.extend_from_slice(&salt);
  }
  if opt.s2k_mode == 3 {
    sesskey_pkt.push(coded);
  }
  let mut sess_key = if opt.use_sess_key {
    let s2k_cipher = match s2k_algo.cipher(&s2k_key) {
      Ok(cipher) => cipher,
      Err(err) => {
        wipe_bytes(&mut s2k_key);
        return Err(err.into());
      }
    };
    wipe_bytes(&mut s2k_key);
    let sess_key = random_vec(opt.cipher.key_len())?;
    // The packet carries `cipher-algo || key` under the S2K key.
    let mut sealed = Vec::with_capacity(1 + sess_key.len());
    sealed.push(opt.cipher.code());
    sealed.extend_from_slice(&sess_key);
    Cfb::new(s2k_cipher, &[], false).encrypt(&mut sealed);
    sesskey_pkt.extend_from_slice(&sealed);
    wipe_bytes(&mut sealed);
    sess_key
  } else {
    // Without a separate session key the S2K key is the session key.
    s2k_key
  };

  let mut literal = literal_packet(opt, text_mode, data);
  let mut payload_pkt = if opt.compress_algo > 0 && opt.compress_level > 0 {
    let mut compressed = match compress(opt.compress_algo, opt.compress_level, &literal) {
      Ok(compressed) => compressed,
      Err(err) => {
        wipe_bytes(&mut literal);
        wipe_bytes(&mut sess_key);
        return Err(err.into());
      }
    };
    wipe_bytes(&mut literal);
    let mut body = Vec::with_capacity(1 + compressed.len());
    body.push(opt.compress_algo);
    body.extend_from_slice(&compressed);
    wipe_bytes(&mut compressed);
    let mut payload = Vec::with_capacity(body.len() + 8);
    packet::push_packet(&mut payload, PKT_COMPRESSED_DATA, &body);
    wipe_bytes(&mut body);
    payload
  } else {
    literal
  };

  let block_len = opt.cipher.block_len();
  let mut plain = match random_vec(block_len + 2) {
    Ok(plain) => plain,
    Err(err) => {
      wipe_bytes(&mut sess_key);
      wipe_bytes(&mut payload_pkt);
      return Err(err);
    }
  };
  // The last two prefix bytes repeat the final pair of the first block.
  {
    let (block, quick_check) = plain.split_at_mut(block_len);
    quick_check.copy_from_slice(&block[block_len - 2..]);
  }
  plain.extend_from_slice(&payload_pkt);
  wipe_bytes(&mut payload_pkt);
  if !opt.disable_mdc {
    // The trailer hashes over everything before it, header included.
    let mut hasher = Sha1::new();
    hasher.update(&plain);
    hasher.update(&MDC_HEAD);
    let mut digest = hasher.finalize();
    plain.extend_from_slice(&MDC_HEAD);
    plain.extend_from_slice(&digest);
    wipe_bytes(&mut digest);
  }
  let cipher_res = opt.cipher.cipher(&sess_key);
  wipe_bytes(&mut sess_key);
  let cipher = match cipher_res {
    Ok(cipher) => cipher,
    Err(err) => {
      wipe_bytes(&mut plain);
      return Err(err.into());
    }
  };
  Cfb::new(cipher, &[], opt.disable_mdc).encrypt(&mut plain);

  let mut out = Vec::with_capacity(plain.len() + sesskey_pkt.len() + 8);
  packet::push_packet(&mut out, PKT_SYMENC_SESSKEY, &sesskey_pkt);
  if opt.disable_mdc {
    packet::push_packet(&mut out, PKT_SYMENC_DATA, &plain);
  } else {
    let mut body = Vec::with_capacity(1 + plain.len());
    body.push(1);
    body.extend_from_slice(&plain);
    packet::push_packet(&mut out, PKT_SYMENC_DATA_MDC, &body);
  }
  wipe_bytes(&mut plain);
  Ok(out)
}

/// Session key packet (tag 3): derives the S2K key from `key` and recovers the
/// optional encrypted session key, returning the data cipher.
fn session_key(body: &[u8], key: &[u8], host: &mut dyn PluginHost) -> PluginResult<BlockCipher> {
  let corrupt = CryptoErr::CorruptData;
  let [ver, s2k_code, mode, digest_code, rest @ ..] = body else {
    return Err(corrupt.into());
  };
  if *ver != 4 {
    return Err(corrupt.into());
  }
  let s2k_algo = Cipher::from_code(*s2k_code)?;
  let digest = Digest::from_code(*digest_code)?;
  let mut salt = [0_u8; 8];
  let mut coded = 0_u8;
  let rest = match *mode {
    0 => rest,
    1 => {
      salt.copy_from_slice(rest.get(..8).ok_or(corrupt)?);
      &rest[8..]
    }
    3 => {
      salt.copy_from_slice(rest.get(..8).ok_or(corrupt)?);
      coded = *rest.get(8).ok_or(corrupt)?;
      &rest[9..]
    }
    _ => return Err(CryptoErr::BadS2kMode.into()),
  };
  let spec = S2kSpec {
    digest,
    mode: *mode,
    salt: &salt,
    coded,
  };
  let mut s2k_key = packet::s2k(&spec, key, s2k_algo.key_len(), host)?;
  let s2k_cipher = match s2k_algo.cipher(&s2k_key) {
    Ok(cipher) => cipher,
    Err(err) => {
      wipe_bytes(&mut s2k_key);
      return Err(err.into());
    }
  };
  wipe_bytes(&mut s2k_key);
  if rest.is_empty() {
    return Ok(s2k_cipher);
  }
  // Encrypted session key: `cipher-algo || key` under the S2K key.
  if !(17..=33).contains(&rest.len()) {
    return Err(corrupt.into());
  }
  let mut sealed = rest.to_vec();
  Cfb::new(s2k_cipher, &[], false).decrypt(&mut sealed);
  let result = (|| -> Result<BlockCipher, CryptoErr> {
    let cipher = Cipher::from_code(*sealed.first().ok_or(corrupt)?)?;
    if sealed.len() != 1 + cipher.key_len() {
      return Err(corrupt);
    }
    cipher.cipher(&sealed[1..])
  })();
  wipe_bytes(&mut sealed);
  Ok(result?)
}

/// Decrypts a binary OpenPGP symmetric message produced by [`pgp_encrypt`]
/// or any RFC 4880 implementation.
fn pgp_decrypt(
  opt: &Options,
  text_mode: bool,
  data: &[u8],
  key: &[u8],
  host: &mut dyn PluginHost,
) -> PluginResult<Vec<u8>> {
  let corrupt = CryptoErr::CorruptData;
  let mut pos = 0_usize;
  let mut sesskey_body: Option<PktBody<'_>> = None;
  let mut data_pkt: Option<(u8, PktBody<'_>)> = None;
  while pos < data.len() {
    let (tag, body, len) = read_packet(&data[pos..])?.ok_or(corrupt)?;
    pos = pos.checked_add(len).ok_or(corrupt)?;
    match tag {
      PKT_MARKER => {}
      PKT_SYMENC_SESSKEY => {
        if sesskey_body.is_some() {
          return Err(corrupt.into());
        }
        sesskey_body = Some(body);
      }
      PKT_SYMENC_DATA | PKT_SYMENC_DATA_MDC => {
        if sesskey_body.is_none() || data_pkt.is_some() {
          return Err(corrupt.into());
        }
        data_pkt = Some((tag, body));
      }
      _ => return Err(corrupt.into()),
    }
  }
  let sesskey_body = sesskey_body.ok_or(corrupt)?;
  let (tag, body) = data_pkt.ok_or(corrupt)?;
  let cipher = session_key(&sesskey_body, key, host)?;
  let block_len = cipher.block_len();
  let (mut plain, need_mdc) = match tag {
    PKT_SYMENC_DATA => (body.to_vec(), false),
    PKT_SYMENC_DATA_MDC if body.first() == Some(&1) => (body[1..].to_vec(), true),
    _ => return Err(corrupt.into()),
  };
  Cfb::new(cipher, &[], !need_mdc).decrypt(&mut plain);
  let out = match decrypt_payload(opt, text_mode, &plain, need_mdc, block_len, host) {
    Ok(out) => out,
    Err(err) => {
      wipe_bytes(&mut plain);
      return Err(err);
    }
  };
  wipe_bytes(&mut plain);
  Ok(out)
}

/// Reads the decrypted body of an encrypted data packet: the prefix, then
/// literal or compressed data and, with `need_mdc`, the trailing modification
/// detection code. Verdicts that depend on decrypted bytes are reported after
/// integrity passed, hiding a decryption oracle.
fn decrypt_payload(
  opt: &Options,
  text_mode: bool,
  plain: &[u8],
  need_mdc: bool,
  block_len: usize,
  host: &mut dyn PluginHost,
) -> PluginResult<Vec<u8>> {
  let corrupt = CryptoErr::CorruptData;
  let end = if need_mdc {
    plain.len().checked_sub(22).ok_or(corrupt)?
  } else {
    plain.len()
  };
  if end < block_len + 2 {
    return Err(corrupt.into());
  }
  // The last two prefix bytes repeat the final pair of the first block.
  let corrupt_prefix = !ct_eq(
    &plain[block_len - 2..block_len],
    &plain[block_len..block_len + 2],
  );
  if need_mdc {
    let mdc = &plain[end..];
    if !ct_eq(&mdc[..2], &MDC_HEAD) {
      return Err(corrupt.into());
    }
    let mut hasher = Sha1::new();
    hasher.update(&plain[..end + 2]);
    let mut digest = hasher.finalize();
    let valid = ct_eq(&digest, &mdc[2..]);
    wipe_bytes(&mut digest);
    if !valid {
      return Err(corrupt.into());
    }
  }
  let (mut out, unsupported_compr, unexpected_binary) = read_packets(
    &plain[block_len + 2..end],
    text_mode && opt.convert_crlf,
    true,
    host,
  )?;
  if corrupt_prefix {
    wipe_bytes(&mut out);
    return Err(corrupt.into());
  }
  if unsupported_compr {
    wipe_bytes(&mut out);
    return Err(CryptoErr::UnsupportedCompression.into());
  }
  // `pgp_sym_decrypt` rejects input not self-identifying as text.
  if unexpected_binary && text_mode {
    wipe_bytes(&mut out);
    return Err(CryptoErr::NotText.into());
  }
  Ok(out)
}

/// Walks literal and compressed data packets, returning the payload plus the
/// deferred verdicts for bzip2 compression and for binary data.
fn read_packets(
  stream: &[u8],
  convert_crlf: bool,
  allow_compr: bool,
  host: &mut dyn PluginHost,
) -> PluginResult<(Vec<u8>, bool, bool)> {
  let corrupt = CryptoErr::CorruptData;
  let mut out = Vec::new();
  let outcome = (|| -> PluginResult<(bool, bool)> {
    let mut got_data = false;
    let mut unsupported_compr = false;
    let mut unexpected_binary = false;
    let mut pos = 0_usize;
    while pos < stream.len() {
      let (tag, body, len) = read_packet(&stream[pos..])?.ok_or(corrupt)?;
      pos = pos.checked_add(len).ok_or(corrupt)?;
      match tag {
        PKT_LITERAL_DATA => {
          got_data = true;
          let kind = *body.first().ok_or(corrupt)?;
          // Format byte, file name length, file name and the 4-byte timestamp.
          let name_len = usize::from(*body.get(1).ok_or(corrupt)?);
          let data_at = 6_usize.checked_add(name_len).ok_or(corrupt)?;
          let data = body.get(data_at..).ok_or(corrupt)?;
          if !matches!(kind, b't' | b'u') {
            unexpected_binary = true;
          }
          if convert_crlf {
            push_un_crlf(&mut out, data);
          } else {
            out.extend_from_slice(data);
          }
        }
        PKT_COMPRESSED_DATA => {
          // Compressed data must be alone and at the top level.
          if !allow_compr || got_data {
            return Err(corrupt.into());
          }
          got_data = true;
          let (algo, compressed) = body.split_first().ok_or(corrupt)?;
          match decompress(*algo, compressed, host)? {
            Some(mut nested) => {
              let parsed = read_packets(&nested, convert_crlf, false, host);
              wipe_bytes(&mut nested);
              let (mut data, sub_compr, sub_binary) = parsed?;
              out.extend_from_slice(&data);
              wipe_bytes(&mut data);
              unsupported_compr |= sub_compr;
              unexpected_binary |= sub_binary;
            }
            // bzip2 is not linked in; the rest is discarded like pgcrypto does.
            None => unsupported_compr = true,
          }
        }
        _ => return Err(corrupt.into()),
      }
    }
    if !got_data {
      return Err(corrupt.into());
    }
    Ok((unsupported_compr, unexpected_binary))
  })();
  match outcome {
    Ok((unsupported_compr, unexpected_binary)) => Ok((out, unsupported_compr, unexpected_binary)),
    Err(err) => {
      wipe_bytes(&mut out);
      Err(err)
    }
  }
}

/// The `pgp_sym_*` overloads: `(text|bytea, text[, text])`.
fn sym_encrypt(
  arg_li: &[Datum<'_>],
  text_mode: bool,
  host: &mut dyn PluginHost,
) -> PluginResult<OwnedDatum> {
  let (data, key, opt) = with_opt(arg_li)?;
  let opt = Options::parse(opt.map(text).transpose()?)?;
  let data = match text_mode {
    true => text(data)?.as_bytes(),
    false => bytea(data)?,
  };
  Ok(OwnedDatum::Bytea(
    pgp_encrypt(&opt, text_mode, data, text(key)?.as_bytes(), host)?.into(),
  ))
}

/// The `pgp_sym_decrypt*` overloads: `(bytea, text[, text])`.
fn sym_decrypt(
  arg_li: &[Datum<'_>],
  text_mode: bool,
  host: &mut dyn PluginHost,
) -> PluginResult<OwnedDatum> {
  let (data, key, opt) = with_opt(arg_li)?;
  let opt = Options::parse(opt.map(text).transpose()?)?;
  let out = pgp_decrypt(&opt, text_mode, bytea(data)?, text(key)?.as_bytes(), host)?;
  Ok(match text_mode {
    false => OwnedDatum::Bytea(out.into()),
    // The text overloads verify UTF-8 like `pg_verifymbstr`.
    true => OwnedDatum::Text(
      String::from_utf8(out)
        .map_err(|_| {
          plugin_err(
            SQLSTATE_CHARACTER_NOT_IN_REPERTOIRE,
            "invalid byte sequence for encoding \"UTF8\"",
          )
        })?
        .into(),
    ),
  })
}

/// `armor(bytea)`.
pub(crate) fn fn_armor(arg_li: &[Datum<'_>]) -> PluginResult<OwnedDatum> {
  let [data] = args::<1>(arg_li)?;
  Ok(OwnedDatum::Text(armor::armor(bytea(data)?, &[]).into()))
}

/// One `armor` header array element after the `parse_key_value_arrays`
/// checks; `part` names the array in the messages.
fn header_part<'a>(array: &SqlArrayRef<'a>, idx: usize, part: &str) -> PluginResult<&'a str> {
  if array.is_null(idx) {
    return Err(plugin_err(
      SQLSTATE_NULL_VALUE_NOT_ALLOWED,
      format!("null value not allowed for header {part}"),
    ));
  }
  let Some(value) = array.get_str(idx) else {
    return Err(plugin_err(
      SQLSTATE_CHARACTER_NOT_IN_REPERTOIRE,
      "invalid byte sequence for encoding \"UTF8\"",
    ));
  };
  if !value.is_ascii() {
    return Err(plugin_err(
      SQLSTATE_INVALID_PARAMETER_VALUE,
      format!("header {part} must not contain non-ASCII characters"),
    ));
  }
  if value.contains('\n') {
    return Err(plugin_err(
      SQLSTATE_INVALID_PARAMETER_VALUE,
      format!("header {part} must not contain newlines"),
    ));
  }
  if part == "key" && value.contains(": ") {
    return Err(plugin_err(
      SQLSTATE_INVALID_PARAMETER_VALUE,
      "header key must not contain \": \"",
    ));
  }
  Ok(value)
}

/// `armor(bytea, text[], text[])`.
pub(crate) fn fn_armor_header_li(arg_li: &[Datum<'_>]) -> PluginResult<OwnedDatum> {
  let [data, key_li, val_li] = args::<3>(arg_li)?;
  let (key_array, val_array) = (text_array(key_li)?, text_array(val_li)?);
  if key_array.ndim() > 1 || key_array.ndim() != val_array.ndim() {
    return Err(plugin_err(
      SQLSTATE_ARRAY_SUBSCRIPT_ERROR,
      "wrong number of array subscripts",
    ));
  }
  if key_array.len() != val_array.len() {
    return Err(plugin_err(
      SQLSTATE_ARRAY_SUBSCRIPT_ERROR,
      "mismatched array dimensions",
    ));
  }
  let mut header_li = Vec::with_capacity(key_array.len());
  for idx in 0..key_array.len() {
    let key = header_part(&key_array, idx, "key")?;
    let value = header_part(&val_array, idx, "value")?;
    header_li.push((key, value));
  }
  Ok(OwnedDatum::Text(
    armor::armor(bytea(data)?, &header_li).into(),
  ))
}

/// `dearmor(text)`.
pub(crate) fn fn_dearmor(arg_li: &[Datum<'_>]) -> PluginResult<OwnedDatum> {
  let [data] = args::<1>(arg_li)?;
  Ok(OwnedDatum::Bytea(armor::dearmor(text(data)?)?.into()))
}

/// `pgp_key_id(bytea)`.
pub(crate) fn fn_pgp_key_id(arg_li: &[Datum<'_>]) -> PluginResult<OwnedDatum> {
  let [data] = args::<1>(arg_li)?;
  Ok(OwnedDatum::Text(packet::key_id(bytea(data)?)?.into()))
}

/// `pgp_armor_headers(text)` returning `(key, value)` rows.
pub(crate) fn fn_pgp_armor_headers(
  arg_li: &[Datum<'_>],
  out: &mut PluginSetBuf,
) -> PluginResult<()> {
  let [data] = args::<1>(arg_li)?;
  let header_li = armor::armor_headers(text(data)?)?;
  out.clear();
  out.reserve_rows(header_li.len(), 2);
  for (key, value) in header_li {
    out.push_row_2(OwnedDatum::Text(key.into()), OwnedDatum::Text(value.into()))?;
  }
  Ok(())
}

pub(crate) fn fn_pgp_sym_encrypt(
  arg_li: &[Datum<'_>],
  host: &mut dyn PluginHost,
) -> PluginResult<OwnedDatum> {
  sym_encrypt(arg_li, true, host)
}

pub(crate) fn fn_pgp_sym_encrypt_bytea(
  arg_li: &[Datum<'_>],
  host: &mut dyn PluginHost,
) -> PluginResult<OwnedDatum> {
  sym_encrypt(arg_li, false, host)
}

pub(crate) fn fn_pgp_sym_decrypt(
  arg_li: &[Datum<'_>],
  host: &mut dyn PluginHost,
) -> PluginResult<OwnedDatum> {
  sym_decrypt(arg_li, true, host)
}

pub(crate) fn fn_pgp_sym_decrypt_bytea(
  arg_li: &[Datum<'_>],
  host: &mut dyn PluginHost,
) -> PluginResult<OwnedDatum> {
  sym_decrypt(arg_li, false, host)
}
