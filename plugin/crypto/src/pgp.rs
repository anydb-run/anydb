//! Symmetric `pgp_sym_*` encryption domain.

use anydb_base::{OwnedDatum, SQLSTATE_INVALID_PARAMETER_VALUE};
use anydb_plugin_spi::{PluginHost, Result, arity_err, datum_str, plugin_err};
use hmac::{Hmac, KeyInit, Mac};
use pbkdf2::pbkdf2_hmac;
use sha2::Sha256;

use super::{datum::datum_raw, rng::fill_random};

/// PBKDF2 iteration count for the symmetric PGP key derivation.
const PBKDF2_ITER_CNT: u32 = 10_000;
/// Proprietary container magic. See the crate-level layout note.
const PGP_MAGIC: &[u8; 4] = b"PGTK";
/// Container format version.
const PGP_VERSION: u8 = 2;
/// Fixed header bytes before the ciphertext: magic + version + salt + nonce.
const PGP_HEAD_LEN: usize = 4 + 1 + 16 + 12;
/// HMAC-SHA256 tag length.
const PGP_TAG_LEN: usize = 32;

fn chacha20_xor(key: &[u8; 32], nonce: &[u8; 12], data: &[u8]) -> Vec<u8> {
  let mut out = data.to_vec();
  chacha20_xor_in_place(key, nonce, &mut out);
  out
}

/// RFC 8439 ChaCha20 stream XOR applied in place.
fn chacha20_xor_in_place(key: &[u8; 32], nonce: &[u8; 12], data: &mut [u8]) {
  let mut key_word_li = [0_u32; 8];
  for (dst, chunk) in key_word_li.iter_mut().zip(key.as_chunks::<4>().0) {
    *dst = u32::from_le_bytes(*chunk);
  }
  let mut nonce_word_li = [0_u32; 3];
  for (dst, chunk) in nonce_word_li.iter_mut().zip(nonce.as_chunks::<4>().0) {
    *dst = u32::from_le_bytes(*chunk);
  }

  for (block_idx, chunk) in data.chunks_mut(64).enumerate() {
    let mut state = [0_u32; 16];
    state[..4].copy_from_slice(&[0x6170_7865, 0x3320_646e, 0x7962_2d32, 0x6b20_6574]);
    state[4..12].copy_from_slice(&key_word_li);
    state[12] = block_idx as u32;
    state[13..16].copy_from_slice(&nonce_word_li);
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

pub(crate) fn fn_pgp_sym_encrypt(
  arg_li: &[OwnedDatum],
  _host: &mut dyn PluginHost,
) -> Result<OwnedDatum> {
  Ok(OwnedDatum::Bytea(pgp_encrypt(arg_li)?.into()))
}

pub(crate) fn fn_pgp_sym_decrypt(
  arg_li: &[OwnedDatum],
  _host: &mut dyn PluginHost,
) -> Result<OwnedDatum> {
  let plain = pgp_decrypt(arg_li)?;
  let text = String::from_utf8(plain).map_err(|_| {
    plugin_err(
      SQLSTATE_INVALID_PARAMETER_VALUE,
      "Wrong key or corrupt data",
    )
  })?;
  Ok(OwnedDatum::Text(text.into()))
}

pub(crate) fn fn_pgp_sym_decrypt_bytea(
  arg_li: &[OwnedDatum],
  _host: &mut dyn PluginHost,
) -> Result<OwnedDatum> {
  Ok(OwnedDatum::Bytea(pgp_decrypt(arg_li)?.into()))
}
