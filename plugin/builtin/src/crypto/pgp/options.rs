//! Option grammar of `pgp_sym_encrypt`/`pgp_sym_decrypt`, mirroring
//! `pgp.c` defaults and argument validation.

use super::{
  super::error::CryptoErr,
  packet::{Cipher, Digest},
};

/// Encryption options with the `pgp.c` defaults.
#[derive(Clone, Copy)]
pub(super) struct Options {
  pub(super) cipher: Cipher,
  /// `None` follows `cipher`.
  pub(super) s2k_cipher: Option<Cipher>,
  pub(super) s2k_mode: u8,
  /// `None` lets the iteration count float like gpg.
  pub(super) s2k_count: Option<u32>,
  pub(super) s2k_digest: Digest,
  pub(super) compress_algo: u8,
  pub(super) compress_level: u8,
  pub(super) disable_mdc: bool,
  pub(super) use_sess_key: bool,
  pub(super) convert_crlf: bool,
  pub(super) unicode: bool,
}

impl Default for Options {
  fn default() -> Self {
    Self {
      cipher: Cipher::Aes128,
      s2k_cipher: None,
      s2k_mode: 3,
      s2k_count: None,
      s2k_digest: Digest::Sha1,
      compress_algo: 0,
      compress_level: 6,
      disable_mdc: false,
      use_sess_key: false,
      convert_crlf: false,
      unicode: false,
    }
  }
}

/// Parses an integer option value, rejecting junk and values outside
/// `min..=max` like `parse_int_arg`.
fn parse_int(raw: &str, min: u32, max: u32) -> Result<u32, CryptoErr> {
  let value = raw.parse::<u32>().map_err(|_| CryptoErr::Argument)?;
  (min..=max)
    .contains(&value)
    .then_some(value)
    .ok_or(CryptoErr::Argument)
}

impl Options {
  /// Parses the `key=val,key=val` option string, which pgcrypto lower-cases
  /// as a whole before `getword` tokenizes it.
  pub(super) fn parse(raw: Option<&str>) -> Result<Self, CryptoErr> {
    let mut opt = Self::default();
    let Some(raw) = raw else {
      return Ok(opt);
    };
    if raw.is_empty() {
      return Ok(opt);
    }
    for pair in raw.to_ascii_lowercase().split(',') {
      let (key, value) = pair.split_once('=').ok_or(CryptoErr::Argument)?;
      let (key, value) = (
        key.trim_matches([' ', '\t', '\n']),
        value.trim_matches([' ', '\t', '\n']),
      );
      if key.is_empty() || value.is_empty() {
        return Err(CryptoErr::Argument);
      }
      let int = |min, max| parse_int(value, min, max);
      match key {
        "cipher-algo" => opt.cipher = Cipher::parse(value)?,
        "s2k-cipher-algo" => opt.s2k_cipher = Some(Cipher::parse(value)?),
        "s2k-digest-algo" => opt.s2k_digest = Digest::parse(value)?,
        // Mode 2 is reserved and rejected by `pgp_set_s2k_mode`.
        "s2k-mode" => {
          let mode = int(0, 3)?;
          if mode == 2 {
            return Err(CryptoErr::Argument);
          }
          opt.s2k_mode = mode as u8;
        }
        "s2k-count" => {
          if opt.s2k_mode != 3 {
            return Err(CryptoErr::Argument);
          }
          opt.s2k_count = Some(int(1024, 65_011_712)?);
        }
        "disable-mdc" => opt.disable_mdc = int(0, 1)? == 1,
        "sess-key" => opt.use_sess_key = int(0, 1)? == 1,
        "compress-algo" => opt.compress_algo = int(0, 3)? as u8,
        "compress-level" => opt.compress_level = int(0, 9)? as u8,
        "convert-crlf" => opt.convert_crlf = int(0, 1)? == 1,
        "unicode-mode" => opt.unicode = int(0, 1)? == 1,
        // Every cipher here is pure Rust, so there is no failure to ignore.
        "ignore-cipher-failure" => {
          int(0, 1)?;
        }
        _ => return Err(CryptoErr::Argument),
      }
    }
    Ok(opt)
  }
}
