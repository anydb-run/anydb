//! OpenPGP (RFC 4880) primitives behind `pgp_sym_*` and `pgp_key_id`: S2K key
//! derivation, packet framing and key id extraction.
//!
//! Only the ciphers and digests already linked into the engine are wired in;
//! other OpenPGP algorithms fail the way pgcrypto does when its crypto
//! provider lacks them.

use std::borrow::Cow;

use anydb_plugin_core::{Md5, Sha1, wipe_bytes};
use anydb_spi_plugin::{PluginHost, PluginResult};
use sha2::{Digest as _, Sha256, Sha384, Sha512};

use super::super::{
  budget::{self, Budget},
  cipher::BlockCipher,
  error::CryptoErr,
};

/// Packet tag: public-key encrypted session key.
pub(super) const PKT_PUBENC_SESSKEY: u8 = 1;
/// Packet tag: signature.
pub(super) const PKT_SIGNATURE: u8 = 2;
/// Packet tag: symmetric-key encrypted session key.
pub(super) const PKT_SYMENC_SESSKEY: u8 = 3;
/// Packet tag: secret key.
pub(super) const PKT_SECRET_KEY: u8 = 5;
/// Packet tag: public key.
pub(super) const PKT_PUBLIC_KEY: u8 = 6;
/// Packet tag: secret subkey.
pub(super) const PKT_SECRET_SUBKEY: u8 = 7;
/// Packet tag: compressed data.
pub(super) const PKT_COMPRESSED_DATA: u8 = 8;
/// Packet tag: symmetrically encrypted data (legacy).
pub(super) const PKT_SYMENC_DATA: u8 = 9;
/// Packet tag: marker.
pub(super) const PKT_MARKER: u8 = 10;
/// Packet tag: literal data.
pub(super) const PKT_LITERAL_DATA: u8 = 11;
/// Packet tag: public subkey.
pub(super) const PKT_PUBLIC_SUBKEY: u8 = 14;
/// Packet tag: symmetrically encrypted data (integrity protected).
pub(super) const PKT_SYMENC_DATA_MDC: u8 = 18;

/// Largest packet body or partial chunk accepted from untrusted input.
pub(super) const MAX_CHUNK: usize = 16 * 1024 * 1024;

/// Symmetric cipher algorithm codes (RFC 9580 §9.6).
#[derive(Clone, Copy)]
pub(super) enum Cipher {
  TripleDes,
  Blowfish,
  Aes128,
  Aes192,
  Aes256,
}

impl Cipher {
  /// Resolves a `cipher-algo` name; unknown and unlinked ciphers are both unsupported.
  pub(super) fn parse(name: &str) -> Result<Self, CryptoErr> {
    match name {
      "3des" => Ok(Self::TripleDes),
      "bf" | "blowfish" => Ok(Self::Blowfish),
      "aes" | "aes128" => Ok(Self::Aes128),
      "aes192" => Ok(Self::Aes192),
      "aes256" => Ok(Self::Aes256),
      _ => Err(CryptoErr::UnsupportedCipher),
    }
  }

  /// Resolves a wire algorithm code.
  pub(super) fn from_code(code: u8) -> Result<Self, CryptoErr> {
    match code {
      2 => Ok(Self::TripleDes),
      4 => Ok(Self::Blowfish),
      7 => Ok(Self::Aes128),
      8 => Ok(Self::Aes192),
      9 => Ok(Self::Aes256),
      _ => Err(CryptoErr::UnsupportedCipher),
    }
  }

  pub(super) const fn code(self) -> u8 {
    match self {
      Self::TripleDes => 2,
      Self::Blowfish => 4,
      Self::Aes128 => 7,
      Self::Aes192 => 8,
      Self::Aes256 => 9,
    }
  }

  pub(super) const fn key_len(self) -> usize {
    match self {
      Self::TripleDes => 24,
      Self::Blowfish => 16,
      Self::Aes128 => 16,
      Self::Aes192 => 24,
      Self::Aes256 => 32,
    }
  }

  pub(super) const fn block_len(self) -> usize {
    match self {
      Self::TripleDes | Self::Blowfish => 8,
      Self::Aes128 | Self::Aes192 | Self::Aes256 => 16,
    }
  }

  /// Key schedule for a session key of exactly [`Self::key_len`] bytes.
  pub(super) fn cipher(self, key: &[u8]) -> Result<BlockCipher, CryptoErr> {
    match self {
      Self::TripleDes => BlockCipher::triple_des(key),
      Self::Blowfish => BlockCipher::blowfish(key),
      Self::Aes128 | Self::Aes192 | Self::Aes256 => BlockCipher::aes(key),
    }
  }
}

/// Digest algorithm codes (RFC 9580 §9.5).
#[derive(Clone, Copy)]
pub(super) enum Digest {
  Md5,
  Sha1,
  Sha256,
  Sha384,
  Sha512,
}

impl Digest {
  /// Resolves a `s2k-digest-algo` name.
  pub(super) fn parse(name: &str) -> Result<Self, CryptoErr> {
    match name {
      "md5" => Ok(Self::Md5),
      "sha1" | "sha-1" => Ok(Self::Sha1),
      "sha256" => Ok(Self::Sha256),
      "sha384" => Ok(Self::Sha384),
      "sha512" => Ok(Self::Sha512),
      _ => Err(CryptoErr::UnsupportedDigest),
    }
  }

  /// Resolves a wire algorithm code.
  pub(super) fn from_code(code: u8) -> Result<Self, CryptoErr> {
    match code {
      1 => Ok(Self::Md5),
      2 => Ok(Self::Sha1),
      8 => Ok(Self::Sha256),
      9 => Ok(Self::Sha384),
      10 => Ok(Self::Sha512),
      _ => Err(CryptoErr::UnsupportedDigest),
    }
  }

  pub(super) const fn code(self) -> u8 {
    match self {
      Self::Md5 => 1,
      Self::Sha1 => 2,
      Self::Sha256 => 8,
      Self::Sha384 => 9,
      Self::Sha512 => 10,
    }
  }

  pub(super) fn hasher(self) -> Hasher {
    match self {
      Self::Md5 => Hasher::Md5(Md5::new()),
      Self::Sha1 => Hasher::Sha1(Sha1::new()),
      Self::Sha256 => Hasher::Sha256(Sha256::new()),
      Self::Sha384 => Hasher::Sha384(Sha384::new()),
      Self::Sha512 => Hasher::Sha512(Sha512::new()),
    }
  }
}

/// Streaming digest over the supported digests.
pub(super) enum Hasher {
  Md5(Md5),
  Sha1(Sha1),
  Sha256(Sha256),
  Sha384(Sha384),
  Sha512(Sha512),
}

impl Hasher {
  pub(super) fn update(&mut self, data: &[u8]) {
    match self {
      Self::Md5(hasher) => hasher.update(data),
      Self::Sha1(hasher) => hasher.update(data),
      Self::Sha256(hasher) => hasher.update(data),
      Self::Sha384(hasher) => hasher.update(data),
      Self::Sha512(hasher) => hasher.update(data),
    }
  }

  pub(super) fn finalize(self) -> Vec<u8> {
    match self {
      Self::Md5(hasher) => hasher.finalize().to_vec(),
      Self::Sha1(hasher) => hasher.finalize().to_vec(),
      Self::Sha256(hasher) => hasher.finalize().to_vec(),
      Self::Sha384(hasher) => hasher.finalize().to_vec(),
      Self::Sha512(hasher) => hasher.finalize().to_vec(),
    }
  }
}

/// Decodes the one-octet iterated-and-salted S2K byte count.
const fn s2k_count(coded: u8) -> usize {
  (16 + ((coded & 15) as usize)) << (((coded >> 4) as usize) + 6)
}

/// Smallest coded count reaching at least `count` bytes; the gpg default of
/// 96 (65536 bytes) is jittered into `96..=127` like pgcrypto.
pub(super) fn decide_s2k_iter(count: Option<u32>, jitter: u8) -> u8 {
  let Some(count) = count else {
    return 96 + (jitter & 0x1f);
  };
  (0..=255)
    .find(|&coded| s2k_count(coded) >= count as usize)
    .unwrap_or(255)
}

/// Bytes hashed between cooperative cancellation checks during S2K.
const S2K_ABORT_STRIDE: usize = 64 * 1024;

/// Parameters describing one RFC 4880 S2K derivation request.
pub(super) struct S2kSpec<'a> {
  pub(super) digest: Digest,
  pub(super) mode: u8,
  pub(super) salt: &'a [u8; 8],
  pub(super) coded: u8,
}

/// RFC 4880 §3.7 string-to-key derivation of `out_len` bytes.
pub(super) fn s2k(
  spec: &S2kSpec<'_>,
  key: &[u8],
  out_len: usize,
  host: &mut dyn PluginHost,
) -> PluginResult<Vec<u8>> {
  // The iteration count arrives inside the message, so it is checked against
  // the per-core compute budget before any digest work starts.
  if spec.mode == 3 {
    let count = s2k_count(spec.coded);
    let max = Budget::from_host(host).max_s2k_iter;
    if count > max as usize {
      return Err(budget::over_budget("PGP S2K iteration", count as u32, max));
    }
  }
  let mut out = Vec::with_capacity(out_len);
  budget::record_s2k_derivation();
  if let Err(err) = s2k_fill(spec, key, out_len, host, &mut out) {
    wipe_bytes(&mut out);
    return Err(err);
  }
  if out.len() > out_len {
    wipe_bytes(&mut out[out_len..]);
  }
  out.truncate(out_len);
  Ok(out)
}

/// Fills `out` with successive RFC 4880 S2K digests until `out_len` bytes exist.
fn s2k_fill(
  spec: &S2kSpec<'_>,
  key: &[u8],
  out_len: usize,
  host: &mut dyn PluginHost,
  out: &mut Vec<u8>,
) -> PluginResult<()> {
  let mut preload = 0_usize;
  while out.len() < out_len {
    super::check_abort(host)?;
    let mut hasher = spec.digest.hasher();
    if preload > 0 {
      hasher.update(&ZEROES[..preload]);
    }
    match spec.mode {
      0 => hasher.update(key),
      1 => {
        hasher.update(spec.salt);
        hasher.update(key);
      }
      3 => {
        hasher.update(spec.salt);
        hasher.update(key);
        let count = s2k_count(spec.coded).max(spec.salt.len() + key.len());
        let mut consumed = spec.salt.len() + key.len();
        let mut next_check = consumed.saturating_add(S2K_ABORT_STRIDE);
        while consumed < count {
          if consumed >= next_check {
            super::check_abort(host)?;
            next_check = consumed.saturating_add(S2K_ABORT_STRIDE);
          }
          let take = spec.salt.len().min(count - consumed);
          hasher.update(&spec.salt[..take]);
          consumed += take;
          if consumed == count {
            break;
          }
          let take = key.len().min(count - consumed);
          hasher.update(&key[..take]);
          consumed += take;
        }
      }
      _ => return Err(CryptoErr::BadS2kMode.into()),
    }
    let mut digest = hasher.finalize();
    out.extend_from_slice(&digest);
    wipe_bytes(&mut digest);
    preload += 1;
  }
  Ok(())
}

const ZEROES: [u8; 64] = [0; 64];

/// Appends a new-format packet header for `body` (RFC 4880 §4.2.2).
pub(super) fn push_packet(out: &mut Vec<u8>, tag: u8, body: &[u8]) {
  out.push(0xc0 | tag);
  let len = body.len();
  if len < 192 {
    out.push(len as u8);
  } else if len <= 8383 {
    let rest = len - 192;
    out.push((rest >> 8) as u8 + 192);
    out.push(rest as u8);
  } else {
    out.push(255);
    out.extend_from_slice(&(len as u32).to_be_bytes());
  }
  out.extend_from_slice(body);
}

/// One parsed packet body: borrowed for single-segment bodies, owned when
/// partial lengths spliced several segments together.
pub(super) type PktBody<'a> = Cow<'a, [u8]>;

fn byte_at(data: &[u8], pos: usize) -> Result<u8, CryptoErr> {
  data.get(pos).copied().ok_or(CryptoErr::CorruptData)
}

fn slice_at(data: &[u8], pos: usize, len: usize) -> Result<&[u8], CryptoErr> {
  let end = pos.checked_add(len).ok_or(CryptoErr::CorruptData)?;
  data.get(pos..end).ok_or(CryptoErr::CorruptData)
}

/// Parses the next packet at the start of `data`, returning its tag, body and
/// total length. `Ok(None)` is returned only for an empty input; malformed
/// headers and lengths are reported as [`CryptoErr::CorruptData`].
pub(super) fn read_packet(data: &[u8]) -> Result<Option<(u8, PktBody<'_>, usize)>, CryptoErr> {
  let Some(&head) = data.first() else {
    return Ok(None);
  };
  if head & 0x80 == 0 {
    return Err(CryptoErr::CorruptData);
  }
  // New-format headers carry the tag in six bits, old-format ones in four.
  let tag = match head & 0x40 {
    0 => (head >> 2) & 0x0f,
    _ => head & 0x3f,
  };
  let mut pos = 1_usize;
  if head & 0x40 == 0 {
    // Old format: the low two bits carry the length type; an indeterminate
    // body runs to the end of the input.
    let len_type = head & 3;
    if len_type == 3 {
      let body = data.get(pos..).ok_or(CryptoErr::CorruptData)?;
      if body.len() > MAX_CHUNK {
        return Err(CryptoErr::CorruptData);
      }
      return Ok(Some((tag, Cow::Borrowed(body), data.len())));
    }
    let (len, hdr_len) = match len_type {
      0 => (usize::from(byte_at(data, pos)?), 1_usize),
      1 => {
        let raw = slice_at(data, pos, 2)?;
        (usize::from(u16::from_be_bytes([raw[0], raw[1]])), 2_usize)
      }
      2 => {
        let raw = slice_at(data, pos, 4)?;
        let len = u32::from_be_bytes([raw[0], raw[1], raw[2], raw[3]]);
        (
          usize::try_from(len).map_err(|_| CryptoErr::CorruptData)?,
          4_usize,
        )
      }
      _ => return Err(CryptoErr::CorruptData),
    };
    if len > MAX_CHUNK {
      return Err(CryptoErr::CorruptData);
    }
    pos = pos.checked_add(hdr_len).ok_or(CryptoErr::CorruptData)?;
    let body = slice_at(data, pos, len)?;
    let total = pos.checked_add(len).ok_or(CryptoErr::CorruptData)?;
    return Ok(Some((tag, Cow::Borrowed(body), total)));
  }
  let mut segments: Option<Vec<u8>> = None;
  let mut body_len = 0_usize;
  loop {
    let octet = byte_at(data, pos)?;
    pos = pos.checked_add(1).ok_or(CryptoErr::CorruptData)?;
    let len = if octet < 192 {
      usize::from(octet)
    } else if octet <= 223 {
      let low = byte_at(data, pos)?;
      pos = pos.checked_add(1).ok_or(CryptoErr::CorruptData)?;
      (usize::from(octet) - 192) * 256 + usize::from(low) + 192
    } else if octet == 255 {
      let raw = slice_at(data, pos, 4)?;
      pos = pos.checked_add(4).ok_or(CryptoErr::CorruptData)?;
      let len = u32::from_be_bytes([raw[0], raw[1], raw[2], raw[3]]);
      usize::try_from(len).map_err(|_| CryptoErr::CorruptData)?
    } else {
      // Partial length: the body continues after `1 << (octet & 0x1f)` bytes.
      let len = 1_usize << (octet & 0x1f);
      if len > MAX_CHUNK {
        return Err(CryptoErr::CorruptData);
      }
      let next = body_len.checked_add(len).ok_or(CryptoErr::CorruptData)?;
      if next > MAX_CHUNK {
        return Err(CryptoErr::CorruptData);
      }
      let part = slice_at(data, pos, len)?;
      pos = pos.checked_add(len).ok_or(CryptoErr::CorruptData)?;
      body_len = next;
      segments.get_or_insert_default().extend_from_slice(part);
      continue;
    };
    if len > MAX_CHUNK {
      return Err(CryptoErr::CorruptData);
    }
    let next = body_len.checked_add(len).ok_or(CryptoErr::CorruptData)?;
    if next > MAX_CHUNK {
      return Err(CryptoErr::CorruptData);
    }
    let tail = slice_at(data, pos, len)?;
    let end = pos.checked_add(len).ok_or(CryptoErr::CorruptData)?;
    return match segments {
      Some(mut body) => {
        body.extend_from_slice(tail);
        Ok(Some((tag, Cow::Owned(body), end)))
      }
      None => Ok(Some((tag, Cow::Borrowed(tail), end))),
    };
  }
}

/// Key id of a v4 public key material `body` (the packet up to the end of
/// its MPIs): the last 8 bytes of its SHA-1 fingerprint.
fn v4_key_id(body: &[u8]) -> Result<[u8; 8], CryptoErr> {
  if body.first() != Some(&4) {
    return Err(CryptoErr::NotV4KeyPkt);
  }
  let len = u16::try_from(body.len()).map_err(|_| CryptoErr::CorruptData)?;
  let mut hasher = Sha1::new();
  hasher.update(&[0x99]);
  hasher.update(&len.to_be_bytes());
  hasher.update(body);
  let digest = hasher.finalize();
  let mut key = [0_u8; 8];
  key.copy_from_slice(&digest[12..20]);
  Ok(key)
}

/// Length of the public key material in a v4 key packet: version, creation
/// time, algorithm and its MPIs.
fn public_key_len(body: &[u8]) -> Option<usize> {
  let algo = *body.get(5)?;
  let mpi_cnt = match algo {
    // RSA sign, RSA encrypt, RSA sign+encrypt.
    1..=3 => 2,
    // ElGamal encrypt.
    16 => 3,
    // DSA sign (skipped by key id extraction).
    17 => 4,
    _ => return None,
  };
  let mut pos = 6_usize;
  for _ in 0..mpi_cnt {
    let high = *body.get(pos)?;
    let low = *body.get(pos.checked_add(1)?)?;
    let bits = u16::from_be_bytes([high, low]);
    let bytes = usize::from(bits).div_ceil(8);
    pos = pos.checked_add(2)?.checked_add(bytes)?;
    if pos > body.len() {
      return None;
    }
  }
  Some(pos)
}

/// Walks the packets of a binary PGP object and reports its key id like
/// `pgp_get_keyid`: an encryption subkey or a public-key encrypted session
/// key wins over a symmetric one, which reports `SYMKEY`.
pub(super) fn key_id(data: &[u8]) -> Result<String, CryptoErr> {
  let mut key = [0_u8; 8];
  let (mut subkey_cnt, mut sym, mut pubenc_cnt) = (0_u32, false, 0_u32);
  let mut main = false;
  let mut pos = 0_usize;
  while pos < data.len() {
    let (tag, body, len) = read_packet(&data[pos..])?.ok_or(CryptoErr::CorruptData)?;
    pos = pos.checked_add(len).ok_or(CryptoErr::CorruptData)?;
    match tag {
      PKT_SECRET_KEY | PKT_PUBLIC_KEY => {
        // The main key is for signing, so it is ignored.
        if main {
          return Err(CryptoErr::MultipleKeys);
        }
        main = true;
      }
      PKT_SECRET_SUBKEY | PKT_PUBLIC_SUBKEY => {
        let public_len = public_key_len(&body).ok_or(CryptoErr::CorruptData)?;
        let public = body.get(..public_len).ok_or(CryptoErr::CorruptData)?;
        let algo = *public.get(5).ok_or(CryptoErr::CorruptData)?;
        // Only RSA encrypt, RSA sign+encrypt and ElGamal encrypt carry data keys.
        if matches!(algo, 1 | 2 | 16) {
          key = v4_key_id(public)?;
          subkey_cnt += 1;
        }
      }
      PKT_PUBENC_SESSKEY => {
        if body.first() != Some(&3) {
          return Err(CryptoErr::CorruptData);
        }
        let id = body.get(1..9).ok_or(CryptoErr::CorruptData)?;
        key.copy_from_slice(id);
        pubenc_cnt += 1;
      }
      PKT_SYMENC_SESSKEY => sym = true,
      PKT_SYMENC_DATA | PKT_SYMENC_DATA_MDC => {}
      // Signature, marker, trust, user id, user attribute and private 61.
      PKT_SIGNATURE | PKT_MARKER | 12 | 13 | 17 | 61 => {}
      _ => return Err(CryptoErr::CorruptData),
    }
  }
  if subkey_cnt > 0 && pubenc_cnt > 0 {
    return Err(CryptoErr::CorruptData);
  }
  if subkey_cnt > 1 || pubenc_cnt > 1 {
    return Err(CryptoErr::MultipleKeys);
  }
  if subkey_cnt + pubenc_cnt > 0 {
    return Ok(match key == [0_u8; 8] {
      true => "ANYKEY".to_owned(),
      false => {
        let mut text = byte_hex::encode_hex(&key);
        text.make_ascii_uppercase();
        text
      }
    });
  }
  match sym {
    true => Ok("SYMKEY".to_owned()),
    false => Err(CryptoErr::NoUsableKey),
  }
}
