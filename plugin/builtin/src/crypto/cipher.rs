//! Block ciphers shared by the raw `encrypt`/`decrypt` family and the OpenPGP
//! packet layer: AES, Blowfish and DES/3DES over ECB, CBC and CFB modes.

use core::iter::repeat_n;

use aes::{Aes128, Aes192, Aes256};
use anydb_plugin_core::wipe_bytes;
use blowfish::Blowfish;
use cipher::{Block, BlockDecrypt, BlockEncrypt, BlockSizeUser, KeyInit};
use des::{Des, TdesEde3};

use super::error::CryptoErr;

/// A block cipher with its expanded key.
#[derive(Clone)]
pub(crate) enum BlockCipher {
  Aes128(Aes128),
  Aes192(Aes192),
  Aes256(Aes256),
  Blowfish(Box<Blowfish>),
  Des(Des),
  TripleDes(TdesEde3),
}

/// Views the leading block of `buf` as a cipher block.
fn block_mut<C: BlockSizeUser>(buf: &mut [u8]) -> &mut Block<C> {
  (&mut buf[..C::block_size()]).into()
}

/// `key` zero padded or truncated to `len` bytes on the stack.
fn padded_key(key: &[u8], len: usize) -> [u8; 32] {
  let mut out = [0_u8; 32];
  let take = key.len().min(len).min(out.len());
  out[..take].copy_from_slice(&key[..take]);
  out
}

impl BlockCipher {
  /// AES variant for an exactly sized 16, 24 or 32 byte key.
  pub(crate) fn aes(key: &[u8]) -> Result<Self, CryptoErr> {
    let invalid = |_| CryptoErr::CipherInit;
    Ok(match key.len() {
      16 => Self::Aes128(Aes128::new_from_slice(key).map_err(invalid)?),
      24 => Self::Aes192(Aes192::new_from_slice(key).map_err(invalid)?),
      32 => Self::Aes256(Aes256::new_from_slice(key).map_err(invalid)?),
      _ => return Err(CryptoErr::CipherInit),
    })
  }

  /// Blowfish with a 4..=56 byte key.
  pub(crate) fn blowfish(key: &[u8]) -> Result<Self, CryptoErr> {
    Blowfish::new_from_slice(&key[..key.len().min(56)])
      .map(|cipher| Self::Blowfish(Box::new(cipher)))
      .map_err(|_| CryptoErr::CipherInit)
  }

  /// Single DES with an 8 byte key.
  pub(crate) fn des(key: &[u8]) -> Result<Self, CryptoErr> {
    let mut key = padded_key(key, 8);
    let result = Des::new_from_slice(&key[..8])
      .map(Self::Des)
      .map_err(|_| CryptoErr::CipherInit);
    wipe_bytes(&mut key);
    result
  }

  /// Triple DES (EDE, three keys) with a 24 byte key.
  pub(crate) fn triple_des(key: &[u8]) -> Result<Self, CryptoErr> {
    let mut key = padded_key(key, 24);
    let result = TdesEde3::new_from_slice(&key[..24])
      .map(Self::TripleDes)
      .map_err(|_| CryptoErr::CipherInit);
    wipe_bytes(&mut key);
    result
  }

  pub(crate) const fn block_len(&self) -> usize {
    match self {
      Self::Aes128(_) | Self::Aes192(_) | Self::Aes256(_) => 16,
      Self::Blowfish(_) | Self::Des(_) | Self::TripleDes(_) => 8,
    }
  }

  /// Encrypts the leading block of `buf` in place.
  fn encrypt_block(&self, buf: &mut [u8]) {
    match self {
      Self::Aes128(cipher) => cipher.encrypt_block(block_mut::<Aes128>(buf)),
      Self::Aes192(cipher) => cipher.encrypt_block(block_mut::<Aes192>(buf)),
      Self::Aes256(cipher) => cipher.encrypt_block(block_mut::<Aes256>(buf)),
      Self::Blowfish(cipher) => cipher.encrypt_block(block_mut::<Blowfish>(buf)),
      Self::Des(cipher) => cipher.encrypt_block(block_mut::<Des>(buf)),
      Self::TripleDes(cipher) => cipher.encrypt_block(block_mut::<TdesEde3>(buf)),
    }
  }

  /// Decrypts the leading block of `buf` in place.
  fn decrypt_block(&self, buf: &mut [u8]) {
    match self {
      Self::Aes128(cipher) => cipher.decrypt_block(block_mut::<Aes128>(buf)),
      Self::Aes192(cipher) => cipher.decrypt_block(block_mut::<Aes192>(buf)),
      Self::Aes256(cipher) => cipher.decrypt_block(block_mut::<Aes256>(buf)),
      Self::Blowfish(cipher) => cipher.decrypt_block(block_mut::<Blowfish>(buf)),
      Self::Des(cipher) => cipher.decrypt_block(block_mut::<Des>(buf)),
      Self::TripleDes(cipher) => cipher.decrypt_block(block_mut::<TdesEde3>(buf)),
    }
  }
}

/// Cipher feedback over [`BlockCipher`]. OpenPGP starts from a zero IV, and
/// its legacy encrypted data packet selects the RFC 4880 §5.5 resync after
/// the two bytes that follow the first block; the raw `*-cfb` ciphers feed
/// an IV and never resync.
pub(crate) struct Cfb {
  cipher: BlockCipher,
  /// Cipher feedback register.
  fr: [u8; 16],
  /// Keystream of the current block.
  fre: [u8; 16],
  pos: usize,
  /// Number of completed blocks; 1 marks the short resync block.
  block_no: u32,
  resync: bool,
}

impl Cfb {
  /// Starts CFB under `cipher` with the `block_len` byte `iv`.
  pub(crate) fn new(cipher: BlockCipher, iv: &[u8], resync: bool) -> Self {
    let mut fr = [0_u8; 16];
    fr[..iv.len()].copy_from_slice(iv);
    Self {
      cipher,
      fr,
      fre: [0_u8; 16],
      pos: 0,
      block_no: 0,
      resync,
    }
  }

  /// Encrypts `data` in place.
  pub(crate) fn encrypt(&mut self, data: &mut [u8]) {
    self.process(data, true);
  }

  /// Decrypts `data` in place.
  pub(crate) fn decrypt(&mut self, data: &mut [u8]) {
    self.process(data, false);
  }

  fn process(&mut self, data: &mut [u8], encrypt: bool) {
    let block_len = self.cipher.block_len();
    for byte in data {
      if self.pos == 0 {
        self.fre = self.fr;
        self.cipher.encrypt_block(&mut self.fre);
      }
      let stream = self.fre[self.pos];
      let cipher_byte = if encrypt {
        *byte ^= stream;
        *byte
      } else {
        let cipher_byte = *byte;
        *byte ^= stream;
        cipher_byte
      };
      self.fr[self.pos] = cipher_byte;
      self.pos += 1;
      if self.resync && self.block_no == 1 && self.pos == 2 {
        // The register becomes the last `block_len` ciphertext bytes.
        self.fr[..block_len].rotate_left(2);
        self.pos = 0;
        self.block_no = 2;
      } else if self.pos == block_len {
        self.pos = 0;
        self.block_no += 1;
      }
    }
  }
}

impl Drop for Cfb {
  fn drop(&mut self) {
    wipe_bytes(&mut self.fr);
    wipe_bytes(&mut self.fre);
  }
}

/// Mode of the raw cipher family.
#[derive(Clone, Copy, PartialEq)]
enum Mode {
  Ecb,
  Cbc,
  Cfb,
}

/// Cipher family of the raw `encrypt`/`decrypt` functions.
#[derive(Clone, Copy)]
enum Kind {
  Aes,
  Blowfish,
  Des,
  TripleDes,
}

/// A parsed `cipher[-mode][/pad:…]` argument of the raw cipher family.
#[derive(Clone, Copy)]
pub(crate) struct Combo {
  kind: Kind,
  mode: Mode,
  pad: bool,
}

/// Cipher names of `ossl_cipher_list`.
const CIPHER_LI: [(&str, Kind, Mode); 10] = [
  ("bf-cbc", Kind::Blowfish, Mode::Cbc),
  ("bf-ecb", Kind::Blowfish, Mode::Ecb),
  ("bf-cfb", Kind::Blowfish, Mode::Cfb),
  ("des-cbc", Kind::Des, Mode::Cbc),
  ("des-ecb", Kind::Des, Mode::Ecb),
  ("des3-cbc", Kind::TripleDes, Mode::Cbc),
  ("des3-ecb", Kind::TripleDes, Mode::Ecb),
  ("aes-cbc", Kind::Aes, Mode::Cbc),
  ("aes-ecb", Kind::Aes, Mode::Ecb),
  ("aes-cfb", Kind::Aes, Mode::Cfb),
];

/// Aliases of `ossl_aliases`.
const ALIAS_LI: [(&str, &str); 14] = [
  ("bf", "bf-cbc"),
  ("blowfish", "bf-cbc"),
  ("blowfish-cbc", "bf-cbc"),
  ("blowfish-ecb", "bf-ecb"),
  ("blowfish-cfb", "bf-cfb"),
  ("des", "des-cbc"),
  ("3des", "des3-cbc"),
  ("3des-ecb", "des3-ecb"),
  ("3des-cbc", "des3-cbc"),
  ("aes", "aes-cbc"),
  ("rijndael", "aes-cbc"),
  ("rijndael-cbc", "aes-cbc"),
  ("rijndael-ecb", "aes-ecb"),
  ("rijndael-cfb", "aes-cfb"),
];

impl Combo {
  /// Parses the lower-cased type argument.
  pub(crate) fn parse(raw: &str) -> Result<Self, CryptoErr> {
    let (name, tail) = raw
      .split_once('/')
      .map_or((raw, None), |(name, tail)| (name, Some(tail)));
    let name = ALIAS_LI
      .iter()
      .find(|(alias, _)| *alias == name)
      .map_or(name, |(_, resolved)| *resolved);
    let (_, kind, mode) = *CIPHER_LI
      .iter()
      .find(|(cipher, ..)| *cipher == name)
      .ok_or(CryptoErr::NoCipher)?;
    let mut pad = true;
    if let Some(tail) = tail {
      for segment in tail.split('/') {
        if segment.is_empty() {
          continue;
        }
        let (option, value) = segment.split_once(':').ok_or(CryptoErr::BadFormat)?;
        pad = match (option, value) {
          ("pad", "pkcs") => true,
          ("pad", "none") => false,
          _ => return Err(CryptoErr::UnknownOption),
        };
      }
    }
    Ok(Self { kind, mode, pad })
  }

  fn cipher(&self, key: &[u8]) -> Result<BlockCipher, CryptoErr> {
    // Long keys are cut to the cipher maximum before use, like `combo_init`.
    match self.kind {
      Kind::Aes => {
        let key = &key[..key.len().min(32)];
        // The key length picks the variant, then it is zero padded.
        let key_len = match key.len() {
          0..=16 => 16,
          17..=24 => 24,
          _ => 32,
        };
        let mut padded = padded_key(key, key_len);
        let result = BlockCipher::aes(&padded[..key_len]);
        wipe_bytes(&mut padded);
        result
      }
      Kind::Blowfish => BlockCipher::blowfish(key),
      Kind::Des => BlockCipher::des(key),
      Kind::TripleDes => BlockCipher::triple_des(key),
    }
  }

  /// The `iv` argument zero padded or truncated to the block length.
  fn chain(&self, block_len: usize, iv: &[u8]) -> [u8; 16] {
    let mut chain = [0_u8; 16];
    let take = iv.len().min(block_len);
    chain[..take].copy_from_slice(&iv[..take]);
    chain
  }

  /// Encrypts `data` under `key` and `iv`.
  pub(crate) fn encrypt(&self, key: &[u8], iv: &[u8], data: &[u8]) -> Result<Vec<u8>, CryptoErr> {
    let cipher = self.cipher(key)?;
    let block_len = cipher.block_len();
    if self.mode == Mode::Cfb {
      let mut out = data.to_vec();
      Cfb::new(cipher, &self.chain(block_len, iv)[..block_len], false).encrypt(&mut out);
      return Ok(out);
    }
    let mut out = Vec::with_capacity(data.len() + block_len);
    if self.pad {
      out.extend_from_slice(data);
      let pad = (block_len - data.len() % block_len) as u8;
      out.extend(repeat_n(pad, usize::from(pad)));
    } else {
      if !data.len().is_multiple_of(block_len) {
        return Err(CryptoErr::EncryptFailed);
      }
      out.extend_from_slice(data);
    }
    let mut chain = self.chain(block_len, iv);
    for block in out.chunks_mut(block_len) {
      if self.mode == Mode::Cbc {
        for (byte, prev) in block.iter_mut().zip(&chain) {
          *byte ^= prev;
        }
      }
      cipher.encrypt_block(block);
      chain[..block_len].copy_from_slice(block);
    }
    wipe_bytes(&mut chain);
    Ok(out)
  }

  /// Decrypts `data` under `key` and `iv`.
  pub(crate) fn decrypt(&self, key: &[u8], iv: &[u8], data: &[u8]) -> Result<Vec<u8>, CryptoErr> {
    let cipher = self.cipher(key)?;
    let block_len = cipher.block_len();
    if self.mode == Mode::Cfb {
      let mut out = data.to_vec();
      Cfb::new(cipher, &self.chain(block_len, iv)[..block_len], false).decrypt(&mut out);
      return Ok(out);
    }
    if !data.len().is_multiple_of(block_len) {
      return Err(CryptoErr::DecryptFailed);
    }
    let mut out = data.to_vec();
    let mut chain = self.chain(block_len, iv);
    let mut cipher_block = [0_u8; 16];
    for block in out.chunks_mut(block_len) {
      cipher_block[..block_len].copy_from_slice(&block[..block_len]);
      cipher.decrypt_block(block);
      if self.mode == Mode::Cbc {
        for (byte, prev) in block.iter_mut().zip(&chain) {
          *byte ^= prev;
        }
      }
      chain[..block_len].copy_from_slice(&cipher_block[..block_len]);
    }
    wipe_bytes(&mut chain);
    wipe_bytes(&mut cipher_block);
    if self.pad {
      let Some(&last) = out.last() else {
        wipe_bytes(&mut out);
        return Err(CryptoErr::DecryptFailed);
      };
      let pad = usize::from(last);
      let valid = pad != 0
        && pad <= block_len
        && pad <= out.len()
        && out[out.len() - pad..]
          .iter()
          .all(|&byte| usize::from(byte) == pad);
      if !valid {
        wipe_bytes(&mut out);
        return Err(CryptoErr::DecryptFailed);
      }
      let wipe_start = out.len() - pad;
      wipe_bytes(&mut out[wipe_start..]);
      out.truncate(wipe_start);
    }
    Ok(out)
  }
}
