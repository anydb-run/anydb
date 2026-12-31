#![cfg_attr(docsrs, feature(doc_cfg))]

mod compress;
mod error;
mod graph;
mod param;

use blake2::{Blake2b512, Digest};
use crypto_base::ct_eq;
pub use error::{Error, Result};
use param::{BLOCK_BYTE, BLOCK_WORD, Block, Param};
pub use param::{HASH_LEN, PwHash, SALT_LEN, Scratch, TAG_LEN, VER_V1, VER_V1_IMHF, VER_V2};

const DOMAIN_TAG: &[u8] = b"drs_kdf/v1/hybrid-drs-brg";
const DIGEST_LEN: usize = 64;
const HALF_DIGEST_LEN: usize = 32;

/// Argon2-style variable-length hash `H'` built on `Blake2b512`.
fn h_prime(seed: &[u8], out: &mut [u8]) {
  let out_len_le = (out.len() as u32).to_le_bytes();
  let mut hasher = Blake2b512::new();
  hasher.update(out_len_le);
  hasher.update(seed);
  let mut v = hasher.finalize();

  if out.len() <= DIGEST_LEN {
    out.copy_from_slice(&v[..out.len()]);
    return;
  }

  let mut offset = 0usize;
  out[offset..offset + HALF_DIGEST_LEN].copy_from_slice(&v[..HALF_DIGEST_LEN]);
  offset += HALF_DIGEST_LEN;

  while out.len() - offset > DIGEST_LEN {
    let mut step = Blake2b512::new();
    step.update(v);
    v = step.finalize();
    out[offset..offset + HALF_DIGEST_LEN].copy_from_slice(&v[..HALF_DIGEST_LEN]);
    offset += HALF_DIGEST_LEN;
  }

  let mut last = Blake2b512::new();
  last.update(v);
  v = last.finalize();
  let rem = out.len() - offset;
  out[offset..].copy_from_slice(&v[..rem]);
}

/// Computes domain-separated initial digest `H_0`.
fn initial_hash(param: Param, salt: &[u8; SALT_LEN], password: &[u8]) -> [u8; DIGEST_LEN] {
  let mode: u8 = if param.data_dependent { 1 } else { 0 };
  let mut hasher = Blake2b512::new();
  hasher.update((DOMAIN_TAG.len() as u32).to_le_bytes());
  hasher.update(DOMAIN_TAG);
  hasher.update([param.ver]);
  hasher.update((param.n_block as u32).to_le_bytes());
  hasher.update(param.pass_n.to_le_bytes());
  hasher.update([mode]);
  hasher.update((salt.len() as u32).to_le_bytes());
  hasher.update(salt);
  hasher.update((password.len() as u32).to_le_bytes());
  hasher.update(password);
  let digest = hasher.finalize();
  let mut out = [0u8; DIGEST_LEN];
  out.copy_from_slice(&digest);
  out
}

/// Expands `H_0` and a block index into one 1024-byte block.
fn init_block(h0: &[u8; DIGEST_LEN], idx: u32, dst: &mut Block) {
  let mut seed = [0u8; DIGEST_LEN + 4];
  seed[..DIGEST_LEN].copy_from_slice(h0);
  seed[DIGEST_LEN..].copy_from_slice(&idx.to_le_bytes());
  let mut raw = [0u8; BLOCK_BYTE];
  h_prime(&seed, &mut raw);
  let (chunk_li, _) = raw.as_chunks::<8>();
  for (word, chunk) in dst.iter_mut().zip(chunk_li.iter()) {
    *word = u64::from_le_bytes(*chunk);
  }
}

/// Extracts the 32-byte tag from the final memory block.
fn finalize_tag(last_block: &Block) -> [u8; TAG_LEN] {
  let mut raw = [0u8; BLOCK_BYTE];
  let (chunk_li, _) = raw.as_chunks_mut::<8>();
  for (chunk, &word) in chunk_li.iter_mut().zip(last_block.iter()) {
    *chunk = word.to_le_bytes();
  }
  let mut tag = [0u8; TAG_LEN];
  h_prime(&raw, &mut tag);
  tag
}

/// Encodes version, salt, and tag into the fixed 49-byte format.
#[inline]
fn encode(ver: u8, salt: &[u8; SALT_LEN], tag: &[u8; TAG_LEN]) -> PwHash {
  let mut out = [0u8; HASH_LEN];
  out[0] = ver;
  out[1..1 + SALT_LEN].copy_from_slice(salt);
  out[1 + SALT_LEN..HASH_LEN].copy_from_slice(tag);
  out
}

/// Runs the memory-hard loop over `buf` using `fearless_simd` compression.
fn compute_with_buf(
  password: &[u8],
  param: Param,
  salt: [u8; SALT_LEN],
  buf: &mut [Block],
) -> PwHash {
  let n_block = param.n_block;
  let h0 = initial_hash(param, &salt, password);
  init_block(&h0, 0, &mut buf[0]);
  init_block(&h0, 1, &mut buf[1]);

  compress::run_passes_simd(buf, n_block, param.pass_n, param.data_dependent);

  let tag = finalize_tag(&buf[n_block - 1]);
  encode(param.ver, &salt, &tag)
}

fn verify_with_buf(password: &[u8], encoded: &PwHash, param: Param, buf: &mut [Block]) -> bool {
  let mut salt = [0u8; SALT_LEN];
  salt.copy_from_slice(&encoded[1..1 + SALT_LEN]);
  let mut expected = [0u8; TAG_LEN];
  expected.copy_from_slice(&encoded[1 + SALT_LEN..HASH_LEN]);

  let computed = compute_with_buf(password, param, salt, buf);
  let mut actual = [0u8; TAG_LEN];
  actual.copy_from_slice(&computed[1 + SALT_LEN..HASH_LEN]);
  ct_eq(&expected, &actual)
}

fn alloc_and_hash(password: &[u8], param: Param, salt: [u8; SALT_LEN]) -> PwHash {
  let mut scratch = Scratch::<0>::new();
  scratch.buf.resize(param.n_block, [0u64; BLOCK_WORD]);
  compute_with_buf(password, param, salt, &mut scratch.buf)
}

/// Hashes a password with the default `VER_V1` tier and a fresh OS random salt.
pub fn hash(password: &[u8]) -> Result<PwHash> {
  hash_with_ver(password, VER_V1)
}

/// Hashes a password with the specified version tier and a fresh OS random salt.
pub fn hash_with_ver(password: &[u8], ver: u8) -> Result<PwHash> {
  if param::resolve(ver).is_none() {
    return Err(Error::UnknownVer(ver));
  }
  let mut salt = [0u8; SALT_LEN];
  getrandom::fill(&mut salt)?;
  hash_with_ver_salt(password, ver, salt)
}

/// Hashes a password with an explicit version tier and 16-byte salt.
pub fn hash_with_ver_salt(password: &[u8], ver: u8, salt: [u8; SALT_LEN]) -> Result<PwHash> {
  let param = param::resolve(ver).ok_or(Error::UnknownVer(ver))?;
  Ok(alloc_and_hash(password, param, salt))
}

/// Hashes a password reusing a caller-owned `Scratch<N>` buffer.
pub fn hash_with_scratch<const N: usize>(
  password: &[u8],
  ver: u8,
  salt: [u8; SALT_LEN],
  scratch: &mut Scratch<N>,
) -> Result<PwHash> {
  let param = param::resolve(ver).ok_or(Error::UnknownVer(ver))?;
  if N != param.n_block || scratch.buf.len() != param.n_block {
    return Err(Error::ScratchMismatch {
      expected: param.n_block,
      actual: scratch.buf.len(),
    });
  }
  Ok(compute_with_buf(password, param, salt, &mut scratch.buf))
}

/// Verifies a password against a 49-byte encoded hash in constant time.
///
/// Unknown version bytes return `false`.
pub fn verify(password: &[u8], encoded: &PwHash) -> bool {
  let Some(param) = param::resolve(encoded[0]) else {
    return false;
  };
  let mut scratch = Scratch::<0>::new();
  scratch.buf.resize(param.n_block, [0u64; BLOCK_WORD]);
  verify_with_buf(password, encoded, param, &mut scratch.buf)
}

/// Verifies a password reusing a caller-owned `Scratch<N>` buffer.
///
/// Returns `false` if the version byte is unknown or `N` does not match the tier.
pub fn verify_with_scratch<const N: usize>(
  password: &[u8],
  encoded: &PwHash,
  scratch: &mut Scratch<N>,
) -> bool {
  let Some(param) = param::resolve(encoded[0]) else {
    return false;
  };
  if N != param.n_block || scratch.buf.len() != param.n_block {
    return false;
  }
  verify_with_buf(password, encoded, param, &mut scratch.buf)
}

/// Returns `true` when `encoded` uses a different or unknown version tier than `target_ver`.
#[must_use]
pub fn needs_rehash(encoded: &PwHash, target_ver: u8) -> bool {
  let ver = encoded[0];
  param::resolve(ver).is_none() || ver != target_ver
}
