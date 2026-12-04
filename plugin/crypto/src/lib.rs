//! Built-in PostgreSQL `pgcrypto` and `uuid-ossp` extensions for `anydb`.

#[cfg(feature = "pgcrypto")]
use core::fmt::Write as _;
#[cfg(any(feature = "pgcrypto", feature = "uuid_ossp"))]
use core::str::from_utf8;

#[cfg(any(feature = "pgcrypto", feature = "uuid_ossp"))]
use anydb_base::{OwnedDatum, SQLSTATE_INVALID_PARAMETER_VALUE, SqlType};
#[cfg(any(feature = "pgcrypto", feature = "uuid_ossp"))]
use anydb_plugin_spi::{
  PgPlugin, PluginCallCtx, PluginFuncDef, PluginManifest, PluginVolatility, Result, plugin_err,
};
#[cfg(feature = "pgcrypto")]
use hmac::{Hmac, KeyInit, Mac};
#[cfg(feature = "pgcrypto")]
use md5::{Digest as _, Md5};
#[cfg(feature = "pgcrypto")]
use pbkdf2::pbkdf2_hmac;
#[cfg(feature = "pgcrypto")]
use sha2::{Sha224, Sha256, Sha384, Sha512};
#[cfg(any(feature = "pgcrypto", feature = "uuid_ossp"))]
use uuid::Uuid;

#[cfg(feature = "pgcrypto")]
const PGP_MAGIC: &[u8; 4] = b"PGTK";
#[cfg(feature = "pgcrypto")]
const PGP_VERSION: u8 = 1;
#[cfg(feature = "pgcrypto")]
const PBKDF2_ITERS: u32 = 10_000;

/// Built-in PostgreSQL `pgcrypto` extension provider.
#[cfg(feature = "pgcrypto")]
#[derive(Debug, Clone, Copy, Default)]
pub struct PgCryptoPlugin;

#[cfg(feature = "pgcrypto")]
impl PgPlugin for PgCryptoPlugin {
  fn manifest(&self) -> PluginManifest {
    PluginManifest {
      name: String::from("pgcrypto"),
      default_version: String::from("1.3"),
      comment: String::from("cryptographic functions"),
      relocatable: true,
      superuser: false,
      schema: None,
      requires: Vec::new(),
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
        vec![SqlType::Text, SqlType::Text],
        SqlType::Bytea,
        fn_digest,
      ),
      PluginFuncDef::scalar_fn(
        "digest",
        vec![SqlType::Bytea, SqlType::Text],
        SqlType::Bytea,
        fn_digest,
      ),
      PluginFuncDef::scalar_fn(
        "hmac",
        vec![SqlType::Text, SqlType::Text, SqlType::Text],
        SqlType::Bytea,
        fn_hmac,
      ),
      PluginFuncDef::scalar_fn(
        "hmac",
        vec![SqlType::Bytea, SqlType::Bytea, SqlType::Text],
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
        "pgp_sym_decrypt",
        vec![SqlType::Bytea, SqlType::Text],
        SqlType::Text,
        fn_pgp_sym_decrypt,
      ),
    ]
  }
}

/// Built-in PostgreSQL `uuid-ossp` extension provider.
#[cfg(feature = "uuid_ossp")]
#[derive(Debug, Clone, Copy, Default)]
pub struct UuidOsspPlugin;

#[cfg(feature = "uuid_ossp")]
impl PgPlugin for UuidOsspPlugin {
  fn manifest(&self) -> PluginManifest {
    PluginManifest {
      name: String::from("uuid-ossp"),
      default_version: String::from("1.1"),
      comment: String::from("generate universally unique identifiers (UUIDs)"),
      relocatable: true,
      superuser: false,
      schema: None,
      requires: Vec::new(),
      module_pathname: None,
      feature_name: Some("uuid_ossp"),
    }
  }

  fn func_li(&self) -> Vec<PluginFuncDef> {
    vec![
      PluginFuncDef::scalar_fn(
        "uuid_generate_v4",
        vec![],
        SqlType::Uuid,
        fn_gen_random_uuid,
      )
      .with_volatility(PluginVolatility::Volatile),
      PluginFuncDef::scalar_fn(
        "uuid_generate_v5",
        vec![SqlType::Uuid, SqlType::Text],
        SqlType::Uuid,
        fn_uuid_v5,
      ),
      PluginFuncDef::scalar_fn(
        "uuid_generate_v1",
        vec![],
        SqlType::Uuid,
        fn_gen_random_uuid,
      )
      .with_volatility(PluginVolatility::Volatile),
      PluginFuncDef::scalar_fn(
        "uuid_generate_v1mc",
        vec![],
        SqlType::Uuid,
        fn_gen_random_uuid,
      )
      .with_volatility(PluginVolatility::Volatile),
      PluginFuncDef::scalar_fn("uuid_nil", vec![], SqlType::Uuid, |_, _| {
        Ok(OwnedDatum::Uuid(Uuid::nil()))
      }),
      PluginFuncDef::scalar_fn("uuid_ns_dns", vec![], SqlType::Uuid, |_, _| {
        Ok(OwnedDatum::Uuid(Uuid::NAMESPACE_DNS))
      }),
      PluginFuncDef::scalar_fn("uuid_ns_url", vec![], SqlType::Uuid, |_, _| {
        Ok(OwnedDatum::Uuid(Uuid::NAMESPACE_URL))
      }),
      PluginFuncDef::scalar_fn("uuid_ns_oid", vec![], SqlType::Uuid, |_, _| {
        Ok(OwnedDatum::Uuid(Uuid::NAMESPACE_OID))
      }),
      PluginFuncDef::scalar_fn("uuid_ns_x500", vec![], SqlType::Uuid, |_, _| {
        Ok(OwnedDatum::Uuid(Uuid::NAMESPACE_X500))
      }),
    ]
  }
}

#[cfg(feature = "pgcrypto")]
fn datum_bytes(datum: &OwnedDatum) -> Result<&[u8]> {
  match datum {
    OwnedDatum::Text(s) => Ok(s.as_bytes()),
    OwnedDatum::Bytea(b) => Ok(b.as_slice()),
    _ => Err(plugin_err(
      SQLSTATE_INVALID_PARAMETER_VALUE,
      "expected text or bytea argument",
    )),
  }
}

#[cfg(any(feature = "pgcrypto", feature = "uuid_ossp"))]
fn datum_str(datum: &OwnedDatum) -> Result<&str> {
  match datum {
    OwnedDatum::Text(s) => Ok(s.as_str()),
    OwnedDatum::Bytea(b) => from_utf8(b.as_slice())
      .map_err(|_| plugin_err(SQLSTATE_INVALID_PARAMETER_VALUE, "invalid UTF-8 string")),
    _ => Err(plugin_err(
      SQLSTATE_INVALID_PARAMETER_VALUE,
      "expected text argument",
    )),
  }
}

#[cfg(feature = "pgcrypto")]
fn random_bytes(len: usize) -> Result<Vec<u8>> {
  let mut buf = vec![0_u8; len];
  getrandom::fill(&mut buf)
    .map_err(|_| plugin_err(SQLSTATE_INVALID_PARAMETER_VALUE, "random generation failed"))?;
  Ok(buf)
}

#[cfg(any(feature = "pgcrypto", feature = "uuid_ossp"))]
fn fn_gen_random_uuid(_args: &[OwnedDatum], _ctx: &mut dyn PluginCallCtx) -> Result<OwnedDatum> {
  Ok(OwnedDatum::Uuid(Uuid::new_v4()))
}

#[cfg(feature = "pgcrypto")]
fn fn_gen_random_bytes(args: &[OwnedDatum], _ctx: &mut dyn PluginCallCtx) -> Result<OwnedDatum> {
  let len = match args[0] {
    OwnedDatum::Int4(v) if (0..=65_536).contains(&v) => v as usize,
    OwnedDatum::Int8(v) if (0..=65_536).contains(&v) => v as usize,
    _ => {
      return Err(plugin_err(
        SQLSTATE_INVALID_PARAMETER_VALUE,
        "gen_random_bytes count must be in 0..=65536",
      ));
    }
  };
  let bytes = random_bytes(len)?;
  Ok(OwnedDatum::Bytea(bytes.into()))
}

#[cfg(feature = "pgcrypto")]
fn fn_digest(args: &[OwnedDatum], _ctx: &mut dyn PluginCallCtx) -> Result<OwnedDatum> {
  let data = datum_bytes(&args[0])?;
  let algo = datum_str(&args[1])?.to_ascii_lowercase();
  let out = match algo.as_str() {
    "md5" => Md5::digest(data).to_vec(),
    "sha224" => Sha224::digest(data).to_vec(),
    "sha256" => Sha256::digest(data).to_vec(),
    "sha384" => Sha384::digest(data).to_vec(),
    "sha512" => Sha512::digest(data).to_vec(),
    _ => {
      return Err(plugin_err(
        SQLSTATE_INVALID_PARAMETER_VALUE,
        format!("Cannot use \"{algo}\": No such hash algorithm"),
      ));
    }
  };
  Ok(OwnedDatum::Bytea(out.into()))
}

#[cfg(feature = "pgcrypto")]
fn compute_hmac<M: KeyInit + Mac>(key: &[u8], data: &[u8]) -> Result<Vec<u8>> {
  let mut mac = M::new_from_slice(key)
    .map_err(|_| plugin_err(SQLSTATE_INVALID_PARAMETER_VALUE, "invalid HMAC key"))?;
  mac.update(data);
  Ok(mac.finalize().into_bytes().to_vec())
}

#[cfg(feature = "pgcrypto")]
fn fn_hmac(args: &[OwnedDatum], _ctx: &mut dyn PluginCallCtx) -> Result<OwnedDatum> {
  let data = datum_bytes(&args[0])?;
  let key = datum_bytes(&args[1])?;
  let algo = datum_str(&args[2])?.to_ascii_lowercase();
  let out = match algo.as_str() {
    "md5" => compute_hmac::<Hmac<Md5>>(key, data)?,
    "sha224" => compute_hmac::<Hmac<Sha224>>(key, data)?,
    "sha256" => compute_hmac::<Hmac<Sha256>>(key, data)?,
    "sha384" => compute_hmac::<Hmac<Sha384>>(key, data)?,
    "sha512" => compute_hmac::<Hmac<Sha512>>(key, data)?,
    _ => {
      return Err(plugin_err(
        SQLSTATE_INVALID_PARAMETER_VALUE,
        format!("Cannot use \"{algo}\": No such hash algorithm"),
      ));
    }
  };
  Ok(OwnedDatum::Bytea(out.into()))
}

#[cfg(feature = "pgcrypto")]
fn hex_lower(bytes: &[u8]) -> String {
  let mut out = String::with_capacity(bytes.len() * 2);
  for &b in bytes {
    let _ = write!(&mut out, "{b:02x}");
  }
  out
}

#[cfg(feature = "pgcrypto")]
fn fn_gen_salt(args: &[OwnedDatum], _ctx: &mut dyn PluginCallCtx) -> Result<OwnedDatum> {
  let kind = datum_str(&args[0])?.to_ascii_lowercase();
  let iter = args
    .get(1)
    .and_then(|d| match d {
      OwnedDatum::Int4(v) if *v > 0 => Some(*v as u32),
      OwnedDatum::Int8(v) if *v > 0 => Some((*v).min(1_000_000) as u32),
      _ => None,
    })
    .unwrap_or(6);
  let salt_bytes = random_bytes(12)?;
  let salt_hex = hex_lower(&salt_bytes);
  let prefix = match kind.as_str() {
    "bf" | "pbkdf2" => format!("$2b${iter:02}${salt_hex}$"),
    "sha256" => format!("$5${salt_hex}$"),
    "md5" => format!("$1${}$", &salt_hex[..8]),
    _ => {
      return Err(plugin_err(
        SQLSTATE_INVALID_PARAMETER_VALUE,
        format!("Unknown salt algorithm: \"{kind}\""),
      ));
    }
  };
  Ok(OwnedDatum::Text(prefix.into()))
}

#[cfg(feature = "pgcrypto")]
fn extract_salt_prefix(salt: &str) -> (&str, u32) {
  if let Some(rest) = salt.strip_prefix("$2b$") {
    let rounds = rest
      .get(..2)
      .and_then(|r| r.parse::<u32>().ok())
      .unwrap_or(6);
    if let Some(end) = salt.match_indices('$').nth(2).map(|(i, _)| i + 1) {
      return (&salt[..end], (rounds.clamp(4, 14) * 256).max(512));
    }
  }
  if (salt.starts_with("$5$") || salt.starts_with("$1$"))
    && let Some(end) = salt.match_indices('$').nth(2).map(|(i, _)| i + 1)
  {
    return (&salt[..end], 4_096);
  }
  (salt, 4_096)
}

#[cfg(feature = "pgcrypto")]
fn fn_crypt(args: &[OwnedDatum], _ctx: &mut dyn PluginCallCtx) -> Result<OwnedDatum> {
  let password = datum_str(&args[0])?;
  let salt = datum_str(&args[1])?;
  let (prefix, iters) = extract_salt_prefix(salt);
  let mut derived = [0_u8; 24];
  pbkdf2_hmac::<Sha256>(password.as_bytes(), prefix.as_bytes(), iters, &mut derived);
  let digest_hex = hex_lower(&derived);
  let out = format!("{prefix}{digest_hex}");
  Ok(OwnedDatum::Text(out.into()))
}

/// RFC 8439 ChaCha20 block function and stream XOR without external trait version coupling.
#[cfg(feature = "pgcrypto")]
fn chacha20_xor(key: &[u8; 32], nonce: &[u8; 12], data: &[u8]) -> Vec<u8> {
  fn quarter(s: &mut [u32; 16], a: usize, b: usize, c: usize, d: usize) {
    s[a] = s[a].wrapping_add(s[b]);
    s[d] = (s[d] ^ s[a]).rotate_left(16);
    s[c] = s[c].wrapping_add(s[d]);
    s[b] = (s[b] ^ s[c]).rotate_left(12);
    s[a] = s[a].wrapping_add(s[b]);
    s[d] = (s[d] ^ s[a]).rotate_left(8);
    s[c] = s[c].wrapping_add(s[d]);
    s[b] = (s[b] ^ s[c]).rotate_left(7);
  }

  let mut out = Vec::with_capacity(data.len());
  let mut counter = 0_u32;
  for chunk in data.chunks(64) {
    let mut state = [0_u32; 16];
    state[0] = 0x6170_7865;
    state[1] = 0x3320_646e;
    state[2] = 0x7962_2d32;
    state[3] = 0x6b20_6574;
    for i in 0..8 {
      let off = i * 4;
      state[4 + i] = u32::from_le_bytes([key[off], key[off + 1], key[off + 2], key[off + 3]]);
    }
    state[12] = counter;
    for i in 0..3 {
      let off = i * 4;
      state[13 + i] =
        u32::from_le_bytes([nonce[off], nonce[off + 1], nonce[off + 2], nonce[off + 3]]);
    }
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
    for i in 0..16 {
      state[i] = state[i].wrapping_add(initial[i]);
    }
    let mut block = [0_u8; 64];
    for (i, word) in state.iter().enumerate() {
      block[i * 4..i * 4 + 4].copy_from_slice(&word.to_le_bytes());
    }
    for (i, &b) in chunk.iter().enumerate() {
      out.push(b ^ block[i]);
    }
    counter = counter.wrapping_add(1);
  }
  out
}

#[cfg(feature = "pgcrypto")]
fn derive_pgp_keys(pass: &[u8], salt: &[u8]) -> ([u8; 32], [u8; 32]) {
  let mut derived = [0_u8; 64];
  pbkdf2_hmac::<Sha256>(pass, salt, PBKDF2_ITERS, &mut derived);
  let mut enc_key = [0_u8; 32];
  let mut mac_key = [0_u8; 32];
  enc_key.copy_from_slice(&derived[..32]);
  mac_key.copy_from_slice(&derived[32..]);
  (enc_key, mac_key)
}

#[cfg(feature = "pgcrypto")]
fn fn_pgp_sym_encrypt(args: &[OwnedDatum], _ctx: &mut dyn PluginCallCtx) -> Result<OwnedDatum> {
  let plain = datum_bytes(&args[0])?;
  let pass = datum_bytes(&args[1])?;
  let rand = random_bytes(28)?;
  let salt: [u8; 16] = rand[..16]
    .try_into()
    .map_err(|_| plugin_err(SQLSTATE_INVALID_PARAMETER_VALUE, "salt slice failure"))?;
  let nonce: [u8; 12] = rand[16..28]
    .try_into()
    .map_err(|_| plugin_err(SQLSTATE_INVALID_PARAMETER_VALUE, "nonce slice failure"))?;
  let (enc_key, mac_key) = derive_pgp_keys(pass, &salt);
  let cipher = chacha20_xor(&enc_key, &nonce, plain);

  let mut payload = Vec::with_capacity(4 + 1 + 16 + 12 + cipher.len() + 32);
  payload.extend_from_slice(PGP_MAGIC);
  payload.push(PGP_VERSION);
  payload.extend_from_slice(&salt);
  payload.extend_from_slice(&nonce);
  payload.extend_from_slice(&cipher);
  let tag = compute_hmac::<Hmac<Sha256>>(&mac_key, &payload)?;
  payload.extend_from_slice(&tag);
  Ok(OwnedDatum::Bytea(payload.into()))
}

#[cfg(feature = "pgcrypto")]
fn fn_pgp_sym_decrypt(args: &[OwnedDatum], _ctx: &mut dyn PluginCallCtx) -> Result<OwnedDatum> {
  let blob = datum_bytes(&args[0])?;
  let pass = datum_bytes(&args[1])?;
  let min_len = 4 + 1 + 16 + 12 + 32;
  if blob.len() < min_len || &blob[..4] != PGP_MAGIC || blob[4] != PGP_VERSION {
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
  let mac_off = blob.len() - 32;
  let (enc_key, mac_key) = derive_pgp_keys(pass, &salt);
  let expected = compute_hmac::<Hmac<Sha256>>(&mac_key, &blob[..mac_off])?;
  let mut diff = 0_u8;
  for (a, b) in expected.iter().zip(&blob[mac_off..]) {
    diff |= a ^ b;
  }
  if diff != 0 {
    return Err(plugin_err(
      SQLSTATE_INVALID_PARAMETER_VALUE,
      "Wrong key or corrupt data",
    ));
  }
  let plain = chacha20_xor(&enc_key, &nonce, &blob[33..mac_off]);
  let text = String::from_utf8(plain).map_err(|_| {
    plugin_err(
      SQLSTATE_INVALID_PARAMETER_VALUE,
      "Wrong key or corrupt data",
    )
  })?;
  Ok(OwnedDatum::Text(text.into()))
}

/// Pure-Rust RFC 3174 SHA-1 for exact RFC 4122 UUIDv5 generation.
#[cfg(feature = "uuid_ossp")]
fn sha1_digest(data: &[u8]) -> [u8; 20] {
  let mut msg = data.to_vec();
  let bit_len = (data.len() as u64).wrapping_mul(8);
  msg.push(0x80);
  while (msg.len() % 64) != 56 {
    msg.push(0);
  }
  msg.extend_from_slice(&bit_len.to_be_bytes());

  let mut h = [
    0x6745_2301_u32,
    0xEFCD_AB89,
    0x98BA_DCFE,
    0x1032_5476,
    0xC3D2_E1F0,
  ];
  for block in msg.as_chunks::<64>().0 {
    let mut w = [0_u32; 80];
    for (dst, chunk) in w.iter_mut().take(16).zip(block.as_chunks::<4>().0) {
      *dst = u32::from_be_bytes(*chunk);
    }
    for i in 16..80 {
      w[i] = (w[i - 3] ^ w[i - 8] ^ w[i - 14] ^ w[i - 16]).rotate_left(1);
    }
    let [mut a, mut b, mut c, mut d, mut e] = h;
    for (i, &wi) in w.iter().enumerate() {
      let (f, k) = match i {
        0..=19 => ((b & c) | ((!b) & d), 0x5A82_7999_u32),
        20..=39 => (b ^ c ^ d, 0x6ED9_EBA1_u32),
        40..=59 => ((b & c) | (b & d) | (c & d), 0x8F1B_BCDC_u32),
        _ => (b ^ c ^ d, 0xCA62_C1D6_u32),
      };
      let temp = a
        .rotate_left(5)
        .wrapping_add(f)
        .wrapping_add(e)
        .wrapping_add(k)
        .wrapping_add(wi);
      e = d;
      d = c;
      c = b.rotate_left(30);
      b = a;
      a = temp;
    }
    h[0] = h[0].wrapping_add(a);
    h[1] = h[1].wrapping_add(b);
    h[2] = h[2].wrapping_add(c);
    h[3] = h[3].wrapping_add(d);
    h[4] = h[4].wrapping_add(e);
  }
  let mut out = [0_u8; 20];
  for (i, word) in h.iter().enumerate() {
    out[i * 4..i * 4 + 4].copy_from_slice(&word.to_be_bytes());
  }
  out
}

#[cfg(feature = "uuid_ossp")]
fn fn_uuid_v5(args: &[OwnedDatum], _ctx: &mut dyn PluginCallCtx) -> Result<OwnedDatum> {
  let ns = match &args[0] {
    OwnedDatum::Uuid(u) => *u,
    OwnedDatum::Text(s) => Uuid::parse_str(s.as_str())
      .map_err(|_| plugin_err(SQLSTATE_INVALID_PARAMETER_VALUE, "invalid namespace uuid"))?,
    _ => {
      return Err(plugin_err(
        SQLSTATE_INVALID_PARAMETER_VALUE,
        "uuid_generate_v5 expects a uuid namespace",
      ));
    }
  };
  let name = datum_str(&args[1])?;
  let mut buf = Vec::with_capacity(16 + name.len());
  buf.extend_from_slice(ns.as_bytes());
  buf.extend_from_slice(name.as_bytes());
  let hash = sha1_digest(&buf);
  let mut bytes = [0_u8; 16];
  bytes.copy_from_slice(&hash[..16]);
  bytes[6] = (bytes[6] & 0x0f) | 0x50;
  bytes[8] = (bytes[8] & 0x3f) | 0x80;
  Ok(OwnedDatum::Uuid(Uuid::from_bytes(bytes)))
}

#[cfg(all(test, any(feature = "pgcrypto", feature = "uuid_ossp")))]
mod tests {
  use std::rc::Rc;

  use anydb_plugin_spi::{LocalPluginCallCtx, PluginRegistry};

  use super::*;

  #[cfg(feature = "pgcrypto")]
  #[test]
  fn pgcrypto_digest_crypt_and_pgp_roundtrip() {
    let mut reg = PluginRegistry::new();
    reg.register_builtin(Rc::new(PgCryptoPlugin));
    reg
      .install_builtin("pgcrypto", None, None, false, false)
      .unwrap();

    let mut ctx = LocalPluginCallCtx::default();
    let dig = reg
      .resolve_func("digest", 2)
      .unwrap()
      .eval_scalar(
        &[
          OwnedDatum::Text("abc".into()),
          OwnedDatum::Text("sha256".into()),
        ],
        &mut ctx,
      )
      .unwrap();
    let OwnedDatum::Bytea(hash) = dig else {
      panic!("expected bytea");
    };
    assert_eq!(hash.len(), 32);

    let salt = reg
      .resolve_func("gen_salt", 1)
      .unwrap()
      .eval_scalar(&[OwnedDatum::Text("bf".into())], &mut ctx)
      .unwrap();
    let hashed = reg
      .resolve_func("crypt", 2)
      .unwrap()
      .eval_scalar(&[OwnedDatum::Text("secret".into()), salt.clone()], &mut ctx)
      .unwrap();
    let verified = reg
      .resolve_func("crypt", 2)
      .unwrap()
      .eval_scalar(
        &[OwnedDatum::Text("secret".into()), hashed.clone()],
        &mut ctx,
      )
      .unwrap();
    assert_eq!(hashed, verified);

    let enc = reg
      .resolve_func("pgp_sym_encrypt", 2)
      .unwrap()
      .eval_scalar(
        &[
          OwnedDatum::Text("hello pgcrypto".into()),
          OwnedDatum::Text("pass".into()),
        ],
        &mut ctx,
      )
      .unwrap();
    let dec = reg
      .resolve_func("pgp_sym_decrypt", 2)
      .unwrap()
      .eval_scalar(&[enc, OwnedDatum::Text("pass".into())], &mut ctx)
      .unwrap();
    assert_eq!(dec, OwnedDatum::Text("hello pgcrypto".into()));
  }

  #[cfg(feature = "uuid_ossp")]
  #[test]
  fn uuid_ossp_v5_matches_rfc4122() {
    let mut reg = PluginRegistry::new();
    reg.register_builtin(Rc::new(UuidOsspPlugin));
    reg
      .install_builtin("uuid-ossp", None, None, false, false)
      .unwrap();
    let mut ctx = LocalPluginCallCtx::default();
    let u = reg
      .resolve_func("uuid_generate_v5", 2)
      .unwrap()
      .eval_scalar(
        &[
          OwnedDatum::Uuid(Uuid::NAMESPACE_DNS),
          OwnedDatum::Text("example.com".into()),
        ],
        &mut ctx,
      )
      .unwrap();
    assert_eq!(
      u,
      OwnedDatum::Uuid(Uuid::parse_str("cfbff0d1-9375-5685-968c-48ce8b15ae17").unwrap())
    );
  }
}
