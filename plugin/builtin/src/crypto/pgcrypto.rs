//! PostgreSQL `pgcrypto` built-in extension.
//!
//! Every function of `pgcrypto--1.3.sql` except the public-key pairs is
//! declared with its exact upstream signature, so the binder casts arguments
//! and no handler inspects datum variants beyond its declared types.

use std::borrow::Cow;

use anydb_plugin_core::{
  SQLSTATE_EXTERNAL_ROUTINE_INVOCATION_EXCEPTION, SQLSTATE_INVALID_PARAMETER_VALUE, args, bytea,
  i32, plugin_err, text,
};
use anydb_spi_plugin::{
  PgPlugin, PluginErr, PluginFuncDef as SpiPluginFuncDef, PluginHost, PluginManifest, PluginOutCol,
  PluginResult, PluginScalarDispatch, PluginSetBuf, PluginVolatility,
};
use anydb_spi_type::{Datum, OwnedDatum, SqlType};

use super::{
  cipher::Combo,
  error::{CryptoErr, cipher_err},
  hash::{fn_digest_bytea, fn_digest_text, fn_hmac_bytea, fn_hmac_text},
  pgp::{
    fn_armor, fn_armor_header_li, fn_dearmor, fn_pgp_armor_headers, fn_pgp_key_id,
    fn_pgp_sym_decrypt, fn_pgp_sym_decrypt_bytea, fn_pgp_sym_encrypt, fn_pgp_sym_encrypt_bytea,
  },
  rng::random_vec,
  salt::{fn_crypt, fn_gen_salt, fn_gen_salt_rounds},
};

/// Output columns of `pgp_armor_headers`.
const ARMOR_HEADER_COL_LI: &[PluginOutCol] = &[
  PluginOutCol::static_def("key", SqlType::Text),
  PluginOutCol::static_def("value", SqlType::Text),
];

/// Largest synchronous CSPRNG burst of `gen_random_bytes`.
const MAX_RANDOM_LEN: i32 = 1024;

const MANIFEST: PluginManifest = PluginManifest {
  name: Cow::Borrowed("pgcrypto"),
  default_version: Cow::Borrowed("1.3"),
  comment: Cow::Borrowed("cryptographic functions"),
  relocatable: true,
  superuser: false,
  schema: None,
  require_li: Cow::Borrowed(&[]),
  module_pathname: None,
  feature_name: Some("pgcrypto"),
};

/// Builds a volatile strict scalar function.
const fn vol(
  name: &'static str,
  arg_ty_li: &'static [SqlType],
  ret_ty: SqlType,
) -> SpiPluginFuncDef {
  SpiPluginFuncDef::static_scalar(name, arg_ty_li, ret_ty)
    .with_volatility(PluginVolatility::Volatile)
}

const FUNC_LI: &[SpiPluginFuncDef] = &[
  SpiPluginFuncDef::static_scalar("digest", &[SqlType::Text, SqlType::Text], SqlType::Bytea),
  SpiPluginFuncDef::static_scalar("digest", &[SqlType::Bytea, SqlType::Text], SqlType::Bytea),
  SpiPluginFuncDef::static_scalar(
    "hmac",
    &[SqlType::Text, SqlType::Text, SqlType::Text],
    SqlType::Bytea,
  ),
  SpiPluginFuncDef::static_scalar(
    "hmac",
    &[SqlType::Bytea, SqlType::Bytea, SqlType::Text],
    SqlType::Bytea,
  ),
  SpiPluginFuncDef::static_scalar("crypt", &[SqlType::Text, SqlType::Text], SqlType::Text),
  vol("gen_salt", &[SqlType::Text], SqlType::Text),
  vol("gen_salt", &[SqlType::Text, SqlType::Int4], SqlType::Text),
  SpiPluginFuncDef::static_scalar(
    "encrypt",
    &[SqlType::Bytea, SqlType::Bytea, SqlType::Text],
    SqlType::Bytea,
  ),
  SpiPluginFuncDef::static_scalar(
    "decrypt",
    &[SqlType::Bytea, SqlType::Bytea, SqlType::Text],
    SqlType::Bytea,
  ),
  SpiPluginFuncDef::static_scalar(
    "encrypt_iv",
    &[
      SqlType::Bytea,
      SqlType::Bytea,
      SqlType::Bytea,
      SqlType::Text,
    ],
    SqlType::Bytea,
  ),
  SpiPluginFuncDef::static_scalar(
    "decrypt_iv",
    &[
      SqlType::Bytea,
      SqlType::Bytea,
      SqlType::Bytea,
      SqlType::Text,
    ],
    SqlType::Bytea,
  ),
  vol("gen_random_bytes", &[SqlType::Int4], SqlType::Bytea),
  vol(
    "pgp_sym_encrypt",
    &[SqlType::Text, SqlType::Text],
    SqlType::Bytea,
  ),
  vol(
    "pgp_sym_encrypt",
    &[SqlType::Text, SqlType::Text, SqlType::Text],
    SqlType::Bytea,
  ),
  vol(
    "pgp_sym_encrypt_bytea",
    &[SqlType::Bytea, SqlType::Text],
    SqlType::Bytea,
  ),
  vol(
    "pgp_sym_encrypt_bytea",
    &[SqlType::Bytea, SqlType::Text, SqlType::Text],
    SqlType::Bytea,
  ),
  SpiPluginFuncDef::static_scalar(
    "pgp_sym_decrypt",
    &[SqlType::Bytea, SqlType::Text],
    SqlType::Text,
  ),
  SpiPluginFuncDef::static_scalar(
    "pgp_sym_decrypt",
    &[SqlType::Bytea, SqlType::Text, SqlType::Text],
    SqlType::Text,
  ),
  SpiPluginFuncDef::static_scalar(
    "pgp_sym_decrypt_bytea",
    &[SqlType::Bytea, SqlType::Text],
    SqlType::Bytea,
  ),
  SpiPluginFuncDef::static_scalar(
    "pgp_sym_decrypt_bytea",
    &[SqlType::Bytea, SqlType::Text, SqlType::Text],
    SqlType::Bytea,
  ),
  SpiPluginFuncDef::static_scalar("pgp_key_id", &[SqlType::Bytea], SqlType::Text),
  SpiPluginFuncDef::static_scalar("armor", &[SqlType::Bytea], SqlType::Text),
  SpiPluginFuncDef::static_scalar(
    "armor",
    &[SqlType::Bytea, SqlType::TextArray, SqlType::TextArray],
    SqlType::Text,
  ),
  SpiPluginFuncDef::static_scalar("dearmor", &[SqlType::Text], SqlType::Bytea),
  // Set-returning functions close the list and stream through `invoke_set`.
  SpiPluginFuncDef::static_set(
    "pgp_armor_headers",
    &[SqlType::Text],
    SqlType::Record,
    ARMOR_HEADER_COL_LI,
  ),
];

/// Dispatch table aligned by index with the scalar prefix of [`FUNC_LI`].
const DISPATCH_LI: [PluginScalarDispatch; FUNC_LI.len() - 1] = [
  PluginScalarDispatch::Ptr(fn_digest_text),
  PluginScalarDispatch::Ptr(fn_digest_bytea),
  PluginScalarDispatch::Compute(fn_hmac_text),
  PluginScalarDispatch::Compute(fn_hmac_bytea),
  PluginScalarDispatch::Compute(fn_crypt),
  PluginScalarDispatch::Host(fn_gen_salt),
  PluginScalarDispatch::Host(fn_gen_salt_rounds),
  PluginScalarDispatch::Ptr(fn_encrypt),
  PluginScalarDispatch::Ptr(fn_decrypt),
  PluginScalarDispatch::Ptr(fn_encrypt_iv),
  PluginScalarDispatch::Ptr(fn_decrypt_iv),
  PluginScalarDispatch::Ptr(fn_gen_random_bytes),
  PluginScalarDispatch::Compute(fn_pgp_sym_encrypt),
  PluginScalarDispatch::Compute(fn_pgp_sym_encrypt),
  PluginScalarDispatch::Compute(fn_pgp_sym_encrypt_bytea),
  PluginScalarDispatch::Compute(fn_pgp_sym_encrypt_bytea),
  PluginScalarDispatch::Compute(fn_pgp_sym_decrypt),
  PluginScalarDispatch::Compute(fn_pgp_sym_decrypt),
  PluginScalarDispatch::Compute(fn_pgp_sym_decrypt_bytea),
  PluginScalarDispatch::Compute(fn_pgp_sym_decrypt_bytea),
  PluginScalarDispatch::Ptr(fn_pgp_key_id),
  PluginScalarDispatch::Ptr(fn_armor),
  PluginScalarDispatch::Ptr(fn_armor_header_li),
  PluginScalarDispatch::Ptr(fn_dearmor),
];

/// Built-in PostgreSQL `pgcrypto` extension provider.
#[derive(Debug, Clone, Copy, Default)]
pub struct PgCryptoPlugin;

impl PgPlugin for PgCryptoPlugin {
  fn manifest(&self) -> &PluginManifest {
    &MANIFEST
  }

  fn func_li(&self) -> &[SpiPluginFuncDef] {
    FUNC_LI
  }

  fn scalar_dispatch(&self, func_idx: usize) -> Option<PluginScalarDispatch> {
    DISPATCH_LI.get(func_idx).copied()
  }

  fn invoke_scalar<H: PluginHost + ?Sized>(
    &self,
    name: &str,
    _arg_li: &[Datum<'_>],
    _host: &mut H,
  ) -> PluginResult<OwnedDatum> {
    Err(PluginErr::NotFound(name.into()))
  }

  fn invoke_set<H: PluginHost + ?Sized>(
    &self,
    name: &str,
    arg_li: &[Datum<'_>],
    _host: &mut H,
    out: &mut PluginSetBuf,
  ) -> PluginResult<()> {
    match name {
      "pgp_armor_headers" => fn_pgp_armor_headers(arg_li, out),
      _ => Err(PluginErr::NotFound(name.into())),
    }
  }
}

fn fn_gen_random_bytes(arg_li: &[Datum<'_>]) -> PluginResult<OwnedDatum> {
  let [len] = args::<1>(arg_li)?;
  let len = i32(len)?;
  if !(1..=MAX_RANDOM_LEN).contains(&len) {
    return Err(plugin_err(
      SQLSTATE_EXTERNAL_ROUTINE_INVOCATION_EXCEPTION,
      "Length not in range",
    ));
  }
  Ok(OwnedDatum::Bytea(random_vec(len as usize)?.into()))
}

/// One `Combo` method: `(key, iv, data)` in, ciphertext or plaintext out.
type ComboFn = fn(&Combo, &[u8], &[u8], &[u8]) -> Result<Vec<u8>, CryptoErr>;

/// Runs one raw cipher call; `call` prefixes the error like upstream.
fn run_cipher(
  call: &str,
  data: &Datum<'_>,
  key: &Datum<'_>,
  iv: &[u8],
  kind: &Datum<'_>,
  run: ComboFn,
) -> PluginResult<OwnedDatum> {
  let name = text(kind)?.to_ascii_lowercase();
  let combo = Combo::parse(&name).map_err(|err| {
    plugin_err(
      SQLSTATE_INVALID_PARAMETER_VALUE,
      format!("Cannot use \"{name}\": {}", err.message()),
    )
  })?;
  let out = run(&combo, bytea(key)?, iv, bytea(data)?).map_err(|err| cipher_err(call, err))?;
  Ok(OwnedDatum::Bytea(out.into()))
}

fn fn_encrypt(arg_li: &[Datum<'_>]) -> PluginResult<OwnedDatum> {
  let [data, key, kind] = args::<3>(arg_li)?;
  run_cipher("encrypt", data, key, &[], kind, Combo::encrypt)
}

fn fn_decrypt(arg_li: &[Datum<'_>]) -> PluginResult<OwnedDatum> {
  let [data, key, kind] = args::<3>(arg_li)?;
  run_cipher("decrypt", data, key, &[], kind, Combo::decrypt)
}

fn fn_encrypt_iv(arg_li: &[Datum<'_>]) -> PluginResult<OwnedDatum> {
  let [data, key, iv, kind] = args::<4>(arg_li)?;
  run_cipher("encrypt_iv", data, key, bytea(iv)?, kind, Combo::encrypt)
}

fn fn_decrypt_iv(arg_li: &[Datum<'_>]) -> PluginResult<OwnedDatum> {
  let [data, key, iv, kind] = args::<4>(arg_li)?;
  run_cipher("decrypt_iv", data, key, bytea(iv)?, kind, Combo::decrypt)
}
