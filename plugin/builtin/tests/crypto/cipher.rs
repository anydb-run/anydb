//! Symmetric cipher and ASCII armor checks for the `pgcrypto` plugin.

use core::slice::from_ref;

use anydb_plugin::PgCryptoPlugin;
use anydb_plugin_core::{LocalPluginCallCtx, SqlArray};
use anydb_spi_plugin::PluginSetBuf;
use anydb_spi_type::{OwnedDatum, SqlType};

use super::{as_raw, assert_err, eval, raw, registry, text};

fn borrow_args(arg_li: &[OwnedDatum]) -> Vec<anydb_spi_type::Datum<'_>> {
  arg_li.iter().map(OwnedDatum::as_datum).collect()
}

#[test]
fn raw_ciphers_round_trip_and_iv() {
  let registry = registry(PgCryptoPlugin, "pgcrypto");
  let mut host = LocalPluginCallCtx::default();
  let key = raw(&[0x11; 32]);
  let iv = raw(&[0x22; 16]);
  let data = raw(b"block cipher payload");
  for kind in [
    "aes-cbc", "aes-ecb", "aes-cfb", "bf-cbc", "bf-ecb", "bf-cfb", "des-cbc", "des-ecb",
    "des3-cbc", "des3-ecb", "3des",
  ] {
    let encrypted = eval(
      &registry,
      "encrypt",
      &[data.clone(), key.clone(), text(kind)],
      &mut host,
    )
    .unwrap_or_else(|err| panic!("{kind}: {err}"));
    let decrypted = eval(
      &registry,
      "decrypt",
      &[encrypted, key.clone(), text(kind)],
      &mut host,
    )
    .unwrap();
    assert_eq!(decrypted, data, "{kind}");
  }
  for kind in ["aes-cbc", "bf-cbc", "des3-cbc", "aes-cfb", "bf-cfb"] {
    let encrypted = eval(
      &registry,
      "encrypt_iv",
      &[data.clone(), key.clone(), iv.clone(), text(kind)],
      &mut host,
    )
    .unwrap();
    let decrypted = eval(
      &registry,
      "decrypt_iv",
      &[encrypted, key.clone(), iv.clone(), text(kind)],
      &mut host,
    )
    .unwrap();
    assert_eq!(decrypted, data, "{kind} iv");
  }
}

#[test]
fn raw_cipher_rejects_tampered_pkcs7_padding_and_checks_prefix() {
  let registry = registry(PgCryptoPlugin, "pgcrypto");
  let mut host = LocalPluginCallCtx::default();
  let key = raw(&[0x33; 16]);
  let iv = raw(&[0x44; 16]);
  let mut block = [0_u8; 16];
  block[15] = 2;
  let ciphertext = eval(
    &registry,
    "encrypt",
    &[raw(&block), key.clone(), text("aes-ecb/pad:none")],
    &mut host,
  )
  .unwrap();
  assert_err(
    eval(
      &registry,
      "decrypt",
      &[ciphertext, key.clone(), text("aes-ecb")],
      &mut host,
    ),
    "39000",
    "decrypt error: Decryption failed",
  );

  let bad = raw(&[1, 2, 3]);
  assert_err(
    eval(
      &registry,
      "encrypt",
      &[bad.clone(), key.clone(), text("aes-cbc/pad:none")],
      &mut host,
    ),
    "39000",
    "encrypt error: Encryption failed",
  );
  assert_err(
    eval(
      &registry,
      "encrypt_iv",
      &[
        bad.clone(),
        key.clone(),
        iv.clone(),
        text("aes-cbc/pad:none"),
      ],
      &mut host,
    ),
    "39000",
    "encrypt_iv error: Encryption failed",
  );
  assert_err(
    eval(
      &registry,
      "decrypt",
      &[bad.clone(), key.clone(), text("aes-cbc")],
      &mut host,
    ),
    "39000",
    "decrypt error: Decryption failed",
  );
  assert_err(
    eval(
      &registry,
      "decrypt_iv",
      &[bad, key.clone(), iv, text("aes-cbc")],
      &mut host,
    ),
    "39000",
    "decrypt_iv error: Decryption failed",
  );
  assert_err(
    eval(
      &registry,
      "encrypt",
      &[raw(b"x"), key, text("rot13")],
      &mut host,
    ),
    "22023",
    "Cannot use \"rot13\": No such cipher algorithm",
  );
}

#[test]
fn armor_dearmor_and_headers_round_trip() {
  let registry = registry(PgCryptoPlugin, "pgcrypto");
  let mut host = LocalPluginCallCtx::default();
  let data = raw(b"hello armor");
  let armored = eval(&registry, "armor", from_ref(&data), &mut host).unwrap();
  let OwnedDatum::Text(armored_text) = &armored else {
    panic!("expected armored text");
  };
  assert!(armored_text.starts_with("-----BEGIN PGP MESSAGE-----\n"));
  assert!(armored_text.ends_with("-----END PGP MESSAGE-----\n"));
  let dearmored = eval(&registry, "dearmor", from_ref(&armored), &mut host).unwrap();
  assert_eq!(as_raw(dearmored), b"hello armor");

  let key_li = OwnedDatum::Array(SqlArray::from_text_slice(&["Comment", "Version"]).unwrap());
  let val_li = OwnedDatum::Array(SqlArray::from_text_slice(&["anydb test", "1"]).unwrap());
  let with_headers = eval(
    &registry,
    "armor",
    &[data.clone(), key_li, val_li],
    &mut host,
  )
  .unwrap();
  let OwnedDatum::Text(header_text) = &with_headers else {
    panic!("expected armored text with headers");
  };
  assert!(header_text.contains("Comment: anydb test\n"));
  assert!(header_text.contains("Version: 1\n"));
  let dearmored = eval(&registry, "dearmor", from_ref(&with_headers), &mut host).unwrap();
  assert_eq!(as_raw(dearmored), b"hello armor");

  let ty_li = [SqlType::Text];
  let def = registry
    .resolve_func_typed("pgp_armor_headers", &ty_li)
    .expect("pgp_armor_headers is registered");
  let mut out = PluginSetBuf::new();
  def
    .invoke_set(&borrow_args(&[with_headers]), &mut host, &mut out)
    .expect("armor headers set evaluation");
  assert_eq!(out.row_cnt(), 2);
  assert_eq!(out.cell_li[0], text("Comment"));
  assert_eq!(out.cell_li[1], text("anydb test"));
  assert_eq!(out.cell_li[2], text("Version"));
  assert_eq!(out.cell_li[3], text("1"));

  let empty = eval(&registry, "armor", &[raw(b"")], &mut host).unwrap();
  let dearmored = eval(&registry, "dearmor", &[empty], &mut host).unwrap();
  assert_eq!(as_raw(dearmored), b"");
}
