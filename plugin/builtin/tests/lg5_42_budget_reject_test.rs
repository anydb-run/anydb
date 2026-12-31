//! Deterministic signal test for `LG5_42`: over-budget `crypt` calls must
//! increment rejection counters without entering password derivation.

#![cfg(feature = "pgcrypto")]

use anydb_plugin::{PgCryptoPlugin, pgcrypto_budget_reject_counts, pgcrypto_derivation_counts};
use anydb_plugin_core::{LocalPluginCallCtx, PluginRegistry, err_sqlstate};
use anydb_spi_type::{Datum, OwnedDatum, SqlType};

#[test]
fn lg5_42_over_budget_crypt_never_enters_derivation() {
  let mut registry = PluginRegistry::new();
  registry.register_builtin(PgCryptoPlugin);
  registry
    .install_builtin("pgcrypto", None, None, false, false)
    .expect("install pgcrypto");
  let def = registry
    .resolve_func_typed("crypt", &[SqlType::Text, SqlType::Text])
    .expect("resolve crypt(text, text)");
  let mut host = LocalPluginCallCtx::default();

  let (crypt_before, s2k_before) = pgcrypto_derivation_counts();
  let (crypt_rej_before, _) = pgcrypto_budget_reject_counts();
  for salt in [
    "$2a$31$abcdefghijklmnopqrstuu",
    "$6$rounds=999999999$abcdefghijklmnop$",
  ] {
    let err = def
      .invoke_scalar(&[Datum::Text("x"), Datum::Text(salt)], &mut host)
      .expect_err("over-budget salt must be rejected");
    assert_eq!(err_sqlstate(&err), "22023");
    assert!(
      err
        .to_string()
        .contains("exceeds the per-core compute budget")
    );
  }
  let (crypt_after, s2k_after) = pgcrypto_derivation_counts();
  let (crypt_rej_after, _) = pgcrypto_budget_reject_counts();
  assert_eq!(crypt_after, crypt_before);
  assert_eq!(s2k_after, s2k_before);
  assert_eq!(crypt_rej_after, crypt_rej_before + 2);

  let ok = def.invoke_scalar(
    &[
      Datum::Text("secret"),
      Datum::Text("$2a$04$abcdefghijklmnopqrstuu"),
    ],
    &mut host,
  );
  assert!(matches!(ok, Ok(OwnedDatum::Text(_))));
  let (crypt_after_ok, _) = pgcrypto_derivation_counts();
  assert_eq!(crypt_after_ok, crypt_before + 1);
}
