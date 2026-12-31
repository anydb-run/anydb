//! Salt, password hashing, random byte and scalar dispatch checks for `pgcrypto`.

use anydb_plugin::{PgCryptoPlugin, pgcrypto_budget_reject_counts};
use anydb_plugin_core::{LocalPluginCallCtx, err_sqlstate};
use anydb_spi_plugin::{PgPlugin, PluginScalarDispatch};
use anydb_spi_type::{NodePluginCfg, OwnedDatum, PgCryptoCfg};

use super::{as_raw, assert_err, eval, registry, text};

#[test]
fn gen_random_bytes_enforces_postgres_range() {
  let registry = registry(PgCryptoPlugin, "pgcrypto");
  let mut host = LocalPluginCallCtx::default();

  let one = as_raw(
    eval(
      &registry,
      "gen_random_bytes",
      &[OwnedDatum::Int4(1)],
      &mut host,
    )
    .unwrap(),
  );
  assert_eq!(one.len(), 1);
  assert!(
    eval(
      &registry,
      "gen_random_bytes",
      &[OwnedDatum::Int4(0)],
      &mut host
    )
    .is_err()
  );
  assert!(
    eval(
      &registry,
      "gen_random_bytes",
      &[OwnedDatum::Int4(1025)],
      &mut host
    )
    .is_err()
  );
}

#[test]
fn bcrypt_salt_is_unique_and_round_trip() {
  let registry = registry(PgCryptoPlugin, "pgcrypto");
  let mut host = LocalPluginCallCtx::default();

  let salt_a = eval(&registry, "gen_salt", &[text("bf")], &mut host).unwrap();
  let salt_b = eval(&registry, "gen_salt", &[text("bf")], &mut host).unwrap();
  assert_ne!(salt_a, salt_b);

  let hash_a = eval(
    &registry,
    "crypt",
    &[text("same-password"), salt_a],
    &mut host,
  )
  .unwrap();
  let hash_b = eval(
    &registry,
    "crypt",
    &[text("same-password"), salt_b],
    &mut host,
  )
  .unwrap();
  assert_ne!(hash_a, hash_b, "bcrypt salts must not be truncated");

  let OwnedDatum::Text(encoded) = &hash_a else {
    panic!("expected text hash");
  };
  assert!(encoded.starts_with("$2a$06$"));
  assert_eq!(encoded.len(), 60);
  let verified = eval(
    &registry,
    "crypt",
    &[text("same-password"), hash_a.clone()],
    &mut host,
  )
  .unwrap();
  assert_eq!(verified, hash_a);
}

type CryptCase<'a> = (&'a str, Option<i32>, &'a str);

#[test]
fn crypt_algorithm_round_trip() {
  let registry = registry(PgCryptoPlugin, "pgcrypto");
  let mut host = LocalPluginCallCtx::default();

  let case_li: [CryptCase<'_>; 5] = [
    ("md5", None, "$1$"),
    ("sha256crypt", Some(1000), "$5$rounds=1000$"),
    ("sha512crypt", None, "$6$"),
    ("des", None, ""),
    ("xdes", None, "_"),
  ];
  for (algorithm, rounds, prefix) in case_li {
    let salt = match rounds {
      Some(rounds) => eval(
        &registry,
        "gen_salt",
        &[text(algorithm), OwnedDatum::Int4(rounds)],
        &mut host,
      ),
      None => eval(&registry, "gen_salt", &[text(algorithm)], &mut host),
    }
    .unwrap();
    let OwnedDatum::Text(salt_text) = &salt else {
      panic!("expected text salt");
    };
    assert!(salt_text.starts_with(prefix), "{algorithm}: {salt_text}");
    let hashed = eval(
      &registry,
      "crypt",
      &[text("secret"), salt.clone()],
      &mut host,
    )
    .unwrap();
    let verified = eval(
      &registry,
      "crypt",
      &[text("secret"), hashed.clone()],
      &mut host,
    )
    .unwrap();
    assert_eq!(hashed, verified, "{algorithm} must verify its own hash");
    assert_ne!(
      eval(&registry, "crypt", &[text("wrong"), hashed], &mut host).unwrap(),
      verified,
      "{algorithm} must reject a wrong password"
    );
  }
}

#[test]
fn gen_salt_and_crypt_reject_invalid_input() {
  let registry = registry(PgCryptoPlugin, "pgcrypto");
  let mut host = LocalPluginCallCtx::default();

  assert!(eval(&registry, "gen_salt", &[text("nope")], &mut host).is_err());
  assert!(
    eval(
      &registry,
      "gen_salt",
      &[text("bf"), OwnedDatum::Int4(3)],
      &mut host
    )
    .is_err()
  );
  assert!(
    eval(
      &registry,
      "gen_salt",
      &[text("sha256crypt"), OwnedDatum::Int4(999)],
      &mut host
    )
    .is_err()
  );
  assert!(
    eval(
      &registry,
      "crypt",
      &[text("pw"), text("$9$unsupported")],
      &mut host
    )
    .is_err()
  );
}

#[test]
fn scalar_dispatch_validates_arity_without_panicking() {
  let plugin = PgCryptoPlugin;
  let mut host = LocalPluginCallCtx::default();
  for (idx, def) in plugin.func_li().iter().enumerate() {
    let Some(dispatch) = plugin.scalar_dispatch(idx) else {
      continue;
    };
    let result = match dispatch {
      PluginScalarDispatch::Ptr(func) => func(&[]),
      PluginScalarDispatch::Tagged(func, tag) => func(tag, &[]),
      PluginScalarDispatch::Host(func) => func(&[], &mut host),
      PluginScalarDispatch::Compute(func) => func(&[], &mut host),
    };
    let err = result.expect_err("empty argument list must be rejected");
    assert_eq!(err_sqlstate(&err), "42883", "{}", def.name);
  }
}

#[test]
fn gen_random_bytes_are_fresh() {
  let registry = registry(PgCryptoPlugin, "pgcrypto");
  let mut host = LocalPluginCallCtx::default();
  let first = eval(
    &registry,
    "gen_random_bytes",
    &[OwnedDatum::Int4(16)],
    &mut host,
  )
  .unwrap();
  let second = eval(
    &registry,
    "gen_random_bytes",
    &[OwnedDatum::Int4(16)],
    &mut host,
  )
  .unwrap();
  assert_ne!(first, second);
  assert_eq!(as_raw(first).len(), 16);
}

#[test]
fn slow_hash_cost_above_budget_is_rejected_immediately() {
  let registry = registry(PgCryptoPlugin, "pgcrypto");
  let mut host = LocalPluginCallCtx::default();

  let (crypt_rej_before, _) = pgcrypto_budget_reject_counts();
  assert_err(
    eval(
      &registry,
      "crypt",
      &[text("x"), text("$2a$31$abcdefghijklmnopqrstuu")],
      &mut host,
    ),
    "22023",
    "exceeds the per-core compute budget",
  );
  assert_err(
    eval(
      &registry,
      "crypt",
      &[text("x"), text("$6$rounds=999999999$abcdefghijklmnop$")],
      &mut host,
    ),
    "22023",
    "exceeds the per-core compute budget",
  );
  let (crypt_rej_after, _) = pgcrypto_budget_reject_counts();
  assert_eq!(
    crypt_rej_after,
    crypt_rej_before + 2,
    "both over-budget crypt calls must hit budget rejection"
  );

  // `gen_salt` reuses the same ceilings.
  assert_err(
    eval(
      &registry,
      "gen_salt",
      &[text("bf"), OwnedDatum::Int4(13)],
      &mut host,
    ),
    "22023",
    "Incorrect number of rounds",
  );
  assert_err(
    eval(
      &registry,
      "gen_salt",
      &[text("sha512crypt"), OwnedDatum::Int4(500_001)],
      &mut host,
    ),
    "22023",
    "Incorrect number of rounds",
  );
  let salt = eval(
    &registry,
    "gen_salt",
    &[text("bf"), OwnedDatum::Int4(12)],
    &mut host,
  )
  .unwrap();
  let OwnedDatum::Text(salt_text) = &salt else {
    panic!("expected text salt");
  };
  assert!(salt_text.starts_with("$2a$12$"));
  eval(
    &registry,
    "gen_salt",
    &[text("sha512crypt"), OwnedDatum::Int4(500_000)],
    &mut host,
  )
  .unwrap();
}

#[test]
fn node_plugin_cfg_overrides_the_default_ceiling() {
  let registry = registry(PgCryptoPlugin, "pgcrypto");
  let mut host = LocalPluginCallCtx::default().with_node_plugin_cfg(NodePluginCfg {
    pgcrypto: PgCryptoCfg::new(4, 500_000, 4 * 1024 * 1024),
  });
  assert_err(
    eval(
      &registry,
      "crypt",
      &[text("x"), text("$2a$05$abcdefghijklmnopqrstuu")],
      &mut host,
    ),
    "22023",
    "exceeds the per-core compute budget",
  );
  let mut host = LocalPluginCallCtx::default();
  eval(
    &registry,
    "crypt",
    &[text("x"), text("$2a$05$abcdefghijklmnopqrstuu")],
    &mut host,
  )
  .unwrap();
}

#[test]
fn crypt_rejects_round_counts_above_u32() {
  let registry = registry(PgCryptoPlugin, "pgcrypto");
  let mut host = LocalPluginCallCtx::default();

  for salt in [
    "$5$rounds=4294967296$abcdefghijklmnop$",
    "$6$rounds=4294967296$abcdefghijklmnop$",
    "$sha1$4294967296$abcdefgh$",
  ] {
    assert_err(
      eval(&registry, "crypt", &[text("x"), text(salt)], &mut host),
      "22023",
      "exceed the supported range",
    );
  }
}
