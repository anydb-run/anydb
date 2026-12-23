//! Integration tests for the feature-gated `pgcrypto` and `uuid-ossp` plugins.

#![cfg(any(feature = "pgcrypto", feature = "uuid_ossp"))]

#[cfg(feature = "pgcrypto")]
use anydb_plugin::PgCryptoPlugin;
#[cfg(feature = "uuid_ossp")]
use anydb_plugin::{
  UuidOsspPlugin, clear_uuid_v1_db, clear_uuid_v1_scope, set_uuid_v1_max_scope_cnt,
  uuid_v1_scope_cnt,
};
#[cfg(feature = "pgcrypto")]
use anydb_plugin_core::PluginFuncHandler;
#[cfg(feature = "uuid_ossp")]
use anydb_plugin_core::PluginScope;
use anydb_plugin_core::{
  LocalPluginCallCtx, PgPlugin, PluginRegistry, Result, err_sqlstate,
  sqlstate::{SQLSTATE_FEATURE_NOT_SUPPORTED, SQLSTATE_INVALID_PARAMETER_VALUE},
};
use anydb_spi_type::OwnedDatum;
#[cfg(feature = "uuid_ossp")]
use anydb_spi_type::{DatabaseId, TenantId, UuidBytes};
#[cfg(feature = "uuid_ossp")]
use uuid::Uuid;

fn registry<P: PgPlugin + 'static>(plugin: P, name: &str) -> PluginRegistry {
  let mut registry = PluginRegistry::new();
  registry.register_builtin(&plugin);
  registry
    .install_builtin(name, None, None, false, false)
    .unwrap();
  registry
}

fn eval(
  registry: &PluginRegistry,
  name: &str,
  arg_li: &[OwnedDatum],
  host: &mut LocalPluginCallCtx<'_>,
) -> Result<OwnedDatum> {
  registry
    .resolve_func(name, arg_li.len())
    .expect("function is registered with this arity")
    .eval_scalar(arg_li, host)
}

fn text(value: &str) -> OwnedDatum {
  OwnedDatum::Text(value.into())
}

#[cfg(feature = "pgcrypto")]
fn raw(value: &[u8]) -> OwnedDatum {
  OwnedDatum::Bytea(value.to_vec().into())
}

#[cfg(feature = "pgcrypto")]
fn as_raw(datum: OwnedDatum) -> Vec<u8> {
  match datum {
    OwnedDatum::Bytea(value) => value.to_vec(),
    other => panic!("expected bytea, got {other:?}"),
  }
}

#[cfg(feature = "pgcrypto")]
fn hex(value: &[u8]) -> String {
  let mut out = String::with_capacity(value.len() * 2);
  for byte in value {
    out.push(char::from_digit(u32::from(byte >> 4), 16).unwrap());
    out.push(char::from_digit(u32::from(byte & 0x0f), 16).unwrap());
  }
  out
}

#[cfg(feature = "pgcrypto")]
#[test]
fn digest_accepts_text_then_bytea_and_known_vector() {
  let registry = registry(PgCryptoPlugin, "pgcrypto");
  let mut host = LocalPluginCallCtx::default();

  let sha256 = as_raw(
    eval(
      &registry,
      "digest",
      &[text("abc"), text("sha256")],
      &mut host,
    )
    .unwrap(),
  );
  assert_eq!(
    hex(&sha256),
    "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
  );

  let sha1 = as_raw(eval(&registry, "digest", &[text("abc"), text("sha1")], &mut host).unwrap());
  assert_eq!(hex(&sha1), "a9993e364706816aba3e25717850c26c9cd0d89d");

  let md5 = as_raw(eval(&registry, "digest", &[text("abc"), text("md5")], &mut host).unwrap());
  assert_eq!(hex(&md5), "900150983cd24fb0d6963f7d28e17f72");

  let bytea_digest = as_raw(
    eval(
      &registry,
      "digest",
      &[raw(&[1, 2, 3]), text("sha256")],
      &mut host,
    )
    .unwrap(),
  );
  assert_eq!(bytea_digest.len(), 32);
}

#[cfg(feature = "pgcrypto")]
#[test]
fn hmac_accepts_text_and_bytea_input() {
  let registry = registry(PgCryptoPlugin, "pgcrypto");
  let mut host = LocalPluginCallCtx::default();

  let from_text = as_raw(
    eval(
      &registry,
      "hmac",
      &[text("data"), text("key"), text("sha256")],
      &mut host,
    )
    .unwrap(),
  );
  let from_bytea = as_raw(
    eval(
      &registry,
      "hmac",
      &[raw(b"data"), raw(b"key"), text("sha256")],
      &mut host,
    )
    .unwrap(),
  );
  assert_eq!(from_text, from_bytea);
  assert_eq!(from_text.len(), 32);

  let sha1 = as_raw(
    eval(
      &registry,
      "hmac",
      &[raw(b"data"), raw(b"key"), text("sha1")],
      &mut host,
    )
    .unwrap(),
  );
  assert_eq!(sha1.len(), 20);
}

#[cfg(feature = "pgcrypto")]
#[test]
fn hmac_md5_matches_the_rfc_2202_vector() {
  let registry = registry(PgCryptoPlugin, "pgcrypto");
  let mut host = LocalPluginCallCtx::default();
  let value = as_raw(
    eval(
      &registry,
      "hmac",
      &[
        raw(b"The quick brown fox jumps over the lazy dog"),
        raw(b"key"),
        text("md5"),
      ],
      &mut host,
    )
    .unwrap(),
  );
  assert_eq!(hex(&value), "80070713463e7749b90c2dc24911e275");
}

#[cfg(feature = "pgcrypto")]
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

#[cfg(feature = "pgcrypto")]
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
  assert!(encoded.starts_with("$2b$06$"));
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

#[cfg(feature = "pgcrypto")]
type CryptCase<'a> = (&'a str, Option<i32>, &'a str);

#[cfg(feature = "pgcrypto")]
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

#[cfg(feature = "pgcrypto")]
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

#[cfg(feature = "pgcrypto")]
#[test]
fn pgp_round_trip_text_and_bytea_and_reject_tampering() {
  let registry = registry(PgCryptoPlugin, "pgcrypto");
  let mut host = LocalPluginCallCtx::default();

  let encrypted = eval(
    &registry,
    "pgp_sym_encrypt",
    &[text("hello pgcrypto"), text("pass")],
    &mut host,
  )
  .unwrap();
  let decrypted = eval(
    &registry,
    "pgp_sym_decrypt",
    &[encrypted.clone(), text("pass")],
    &mut host,
  )
  .unwrap();
  assert_eq!(decrypted, text("hello pgcrypto"));

  let mut blob = as_raw(encrypted);
  let last = blob.len() - 1;
  blob[last] ^= 0x01;
  assert!(
    eval(
      &registry,
      "pgp_sym_decrypt",
      &[raw(&blob), text("pass")],
      &mut host
    )
    .is_err()
  );

  let plain_raw = [0_u8, 1, 2, 250, 255];
  let encrypted_raw = eval(
    &registry,
    "pgp_sym_encrypt_bytea",
    &[raw(&plain_raw), text("pass")],
    &mut host,
  )
  .unwrap();
  let decrypted_raw = eval(
    &registry,
    "pgp_sym_decrypt_bytea",
    &[encrypted_raw, text("pass")],
    &mut host,
  )
  .unwrap();
  assert_eq!(as_raw(decrypted_raw), plain_raw);
  assert!(
    eval(
      &registry,
      "pgp_sym_decrypt",
      &[raw(&blob), text("wrong-pass")],
      &mut host
    )
    .is_err()
  );
}

#[cfg(feature = "pgcrypto")]
#[test]
fn pgp_rejects_options_without_implemented_semantics() {
  let registry = registry(PgCryptoPlugin, "pgcrypto");
  let mut host = LocalPluginCallCtx::default();
  for option in [
    "cipher-algo=aes256",
    "s2k-mode=3",
    "s2k-count=1024",
    "s2k-digest-algo=sha256",
    "compress-algo=1",
    "disable-mdc=1",
    "armor=1",
    "session-key=1",
    "convert-crlf=1",
  ] {
    let Err(err) = eval(
      &registry,
      "pgp_sym_encrypt",
      &[text("x"), text("pass"), text(option)],
      &mut host,
    ) else {
      panic!("{option} was silently accepted");
    };
    assert_eq!(
      err_sqlstate(&err), SQLSTATE_FEATURE_NOT_SUPPORTED,
      "{option} reported {}",
      err_sqlstate(&err)
    );
  }

  let Err(err) = eval(
    &registry,
    "pgp_sym_encrypt",
    &[text("x"), text("pass"), text("unknown-option=1")],
    &mut host,
  ) else {
    panic!("unknown option was accepted");
  };
  assert_eq!(err_sqlstate(&err), SQLSTATE_INVALID_PARAMETER_VALUE);

  let Err(err) = eval(
    &registry,
    "pgp_sym_encrypt",
    &[text("x"), text("pass"), text("cipher-algo=rot13")],
    &mut host,
  ) else {
    panic!("invalid cipher-algo was accepted");
  };
  assert_eq!(err_sqlstate(&err), SQLSTATE_INVALID_PARAMETER_VALUE);
}

#[cfg(feature = "pgcrypto")]
#[test]
fn handler_validates_arity_without_panicking() {
  let plugin = PgCryptoPlugin;
  let mut host = LocalPluginCallCtx::default();
  for name in ["digest", "crypt", "gen_random_bytes"] {
    let func_li = plugin.spec().func_li;
    let def = func_li
      .iter()
      .find(|def| def.name == name)
      .expect("function registered");
    let PluginFuncHandler::ScalarPtr(handler) = def.handler else {
      panic!("{name} must use a bare function pointer");
    };
    assert!(handler(&[], &mut host).is_err(), "{name} accepted no args");
  }
}

#[cfg(feature = "uuid_ossp")]
#[test]
fn uuid_v1_and_v1mc_are_rfc4122_version_1() {
  let registry = registry(UuidOsspPlugin, "uuid-ossp");
  let mut host = LocalPluginCallCtx::default();

  let first = eval(&registry, "uuid_generate_v1", &[], &mut host).unwrap();
  let second = eval(&registry, "uuid_generate_v1", &[], &mut host).unwrap();
  let OwnedDatum::Uuid(first) = first else {
    panic!("expected uuid");
  };
  let OwnedDatum::Uuid(second) = second else {
    panic!("expected uuid");
  };
  let first = Uuid::from_bytes(*first.as_bytes());
  let second = Uuid::from_bytes(*second.as_bytes());
  assert_eq!(first.get_version_num(), 1);
  assert_eq!(second.get_version_num(), 1);
  assert_eq!(first.get_variant(), uuid::Variant::RFC4122);
  assert_ne!(first, second);
  assert_eq!(first.as_bytes()[10] & 0x01, 0x01);

  let timestamp = |uuid: &Uuid| -> u64 {
    let raw = uuid.as_bytes();
    let time_low = u32::from_be_bytes([raw[0], raw[1], raw[2], raw[3]]);
    let time_mid = u32::from(u16::from_be_bytes([raw[4], raw[5]]));
    let time_hi = u32::from(u16::from_be_bytes([raw[6], raw[7]]) & 0x0fff);
    (u64::from(time_hi) << 48) | (u64::from(time_mid) << 32) | u64::from(time_low)
  };
  assert!(
    timestamp(&second) > timestamp(&first),
    "first={} second={}",
    timestamp(&first),
    timestamp(&second)
  );

  let mc = eval(&registry, "uuid_generate_v1mc", &[], &mut host).unwrap();
  let OwnedDatum::Uuid(mc) = mc else {
    panic!("expected uuid");
  };
  let mc = Uuid::from_bytes(*mc.as_bytes());
  assert_eq!(mc.get_version_num(), 1);
  assert_eq!(mc.as_bytes()[10] & 0x03, 0x03);
}

#[cfg(feature = "uuid_ossp")]
#[test]
fn uuid_v3_and_v5_match_rfc4122() {
  let registry = registry(UuidOsspPlugin, "uuid-ossp");
  let mut host = LocalPluginCallCtx::default();

  let v3 = eval(
    &registry,
    "uuid_generate_v3",
    &[
      OwnedDatum::Uuid(UuidBytes::new(*Uuid::NAMESPACE_DNS.as_bytes())),
      text("www.example.com"),
    ],
    &mut host,
  )
  .unwrap();
  assert_eq!(
    v3,
    OwnedDatum::Uuid(UuidBytes::new(
      *Uuid::parse_str("5df41881-3aed-3515-88a7-2f4a814cf09e")
        .unwrap()
        .as_bytes()
    ))
  );

  let v5 = eval(
    &registry,
    "uuid_generate_v5",
    &[
      OwnedDatum::Uuid(UuidBytes::new(*Uuid::NAMESPACE_DNS.as_bytes())),
      text("example.com"),
    ],
    &mut host,
  )
  .unwrap();
  assert_eq!(
    v5,
    OwnedDatum::Uuid(UuidBytes::new(
      *Uuid::parse_str("cfbff0d1-9375-5685-968c-48ce8b15ae17")
        .unwrap()
        .as_bytes()
    ))
  );
}

#[cfg(feature = "pgcrypto")]
#[test]
fn gen_random_uuid_is_version_4() {
  let registry = registry(PgCryptoPlugin, "pgcrypto");
  let mut host = LocalPluginCallCtx::default();
  let value = eval(&registry, "gen_random_uuid", &[], &mut host).unwrap();
  let OwnedDatum::Uuid(value) = value else {
    panic!("expected uuid");
  };
  assert_eq!(Uuid::from_bytes(*value.as_bytes()).get_version_num(), 4);
}

#[cfg(all(feature = "pgcrypto", feature = "uuid_ossp"))]
#[test]
fn uuid_and_pgcrypto_plugin_are_usable_together() {
  let mut registry = PluginRegistry::new();
  registry.register_builtin(&PgCryptoPlugin);
  registry.register_builtin(&UuidOsspPlugin);
  registry
    .install_builtin("pgcrypto", None, None, false, false)
    .unwrap();
  registry
    .install_builtin("uuid-ossp", None, None, false, false)
    .unwrap();
  let _host = LocalPluginCallCtx::default();
  assert!(registry.resolve_func("digest", 2).is_some());
  assert!(registry.resolve_func("uuid_generate_v5", 2).is_some());
}

#[cfg(feature = "uuid_ossp")]
#[test]
fn uuid_v1_clock_state_is_isolated_per_scope_and_bounded() {
  let mut registry = PluginRegistry::new();
  registry.register_builtin(&UuidOsspPlugin);
  let scope_a = PluginScope::with_gen(TenantId::new(101).unwrap(), DatabaseId::new(1), 1);
  let scope_b = PluginScope::with_gen(TenantId::new(102).unwrap(), DatabaseId::new(1), 1);
  let scope_a_rebuilt = PluginScope::with_gen(TenantId::new(101).unwrap(), DatabaseId::new(1), 2);
  clear_uuid_v1_db(TenantId::new(101).unwrap(), DatabaseId::new(1));
  clear_uuid_v1_scope(scope_b);

  for scope in [scope_a, scope_b, scope_a_rebuilt] {
    registry
      .install_builtin_in(scope, "uuid-ossp", Default::default(), None)
      .expect("install uuid-ossp");
  }

  let mut host_a = LocalPluginCallCtx::default().with_scope(scope_a);
  let mut host_b = LocalPluginCallCtx::default().with_scope(scope_b);
  let mut host_rebuilt = LocalPluginCallCtx::default().with_scope(scope_a_rebuilt);

  let extract = |res: OwnedDatum| -> (u16, [u8; 6]) {
    let OwnedDatum::Uuid(id) = res else {
      panic!("expected uuid");
    };
    let bytes = id.as_bytes();
    let seq = (u16::from(bytes[8] & 0x3f) << 8) | u16::from(bytes[9]);
    let mut node = [0_u8; 6];
    node.copy_from_slice(&bytes[10..16]);
    (seq, node)
  };

  let (seq_a0, node_a0) = extract(
    registry
      .resolve_func_in(scope_a, "uuid_generate_v1", 0)
      .unwrap()
      .eval_scalar(&[], &mut host_a)
      .unwrap(),
  );
  let (seq_b0, node_b0) = extract(
    registry
      .resolve_func_in(scope_b, "uuid_generate_v1", 0)
      .unwrap()
      .eval_scalar(&[], &mut host_b)
      .unwrap(),
  );
  let (_seq_r0, node_r0) = extract(
    registry
      .resolve_func_in(scope_a_rebuilt, "uuid_generate_v1", 0)
      .unwrap()
      .eval_scalar(&[], &mut host_rebuilt)
      .unwrap(),
  );

  // Distinct random nodes across orgs and database generations.
  assert_ne!(node_a0, node_b0);
  assert_ne!(node_a0, node_r0);

  // Hammer org A in a tight loop: org B's node and clock sequence must stay untouched.
  for _ in 0..200 {
    let (_seq, node) = extract(
      registry
        .resolve_func_in(scope_a, "uuid_generate_v1", 0)
        .unwrap()
        .eval_scalar(&[], &mut host_a)
        .unwrap(),
    );
    assert_eq!(node, node_a0);
  }
  let (seq_b1, node_b1) = extract(
    registry
      .resolve_func_in(scope_b, "uuid_generate_v1", 0)
      .unwrap()
      .eval_scalar(&[], &mut host_b)
      .unwrap(),
  );
  assert_eq!(node_b1, node_b0);
  assert!(
    seq_b1 == seq_b0 || seq_b1 == ((seq_b0.wrapping_add(1)) & 0x3fff),
    "org A churn must not advance org B clock_seq (seq_a0={seq_a0}, seq_b0={seq_b0}, seq_b1={seq_b1})"
  );

  // Drop extension with host clears scope V1_STATE.
  let before_drop = uuid_v1_scope_cnt();
  registry
    .drop_extension_cascade_in(scope_b, "uuid-ossp", false, Some(&mut host_b), false)
    .expect("drop uuid-ossp");
  assert!(uuid_v1_scope_cnt() < before_drop);

  // High-frequency switching across 200 scopes respects cap.
  set_uuid_v1_max_scope_cnt(16);
  let v1_fn = registry
    .resolve_func_in(scope_a, "uuid_generate_v1", 0)
    .expect("uuid_generate_v1 registered");
  for idx in 1_u64..=200 {
    let sc = PluginScope::with_gen(TenantId::new(200 + idx).unwrap(), DatabaseId::new(1), idx);
    let mut host = LocalPluginCallCtx::default().with_scope(sc);
    let _ = v1_fn.eval_scalar(&[], &mut host).unwrap();
    assert!(uuid_v1_scope_cnt() <= 16);
  }
  set_uuid_v1_max_scope_cnt(512);
  clear_uuid_v1_db(TenantId::new(101).unwrap(), DatabaseId::new(1));
}
