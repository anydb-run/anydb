//! SCRAM-SHA-256-PLUS channel binding, username escaping, and tampering edge cases.

use aok::{OK, Void};
use scram_sha256::{
  ChannelBinding, ClientExchange, ClientFinalMessage, ClientFirstMessage, Gs2CbindFlag,
  SCRAM_DEFAULT_ITERATION, SCRAM_MAX_CLIENT_FIRST_BARE_LEN, SCRAM_MAX_NONCE_LEN,
  SCRAM_MAX_SIDE_NONCE_LEN, SCRAM_MAX_USERNAME_LEN, SCRAM_MIN_ITERATION, SCRAM_RAW_NONCE_LEN,
  SCRAM_SHA_256, SCRAM_SHA_256_PLUS, ScramError, ServerExchange, ServerFirstMessage, ServerSecret,
  random_salt,
};

#[test]
fn plus_handshake_tls_server_end_point_succeeds() -> Void {
  let salt = random_salt()?;
  let secret = ServerSecret::from_password(b"hunter2", &salt, SCRAM_DEFAULT_ITERATION)?;
  let cb_data = [0x9a_u8; 32];

  let mut server =
    ServerExchange::random(&secret)?.with_channel_binding("tls-server-end-point", &cb_data)?;
  let mut client = ClientExchange::with_binding(
    "alice",
    "hunter2",
    ChannelBinding::tls_server_end_point(&cb_data),
  )?;
  assert_eq!(client.mechanism(), SCRAM_SHA_256_PLUS);

  let client_first = client.first();
  assert!(client_first.starts_with("p=tls-server-end-point,,n=alice,r="));
  let parsed = ClientFirstMessage::parse(&client_first)?;
  assert_eq!(
    parsed.gs2_flag(),
    Gs2CbindFlag::Required("tls-server-end-point")
  );

  let server_first = server.client_first(&client_first)?;
  let client_final = client.final_message(&server_first)?;
  let server_final = server.client_final(&client_final)?;
  client.verify_server_final(&server_final)?;
  OK
}

#[test]
fn plus_handshake_with_fixed_raw_nonces_and_tls_exporter() -> Void {
  let salt = b"0123456789abcdef";
  let secret = ServerSecret::from_password(b"secret", salt, SCRAM_DEFAULT_ITERATION)?;
  let cb_data = [0x33_u8; 32];
  let client_nonce = [1_u8; SCRAM_RAW_NONCE_LEN];
  let server_nonce = [2_u8; SCRAM_RAW_NONCE_LEN];

  let mut server = ServerExchange::new(&secret, server_nonce)
    .with_optional_channel_binding("tls-exporter", &cb_data)?;
  let mut client = ClientExchange::with_nonce_binding(
    "bob",
    "secret",
    client_nonce,
    ChannelBinding::tls_exporter(&cb_data),
  )?;
  assert_eq!(client.mechanism(), SCRAM_SHA_256_PLUS);

  let client_first = client.first();
  let server_first = server.client_first(&client_first)?;
  let client_final = client.final_message(&server_first)?;
  let server_final = server.client_final(&client_final)?;
  client.verify_server_final(&server_final)?;
  OK
}

#[test]
fn optional_channel_binding_allows_n_but_rejects_downgrade_y() -> Void {
  let salt = b"0123456789abcdef";
  let secret = ServerSecret::from_password(b"secret", salt, SCRAM_DEFAULT_ITERATION)?;
  let cb_data = [0x55_u8; 32];

  // Client without channel binding (`n,,`) succeeds against optional server.
  let mut server_n =
    ServerExchange::random(&secret)?.with_optional_channel_binding("tls-unique", &cb_data)?;
  let mut client_n = ClientExchange::new("alice", "secret")?;
  assert_eq!(client_n.mechanism(), SCRAM_SHA_256);
  let sf = server_n.client_first(&client_n.first())?;
  let cf = client_n.final_message(&sf)?;
  let sfin = server_n.client_final(&cf)?;
  client_n.verify_server_final(&sfin)?;

  // Client sending `y,,` (thinks server lacks `-PLUS`) is rejected as a downgrade.
  let mut server_y =
    ServerExchange::random(&secret)?.with_optional_channel_binding("tls-unique", &cb_data)?;
  let client_y = ClientExchange::with_binding("alice", "secret", ChannelBinding::Available)?;
  assert_eq!(client_y.mechanism(), SCRAM_SHA_256);
  assert!(matches!(
    server_y.client_first(&client_y.first()),
    Err(ScramError::ChannelBinding)
  ));
  OK
}

#[test]
fn channel_binding_mismatch_and_invalid_inputs_are_rejected() -> Void {
  let salt = b"0123456789abcdef";
  let secret = ServerSecret::from_password(b"secret", salt, SCRAM_DEFAULT_ITERATION)?;

  // Invalid channel binding name or empty payload.
  assert!(matches!(
    ClientExchange::with_binding(
      "alice",
      "secret",
      ChannelBinding::Required {
        name: "bad,name",
        data: b"abc",
      }
    ),
    Err(ScramError::ChannelBinding)
  ));
  assert!(matches!(
    ClientExchange::with_binding("alice", "secret", ChannelBinding::tls_server_end_point(&[])),
    Err(ScramError::ChannelBinding)
  ));
  assert!(matches!(
    ServerExchange::random(&secret)?.with_channel_binding("tls-server-end-point", &[]),
    Err(ScramError::ChannelBinding)
  ));

  // Client sends `p=` to a server without channel binding.
  let mut server_plain = ServerExchange::random(&secret)?;
  let client_plus = ClientExchange::with_binding(
    "alice",
    "secret",
    ChannelBinding::tls_server_end_point(b"cert-hash"),
  )?;
  assert!(matches!(
    server_plain.client_first(&client_plus.first()),
    Err(ScramError::ChannelBinding)
  ));

  // Client sends `n,,` to a server requiring `-PLUS`.
  let mut server_plus_req =
    ServerExchange::random(&secret)?.with_channel_binding("tls-server-end-point", b"cert-hash")?;
  let client_plain = ClientExchange::new("alice", "secret")?;
  assert!(matches!(
    server_plus_req.client_first(&client_plain.first()),
    Err(ScramError::ChannelBinding)
  ));

  // Client and server have mismatched channel binding payloads.
  let mut server_a = ServerExchange::random(&secret)?
    .with_channel_binding("tls-server-end-point", b"server-cert-a")?;
  let mut client_b = ClientExchange::with_binding(
    "alice",
    "secret",
    ChannelBinding::tls_server_end_point(b"server-cert-b"),
  )?;
  let sf = server_a.client_first(&client_b.first())?;
  let cf = client_b.final_message(&sf)?;
  assert!(matches!(
    server_a.client_final(&cf),
    Err(ScramError::ChannelBinding)
  ));
  // Handshake is burned after channel binding failure.
  assert!(matches!(
    server_a.client_final(&cf),
    Err(ScramError::BadState)
  ));
  OK
}

#[test]
fn username_escaping_and_empty_pg_username() -> Void {
  let salt = b"0123456789abcdef";
  let secret = ServerSecret::from_password(b"pw", salt, SCRAM_DEFAULT_ITERATION)?;

  let mut server = ServerExchange::random(&secret)?;
  let mut client = ClientExchange::with_nonce_text("a=b,c", "pw", "nonce123")?;
  let first = client.first();
  assert_eq!(first, "n,,n=a=3Db=2Cc,r=nonce123");
  let parsed = ClientFirstMessage::parse(&first)?;
  assert_eq!(parsed.username, "a=3Db=2Cc");

  let sf = server.client_first(&first)?;
  let cf = client.final_message(&sf)?;
  let sfin = server.client_final(&cf)?;
  client.verify_server_final(&sfin)?;

  // PostgreSQL clients may send empty `n=` in client-first-message.
  let pg_first = ClientFirstMessage::parse("n,,n=,r=pgnonce")?;
  assert_eq!(pg_first.username, "");

  // Unescaped `=` in saslname is rejected.
  assert!(matches!(
    ClientFirstMessage::parse("n,,n=bad=user,r=pgnonce"),
    Err(ScramError::BadMessage)
  ));
  assert!(matches!(
    ClientFirstMessage::parse("n,,n=bad=2F,r=pgnonce"),
    Err(ScramError::BadMessage)
  ));
  OK
}

#[test]
fn tampered_proof_and_server_signature_are_rejected() -> Void {
  let salt = b"0123456789abcdef";
  let secret = ServerSecret::from_password(b"pw", salt, SCRAM_DEFAULT_ITERATION)?;
  let mut server = ServerExchange::with_nonce_text(&secret, "srv")?;
  let mut client = ClientExchange::with_nonce_text("user", "pw", "cli")?;

  let sf = server.client_first(&client.first())?;
  let cf = client.final_message(&sf)?;
  let parsed_cf = ClientFinalMessage::parse(&cf)?;
  assert_eq!(parsed_cf.nonce, "clisrv");

  let mut tampered_cf = cf.clone();
  let Some(last) = tampered_cf.pop() else {
    return Err(aok::anyhow!("non-empty client-final"));
  };
  tampered_cf.push(if last == 'A' { 'B' } else { 'A' });
  assert!(matches!(
    server.client_final(&tampered_cf),
    Err(ScramError::AuthFailed | ScramError::Base64)
  ));

  let mut server2 = ServerExchange::with_nonce_text(&secret, "srv")?;
  let mut client2 = ClientExchange::with_nonce_text("user", "pw", "cli")?;
  let sf2 = server2.client_first(&client2.first())?;
  let cf2 = client2.final_message(&sf2)?;
  let sfin2 = server2.client_final(&cf2)?;
  let tampered_sfin = format!("v=AAAA{}", &sfin2[6..]);
  assert!(matches!(
    client2.verify_server_final(&tampered_sfin),
    Err(ScramError::AuthFailed | ScramError::Base64)
  ));
  OK
}

#[test]
fn max_side_nonce_round_trip_and_limits() -> Void {
  let salt = b"0123456789abcdef";
  let secret = ServerSecret::from_password(b"pw", salt, SCRAM_DEFAULT_ITERATION)?;
  let max_client_nonce = "c".repeat(SCRAM_MAX_SIDE_NONCE_LEN);
  let max_server_nonce = "s".repeat(SCRAM_MAX_SIDE_NONCE_LEN);

  // Max-length client nonce + max-length server nonce reaches SCRAM_MAX_NONCE_LEN and succeeds.
  let mut server = ServerExchange::with_nonce_text(&secret, &max_server_nonce)?;
  let mut client = ClientExchange::with_nonce_text("alice", "pw", &max_client_nonce)?;
  let cf1 = client.first();
  let sf = server.client_first(&cf1)?;
  let parsed_sf = ServerFirstMessage::parse(&sf)?;
  assert_eq!(parsed_sf.nonce.len(), SCRAM_MAX_NONCE_LEN);
  let cf2 = client.final_message(&sf)?;
  let parsed_cf2 = ClientFinalMessage::parse(&cf2)?;
  assert_eq!(parsed_cf2.nonce.len(), SCRAM_MAX_NONCE_LEN);
  let sfin = server.client_final(&cf2)?;
  client.verify_server_final(&sfin)?;

  // Max-length client nonce + random server nonce also succeeds.
  let mut server_rand = ServerExchange::random(&secret)?;
  let mut client_rand = ClientExchange::with_nonce_text("alice", "pw", &max_client_nonce)?;
  let sf_rand = server_rand.client_first(&client_rand.first())?;
  let cf_rand = client_rand.final_message(&sf_rand)?;
  let sfin_rand = server_rand.client_final(&cf_rand)?;
  client_rand.verify_server_final(&sfin_rand)?;

  // Over-limit single-side nonce is rejected.
  let too_long = "n".repeat(SCRAM_MAX_SIDE_NONCE_LEN + 1);
  assert!(matches!(
    ClientExchange::with_nonce_text("alice", "pw", &too_long),
    Err(ScramError::BadMessage)
  ));
  assert!(matches!(
    ServerExchange::with_nonce_text(&secret, &too_long),
    Err(ScramError::BadMessage)
  ));
  assert!(matches!(
    ClientFirstMessage::parse(&format!("n,,n=alice,r={too_long}")),
    Err(ScramError::BadMessage)
  ));
  OK
}

#[test]
fn init_client_final_preserves_init_state() -> Void {
  let salt = b"0123456789abcdef";
  let secret = ServerSecret::from_password(b"pw", salt, SCRAM_DEFAULT_ITERATION)?;
  let mut server = ServerExchange::with_nonce_text(&secret, "srv")?;

  // Calling client_final in Init state returns BadState without burning Init.
  assert!(matches!(
    server.client_final("garbage"),
    Err(ScramError::BadState)
  ));

  let mut client = ClientExchange::with_nonce_text("alice", "pw", "cli")?;
  let sf = server.client_first(&client.first())?;
  let cf = client.final_message(&sf)?;
  let sfin = server.client_final(&cf)?;
  client.verify_server_final(&sfin)?;
  OK
}

#[test]
fn weak_iteration_oversized_username_and_unsafe_server_error_rejected() -> Void {
  let salt = b"0123456789abcdef";
  assert!(matches!(
    ServerSecret::from_password(b"pw", salt, SCRAM_MIN_ITERATION - 1),
    Err(ScramError::BadIterationCount)
  ));
  assert!(matches!(
    ServerFirstMessage::parse("r=abc,s=YWJj,i=1"),
    Err(ScramError::BadIterationCount)
  ));
  assert!(matches!(
    ServerFirstMessage::parse("r=abc,s=YWJj,i=4095"),
    Err(ScramError::BadIterationCount)
  ));
  assert!(matches!(
    ServerSecret::parse("SCRAM-SHA-256$4095:YWJj$aa:bb"),
    Err(ScramError::BadIterationCount)
  ));

  let long_user = "u".repeat(SCRAM_MAX_USERNAME_LEN + 1);
  assert!(matches!(
    ClientExchange::with_nonce_text(&long_user, "pw", "cli"),
    Err(ScramError::BadMessage)
  ));
  assert!(matches!(
    ClientFirstMessage::parse(&format!("n,,n={long_user},r=cli")),
    Err(ScramError::BadMessage)
  ));
  let long_ext = "x=".to_owned() + &"a".repeat(SCRAM_MAX_CLIENT_FIRST_BARE_LEN);
  assert!(matches!(
    ClientFirstMessage::parse(&format!("n,,n=alice,r=cli,{long_ext}")),
    Err(ScramError::BadMessage)
  ));

  let secret = ServerSecret::from_password(b"pencil", salt, SCRAM_DEFAULT_ITERATION)?;
  let mut server = ServerExchange::with_nonce_text(&secret, "srv")?;
  for bad_err in [
    "e=bad\r\nforged",
    "e=bad\0forged",
    "e=bad forged",
    "e=bad\u{007f}err",
    "e=非ascii",
  ] {
    let mut client = ClientExchange::with_nonce_text("alice", "pencil", "cli")?;
    let sf = server.client_first(&client.first())?;
    let _ = client.final_message(&sf)?;
    assert!(matches!(
      client.verify_server_final(bad_err),
      Err(ScramError::BadMessage)
    ));
    server = ServerExchange::with_nonce_text(&secret, "srv")?;
  }
  OK
}
