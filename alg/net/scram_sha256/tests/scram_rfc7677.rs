//! RFC 7677 test vectors, verifier round-trips, and standard SCRAM-SHA-256 checks.

use aok::{OK, Void};
use base64::prelude::{BASE64_STANDARD, Engine as _};
use scram_sha256::{
  ClientExchange, ClientFirstMessage, Gs2CbindFlag, SCRAM_DEFAULT_ITERATION, SCRAM_SHA_256,
  ScramError, ServerExchange, ServerFirstMessage, ServerSecret, random_nonce, random_salt,
};

const CLIENT_NONCE: &str = "rOprNGfwEbeRWgbNEkqO";
const SERVER_NONCE: &str = "%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0";
const SALT_BASE64: &str = "W22ZaJ0SNY7soEsUEjb6gQ==";
const CLIENT_FIRST: &str = "n,,n=user,r=rOprNGfwEbeRWgbNEkqO";
const SERVER_FIRST: &str = concat!(
  "r=rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0,",
  "s=W22ZaJ0SNY7soEsUEjb6gQ==,i=4096"
);
const CLIENT_FINAL: &str = concat!(
  "c=biws,r=rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0,",
  "p=dHzbZapWIk4jUhN+Ute9ytag9zjfMHgsqmmiz7AndVQ="
);
const SERVER_FINAL: &str = "v=6rriTRBi23WpRR/wtup+mMhUZUn/dB5nLTJRsjl95G4=";

fn vector_secret() -> aok::Result<ServerSecret> {
  let salt = BASE64_STANDARD.decode(SALT_BASE64)?;
  Ok(ServerSecret::from_password(
    b"pencil",
    &salt,
    SCRAM_DEFAULT_ITERATION,
  )?)
}

#[test]
fn rfc7677_vector() -> Void {
  let secret = vector_secret()?;
  assert_eq!(secret.salt_base64(), SALT_BASE64);

  let mut client = ClientExchange::with_nonce_text("user", "pencil", CLIENT_NONCE)?;
  assert_eq!(client.mechanism(), SCRAM_SHA_256);
  assert_eq!(client.username(), "user");
  assert_eq!(client.first(), CLIENT_FIRST);

  let mut server = ServerExchange::with_nonce_text(&secret, SERVER_NONCE)?;
  let server_first = server.client_first(CLIENT_FIRST)?;
  assert_eq!(server_first, SERVER_FIRST);

  let client_final = client.final_message(&server_first)?;
  assert_eq!(client_final, CLIENT_FINAL);

  let server_final = server.client_final(&client_final)?;
  assert_eq!(server_final, SERVER_FINAL);
  client.verify_server_final(&server_final)?;
  OK
}

#[test]
fn wrong_password_is_rejected() -> Void {
  let secret = vector_secret()?;
  let mut client = ClientExchange::with_nonce_text("user", "wrong", CLIENT_NONCE)?;
  let mut server = ServerExchange::with_nonce_text(&secret, SERVER_NONCE)?;
  let server_first = server.client_first(CLIENT_FIRST)?;
  let client_final = client.final_message(&server_first)?;
  assert!(matches!(
    server.client_final(&client_final),
    Err(ScramError::AuthFailed)
  ));
  OK
}

#[test]
fn random_handshake_round_trip() -> Void {
  let salt = random_salt()?;
  let secret = ServerSecret::from_password(b"correct horse", &salt, SCRAM_DEFAULT_ITERATION)?;
  let mut server = ServerExchange::random(&secret)?;
  let mut client = ClientExchange::new("alice", "correct horse")?;

  let client_first = client.first();
  let server_first = server.client_first(&client_first)?;
  let client_final = client.final_message(&server_first)?;
  let server_final = server.client_final(&client_final)?;
  client.verify_server_final(&server_final)?;
  OK
}

#[test]
fn verifier_round_trip() -> Void {
  let salt = random_salt()?;
  let secret = ServerSecret::from_password(b"secret", &salt, SCRAM_DEFAULT_ITERATION)?;
  let encoded = secret.encode();
  let parsed = ServerSecret::parse(&encoded)?;
  assert_eq!(parsed, secret);
  assert_eq!(parsed.iteration_count(), SCRAM_DEFAULT_ITERATION);
  let debug = format!("{parsed:?}");
  assert!(debug.contains("ServerSecret"));
  OK
}

#[test]
fn handshake_steps_are_ordered() -> Void {
  let secret = vector_secret()?;
  let mut server = ServerExchange::with_nonce_text(&secret, SERVER_NONCE)?;
  assert!(matches!(
    server.client_final(CLIENT_FINAL),
    Err(ScramError::BadState)
  ));

  let mut client = ClientExchange::with_nonce_text("user", "pencil", CLIENT_NONCE)?;
  assert!(matches!(
    client.verify_server_final(SERVER_FINAL),
    Err(ScramError::BadState)
  ));
  OK
}

#[test]
fn echoed_nonce_is_rejected() -> Void {
  let mut client = ClientExchange::with_nonce_text("user", "pencil", CLIENT_NONCE)?;
  let echoed = "r=rOprNGfwEbeRWgbNEkqO,s=W22ZaJ0SNY7soEsUEjb6gQ==,i=4096";
  assert!(matches!(
    client.final_message(echoed),
    Err(ScramError::NonceMismatch)
  ));
  OK
}

#[test]
fn saslprep_normalizes_password() -> Void {
  let salt = random_salt()?;
  // U+00AD is mapped to nothing by SASLprep, so both passwords are "IX".
  let secret = ServerSecret::from_password(b"IX", &salt, SCRAM_DEFAULT_ITERATION)?;
  let mut server = ServerExchange::random(&secret)?;
  let mut client = ClientExchange::with_nonce_text("alice", "I\u{00AD}X", CLIENT_NONCE)?;
  let client_first = client.first();
  let server_first = server.client_first(&client_first)?;
  let client_final = client.final_message(&server_first)?;
  let server_final = server.client_final(&client_final)?;
  client.verify_server_final(&server_final)?;
  OK
}

#[test]
fn non_utf8_and_prohibited_password_fallback() -> Void {
  let salt = random_salt()?;
  let raw = [0xff_u8, 0x00, 0x7f, b'a'];
  let secret = ServerSecret::from_password(&raw, &salt, SCRAM_DEFAULT_ITERATION)?;
  assert_eq!(ServerSecret::parse(&secret.encode())?, secret);
  OK
}

#[test]
fn mandatory_extension_is_rejected() -> Void {
  let mut client = ClientExchange::with_nonce_text("user", "pencil", CLIENT_NONCE)?;
  let server_first = concat!(
    "r=rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0,",
    "s=W22ZaJ0SNY7soEsUEjb6gQ==,i=4096,m=required"
  );
  assert!(matches!(
    client.final_message(server_first),
    Err(ScramError::BadMessage)
  ));
  OK
}

#[test]
fn server_error_is_surfaced() -> Void {
  let mut client = ClientExchange::with_nonce_text("user", "pencil", CLIENT_NONCE)?;
  let _ = client.final_message(SERVER_FIRST)?;
  assert!(matches!(
    client.verify_server_final("e=invalid-proof"),
    Err(ScramError::ServerError(msg)) if msg == "invalid-proof"
  ));
  // Further verification after an error is rejected.
  assert!(matches!(
    client.verify_server_final(SERVER_FINAL),
    Err(ScramError::BadState)
  ));
  OK
}

#[test]
fn malformed_input_is_rejected() -> Void {
  let secret = vector_secret()?;
  assert!(matches!(
    ServerSecret::parse("SCRAM-SHA-256$1000001:c2FsdA==$aa:bb"),
    Err(ScramError::BadIterationCount)
  ));
  assert!(matches!(
    ClientExchange::with_nonce_text("a\0b", "pencil", CLIENT_NONCE),
    Err(ScramError::BadMessage)
  ));
  assert!(matches!(
    ClientExchange::with_nonce_text("user", "pencil", ""),
    Err(ScramError::BadMessage)
  ));
  assert!(matches!(
    ServerExchange::with_nonce_text(&secret, ""),
    Err(ScramError::BadMessage)
  ));
  assert!(matches!(
    ServerSecret::parse("SCRAM-SHA-256$0:abc$aa:bb"),
    Err(ScramError::BadIterationCount)
  ));
  assert!(matches!(
    ServerSecret::parse("plaintext"),
    Err(ScramError::BadSecret)
  ));
  assert!(matches!(
    ClientFirstMessage::parse("n,,x=1"),
    Err(ScramError::BadMessage)
  ));
  assert!(matches!(
    ServerFirstMessage::parse("r=abc,s=@@,i=4096"),
    Err(ScramError::Base64)
  ));
  assert!(matches!(
    ServerFirstMessage::parse("r=abc,s=YWJj,i=0"),
    Err(ScramError::BadIterationCount)
  ));
  let nonce_a = random_nonce()?;
  let nonce_b = random_nonce()?;
  assert_ne!(nonce_a, nonce_b);
  let encoded = BASE64_STANDARD.encode(nonce_a);
  assert!(!encoded.is_empty() && encoded.is_ascii());

  let parsed_first = ClientFirstMessage::parse(CLIENT_FIRST)?;
  assert_eq!(parsed_first.gs2_flag(), Gs2CbindFlag::NotSupported);
  OK
}

#[test]
fn server_first_requires_rfc5802_attribute_order() -> Void {
  assert!(matches!(
    ServerFirstMessage::parse("s=W22ZaJ0SNY7soEsUEjb6gQ==,r=rOprNGfwEbeRWgbNEkqO,i=4096"),
    Err(ScramError::BadMessage)
  ));
  assert!(matches!(
    ServerFirstMessage::parse(SERVER_FIRST.replace("i=4096", "i=+4096").as_str()),
    Err(ScramError::BadIterationCount)
  ));
  assert!(matches!(
    ServerFirstMessage::parse(SERVER_FIRST.replace("i=4096", "i=04096").as_str()),
    Err(ScramError::BadIterationCount)
  ));
  let with_ext = format!("{SERVER_FIRST},x=ext");
  let parsed = ServerFirstMessage::parse(&with_ext)?;
  assert_eq!(parsed.nonce, format!("{CLIENT_NONCE}{SERVER_NONCE}"));
  assert_eq!(parsed.salt_base64, SALT_BASE64);
  assert_eq!(parsed.iteration_count, 4_096);
  OK
}

#[test]
fn handshake_state_is_closed() -> Void {
  let secret = vector_secret()?;
  let mut server = ServerExchange::with_nonce_text(&secret, SERVER_NONCE)?;
  let server_first = server.client_first(CLIENT_FIRST)?;
  assert!(matches!(
    server.client_first(CLIENT_FIRST),
    Err(ScramError::BadState)
  ));
  let client_final = {
    let mut client = ClientExchange::with_nonce_text("user", "pencil", CLIENT_NONCE)?;
    client.final_message(&server_first)?
  };
  let server_final = server.client_final(&client_final)?;
  assert_eq!(server_final, SERVER_FINAL);
  assert!(matches!(
    server.client_final(&client_final),
    Err(ScramError::BadState)
  ));
  OK
}

#[test]
fn client_final_accepts_server_extensions_and_prevents_reuse() -> Void {
  let secret = vector_secret()?;
  let mut client = ClientExchange::with_nonce_text("user", "pencil", CLIENT_NONCE)?;
  let mut server = ServerExchange::with_nonce_text(&secret, SERVER_NONCE)?;
  let server_first = server.client_first(CLIENT_FIRST)?;
  let client_final = client.final_message(&server_first)?;
  let server_final = server.client_final(&client_final)?;
  let with_ext = format!("{server_final},x=ext");
  client.verify_server_final(&with_ext)?;
  assert!(matches!(
    client.verify_server_final(&server_final),
    Err(ScramError::BadState)
  ));
  assert!(matches!(
    client.final_message(&server_first),
    Err(ScramError::BadState)
  ));
  OK
}
