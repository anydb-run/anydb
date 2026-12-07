use anydb_base::AuthCredential;
use anydb_oracle_proto::{
  AuthChallenge, AuthResponse, ControlRequest, Error, LOGON_SALT_LEN, LOGON_SESSION_KEY_LEN,
  LogonMode, OracleVerifier, TtcFrame, TtcMsgKind, entropy_fill, entropy_vec,
};

fn credential(secret: &[u8]) -> AuthCredential {
  AuthCredential::OracleVerifier(secret.to_vec())
}

#[test]
fn verifier_state_comes_from_the_oracle_credential() {
  let secret = [9_u8, 8, 7, 6];
  let verifier = OracleVerifier::new(LogonMode::O5, &credential(&secret)).expect("oracle verifier");
  assert_eq!(verifier.mode, LogonMode::O5);
  assert_eq!(verifier.salt.len(), LOGON_SALT_LEN);
  assert_eq!(verifier.session_key.len(), LOGON_SESSION_KEY_LEN);
  assert_eq!(verifier.secret, secret);

  let o7 = OracleVerifier::with_secret(LogonMode::O7, &secret).expect("explicit secret");
  assert_eq!(o7.mode.function().as_u8(), 119);
  assert_eq!(o7.secret, secret);
}

#[test]
fn non_oracle_credential_is_rejected() {
  assert!(matches!(
    OracleVerifier::new(LogonMode::O5, &AuthCredential::None),
    Err(Error::BadLogin(_))
  ));
  assert!(matches!(
    OracleVerifier::new(LogonMode::O7, &AuthCredential::MysqlNative([0_u8; 20])),
    Err(Error::BadLogin(_))
  ));
}

#[test]
fn o5logon_challenge_round_trip() {
  let verifier = OracleVerifier::with_secret(LogonMode::O5, b"stored-verifier").expect("verifier");
  let challenge = verifier.challenge();
  let mut wire = Vec::new();
  challenge.encode_into(&mut wire).expect("encode challenge");
  let (frame, consumed) = TtcFrame::decode(&wire).expect("frame");
  assert_eq!(frame.kind, TtcMsgKind::Function);
  let (decoded, inner) = AuthChallenge::decode(&wire).expect("decode challenge");
  assert_eq!(inner, consumed);
  assert_eq!(decoded, challenge);
  assert_eq!(decoded.mode, LogonMode::O5);
  assert_eq!(decoded.verifier, b"stored-verifier");
  assert_eq!(decoded.salt, verifier.salt.as_slice());
  assert_eq!(decoded.session_key, verifier.session_key.as_slice());
}

#[test]
fn o7logon_response_round_trip_and_extracts_tenant() {
  let verifier = OracleVerifier::with_secret(LogonMode::O7, b"stored-verifier").expect("verifier");
  let response = AuthResponse {
    mode: LogonMode::O7,
    user: "scott@acme",
    proof: b"encrypted-proof",
    session_key: &verifier.session_key,
  };
  let mut wire = Vec::new();
  response.encode_into(&mut wire).expect("encode response");
  let (decoded, consumed) = AuthResponse::decode(&wire).expect("decode response");
  assert_eq!(decoded, response);
  assert_eq!(consumed, wire.len());
  let login = decoded.user_at_tenant().expect("split login");
  assert_eq!(login.user, "scott");
  assert_eq!(login.tenant, Some("acme"));
  assert!(verifier.matches_session(&decoded));

  let mismatched = AuthResponse {
    mode: LogonMode::O5,
    session_key: b"another-key",
    ..response
  };
  assert!(!verifier.matches_session(&mismatched));

  let wrong_key = AuthResponse {
    mode: LogonMode::O7,
    session_key: b"short",
    ..response
  };
  assert!(!verifier.matches_session(&wrong_key));
}

#[test]
fn malformed_logon_frame_is_rejected() {
  let mut wrong = Vec::new();
  ControlRequest::Ping
    .encode_into(&mut wrong)
    .expect("encode ping");
  assert!(matches!(
    AuthChallenge::decode(&wrong),
    Err(Error::BadFunction(19))
  ));
  assert!(matches!(
    AuthResponse::decode(&wrong),
    Err(Error::BadFunction(19))
  ));

  let truncated = [0, 3, TtcMsgKind::Function.as_u8(), 115, 0];
  assert!(matches!(
    AuthChallenge::decode(&truncated),
    Err(Error::NeedBytes { .. })
  ));

  let mut bad_utf8 = Vec::new();
  let response = AuthResponse {
    mode: LogonMode::O5,
    user: "scott@acme",
    proof: b"p",
    session_key: b"k",
  };
  response.encode_into(&mut bad_utf8).expect("encode");
  let user_at = 6;
  bad_utf8[user_at] = 0xff;
  assert!(matches!(
    AuthResponse::decode(&bad_utf8),
    Err(Error::BadUtf8)
  ));
}

#[test]
fn entropy_helper_fills_caller_buffer() {
  let mut buf = [0_u8; 12];
  entropy_fill(&mut buf).expect("entropy");
  assert_eq!(entropy_vec(7).expect("entropy vec").len(), 7);
}
