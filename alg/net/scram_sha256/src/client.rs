//! Client-side SCRAM-SHA-256 and SCRAM-SHA-256-PLUS state machine.

use core::fmt;
use std::borrow::Cow;

use super::{
  ChannelBinding, SCRAM_KEY_LEN, SCRAM_MAX_CLIENT_FIRST_BARE_LEN, SCRAM_MAX_SALT_LEN,
  SCRAM_MAX_USERNAME_LEN, SCRAM_RAW_NONCE_LEN, SCRAM_SHA_256, SCRAM_SHA_256_PLUS, ScramError,
  ScramResult, ServerFirstMessage,
  crypto::{
    base64_decode_array, base64_encode, base64_encode_into, ct_eq, hmac_sha256_parts,
    pbkdf2_sha256, prepared_password, random_nonce, sha256, valid_cb_name, valid_side_nonce,
    wipe_bytes,
  },
  message::{self, encode_channel_binding_payload},
};

/// Base64 of `n,,` GS2 header.
const NO_CHANNEL_BINDING_B64: &str = "biws";
/// Base64 of `y,,` GS2 header.
const AVAILABLE_CHANNEL_BINDING_B64: &str = "eSws";

/// Client side of one `SCRAM-SHA-256` or `SCRAM-SHA-256-PLUS` handshake.
pub struct ClientExchange {
  username: String,
  password: Vec<u8>,
  nonce: String,
  gs2_header: String,
  channel_binding_b64: String,
  client_first_bare: String,
  mechanism: &'static str,
  used_final: bool,
  expected_server_signature: Option<[u8; SCRAM_KEY_LEN]>,
}

impl Drop for ClientExchange {
  fn drop(&mut self) {
    wipe_bytes(&mut self.password);
    if let Some(sig) = &mut self.expected_server_signature {
      wipe_bytes(sig);
    }
  }
}

impl ClientExchange {
  /// Starts a handshake without channel binding using a random client nonce.
  pub fn new(username: &str, password: &str) -> ScramResult<Self> {
    Self::with_binding(username, password, ChannelBinding::None)
  }

  /// Starts a handshake without channel binding using a caller-supplied raw nonce.
  pub fn with_nonce(
    username: &str,
    password: &str,
    nonce: [u8; SCRAM_RAW_NONCE_LEN],
  ) -> ScramResult<Self> {
    Self::with_nonce_binding(username, password, nonce, ChannelBinding::None)
  }

  /// Starts a handshake without channel binding using a caller-supplied nonce text.
  pub fn with_nonce_text(username: &str, password: &str, nonce: &str) -> ScramResult<Self> {
    Self::with_nonce_text_binding(username, password, nonce, ChannelBinding::None)
  }

  /// Starts a handshake with channel binding settings and a random client nonce.
  pub fn with_binding(
    username: &str,
    password: &str,
    binding: ChannelBinding<'_>,
  ) -> ScramResult<Self> {
    let nonce = base64_encode(random_nonce()?);
    Self::with_nonce_text_binding(username, password, &nonce, binding)
  }

  /// Starts a handshake with channel binding settings and a caller-supplied raw nonce.
  pub fn with_nonce_binding(
    username: &str,
    password: &str,
    nonce: [u8; SCRAM_RAW_NONCE_LEN],
    binding: ChannelBinding<'_>,
  ) -> ScramResult<Self> {
    let nonce = base64_encode(nonce);
    Self::with_nonce_text_binding(username, password, &nonce, binding)
  }

  /// Starts a handshake with channel binding settings and a caller-supplied nonce text.
  pub fn with_nonce_text_binding(
    username: &str,
    password: &str,
    nonce: &str,
    binding: ChannelBinding<'_>,
  ) -> ScramResult<Self> {
    if !valid_side_nonce(nonce) || username.chars().any(char::is_control) {
      return Err(ScramError::BadMessage);
    }

    let (gs2_header, channel_binding_b64, mechanism) = match binding {
      ChannelBinding::None => (
        String::from("n,,"),
        String::from(NO_CHANNEL_BINDING_B64),
        SCRAM_SHA_256,
      ),
      ChannelBinding::Available => (
        String::from("y,,"),
        String::from(AVAILABLE_CHANNEL_BINDING_B64),
        SCRAM_SHA_256,
      ),
      ChannelBinding::Required { name, data } => {
        if !valid_cb_name(name) || data.is_empty() {
          return Err(ScramError::ChannelBinding);
        }
        let mut header = String::with_capacity(4 + name.len());
        header.push_str("p=");
        header.push_str(name);
        header.push_str(",,");
        (
          header,
          encode_channel_binding_payload(name, data),
          SCRAM_SHA_256_PLUS,
        )
      }
    };

    let mut client_first_bare = String::with_capacity(8 + username.len() + nonce.len());
    client_first_bare.push_str("n=");
    escape_username(username, &mut client_first_bare);
    let escaped_len = client_first_bare.len() - 2;
    client_first_bare.push_str(",r=");
    client_first_bare.push_str(nonce);
    if escaped_len > SCRAM_MAX_USERNAME_LEN
      || client_first_bare.len() > SCRAM_MAX_CLIENT_FIRST_BARE_LEN
    {
      return Err(ScramError::BadMessage);
    }

    Ok(Self {
      username: username.to_owned(),
      password: password.as_bytes().to_vec(),
      nonce: nonce.to_owned(),
      gs2_header,
      channel_binding_b64,
      client_first_bare,
      mechanism,
      used_final: false,
      expected_server_signature: None,
    })
  }

  /// SASL mechanism name matching the configured channel binding (`SCRAM-SHA-256` or `SCRAM-SHA-256-PLUS`).
  #[inline]
  #[must_use]
  pub fn mechanism(&self) -> &'static str {
    self.mechanism
  }

  /// Formats `client-first-message`.
  #[must_use]
  pub fn first(&self) -> String {
    let mut out = String::with_capacity(self.gs2_header.len() + self.client_first_bare.len());
    out.push_str(&self.gs2_header);
    out.push_str(&self.client_first_bare);
    out
  }

  /// Verifies `server-first-message` and returns `client-final-message`.
  ///
  /// Can only be called once; a repeated call is rejected.
  ///
  /// Note: PBKDF2-HMAC-SHA256 up to `SCRAM_MAX_ITERATION` (`1_000_000`) is
  /// CPU-bound and can block for seconds on a single core; invoke it on a
  /// blocking worker pool rather than an async event loop.
  pub fn final_message(&mut self, server_first: &str) -> ScramResult<String> {
    if self.used_final {
      return Err(ScramError::BadState);
    }
    let mut salt_buf = [0_u8; SCRAM_MAX_SALT_LEN];
    let (server, salt_len) = ServerFirstMessage::parse_with_salt(server_first, &mut salt_buf)?;
    if !server.nonce.starts_with(&self.nonce) || server.nonce.len() <= self.nonce.len() {
      return Err(ScramError::NonceMismatch);
    }
    let mut prepared = prepared_password(&self.password);
    let mut salted = pbkdf2_sha256(
      prepared.as_ref(),
      &salt_buf[..salt_len],
      server.iteration_count,
    );
    if let Cow::Owned(ref mut owned) = prepared {
      wipe_bytes(owned);
    }
    let mut client_key = hmac_sha256_parts(&salted, &[&b"Client Key"[..]]);
    let mut stored_key = sha256(&client_key);
    let mut server_key = hmac_sha256_parts(&salted, &[&b"Server Key"[..]]);
    wipe_bytes(&mut salted);

    let mut without_proof =
      String::with_capacity(16 + self.channel_binding_b64.len() + server.nonce.len());
    without_proof.push_str("c=");
    without_proof.push_str(&self.channel_binding_b64);
    without_proof.push_str(",r=");
    without_proof.push_str(server.nonce);

    let auth_part_li: [&[u8]; 5] = [
      self.client_first_bare.as_bytes(),
      b",",
      server_first.as_bytes(),
      b",",
      without_proof.as_bytes(),
    ];
    let client_signature = hmac_sha256_parts(&stored_key, &auth_part_li);
    let mut proof = [0_u8; SCRAM_KEY_LEN];
    for (out, (key, signature)) in proof
      .iter_mut()
      .zip(client_key.iter().zip(client_signature.iter()))
    {
      *out = key ^ signature;
    }
    wipe_bytes(&mut client_key);
    wipe_bytes(&mut stored_key);

    self.used_final = true;
    self.expected_server_signature = Some(hmac_sha256_parts(&server_key, &auth_part_li));
    wipe_bytes(&mut server_key);

    let mut out = without_proof;
    out.push_str(",p=");
    base64_encode_into(&proof, &mut out);
    wipe_bytes(&mut proof);
    Ok(out)
  }

  /// Verifies `server-final-message`.
  ///
  /// RFC 5802 permits optional extensions after the verifier, so any `k=value`
  /// tail is validated and ignored rather than rejected.
  pub fn verify_server_final(&mut self, input: &str) -> ScramResult<()> {
    let Some(mut expected) = self.expected_server_signature.take() else {
      return Err(ScramError::BadState);
    };
    let result = self.verify_server_final_inner(&expected, input);
    wipe_bytes(&mut expected);
    result
  }

  fn verify_server_final_inner(
    &self,
    expected: &[u8; SCRAM_KEY_LEN],
    input: &str,
  ) -> ScramResult<()> {
    if let Some(rest) = input.strip_prefix("e=") {
      let (error, extension) = match rest.split_once(',') {
        Some(pair) => pair,
        None => (rest, ""),
      };
      if error.is_empty() || error.len() > 256 || !error.bytes().all(|byte| byte.is_ascii_graphic())
      {
        return Err(ScramError::BadMessage);
      }
      if !extension.is_empty() {
        message::validate_extension(extension.split(','))?;
      }
      return Err(ScramError::ServerError(error.to_owned()));
    }
    let (verifier, extension) = match input.split_once(',') {
      Some(pair) => pair,
      None => (input, ""),
    };
    let value = verifier.strip_prefix("v=").ok_or(ScramError::BadMessage)?;
    let signature = base64_decode_array::<SCRAM_KEY_LEN>(value.as_bytes())?;
    if !ct_eq(expected, &signature) {
      return Err(ScramError::AuthFailed);
    }
    if !extension.is_empty() {
      message::validate_extension(extension.split(','))?;
    }
    Ok(())
  }

  /// User name supplied at construction.
  #[inline]
  #[must_use]
  pub fn username(&self) -> &str {
    &self.username
  }
}

impl fmt::Debug for ClientExchange {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("ClientExchange")
      .field("username", &self.username)
      .field("password", &"<redacted>")
      .field("mechanism", &self.mechanism)
      .field("nonce", &self.nonce)
      .finish_non_exhaustive()
  }
}

/// Escapes `=` and `,` as required by the SCRAM `saslname` grammar.
fn escape_username(username: &str, out: &mut String) {
  for ch in username.chars() {
    match ch {
      '=' => out.push_str("=3D"),
      ',' => out.push_str("=2C"),
      ch => out.push(ch),
    }
  }
}
