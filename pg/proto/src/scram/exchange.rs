//! Server side SCRAM-SHA-256 state machine.

use super::{
  ClientFinalMessage, ClientFirstMessage, SCRAM_RAW_NONCE_LEN, ScramError, ScramResult,
  ServerSecret, base64_encode, base64_encode_into, message::build_server_first, random_nonce,
  valid_nonce,
};

#[derive(Debug)]
struct SentFirst {
  channel_binding: String,
  client_first_bare: String,
  server_first: String,
  combined_nonce: String,
}

/// Server side of one SCRAM-SHA-256 handshake.
#[derive(Debug)]
pub struct ServerExchange<'a> {
  secret: &'a ServerSecret,
  server_nonce: String,
  state: Option<SentFirst>,
}

impl<'a> ServerExchange<'a> {
  /// Starts a handshake with a caller supplied raw nonce.
  #[inline]
  pub fn new(secret: &'a ServerSecret, server_nonce: [u8; SCRAM_RAW_NONCE_LEN]) -> Self {
    Self {
      secret,
      server_nonce: base64_encode(server_nonce),
      state: None,
    }
  }

  /// Starts a handshake with a caller supplied nonce text.
  pub fn with_nonce_text(secret: &'a ServerSecret, server_nonce: &str) -> ScramResult<Self> {
    if !valid_nonce(server_nonce) {
      return Err(ScramError::BadMessage);
    }
    Ok(Self {
      secret,
      server_nonce: server_nonce.to_owned(),
      state: None,
    })
  }

  /// Starts a handshake with a random server nonce.
  pub fn random(secret: &'a ServerSecret) -> ScramResult<Self> {
    Ok(Self::new(secret, random_nonce()?))
  }

  /// Consumes `client-first-message` and returns `server-first-message`.
  pub fn client_first(&mut self, input: &str) -> ScramResult<String> {
    let client_first = ClientFirstMessage::parse(input)?;
    let (server_first, combined_nonce) = build_server_first(
      client_first.nonce,
      &self.server_nonce,
      self.secret.salt_base64(),
      self.secret.iteration_count(),
    );
    let channel_binding = client_first.channel_binding();
    let client_first_bare = client_first.bare.to_owned();
    self.state = Some(SentFirst {
      channel_binding,
      client_first_bare,
      server_first: server_first.clone(),
      combined_nonce,
    });
    Ok(server_first)
  }

  /// Verifies `client-final-message` and returns `server-final-message`.
  pub fn client_final(&self, input: &str) -> ScramResult<String> {
    let state = self.state.as_ref().ok_or(ScramError::BadState)?;
    let client_final = ClientFinalMessage::parse(input)?;

    if client_final.channel_binding != state.channel_binding {
      return Err(ScramError::ChannelBinding);
    }
    if client_final.nonce != state.combined_nonce {
      return Err(ScramError::NonceMismatch);
    }

    let mut auth_message = Vec::with_capacity(
      state.client_first_bare.len()
        + state.server_first.len()
        + client_final.without_proof.len()
        + 2,
    );
    auth_message.extend_from_slice(state.client_first_bare.as_bytes());
    auth_message.push(b',');
    auth_message.extend_from_slice(state.server_first.as_bytes());
    auth_message.push(b',');
    auth_message.extend_from_slice(client_final.without_proof.as_bytes());

    let signature = self.secret.finish(&auth_message, &client_final.proof)?;
    let mut out = String::from("v=");
    base64_encode_into(&signature, &mut out);
    Ok(out)
  }
}
