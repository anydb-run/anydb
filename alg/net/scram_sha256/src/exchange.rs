//! Server-side SCRAM-SHA-256 and SCRAM-SHA-256-PLUS state machine.

use super::{
  ClientFinalMessage, ClientFirstMessage, Gs2CbindFlag, SCRAM_RAW_NONCE_LEN, ScramError,
  ScramResult, ServerSecret,
  crypto::{
    base64_encode, base64_encode_into, ct_eq, random_nonce, valid_cb_name, valid_side_nonce,
  },
  message::{build_server_first, encode_channel_binding_payload},
};

#[derive(Debug)]
struct SentFirst {
  channel_binding: String,
  client_first_bare: String,
  server_first: String,
  combined_nonce: String,
}

#[derive(Debug, Clone)]
enum ServerBinding {
  None,
  Required { name: String, expected_b64: String },
  Optional { name: String, expected_b64: String },
}

/// Closed server handshake state.
#[derive(Debug)]
enum ServerState {
  /// Waiting for `client-first-message`.
  Init,
  /// `server-first-message` sent, waiting for `client-final-message`.
  Sent(SentFirst),
  /// Handshake finished; no further steps are accepted.
  Done,
}

/// Server side of one `SCRAM-SHA-256` or `SCRAM-SHA-256-PLUS` handshake.
#[derive(Debug)]
pub struct ServerExchange<'a> {
  secret: &'a ServerSecret,
  server_nonce: String,
  binding: ServerBinding,
  state: ServerState,
}

impl<'a> ServerExchange<'a> {
  /// Starts a handshake with a caller-supplied raw nonce.
  #[inline]
  #[must_use]
  pub fn new(secret: &'a ServerSecret, server_nonce: [u8; SCRAM_RAW_NONCE_LEN]) -> Self {
    Self {
      secret,
      server_nonce: base64_encode(server_nonce),
      binding: ServerBinding::None,
      state: ServerState::Init,
    }
  }

  /// Starts a handshake with a caller-supplied nonce text.
  pub fn with_nonce_text(secret: &'a ServerSecret, server_nonce: &str) -> ScramResult<Self> {
    if !valid_side_nonce(server_nonce) {
      return Err(ScramError::BadMessage);
    }
    Ok(Self {
      secret,
      server_nonce: server_nonce.to_owned(),
      binding: ServerBinding::None,
      state: ServerState::Init,
    })
  }

  /// Starts a handshake with a random server nonce.
  pub fn random(secret: &'a ServerSecret) -> ScramResult<Self> {
    Ok(Self::new(secret, random_nonce()?))
  }

  /// Requires `SCRAM-SHA-256-PLUS` channel binding with `name` and `data`.
  ///
  /// Clients sending `n,,`, `y,,`, or a different channel binding type are
  /// rejected with [`ScramError::ChannelBinding`].
  pub fn with_channel_binding(mut self, name: &str, data: &[u8]) -> ScramResult<Self> {
    if !matches!(self.state, ServerState::Init) {
      return Err(ScramError::BadState);
    }
    if !valid_cb_name(name) || data.is_empty() {
      return Err(ScramError::ChannelBinding);
    }
    self.binding = ServerBinding::Required {
      name: name.to_owned(),
      expected_b64: encode_channel_binding_payload(name, data),
    };
    Ok(self)
  }

  /// Advertises channel binding support while also allowing non-PLUS `n,,` clients.
  ///
  /// Per RFC 5802 Section 6, `y,,` is still rejected because it indicates the
  /// client failed to observe the server's `-PLUS` mechanism advertisement.
  pub fn with_optional_channel_binding(mut self, name: &str, data: &[u8]) -> ScramResult<Self> {
    if !matches!(self.state, ServerState::Init) {
      return Err(ScramError::BadState);
    }
    if !valid_cb_name(name) || data.is_empty() {
      return Err(ScramError::ChannelBinding);
    }
    self.binding = ServerBinding::Optional {
      name: name.to_owned(),
      expected_b64: encode_channel_binding_payload(name, data),
    };
    Ok(self)
  }

  /// Consumes `client-first-message` and returns `server-first-message`.
  pub fn client_first(&mut self, input: &str) -> ScramResult<String> {
    if !matches!(self.state, ServerState::Init) {
      return Err(ScramError::BadState);
    }
    let client_first = ClientFirstMessage::parse(input)?;
    let channel_binding = match (&self.binding, client_first.gs2_flag()) {
      (ServerBinding::None, Gs2CbindFlag::NotSupported | Gs2CbindFlag::SupportedNotUsed) => {
        client_first.channel_binding()
      }
      (ServerBinding::None, Gs2CbindFlag::Required(_)) => {
        return Err(ScramError::ChannelBinding);
      }
      (ServerBinding::Required { name, expected_b64 }, Gs2CbindFlag::Required(client_name))
        if client_name == name =>
      {
        expected_b64.clone()
      }
      (ServerBinding::Required { .. }, _) => {
        return Err(ScramError::ChannelBinding);
      }
      (ServerBinding::Optional { name, expected_b64 }, Gs2CbindFlag::Required(client_name))
        if client_name == name =>
      {
        expected_b64.clone()
      }
      (ServerBinding::Optional { .. }, Gs2CbindFlag::NotSupported) => {
        client_first.channel_binding()
      }
      (ServerBinding::Optional { .. }, _) => {
        return Err(ScramError::ChannelBinding);
      }
    };

    let (server_first, combined_nonce) = build_server_first(
      client_first.nonce,
      &self.server_nonce,
      self.secret.salt_base64(),
      self.secret.iteration_count(),
    );
    let client_first_bare = client_first.bare.to_owned();
    self.state = ServerState::Sent(SentFirst {
      channel_binding,
      client_first_bare,
      server_first: server_first.clone(),
      combined_nonce,
    });
    Ok(server_first)
  }

  /// Verifies `client-final-message` and returns `server-final-message`.
  ///
  /// Consumes the handshake state, so a repeated call is rejected instead of
  /// probing the same nonce again. Calling this before `client_first` returns
  /// [`ScramError::BadState`] without burning `Init`.
  pub fn client_final(&mut self, input: &str) -> ScramResult<String> {
    if !matches!(self.state, ServerState::Sent(_)) {
      return Err(ScramError::BadState);
    }
    // Every failure after `server-first-message` was sent burns the handshake:
    // a failed exchange must never be retried against the same server nonce.
    let client_final = match ClientFinalMessage::parse(input) {
      Ok(client_final) => client_final,
      Err(err) => {
        self.state = ServerState::Done;
        return Err(err);
      }
    };
    let ServerState::Sent(state) = &self.state else {
      return Err(ScramError::BadState);
    };

    if !ct_eq(
      client_final.channel_binding.as_bytes(),
      state.channel_binding.as_bytes(),
    ) {
      self.state = ServerState::Done;
      return Err(ScramError::ChannelBinding);
    }
    if client_final.nonce != state.combined_nonce {
      self.state = ServerState::Done;
      return Err(ScramError::NonceMismatch);
    }

    let auth_part_li: [&[u8]; 5] = [
      state.client_first_bare.as_bytes(),
      b",",
      state.server_first.as_bytes(),
      b",",
      client_final.without_proof.as_bytes(),
    ];
    let signature = match self.secret.finish(&auth_part_li, &client_final.proof) {
      Ok(signature) => signature,
      Err(err) => {
        self.state = ServerState::Done;
        return Err(err);
      }
    };
    self.state = ServerState::Done;
    let mut out = String::from("v=");
    base64_encode_into(&signature, &mut out);
    Ok(out)
  }
}
