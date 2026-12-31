//! SCRAM message grammar and zero-copy attribute parsers.

use itoa::Buffer;

use super::{
  SCRAM_KEY_LEN, SCRAM_MAX_CLIENT_FIRST_BARE_LEN, SCRAM_MAX_ITERATION, SCRAM_MAX_SALT_LEN,
  SCRAM_MAX_USERNAME_LEN, SCRAM_MIN_ITERATION, ScramError, ScramResult,
  crypto::{
    base64_decode_array, base64_decode_salt, base64_encode, valid_cb_name, valid_nonce,
    valid_side_nonce,
  },
};

/// GS2 channel-binding flag carried in a `client-first-message`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Gs2CbindFlag<'a> {
  /// Client does not support channel binding (`n`).
  NotSupported,
  /// Client supports channel binding and thinks the server does not (`y`).
  SupportedNotUsed,
  /// Client requires channel binding with the named mechanism (`p=<name>`).
  Required(&'a str),
}

/// Validates SASL `saslname` characters and `=2C` / `=3D` escapes.
pub(crate) fn valid_saslname(name: &str) -> bool {
  if name.chars().any(char::is_control) {
    return false;
  }
  let bytes = name.as_bytes();
  let mut idx = 0;
  while idx < bytes.len() {
    if bytes[idx] == b'=' {
      let tail = bytes.get(idx + 1..idx + 3);
      if !matches!(tail, Some(b"2C" | b"3D")) {
        return false;
      }
      idx += 3;
    } else {
      idx += 1;
    }
  }
  true
}

/// Validates but ignores SASL extensions of the form `k=value`.
pub(crate) fn validate_extension<'a>(part_iter: impl Iterator<Item = &'a str>) -> ScramResult<()> {
  for part in part_iter {
    // `m=` marks a mandatory extension this implementation does not support.
    if part.starts_with("m=") {
      return Err(ScramError::BadMessage);
    }
    if part.as_bytes().contains(&0) {
      return Err(ScramError::BadMessage);
    }
    let mut char_iter = part.chars();
    let Some(key) = char_iter.next() else {
      return Err(ScramError::BadMessage);
    };
    if !key.is_ascii_alphabetic() || char_iter.next() != Some('=') {
      return Err(ScramError::BadMessage);
    }
  }
  Ok(())
}

/// Parsed `client-first-message`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClientFirstMessage<'a> {
  /// `client-first-message-bare`, everything after the GS2 header.
  pub bare: &'a str,
  /// GS2 header including both commas, e.g. `n,,` or `p=tls-server-end-point,,`.
  pub gs2_header: &'a str,
  /// Client nonce.
  pub nonce: &'a str,
  /// User name as sent, without `n=`, still SASL escaped.
  pub username: &'a str,
}

impl<'a> ClientFirstMessage<'a> {
  /// Parses a `client-first-message`.
  ///
  /// A non-empty authorization identity (`a=` in the GS2 header) is rejected
  /// because alternate authorization identities are not supported.
  pub fn parse(input: &'a str) -> ScramResult<Self> {
    let (flag, rest) = input.split_once(',').ok_or(ScramError::BadMessage)?;
    let (authzid, bare) = rest.split_once(',').ok_or(ScramError::BadMessage)?;
    if !authzid.is_empty() {
      return Err(ScramError::BadMessage);
    }
    match flag {
      "n" | "y" => {}
      flag if flag.starts_with("p=") => {
        let cb_name = &flag[2..];
        if !valid_cb_name(cb_name) {
          return Err(ScramError::BadMessage);
        }
      }
      _ => return Err(ScramError::BadMessage),
    }

    if bare.len() > SCRAM_MAX_CLIENT_FIRST_BARE_LEN {
      return Err(ScramError::BadMessage);
    }

    let gs2_len = input.len() - bare.len();
    let mut part_iter = bare.split(',');
    let username = part_iter.next().ok_or(ScramError::BadMessage)?;
    let username = username.strip_prefix("n=").ok_or(ScramError::BadMessage)?;
    if username.len() > SCRAM_MAX_USERNAME_LEN || !valid_saslname(username) {
      return Err(ScramError::BadMessage);
    }
    let nonce = part_iter.next().ok_or(ScramError::BadMessage)?;
    let nonce = nonce.strip_prefix("r=").ok_or(ScramError::BadMessage)?;
    if !valid_side_nonce(nonce) {
      return Err(ScramError::BadMessage);
    }
    validate_extension(part_iter)?;

    Ok(Self {
      bare,
      gs2_header: &input[..gs2_len],
      nonce,
      username,
    })
  }

  /// Returns the parsed GS2 channel-binding flag from the header.
  #[must_use]
  pub fn gs2_flag(&self) -> Gs2CbindFlag<'a> {
    let flag = match self.gs2_header.split_once(',') {
      Some((flag, _)) => flag,
      None => self.gs2_header,
    };
    if let Some(name) = flag.strip_prefix("p=") {
      Gs2CbindFlag::Required(name)
    } else if flag == "y" {
      Gs2CbindFlag::SupportedNotUsed
    } else {
      Gs2CbindFlag::NotSupported
    }
  }

  /// Base64 channel binding data the client echoes when no binding payload is attached.
  #[must_use]
  pub fn channel_binding(&self) -> String {
    base64_encode(self.gs2_header)
  }
}

/// Parsed `server-first-message`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ServerFirstMessage<'a> {
  /// Combined client and server nonce.
  pub nonce: &'a str,
  /// Base64 encoded salt.
  pub salt_base64: &'a str,
  /// PBKDF2 iteration count.
  pub iteration_count: u32,
}

impl<'a> ServerFirstMessage<'a> {
  /// Parses a `server-first-message`.
  ///
  /// RFC 5802 Section 7 fixes the order as `r=`, `s=`, `i=`, then optional
  /// extensions, so the attributes are consumed positionally instead of being
  /// matched anywhere in the string.
  pub fn parse(input: &'a str) -> ScramResult<Self> {
    let mut salt_buf = [0_u8; SCRAM_MAX_SALT_LEN];
    let (parsed, _) = Self::parse_with_salt(input, &mut salt_buf)?;
    Ok(parsed)
  }

  /// Parses a `server-first-message` and writes the decoded salt into `salt_buf`.
  pub(crate) fn parse_with_salt(
    input: &'a str,
    salt_buf: &mut [u8; SCRAM_MAX_SALT_LEN],
  ) -> ScramResult<(Self, usize)> {
    let mut part_iter = input.split(',');
    let nonce = part_iter
      .next()
      .and_then(|part| part.strip_prefix("r="))
      .ok_or(ScramError::BadMessage)?;
    if !valid_nonce(nonce) {
      return Err(ScramError::BadMessage);
    }
    let salt_base64 = part_iter
      .next()
      .and_then(|part| part.strip_prefix("s="))
      .ok_or(ScramError::BadMessage)?;
    let salt_len = base64_decode_salt(salt_base64.as_bytes(), salt_buf)?;
    let iteration_text = part_iter
      .next()
      .and_then(|part| part.strip_prefix("i="))
      .ok_or(ScramError::BadMessage)?;
    let iteration_count = parse_iteration(iteration_text)?;
    validate_extension(part_iter)?;
    Ok((
      Self {
        nonce,
        salt_base64,
        iteration_count,
      },
      salt_len,
    ))
  }
}

/// Parses a positive iteration count with no sign and no leading zero.
pub(crate) fn parse_iteration(text: &str) -> ScramResult<u32> {
  let first = text
    .as_bytes()
    .first()
    .ok_or(ScramError::BadIterationCount)?;
  if !matches!(first, b'1'..=b'9') || !text.bytes().all(|byte| byte.is_ascii_digit()) {
    return Err(ScramError::BadIterationCount);
  }
  let count = text
    .parse::<u32>()
    .map_err(|_| ScramError::BadIterationCount)?;
  if !(SCRAM_MIN_ITERATION..=SCRAM_MAX_ITERATION).contains(&count) {
    return Err(ScramError::BadIterationCount);
  }
  Ok(count)
}

/// Parsed `client-final-message`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClientFinalMessage<'a> {
  /// Message without the trailing `p=` attribute.
  pub without_proof: &'a str,
  /// Base64 channel binding data.
  pub channel_binding: &'a str,
  /// Combined nonce.
  pub nonce: &'a str,
  /// 32 byte client proof.
  pub proof: [u8; SCRAM_KEY_LEN],
}

impl<'a> ClientFinalMessage<'a> {
  /// Parses a `client-final-message`.
  pub fn parse(input: &'a str) -> ScramResult<Self> {
    let (without_proof, proof) = input.rsplit_once(',').ok_or(ScramError::BadMessage)?;
    let mut part_iter = without_proof.split(',');
    let channel_binding = part_iter.next().ok_or(ScramError::BadMessage)?;
    let channel_binding = channel_binding
      .strip_prefix("c=")
      .ok_or(ScramError::BadMessage)?;
    if channel_binding.is_empty() {
      return Err(ScramError::BadMessage);
    }
    let nonce = part_iter.next().ok_or(ScramError::BadMessage)?;
    let nonce = nonce.strip_prefix("r=").ok_or(ScramError::BadMessage)?;
    if !valid_nonce(nonce) {
      return Err(ScramError::BadMessage);
    }
    validate_extension(part_iter)?;

    let proof = proof.strip_prefix("p=").ok_or(ScramError::BadMessage)?;
    let proof = base64_decode_array::<SCRAM_KEY_LEN>(proof.as_bytes())?;
    Ok(Self {
      without_proof,
      channel_binding,
      nonce,
      proof,
    })
  }
}

/// Formats a `server-first-message` and returns it with the combined nonce.
pub(crate) fn build_server_first(
  client_nonce: &str,
  server_nonce: &str,
  salt_base64: &str,
  iteration_count: u32,
) -> (String, String) {
  let mut combined_nonce = String::with_capacity(client_nonce.len() + server_nonce.len());
  combined_nonce.push_str(client_nonce);
  combined_nonce.push_str(server_nonce);

  let mut text = String::with_capacity(64 + combined_nonce.len() + salt_base64.len());
  text.push_str("r=");
  text.push_str(&combined_nonce);
  text.push_str(",s=");
  text.push_str(salt_base64);
  text.push_str(",i=");
  let mut buffer = Buffer::new();
  text.push_str(buffer.format(iteration_count));
  (text, combined_nonce)
}

/// Encodes `gs2_header || data` in base64 for the `c=` attribute.
pub(crate) fn encode_channel_binding_payload(name: &str, data: &[u8]) -> String {
  let header_len = 2 + name.len() + 2;
  let mut raw = Vec::with_capacity(header_len + data.len());
  raw.extend_from_slice(b"p=");
  raw.extend_from_slice(name.as_bytes());
  raw.extend_from_slice(b",,");
  raw.extend_from_slice(data);
  base64_encode(&raw)
}
