[![crates.io](https://img.shields.io/crates/v/scram_sha256.svg)](https://crates.io/crates/scram_sha256) [![docs.rs](https://img.shields.io/docsrs/scram_sha256)](https://docs.rs/scram_sha256) [![license](https://img.shields.io/badge/license-MulanPSL--2.0-blue.svg)](https://license.coscl.org.cn/MulanPSL2)

# scram_sha256

Pure no-IO RFC 5802 and RFC 7677 `SCRAM-SHA-256` and `SCRAM-SHA-256-PLUS` authentication library over byte slices and strings, providing client and server handshake state machines, PostgreSQL `ServerSecret` verifier codecs, and zero-copy message parsers.

- [Features](#features)
- [Usage](#usage)
- [API Overview](#api-overview)

## Features

- Dual-sided closed state machines: `ClientExchange` and `ServerExchange` enforce RFC 5802 step ordering and burn handshake state on any failure or completion to prevent nonce reuse.
- Optional channel binding: supports `SCRAM-SHA-256-PLUS` (`tls-server-end-point`, `tls-exporter`, `tls-unique`, or custom binding names) and rejects `y,,` downgrade attempts when the server supports channel binding.
- PostgreSQL verifier codec: `ServerSecret` parses and renders `SCRAM-SHA-256$<iterations>:<salt>$<stored_key>:<server_key>`, with SASLprep normalization and constant-time key verification via `subtle::ConstantTimeEq`.
- Zero-copy message parsers: `ClientFirstMessage`, `ServerFirstMessage`, and `ClientFinalMessage` validate positional RFC 5802 attribute ordering, enforce iteration bounds (`SCRAM_MIN_ITERATION` = 4096 to `SCRAM_MAX_ITERATION` = 1,000,000), reject `m=` mandatory extensions, and accept optional `k=value` extensions.
- Zero internal framework dependencies: built directly on `hmac`, `sha2`, `pbkdf2`, `subtle`, `base64`, `getrandom`, `itoa`, `stringprep`, and `thiserror`.

Note on CPU blocking: PBKDF2-HMAC-SHA256 up to `SCRAM_MAX_ITERATION` (1,000,000) can consume seconds of single-core CPU time; run `ServerSecret::from_password` and `ClientExchange::final_message` on a blocking worker pool instead of an async event loop.

## Usage

```rust
use scram_sha256::{
  ChannelBinding, ClientExchange, SCRAM_DEFAULT_ITERATION, ScramResult, ServerExchange,
  ServerSecret,
};

fn main() -> ScramResult<()> {
  let salt = b"0123456789abcdef";
  let secret = ServerSecret::from_password(b"pencil", salt, SCRAM_DEFAULT_ITERATION)?;
  let parsed = ServerSecret::parse(&secret.encode())?;

  let mut server = ServerExchange::with_nonce_text(&parsed, "server-nonce")?;
  let mut client = ClientExchange::with_nonce_text("alice", "pencil", "client-nonce")?;

  let client_first = client.first();
  let server_first = server.client_first(&client_first)?;
  let client_final = client.final_message(&server_first)?;
  let server_final = server.client_final(&client_final)?;
  client.verify_server_final(&server_final)?;

  let endpoint_hash = [0x42_u8; 32];
  let mut server_plus =
    ServerExchange::random(&parsed)?.with_channel_binding("tls-server-end-point", &endpoint_hash)?;
  let mut client_plus = ClientExchange::with_binding(
    "alice",
    "pencil",
    ChannelBinding::tls_server_end_point(&endpoint_hash),
  )?;

  let plus_server_first = server_plus.client_first(&client_plus.first())?;
  let plus_client_final = client_plus.final_message(&plus_server_first)?;
  let plus_server_final = server_plus.client_final(&plus_client_final)?;
  client_plus.verify_server_final(&plus_server_final)?;

  Ok(())
}
```

## API Overview

- `ClientExchange`: client handshake state machine (`new`, `with_nonce`, `with_nonce_text`, `with_binding`, `with_nonce_binding`, `with_nonce_text_binding`, `mechanism`, `first`, `final_message`, `verify_server_final`, `username`).
- `ServerExchange`: server handshake state machine (`new`, `with_nonce_text`, `random`, `with_channel_binding`, `with_optional_channel_binding`, `client_first`, `client_final`).
- `ServerSecret`: PostgreSQL SCRAM verifier (`parse`, `from_password`, `iteration_count`, `salt_base64`, `encode`).
- `ClientFirstMessage`, `ServerFirstMessage`, `ClientFinalMessage`: zero-copy RFC 5802 attribute parsers.
- `ChannelBinding`, `Gs2CbindFlag`, `ScramError`, `ScramResult`, `random_nonce`, `random_salt`.
