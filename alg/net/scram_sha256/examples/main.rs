//! Run SCRAM-SHA-256 and SCRAM-SHA-256-PLUS client/server handshakes.

use scram_sha256::{
  ChannelBinding, ClientExchange, SCRAM_DEFAULT_ITERATION, ScramResult, ServerExchange,
  ServerSecret,
};

fn main() -> ScramResult<()> {
  // Derive a PostgreSQL-compatible verifier from password and salt.
  let salt = b"0123456789abcdef";
  let secret = ServerSecret::from_password(b"pencil", salt, SCRAM_DEFAULT_ITERATION)?;
  let encoded = secret.encode();
  let parsed = ServerSecret::parse(&encoded)?;

  // 1. Standard SCRAM-SHA-256 handshake (no channel binding).
  let mut server = ServerExchange::with_nonce_text(&parsed, "server-nonce")?;
  let mut client = ClientExchange::with_nonce_text("alice", "pencil", "client-nonce")?;

  let client_first = client.first();
  let server_first = server.client_first(&client_first)?;
  let client_final = client.final_message(&server_first)?;
  let server_final = server.client_final(&client_final)?;
  client.verify_server_final(&server_final)?;
  println!("standard handshake ok: mechanism={}", client.mechanism());

  // 2. SCRAM-SHA-256-PLUS handshake with tls-server-end-point binding.
  let endpoint_hash = [0x42_u8; 32];
  let mut server_plus = ServerExchange::random(&parsed)?
    .with_channel_binding("tls-server-end-point", &endpoint_hash)?;
  let mut client_plus = ClientExchange::with_binding(
    "alice",
    "pencil",
    ChannelBinding::tls_server_end_point(&endpoint_hash),
  )?;

  let plus_client_first = client_plus.first();
  let plus_server_first = server_plus.client_first(&plus_client_first)?;
  let plus_client_final = client_plus.final_message(&plus_server_first)?;
  let plus_server_final = server_plus.client_final(&plus_client_final)?;
  client_plus.verify_server_final(&plus_server_final)?;
  println!("plus handshake ok: mechanism={}", client_plus.mechanism());

  Ok(())
}
