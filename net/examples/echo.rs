//! Minimal single-core TCP echo over the shared network layer.
//!
//! Run with `cargo run -p anydb_net --example echo`.

use std::{
  io,
  net::Ipv4Addr,
  process::{ExitCode, Termination},
};

use anydb_net::NetListener;
use hio::{current_net_core, tcp::connect};
use hio_buf::WriteRentExt;
use hio_conn::ListenerCfg;
use hio_trait::{AsyncReadRent, AsyncWriteRent};

/// Success value of one echo run.
struct Pass;

impl Termination for Pass {
  fn report(self) -> ExitCode {
    ExitCode::SUCCESS
  }
}

/// Binds a loopback listener, accepts one client and echoes its message.
#[hio::main(core_cnt = 1, mode = "each")]
async fn main() -> io::Result<Pass> {
  let listener = NetListener::bind_tcp(
    current_net_core(),
    (Ipv4Addr::LOCALHOST, 0),
    ListenerCfg::default(),
  )?;
  let addr = listener.tcp_addr()?;

  // Connect before accepting, so the listener queue backs the handshake.
  let mut client = connect(addr).await?;
  let mut server = listener.accept_plain().await?;

  client.write_all(b"ping".to_vec()).await.0?;
  let (res, buf) = server.io.read(vec![0u8; 4]).await;
  let cnt = res?;
  server.io.write_all(buf[..cnt].to_vec()).await.0?;
  server.io.flush().await?;

  let (res, buf) = client.read(vec![0u8; 4]).await;
  let cnt = res?;
  assert_eq!(&buf[..cnt], b"ping");
  Ok(Pass)
}
