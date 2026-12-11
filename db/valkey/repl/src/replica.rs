//! Asynchronous `REPLICAOF` link loop over one TCP transport.
//!
//! [`ReplicaClient`] stays transport-free so its negotiation replays
//! deterministically in tests; this module owns the socket loop that feeds it
//! and hands every decoded action to the caller's applier.

use hio::{
  Either,
  buf::{AsyncReadRent, AsyncWriteRent, WriteRentExt},
  select,
  tcp::{TcpStream, connect_host},
};
use hio_sync::AbortToken;

use crate::{
  error::{Error, Result},
  inbound::{ReplicaAction, ReplicaCfg, ReplicaClient},
};

/// Bytes requested by one socket read.
const READ_BUF_BYTES: usize = 16 * 1024;

/// Receiver of the actions decoded from one upstream primary.
pub trait ReplicaApply {
  /// Applies one snapshot entry, propagated write or resync checkpoint.
  fn apply(&mut self, action: ReplicaAction);
}

impl<F: FnMut(ReplicaAction)> ReplicaApply for F {
  #[inline]
  fn apply(&mut self, action: ReplicaAction) {
    self(action);
  }
}

/// Runs the whole `REPLICAOF` handshake and streaming loop until abort.
///
/// Every `Send` action is written back to the primary; every other action is
/// handed to `apply`, so the caller owns snapshot installation, incremental
/// writes and checkpoint persistence.
///
/// # Errors
///
/// Rejects an invalid configuration, a failed connect or socket operation, a
/// rejected handshake and a corrupt upstream stream.
pub async fn replicaof_run<A: ReplicaApply>(
  cfg: ReplicaCfg,
  mut apply: A,
  abort: &AbortToken,
) -> Result<()> {
  let mut client = ReplicaClient::new(cfg.clone())?;
  let mut stream = connect_host(&cfg.host, cfg.port)
    .await
    .map_err(|_| Error::Link("replica link connect failed"))?;
  let hello = client.start()?;
  write_all(&mut stream, hello).await?;
  loop {
    abort.check().map_err(|_| Error::Canceled)?;
    let buf = vec![0_u8; READ_BUF_BYTES];
    let received = match select(stream.read(buf), abort.aborted()).await {
      Either::Left((result, buf)) => result
        .map(|cnt| (cnt, buf))
        .map_err(|_| Error::Link("replica link read failed"))?,
      Either::Right(()) => return Err(Error::Canceled),
    };
    let (cnt, buf) = received;
    // A zero-length read means the primary closed the link.
    if cnt == 0 {
      return Err(Error::Link("replica link closed by the primary"));
    }
    for action in client.feed(&buf[..cnt])? {
      match action {
        ReplicaAction::Send(bytes) => write_all(&mut stream, bytes).await?,
        other => apply.apply(other),
      }
    }
  }
}

/// Writes one frame completely and flushes it.
async fn write_all(stream: &mut TcpStream, raw: Vec<u8>) -> Result<()> {
  let (result, _) = stream.write_all(raw).await;
  result.map_err(|_| Error::Link("replica link write failed"))?;
  stream
    .flush()
    .await
    .map_err(|_| Error::Link("replica link flush failed"))
}
