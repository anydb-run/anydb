//! Asynchronous `REPLICAOF` link loop over one TCP transport.
//!
//! [`ReplicaClient`] stays transport-free so its negotiation replays
//! deterministically in tests; this module owns the socket loop that feeds it
//! and hands every decoded action to the caller's applier.

use core::{future::Future, pin::pin, time::Duration};
use std::time::Instant;

use hio::{
  Either,
  buf::{AsyncReadRent, AsyncWriteRent, WriteRentExt},
  select,
  tcp::{TcpStream, connect_host},
  time::{sleep, sleep_until},
};
use hio_sync::AbortToken;

use crate::{
  error::{Error, Result},
  inbound::{ReplicaAction, ReplicaCfg, ReplicaClient, ReplicaState, ack_command, validate_cfg},
};

/// Bytes requested by one socket read.
const READ_BUF_BYTES: usize = 16 * 1024;

/// Receiver of the actions decoded from one upstream primary.
pub trait ReplicaApply {
  /// Atomically apply a bounded read batch. Only return an ACK-safe offset.
  /// A partial snapshot or MULTI must never expose its pending position.
  fn apply(
    &mut self,
    actions: Vec<ReplicaAction>,
    offset: u64,
  ) -> impl Future<Output = Result<Option<u64>>>;

  /// Latest offset the applier allows the replica to acknowledge without
  /// receiving new actions. It must never move past committed state.
  fn ack_offset(&self) -> Option<u64> {
    None
  }
}

/// Opens the TCP transport of one replica link.
///
/// The caller dials before it reports `REPLICAOF` success, so an unreachable
/// primary surfaces as a command error instead of a silent background failure.
///
/// # Errors
///
/// Rejects an invalid configuration, a cancelled link and a failed connect.
pub async fn replica_connect(cfg: &ReplicaCfg, abort: &AbortToken) -> Result<TcpStream> {
  // Validate the address fields with the same rules the link loop applies.
  validate_cfg(cfg)?;
  abort.check().map_err(|_| Error::Canceled)?;
  let connect = select(connect_host(&cfg.host, cfg.port), abort.aborted());
  match select(connect, sleep(cfg.progress_timeout)).await {
    Either::Left(Either::Left(result)) => {
      result.map_err(|_| Error::Link("replica link connect failed"))
    }
    Either::Left(Either::Right(())) => Err(Error::Canceled),
    Either::Right(()) => Err(Error::Link("replica link connect timed out")),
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
/// Rejects an invalid configuration, a failed socket operation, a rejected
/// handshake, a rejected applied action and a corrupt upstream stream.
fn deadline_after(now: Instant, dur: Duration) -> Result<Instant> {
  now
    .checked_add(dur)
    .ok_or(Error::Link("replica timer overflow"))
}

pub async fn replicaof_run<A: ReplicaApply>(
  cfg: ReplicaCfg,
  mut stream: TcpStream,
  mut apply: A,
  abort: &AbortToken,
) -> Result<()> {
  let progress_timeout = cfg.progress_timeout;
  let max_heartbeat_window = progress_timeout.saturating_mul(5);
  let ack_interval = cfg.ack_interval;
  let mut client = ReplicaClient::new(cfg)?;
  let hello = client.start()?;
  let (mut reader, mut writer) = stream.split();
  let start = Instant::now();
  let mut heartbeat_deadline = deadline_after(start, progress_timeout)?;
  let mut progress_deadline = deadline_after(start, max_heartbeat_window)?;
  write_all(
    &mut writer,
    hello,
    abort,
    heartbeat_deadline.min(progress_deadline),
  )
  .await?;
  // One read buffer is allocated for the whole loop and handed back by every
  // `read`, so a long-lived link never reallocates per packet.
  let mut buf = vec![0_u8; READ_BUF_BYTES];
  let mut next_ack = deadline_after(Instant::now(), ack_interval)?;
  // A request can arrive before the matching EXEC in a later read.
  let mut ack_due = false;
  loop {
    abort.check().map_err(|_| Error::Canceled)?;
    // Keep the read future pinned across timer wakes so a scheduled check never
    // discards an in-flight read or the borrowed receive buffer.
    let (result, returned) = {
      let mut read_fut = pin!(reader.read(buf));
      loop {
        let active_deadline = heartbeat_deadline.min(progress_deadline);
        let wake_at = next_ack.min(active_deadline);
        match select(
          select(read_fut.as_mut(), sleep_until(wake_at)),
          abort.aborted(),
        )
        .await
        {
          Either::Right(()) => return Err(Error::Canceled),
          Either::Left(Either::Left((result, returned))) => break (result, returned),
          Either::Left(Either::Right(())) => {
            let now = Instant::now();
            if now >= active_deadline {
              return Err(Error::Link("replica link made no progress"));
            }
            if now >= next_ack {
              if client.state() == ReplicaState::Stream
                && let Some(offset) = apply.ack_offset()
              {
                if offset > client.offset() {
                  return Err(Error::Corrupt);
                }
                write_all(&mut writer, ack_command(offset)?, abort, active_deadline).await?;
                // A scheduled ACK may carry an older committed offset while a
                // transaction is pending, so keep any requested ACK pending.
              }
              next_ack = deadline_after(Instant::now(), ack_interval)?;
            }
          }
        }
      }
    };
    buf = returned;
    let cnt = result.map_err(|_| Error::Link("replica link read failed"))?;
    // A zero-length read means the primary closed the link.
    if cnt == 0 {
      return Err(Error::Link("replica link closed by the primary"));
    }
    let (mut actions, real_progress) = client.feed_tracked(&buf[..cnt])?;
    let now = Instant::now();
    heartbeat_deadline = deadline_after(now, progress_timeout)?;
    if real_progress {
      progress_deadline = deadline_after(now, max_heartbeat_window)?;
    } else if now >= progress_deadline {
      return Err(Error::Link("replica link made no progress"));
    }
    let active_deadline = heartbeat_deadline.min(progress_deadline);
    if client.state() != ReplicaState::Stream && client.state() != ReplicaState::Snapshot {
      for action in actions {
        let ReplicaAction::Send(bytes) = action else {
          return Err(Error::Corrupt);
        };
        write_all(&mut writer, bytes, abort, active_deadline).await?;
      }
      continue;
    }
    actions.retain(|action| match action {
      ReplicaAction::Ack => {
        ack_due = true;
        false
      }
      ReplicaAction::Streaming | ReplicaAction::Continue(_) => {
        ack_due = true;
        true
      }
      _ => true,
    });
    if let Some(offset) = apply.apply(actions, client.offset()).await? {
      if offset > client.offset() {
        return Err(Error::Corrupt);
      }
      if ack_due {
        write_all(&mut writer, ack_command(offset)?, abort, active_deadline).await?;
        next_ack = Instant::now() + ack_interval;
        ack_due = false;
      }
    }
  }
}

/// Writes one frame completely and flushes it within the phase deadline.
///
/// Cancellation aborts the write; reaching `deadline` fails as no progress so
/// the caller releases the link and reconnects instead of renewing a lease
/// for a silent primary.
async fn write_all<W: AsyncWriteRent>(
  stream: &mut W,
  raw: Vec<u8>,
  abort: &AbortToken,
  deadline: Instant,
) -> Result<()> {
  let write = select(stream.write_all(raw), sleep_until(deadline));
  let result = match select(write, abort.aborted()).await {
    Either::Left(Either::Left((result, _))) => result,
    Either::Left(Either::Right(())) => {
      return Err(Error::Link("replica link made no progress"));
    }
    Either::Right(()) => return Err(Error::Canceled),
  };
  result.map_err(|_| Error::Link("replica link write failed"))?;
  let flush = select(stream.flush(), sleep_until(deadline));
  match select(flush, abort.aborted()).await {
    Either::Left(Either::Left(result)) => {
      result.map_err(|_| Error::Link("replica link flush failed"))
    }
    Either::Left(Either::Right(())) => Err(Error::Link("replica link made no progress")),
    Either::Right(()) => Err(Error::Canceled),
  }
}
