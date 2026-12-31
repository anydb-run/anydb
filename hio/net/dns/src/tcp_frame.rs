//! Shared DNS-over-TCP frame exchange for the resolver and direct client.

use std::{net::SocketAddr, time::Duration};

use dns_wire::decode_tcp_frame_len;
use hio_buf::{LocalBufMut, ReadRentExt, WriteRentExt};
use hio_exec::timeout;
use hio_net::NetCore;
use hio_tcp::TcpStream;
use hio_trait::TcpDriver;

use crate::{
  codec::{MAX_PKT_LEN, encode_query_raw},
  error::{DnsError, Result},
};

/// Bytes of the two-byte big-endian DNS-over-TCP length prefix.
const LEN_PREFIX: usize = 2;

/// Request parameters for one framed DNS-over-TCP exchange.
pub(crate) struct TcpQuery<'a> {
  /// Target DNS server address.
  pub server: SocketAddr,
  /// Attempt deadline covering connect, write and both reads.
  pub timeout_dur: Duration,
  /// Transaction identifier encoded in the wire header.
  pub id: u16,
  /// Normalized query name without trailing dot.
  pub host: &'a str,
  /// Wire query type code.
  pub qtype_code: u16,
  /// Whether to set the EDNS0 DNSSEC OK (`DO`) bit.
  pub dnssec: bool,
}

/// Sends one framed question over TCP and returns the framed reply body.
///
/// The length prefix and the question are staged into one pooled buffer, so
/// the frame is written once. A zero-length reply frame is rejected as
/// malformed through [`decode_tcp_frame_len`]; connecting, writing and both
/// reads share the attempt deadline and the stream closes on cancellation.
pub(crate) async fn exchange<D: TcpDriver>(
  core: NetCore<D>,
  query: TcpQuery<'_>,
) -> Result<(LocalBufMut, usize)> {
  let mut frame = LocalBufMut::with_cap(MAX_PKT_LEN + LEN_PREFIX);
  frame.put_slice(&[0u8; LEN_PREFIX]);
  let len = encode_query_raw(
    &mut frame,
    query.id,
    query.host,
    query.qtype_code,
    query.dnssec,
  )?;
  let pkt_len = u16::try_from(len).map_err(|_| DnsError::InvalidName)?;
  frame.as_mut_slice()[..LEN_PREFIX].copy_from_slice(&pkt_len.to_be_bytes());
  let tx_buf = frame.freeze();
  let exchange = async {
    let mut stream = TcpStream::connect(core, query.server).await?;
    stream.write_all(tx_buf).await.0?;
    let (res, len_buf) = stream.read_exact(LocalBufMut::with_cap(LEN_PREFIX)).await;
    res?;
    let msg_len = decode_tcp_frame_len(len_buf.as_slice()).map_err(|_| DnsError::MalformedPkt)?;
    let (res, body_buf) = stream.read_exact(LocalBufMut::with_cap(msg_len)).await;
    res?;
    Ok::<_, DnsError>((body_buf, msg_len))
  };
  match timeout(query.timeout_dur, exchange).await {
    Ok(out) => out,
    Err(_elapsed) => Err(DnsError::Timeout),
  }
}
