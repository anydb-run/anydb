//! Compressed and literal data packet helpers behind `pgp_sym_*`.

use std::{
  io::{Read, Write},
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_plugin_core::wipe_bytes;
use anydb_spi_plugin::{PluginHost, PluginResult};
use flate2::{
  Compression,
  bufread::{DeflateDecoder, ZlibDecoder},
  write::{DeflateEncoder, ZlibEncoder},
};

use super::{
  super::error::CryptoErr,
  check_abort,
  options::Options,
  packet::{self, MAX_CHUNK, PKT_LITERAL_DATA},
};

/// Decompression read chunk, matching pgcrypto's `ZIP_OUT_BUF`.
const DECOMPRESS_CHUNK: usize = 8 * 1024;
/// Hard upper bound on decompressed plaintext before rejecting as corrupt.
const MAX_DECOMPRESSED: usize = MAX_CHUNK;

/// Deflates `data` as a ZIP (raw) or ZLIB stream.
pub(super) fn compress(algo: u8, level: u8, data: &[u8]) -> Result<Vec<u8>, CryptoErr> {
  let level = Compression::new(u32::from(level));
  let mut out = Vec::new();
  let res = match algo {
    1 => {
      let mut encoder = DeflateEncoder::new(&mut out, level);
      encoder.write_all(data).and_then(|()| encoder.try_finish())
    }
    2 => {
      let mut encoder = ZlibEncoder::new(&mut out, level);
      encoder.write_all(data).and_then(|()| encoder.try_finish())
    }
    _ => return Err(CryptoErr::UnsupportedCompression),
  };
  res.map_err(|_| CryptoErr::CompressionError)?;
  Ok(out)
}

/// Inflates a ZIP (raw) or ZLIB stream with bounded output; `None` marks
/// unsupported bzip2.
pub(super) fn decompress(
  algo: u8,
  data: &[u8],
  host: &mut dyn PluginHost,
) -> PluginResult<Option<Vec<u8>>> {
  let corrupt = CryptoErr::CorruptData;
  let mut out = Vec::new();
  match algo {
    0 => {
      if data.len() > MAX_DECOMPRESSED {
        return Err(corrupt.into());
      }
      return Ok(Some(data.to_vec()));
    }
    1 => {
      let mut decoder = DeflateDecoder::new(data);
      if let Err(err) = inflate_read(&mut decoder, host, &mut out) {
        wipe_bytes(&mut out);
        return Err(err);
      }
      if !decoder.get_ref().is_empty() {
        wipe_bytes(&mut out);
        return Err(corrupt.into());
      }
    }
    2 => {
      let mut decoder = ZlibDecoder::new(data);
      if let Err(err) = inflate_read(&mut decoder, host, &mut out) {
        wipe_bytes(&mut out);
        return Err(err);
      }
      if !decoder.get_ref().is_empty() {
        wipe_bytes(&mut out);
        return Err(corrupt.into());
      }
    }
    3 => return Ok(None),
    _ => return Err(corrupt.into()),
  }
  Ok(Some(out))
}

/// Reads `decoder` in fixed chunks while enforcing cancellation and the
/// decompressed size cap.
fn inflate_read<R: Read>(
  decoder: &mut R,
  host: &mut dyn PluginHost,
  out: &mut Vec<u8>,
) -> PluginResult<()> {
  let mut buf = [0_u8; DECOMPRESS_CHUNK];
  let result = (|| -> PluginResult<()> {
    loop {
      check_abort(host)?;
      let read = decoder.read(&mut buf).map_err(|_| CryptoErr::CorruptData)?;
      if read == 0 {
        break;
      }
      if out.len().saturating_add(read) > MAX_DECOMPRESSED {
        return Err(CryptoErr::CorruptData.into());
      }
      out.extend_from_slice(&buf[..read]);
    }
    Ok(())
  })();
  wipe_bytes(&mut buf);
  result
}

/// Literal data packet (RFC 4880 §5.9) carrying `data`.
pub(super) fn literal_packet(opt: &Options, text_mode: bool, data: &[u8]) -> Vec<u8> {
  let kind = match (text_mode, opt.unicode) {
    (false, _) => b'b',
    (true, false) => b't',
    (true, true) => b'u',
  };
  let now = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |duration| duration.as_secs() as u32);
  let mut body = Vec::with_capacity(6 + data.len());
  body.push(kind);
  // An empty file name keeps the timestamp at a fixed offset.
  body.push(0);
  body.extend_from_slice(&now.to_be_bytes());
  if text_mode && opt.convert_crlf {
    for &byte in data {
      if byte == b'\n' {
        body.push(b'\r');
      }
      body.push(byte);
    }
  } else {
    body.extend_from_slice(data);
  }
  let mut packet = Vec::with_capacity(5 + body.len());
  packet::push_packet(&mut packet, PKT_LITERAL_DATA, &body);
  wipe_bytes(&mut body);
  packet
}

/// `copy_crlf`: a carriage return before a line feed is dropped; a trailing
/// one is kept.
pub(super) fn push_un_crlf(out: &mut Vec<u8>, data: &[u8]) {
  let mut pos = 0;
  while let Some(at) = data[pos..].iter().position(|&byte| byte == b'\r') {
    let at = pos + at;
    out.extend_from_slice(&data[pos..at]);
    pos = at + 1;
    if pos == data.len() || data[pos] != b'\n' {
      out.push(b'\r');
    }
  }
  out.extend_from_slice(&data[pos..]);
}
