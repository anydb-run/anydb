//! Whitespace-tolerant alloc Base64 decoders and streaming `std::io::Write` encoder.

#[cfg(feature = "alloc")]
use alloc::vec::Vec;
#[cfg(feature = "std")]
use std::io;

#[cfg(feature = "std")]
use crate::encode_slice;
#[cfg(feature = "alloc")]
use crate::{Error, decode_into, decode_skip_into, is_fws};

/// Decodes standard padded Base64 into `out`, ignoring RFC 5322 FWS (` `, `\t`, `\r`, `\n`).
#[cfg(feature = "alloc")]
pub fn decode_fws_into(raw: &[u8], out: &mut Vec<u8>) -> Result<(), Error> {
  if !raw.iter().any(|&b| is_fws(b)) {
    return decode_into(raw, out);
  }
  decode_skip_into(raw, out, is_fws)
}

/// Decodes standard padded Base64 while ignoring RFC 5322 FWS (` `, `\t`, `\r`, `\n`).
#[cfg(feature = "alloc")]
pub fn decode_fws(raw: &[u8]) -> Result<Vec<u8>, Error> {
  let mut out = Vec::new();
  decode_fws_into(raw, &mut out)?;
  Ok(out)
}

/// Decodes standard padded Base64 into `out`, ignoring all ASCII whitespace.
#[cfg(feature = "alloc")]
pub fn decode_ascii_ws_into(raw: &[u8], out: &mut Vec<u8>) -> Result<(), Error> {
  if !raw.iter().any(u8::is_ascii_whitespace) {
    return decode_into(raw, out);
  }
  decode_skip_into(raw, out, |byte| byte.is_ascii_whitespace())
}

/// Decodes standard padded Base64 while ignoring all ASCII whitespace.
#[cfg(feature = "alloc")]
pub fn decode_ascii_ws(raw: &[u8]) -> Result<Vec<u8>, Error> {
  let mut out = Vec::new();
  decode_ascii_ws_into(raw, &mut out)?;
  Ok(out)
}

/// Streams standard padded RFC 4648 Base64 bytes to `out` without heap allocation.
#[cfg(feature = "std")]
pub fn write_to<W: io::Write + ?Sized>(raw: &[u8], out: &mut W) -> io::Result<()> {
  let mut buf = [0_u8; 256];
  for chunk in raw.chunks(192) {
    let written = encode_slice(chunk, &mut buf).unwrap_or(0);
    if let Some(slice) = buf.get(..written) {
      out.write_all(slice)?;
    }
  }
  Ok(())
}
