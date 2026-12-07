use crate::{Error, Result};

/// Size of one MariaDB packet header.
pub const HEADER_LEN: usize = 4;

/// Largest payload a single physical packet carries.
pub const MAX_PAYLOAD_LEN: usize = 0x00ff_ffff;

/// Decoded MariaDB packet header.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PacketHeader {
  /// Payload length in bytes.
  pub payload_len: u32,
  /// Sequence id within the current command.
  pub sequence_id: u8,
}

impl PacketHeader {
  /// Decodes the header at the start of `buf`.
  ///
  /// # Errors
  ///
  /// Returns [`Error::ShortHeader`] when fewer than [`HEADER_LEN`] bytes exist.
  pub fn decode(buf: &[u8]) -> Result<Self> {
    let raw = buf.get(..HEADER_LEN).ok_or(Error::ShortHeader)?;
    Ok(Self {
      payload_len: u32::from(raw[0]) | (u32::from(raw[1]) << 8) | (u32::from(raw[2]) << 16),
      sequence_id: raw[3],
    })
  }

  /// Encodes the header into its four wire bytes.
  #[must_use]
  pub const fn encode(self) -> [u8; HEADER_LEN] {
    [
      (self.payload_len & 0xff) as u8,
      ((self.payload_len >> 8) & 0xff) as u8,
      ((self.payload_len >> 16) & 0xff) as u8,
      self.sequence_id,
    ]
  }

  /// Wire length of the frame this header announces.
  #[must_use]
  pub const fn frame_len(self) -> usize {
    HEADER_LEN + self.payload_len as usize
  }
}

/// Rejects payloads that would need MariaDB continuation packets.
///
/// # Errors
///
/// Returns [`Error::PayloadTooLarge`] above [`MAX_PAYLOAD_LEN`].
pub fn validate_payload_len(payload_len: usize) -> Result<()> {
  if payload_len > MAX_PAYLOAD_LEN {
    return Err(Error::PayloadTooLarge(payload_len));
  }
  Ok(())
}
