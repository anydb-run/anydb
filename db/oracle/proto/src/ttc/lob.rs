//! `OCILobRead2` and `OCILobWrite2` chunk transfer codecs.

use crate::{
  Error, Reader, Result,
  ttc::{TtcFrame, TtcFunction, TtcMsgKind, TtcRequest, TtcWriter},
};

/// First piece of a streamed large object.
pub const LOB_PIECE_FIRST: u8 = 0x01;
/// Middle piece of a streamed large object.
pub const LOB_PIECE_NEXT: u8 = 0x02;
/// Final piece of a streamed large object.
pub const LOB_PIECE_LAST: u8 = 0x04;

/// `OCILobRead2` request.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LobRead2<'a> {
  /// Locator returned when the large object was selected.
  pub locator: &'a [u8],
  /// Byte offset of the first requested byte.
  pub offset: u64,
  /// Number of bytes requested.
  pub amount: u32,
  /// Server chunk size hint.
  pub chunk_size: u32,
}

impl<'a> LobRead2<'a> {
  /// Appends the read frame to `out`.
  ///
  /// # Errors
  ///
  /// Returns [`Error::TtcFrameTooLarge`] when the locator does not fit its
  /// length prefix, or the TTC framing failure.
  pub fn encode_into(&self, out: &mut Vec<u8>) -> Result<()> {
    let mut writer = TtcWriter::begin(TtcMsgKind::Function, out);
    writer.put_u8(TtcFunction::LobRead2.as_u8());
    writer.put_sized(self.locator)?;
    writer.put_u64(self.offset);
    writer.put_u32(self.amount);
    writer.put_u32(self.chunk_size);
    writer.finish()
  }

  /// Decodes one `OCILobRead2` frame.
  ///
  /// # Errors
  ///
  /// Returns [`Error::BadFunction`] for another opcode or a field truncation
  /// and trailing-length failure.
  pub fn decode(buf: &'a [u8]) -> Result<(Self, usize)> {
    let (request, consumed) = TtcRequest::decode(buf)?;
    if request.function != TtcFunction::LobRead2 {
      return Err(Error::BadFunction(request.function.as_u8()));
    }
    let mut reader = Reader::new(request.body);
    let locator = reader.get_sized()?;
    let offset = reader.get_u64()?;
    let amount = reader.get_u32()?;
    let chunk_size = reader.get_u32()?;
    if !reader.is_empty() {
      return Err(Error::BadTtcLength);
    }
    Ok((
      Self {
        locator,
        offset,
        amount,
        chunk_size,
      },
      consumed,
    ))
  }
}

/// `OCILobWrite2` request.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LobWrite2<'a> {
  /// Locator returned when the large object was selected.
  pub locator: &'a [u8],
  /// Byte offset of the first written byte.
  pub offset: u64,
  /// Piece payload.
  pub data: &'a [u8],
  /// Server chunk size hint.
  pub chunk_size: u32,
  /// Piece flag such as [`LOB_PIECE_FIRST`].
  pub piece: u8,
}

impl<'a> LobWrite2<'a> {
  /// Appends the write frame to `out`.
  ///
  /// # Errors
  ///
  /// Returns [`Error::TtcFrameTooLarge`] when a field does not fit its length
  /// prefix, or the TTC framing failure.
  pub fn encode_into(&self, out: &mut Vec<u8>) -> Result<()> {
    let mut writer = TtcWriter::begin(TtcMsgKind::Function, out);
    writer.put_u8(TtcFunction::LobWrite2.as_u8());
    writer.put_sized(self.locator)?;
    writer.put_u64(self.offset);
    writer.put_sized32(self.data)?;
    writer.put_u32(self.chunk_size);
    writer.put_u8(self.piece);
    writer.finish()
  }

  /// Decodes one `OCILobWrite2` frame.
  ///
  /// # Errors
  ///
  /// Returns [`Error::BadFunction`] for another opcode or a field truncation
  /// and trailing-length failure.
  pub fn decode(buf: &'a [u8]) -> Result<(Self, usize)> {
    let (request, consumed) = TtcRequest::decode(buf)?;
    if request.function != TtcFunction::LobWrite2 {
      return Err(Error::BadFunction(request.function.as_u8()));
    }
    let mut reader = Reader::new(request.body);
    let locator = reader.get_sized()?;
    let offset = reader.get_u64()?;
    let data = reader.get_sized32()?;
    let chunk_size = reader.get_u32()?;
    let piece = reader.get_u8()?;
    if !reader.is_empty() {
      return Err(Error::BadTtcLength);
    }
    Ok((
      Self {
        locator,
        offset,
        data,
        chunk_size,
        piece,
      },
      consumed,
    ))
  }
}

/// One large object chunk returned by the server.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LobChunk<'a> {
  /// Byte offset of this piece.
  pub offset: u64,
  /// Piece payload.
  pub data: &'a [u8],
  /// Piece flag such as [`LOB_PIECE_LAST`].
  pub piece: u8,
}

impl<'a> LobChunk<'a> {
  /// Appends the chunk as a TTC large object message.
  ///
  /// # Errors
  ///
  /// Returns [`Error::TtcFrameTooLarge`] when the payload does not fit a
  /// `u32`, or the TTC framing failure.
  pub fn encode_into(&self, out: &mut Vec<u8>) -> Result<()> {
    let mut writer = TtcWriter::begin(TtcMsgKind::Lob, out);
    writer.put_u64(self.offset);
    writer.put_sized32(self.data)?;
    writer.put_u8(self.piece);
    writer.finish()
  }

  /// Decodes one TTC large object chunk.
  ///
  /// # Errors
  ///
  /// Returns [`Error::BadTtcKind`] for another message or a field truncation
  /// and trailing-length failure.
  pub fn decode(buf: &'a [u8]) -> Result<(Self, usize)> {
    let (frame, consumed) = TtcFrame::decode(buf)?;
    if frame.kind != TtcMsgKind::Lob {
      return Err(Error::BadTtcKind(frame.kind.as_u8()));
    }
    let mut reader = Reader::new(frame.body);
    let offset = reader.get_u64()?;
    let data = reader.get_sized32()?;
    let piece = reader.get_u8()?;
    if !reader.is_empty() {
      return Err(Error::BadTtcLength);
    }
    Ok((
      Self {
        offset,
        data,
        piece,
      },
      consumed,
    ))
  }
}
