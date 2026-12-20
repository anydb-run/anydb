//! HTTP/2 peer for the gRPC transport tests.

use std::error;

use anydb_kv_proto::{
  path,
  tikvpb::{
    BatchCommandsEmptyRequest, BatchCommandsEmptyResponse, BatchCommandsRequest,
    BatchCommandsResponse, BatchReq, BatchResp, batch_req::Cmd as BatchCmd, batch_resp,
  },
};
use hio::{
  IoError,
  buf::{AsyncReadRent, IoBufMutExt, LocalBuf, LocalBufMut, WriteRentExt},
  http::h2::hpack::{HpackDecoder, HpackEncoder},
};
use hio_trait::{ErrorKind, IoResult};
use prost::Message;

use super::mock_io::MockIo;

pub const PREFACE: &[u8] = b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n";
pub const FRAME_DATA: u8 = 0x0;
pub const FRAME_HEADERS: u8 = 0x1;
pub const FRAME_RST_STREAM: u8 = 0x3;
pub const FRAME_SETTINGS: u8 = 0x4;
pub const FRAME_PING: u8 = 0x6;
pub const FRAME_WINDOW_UPDATE: u8 = 0x8;
pub const FLAG_END_STREAM: u8 = 0x1;
pub const FLAG_ACK: u8 = 0x1;
pub const FLAG_END_HEADERS: u8 = 0x4;
pub const HEAD_LEN: usize = 9;

pub type TestResult = Result<(), Box<dyn error::Error>>;

pub fn empty_req(test_id: u64) -> BatchReq {
  BatchReq {
    cmd: Some(BatchCmd::Empty(BatchCommandsEmptyRequest {
      test_id,
      delay_time: 0,
    })),
  }
}

pub fn empty_resp(test_id: u64) -> BatchResp {
  BatchResp {
    cmd: Some(batch_resp::Cmd::Empty(BatchCommandsEmptyResponse {
      test_id,
    })),
  }
}

fn grpc_body(raw: &[u8]) -> IoResult<&[u8]> {
  let [_, a, b, c, d, body @ ..] = raw else {
    return Err(IoError::new(ErrorKind::InvalidData));
  };
  let len = u32::from_be_bytes([*a, *b, *c, *d]) as usize;
  body
    .get(..len)
    .ok_or_else(|| IoError::new(ErrorKind::InvalidData))
}

pub fn decode_batch_request(raw: &[u8]) -> IoResult<BatchCommandsRequest> {
  BatchCommandsRequest::decode(grpc_body(raw)?).map_err(|_| IoError::new(ErrorKind::InvalidData))
}

/// One decoded frame.
pub struct Frame {
  pub kind: u8,
  pub flag: u8,
  pub id: u32,
  pub payload: Vec<u8>,
}

/// Header settings announced by the client.
#[derive(Default)]
pub struct SettingSeen {
  pub header_table: Option<u32>,
  pub enable_push: Option<u32>,
  pub initial_window: Option<u32>,
  pub max_frame_size: Option<u32>,
}

/// Scripted HTTP/2 server used by the tests.
pub struct Server {
  rx: MockIo,
  tx: MockIo,
  dec: HpackDecoder,
  pub enc: HpackEncoder,
  settings_ack: usize,
}

impl Server {
  pub fn new(io: MockIo) -> Self {
    Self {
      rx: io.clone(),
      tx: io,
      dec: HpackDecoder::new(),
      enc: HpackEncoder::new(),
      settings_ack: 0,
    }
  }

  pub async fn read_exact(&mut self, n: usize) -> IoResult<Vec<u8>> {
    let mut out = Vec::with_capacity(n);
    while out.len() < n {
      let mut buf = LocalBufMut::with_shared_cap(n - out.len());
      let (res, view) = self.rx.read(buf.slice_mut(0..n - out.len())).await;
      let cnt = res?;
      if cnt == 0 {
        return Err(IoError::new(ErrorKind::UnexpectedEof));
      }
      buf = view.into_inner();
      out.extend_from_slice(buf.as_slice());
    }
    Ok(out)
  }

  pub async fn read_frame(&mut self) -> IoResult<Frame> {
    let head = self.read_exact(HEAD_LEN).await?;
    let len = (usize::from(head[0]) << 16) | (usize::from(head[1]) << 8) | usize::from(head[2]);
    let payload = self.read_exact(len).await?;
    if head[3] == FRAME_SETTINGS && head[4] & FLAG_ACK != 0 {
      self.settings_ack += 1;
    }
    Ok(Frame {
      kind: head[3],
      flag: head[4],
      id: u32::from_be_bytes([head[5], head[6], head[7], head[8]]) & 0x7fff_ffff,
      payload,
    })
  }

  pub async fn write_raw(&mut self, raw: &[u8]) -> IoResult<()> {
    self.tx.write_all(LocalBuf::copy_from_slice(raw)).await.0
  }

  pub fn frame(kind: u8, flag: u8, id: u32, payload: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(HEAD_LEN + payload.len());
    let len = payload.len();
    out.push((len >> 16) as u8);
    out.push((len >> 8) as u8);
    out.push(len as u8);
    out.push(kind);
    out.push(flag);
    out.extend_from_slice(&(id & 0x7fff_ffff).to_be_bytes());
    out.extend_from_slice(payload);
    out
  }

  pub async fn handshake(&mut self) -> IoResult<SettingSeen> {
    let preface = self.read_exact(PREFACE.len()).await?;
    assert_eq!(preface, PREFACE);
    let mut seen = SettingSeen::default();
    loop {
      let frame = self.read_frame().await?;
      match frame.kind {
        FRAME_SETTINGS if frame.flag & FLAG_ACK == 0 => {
          let mut pos = 0;
          while pos + 6 <= frame.payload.len() {
            let key = u16::from_be_bytes([frame.payload[pos], frame.payload[pos + 1]]);
            let val = u32::from_be_bytes([
              frame.payload[pos + 2],
              frame.payload[pos + 3],
              frame.payload[pos + 4],
              frame.payload[pos + 5],
            ]);
            match key {
              0x1 => seen.header_table = Some(val),
              0x2 => seen.enable_push = Some(val),
              0x4 => seen.initial_window = Some(val),
              0x5 => seen.max_frame_size = Some(val),
              _ => {}
            }
            pos += 6;
          }
          // Advertise an empty table so every response block is a literal.
          self.enc.set_max_size(0);
          let frame = Self::frame(FRAME_SETTINGS, 0, 0, &[]);
          self.write_raw(&frame).await?;
          return Ok(seen);
        }
        _ => {}
      }
    }
  }

  pub async fn accept_batch(&mut self) -> IoResult<u32> {
    let (id, field_li) = self.next_head().await?;
    assert_eq!(header(&field_li, ":path"), Some(path::tikv::BATCH_COMMANDS));
    self.send_head(id, &[(":status", "200")], false).await?;
    Ok(id)
  }

  pub async fn accept_blocked_batch(&mut self) -> IoResult<u32> {
    self.handshake().await?;
    // SETTINGS_INITIAL_WINDOW_SIZE = 0 parks the first DATA frame.
    let frame = Self::frame(FRAME_SETTINGS, 0, 0, &[0, 4, 0, 0, 0, 0]);
    self.write_raw(&frame).await?;
    let id = self.accept_batch().await?;
    // One ACK for the handshake settings, one for the zero window.
    while self.settings_ack < 2 {
      let frame = self.read_frame().await?;
      assert_ne!(frame.kind, FRAME_DATA, "client sent DATA without credit");
    }
    Ok(id)
  }

  /// Waits for the next request `HEADERS` and returns its fields.
  pub async fn next_head(&mut self) -> IoResult<(u32, Vec<(String, String)>)> {
    loop {
      let frame = self.read_frame().await?;
      match frame.kind {
        FRAME_HEADERS => {
          let field_li = self
            .dec
            .decode(&frame.payload, 64 * 1024, 128)
            .map_err(|_| IoError::new(ErrorKind::InvalidData))?;
          let field_li = field_li
            .field_li
            .into_iter()
            .map(|field| {
              (
                String::from_utf8_lossy(field.name.as_slice()).into_owned(),
                String::from_utf8_lossy(field.val.as_slice()).into_owned(),
              )
            })
            .collect();
          return Ok((frame.id, field_li));
        }
        FRAME_SETTINGS | FRAME_WINDOW_UPDATE | FRAME_PING => {}
        _ => {}
      }
    }
  }

  /// Waits for the next request `DATA` frame.
  pub async fn next_data(&mut self) -> IoResult<(u32, Vec<u8>)> {
    loop {
      let frame = self.read_frame().await?;
      match frame.kind {
        FRAME_DATA => return Ok((frame.id, frame.payload)),
        FRAME_SETTINGS | FRAME_WINDOW_UPDATE | FRAME_PING => {}
        _ => {}
      }
    }
  }

  /// Reads one gRPC frame and returns its compression flag and payload.
  pub async fn read_grpc_frame(&mut self) -> IoResult<(u8, Vec<u8>)> {
    let (_id, raw) = self.next_data().await?;
    let body = grpc_body(&raw)?;
    Ok((raw[0], body.to_vec()))
  }

  pub async fn read_msg<M: Message + Default>(&mut self) -> IoResult<M> {
    let (_, raw) = self.next_data().await?;
    let body = grpc_body(&raw)?;
    if raw[0] != 0 {
      return Err(IoError::new(ErrorKind::InvalidData));
    }
    M::decode(body).map_err(|_| IoError::new(ErrorKind::InvalidData))
  }

  /// Reads one gRPC message that may span several DATA frames.
  ///
  /// Each consumed DATA frame returns its flow-control credit so a request
  /// larger than one HTTP/2 frame can still be read.
  pub async fn read_grpc_message(&mut self) -> IoResult<(u32, Vec<u8>)> {
    let mut body = Vec::new();
    let mut stream_id = 0u32;
    loop {
      let frame = self.read_frame().await?;
      match frame.kind {
        FRAME_DATA => {
          if body.is_empty() {
            stream_id = frame.id;
          }
          let len = frame.payload.len();
          body.extend_from_slice(&frame.payload);
          if len > 0 {
            self.send_window(frame.id, len as u32).await?;
            self.send_window(0, len as u32).await?;
          }
          if body.len() >= 5 {
            let msg_len = u32::from_be_bytes([body[1], body[2], body[3], body[4]]) as usize;
            if body.len() >= 5 + msg_len {
              return Ok((stream_id, body[5..5 + msg_len].to_vec()));
            }
          }
        }
        FRAME_SETTINGS | FRAME_WINDOW_UPDATE | FRAME_PING => {}
        _ => {}
      }
    }
  }

  pub async fn send_head(
    &mut self,
    id: u32,
    field_li: &[(&str, &str)],
    end_stream: bool,
  ) -> IoResult<()> {
    let mut block = LocalBufMut::with_shared_cap(256);
    for &(name, val) in field_li {
      self.enc.encode_header(&mut block, name, val);
    }
    let flag = FLAG_END_HEADERS | if end_stream { FLAG_END_STREAM } else { 0 };
    let frame = Self::frame(FRAME_HEADERS, flag, id, block.as_slice());
    self.write_raw(&frame).await
  }

  pub async fn send_data(&mut self, id: u32, payload: &[u8], end_stream: bool) -> IoResult<()> {
    let flag = if end_stream { FLAG_END_STREAM } else { 0 };
    let frame = Self::frame(FRAME_DATA, flag, id, payload);
    self.write_raw(&frame).await
  }

  pub async fn send_window(&mut self, id: u32, inc: u32) -> IoResult<()> {
    let frame = Self::frame(FRAME_WINDOW_UPDATE, 0, id, &inc.to_be_bytes());
    self.write_raw(&frame).await
  }

  /// Answers the listed request ids with empty responses.
  pub async fn reply_empty(&mut self, id: u32, request_id_li: Vec<u64>) -> IoResult<()> {
    let response_li = request_id_li.iter().map(|_| empty_resp(0)).collect();
    let resp = BatchCommandsResponse {
      response_li,
      request_id_li,
      transport_layer_load: 0,
      health_feedback: None,
    };
    self.send_data(id, &grpc_payload(&resp), false).await
  }
}

/// Encodes one gRPC message with its five-byte prefix.
pub fn grpc_payload<M: Message>(msg: &M) -> Vec<u8> {
  grpc_frame(0, &msg.encode_to_vec())
}

/// Wraps an encoded payload with one gRPC frame flag.
pub fn grpc_frame(flag: u8, body: &[u8]) -> Vec<u8> {
  let mut out = Vec::with_capacity(5 + body.len());
  out.push(flag);
  out.extend_from_slice(&(body.len() as u32).to_be_bytes());
  out.extend_from_slice(body);
  out
}

pub fn header<'a>(field_li: &'a [(String, String)], name: &str) -> Option<&'a str> {
  field_li
    .iter()
    .find(|(key, _)| key == name)
    .map(|(_, val)| val.as_str())
}
