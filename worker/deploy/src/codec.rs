//! Explicit chunk payload encoding with a 10 percent text compression threshold.

use core::cell::RefCell;

use anydb_spi_worker::WorkerChunkKind;
use crc32c_simd::crc32c;
use tier_codec::{CodecKind, LocalTierCodec, TierProfile};

use crate::manifest::{DeployErr, DeployResult, ENCODING_IDENTITY, ENCODING_LZ4, is_text_chunk};

const FRAME_OVERHEAD: usize = 1 + 4 + 4;

thread_local! {
  static WORKER_CODEC: RefCell<Option<LocalTierCodec>> = const { RefCell::new(None) };
}

fn with_codec<T>(f: impl FnOnce(&mut LocalTierCodec) -> DeployResult<T>) -> DeployResult<T> {
  let mut f = Some(f);
  if let Ok(Some(res)) = WORKER_CODEC.try_with(|cell| {
    let Ok(mut slot) = cell.try_borrow_mut() else {
      return None;
    };
    if slot.is_none() {
      match LocalTierCodec::new() {
        Ok(codec) => *slot = Some(codec),
        Err(err) => {
          return Some(Err(DeployErr::Codec(
            format!("codec init failed: {err}").into(),
          )));
        }
      }
    }
    let codec = slot.as_mut()?;
    let func = f.take()?;
    Some(func(codec))
  }) {
    return res;
  }
  let mut codec = LocalTierCodec::new()
    .map_err(|err| DeployErr::Codec(format!("codec init failed: {err}").into()))?;
  let Some(func) = f.take() else {
    return Err(DeployErr::Codec("codec closure consumed".into()));
  };
  func(&mut codec)
}

/// Encodes one chunk payload, storing text verbatim unless compression saves at least 10 percent.
pub fn encode_chunk(data: &[u8], kind: WorkerChunkKind) -> DeployResult<(Vec<u8>, String)> {
  if !is_text_chunk(kind) || data.is_empty() {
    return Ok((data.to_vec(), String::from(ENCODING_IDENTITY)));
  }
  let raw_len =
    u32::try_from(data.len()).map_err(|_| DeployErr::Codec("chunk exceeds u32 length".into()))?;
  let frame = with_codec(|codec| {
    let encoded = codec
      .encode_ref(data, TierProfile::Hot, false)
      .map_err(|err| DeployErr::Codec(format!("lz4 encode failed: {err}").into()))?;
    let mut out = Vec::with_capacity(5 + encoded.payload.len() + 4);
    out.push(encoded.codec.tag());
    out.extend_from_slice(&raw_len.to_le_bytes());
    out.extend_from_slice(encoded.payload);
    let sum = crc32c(&out);
    out.extend_from_slice(&sum.to_le_bytes());
    Ok(out)
  })?;
  let saving_enough = frame.len().saturating_mul(100) <= data.len().saturating_mul(90);
  if saving_enough {
    Ok((frame, String::from(ENCODING_LZ4)))
  } else {
    Ok((data.to_vec(), String::from(ENCODING_IDENTITY)))
  }
}

/// Decodes one stored chunk payload according to its explicit encoding marker.
pub fn decode_chunk(raw: &[u8], encoding: &str) -> DeployResult<Vec<u8>> {
  match encoding {
    "" | ENCODING_IDENTITY => Ok(raw.to_vec()),
    ENCODING_LZ4 => {
      if raw.len() < FRAME_OVERHEAD {
        return Err(DeployErr::Codec(
          "lz4 decode failed: truncated frame".into(),
        ));
      }
      let body_end = raw.len() - 4;
      let expected_crc = u32::from_le_bytes([
        raw[body_end],
        raw[body_end + 1],
        raw[body_end + 2],
        raw[body_end + 3],
      ]);
      if crc32c(&raw[..body_end]) != expected_crc {
        return Err(DeployErr::Codec(
          "lz4 decode failed: crc32c mismatch".into(),
        ));
      }
      let kind = CodecKind::from_tag(raw[0])
        .map_err(|err| DeployErr::Codec(format!("lz4 decode failed: {err}").into()))?;
      let raw_len = u32::from_le_bytes([raw[1], raw[2], raw[3], raw[4]]) as usize;
      with_codec(|codec| {
        codec
          .decode(kind, &raw[5..body_end], raw_len)
          .map_err(|err| DeployErr::Codec(format!("lz4 decode failed: {err}").into()))
      })
    }
    other => Err(DeployErr::ChunkMismatch(
      format!("unsupported chunk encoding `{other}`").into(),
    )),
  }
}
