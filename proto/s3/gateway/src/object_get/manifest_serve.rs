//! O(log P) binary-searched `PartManifest` streaming & Range serving for plaintext and SSE (`GV6_45`).

use anydb_obj_s3::ObjectCurrentRecord;
use anydb_spi_kv::{CdcSource, KvStore};
use anydb_spi_obj::{
  DEFAULT_CHUNK_BYTE, MAX_INFLIGHT_CHUNKS, MAX_SMALL_OBJ_BYTE, ObjStore, ObjStreamStore,
};
use anydb_spi_type::TenantId;
use anydb_tenant::ResourceRecord;
use chunk_aead::{CHUNK_HDR_LEN, ChunkHeader};
use crc32c_simd::{crc32c, crc32c_append};
use hio::{
  buf::LocalBuf,
  spawn_local,
  srv::{ChunkTx, Response, StatusCode, StreamBody},
};

use crate::{
  auth::{QueryParams, now_ms},
  checksum::{
    ChunkedOpenReq, content_range_header, decode_and_check_chunk_header, map_chunk_err,
    open_chunked_stored_checked, sse_part_aad,
  },
  error::{S3ErrCode, S3Error, S3Result},
  meta::{ManifestPartEntry, ObjectExtraMeta, PartManifest, S3Store, format_upload_id},
  object::apply_object_headers,
  ssec_mp::{
    SsecChunkSpanReq, read_range_checked_with, read_range_checked_with_session,
    read_ssec_chunk_span, stream_ssec_chunk_span,
  },
  usage_quota::{S3QuotaLeaseSpi, S3UsageSink},
};

pub(super) struct ManifestServeSpec<'a> {
  pub(super) res: &'a ResourceRecord,
  pub(super) key: &'a str,
  pub(super) query: &'a QueryParams,
  pub(super) cur: &'a ObjectCurrentRecord,
  pub(super) extra: &'a ObjectExtraMeta,
  pub(super) manifest: &'a PartManifest,
  pub(super) etag: &'a str,
  pub(super) dec_key: Option<[u8; 32]>,
  pub(super) status: StatusCode,
  pub(super) range_bounds: Option<(u64, u64)>,
  pub(super) slice_len: u64,
}

fn checked_range_usize(val: u64) -> S3Result<usize> {
  usize::try_from(val).map_err(|_| S3Error::new(S3ErrCode::InvalidRange, "range offset overflow"))
}

async fn send_buf(tx: &ChunkTx, buf: Vec<u8>) -> S3Result<()> {
  tx.send(LocalBuf::from_vec(buf))
    .await
    .map_err(|_| S3Error::new(S3ErrCode::RequestTimeout, "client closed stream"))
}

async fn load_manifest_part_hdr<O: ObjStore>(
  obj: &O,
  entry: &ManifestPartEntry,
) -> S3Result<ChunkHeader> {
  let Some(coord) = entry.blob_coord else {
    return Err(S3Error::new(
      S3ErrCode::InternalError,
      "manifest inline encrypted part has no ObjStore blob",
    ));
  };
  let obj_key = coord.to_obj_key()?;
  let peek_len = u32::try_from(entry.stored_len.min(CHUNK_HDR_LEN as u64))
    .map_err(|_| S3Error::new(S3ErrCode::InternalError, "chunk header length overflow"))?;
  let hdr_raw = read_range_checked_with(
    obj,
    &obj_key,
    0,
    peek_len,
    "short read probing manifest part CHKAEAD1 header",
  )
  .await?;
  let hdr = decode_and_check_chunk_header(&hdr_raw, entry.plain_len)?;
  let exp_stored = hdr.total_sealed_len().map_err(map_chunk_err)?;
  if exp_stored != entry.stored_len {
    return Err(S3Error::new(
      S3ErrCode::InternalError,
      "manifest encrypted part stored length mismatch",
    ));
  }
  Ok(hdr)
}

async fn read_plain_entry_slice<O: ObjStore>(
  obj: &O,
  entry: &ManifestPartEntry,
  p_start: u64,
  p_end: u64,
  out: &mut Vec<u8>,
) -> S3Result<()> {
  let Some(coord) = entry.blob_coord else {
    let s = checked_range_usize(p_start)?;
    let e = checked_range_usize(p_end)?;
    let slice = entry.inline_data.get(s..=e).ok_or_else(|| {
      S3Error::new(
        S3ErrCode::InternalError,
        "manifest inline slice out of bounds",
      )
    })?;
    out.extend_from_slice(slice);
    return Ok(());
  };
  let obj_key = coord.to_obj_key()?;
  let total = p_end - p_start + 1;
  if total <= DEFAULT_CHUNK_BYTE as u64 {
    let len = u32::try_from(total)
      .map_err(|_| S3Error::new(S3ErrCode::InvalidRange, "part read length overflow"))?;
    let chunk = read_range_checked_with(
      obj,
      &obj_key,
      p_start,
      len,
      "short read on plaintext manifest part",
    )
    .await?;
    out.extend_from_slice(&chunk);
    return Ok(());
  }
  let session = obj.open_read_session(&obj_key).await?;
  let mut off = p_start;
  let end_excl = p_end + 1;
  while off < end_excl {
    let rem = (end_excl - off).min(DEFAULT_CHUNK_BYTE as u64);
    let len = u32::try_from(rem)
      .map_err(|_| S3Error::new(S3ErrCode::InternalError, "chunk read length overflow"))?;
    let chunk = read_range_checked_with_session(
      obj,
      &session,
      off,
      len,
      "short read streaming plaintext manifest part",
    )
    .await?;
    off = off.saturating_add(chunk.len() as u64);
    out.extend_from_slice(&chunk);
  }
  Ok(())
}

async fn stream_plain_manifest<O: ObjStore + 'static>(
  obj: &O,
  matching: &[ManifestPartEntry],
  start: u64,
  end: u64,
  expected_crc: Option<u32>,
  tx: &ChunkTx,
) -> S3Result<()> {
  let mut crc_acc = 0_u32;
  for entry in matching {
    if tx.is_closed() {
      return Ok(());
    }
    let p_start = start.saturating_sub(entry.plain_off);
    let p_end = end.saturating_sub(entry.plain_off).min(entry.plain_len - 1);
    let Some(coord) = entry.blob_coord else {
      let s = checked_range_usize(p_start)?;
      let e = checked_range_usize(p_end)?;
      let slice = entry.inline_data.get(s..=e).ok_or_else(|| {
        S3Error::new(
          S3ErrCode::InternalError,
          "manifest inline slice out of bounds",
        )
      })?;
      if expected_crc.is_some() {
        crc_acc = crc32c_append(crc_acc, slice);
      }
      send_buf(tx, slice.to_vec()).await?;
      continue;
    };
    let obj_key = coord.to_obj_key()?;
    let end_excl = p_end + 1;
    let total = end_excl - p_start;
    if total <= DEFAULT_CHUNK_BYTE as u64 {
      let len = u32::try_from(total)
        .map_err(|_| S3Error::new(S3ErrCode::InternalError, "chunk read length overflow"))?;
      let chunk = read_range_checked_with(
        obj,
        &obj_key,
        p_start,
        len,
        "short read streaming plaintext manifest part",
      )
      .await?;
      if expected_crc.is_some() {
        crc_acc = crc32c_append(crc_acc, &chunk);
      }
      send_buf(tx, chunk).await?;
      continue;
    }
    let session = obj.open_read_session(&obj_key).await?;
    let mut off = p_start;
    while off < end_excl {
      let rem = (end_excl - off).min(DEFAULT_CHUNK_BYTE as u64);
      let len = u32::try_from(rem)
        .map_err(|_| S3Error::new(S3ErrCode::InternalError, "chunk read length overflow"))?;
      let chunk = read_range_checked_with_session(
        obj,
        &session,
        off,
        len,
        "short read streaming plaintext manifest part",
      )
      .await?;
      off = off.saturating_add(chunk.len() as u64);
      if expected_crc.is_some() {
        crc_acc = crc32c_append(crc_acc, &chunk);
      }
      send_buf(tx, chunk).await?;
    }
  }
  if let Some(exp) = expected_crc
    && crc_acc != exp
  {
    return Err(S3Error::new(
      S3ErrCode::InternalError,
      "manifest plaintext object CRC32C mismatch",
    ));
  }
  Ok(())
}

impl<
  B: KvStore + CdcSource + Clone + 'static,
  O: ObjStore + ObjStreamStore + Clone + 'static,
  S: S3UsageSink + 'static,
  L: S3QuotaLeaseSpi + 'static,
> S3Store<B, O, S, L>
{
  pub(super) async fn serve_manifest_object(
    &self,
    spec: ManifestServeSpec<'_>,
  ) -> S3Result<Response> {
    let ManifestServeSpec {
      res,
      key,
      query,
      cur,
      extra,
      manifest,
      etag,
      dec_key,
      status,
      range_bounds,
      slice_len,
    } = spec;
    let total_plain_len = cur.size_byte;
    let (start, end) = match range_bounds {
      Some(bounds) => bounds,
      None => (0, total_plain_len.saturating_sub(1)),
    };
    let first_idx = manifest
      .parts
      .partition_point(|p| p.plain_off.saturating_add(p.plain_len) <= start);
    let mut matching = Vec::new();
    for entry in manifest.parts.iter().skip(first_idx) {
      if entry.plain_off > end {
        break;
      }
      if entry.plain_len > 0 {
        matching.push(entry.clone());
      }
    }
    let mut resp = if total_plain_len == 0 || matching.is_empty() {
      Response::from_vec(status, Vec::new())
    } else if let Some(ssec_key) = dec_key {
      let sse_alg = extra.sse.sse_alg();
      let kms_key_id = extra.sse.kms_key_id().to_owned();
      let uid_str = format_upload_id(manifest.upload_id);
      if slice_len <= MAX_SMALL_OBJ_BYTE as u64 {
        let mut out = Vec::with_capacity(checked_range_usize(slice_len)?);
        for entry in &matching {
          let p_start = start.saturating_sub(entry.plain_off);
          let p_end = end.saturating_sub(entry.plain_off).min(entry.plain_len - 1);
          let part_aad = sse_part_aad(
            res.resource_id,
            key,
            sse_alg,
            &kms_key_id,
            &uid_str,
            entry.part_number,
          )?;
          if let Some(coord) = entry.blob_coord {
            let hdr = load_manifest_part_hdr(&self.obj, entry).await?;
            let obj_key = coord.to_obj_key()?;
            read_ssec_chunk_span(
              &self.obj,
              &SsecChunkSpanReq {
                obj_key: &obj_key,
                ssec_key: &ssec_key,
                aad: &part_aad,
                data_off: 0,
                hdr,
                p_start,
                p_end,
              },
              &mut out,
            )
            .await?;
          } else {
            let plain = open_chunked_stored_checked(
              &ChunkedOpenReq {
                key: &ssec_key,
                bucket_id: res.resource_id,
                obj_key: key,
                sse_alg,
                kms_key_id: &kms_key_id,
                aad: &part_aad,
                multipart_parts: 0,
                expected_plain_len: Some(entry.plain_len),
              },
              &entry.inline_data,
            )?;
            let s = checked_range_usize(p_start)?;
            let e = checked_range_usize(p_end)?;
            let slice = plain.get(s..=e).ok_or_else(|| {
              S3Error::new(S3ErrCode::InvalidRange, "encrypted slice out of bounds")
            })?;
            out.extend_from_slice(slice);
          }
        }
        Response::from_vec(status, out)
      } else {
        let mut first_hdr_opt = if matching[0].blob_coord.is_some() {
          Some(load_manifest_part_hdr(&self.obj, &matching[0]).await?)
        } else {
          None
        };
        let (tx, stream_body) = StreamBody::channel(MAX_INFLIGHT_CHUNKS);
        let obj = self.obj.clone();
        let bucket_id = res.resource_id;
        let key_owned = key.to_owned();
        spawn_local(async move {
          for entry in &matching {
            if tx.is_closed() {
              break;
            }
            let p_start = start.saturating_sub(entry.plain_off);
            let p_end = end.saturating_sub(entry.plain_off).min(entry.plain_len - 1);
            let part_aad = match sse_part_aad(
              bucket_id,
              &key_owned,
              sse_alg,
              &kms_key_id,
              &uid_str,
              entry.part_number,
            ) {
              Ok(aad) => aad,
              Err(err) => {
                log::error!(
                  "s3 manifest SSE-C multipart AAD build failed: {}",
                  err.message()
                );
                tx.abort();
                break;
              }
            };
            let res = if let Some(coord) = entry.blob_coord {
              let hdr_res = match first_hdr_opt.take() {
                Some(hdr) => Ok(hdr),
                None => load_manifest_part_hdr(&obj, entry).await,
              };
              match (hdr_res, coord.to_obj_key()) {
                (Ok(hdr), Ok(obj_key)) => {
                  stream_ssec_chunk_span(
                    &obj,
                    &SsecChunkSpanReq {
                      obj_key: &obj_key,
                      ssec_key: &ssec_key,
                      aad: &part_aad,
                      data_off: 0,
                      hdr,
                      p_start,
                      p_end,
                    },
                    &tx,
                  )
                  .await
                }
                (Err(err), _) | (_, Err(err)) => Err(err),
              }
            } else {
              first_hdr_opt = None;
              match open_chunked_stored_checked(
                &ChunkedOpenReq {
                  key: &ssec_key,
                  bucket_id,
                  obj_key: &key_owned,
                  sse_alg,
                  kms_key_id: &kms_key_id,
                  aad: &part_aad,
                  multipart_parts: 0,
                  expected_plain_len: Some(entry.plain_len),
                },
                &entry.inline_data,
              ) {
                Ok(plain) => match (checked_range_usize(p_start), checked_range_usize(p_end)) {
                  (Ok(s), Ok(e)) => match plain.get(s..=e) {
                    Some(slice) => send_buf(&tx, slice.to_vec()).await.map(|()| true),
                    None => Err(S3Error::new(
                      S3ErrCode::InvalidRange,
                      "encrypted slice out of bounds",
                    )),
                  },
                  (Err(err), _) | (_, Err(err)) => Err(err),
                },
                Err(err) => Err(err),
              }
            };
            match res {
              Ok(true) => {}
              Ok(false) => break,
              Err(_) => {
                tx.abort();
                break;
              }
            }
          }
          drop(tx);
        })
        .detach();
        Response::stream_with(status, stream_body)
      }
    } else if slice_len <= MAX_SMALL_OBJ_BYTE as u64 {
      let mut out = Vec::with_capacity(checked_range_usize(slice_len)?);
      for entry in &matching {
        let p_start = start.saturating_sub(entry.plain_off);
        let p_end = end.saturating_sub(entry.plain_off).min(entry.plain_len - 1);
        read_plain_entry_slice(&self.obj, entry, p_start, p_end, &mut out).await?;
      }
      if range_bounds.is_none() && extra.crc32c != 0 && crc32c(&out) != extra.crc32c {
        return Err(S3Error::new(
          S3ErrCode::InternalError,
          "manifest plaintext object CRC32C mismatch",
        ));
      }
      Response::from_vec(status, out)
    } else {
      let expected_crc = (range_bounds.is_none() && extra.crc32c != 0).then_some(extra.crc32c);
      let (tx, stream_body) = StreamBody::channel(MAX_INFLIGHT_CHUNKS);
      let obj = self.obj.clone();
      spawn_local(async move {
        if let Err(err) =
          stream_plain_manifest(&obj, &matching, start, end, expected_crc, &tx).await
        {
          log::error!("s3 manifest stream get failed: {}", err.message());
          tx.abort();
        }
        drop(tx);
      })
      .detach();
      Response::stream_with(status, stream_body)
    };
    if let Some((rs, re)) = range_bounds {
      resp = resp.header(
        "content-range",
        content_range_header(rs, re, total_plain_len),
      );
    }
    let Some(tid) = TenantId::new(res.tenant_id) else {
      return Err(S3Error::new(
        S3ErrCode::InternalError,
        "invalid bucket tenant_id",
      ));
    };
    self.record_read_usage(tid, res, slice_len, now_ms());
    Ok(apply_object_headers(
      resp,
      query,
      etag,
      cur.updated_ms,
      cur.version_seq,
      Some(extra),
    ))
  }
}
