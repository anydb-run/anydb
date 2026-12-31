//! Raw volume format-header guard and single-pass empty-image verification.

use anydb_spi_obj::{ObjErr, ObjResult, VolKind, VolStore};
use hio_buf::{AlignedBuf, block_io_align};

use super::{
  DEFAULT_BLOCK_ALIGN, map_vol_err, read_vol_exact, read_vol_exact_into, usable_seg_count,
  write_superblock_quorum,
};
use crate::{
  seg_proto::{SUPERBLOCK_GUARD_SIZE, Superblock, verify_raw_volume_safe_to_format},
  vol::AlignedVolStore,
};

const EMPTY_SCAN_BUF_BYTES: usize = 1024 * 1024;

pub(crate) async fn verify_format_header<V: VolStore>(vol: &V) -> ObjResult<Vec<u8>> {
  let head = read_vol_exact(vol, 0, SUPERBLOCK_GUARD_SIZE).await?;
  verify_raw_volume_safe_to_format(&head).map_err(|e| ObjErr::Backend(Box::from(e.to_string())))?;
  Ok(head)
}

pub(crate) fn validate_empty_image_layout<V: VolStore>(vol: &V, seg_bytes: u64) -> ObjResult<u64> {
  let capacity = vol.capacity_byte();
  let align = vol.align_byte().max(DEFAULT_BLOCK_ALIGN);
  if usable_seg_count(capacity, seg_bytes) == 0 || !seg_bytes.is_multiple_of(u64::from(align)) {
    return Err(ObjErr::Backend("invalid raw image segment layout".into()));
  }
  Ok(capacity)
}

fn check_all_zero_slice(base_offset: u64, chunk: &[u8]) -> ObjResult<()> {
  static ZERO_BLOCK: [u8; DEFAULT_BLOCK_ALIGN as usize] = [0; DEFAULT_BLOCK_ALIGN as usize];
  // Compare blocks on the all-zero path. Locate a byte only on a mismatch.
  for (idx, block) in chunk.chunks(ZERO_BLOCK.len()).enumerate() {
    if block != &ZERO_BLOCK[..block.len()]
      && let Some(at) = block.iter().position(|&byte| byte != 0)
    {
      let pos = base_offset + (idx * ZERO_BLOCK.len() + at) as u64;
      return Err(ObjErr::Backend(
        format!("nonzero raw image data at byte {pos}").into(),
      ));
    }
  }
  Ok(())
}

pub(crate) async fn verify_format_header_aligned<V: AlignedVolStore>(vol: &V) -> ObjResult<()> {
  let req_align = (vol.align_byte() as usize).max(block_io_align());
  let abuf = AlignedBuf::try_with_zeroed_align(SUPERBLOCK_GUARD_SIZE, req_align)
    .map_err(|e| ObjErr::Backend(Box::from(e.to_string())))?;
  let (res, abuf) = vol.read_aligned(0, abuf, SUPERBLOCK_GUARD_SIZE).await;
  let got = res.map_err(map_vol_err)?;
  if got < SUPERBLOCK_GUARD_SIZE {
    return Err(ObjErr::Corrupt {
      expected: SUPERBLOCK_GUARD_SIZE as u32,
      actual: got as u32,
    });
  }
  verify_raw_volume_safe_to_format(&abuf.as_slice()[..SUPERBLOCK_GUARD_SIZE])
    .map_err(|e| ObjErr::Backend(Box::from(e.to_string())))
}

pub(crate) async fn verify_empty_image_aligned<V: AlignedVolStore>(
  vol: &V,
  seg_bytes: u64,
  scan_buf: &mut Option<AlignedBuf>,
  stopped: impl Fn() -> bool,
) -> ObjResult<()> {
  let capacity = validate_empty_image_layout(vol, seg_bytes)?;
  if stopped() {
    return Err(ObjErr::Cancelled);
  }
  let buf_cap = (capacity.min(EMPTY_SCAN_BUF_BYTES as u64) as usize).max(SUPERBLOCK_GUARD_SIZE);
  let req_align = (vol.align_byte() as usize).max(block_io_align());
  let mut abuf = match scan_buf.take() {
    Some(existing) if existing.cap() >= buf_cap && existing.align() >= req_align => existing,
    _ => AlignedBuf::try_with_zeroed_align(buf_cap, req_align)
      .map_err(|e| ObjErr::Backend(Box::from(e.to_string())))?,
  };

  let mut offset = 0_u64;
  let mut scan_res = Ok(());
  while offset < capacity {
    if stopped() {
      scan_res = Err(ObjErr::Cancelled);
      break;
    }
    let len = (capacity - offset).min(buf_cap as u64) as usize;
    let (res, returned) = vol.read_aligned(offset, abuf, len).await;
    abuf = returned;
    let got = match res {
      Ok(n) => n,
      Err(err) => {
        scan_res = Err(map_vol_err(err));
        break;
      }
    };
    if got < len {
      scan_res = Err(ObjErr::Corrupt {
        expected: len as u32,
        actual: got as u32,
      });
      break;
    }
    let chunk = &abuf.as_slice()[..len];
    if offset == 0 {
      if let Err(err) = verify_raw_volume_safe_to_format(&chunk[..SUPERBLOCK_GUARD_SIZE]) {
        scan_res = Err(ObjErr::Backend(Box::from(err.to_string())));
        break;
      }
      if len > SUPERBLOCK_GUARD_SIZE
        && let Err(err) = check_all_zero_slice(
          SUPERBLOCK_GUARD_SIZE as u64,
          &chunk[SUPERBLOCK_GUARD_SIZE..],
        )
      {
        scan_res = Err(err);
        break;
      }
    } else if let Err(err) = check_all_zero_slice(offset, chunk) {
      scan_res = Err(err);
      break;
    }
    offset += len as u64;
  }
  *scan_buf = Some(abuf);
  scan_res
}

pub(crate) async fn verify_empty_image_with_stop<V: VolStore>(
  vol: &V,
  seg_bytes: u64,
  stopped: impl Fn() -> bool,
) -> ObjResult<()> {
  let capacity = validate_empty_image_layout(vol, seg_bytes)?;
  if stopped() {
    return Err(ObjErr::Cancelled);
  }
  let mut scratch = verify_format_header(vol).await?;
  let mut offset = SUPERBLOCK_GUARD_SIZE as u64;
  while offset < capacity {
    if stopped() {
      return Err(ObjErr::Cancelled);
    }
    let len = (capacity - offset).min(SUPERBLOCK_GUARD_SIZE as u64) as usize;
    let chunk = read_vol_exact_into(vol, offset, len, &mut scratch).await?;
    check_all_zero_slice(offset, chunk)?;
    offset += len as u64;
  }
  Ok(())
}

pub(crate) async fn verify_empty_image<V: VolStore>(vol: &V, seg_bytes: u64) -> ObjResult<()> {
  verify_empty_image_with_stop(vol, seg_bytes, || false).await
}

pub(crate) async fn guard_and_format_superblock_aligned<V: AlignedVolStore>(
  vol: &V,
  cluster_uuid: [u8; 16],
  vol_uuid: [u8; 16],
  seg_bytes: u64,
  empty_verified: bool,
) -> ObjResult<Superblock> {
  if !empty_verified {
    if vol.vol_kind() == VolKind::RawBlock {
      let mut scan_buf = None;
      verify_empty_image_aligned(vol, seg_bytes, &mut scan_buf, || false).await?;
    } else {
      verify_format_header_aligned(vol).await?;
    }
  }
  let mut sb = Superblock::new(
    cluster_uuid,
    vol_uuid,
    vol.capacity_byte(),
    seg_bytes,
    vol.align_byte().max(DEFAULT_BLOCK_ALIGN),
  );
  write_superblock_quorum(vol, &mut sb).await?;
  Ok(sb)
}

pub(crate) async fn guard_and_format_superblock<V: VolStore>(
  vol: &V,
  cluster_uuid: [u8; 16],
  vol_uuid: [u8; 16],
  seg_bytes: u64,
  empty_verified: bool,
) -> ObjResult<Superblock> {
  if !empty_verified {
    if vol.vol_kind() == VolKind::RawBlock {
      verify_empty_image(vol, seg_bytes).await?;
    } else {
      verify_format_header(vol).await?;
    }
  }
  let mut sb = Superblock::new(
    cluster_uuid,
    vol_uuid,
    vol.capacity_byte(),
    seg_bytes,
    vol.align_byte().max(DEFAULT_BLOCK_ALIGN),
  );
  write_superblock_quorum(vol, &mut sb).await?;
  Ok(sb)
}
