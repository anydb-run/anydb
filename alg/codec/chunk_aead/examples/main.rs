use std::error::Error;

use chunk_aead::{
  AeadAlg, ChunkCfg, ChunkCoalescer, ChunkHeader, Dek, EnvelopeHeader, KeyWrapper, LocalKeyWrapper,
  open_chunked_slice,
};

fn main() -> Result<(), Box<dyn Error>> {
  let master_key = [0x2au8; 32];
  let kms = LocalKeyWrapper::new(AeadAlg::Aes256Gcm, 1, master_key)?;

  let aad = b"bucket=42/object=ledger.bin";
  let dek = Dek::generate()?;
  let env_raw = kms.wrap_dek(aad, &dek)?.encode()?;

  let payload = vec![0x5cu8; 160_000];
  let cfg = ChunkCfg::default();
  let mut coalescer = ChunkCoalescer::new(cfg, Some((&dek, aad)), payload.len() as u64)?;

  coalescer.push_owned_chunk(payload.clone())?;
  let mut sealed = Vec::new();
  while coalescer.pump_pending()? {
    while let Some(block) = coalescer.pop_ready_chunk() {
      sealed.extend_from_slice(&block);
    }
  }
  coalescer.finish()?;
  while let Some(block) = coalescer.pop_ready_chunk() {
    sealed.extend_from_slice(&block);
  }
  let stats = coalescer.into_stats();

  let env = EnvelopeHeader::decode(&env_raw)?;
  let unwrapped_dek = kms.unwrap_dek(aad, &env)?;
  let hdr = ChunkHeader::decode(&sealed)?;
  let (req, span) = hdr.slice_req(60_000, 140_000)?;
  let s_off = span.sealed_off as usize;
  let s_end = s_off + span.sealed_len as usize;

  let mut slice_out = Vec::new();
  open_chunked_slice(
    &unwrapped_dek,
    aad,
    req,
    &sealed[s_off..s_end],
    &mut slice_out,
  )?;

  assert_eq!(slice_out, &payload[60_000..=140_000]);
  println!(
    "plain_bytes={} stored_bytes={} crc32c={:#010x} slice_bytes={}",
    stats.plain_total,
    stats.stored_total,
    stats.crc32c,
    slice_out.len()
  );
  Ok(())
}
