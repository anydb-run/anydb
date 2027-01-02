//! Valkey-compatible HyperLogLog binary codec and command execution.
use anydb_spi_kv::{KvStore, KvTxn};
use anydb_valkey_lua::ScriptReply as Reply;
use anydb_valkey_proto::CmdArg;

use super::{Batch, Failure, OK, Result, SYNTAX, TAG_STRING, WRONGTYPE, key, pack, split};
use crate::Access;

const HLL_MAGIC: &[u8; 4] = b"HYLL";
const HLL_HDR_SIZE: usize = 16;
const HLL_P: u32 = 14;
const HLL_Q: u32 = 64 - HLL_P;
const HLL_REGISTERS: usize = 1 << HLL_P;
const HLL_P_MASK: u64 = (HLL_REGISTERS as u64) - 1;
const HLL_BITS: usize = 6;
const HLL_REGISTER_MAX: u8 = (1 << HLL_BITS) - 1;
const HLL_DENSE_BODY: usize = HLL_REGISTERS * HLL_BITS / 8;
const HLL_DENSE_SIZE: usize = HLL_HDR_SIZE + HLL_DENSE_BODY;
const HLL_DENSE: u8 = 0;
const HLL_SPARSE: u8 = 1;
const HLL_INVALID_CARD_BIT: u8 = 1 << 7;
const HLL_SPARSE_XZERO_BIT: u8 = 0x40;
const HLL_SPARSE_VAL_BIT: u8 = 0x80;
const HLL_SPARSE_ZERO_MAX_LEN: usize = 64;
const HLL_SPARSE_XZERO_MAX_LEN: usize = 16_384;
const HLL_SPARSE_VAL_MAX_LEN: usize = 4;
const HLL_SPARSE_VAL_MAX_VALUE: u8 = 32;
const HLL_SPARSE_MAX_BYTES: usize = 3000;
const HLL_ALPHA_INF: f64 = 0.721_347_520_444_481_7;
const MURMUR_SEED: u64 = 0xadc8_3b19;
const MURMUR_M: u64 = 0xc6a4_a793_5bd1_e995;
const MURMUR_R: u32 = 47;

const INVALID_HLL: Failure =
  Failure::Command("WRONGTYPE Key is not a valid HyperLogLog string value.");
const CORRUPTED_HLL: Failure = Failure::Command("INVALIDOBJ Corrupted HLL object detected");

#[derive(Clone, Copy)]
pub(super) enum HllCmd {
  Pfadd,
  Pfcount,
  Pfmerge,
}

enum Regs {
  Sparse(Vec<(u8, u16)>),
  Dense(Vec<u8>),
}

fn murmur64a(data: &[u8], seed: u64) -> u64 {
  let mut h = seed ^ (data.len() as u64).wrapping_mul(MURMUR_M);
  let (blocks, tail) = data.as_chunks::<8>();
  for &block in blocks {
    let mut k = u64::from_le_bytes(block);
    k = k.wrapping_mul(MURMUR_M);
    k ^= k >> MURMUR_R;
    k = k.wrapping_mul(MURMUR_M);
    h ^= k;
    h = h.wrapping_mul(MURMUR_M);
  }
  if !tail.is_empty() {
    for (i, &byte) in tail.iter().enumerate().rev() {
      h ^= u64::from(byte) << (i * 8);
    }
    h = h.wrapping_mul(MURMUR_M);
  }
  h ^= h >> MURMUR_R;
  h = h.wrapping_mul(MURMUR_M);
  h ^= h >> MURMUR_R;
  h
}

fn pat_len(ele: &[u8]) -> (usize, u8) {
  let hash = murmur64a(ele, MURMUR_SEED);
  let idx = (hash & HLL_P_MASK) as usize;
  // Set the sentinel bit at position HLL_Q so the run count stays in 1..=51.
  let rest = (hash >> HLL_P) | (1_u64 << HLL_Q);
  (idx, (rest.trailing_zeros() + 1) as u8)
}

fn validate_hll(raw: &[u8]) -> Result<(u8, &[u8])> {
  let Some((hdr, body)) = raw.split_at_checked(HLL_HDR_SIZE) else {
    return Err(INVALID_HLL);
  };
  if &hdr[..4] != HLL_MAGIC {
    return Err(INVALID_HLL);
  }
  let encoding = hdr[4];
  match encoding {
    HLL_DENSE if raw.len() == HLL_DENSE_SIZE => Ok((HLL_DENSE, body)),
    HLL_SPARSE => Ok((HLL_SPARSE, body)),
    _ => Err(INVALID_HLL),
  }
}

fn cached_card(raw: &[u8]) -> Option<u64> {
  let bytes: [u8; 8] = raw.get(8..16)?.try_into().ok()?;
  if bytes[7] & HLL_INVALID_CARD_BIT != 0 {
    return None;
  }
  Some(u64::from_le_bytes(bytes))
}

fn write_header(out: &mut [u8], encoding: u8, invalid_card: bool) {
  out[..4].copy_from_slice(HLL_MAGIC);
  out[4] = encoding;
  out[5..16].fill(0);
  if invalid_card {
    out[15] = HLL_INVALID_CARD_BIT;
  }
}

fn empty_sparse() -> Vec<u8> {
  let mut out = vec![0_u8; HLL_HDR_SIZE + 2];
  write_header(&mut out, HLL_SPARSE, false);
  let enc = HLL_SPARSE_XZERO_MAX_LEN - 1;
  out[HLL_HDR_SIZE] = HLL_SPARSE_XZERO_BIT | ((enc >> 8) as u8);
  out[HLL_HDR_SIZE + 1] = (enc & 0xff) as u8;
  out
}

fn empty_dense() -> Vec<u8> {
  let mut out = vec![0_u8; HLL_DENSE_SIZE];
  write_header(&mut out, HLL_DENSE, true);
  out
}

fn dense_get(regs: &[u8], idx: usize) -> u8 {
  let byte = idx * HLL_BITS / 8;
  let fb = (idx * HLL_BITS) & 7;
  let b0 = regs[byte];
  let b1 = if fb > 2 {
    regs[byte + 1] << (8 - fb)
  } else {
    0
  };
  ((b0 >> fb) | b1) & HLL_REGISTER_MAX
}

fn dense_set(regs: &mut [u8], idx: usize, val: u8) -> bool {
  if val <= dense_get(regs, idx) {
    return false;
  }
  let byte = idx * HLL_BITS / 8;
  let fb = (idx * HLL_BITS) & 7;
  let v = val & HLL_REGISTER_MAX;
  regs[byte] = (regs[byte] & !(HLL_REGISTER_MAX << fb)) | (v << fb);
  if fb > 2 {
    let fb8 = 8 - fb;
    regs[byte + 1] = (regs[byte + 1] & !(HLL_REGISTER_MAX >> fb8)) | (v >> fb8);
  }
  true
}

fn visit_sparse(body: &[u8], mut f: impl FnMut(usize, u8, usize)) -> Result<()> {
  let mut at = 0_usize;
  let mut idx = 0_usize;
  while let Some(&op) = body.get(at) {
    at += 1;
    let (val, len) = if op & HLL_SPARSE_VAL_BIT != 0 {
      (((op >> 2) & 0x1f) + 1, usize::from(op & 0x03) + 1)
    } else if op & HLL_SPARSE_XZERO_BIT != 0 {
      let Some(&next) = body.get(at) else {
        return Err(CORRUPTED_HLL);
      };
      at += 1;
      let enc = (usize::from(op & 0x3f) << 8) | usize::from(next);
      (0, enc + 1)
    } else {
      (0, usize::from(op & 0x3f) + 1)
    };
    if idx + len > HLL_REGISTERS {
      return Err(CORRUPTED_HLL);
    }
    f(idx, val, len);
    idx += len;
  }
  if idx != HLL_REGISTERS {
    return Err(CORRUPTED_HLL);
  }
  Ok(())
}

fn push_run(runs: &mut Vec<(u8, u16)>, val: u8, len: u16) {
  if len == 0 {
    return;
  }
  if let Some(last) = runs.last_mut()
    && last.0 == val
  {
    last.1 += len;
  } else {
    runs.push((val, len));
  }
}

fn decode_runs(body: &[u8]) -> Result<Vec<(u8, u16)>> {
  let mut runs: Vec<(u8, u16)> = Vec::new();
  visit_sparse(body, |_idx, val, len| {
    push_run(&mut runs, val, len as u16);
  })?;
  Ok(runs)
}

fn merge_runs_updates(runs: &mut Vec<(u8, u16)>, updates: &[(usize, u8)]) -> bool {
  let mut next = Vec::with_capacity(runs.len() + updates.len());
  let mut changed = false;
  let mut pos = 0_usize;
  let mut u = 0_usize;
  for &(r_val, r_len) in runs.iter() {
    let run_end = pos + usize::from(r_len);
    let mut cur = pos;
    while u < updates.len() && updates[u].0 < run_end {
      let (idx, val) = updates[u];
      u += 1;
      if idx < cur {
        continue;
      }
      if idx > cur {
        push_run(&mut next, r_val, (idx - cur) as u16);
      }
      let out_val = if val > r_val {
        changed = true;
        val
      } else {
        r_val
      };
      push_run(&mut next, out_val, 1);
      cur = idx + 1;
    }
    if run_end > cur {
      push_run(&mut next, r_val, (run_end - cur) as u16);
    }
    pos = run_end;
  }
  *runs = next;
  changed
}

fn merge_run_lists(left: &[(u8, u16)], right: &[(u8, u16)]) -> Vec<(u8, u16)> {
  let mut out = Vec::with_capacity(left.len() + right.len());
  let mut li = 0_usize;
  let mut ri = 0_usize;
  let mut l_rem = left.first().map_or(0, |r| r.1);
  let mut r_rem = right.first().map_or(0, |r| r.1);
  while li < left.len() && ri < right.len() {
    let take = l_rem.min(r_rem);
    push_run(&mut out, left[li].0.max(right[ri].0), take);
    l_rem -= take;
    if l_rem == 0 {
      li += 1;
      if let Some(&(_, len)) = left.get(li) {
        l_rem = len;
      }
    }
    r_rem -= take;
    if r_rem == 0 {
      ri += 1;
      if let Some(&(_, len)) = right.get(ri) {
        r_rem = len;
      }
    }
  }
  out
}

fn encode_runs(runs: &[(u8, u16)]) -> Vec<u8> {
  let mut out = Vec::with_capacity(runs.len().min(HLL_SPARSE_MAX_BYTES));
  for &(val, len) in runs {
    let mut rem = usize::from(len);
    if val == 0 {
      while rem > 0 {
        if rem <= HLL_SPARSE_ZERO_MAX_LEN {
          out.push((rem - 1) as u8);
          break;
        }
        let chunk = rem.min(HLL_SPARSE_XZERO_MAX_LEN);
        let enc = chunk - 1;
        out.push(HLL_SPARSE_XZERO_BIT | ((enc >> 8) as u8));
        out.push((enc & 0xff) as u8);
        rem -= chunk;
      }
    } else {
      while rem > 0 {
        let chunk = rem.min(HLL_SPARSE_VAL_MAX_LEN);
        out.push(HLL_SPARSE_VAL_BIT | ((val - 1) << 2) | ((chunk - 1) as u8));
        rem -= chunk;
      }
    }
  }
  out
}

fn runs_to_dense(runs: &[(u8, u16)]) -> Vec<u8> {
  let mut out = empty_dense();
  let regs = &mut out[HLL_HDR_SIZE..];
  let mut idx = 0_usize;
  for &(val, len) in runs {
    let len = usize::from(len);
    if val != 0 {
      for pos in idx..idx + len {
        dense_set(regs, pos, val);
      }
    }
    idx += len;
  }
  out
}

fn regs_from_bytes(raw: &[u8]) -> Result<Regs> {
  let (encoding, body) = validate_hll(raw)?;
  if encoding == HLL_DENSE {
    Ok(Regs::Dense(raw.to_vec()))
  } else {
    Ok(Regs::Sparse(decode_runs(body)?))
  }
}

fn merge_into_dense(raw: &[u8], dst: &mut [u8]) -> Result<()> {
  let (encoding, body) = validate_hll(raw)?;
  if encoding == HLL_DENSE {
    for idx in 0..HLL_REGISTERS {
      let val = dense_get(body, idx);
      if val != 0 {
        dense_set(dst, idx, val);
      }
    }
    Ok(())
  } else {
    visit_sparse(body, |idx, val, len| {
      if val != 0 {
        for pos in idx..idx + len {
          dense_set(dst, pos, val);
        }
      }
    })
  }
}

fn merge_into_max(raw: &[u8], max: &mut [u8]) -> Result<()> {
  let (encoding, body) = validate_hll(raw)?;
  if encoding == HLL_DENSE {
    for (idx, slot) in max.iter_mut().enumerate() {
      let val = dense_get(body, idx);
      if val > *slot {
        *slot = val;
      }
    }
    Ok(())
  } else {
    visit_sparse(body, |idx, val, len| {
      if val != 0 {
        for slot in &mut max[idx..idx + len] {
          if val > *slot {
            *slot = val;
          }
        }
      }
    })
  }
}

fn reg_histo(raw: &[u8]) -> Result<[u32; 64]> {
  let (encoding, body) = validate_hll(raw)?;
  let mut histo = [0_u32; 64];
  if encoding == HLL_DENSE {
    for idx in 0..HLL_REGISTERS {
      histo[usize::from(dense_get(body, idx))] += 1;
    }
  } else {
    visit_sparse(body, |_idx, val, len| {
      histo[usize::from(val)] += len as u32;
    })?;
  }
  Ok(histo)
}

fn hll_sigma(mut x: f64) -> f64 {
  if x == 1.0 {
    return f64::INFINITY;
  }
  let mut y = 1.0;
  let mut z = x;
  loop {
    x *= x;
    let z_prime = z;
    z += x * y;
    y += y;
    if z_prime == z {
      return z;
    }
  }
}

fn hll_tau(mut x: f64) -> f64 {
  if x == 0.0 || x == 1.0 {
    return 0.0;
  }
  let mut y = 1.0;
  let mut z = 1.0 - x;
  loop {
    x = x.sqrt();
    let z_prime = z;
    y *= 0.5;
    let diff = 1.0 - x;
    z -= diff * diff * y;
    if z_prime == z {
      return z / 3.0;
    }
  }
}

fn count_from_histo(histo: &[u32; 64]) -> i64 {
  let m = HLL_REGISTERS as f64;
  let q_plus_1 = (HLL_Q + 1) as usize;
  let mut z = m * hll_tau((m - f64::from(histo[q_plus_1])) / m);
  for j in (1..=HLL_Q as usize).rev() {
    z += f64::from(histo[j]);
    z *= 0.5;
  }
  z += m * hll_sigma(f64::from(histo[0]) / m);
  if z == 0.0 {
    return i64::MAX;
  }
  let est = (HLL_ALPHA_INF * m * m / z).round();
  if !est.is_finite() || est <= 0.0 {
    0
  } else if est >= i64::MAX as f64 {
    i64::MAX
  } else {
    est as i64
  }
}

type LiveHll<'a> = (u64, Option<&'a [u8]>);

fn live_hll_value(raw: Option<&[u8]>, now: u64) -> Result<LiveHll<'_>> {
  match raw.map(split).transpose()? {
    None => Ok((0, None)),
    Some((expiry, ..)) if expiry != 0 && expiry <= now => Ok((0, None)),
    Some((expiry, TAG_STRING, body)) => Ok((expiry, Some(body))),
    Some(_) => Err(WRONGTYPE),
  }
}

fn encode_regs(regs: Regs) -> Vec<u8> {
  match regs {
    Regs::Dense(mut out) => {
      out[15] |= HLL_INVALID_CARD_BIT;
      out
    }
    Regs::Sparse(runs) => {
      let body = encode_runs(&runs);
      if HLL_HDR_SIZE + body.len() > HLL_SPARSE_MAX_BYTES {
        runs_to_dense(&runs)
      } else {
        let mut out = Vec::with_capacity(HLL_HDR_SIZE + body.len());
        out.resize(HLL_HDR_SIZE, 0);
        write_header(&mut out, HLL_SPARSE, true);
        out.extend_from_slice(&body);
        out
      }
    }
  }
}

impl<K: KvStore> Batch<'_, K> {
  pub(super) async fn hll(
    &mut self,
    access: &Access,
    cmd: HllCmd,
    args: &[CmdArg<'_>],
  ) -> Result<Reply> {
    match cmd {
      HllCmd::Pfadd => self.pfadd(args).await,
      HllCmd::Pfcount => self.pfcount(args).await,
      HllCmd::Pfmerge => self.pfmerge(access, args).await,
    }
  }

  async fn pfadd(&mut self, args: &[CmdArg<'_>]) -> Result<Reply> {
    let first = args.first().ok_or(SYNTAX)?;
    let k = key(self.head, first.as_bytes());
    let old = self.txn.get(&k, None).await?;
    let (expiry, existing) = live_hll_value(old.as_deref(), self.now)?;
    let Some(raw) = existing else {
      if args.len() == 1 {
        self.put(k, pack(&empty_sparse(), 0))?;
        return Ok(Reply::Integer(1));
      }
      let mut state = Regs::Sparse(vec![(0, HLL_REGISTERS as u16)]);
      apply_elements(&mut state, &args[1..]);
      self.put(k, pack(&encode_regs(state), 0))?;
      return Ok(Reply::Integer(1));
    };
    let mut state = regs_from_bytes(raw)?;
    if args.len() == 1 {
      return Ok(Reply::Integer(0));
    }
    if !apply_elements(&mut state, &args[1..]) {
      return Ok(Reply::Integer(0));
    }
    self.put(k, pack(&encode_regs(state), expiry))?;
    Ok(Reply::Integer(1))
  }

  async fn pfcount(&mut self, args: &[CmdArg<'_>]) -> Result<Reply> {
    let first = args.first().ok_or(SYNTAX)?;
    if args.len() == 1 {
      let k = key(self.head, first.as_bytes());
      let old = self.txn.get(&k, None).await?;
      let (_, existing) = live_hll_value(old.as_deref(), self.now)?;
      let Some(raw) = existing else {
        return Ok(Reply::Integer(0));
      };
      validate_hll(raw)?;
      if let Some(card) = cached_card(raw) {
        return Ok(Reply::Integer(i64::try_from(card).unwrap_or(i64::MAX)));
      }
      return Ok(Reply::Integer(count_from_histo(&reg_histo(raw)?)));
    }
    let mut keys: Vec<Vec<u8>> = Vec::with_capacity(args.len());
    for arg in args {
      let k = key(self.head, arg.as_bytes());
      if !keys.contains(&k) {
        keys.push(k);
      }
    }
    let refs: Vec<&[u8]> = keys.iter().map(Vec::as_slice).collect();
    let values = self.txn.batch_get(&refs, None).await?;
    let mut max = vec![0_u8; HLL_REGISTERS];
    for value in values {
      let (_, existing) = live_hll_value(value.as_deref(), self.now)?;
      if let Some(raw) = existing {
        merge_into_max(raw, &mut max)?;
      }
    }
    let mut histo = [0_u32; 64];
    for val in max {
      histo[usize::from(val)] += 1;
    }
    Ok(Reply::Integer(count_from_histo(&histo)))
  }

  async fn pfmerge(&mut self, access: &Access, args: &[CmdArg<'_>]) -> Result<Reply> {
    let dest = args.first().ok_or(SYNTAX)?;
    for src in &args[1..] {
      access.check(src.as_bytes(), false)?;
    }
    let dest_key = key(self.head, dest.as_bytes());
    let mut keys = Vec::with_capacity(args.len());
    keys.push(dest_key.clone());
    for src in &args[1..] {
      let k = key(self.head, src.as_bytes());
      if !keys.contains(&k) {
        keys.push(k);
      }
    }
    let refs: Vec<&[u8]> = keys.iter().map(Vec::as_slice).collect();
    let values = self.txn.batch_get(&refs, None).await?;
    let had_old_dest = values.first().is_some_and(Option::is_some);
    let mut state: Option<Regs> = None;
    let mut dest_expiry = 0_u64;
    for (idx, value) in values.into_iter().enumerate() {
      let (expiry, existing) = live_hll_value(value.as_deref(), self.now)?;
      if idx == 0 {
        dest_expiry = expiry;
      }
      let Some(raw) = existing else {
        continue;
      };
      let (encoding, body) = validate_hll(raw)?;
      match (&mut state, encoding) {
        (None, HLL_SPARSE) => {
          state = Some(Regs::Sparse(decode_runs(body)?));
        }
        (None, _) => {
          let mut buf = empty_dense();
          merge_into_dense(raw, &mut buf[HLL_HDR_SIZE..])?;
          state = Some(Regs::Dense(buf));
        }
        (Some(Regs::Dense(buf)), _) => {
          merge_into_dense(raw, &mut buf[HLL_HDR_SIZE..])?;
        }
        (Some(Regs::Sparse(runs)), HLL_SPARSE) => {
          let incoming = decode_runs(body)?;
          *runs = merge_run_lists(runs, &incoming);
          if runs.len() > HLL_SPARSE_MAX_BYTES {
            state = Some(Regs::Dense(runs_to_dense(runs)));
          }
        }
        (Some(Regs::Sparse(runs)), _) => {
          let mut buf = runs_to_dense(runs);
          merge_into_dense(raw, &mut buf[HLL_HDR_SIZE..])?;
          state = Some(Regs::Dense(buf));
        }
      }
    }
    if dest_expiry == 0 && had_old_dest {
      self.clear_existing_expire_index(&dest_key).await?;
    }
    let out = match state {
      Some(regs) => encode_regs(regs),
      None => empty_sparse(),
    };
    self.put(dest_key, pack(&out, dest_expiry))?;
    Ok(Reply::status(OK))
  }
}

fn apply_elements(state: &mut Regs, args: &[CmdArg<'_>]) -> bool {
  if args.is_empty() {
    return false;
  }
  match state {
    Regs::Dense(buf) => {
      let mut changed = false;
      for arg in args {
        let (idx, val) = pat_len(arg.as_bytes());
        if dense_set(&mut buf[HLL_HDR_SIZE..], idx, val) {
          changed = true;
        }
      }
      changed
    }
    Regs::Sparse(runs) => {
      let mut updates: Vec<(usize, u8)> = args.iter().map(|arg| pat_len(arg.as_bytes())).collect();
      updates.sort_unstable_by(|a, b| a.0.cmp(&b.0).then_with(|| b.1.cmp(&a.1)));
      updates.dedup_by_key(|item| item.0);
      if updates
        .iter()
        .any(|&(_, val)| val > HLL_SPARSE_VAL_MAX_VALUE)
      {
        let mut buf = runs_to_dense(runs);
        let mut changed = false;
        for (idx, val) in updates {
          if dense_set(&mut buf[HLL_HDR_SIZE..], idx, val) {
            changed = true;
          }
        }
        *state = Regs::Dense(buf);
        return changed;
      }
      let changed = merge_runs_updates(runs, &updates);
      if runs.len() > HLL_SPARSE_MAX_BYTES {
        *state = Regs::Dense(runs_to_dense(runs));
      }
      changed
    }
  }
}
