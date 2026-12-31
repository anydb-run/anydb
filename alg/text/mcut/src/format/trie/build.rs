use ihash::{HashMap, HashMapExt};

use super::{
  BLOOM12_SHIFT, CHILD_MASK, GROUP_WIDTH, MAX_CHAR_ID, MAX_INTERNAL_ID, ROOT_STRIDE, SLOT_STRIDE,
  TIER_SHIFT, TRIE_HEADER_SIZE, bloom20_bit, group_bucket, hash_key,
};
use crate::{
  error::{Error, Result},
  format::{bmp::encode_bmp_page_header, header::MAX_WORD_CHAR},
  i18n::Lang,
};

/// Fixed-width n-gram key hashed directly without byte-slice allocation.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum NgramKey {
  /// Two adjacent characters `(c0, c1)`.
  Bi(char, char),
  /// Three adjacent characters `(c0, c1, c2)`.
  Tri(char, char, char),
}

/// Output produced by [`build_fused_trie`].
#[derive(Clone, Debug)]
pub struct TrieBuild {
  pub byte_li: Vec<u8>,
  pub word_count: u32,
  pub ngram_count: u32,
}

pub fn build_fused_trie(
  lang: Lang,
  uni_li: &[(char, [i8; 4])],
  ngram_li: &[(NgramKey, [i8; 3])],
  word_li: &[(String, u8)],
) -> Result<TrieBuild> {
  if uni_li.is_empty() && ngram_li.is_empty() && word_li.is_empty() {
    return Ok(TrieBuild {
      byte_li: Vec::new(),
      word_count: 0,
      ngram_count: 0,
    });
  }

  let mut char_map: HashMap<char, u16> = HashMap::with_capacity(uni_li.len() + 256);
  let mut char_li: Vec<char> = Vec::with_capacity(uni_li.len() + 256);
  let mut register_char = |ch: char| -> Result<u16> {
    if let Some(&id) = char_map.get(&ch) {
      return Ok(id);
    }
    let next_id = char_li.len() + 1;
    if next_id > MAX_CHAR_ID {
      return Err(Error::ModelBuild {
        reason: "distinct characters exceed 16383 FusedTrie limit",
      });
    }
    let id = next_id as u16;
    char_map.insert(ch, id);
    char_li.push(ch);
    Ok(id)
  };

  for &(ch, _) in uni_li {
    register_char(ch)?;
  }
  for &(key, _) in ngram_li {
    match key {
      NgramKey::Bi(c0, c1) => {
        register_char(c0)?;
        register_char(c1)?;
      }
      NgramKey::Tri(c0, c1, c2) => {
        register_char(c0)?;
        register_char(c1)?;
        register_char(c2)?;
      }
    }
  }
  for (w, _) in word_li {
    let char_len = w.chars().count();
    if !(2..=MAX_WORD_CHAR).contains(&char_len) {
      continue;
    }
    for ch in w.chars() {
      register_char(ch)?;
    }
  }

  let char_count = char_li.len();
  let mut uni_weight_li = vec![[0i8; 4]; char_count + 1];
  for &(ch, w) in uni_li {
    let id = usize::from(char_map[&ch]);
    // Forward boundary offset order relative to p: [p-1, p, p+1, p+2].
    uni_weight_li[id] = [w[3], w[2], w[1], w[0]];
  }

  struct BuildNode {
    parent_id: u32,
    ch_id: u16,
    child_id: u32,
    word_tier: u8,
    weight: [i8; 3],
    bloom12: u16,
    bloom8: u8,
  }

  // Index 0..=char_count reserved as depth-1 pseudo-nodes indexed directly by ch_id.
  // Depth >= 2 transitions start at index `char_count + 1` in `node_li`.
  let mut node_li: Vec<BuildNode> = Vec::with_capacity(word_li.len() + ngram_li.len() + char_count);
  for id in 0..=char_count {
    node_li.push(BuildNode {
      parent_id: 0,
      ch_id: id as u16,
      child_id: 0,
      word_tier: 0,
      weight: [0; 3],
      bloom12: 0,
      bloom8: 0,
    });
  }
  let mut edge_map: HashMap<u32, usize> = HashMap::with_capacity(word_li.len() + ngram_li.len());
  let mut next_internal = char_count + 1;

  let ensure_child = |parent_idx: usize,
                      ch_id: u16,
                      node_li: &mut Vec<BuildNode>,
                      edge_map: &mut HashMap<u32, usize>,
                      next_internal: &mut usize|
   -> Result<usize> {
    let parent_id = if parent_idx <= char_count {
      parent_idx as u32
    } else {
      if node_li[parent_idx].child_id == 0 {
        if *next_internal > MAX_INTERNAL_ID {
          return Err(Error::ModelBuild {
            reason: "fused trie internal nodes exceed 262143 limit",
          });
        }
        node_li[parent_idx].child_id = *next_internal as u32;
        *next_internal += 1;
      }
      node_li[parent_idx].child_id
    };
    let key = (parent_id << 14) | u32::from(ch_id);
    if let Some(&idx) = edge_map.get(&key) {
      return Ok(idx);
    }
    let idx = node_li.len();
    node_li.push(BuildNode {
      parent_id,
      ch_id,
      child_id: 0,
      word_tier: 0,
      weight: [0; 3],
      bloom12: 0,
      bloom8: 0,
    });
    edge_map.insert(key, idx);
    Ok(idx)
  };

  for &(key, w) in ngram_li {
    match key {
      NgramKey::Bi(c0, c1) => {
        let p0 = usize::from(char_map[&c0]);
        let idx = ensure_child(
          p0,
          char_map[&c1],
          &mut node_li,
          &mut edge_map,
          &mut next_internal,
        )?;
        // Forward order at depth 2: [score[p], score[p+1], score[p+2]].
        node_li[idx].weight = [w[2], w[1], w[0]];
      }
      NgramKey::Tri(c0, c1, c2) => {
        let p0 = usize::from(char_map[&c0]);
        let p1 = ensure_child(
          p0,
          char_map[&c1],
          &mut node_li,
          &mut edge_map,
          &mut next_internal,
        )?;
        let idx = ensure_child(
          p1,
          char_map[&c2],
          &mut node_li,
          &mut edge_map,
          &mut next_internal,
        )?;
        // Forward order at depth 3: [score[p+1], score[p+2], 0].
        node_li[idx].weight = [w[1], w[0], 0];
      }
    }
  }

  let mut distinct_word = 0u32;
  for (w, raw_tier) in word_li {
    let char_len = w.chars().count();
    if !(2..=MAX_WORD_CHAR).contains(&char_len) {
      continue;
    }
    let tier = (*raw_tier).clamp(1, 2);
    let mut ch_iter = w.chars();
    let Some(c0) = ch_iter.next() else {
      continue;
    };
    let mut cur_idx = usize::from(char_map[&c0]);
    for ch in ch_iter {
      cur_idx = ensure_child(
        cur_idx,
        char_map[&ch],
        &mut node_li,
        &mut edge_map,
        &mut next_internal,
      )?;
    }
    if node_li[cur_idx].word_tier == 0 {
      distinct_word += 1;
    }
    node_li[cur_idx].word_tier = node_li[cur_idx].word_tier.max(tier);
  }

  let internal_count = next_internal - 1;
  let mut child_to_idx: HashMap<u32, usize> = HashMap::with_capacity(node_li.len());
  for (idx, n) in node_li.iter().enumerate().skip(char_count + 1) {
    if n.child_id != 0 {
      child_to_idx.insert(n.child_id, idx);
    }
  }

  for idx in (char_count + 1)..node_li.len() {
    let parent_id = node_li[idx].parent_id;
    let ch_id = node_li[idx].ch_id;
    if (parent_id as usize) > char_count
      && let Some(&p_idx) = child_to_idx.get(&parent_id)
    {
      let (b12, b8) = bloom20_bit(ch_id);
      node_li[p_idx].bloom12 |= b12;
      node_li[p_idx].bloom8 |= b8;
    }
  }

  let edge_count = node_li.len() - (char_count + 1);
  // Target ~80% load (~6.4/8 slots per group) for compact L2-friendly SwissTable.
  let group_count = ((edge_count * 5) / 32 + 1).max(2) as u32;
  let mut ctrl_group_li: Vec<[u8; GROUP_WIDTH]> = vec![[0; GROUP_WIDTH]; group_count as usize + 8];
  let mut slot_group_li: Vec<[[u32; 3]; GROUP_WIDTH]> =
    vec![[[0; 3]; GROUP_WIDTH]; group_count as usize + 8];
  let mut occ_li: Vec<u8> = vec![0; group_count as usize + 8];

  struct PendingEdge {
    home: usize,
    tag: u8,
    rec: [u32; 3],
  }

  let mut overflow_li: Vec<PendingEdge> = Vec::new();
  for n in node_li.iter().skip(char_count + 1) {
    let key = (n.parent_id << 14) | u32::from(n.ch_id);
    let w1 = (n.child_id & CHILD_MASK)
      | (u32::from(n.word_tier & 0b11) << TIER_SHIFT)
      | (u32::from(n.bloom12) << BLOOM12_SHIFT);
    let w2 = u32::from_le_bytes([
      n.weight[0] as u8,
      n.weight[1] as u8,
      n.weight[2] as u8,
      n.bloom8,
    ]);
    let h = hash_key(key);
    let home = group_bucket(h, group_count);
    let tag = (h as u8) | 0x80;
    let rec = [key, w1, w2];

    // Pass 1: pack into home group whenever a lane is free to maximize single-group hits.
    let occ = usize::from(occ_li[home]);
    if occ < GROUP_WIDTH {
      ctrl_group_li[home][occ] = tag;
      slot_group_li[home][occ] = rec;
      occ_li[home] = (occ + 1) as u8;
    } else {
      overflow_li.push(PendingEdge { home, tag, rec });
    }
  }

  // Pass 2: place overflow edges in the first non-full group >= home (invariant preserved).
  for edge in overflow_li {
    let mut g = edge.home + 1;
    loop {
      if g + 1 >= occ_li.len() {
        ctrl_group_li.resize(ctrl_group_li.len() + 8, [0; GROUP_WIDTH]);
        slot_group_li.resize(slot_group_li.len() + 8, [[0; 3]; GROUP_WIDTH]);
        occ_li.resize(occ_li.len() + 8, 0);
      }
      let occ = usize::from(occ_li[g]);
      if occ < GROUP_WIDTH {
        ctrl_group_li[g][occ] = edge.tag;
        slot_group_li[g][occ] = edge.rec;
        occ_li[g] = (occ + 1) as u8;
        break;
      }
      g += 1;
    }
  }

  // Trim unused trailing overflow groups while guaranteeing one all-zero sentinel group.
  while occ_li.len() > (group_count as usize) + 1 && occ_li[occ_li.len() - 2] == 0 {
    ctrl_group_li.pop();
    slot_group_li.pop();
    occ_li.pop();
  }
  if occ_li.last().is_none_or(|&occ| occ != 0) {
    ctrl_group_li.push([0; GROUP_WIDTH]);
    slot_group_li.push([[0; 3]; GROUP_WIDTH]);
  }
  let total_group = ctrl_group_li.len() as u32;

  let (hot0_base, hot0_len, hot1_base, hot1_len) = hot_range(lang, char_count);
  let mut hot0_lut = vec![0u16; hot0_len as usize];
  let mut hot1_lut = vec![0u16; hot1_len as usize];
  let mut bmp_fb_li: Vec<(u16, u16)> = Vec::new();
  let mut non_bmp_li: Vec<(u32, u16)> = Vec::new();

  for (idx, &ch) in char_li.iter().enumerate() {
    let id = (idx + 1) as u16;
    let cp = ch as u32;
    let r0 = cp.wrapping_sub(u32::from(hot0_base));
    if r0 < u32::from(hot0_len) {
      hot0_lut[r0 as usize] = id;
      continue;
    }
    let r1 = cp.wrapping_sub(u32::from(hot1_base));
    if r1 < u32::from(hot1_len) {
      hot1_lut[r1 as usize] = id;
      continue;
    }
    if cp <= u32::from(u16::MAX) {
      bmp_fb_li.push((cp as u16, id));
    } else {
      non_bmp_li.push((cp, id));
    }
  }
  bmp_fb_li.sort_unstable_by_key(|&(cp, _)| cp);
  non_bmp_li.sort_unstable_by_key(|&(cp, _)| cp);

  let mut bmp_fb_buf = Vec::new();
  if !bmp_fb_li.is_empty() {
    let cp_li: Vec<u16> = bmp_fb_li.iter().map(|&(cp, _)| cp).collect();
    encode_bmp_page_header(&cp_li, &mut bmp_fb_buf);
    for (_, id) in bmp_fb_li {
      bmp_fb_buf.extend_from_slice(&id.to_le_bytes());
    }
  }

  let bmp_fb_len = bmp_fb_buf.len() as u32;
  let non_bmp_count = non_bmp_li.len() as u32;
  let ctrl_byte_len = (total_group as usize) * GROUP_WIDTH;
  let total_cap = TRIE_HEADER_SIZE
    + hot0_lut.len() * 2
    + hot1_lut.len() * 2
    + bmp_fb_buf.len()
    + non_bmp_li.len() * 6
    + (char_count + 1) * ROOT_STRIDE
    + ctrl_byte_len
    + ctrl_byte_len * SLOT_STRIDE;

  let mut out = Vec::with_capacity(total_cap);
  out.extend_from_slice(&(char_count as u32).to_le_bytes());
  out.extend_from_slice(&group_count.to_le_bytes());
  out.extend_from_slice(&total_group.to_le_bytes());
  out.extend_from_slice(&hot0_base.to_le_bytes());
  out.extend_from_slice(&hot0_len.to_le_bytes());
  out.extend_from_slice(&hot1_base.to_le_bytes());
  out.extend_from_slice(&hot1_len.to_le_bytes());
  out.extend_from_slice(&bmp_fb_len.to_le_bytes());
  out.extend_from_slice(&non_bmp_count.to_le_bytes());
  out.extend_from_slice(&(internal_count as u32).to_le_bytes());

  for id in hot0_lut {
    out.extend_from_slice(&id.to_le_bytes());
  }
  for id in hot1_lut {
    out.extend_from_slice(&id.to_le_bytes());
  }
  out.extend_from_slice(&bmp_fb_buf);
  for &(cp, _) in &non_bmp_li {
    out.extend_from_slice(&cp.to_le_bytes());
  }
  for &(_, id) in &non_bmp_li {
    out.extend_from_slice(&id.to_le_bytes());
  }
  for w in &uni_weight_li {
    for &b in w {
      out.push(b as u8);
    }
  }
  for grp in &ctrl_group_li {
    out.extend_from_slice(grp);
  }
  for grp in &slot_group_li {
    for rec in grp {
      out.extend_from_slice(&rec[0].to_le_bytes());
      out.extend_from_slice(&rec[1].to_le_bytes());
      out.extend_from_slice(&rec[2].to_le_bytes());
    }
  }

  Ok(TrieBuild {
    byte_li: out,
    word_count: distinct_word,
    ngram_count: ngram_li.len() as u32,
  })
}

fn hot_range(lang: Lang, char_count: usize) -> (u16, u16, u16, u16) {
  if char_count < 128 {
    return (0, 0, 0, 0);
  }
  match lang {
    Lang::Zh => (0x4E00, 0x9FFF - 0x4E00 + 1, 0, 0),
    Lang::Ja => (0x4E00, 0x9FFF - 0x4E00 + 1, 0x3000, 0x0100),
    Lang::Th => (0x0E00, 0x0080, 0, 0),
    Lang::Ko | Lang::En | Lang::Ru | Lang::Ar => (0, 0, 0, 0),
  }
}
