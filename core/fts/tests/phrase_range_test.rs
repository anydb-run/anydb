//! Bounded-distance phrase range construction and matching.

use anydb_fts_core::{TsQuery, TsVector};

const ERROR_VECTOR: &str = "valid tsvector";

fn vector() -> TsVector {
  TsVector::parse("'alpha':1 'beta':3 'gamma':10").expect(ERROR_VECTOR)
}

#[test]
fn ordered_range_checks_the_gap() {
  let vec = vector();
  assert!(TsQuery::lexeme("alpha").matches(&vec));
  assert!(TsQuery::lexeme("beta").matches(&vec));
  let within = TsQuery::phrase_range(TsQuery::lexeme("alpha"), TsQuery::lexeme("beta"), 2, true);
  assert!(within.matches(&vec));
  let too_narrow =
    TsQuery::phrase_range(TsQuery::lexeme("alpha"), TsQuery::lexeme("beta"), 1, true);
  assert!(!too_narrow.matches(&vec));
  let reversed = TsQuery::phrase_range(TsQuery::lexeme("beta"), TsQuery::lexeme("alpha"), 2, true);
  assert!(!reversed.matches(&vec));
}

#[test]
fn unordered_range_accepts_either_direction() {
  let vec = vector();
  let unordered =
    TsQuery::phrase_range(TsQuery::lexeme("beta"), TsQuery::lexeme("alpha"), 2, false);
  assert!(unordered.matches(&vec));
  let far = TsQuery::phrase_range(TsQuery::lexeme("gamma"), TsQuery::lexeme("alpha"), 8, false);
  assert!(!far.matches(&vec));
}

#[test]
fn range_requires_recheck_and_displays_its_bound() {
  let query = TsQuery::phrase_range(TsQuery::lexeme("alpha"), TsQuery::lexeme("beta"), 3, true);
  assert!(query.needs_recheck());
  assert_eq!(query.to_string(), "('alpha' <3> 'beta')");
  let unordered =
    TsQuery::phrase_range(TsQuery::lexeme("alpha"), TsQuery::lexeme("beta"), 4, false);
  assert_eq!(unordered.to_string(), "('alpha' <~4> 'beta')");
  assert_eq!(query.check_budget(), Ok(()));
}

#[test]
fn range_composes_with_boolean_and_weighted_operands() {
  let vec = TsVector::parse("'alpha':1B 'beta':3 'gamma':10").expect(ERROR_VECTOR);
  let inner = TsQuery::phrase_range(TsQuery::lexeme("alpha"), TsQuery::lexeme("beta"), 2, true);
  let weighted = TsQuery::And(vec![
    TsQuery::parse("alpha:B").expect("weighted"),
    TsQuery::lexeme("gamma"),
  ]);
  assert!(inner.matches(&vec));
  assert!(weighted.matches(&vec));
  let combined = TsQuery::and_li(vec![inner, TsQuery::lexeme("gamma")]);
  assert!(combined.matches(&vec));
  assert!(
    TsQuery::parse("alpha <-> beta")
      .expect("phrase")
      .matches(&TsVector::parse("'alpha':1 'beta':2").expect(ERROR_VECTOR))
  );
}

#[test]
fn phrase_range_uses_span_bounds_without_double_counting_width() {
  let phrase = TsQuery::lexeme("alpha")
    .followed_by(TsQuery::lexeme("beta"), 1)
    .followed_by(TsQuery::lexeme("gamma"), 1);
  let dense = TsVector::parse("'alpha':1 'beta':2 'gamma':3 'delta':4").expect(ERROR_VECTOR);
  let ordered = TsQuery::phrase_range(phrase.clone(), TsQuery::lexeme("delta"), 1, true);
  assert!(ordered.matches(&dense));
  let too_narrow = TsQuery::phrase_range(phrase.clone(), TsQuery::lexeme("delta"), 0, true);
  assert!(!too_narrow.matches(&dense));

  let sparse = TsVector::parse("'alpha':1 'beta':2 'gamma':3 'delta':7").expect(ERROR_VECTOR);
  let unordered = TsQuery::phrase_range(TsQuery::lexeme("delta"), phrase.clone(), 2, false);
  assert!(!unordered.matches(&sparse));
  let reachable = TsQuery::phrase_range(TsQuery::lexeme("delta"), phrase, 4, false);
  assert!(reachable.matches(&sparse));
}

fn naive_phrase_range(
  left_pos: &[u32],
  left_width: u32,
  right_pos: &[u32],
  right_width: u32,
  max_dist: u16,
  ordered: bool,
) -> Vec<u32> {
  let max_dist = u32::from(max_dist);
  let mut out = Vec::new();
  for &lp in left_pos {
    let ls = lp.saturating_sub(left_width);
    if right_pos.iter().any(|&rp| {
      let rs = rp.saturating_sub(right_width);
      if rs >= lp {
        rs - lp <= max_dist
      } else if ordered {
        false
      } else {
        ls.saturating_sub(rp) <= max_dist
      }
    }) {
      out.push(lp);
    }
  }
  out
}

fn format_pos_list(lexeme: &str, pos_li: &[u32]) -> String {
  if pos_li.is_empty() {
    return String::new();
  }
  let mut out = format!("'{lexeme}':");
  for (i, pos) in pos_li.iter().enumerate() {
    if i > 0 {
      out.push(',');
    }
    out.push_str(&pos.to_string());
  }
  out
}

#[test]
fn phrase_range_matches_naive_oracle_across_widths_and_near_zero_positions() {
  let mut state = 0x9E37_79B9_7F4A_7C15_u64;
  let mut next_u64 = || {
    state ^= state << 13;
    state ^= state >> 7;
    state ^= state << 17;
    state
  };

  for case_idx in 0..24_u32 {
    let mut a1 = Vec::new();
    let mut a2 = Vec::new();
    let mut b1 = Vec::new();
    let mut b2 = Vec::new();
    // Bias lower positions so `saturating_sub(width)` clamps near zero frequently.
    for pos in 1..=48_u32 {
      let r = next_u64();
      if r & 0x3 == 0 {
        a1.push(pos);
      }
      if (r >> 2) & 0x3 == 0 {
        a2.push(pos);
      }
      if (r >> 4) & 0x3 == 0 {
        b1.push(pos);
      }
      if (r >> 6) & 0x3 == 0 {
        b2.push(pos);
      }
    }

    let left_gap = ((case_idx % 4) + 1) as u16;
    let right_gap = ((case_idx % 3) + 1) as u16;
    let mut left_end_pos = Vec::new();
    for &p2 in &a2 {
      if p2 > u32::from(left_gap) && a1.contains(&(p2 - u32::from(left_gap))) {
        left_end_pos.push(p2);
      }
    }
    let mut right_end_pos = Vec::new();
    for &p2 in &b2 {
      if p2 > u32::from(right_gap) && b1.contains(&(p2 - u32::from(right_gap))) {
        right_end_pos.push(p2);
      }
    }

    let left_phrase_q = TsQuery::lexeme("a1").followed_by(TsQuery::lexeme("a2"), left_gap);
    let right_phrase_q = TsQuery::lexeme("b1").followed_by(TsQuery::lexeme("b2"), right_gap);

    let mut base_parts = Vec::new();
    for (lex, li) in [("a1", &a1), ("a2", &a2), ("b1", &b1), ("b2", &b2)] {
      let formatted = format_pos_list(lex, li);
      if !formatted.is_empty() {
        base_parts.push(formatted);
      }
    }
    let base_vec_str = base_parts.join(" ");

    for max_dist in [0_u16, 1, 2, 4, 9] {
      for ordered in [false, true] {
        let expected_pos = naive_phrase_range(
          &left_end_pos,
          u32::from(left_gap),
          &right_end_pos,
          u32::from(right_gap),
          max_dist,
          ordered,
        );
        let range_q = TsQuery::phrase_range(
          left_phrase_q.clone(),
          right_phrase_q.clone(),
          max_dist,
          ordered,
        );
        let vec = TsVector::parse(&base_vec_str).expect(ERROR_VECTOR);
        assert_eq!(range_q.matches(&vec), !expected_pos.is_empty());

        // Probe every exact output position via downstream `<1> mark`.
        let probe_q = range_q.followed_by(TsQuery::lexeme("mark"), 1);
        for candidate in 1..=48_u32 {
          let mark_pos = candidate + 1;
          let probed_str = if base_vec_str.is_empty() {
            format!("'mark':{mark_pos}")
          } else {
            format!("{base_vec_str} 'mark':{mark_pos}")
          };
          let probed_vec = TsVector::parse(&probed_str).expect(ERROR_VECTOR);
          assert_eq!(
            probe_q.matches(&probed_vec),
            expected_pos.contains(&candidate),
            "case={case_idx} max_dist={max_dist} ordered={ordered} pos={candidate}"
          );
        }
      }
    }
  }
}

#[test]
fn phrase_range_high_frequency_positions_stay_linear() {
  let even: Vec<u32> = (2..=16_000_u32).step_by(2).collect();
  let odd: Vec<u32> = (1..=15_999_u32).step_by(2).collect();
  let low: Vec<u32> = (1..=8_000_u32).collect();
  let high: Vec<u32> = (8_500..=16_300_u32).collect();

  let vec_str = format!(
    "{} {} {} {}",
    format_pos_list("even", &even),
    format_pos_list("odd", &odd),
    format_pos_list("low", &low),
    format_pos_list("high", &high),
  );
  let vec = TsVector::parse(&vec_str).expect(ERROR_VECTOR);

  assert!(
    TsQuery::phrase_range(TsQuery::lexeme("odd"), TsQuery::lexeme("even"), 1, true).matches(&vec)
  );
  assert!(
    TsQuery::phrase_range(TsQuery::lexeme("even"), TsQuery::lexeme("odd"), 1, false).matches(&vec)
  );
  assert!(
    !TsQuery::phrase_range(TsQuery::lexeme("low"), TsQuery::lexeme("high"), 10, true).matches(&vec)
  );
}
