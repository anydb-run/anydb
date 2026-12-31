//! Optimal Further Generalized Remaining Area (FGRA) estimator for UltraLogLog.
//!
//! Implements Algorithm 6 from Otmar Ertl, "UltraLogLog: A Practical and More
//! Space-Efficient Alternative to HyperLogLog for Approximate Distinct Counting"
//! (PVLDB 2024), adapted to unshifted register encoding `r = (k << 2) | h`.

use core::cmp::Ordering;

use libm::{pow, sqrt};

use crate::MIN_PRECISION;

const ETA_0: f64 = 4.663135422063788;
const ETA_1: f64 = 2.1378502137958524;
const ETA_2: f64 = 2.781144650979996;
const ETA_3: f64 = 0.9824082545153715;

const POW_2_TAU: f64 = 1.7647834144840502;
const POW_2_MINUS_TAU: f64 = 0.5666417713316728;
const MINUS_INV_TAU: f64 = -1.2202694503073208;
const ETA_X: f64 = 0.7265488118033111;
const ETA23X: f64 = 2.475726843458898;
const ETA13X: f64 = 1.5903156684168915;
const ETA3012XX: f64 = -2.5850299245173147;
const POW_4_MINUS_TAU_ETA_23: f64 = 0.5775434931483922;
const POW_4_MINUS_TAU_ETA_01: f64 = 0.8108258904671092;
const POW_4_MINUS_TAU_ETA_3: f64 = 0.31543448841408983;
const POW_4_MINUS_TAU_ETA_1: f64 = 0.6864271400359002;
const POW_2_MINUS_TAU_ETA_X: f64 = 0.4116929056791504;
const PHI_1: f64 = 1.0445769944712595;
const P_INITIAL: f64 = 0.16275233410105022;
const POW_2_MINUS_TAU_ETA_02: f64 = 1.0664145841567807;
const POW_2_MINUS_TAU_ETA_13: f64 = 0.6547216784776303;
const POW_2_MINUS_TAU_ETA_2: f64 = 1.5759127313609118;
const POW_2_MINUS_TAU_ETA_3: f64 = 0.5566735535094469;

/// Exact scaling factors for precisions `p = 4..=20` matching Ertl's reference implementation.
const ESTIMATION_FACTOR: [f64; 17] = [
  455.6358404615186,
  2159.476860400962,
  10149.51036338182,
  47499.52712820488,
  221818.76564766388,
  1034754.6840013304,
  4824374.384717942,
  2.2486750611989766e7,
  1.0479810199493326e8,
  4.8837185623048025e8,
  2.275794725435168e9,
  1.0604938814719946e10,
  4.9417362104242645e10,
  2.30276227770117e11,
  1.0730444972228585e12,
  5.0001829613164e12,
  2.329988778511272e13,
];

/// Precomputed contributions `ETA[h] * 2^(-k * TAU)` for ranks `k = 3..=60` and `h = 0..=3`.
const REGISTER_CONTRIBUTION: [f64; 232] = {
  let mut table = [0.0f64; 232];
  let mut scale = POW_2_MINUS_TAU * POW_2_MINUS_TAU * POW_2_MINUS_TAU;
  let mut k = 0usize;
  while k < 58 {
    let base = k * 4;
    table[base] = ETA_0 * scale;
    table[base + 1] = ETA_1 * scale;
    table[base + 2] = ETA_2 * scale;
    table[base + 3] = ETA_3 * scale;
    scale *= POW_2_MINUS_TAU;
    k += 1;
  }
  table
};

#[inline(always)]
fn psi_prime(z: f64, z_sq: f64) -> f64 {
  (z + ETA23X) * (z_sq + ETA13X) + ETA3012XX
}

fn small_range_z(c0: u64, c4: u64, c8: u64, c10: u64, m: u64) -> f64 {
  let alpha = (m + 3 * (c0 + c4 + c8 + c10)) as f64;
  let beta = m as f64 - (c0 + c4) as f64;
  let gamma = (4 * c0 + 2 * c4 + 3 * c8 + c10) as f64;
  let quad_root = (sqrt(beta * beta + 4.0 * alpha * gamma) - beta) / (2.0 * alpha);
  let root = quad_root * quad_root;
  root * root
}

fn large_range_z(c4w0: u64, c4w1: u64, c4w2: u64, c4w3: u64, m: u64) -> f64 {
  let alpha = (m + 3 * (c4w0 + c4w1 + c4w2 + c4w3)) as f64;
  let beta = (c4w0 + c4w1 + 2 * (c4w2 + c4w3)) as f64;
  let gamma = (m + 2 * c4w0 + c4w2) as f64 - c4w3 as f64;
  sqrt((sqrt(beta * beta + 4.0 * alpha * gamma) - beta) / (2.0 * alpha))
}

fn sigma(z: f64) -> f64 {
  if z <= 0.0 {
    return ETA_3;
  }
  if z >= 1.0 {
    return f64::INFINITY;
  }

  let mut pow_z = z;
  let mut next_pow_z = pow_z * pow_z;
  let mut sum = 0.0;
  let mut pow_tau = ETA_X;
  loop {
    let prev = sum;
    let next_next = next_pow_z * next_pow_z;
    sum += pow_tau * (pow_z - next_pow_z) * psi_prime(next_pow_z, next_next);
    if sum.partial_cmp(&prev) != Some(Ordering::Greater) {
      return sum / z;
    }
    pow_z = next_pow_z;
    next_pow_z = next_next;
    pow_tau *= POW_2_TAU;
  }
}

fn phi(z: f64, z_sq: f64) -> f64 {
  if z <= 0.0 {
    return 0.0;
  }
  if z >= 1.0 {
    return PHI_1;
  }

  let mut prev_pow_z = z_sq;
  let mut pow_z = z;
  let mut next_pow_z = sqrt(pow_z);
  let mut p = P_INITIAL / (1.0 + next_pow_z);
  let mut ps = psi_prime(pow_z, prev_pow_z);
  let mut sum = next_pow_z * (ps + ps) * p;
  loop {
    prev_pow_z = pow_z;
    pow_z = next_pow_z;
    let prev = sum;
    next_pow_z = sqrt(pow_z);
    let next_ps = psi_prime(pow_z, prev_pow_z);
    p *= POW_2_MINUS_TAU / (1.0 + next_pow_z);
    sum += next_pow_z * ((next_ps + next_ps) - (pow_z + next_pow_z) * ps) * p;
    if sum.partial_cmp(&prev) != Some(Ordering::Greater) {
      return sum;
    }
    ps = next_ps;
  }
}

fn large_range_contribution(c4w0: u64, c4w1: u64, c4w2: u64, c4w3: u64, m: u64, w: u8) -> f64 {
  let z = large_range_z(c4w0, c4w1, c4w2, c4w3, m);
  let root_z = sqrt(z);
  let mut sum = phi(root_z, z) * (c4w0 + c4w1 + c4w2 + c4w3) as f64;
  sum += z
    * (1.0 + root_z)
    * (c4w0 as f64 * ETA_0 + c4w1 as f64 * ETA_1 + c4w2 as f64 * ETA_2 + c4w3 as f64 * ETA_3);
  sum += root_z
    * ((c4w0 + c4w1) as f64 * (z * POW_2_MINUS_TAU_ETA_02 + POW_2_MINUS_TAU_ETA_2)
      + (c4w2 + c4w3) as f64 * (z * POW_2_MINUS_TAU_ETA_13 + POW_2_MINUS_TAU_ETA_3));
  sum * pow(POW_2_MINUS_TAU, f64::from(w)) / ((1.0 + root_z) * (1.0 + z))
}

/// Estimates the number of distinct elements from an UltraLogLog register slice.
///
/// Assumes `p` is in `4..=20` and every register byte is valid for precision `p`.
pub(crate) fn estimate(reg_li: &[u8], p: u8) -> f64 {
  let m = reg_li.len() as u64;
  let w = 65 - p;
  let max_mid = w << 2;

  let mut c0 = 0u64;
  let mut c4 = 0u64;
  let mut c8 = 0u64;
  let mut c10 = 0u64;

  let mut c4w0 = 0u64;
  let mut c4w1 = 0u64;
  let mut c4w2 = 0u64;
  let mut c4w3 = 0u64;

  let mut sum = 0.0;
  for &r in reg_li {
    if r < 12 {
      match r {
        0 => c0 += 1,
        4 => c4 += 1,
        8 => c8 += 1,
        10 => c10 += 1,
        _ => {}
      }
    } else if r < max_mid {
      sum += REGISTER_CONTRIBUTION[(r - 12) as usize];
    } else {
      match r - max_mid {
        0 => c4w0 += 1,
        1 => c4w1 += 1,
        2 => c4w2 += 1,
        3 => c4w3 += 1,
        _ => {}
      }
    }
  }

  if c0 > 0 || c4 > 0 || c8 > 0 || c10 > 0 {
    let z = small_range_z(c0, c4, c8, c10, m);
    if c0 > 0 {
      sum += c0 as f64 * sigma(z);
    }
    if c4 > 0 {
      sum += c4 as f64 * POW_2_MINUS_TAU_ETA_X * psi_prime(z, z * z);
    }
    if c8 > 0 {
      sum += c8 as f64 * (z * POW_4_MINUS_TAU_ETA_01 + POW_4_MINUS_TAU_ETA_1);
    }
    if c10 > 0 {
      sum += c10 as f64 * (z * POW_4_MINUS_TAU_ETA_23 + POW_4_MINUS_TAU_ETA_3);
    }
  }

  if c4w0 > 0 || c4w1 > 0 || c4w2 > 0 || c4w3 > 0 {
    sum += large_range_contribution(c4w0, c4w1, c4w2, c4w3, m, w);
  }

  ESTIMATION_FACTOR[(p - MIN_PRECISION) as usize] * pow(sum, MINUS_INV_TAU)
}
